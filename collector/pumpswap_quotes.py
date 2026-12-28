"""Read-only, dual-RPC PumpSwap pool snapshot and fee-aware round-trip quotes.

Only canonical SOL-quoted PumpSwap pools are accepted here. Non-SOL quote
assets, unknown fee schedules, special fee modes (mayhem/cashback) and
stale provider state fail closed. Quotes never authorize execution.

Reserve semantics (Pump public docs, effective quote reserves + fee
adjustment; operator decision 2026-12-18, boost producer):

- Pricing (buy and sell) uses effective quote reserves:
  ``quote_vault.amount + Pool.virtual_quote_reserves`` (signed i128).
  The base side is the raw base vault amount.
- v2 trades keep protocol/creator fees in the quote vault, booked in
  ``Pool.protocol_fees`` / ``Pool.creator_fees`` (the fee buckets), and
  subtract the same amount from ``virtual_quote_reserves``. Waiting fees
  are therefore never liquidity: spendable (real) quote reserves are
  ``quote_vault.amount - protocol_fees - creator_fees``.
- A pool is boosted when the boost sigma
  ``virtual_quote_reserves + protocol_fees + creator_fees`` is non-zero
  (graduated pools carry ~17.58 SOL of virtual quote reserve replacing
  real SOL carved out at migration). Effective reserves equal real
  reserves plus the boost sigma. The sigma shapes the price but is not
  in the vault, so a sell whose gross outflow exceeds the real reserves
  (post-buy) cannot be paid and fails closed here instead of being
  capped or invented. A negative sigma or fee buckets exceeding the
  vault have no proven semantics and also fail closed.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from decimal import Decimal, ROUND_CEILING
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

import aiohttp

from .pump_account_decoders import (
    PUMP_FEES_PROGRAM_ID, PUMPSWAP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID, Token2022TransferFeeConfig,
    calculate_transfer_fee, decode_pumpswap_pool, decode_pumpswap_vault,
    decode_pumpswap_global_config, decode_pump_fee_config,
    decode_token2022_transfer_fee_config,
)
from .pump_fee_evidence import (
    PumpFeeEvidenceError, _post_rpc_json, _validate_rpc_pair,
    fetch_dual_rpc_account_batch, fetch_dual_rpc_epoch,
    is_transient_slot_timing_result,
)
from .pumpfun_net_quote import (
    FeeTier, PumpFeeRates, pump_swap_fee_rates,
)
from .candidate_discovery import (
    activity_buys_m5_sql, is_terminal_quote_outcome,
    maturity_reachable_sql, near_gate_sql,
)
from .economic_contract import (
    economic_contract, post_buy_sell_proof, rent_assessment)

LOG = logging.getLogger("pumppilot.pumpswap_quotes")
PUMPSWAP_QUOTE_SIZE_SOL = Decimal(os.getenv("PUMPSWAP_QUOTE_SIZE_SOL", "0.03"))
# Solana base fee is a protocol constant: 5,000 lamports per signature.
# Each leg is one single-signer transaction, so the network fee is known
# exactly; passing None made costs_complete permanently false and no
# PumpSwap quote could ever be eligible (2026-12-17 audit).
BASE_FEE_LAMPORTS_PER_SIGNATURE = 5_000
# Rent-exempt minimum for a 165-byte SPL token account under the current
# rent sysvar parameters ((165+128)*3480*2). The buy leg may need to create
# the ATA; the sell leg reuses it, so sell rent is zero and the deposit is
# recoverable on close. Reserving it makes cash requirements complete
# instead of permanently unknown (2026-12-17 audit). This constant is
# now only the caller's fallback input: when the snapshot sized the
# base mint's ATA and dual-RPC measured evidence is available
# (collector/pump_ata_rent.py, recovered #690), the measured exact
# reserve replaces it inside quote_pumpswap_round_trip.
ATA_RENT_EXEMPT_LAMPORTS = 2_039_280
PUMPSWAP_QUOTE_POLL_SECONDS = max(15, int(os.getenv("PUMPSWAP_QUOTE_POLL_SECONDS", "30")))
PUMPSWAP_QUOTE_BATCH = max(1, min(4, int(os.getenv("PUMPSWAP_QUOTE_BATCH", "2"))))
PUMPSWAP_QUOTE_REFRESH_SECONDS = max(60, int(os.getenv("PUMPSWAP_QUOTE_REFRESH_SECONDS", "180")))
PUMPSWAP_QUOTE_RETRY_BASE_SECONDS = max(15, int(os.getenv("PUMPSWAP_QUOTE_RETRY_BASE_SECONDS", "120")))
PUMPSWAP_QUOTE_RETRY_MAX_SECONDS = max(120, int(os.getenv("PUMPSWAP_QUOTE_RETRY_MAX_SECONDS", "900")))
# Hot set (awaiting_engine_input, capped at 2): the envelope accepts a
# PumpSwap component up to 120 s old, so the generic 180 s refresh
# made a fresh hot component a coin flip, and the generic 120-900 s
# failure backoff (e.g. transient fee_account_provider_state_conflict
# slot disagreement) parked a hot mint for whole leases (2026-12-18).
# Hot mints sort first in the batch, refresh at <=60 s, become due
# 45 s after their last attempt regardless of a pre-promotion
# schedule, and retry failures at 15/30/60 s. Same RPC pacing grants;
# batch size unchanged, so free-tier spend does not grow.
# Batch 40: near-gate mints (shared near_gate_sql) record with this
# same hot scheduling class. They already shared the due override,
# tier-1 order and evidence-priority fetch, but their recorded
# schedule used the generic 180 s refresh / 120-900 s backoff, which
# exceeds the 120 s envelope component bound between successes.
PUMPSWAP_HOT_QUOTE_REFRESH_SECONDS = max(
    30, min(60, int(os.getenv("PUMPSWAP_HOT_QUOTE_REFRESH_SECONDS", "60"))))
PUMPSWAP_HOT_QUOTE_DUE_OVERRIDE_SECONDS = 45
PUMPSWAP_HOT_QUOTE_RETRY_BASE_SECONDS = 15
PUMPSWAP_HOT_QUOTE_RETRY_MAX_SECONDS = 60
# Batch 49: a pool account missing on BOTH providers in the same
# dual batch (rpc_account_confirmed_missing) is a proven
# nonexistence, not a transient failure: the derived pool does not
# exist (unmigrated mint, closed pool, or a DexScreener pair the
# canonical derivation cannot name). Retrying it on the failure
# cadence burned ~13 % of all PumpSwap poll attempts on a single
# dead mint (30/239 in 60 min, 2026-12-26). Park it instead: the
# generic park is long, the hot park shorter, and the candidate
# SQL voids the park the moment any PumpSwap quote for the mint
# lands after the verdict (the pool appeared and another producer
# proved it), so a live mint always has a way back.
PUMPSWAP_POOL_MISSING_PARK_SECONDS = max(
    600, int(os.getenv("PUMPSWAP_POOL_MISSING_PARK_SECONDS", "3600")))
PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS = max(
    60, min(600, int(os.getenv(
        "PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS", "300"))))
# Use the protocol maximum CU limit as a conservative cost ceiling until the
# exact transaction builder supplies a simulation-derived limit.
PUMPSWAP_PRIORITY_FEE_CU_LIMIT = 1_400_000
PUMPSWAP_PRIORITY_FEE_PERCENTILE = 90
PUMPSWAP_PRIORITY_FEE_MIN_COMMON_SAMPLES = 8
PUMPSWAP_PRIORITY_FEE_MAX_SAMPLE_AGE_SLOTS = 20
PUMPSWAP_JITO_TIP_POLICY = "not_routed_in_paper"

WSOL_MINT = "So11111111111111111111111111111111111111112"
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROVIDER_MAX_SLOT_GAP = 32


class PumpSwapQuoteError(ValueError):
    pass


class PumpSwapVaultIdentityError(PumpSwapQuoteError):
    """Quote rejected (boost/mayhem) after quorum pool state was read.

    Carries the dual-RPC vault identity observed in that state so the
    caller can persist it for holder-concentration exclusion. The
    pool remains non-quotable exactly as before; identity recording
    makes no extra RPC calls.
    """

    def __init__(self, reason: str, identity: dict):
        super().__init__(reason)
        self.identity = identity


@dataclass(frozen=True)
class PumpSwapSnapshot:
    mint: str
    pool_address: str
    slot: int
    provider_a_slot: int
    provider_b_slot: int
    pool: Any
    base_vault: Any
    quote_vault: Any
    base_mint_owner: str
    base_mint_supply_raw: int
    base_mint_decimals: int
    base_transfer_fee: Token2022TransferFeeConfig | None
    fee_rates: PumpFeeRates
    fee_config_digest: str
    global_config_digest: str
    pool_digest: str
    base_vault_digest: str
    quote_vault_digest: str
    mint_digest: str
    fee_epoch: int
    source_slots: dict[str, dict[str, int]]
    # When the coherent pricing batch started sampling (audit v2:
    # observed_at was stamped at persist time, excluding sampling
    # latency from quote age). Conservative oldest bound.
    sampled_at: datetime | None = None
    # Recovered #690: exact ATA data length for the base mint, sized
    # from the mint bytes of the coherent batch (None when the layout
    # is unsupported: the reserve then stays the labelled blanket).
    base_mint_ata_data_len: int | None = None


@dataclass(frozen=True)
class PumpSwapRoundTripQuote:
    quote_input_raw: int
    buy_base_gross_raw: int
    buy_transfer_fee_raw: int
    base_received_raw: int
    sell_transfer_fee_raw: int
    base_delivered_to_pool_raw: int
    sell_quote_gross_raw: int
    buy_protocol_fee_raw: int
    buy_lp_fee_raw: int
    buy_creator_fee_raw: int
    sell_protocol_fee_raw: int
    sell_lp_fee_raw: int
    sell_creator_fee_raw: int
    sell_quote_net_raw: int
    trading_net_pnl_raw: int
    trading_net_return_bps: int
    fee_rates: PumpFeeRates
    buy_network_fee_raw: int | None
    sell_network_fee_raw: int | None
    buy_priority_fee_raw: int | None
    sell_priority_fee_raw: int | None
    buy_jito_tip_raw: int | None
    sell_jito_tip_raw: int | None
    buy_rent_deposit_raw: int | None
    sell_rent_deposit_raw: int | None
    costs_complete: bool
    all_in_net_pnl_raw: int | None
    rent_deposit_raw: int | None
    rent_recoverable_if_closed_raw: int | None
    rent_recovered_actual_raw: int | None
    cash_required_extra_raw: int | None
    priority_fee_cu_price_micro_lamports: int | None
    priority_fee_compute_unit_limit: int
    priority_fee_common_samples: int
    priority_fee_latest_common_slot: int | None
    priority_fee_error: str | None
    jito_tip_policy: str
    execution_ready: bool
    cash_requirements_complete: bool
    all_in_cash_pnl_raw: int | None
    # Quorum reserve state the quote was computed from, persisted so the
    # envelope can recompute the round trip and sell depth from the same
    # reserves instead of trusting amounts alone (2026-12-18).
    base_reserve_raw: int = 0
    quote_vault_raw: int = 0
    virtual_quote_reserves_raw: int = 0
    protocol_fees_raw: int = 0
    creator_fees_raw: int = 0
    effective_quote_reserves_raw: int = 0
    real_quote_reserves_raw: int = 0
    boost_sigma_raw: int = 0
    buy_impact_pct_gross: str = "0"
    sell_impact_pct_gross: str = "0"
    transfer_fee_bps: int | None = None
    transfer_fee_maximum_raw: int | None = None
    # Batch 26 economic contract (quote estimate, rent reserve
    # semantics, post-buy sell state transition).
    rent_exact: bool = True
    rent_basis: str = "legacy_ata_fixed_size"
    economic_contract: dict = field(default_factory=dict)
    post_buy_sell_proof: dict = field(default_factory=dict)
    # Recovered #690: dual-RPC measured rent provenance when the
    # reserve is the exact size-derived value (else None).
    rent_reserve_provenance: dict | None = None


def _digest(owner: str, data: bytes) -> str:
    return hashlib.sha256(owner.encode() + b"\\0" + data).hexdigest()


def derive_pump_pool_authority(mint: str) -> str:
    """Derive Pump's migration pool-authority PDA from the canonical Pump IDL."""
    from solders.pubkey import Pubkey
    try:
        return str(Pubkey.find_program_address(
            [b"pool-authority", bytes(Pubkey.from_string(mint))],
            Pubkey.from_string(PUMP_PROGRAM_ID),
        )[0])
    except Exception:
        raise PumpSwapQuoteError("pumpswap_pool_authority_input_invalid") from None


def derive_pumpswap_pool_address(*, index: int, creator: str, base_mint: str,
                                 quote_mint: str = WSOL_MINT) -> str:
    from solders.pubkey import Pubkey
    if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index <= 65535:
        raise PumpSwapQuoteError("pumpswap_pool_index_invalid")
    try:
        program = Pubkey.from_string(PUMPSWAP_PROGRAM_ID)
        seeds = [b"pool", index.to_bytes(2, "little"),
                 bytes(Pubkey.from_string(creator)), bytes(Pubkey.from_string(base_mint)),
                 bytes(Pubkey.from_string(quote_mint))]
        return str(Pubkey.find_program_address(seeds, program)[0])
    except Exception:
        raise PumpSwapQuoteError("pumpswap_pool_pda_input_invalid") from None


def _protocol_fee_bps_for_quote(global_cfg) -> int:
    """Return the aggregate protocol rate; buyback is a slice, not an extra fee."""
    if global_cfg.disable_flags & (1 << 3) or global_cfg.disable_flags & (1 << 4):
        raise PumpSwapQuoteError("pumpswap_trading_disabled")
    if (isinstance(global_cfg.protocol_fee_basis_points, bool)
            or not isinstance(global_cfg.protocol_fee_basis_points, int)
            or not 0 <= global_cfg.protocol_fee_basis_points <= 10_000
            or isinstance(global_cfg.buyback_basis_points, bool)
            or not isinstance(global_cfg.buyback_basis_points, int)
            or not 0 <= global_cfg.buyback_basis_points <= 10_000):
        raise PumpSwapQuoteError("pumpswap_fee_rate_invalid")
    return global_cfg.protocol_fee_basis_points


ASSOCIATED_TOKEN_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"


def derive_associated_token_address(owner: str, mint: str,
                                    token_program: str) -> str:
    from solders.pubkey import Pubkey
    return str(Pubkey.find_program_address(
        [bytes(Pubkey.from_string(owner)),
         bytes(Pubkey.from_string(token_program)),
         bytes(Pubkey.from_string(mint))],
        Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID))[0])


def pumpswap_candidate_vaults(mint: str, pool_address: str) -> dict:
    """Candidate vault ATAs known before the pool account is read.

    PumpSwap pool vaults are the pool PDA's associated token
    accounts (verified against production vault identities
    2026-12-19); the base mint's token program is unknown upfront,
    so both programs are candidates and the non-existent one is
    read as agreed-missing in the same batch. Selection after the
    pool decode is exact: the pool's own vault fields must name a
    present candidate, otherwise the caller falls back to the
    two-round coherent read and identity checks stay fail-closed.
    """
    return {
        "base_spl": derive_associated_token_address(
            pool_address, mint, TOKEN_PROGRAM_ID),
        "base_token2022": derive_associated_token_address(
            pool_address, mint, TOKEN_2022_PROGRAM_ID),
        "quote": derive_associated_token_address(
            pool_address, WSOL_MINT, TOKEN_PROGRAM_ID),
    }


async def fetch_pumpswap_snapshot(
    session: aiohttp.ClientSession, *, mint: str,
    rpc_a: str, rpc_b: str, bearer_a: str = "", bearer_b: str = "",
    pool_index: int = 0, max_slot_age: int = PUMPSWAP_PROVIDER_MAX_SLOT_GAP,
    priority: str = "background",
) -> PumpSwapSnapshot:
    """Read pool, vaults, mint and fee accounts twice; require byte-identical state."""
    _validate_rpc_pair(rpc_a, rpc_b)
    pool_authority = derive_pump_pool_authority(mint)
    pool_address = derive_pumpswap_pool_address(
        index=pool_index, creator=pool_authority, base_mint=mint, quote_mint=WSOL_MINT,
    )
    global_address = _pda([b"global_config"], PUMPSWAP_PROGRAM_ID)
    from solders.pubkey import Pubkey
    fee_address = _pda(
        [b"fee_config", bytes(Pubkey.from_string(PUMPSWAP_PROGRAM_ID))],
        PUMP_FEES_PROGRAM_ID,
    )
    # One-round pricing batch (2026-12-19): pool, fee accounts, mint
    # and candidate vault ATAs in a single getMultipleAccounts per
    # provider, instead of discovery + coherent re-read (2 sequential
    # paced grants/provider) that made the quote age at serve exceed
    # the 1.5 s rugpull gate by construction. Same quorum bars.
    candidates = pumpswap_candidate_vaults(mint, pool_address)
    candidate_addresses = list(dict.fromkeys(candidates.values()))
    addresses = [pool_address, global_address, fee_address, mint,
                 *candidate_addresses]
    account_pairs = await fetch_dual_rpc_account_batch(
        session, addresses=addresses, rpc_a=rpc_a, rpc_b=rpc_b,
        bearer_a=bearer_a, bearer_b=bearer_b, max_slot_gap=max_slot_age,
        priority=priority,
        allow_missing=frozenset(candidate_addresses),
        account_classes=("pool", "global_config", "fee_config", "mint",
                         *("candidate_vault",) * len(candidate_addresses)),
    )
    # observed_at is the coherent batch reception time, not sampling
    # start: age at serve then measures only persist+transport, the
    # same honesty bar as the slot quorum (2026-12-19).
    sampled_at = datetime.now(timezone.utc)
    pool_a, pool_b = account_pairs[pool_address]
    global_a, global_b = account_pairs[global_address]
    fee_a, fee_b = account_pairs[fee_address]
    mint_a, mint_b = account_pairs[mint]
    if pool_a.owner != PUMPSWAP_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_pool_owner_mismatch")
    pool = decode_pumpswap_pool(
        pool_a.data, actual_owner=pool_a.owner, address=pool_address,
        expected_base_mint=mint, expected_quote_mint=WSOL_MINT,
    )
    # Plain pools can have negative virtual reserves after v2 fee accrual;
    # boosted pools carry a positive boost sigma (see module docstring).
    # Neither is rejected here: pricing uses effective reserves and the
    # sell payout is checked against real reserves in the quote.
    if pool.index != pool_index or pool.creator != pool_authority:
        raise PumpSwapQuoteError("pumpswap_pool_identity_mismatch")
    # Pool state above is byte-identical dual-RPC quorum, so the base
    # vault identity is proven even when the quote is rejected below.
    vault_identity = {
        "mint": mint, "venue": "pumpswap_pool",
        "authority": pool_address,
        "vault_token_account": pool.base_vault,
        "token_program": None,
        "slot": min(pool_a.slot, pool_b.slot),
        "provider_a_slot": pool_a.slot,
        "provider_b_slot": pool_b.slot,
        "source": "pumpswap_pool_dual_rpc_quorum",
    }
    if pool.virtual_quote_reserves + pool.protocol_fees + pool.creator_fees < 0:
        raise PumpSwapVaultIdentityError(
            "pumpswap_boost_sigma_negative_unproven", vault_identity)
    if pool.is_mayhem_mode or pool.is_cashback_coin:
        raise PumpSwapVaultIdentityError(
            "pumpswap_special_fee_mode_not_supported", vault_identity)
    if global_a.owner != PUMPSWAP_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_global_config_owner_mismatch")
    global_cfg = decode_pumpswap_global_config(global_a.data, actual_owner=global_a.owner)
    protocol_fee_bps = _protocol_fee_bps_for_quote(global_cfg)
    # buyback_basis_points allocates a slice of the aggregate protocol fee;
    # it is not an additional fee. This read-only quote prices the full
    # protocol_fee_basis_points and does not build recipient-account instructions.
    if fee_a.owner != PUMP_FEES_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_fee_config_owner_mismatch")
    fee_cfg = decode_pump_fee_config(fee_a.data, actual_owner=fee_a.owner)

    # Exact candidate selection: the pool's own vault fields must
    # name present candidate ATAs from the same batch. On mismatch
    # (non-ATA vault layout) fall back to the previous two-round
    # coherent re-read with the pool's exact vaults; identity and
    # quorum checks below are unchanged either way, fail-closed.
    base_pair = account_pairs.get(pool.base_vault)
    quote_pair = account_pairs.get(pool.quote_vault)
    if (pool.base_vault in candidate_addresses
            and pool.quote_vault == candidates["quote"]
            and base_pair is not None and base_pair[0] is not None
            and quote_pair is not None and quote_pair[0] is not None):
        coherent = account_pairs
    else:
        LOG.warning(
            "pumpswap_vault_candidate_mismatch mint=%s base_match=%s "
            "quote_match=%s fallback=coherent_reread",
            mint[:10], pool.base_vault in candidate_addresses,
            pool.quote_vault == candidates["quote"])
        coherent = await fetch_dual_rpc_account_batch(
            session,
            addresses=[pool_address, global_address, fee_address, mint,
                       pool.base_vault, pool.quote_vault],
            rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
            min_context_slot=max(pool_a.slot, pool_b.slot),
            max_slot_gap=max_slot_age, priority=priority,
            account_classes=("pool", "global_config", "fee_config",
                             "mint", "base_vault", "quote_vault"),
        )
        sampled_at = datetime.now(timezone.utc)
    pool_a, pool_b = coherent[pool_address]
    global_a, global_b = coherent[global_address]
    fee_a, fee_b = coherent[fee_address]
    mint_a, mint_b = coherent[mint]
    base_a, base_b = coherent[pool.base_vault]
    quote_a, quote_b = coherent[pool.quote_vault]
    if pool_a.owner != PUMPSWAP_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_pool_owner_mismatch")
    coherent_pool = decode_pumpswap_pool(
        pool_a.data, actual_owner=pool_a.owner, address=pool_address,
        expected_base_mint=mint, expected_quote_mint=WSOL_MINT,
    )
    if (coherent_pool.index != pool_index
            or coherent_pool.creator != pool_authority
            or coherent_pool.base_vault != pool.base_vault
            or coherent_pool.quote_vault != pool.quote_vault):
        raise PumpSwapQuoteError("pumpswap_pool_identity_changed")
    pool = coherent_pool
    vault_identity = {
        **vault_identity,
        "slot": min(pool_a.slot, pool_b.slot),
        "provider_a_slot": pool_a.slot,
        "provider_b_slot": pool_b.slot,
    }
    if pool.virtual_quote_reserves + pool.protocol_fees + pool.creator_fees < 0:
        raise PumpSwapVaultIdentityError(
            "pumpswap_boost_sigma_negative_unproven", vault_identity)
    if pool.is_mayhem_mode or pool.is_cashback_coin:
        raise PumpSwapVaultIdentityError(
            "pumpswap_special_fee_mode_not_supported", vault_identity)
    if global_a.owner != PUMPSWAP_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_global_config_owner_mismatch")
    global_cfg = decode_pumpswap_global_config(
        global_a.data, actual_owner=global_a.owner)
    protocol_fee_bps = _protocol_fee_bps_for_quote(global_cfg)
    if fee_a.owner != PUMP_FEES_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_fee_config_owner_mismatch")
    fee_cfg = decode_pump_fee_config(fee_a.data, actual_owner=fee_a.owner)
    base_vault = decode_pumpswap_vault(
        base_a.data, actual_owner=base_a.owner, expected_mint=mint,
        expected_authority=pool_address,
    )
    quote_vault = decode_pumpswap_vault(
        quote_a.data, actual_owner=quote_a.owner, expected_mint=WSOL_MINT,
        expected_authority=pool_address,
    )
    if quote_vault.token_program != TOKEN_PROGRAM_ID:
        raise PumpSwapQuoteError("pumpswap_wsol_vault_program_invalid")
    if mint_a.owner != mint_b.owner or mint_a.data != mint_b.data:
        raise PumpSwapQuoteError("pumpswap_mint_provider_conflict")
    if mint_a.owner not in (TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID):
        raise PumpSwapQuoteError("pumpswap_base_mint_program_unknown")
    if base_vault.token_program != mint_a.owner:
        raise PumpSwapQuoteError("pumpswap_base_vault_token_program_mismatch")
    if mint_a.owner == TOKEN_PROGRAM_ID:
        if len(mint_a.data) != 82 or mint_a.data[45] != 1:
            raise PumpSwapQuoteError("pumpswap_spl_mint_layout_invalid")
        decimals = mint_a.data[44]
        transfer_cfg = None
    else:
        if len(mint_a.data) == 82 and mint_a.data[45] == 1:
            decimals = mint_a.data[44]
            transfer_cfg = None
        else:
            if len(mint_a.data) < 166 or mint_a.data[165] != 1:
                raise PumpSwapQuoteError("pumpswap_token2022_mint_layout_invalid")
            decimals = mint_a.data[44]
            try:
                transfer_cfg = decode_token2022_transfer_fee_config(
                    mint_a.data, actual_owner=mint_a.owner,
                )
            except Exception as exc:
                # Missing transfer-fee extension means a valid zero-tax Token-2022 mint.
                if "extension_missing" not in str(exc):
                    raise
                transfer_cfg = None
    supply = int.from_bytes(mint_a.data[36:44], "little")
    if not 0 <= decimals <= 18 or supply <= 0:
        raise PumpSwapQuoteError("pumpswap_base_mint_supply_invalid")

    # Only Token-2022 mints with an active transfer-fee extension need epoch data.
    fee_epoch = 0
    if transfer_cfg is not None:
        try:
            fee_epoch = await fetch_dual_rpc_epoch(
                session, rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b, priority=priority,
            )
        except PumpFeeEvidenceError as exc:
            raise PumpSwapQuoteError(str(exc)) from None

    # Pool index zero is the canonical Pump migration pool and uses Pump's
    # dynamic FeeConfig tiers. Other pools use explicit GlobalConfig flat fees.
    if quote_vault.amount_raw - pool.protocol_fees - pool.creator_fees < 0:
        raise PumpSwapQuoteError("pumpswap_fee_buckets_exceed_quote_vault")
    effective_quote_reserves = quote_vault.amount_raw + pool.virtual_quote_reserves
    if effective_quote_reserves <= 0:
        raise PumpSwapQuoteError("pumpswap_effective_quote_reserves_invalid")
    market_cap = (effective_quote_reserves * supply) // base_vault.amount_raw if base_vault.amount_raw else 0
    tiers = tuple(FeeTier(
        market_cap_threshold=t.market_cap_lamports_threshold,
        protocol_fee_bps=t.fees.protocol_fee_bps,
        creator_fee_bps=t.fees.creator_fee_bps,
        lp_fee_bps=t.fees.lp_fee_bps,
    ) for t in fee_cfg.fee_tiers)
    flat = PumpFeeRates(
        protocol_fee_bps=protocol_fee_bps,
        creator_fee_bps=pool.creator_fee_bps,
        lp_fee_bps=global_cfg.lp_fee_basis_points,
    )
    try:
        rates = pump_swap_fee_rates(
            protocol_fee_bps, pool.creator_fee_bps,
            global_cfg.lp_fee_basis_points, tiers if tiers else None, flat,
            pool_index == 0, market_cap,
        )
    except Exception:
        raise PumpSwapQuoteError("pumpswap_fee_schedule_invalid") from None
    if pool.coin_creator == "11111111111111111111111111111111":
        rates = replace(rates, creator_fee_bps=0)
    slots = [pool_a.slot, pool_b.slot, global_a.slot, global_b.slot, fee_a.slot, fee_b.slot,
             mint_a.slot, mint_b.slot, base_a.slot, base_b.slot, quote_a.slot, quote_b.slot]
    conservative, observed = min(slots), max(slots)
    if observed - conservative > max_slot_age:
        raise PumpSwapQuoteError("pumpswap_snapshot_stale")
    return PumpSwapSnapshot(
        mint, pool_address, conservative, pool_a.slot, pool_b.slot, pool,
        base_vault, quote_vault, mint_a.owner, supply, decimals, transfer_cfg,
        rates, _digest(fee_a.owner, fee_a.data), _digest(global_a.owner, global_a.data),
        _digest(pool_a.owner, pool_a.data), _digest(base_a.owner, base_a.data),
        _digest(quote_a.owner, quote_a.data), _digest(mint_a.owner, mint_a.data),
        fee_epoch,
        {
            "pool": {"provider_a": pool_a.slot, "provider_b": pool_b.slot},
            "global_config": {"provider_a": global_a.slot, "provider_b": global_b.slot},
            "fee_config": {"provider_a": fee_a.slot, "provider_b": fee_b.slot},
            "mint": {"provider_a": mint_a.slot, "provider_b": mint_b.slot},
            "base_vault": {"provider_a": base_a.slot, "provider_b": base_b.slot},
            "quote_vault": {"provider_a": quote_a.slot, "provider_b": quote_b.slot},
        },
        sampled_at=sampled_at,
        base_mint_ata_data_len=_ata_data_len_fail_soft(
            mint_a.owner, mint_a.data),
    )


async def fetch_pumpswap_snapshot_and_priority(
    session, *, mint: str, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", hot: bool = False,
    timings: dict | None = None,
):
    """Snapshot + priority fee; hot reads priority in parallel.

    Priority writable accounts are known upfront (pool + candidate
    vault ATAs; the non-existent candidate matches no transactions,
    so the sample set is the exact-vault one). The sample-age bar is
    judged post-hoc against the snapshot slot with the unchanged
    20-slot bound. Non-hot keeps the sequential exact-vault read so
    a failed snapshot never spends the priority grant. Returns
    (snapshot, priority_dict_or_None, priority_error_or_None);
    snapshot failures raise exactly as fetch_pumpswap_snapshot.
    Optional timings records snapshot_ms and the post-snapshot
    priority_wait_ms that directly ages the served quote.
    """
    priority = "evidence" if hot else "background"
    priority_task = None
    writable = None
    if hot:
        pool_authority = derive_pump_pool_authority(mint)
        pool_address = derive_pumpswap_pool_address(
            index=0, creator=pool_authority, base_mint=mint,
            quote_mint=WSOL_MINT)
        candidates = pumpswap_candidate_vaults(mint, pool_address)
        writable = list(dict.fromkeys(
            [pool_address, *candidates.values()]))
        priority_task = asyncio.create_task(
            fetch_dual_rpc_priority_fee_quote(
                session, rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b,
                writable_accounts=writable,
                reference_slot=None, priority=priority))
    snapshot_started = time.monotonic()
    try:
        snapshot = await fetch_pumpswap_snapshot(
            session, mint=mint, rpc_a=rpc_a, rpc_b=rpc_b,
            bearer_a=bearer_a, bearer_b=bearer_b, priority=priority)
    except BaseException:
        if timings is not None:
            timings["snapshot"] = int(
                (time.monotonic() - snapshot_started) * 1000)
        if priority_task is not None:
            priority_task.cancel()
        raise
    if timings is not None:
        timings["snapshot"] = int(
            (time.monotonic() - snapshot_started) * 1000)
    priority_wait_started = time.monotonic()

    def finish(priority_fee, priority_error):
        if timings is not None:
            timings["priority_wait"] = int(
                (time.monotonic() - priority_wait_started) * 1000)
        return snapshot, priority_fee, priority_error

    if priority_task is None:
        try:
            priority_fee = await fetch_dual_rpc_priority_fee_quote(
                session, rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b,
                writable_accounts=[
                    snapshot.pool_address,
                    snapshot.pool.base_vault,
                    snapshot.pool.quote_vault,
                ],
                reference_slot=max(snapshot.provider_a_slot,
                                   snapshot.provider_b_slot),
                priority=priority)
            return finish(priority_fee, None)
        except Exception as exc:
            return finish(None, _safe_pumpswap_error(exc))
    try:
        priority_fee = await priority_task
    except Exception as exc:
        return finish(None, _safe_pumpswap_error(exc))
    if (snapshot.pool.base_vault not in writable
            or snapshot.pool.quote_vault not in writable):
        # Priority was sampled for candidate vaults the pool does
        # not use; discarding is fail-closed (quote incomplete),
        # never re-spent in the same cycle.
        return finish(None, "priority_fee_vault_candidate_mismatch")
    reference_slot = max(snapshot.provider_a_slot,
                         snapshot.provider_b_slot)
    if (priority_fee["latest_common_slot"]
            < reference_slot - PUMPSWAP_PRIORITY_FEE_MAX_SAMPLE_AGE_SLOTS):
        return finish(None, "priority_fee_samples_stale")
    return finish(priority_fee, None)

def estimate_priority_fee_from_samples(
    samples_a: list[dict[str, Any]], samples_b: list[dict[str, Any]], *,
    compute_unit_limit: int = PUMPSWAP_PRIORITY_FEE_CU_LIMIT,
    min_common_samples: int = PUMPSWAP_PRIORITY_FEE_MIN_COMMON_SAMPLES,
    reference_slot: int | None = None,
    max_sample_age_slots: int = PUMPSWAP_PRIORITY_FEE_MAX_SAMPLE_AGE_SLOTS,
) -> tuple[int, int, int, int]:
    """Return (micro-lamports/CU, lamports, common sample count, latest slot).

    Only slot-matched samples from both independent RPCs are used. The higher
    provider p90 is charged. Zero is accepted only when both providers supplied
    a complete, sufficiently large common sample set.
    """
    if (isinstance(compute_unit_limit, bool) or not isinstance(compute_unit_limit, int)
            or not 1 <= compute_unit_limit <= 1_400_000
            or isinstance(min_common_samples, bool) or not isinstance(min_common_samples, int)
            or min_common_samples < 1
            or (reference_slot is not None and (
                isinstance(reference_slot, bool) or not isinstance(reference_slot, int)
                or reference_slot <= 0
            ))
            or isinstance(max_sample_age_slots, bool) or not isinstance(max_sample_age_slots, int)
            or max_sample_age_slots < 1):
        raise PumpSwapQuoteError("priority_fee_estimator_config_invalid")

    def index(rows: list[dict[str, Any]]) -> dict[int, int]:
        if not isinstance(rows, list) or not rows or len(rows) > 150:
            raise PumpSwapQuoteError("priority_fee_samples_missing_or_unbounded")
        result: dict[int, int] = {}
        for row in rows:
            if not isinstance(row, dict):
                raise PumpSwapQuoteError("priority_fee_sample_invalid")
            slot, fee = row.get("slot"), row.get("prioritizationFee")
            if (isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0
                    or isinstance(fee, bool) or not isinstance(fee, int) or fee < 0
                    or slot in result):
                raise PumpSwapQuoteError("priority_fee_sample_invalid")
            result[slot] = fee
        return result

    a, b = index(samples_a), index(samples_b)
    common = sorted(set(a).intersection(b))
    if len(common) < min_common_samples:
        raise PumpSwapQuoteError("priority_fee_dual_rpc_common_samples_insufficient")

    def percentile(values: list[int]) -> int:
        positive = sorted(value for value in values if value > 0)
        if not positive:
            return 0
        rank = (PUMPSWAP_PRIORITY_FEE_PERCENTILE * len(positive) + 99) // 100
        return positive[min(len(positive), max(1, rank)) - 1]

    latest_common_slot = common[-1]
    if (reference_slot is not None
            and latest_common_slot < reference_slot - max_sample_age_slots):
        raise PumpSwapQuoteError("priority_fee_samples_stale")
    price = max(
        percentile([a[slot] for slot in common]),
        percentile([b[slot] for slot in common]),
    )
    priority_lamports = (price * compute_unit_limit + 999_999) // 1_000_000
    return price, priority_lamports, len(common), latest_common_slot


async def fetch_dual_rpc_priority_fee_quote(
    session: aiohttp.ClientSession, *, rpc_a: str, rpc_b: str,
    bearer_a: str = "", bearer_b: str = "", writable_accounts: list[str],
    compute_unit_limit: int = PUMPSWAP_PRIORITY_FEE_CU_LIMIT,
    reference_slot: int | None = None, priority: str = "background",
) -> dict[str, int]:
    """Fetch account-scoped priority samples from both RPCs and require quorum."""
    _validate_rpc_pair(rpc_a, rpc_b)
    if (not isinstance(writable_accounts, list) or not writable_accounts
            or len(writable_accounts) > 128
            or any(not isinstance(value, str) or not value for value in writable_accounts)
            or len(set(writable_accounts)) != len(writable_accounts)):
        raise PumpSwapQuoteError("priority_fee_writable_accounts_invalid")
    headers_a = {"Authorization": f"Bearer {bearer_a}"} if bearer_a else {}
    headers_b = {"Authorization": f"Bearer {bearer_b}"} if bearer_b else {}
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getRecentPrioritizationFees",
        "params": [writable_accounts],
    }
    try:
        payload_a, payload_b = await asyncio.gather(
            _post_rpc_json(session, rpc_a, headers_a, request, "priority_fee_rpc_a",
                           priority=priority, caller="priority_fee"),
            _post_rpc_json(session, rpc_b, headers_b, request, "priority_fee_rpc_b",
                           priority=priority, caller="priority_fee"),
        )
    except PumpFeeEvidenceError as exc:
        raise PumpSwapQuoteError(str(exc)) from None
    if not isinstance(payload_a, dict) or payload_a.get("error"):
        raise PumpSwapQuoteError("priority_fee_rpc_a_response_invalid")
    if not isinstance(payload_b, dict) or payload_b.get("error"):
        raise PumpSwapQuoteError("priority_fee_rpc_b_response_invalid")
    price, lamports, count, latest = estimate_priority_fee_from_samples(
        payload_a.get("result"), payload_b.get("result"),
        compute_unit_limit=compute_unit_limit,
        reference_slot=reference_slot,
    )
    return {
        "price_micro_lamports_per_cu": price,
        "priority_fee_lamports": lamports,
        "compute_unit_limit": compute_unit_limit,
        "common_samples": count,
        "latest_common_slot": latest,
    }


async def _read_epoch(session: aiohttp.ClientSession, url: str, bearer: str) -> int:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    async with session.post(
        url, headers=headers,
        json={"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo", "params": []},
    ) as response:
        if response.status != 200:
            raise PumpSwapQuoteError("pumpswap_epoch_rpc_http_error")
        body = await response.json(content_type=None)
    epoch = ((body.get("result") or {}).get("epoch")
             if isinstance(body, dict) else None)
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
        raise PumpSwapQuoteError("pumpswap_epoch_rpc_response_invalid")
    return epoch


def _pda(seeds: list[bytes], program_id: str) -> str:
    from solders.pubkey import Pubkey
    return str(Pubkey.find_program_address(seeds, Pubkey.from_string(program_id))[0])


def _ata_data_len_fail_soft(owner: str, data: bytes) -> int | None:
    """Exact ATA data length for a base mint, or None when the layout
    is unsupported (the rent reserve then stays the labelled blanket
    figure instead of failing the whole quote)."""
    try:
        from .pump_ata_rent import token_account_data_len_for_mint
        size, _extensions = token_account_data_len_for_mint(owner, data)
        return size
    except Exception:
        return None


def _fee(amount: int, bps: int) -> int:
    if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
        raise PumpSwapQuoteError("pumpswap_amount_invalid")
    if isinstance(bps, bool) or not isinstance(bps, int) or not 0 <= bps <= 10_000:
        raise PumpSwapQuoteError("pumpswap_fee_rate_invalid")
    return (amount * bps + 9_999) // 10_000 if amount and bps else 0


def quote_pumpswap_round_trip(
    snapshot: PumpSwapSnapshot, quote_input_raw: int, *,
    buy_network_fee_raw: int | None = None, sell_network_fee_raw: int | None = None,
    buy_priority_fee_raw: int | None = None, sell_priority_fee_raw: int | None = None,
    buy_rent_raw: int | None = None, sell_rent_raw: int | None = None,
    buy_jito_tip_raw: int | None = None, sell_jito_tip_raw: int | None = None,
    ata_rent_evidence: dict | None = None,
) -> PumpSwapRoundTripQuote:
    """Exact-input constant-product estimate with separately itemized fees.

    Network/rent/tip fields are optional. If any is unknown, all-in PnL is
    withheld; trading PnL still includes venue and token transfer fees.
    """
    if isinstance(quote_input_raw, bool) or not isinstance(quote_input_raw, int) or quote_input_raw <= 0:
        raise PumpSwapQuoteError("pumpswap_quote_input_invalid")
    base_reserve = snapshot.base_vault.amount_raw
    virtual_quote = snapshot.pool.virtual_quote_reserves
    protocol_fees = getattr(snapshot.pool, "protocol_fees", 0)
    creator_fees = getattr(snapshot.pool, "creator_fees", 0)
    for value in (base_reserve, snapshot.quote_vault.amount_raw,
                  virtual_quote, protocol_fees, creator_fees):
        if isinstance(value, bool) or not isinstance(value, int):
            raise PumpSwapQuoteError("pumpswap_reserve_state_invalid")
    if protocol_fees < 0 or creator_fees < 0:
        raise PumpSwapQuoteError("pumpswap_reserve_state_invalid")
    # Boost sigma: virtual depth beyond the waiting fee buckets. Zero on
    # plain pools, positive (~17.58 SOL) on graduated boost pools. A
    # negative sigma has no proven semantics; fail closed.
    boost_sigma = virtual_quote + protocol_fees + creator_fees
    if boost_sigma < 0:
        raise PumpSwapQuoteError("pumpswap_boost_sigma_negative_unproven")
    # Spendable quote liquidity: the vault less waiting fee buckets.
    # Effective (pricing) reserves are real reserves plus the sigma.
    real_quote_reserve = (
        snapshot.quote_vault.amount_raw - protocol_fees - creator_fees)
    if real_quote_reserve < 0:
        raise PumpSwapQuoteError("pumpswap_fee_buckets_exceed_quote_vault")
    quote_reserve = snapshot.quote_vault.amount_raw + virtual_quote
    if base_reserve <= 0 or quote_reserve <= 0:
        raise PumpSwapQuoteError("pumpswap_pool_effective_reserves_zero")
    if (getattr(snapshot.pool, "is_mayhem_mode", False)
            or getattr(snapshot.pool, "is_cashback_coin", False)):
        raise PumpSwapQuoteError("pumpswap_special_fee_mode_not_supported")
    rates = snapshot.fee_rates
    buy_protocol = _fee(quote_input_raw, rates.protocol_fee_bps)
    buy_lp = _fee(quote_input_raw, rates.lp_fee_bps)
    buy_creator = _fee(quote_input_raw, rates.creator_fee_bps)
    buy_total = buy_protocol + buy_lp + buy_creator
    # The LP fee remains in the pool reserves. Only protocol and creator fees
    # are excluded from effective reserves (v2 keeps them in the vault and
    # offsets them with negative virtual_quote_reserves).
    pool_quote_in = quote_input_raw - buy_protocol - buy_creator
    if pool_quote_in <= 0 or buy_total >= quote_input_raw:
        raise PumpSwapQuoteError("pumpswap_buy_fees_exceed_input")
    buy_base_gross = (base_reserve * pool_quote_in) // (quote_reserve + pool_quote_in)
    if buy_base_gross <= 0 or buy_base_gross >= base_reserve:
        raise PumpSwapQuoteError("pumpswap_buy_output_invalid")
    buy_transfer = 0
    if snapshot.base_transfer_fee is not None:
        buy_transfer = calculate_transfer_fee(
            buy_base_gross, snapshot.base_transfer_fee.for_epoch(snapshot.fee_epoch),
        )
    base_received = buy_base_gross - buy_transfer
    sell_transfer = 0
    if snapshot.base_transfer_fee is not None:
        sell_transfer = calculate_transfer_fee(
            base_received, snapshot.base_transfer_fee.for_epoch(snapshot.fee_epoch),
        )
    pool_base_in = base_received - sell_transfer
    if pool_base_in <= 0 or pool_base_in >= base_reserve:
        raise PumpSwapQuoteError("pumpswap_sell_input_invalid")
    post_buy_base_reserve = base_reserve - buy_base_gross
    post_buy_quote_reserve = quote_reserve + pool_quote_in
    if post_buy_base_reserve <= 0:
        raise PumpSwapQuoteError("pumpswap_post_buy_base_reserve_invalid")
    sell_quote_gross = (
        post_buy_quote_reserve * pool_base_in
    ) // (post_buy_base_reserve + pool_base_in)
    # The sell is priced on effective reserves (boost sigma included)
    # but paid from the vault: gross outflow must fit the real reserves
    # after the buy leg. The buy adds pool_quote_in to real reserves
    # (vault += input - buyback slice, buckets += protocol - buyback
    # slice + creator, so real += input - protocol - creator exactly).
    # A larger sell is not capped or synthesised; it fails closed.
    # (In a same-size round trip the sell gross is bounded by the buy
    # input, so this binds sell-only/depth reuse, not the round trip.)
    if sell_quote_gross > real_quote_reserve + pool_quote_in:
        raise PumpSwapQuoteError("pumpswap_sell_exceeds_real_quote_reserves")
    # Gross impacts, same definition as the bonding-curve producer:
    # buy effective price vs pre-buy spot, sell effective price vs
    # post-buy spot, both on effective reserves before venue fees on
    # the sell leg (fees are charged in the round-trip cost).
    spot = Decimal(quote_reserve) / Decimal(base_reserve)
    buy_effective = Decimal(quote_input_raw) / Decimal(buy_base_gross)
    buy_impact = max(Decimal(0), (buy_effective / spot - 1) * 100)
    post_buy_spot = (
        Decimal(post_buy_quote_reserve) / Decimal(post_buy_base_reserve))
    sell_effective = Decimal(sell_quote_gross) / Decimal(pool_base_in)
    sell_impact = max(
        Decimal(0), (1 - sell_effective / post_buy_spot) * 100)
    sell_protocol = _fee(sell_quote_gross, rates.protocol_fee_bps)
    sell_lp = _fee(sell_quote_gross, rates.lp_fee_bps)
    sell_creator = _fee(sell_quote_gross, rates.creator_fee_bps)
    sell_total = sell_protocol + sell_lp + sell_creator
    if sell_total >= sell_quote_gross:
        raise PumpSwapQuoteError("pumpswap_sell_fees_exceed_output")
    sell_quote_net = sell_quote_gross - sell_total
    pnl = sell_quote_net - quote_input_raw
    trading_return = (pnl * 10_000) // quote_input_raw
    execution_costs = (buy_network_fee_raw, sell_network_fee_raw, buy_priority_fee_raw,
                       sell_priority_fee_raw, buy_jito_tip_raw, sell_jito_tip_raw)
    # Batch 26: a Token-2022 base mint cannot assert the legacy ATA
    # rent as exact; reserve conservatively and label it.
    # Recovered #690: with dual-RPC measured evidence the buy-leg
    # reserve is the exact size-derived value for the base mint's
    # ATA (PumpSwap's own accounting fields; only the measurement
    # primitive is shared with the curve route).
    rent = rent_assessment(
        getattr(snapshot, "base_mint_owner", None),
        measured_reserve_lamports=(
            ata_rent_evidence["rent_reserve_lamports"]
            if ata_rent_evidence is not None else None),
        measured_account_data_len=(
            ata_rent_evidence["account_data_len"]
            if ata_rent_evidence is not None else None),
    )
    if ata_rent_evidence is not None:
        buy_rent_raw = ata_rent_evidence["rent_reserve_lamports"]
    elif buy_rent_raw is not None \
            and rent["rent_basis"].startswith("token_2022"):
        buy_rent_raw = max(
            buy_rent_raw, rent["ata_rent_deposit_lamports"])
    rent_values = (buy_rent_raw, sell_rent_raw)
    costs_complete = all(v is not None for v in execution_costs)
    if costs_complete and any(isinstance(v, bool) or not isinstance(v, int) or v < 0
                              for v in execution_costs):
        raise PumpSwapQuoteError("pumpswap_execution_cost_invalid")
    if any(v is not None and (isinstance(v, bool) or not isinstance(v, int) or v < 0)
           for v in rent_values):
        raise PumpSwapQuoteError("pumpswap_rent_deposit_invalid")
    all_in_pnl = pnl - sum(execution_costs) if costs_complete else None
    rent_complete = all(v is not None for v in rent_values)
    rent_deposit = sum(rent_values) if rent_complete else None
    cash_complete = costs_complete and rent_complete
    cash_required = (sum(execution_costs) + rent_deposit
                     if cash_complete else None)
    # This is a conservative cash-reserve view: refundable rent is treated as
    # unavailable cash until an actual close/refund is reconciled. It is not
    # the economic PnL and must never be reported as realized rent loss.
    all_in_cash_pnl = (
        pnl - sum(execution_costs) - rent_deposit
        if cash_complete else None
    )
    return PumpSwapRoundTripQuote(
        quote_input_raw, buy_base_gross, buy_transfer, base_received,
        sell_transfer, pool_base_in, sell_quote_gross,
        buy_protocol, buy_lp, buy_creator, sell_protocol, sell_lp,
        sell_creator, sell_quote_net, pnl, trading_return, rates,
        buy_network_fee_raw, sell_network_fee_raw,
        buy_priority_fee_raw, sell_priority_fee_raw,
        buy_jito_tip_raw, sell_jito_tip_raw,
        buy_rent_raw, sell_rent_raw,
        costs_complete, all_in_pnl, rent_deposit,
        rent_deposit if rent["rent_exact"] else None, None, cash_required,
        None, PUMPSWAP_PRIORITY_FEE_CU_LIMIT, 0, None, None,
        PUMPSWAP_JITO_TIP_POLICY, False,
        cash_complete, all_in_cash_pnl,
        base_reserve, snapshot.quote_vault.amount_raw, virtual_quote,
        protocol_fees, creator_fees, quote_reserve, real_quote_reserve,
        boost_sigma, str(buy_impact), str(sell_impact),
        (snapshot.base_transfer_fee.for_epoch(snapshot.fee_epoch).basis_points
         if snapshot.base_transfer_fee is not None else None),
        (snapshot.base_transfer_fee.for_epoch(snapshot.fee_epoch).maximum_fee
         if snapshot.base_transfer_fee is not None else None),
        rent_exact=rent["rent_exact"],
        rent_basis=rent["rent_basis"],
        economic_contract=economic_contract(
            {
                "buy_network_fee_lamports": buy_network_fee_raw,
                "sell_network_fee_lamports": sell_network_fee_raw,
                "buy_priority_fee_lamports": buy_priority_fee_raw,
                "sell_priority_fee_lamports": sell_priority_fee_raw,
                "buy_jito_tip_lamports": buy_jito_tip_raw,
                "sell_jito_tip_lamports": sell_jito_tip_raw,
            },
            token_program=getattr(snapshot, "base_mint_owner", None),
            measured_reserve_lamports=(
                ata_rent_evidence["rent_reserve_lamports"]
                if ata_rent_evidence is not None else None),
            measured_account_data_len=(
                ata_rent_evidence["account_data_len"]
                if ata_rent_evidence is not None else None),
        ),
        rent_reserve_provenance=ata_rent_evidence,
        post_buy_sell_proof=post_buy_sell_proof(
            pre_buy_quote_reserve=quote_reserve,
            pre_buy_token_reserve=base_reserve,
            post_buy_quote_reserve=post_buy_quote_reserve,
            post_buy_token_reserve=post_buy_base_reserve,
            tokens_received_raw=base_received,
            sell_token_input_raw=pool_base_in,
            sell_quote_gross_lamports=sell_quote_gross,
            real_quote_reserve_after_buy=real_quote_reserve + pool_quote_in,
        ),
    )


async def persist_pool_vault_identity(conn, identity: dict) -> None:
    from .vault_identity import VENUE_POOL, persist_vault_identity
    await persist_vault_identity(
        conn, mint=identity["mint"], venue=VENUE_POOL,
        authority=identity["authority"],
        vault_token_account=identity.get("vault_token_account"),
        token_program=identity.get("token_program"),
        slot=identity["slot"],
        provider_a_slot=identity.get("provider_a_slot"),
        provider_b_slot=identity.get("provider_b_slot"),
        source=identity.get("source") or "pumpswap_pool_dual_rpc_quorum",
    )


async def persist_pumpswap_quote(conn, snapshot: PumpSwapSnapshot, quote: PumpSwapRoundTripQuote) -> int:
    payload = json.dumps(asdict(quote), default=lambda v: v.value if hasattr(v, "value") else str(v),
                         sort_keys=True, separators=(",", ":"))
    row = await conn.fetchrow(
        """INSERT INTO pumpfun_pumpswap_quotes
           (mint,pool_address,slot,quote_input_raw,quote_payload,fee_provenance,observed_at)
           VALUES($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7) RETURNING quote_id""",
        snapshot.mint, snapshot.pool_address, snapshot.slot, quote.quote_input_raw,
        payload, json.dumps({
            "fee_config_digest": snapshot.fee_config_digest,
            "global_config_digest": snapshot.global_config_digest,
            "pool_digest": snapshot.pool_digest,
            "base_vault_digest": snapshot.base_vault_digest,
            "quote_vault_digest": snapshot.quote_vault_digest,
            "mint_digest": snapshot.mint_digest,
            "base_mint_owner": snapshot.base_mint_owner,
            "base_reserve_raw": str(quote.base_reserve_raw),
            "quote_vault_raw": str(quote.quote_vault_raw),
            "virtual_quote_reserves_raw": str(quote.virtual_quote_reserves_raw),
            "protocol_fees_raw": str(quote.protocol_fees_raw),
            "creator_fees_raw": str(quote.creator_fees_raw),
            "effective_quote_reserves_raw": str(quote.effective_quote_reserves_raw),
            "real_quote_reserves_raw": str(quote.real_quote_reserves_raw),
            "boost_sigma_raw": str(quote.boost_sigma_raw),
            "provider_a_slot": snapshot.provider_a_slot,
            "provider_b_slot": snapshot.provider_b_slot,
            "source_slots": snapshot.source_slots,
        }, sort_keys=True, separators=(",", ":")),
        getattr(snapshot, "sampled_at", None) or datetime.now(timezone.utc),
    )
    await persist_pool_vault_identity(conn, {
        "mint": snapshot.mint, "authority": snapshot.pool_address,
        "vault_token_account": getattr(snapshot.pool, "base_vault", None),
        "token_program": snapshot.base_mint_owner,
        "slot": snapshot.slot,
        "provider_a_slot": snapshot.provider_a_slot,
        "provider_b_slot": snapshot.provider_b_slot,
        "source": "pumpswap_pool_dual_rpc_quorum",
    })
    now = datetime.now(timezone.utc)
    await conn.execute(
        """INSERT INTO wallet_graph_nodes
           (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
           VALUES($1,'token',$1,$2,$2,'pumpfun-pumpswap-rpc')
           ON CONFLICT(entity_id) DO UPDATE SET last_seen_at=GREATEST(
             wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),updated_at=now()""",
        snapshot.mint, now,
    )
    await conn.execute(
        """INSERT INTO wallet_graph_nodes
           (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
           VALUES($1,'pool',$1,$2,$2,'pumpfun-pumpswap-rpc')
           ON CONFLICT(entity_id) DO UPDATE SET last_seen_at=GREATEST(
             wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),updated_at=now()""",
        snapshot.pool_address, now,
    )
    await conn.execute(
        """INSERT INTO wallet_graph_edges
           (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
           VALUES($1,$2,'trades_in',$3,$3,0,0.95)
           ON CONFLICT(from_entity_id,to_entity_id,relation) DO UPDATE SET
             last_seen_at=GREATEST(wallet_graph_edges.last_seen_at,EXCLUDED.last_seen_at),
             confidence=GREATEST(wallet_graph_edges.confidence,EXCLUDED.confidence)""",
        snapshot.mint, snapshot.pool_address, now,
    )
    return int(row["quote_id"])


def _pumpswap_quote_retry_delay(result: str, failures: int,
                                hot: bool = False) -> int:
    """Bound retries; 429s start sooner but still back off exponentially.

    Hot mints refresh inside the 120 s envelope component bound and
    retry transient conflicts within the lease instead of the generic
    120-900 s backoff.
    """
    if result == "ok":
        return (PUMPSWAP_HOT_QUOTE_REFRESH_SECONDS if hot
                else PUMPSWAP_QUOTE_REFRESH_SECONDS)
    if result == "rpc_account_confirmed_missing":
        # Batch 49: dual-proven pool nonexistence parks the mint
        # (see constants). It is not counted into the exponential
        # failure ladder; the park IS the schedule.
        return (PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS if hot
                else PUMPSWAP_POOL_MISSING_PARK_SECONDS)
    if hot:
        # Batch 43: the transient slot-timing class (fee-account
        # state conflicts, slot gaps, limiter deadline expiries) is
        # a per-attempt timing lottery on active pools, not a
        # decaying failure: retry it on the flat base delay so a
        # hot/near-gate mint keeps drawing attempts inside the
        # 120 s component bound instead of spacing them 30/60 s
        # apart after expensive failed fetches. Other hot failures
        # keep the bounded exponent.
        if is_transient_slot_timing_result(result):
            return PUMPSWAP_HOT_QUOTE_RETRY_BASE_SECONDS
        exponent = min(max(failures - 1, 0), 2)
        return min(PUMPSWAP_HOT_QUOTE_RETRY_MAX_SECONDS,
                   PUMPSWAP_HOT_QUOTE_RETRY_BASE_SECONDS * (2 ** exponent))
    base = 30 if "429" in result or "rate_limit" in result else PUMPSWAP_QUOTE_RETRY_BASE_SECONDS
    exponent = min(max(failures - 1, 0), 3)
    return min(PUMPSWAP_QUOTE_RETRY_MAX_SECONDS, base * (2 ** exponent))


def _safe_pumpswap_error(exc: Exception) -> str:
    import re
    value = str(exc).strip().lower().split(":", 1)[0]
    if 1 <= len(value) <= 96 and re.fullmatch(r"[a-z0-9_]+", value):
        return value
    return type(exc).__name__.lower()


async def record_pumpswap_quote_poll_result(pool, mint: str, result: str,
                                             hot: bool = False) -> None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            previous = await conn.fetchval(
                "SELECT consecutive_failures FROM pumpswap_quote_poll_state WHERE mint=$1 FOR UPDATE",
                mint,
            )
            failures = 0 if result == "ok" else min(int(previous or 0) + 1, 8)
            delay = _pumpswap_quote_retry_delay(result, failures, hot=hot)
            await conn.execute(
                """INSERT INTO pumpswap_quote_poll_state
                   (mint,last_attempt_at,next_attempt_at,consecutive_failures,last_result)
                   VALUES($1,now(),now()+$2*interval '1 second',$3,$4)
                   ON CONFLICT(mint) DO UPDATE SET
                     last_attempt_at=EXCLUDED.last_attempt_at,
                     next_attempt_at=EXCLUDED.next_attempt_at,
                     consecutive_failures=EXCLUDED.consecutive_failures,
                     last_result=EXCLUDED.last_result,updated_at=now()""",
                mint, delay, failures, result,
            )


_record_pumpswap_quote_poll_result = record_pumpswap_quote_poll_result


def validate_quote_size_config() -> None:
    """Fail fast unless PUMPSWAP_QUOTE_SIZE_SOL is a finite 0.001-5 SOL size.

    The quote size is deterministic env config: a bad value can never become
    good by retrying, so validate it at collector startup (worker.py) instead
    of letting the background-task supervisor log and recreate this loop
    every few seconds forever. The loop still calls this first, as
    defence-in-depth for direct callers.
    """
    if (not PUMPSWAP_QUOTE_SIZE_SOL.is_finite()
            or not Decimal("0.001") <= PUMPSWAP_QUOTE_SIZE_SOL <= Decimal("5")):
        raise RuntimeError("PUMPSWAP_QUOTE_SIZE_SOL_must_be_between_0.001_and_5")


# Shared producer priority (2026-12-18): hot first, then
# maturity-reachable complete awaiting, maturity-reachable partial
# awaiting, then the snapshot universe. The old universe was
# fresh-snapshot (<=180 s) pumpswap pairs plus hot mints only, so a
# mature awaiting mint whose snapshot aged past 180 s was excluded
# from this producer entirely and could never become quotable for
# the router. Awaiting mints now enter from the queue itself
# (snapshot freshness is not a quote input; the quote re-reads pool
# state dual-RPC). Proven activity (liquid-pair buys_m5) ranks
# inside each tier. Batch size and pacing unchanged.
#
# Single owner by proven venue (2026-12-23 batch 3): the awaiting
# branch admitted every queue mint, so curve-venue mints burned
# dual-RPC grants here on pool reads that could only fail, and
# this loop's cross-record then overwrote the curve owner's poll
# schedule. Awaiting mints now enter only with proven PumpSwap
# venue: a persisted dual-RPC PumpSwap quote or a proven pool
# vault identity (graduation is irreversible; the curve producer
# discovers it and persists the first quote, then ownership moves
# here). Fresh pumpswap snapshots remain a discovery branch.
PUMPSWAP_QUOTE_CANDIDATE_SQL = f"""WITH eligible AS (
     SELECT token_mint,MAX(observed_at) AS latest
     FROM collector_market_snapshots
     WHERE dex_id='pumpswap' AND target_is_base=TRUE
       AND quote_token_address=$1
       AND liquidity_quote>=0.05 AND liquidity_usd>=50
       AND observed_at>=now()-interval '180 seconds'
     GROUP BY token_mint
   ), universe AS (
     SELECT token_mint AS mint,latest FROM eligible
     UNION ALL
     SELECT q.mint,NULL::timestamptz AS latest
     FROM paper_candidate_queue q
     WHERE q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')
       AND (EXISTS (SELECT 1 FROM pumpfun_pumpswap_quotes pq
                    WHERE pq.mint=q.mint)
            OR EXISTS (SELECT 1
                       FROM collector_venue_vault_observations v
                       WHERE v.mint=q.mint
                         AND v.venue='pumpswap_pool'))
   ), candidates AS (
     SELECT u.mint,MAX(u.latest) AS latest,
            COALESCE(MAX(CASE WHEN c.candidate_state='awaiting_engine_input'
                              THEN 1 ELSE 0 END),0)=1 AS is_hot,
            MAX(c.candidate_state) AS candidate_state
     FROM universe u
     LEFT JOIN paper_candidate_queue c ON c.mint=u.mint
     GROUP BY u.mint
   )
   SELECT cand.mint,cand.is_hot,
          COALESCE({near_gate_sql('c')},FALSE)
            AS is_near_gate
   FROM candidates cand
   LEFT JOIN paper_candidate_queue c ON c.mint=cand.mint
   LEFT JOIN token_launches l ON l.mint=cand.mint
   LEFT JOIN pumpswap_quote_poll_state p ON p.mint=cand.mint
   LEFT JOIN pump_quote_poll_state s ON s.mint=cand.mint
   WHERE (s.mint IS NULL OR s.claim_expires_at IS NULL
          OR s.claim_expires_at<=now())
     -- Source-aware shared guard: a decision-endpoint attempt
     -- pushed the shared next_attempt_at +90 s; this loop's 30 s
     -- hot due-override must not re-spend that mint early.
     AND (s.mint IS NULL
          OR s.last_attempt_source IS DISTINCT FROM 'decision_endpoint'
          OR s.next_attempt_at<=now())
     AND (p.mint IS NULL OR p.next_attempt_at<=now()
      -- Batch 49 return path: a quote that landed after a
      -- confirmed-missing verdict proves the pool now exists
      -- (e.g. graduation discovered by the curve producer), so
      -- the park is void and this poller resumes at once.
      OR EXISTS (SELECT 1 FROM pumpfun_pumpswap_quotes pq3
                 WHERE pq3.mint=p.mint
                   AND pq3.observed_at>p.last_attempt_at)
      OR ((cand.is_hot
           -- Batch 27 near-gate pre-warm shares hot due override.
           OR ({near_gate_sql('c')}))
          AND p.last_attempt_at
            <= now()-interval '{PUMPSWAP_HOT_QUOTE_DUE_OVERRIDE_SECONDS} seconds'
          -- Batch 49: the hot due override must not defeat the
          -- confirmed-missing park; a dual-proven nonexistent
          -- pool gains nothing from a 45 s re-check.
          AND p.last_result IS DISTINCT FROM
            'rpc_account_confirmed_missing'))
   ORDER BY CASE
              WHEN cand.is_hot THEN 0
              WHEN {near_gate_sql('c')} THEN 1
              WHEN cand.candidate_state='awaiting_evidence'
                   AND l.completeness='complete'
                   AND l.created_slot IS NOT NULL
                   AND l.created_at IS NOT NULL
                   AND {maturity_reachable_sql('c', 'l')} THEN 2
              WHEN cand.candidate_state='awaiting_evidence'
                   AND {maturity_reachable_sql('c', 'l')} THEN 3
              WHEN cand.candidate_state='awaiting_evidence' THEN 4
              ELSE 5 END,
            {activity_buys_m5_sql('c')} DESC NULLS LAST,
            p.last_attempt_at ASC NULLS FIRST,cand.latest DESC NULLS LAST,
            cand.mint ASC
   LIMIT $2"""


async def pumpswap_quote_loop(pool) -> None:
    """Quote graduated PumpSwap SOL pools discovered from live market snapshots.

    This is deliberately separate from the bonding-curve launch scheduler:
    graduated pool mints often have no complete token_launches row, so deriving
    the PumpSwap universe only from token_launches silently starves this path.
    Market snapshots select candidates only; all quote state and fees are then
    re-read from two independent RPC providers.
    """
    validate_quote_size_config()
    timeout = aiohttp.ClientTimeout(total=15)
    connector = aiohttp.TCPConnector(limit=8, ttl_dns_cache=300)
    # Two mints in flight (2026-12-19): grants stay paced by the
    # shared limiter, so this only overlaps grant waits instead of
    # serializing the hot pair behind each other's pacing.
    semaphore = asyncio.Semaphore(2)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        while True:
            cycle_started = time.monotonic()
            try:
                rpc_a = os.getenv("SOLANA_PROVIDER_A_HTTP", "").strip()
                rpc_b = os.getenv("SOLANA_PROVIDER_B_HTTP", "").strip()
                if not rpc_a or not rpc_b:
                    LOG.error("pumpswap_quote_rpc_configuration_missing")
                    await asyncio.sleep(PUMPSWAP_QUOTE_POLL_SECONDS)
                    continue
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        PUMPSWAP_QUOTE_CANDIDATE_SQL,
                        WSOL_MINT, PUMPSWAP_QUOTE_BATCH,
                    )

                async def observe(mint: str, is_hot: bool,
                                  is_near_gate: bool = False) -> None:
                    async with semaphore:
                        observe_started = time.monotonic()
                        outcome = "ok"
                        # Shared atomic claim before any RPC
                        # (2026-12-19): curve poller / decision
                        # endpoint / this loop can never spend
                        # dual-RPC grants on the same mint at once.
                        from .pumpfun_curve_quotes import (
                            QUOTE_CLAIM_HELD, claim_quote_fetch,
                            release_quote_claim)
                        try:
                            claim_token = await claim_quote_fetch(
                                pool, mint, source="pumpswap_poller")
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            claim_token = None
                            outcome = "quote_claim_unavailable"
                        if outcome == "quote_claim_unavailable" \
                                or claim_token is None:
                            if outcome == "ok":
                                outcome = QUOTE_CLAIM_HELD
                            from .acceptance import record_acceptance_event
                            await record_acceptance_event(
                                pool, kind="quote_attempt", mint=mint,
                                venue="pumpswap", source="poller",
                                outcome=outcome,
                                fetch_ms=int((time.monotonic()
                                              - observe_started) * 1000),
                                reused=False,
                                duplicate=outcome == QUOTE_CLAIM_HELD,
                                detail={"hot": is_hot})
                            return
                        try:
                            try:
                                snapshot, priority, priority_error = (
                                    await fetch_pumpswap_snapshot_and_priority(
                                        session, mint=mint, rpc_a=rpc_a,
                                        rpc_b=rpc_b,
                                        bearer_a=os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip(),
                                        bearer_b=os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip(),
                                        # Batch 32: near-gate pre-warm
                                        # shares evidence priority;
                                        # scheduling stays non-hot.
                                        hot=is_hot or is_near_gate))
                            except PumpSwapVaultIdentityError as identity_exc:
                                async with pool.acquire() as conn:
                                    await persist_pool_vault_identity(
                                        conn, identity_exc.identity)
                                raise
                            if priority_error is not None:
                                raise PumpSwapQuoteError(priority_error)
                            quote_input_raw = int(
                                (PUMPSWAP_QUOTE_SIZE_SOL * Decimal(1_000_000_000)).to_integral_value(
                                    rounding=ROUND_CEILING
                                )
                            )
                            # Recovered #690: exact dual-RPC rent
                            # for the base mint's ATA size when the
                            # snapshot sized it; cached per size, so
                            # this is normally a cache hit. Failure
                            # keeps the labelled blanket reserve.
                            ata_rent_evidence = None
                            if snapshot.base_mint_ata_data_len is not None:
                                try:
                                    from .pump_ata_rent import (
                                        fetch_dual_rpc_rent_reserve_for_size)
                                    ata_rent_evidence = (
                                        await fetch_dual_rpc_rent_reserve_for_size(
                                            session,
                                            token_program=snapshot.base_mint_owner,
                                            data_len=snapshot.base_mint_ata_data_len,
                                            rpc_a=rpc_a, rpc_b=rpc_b,
                                            bearer_a=os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip(),
                                            bearer_b=os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip(),
                                            priority="evidence" if (is_hot or is_near_gate) else "background",
                                        )
                                    )
                                except Exception as rent_exc:
                                    LOG.warning(
                                        "pumpswap_ata_rent_reserve_unavailable "
                                        "mint=%s reason=%s",
                                        mint[:10],
                                        _safe_pumpswap_error(rent_exc))
                            quote = quote_pumpswap_round_trip(
                                snapshot, quote_input_raw,
                                buy_network_fee_raw=BASE_FEE_LAMPORTS_PER_SIGNATURE,
                                sell_network_fee_raw=BASE_FEE_LAMPORTS_PER_SIGNATURE,
                                buy_priority_fee_raw=priority["priority_fee_lamports"],
                                sell_priority_fee_raw=priority["priority_fee_lamports"],
                                buy_jito_tip_raw=0, sell_jito_tip_raw=0,
                                buy_rent_raw=ATA_RENT_EXEMPT_LAMPORTS, sell_rent_raw=0,
                                ata_rent_evidence=ata_rent_evidence,
                            )
                            quote = replace(
                                quote,
                                priority_fee_cu_price_micro_lamports=priority["price_micro_lamports_per_cu"],
                                priority_fee_compute_unit_limit=priority["compute_unit_limit"],
                                priority_fee_common_samples=priority["common_samples"],
                                priority_fee_latest_common_slot=priority["latest_common_slot"],
                            )
                            async with pool.acquire() as conn:
                                async with conn.transaction():
                                    await persist_pumpswap_quote(conn, snapshot, quote)
                        except asyncio.CancelledError:
                            try:
                                await release_quote_claim(
                                    pool, mint, claim_token)
                            except Exception:
                                pass
                            raise
                        except Exception as exc:
                            outcome = _safe_pumpswap_error(exc)
                            LOG.warning("pumpswap_quote_unavailable mint=%s reason=%s",
                                        mint[:10], outcome)
                        # Batch 40: near-gate records with the
                        # hot scheduling class. Selection already
                        # treated near-gate as hot-class (due
                        # override, tier-1 order, evidence-priority
                        # fetch), but the recorded schedule used the
                        # generic class: success refreshed at 180 s
                        # (past the 120 s envelope component bound)
                        # and failures backed off 120-900 s, so a
                        # near-gate quote aged out between successes
                        # (measured near-gate ages 100-150 s with
                        # next_attempt 200+ s out). Same batch size
                        # and pacing grants; only the per-mint
                        # schedule class changes.
                        await _record_pumpswap_quote_poll_result(
                            pool, mint, outcome,
                            hot=is_hot or is_near_gate)
                        from .acceptance import record_acceptance_event
                        await record_acceptance_event(
                            pool, kind="quote_attempt", mint=mint,
                            venue="pumpswap", source="poller",
                            outcome="served_fresh" if outcome == "ok" else outcome,
                            fetch_ms=int((time.monotonic() - observe_started) * 1000),
                            reused=False, detail={"hot": is_hot,
                                                  "near_gate": is_near_gate})
                        # Cross-record only terminal verdicts
                        # (2026-12-23 batch 3): a special-fee /
                        # non-SOL verdict must be visible to
                        # KNOWN_NONQUOTABLE from either table, but
                        # recording ok/transient outcomes here
                        # overwrote the curve owner's poll schedule
                        # (next_attempt_at, failures, source) with
                        # this loop's cadence. Non-terminal: just
                        # release our claim so neither producer is
                        # blocked by its TTL; the shared claim plus
                        # each owner's own poll state bound spend.
                        try:
                            from .pumpfun_curve_quotes import (
                                record_quote_poll_result,
                                release_quote_claim)
                            if is_terminal_quote_outcome(outcome):
                                await record_quote_poll_result(
                                    pool, mint, outcome, hot=is_hot,
                                    source="pumpswap_poller",
                                    claim_token=claim_token)
                            else:
                                await release_quote_claim(
                                    pool, mint, claim_token)
                        except Exception:
                            LOG.warning(
                                "curve_poll_state_cross_record_failed "
                                "mint=%s", mint[:10])

                await asyncio.gather(*(
                    observe(row["mint"], bool(row["is_hot"]),
                            bool(row["is_near_gate"])) for row in rows))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("pumpswap_quote_cycle_failed error=%s", _safe_pumpswap_error(exc))
            # Period-bound (audit v2): sleeping the full poll interval
            # after a ~20 s fetch made the hot quote period ~50 s and
            # its age 50-55 s. Same grant budget per cycle; the cycle
            # period is now the poll interval, not interval+fetch.
            await asyncio.sleep(max(
                0.0, PUMPSWAP_QUOTE_POLL_SECONDS
                - (time.monotonic() - cycle_started)))


async def start_pumpswap_quote_task(pool) -> asyncio.Task:
    return asyncio.create_task(pumpswap_quote_loop(pool), name="pumpfun-pumpswap-quotes")
