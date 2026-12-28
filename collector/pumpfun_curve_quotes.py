"""Read-only, dual-RPC Pump bonding-curve and graduation quote observer.

Net quote payloads include the observed Pump fee schedule, Token-2022 transfer
fees, explicitly observed network costs, account-scoped dual-RPC priority-fee
estimates and a dual-RPC ATA rent reserve sized from the mint's own layout
(recovered #690; exact when measured, a labelled conservative reserve
otherwise). The quote is wallet-agnostic, so ATA existence and actual
deposits remain unknown; the reserve assumes a missing ATA and is reserved
capital, never a cost. No transaction is built or simulated, so these
observations are never executable orders or fills.
"""
from __future__ import annotations

import asyncio
import base64
import contextvars
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, replace
from functools import lru_cache
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING
from typing import Any

import aiohttp
import asyncpg
from solders.pubkey import Pubkey
from .pump_fee_quote_integration import (
    fetch_bonding_curve_fee_schedule, persist_fee_schedule_evidence,
)
from .pump_fee_evidence import is_transient_slot_timing_result
from .candidate_discovery import (
    activity_buys_m5_sql, is_terminal_quote_outcome,
    maturity_reachable_sql, near_gate_sql,
)
from .rpc_rate_limit import wait_for_provider_slot, record_provider_rate_limit
from .pumpswap_quotes import BASE_FEE_LAMPORTS_PER_SIGNATURE
from .economic_contract import (
    economic_contract, post_buy_sell_proof, rent_assessment)

LOG = logging.getLogger("pumppilot.pumpfun_curve_quotes")
PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_PROVIDER_MAX_SLOT_GAP = 32
BONDING_CURVE_DISCRIMINATOR = bytes.fromhex("17b7f83760d8ac60")
SOL_MINT = "So11111111111111111111111111111111111111112"
LAMPORTS_PER_SOL = 1_000_000_000
POLL_SECONDS = max(5, int(os.getenv("PUMPFUN_CURVE_QUOTE_POLL_SECONDS", "5")))
BATCH_LIMIT = max(1, min(30, int(os.getenv("PUMPFUN_CURVE_QUOTE_BATCH", "2"))))
QUOTE_REFRESH_SECONDS = max(60, int(os.getenv("PUMPFUN_CURVE_QUOTE_REFRESH_SECONDS", "180")))
# Hot candidates (awaiting_engine_input, capped at 2) need the curve
# quote inside the envelope's 120 s component-age bound; the generic
# 180 s refresh made a fresh curve component a coin flip and the loop
# selected by oldest attempt across all launches, so hot mints waited
# behind background launches. Hot mints are selected first and refresh
# at 105 s (2026-12-19, was 90): still inside the 120 s bound with
# fetch/envelope slack, and no longer racing the decision endpoint
# (see due-override below). Worst case 2 mints x ~4 background
# grants/provider per 105 s ~= 4.6 grants/min/provider of the ~8/min
# background share, and the decision-boundary endpoint records its
# fetch here too so the loop does not duplicate it. Never above 105:
# 120 s bound minus fetch and envelope assembly time.
HOT_QUOTE_REFRESH_SECONDS = max(
    60, min(105, int(os.getenv("PUMPFUN_CURVE_HOT_QUOTE_REFRESH_SECONDS", "105"))))
# A mint quoted while non-hot is scheduled +180 s; if the router then
# promotes it, next_attempt_at alone left a hole past the 120 s
# envelope freshness bound before the producer would re-quote it
# (2026-12-18; the Jupiter producer already overrides hot due time).
# Hot mints become due again 100 s after the last attempt regardless
# of the stored next_attempt_at (2026-12-19, was 75): the old 75 s
# equalled the decision endpoint's minimum attempt age, so poller
# and endpoint became eligible in the same instant and the poller
# could burn the window the coherent decision cycle needed. At
# 100 s the endpoint owns 75-100 s exclusively and the poller still
# lands a fresh quote inside the 120 s bound. Hot failures retry
# from 15 s (15/30/60 backoff), unchanged.
HOT_QUOTE_DUE_OVERRIDE_SECONDS = 100
HOT_QUOTE_RETRY_BASE_SECONDS = 15
HOT_QUOTE_RETRY_MAX_SECONDS = 60
QUOTE_RETRY_BASE_SECONDS = max(60, int(os.getenv("PUMPFUN_CURVE_QUOTE_RETRY_BASE_SECONDS", "300")))
QUOTE_RETRY_MAX_SECONDS = max(QUOTE_RETRY_BASE_SECONDS, int(os.getenv("PUMPFUN_CURVE_QUOTE_RETRY_MAX_SECONDS", "1800")))
QUOTE_SIZE_SOL = Decimal(os.getenv("PUMPFUN_CURVE_QUOTE_SIZE_SOL", "0.03"))
MAX_RESPONSE_BYTES = 2_000_000
# Shared atomic quote claim (2026-12-19): curve poller, PumpSwap
# loop and decision endpoint all claim the mint in the shared
# pump_quote_poll_state BEFORE any RPC. The loser spends zero RPC
# and reports quote_claim_held. TTL bounds a crashed holder: it
# covers the fetch timeouts (hot 45 s / non-hot 60 s poller waits).
QUOTE_CLAIM_TTL_SECONDS = 65
QUOTE_CLAIM_HELD = "quote_claim_held"
# Decision endpoint may only fetch when the shared last attempt is
# at least this old, reserving the poller its slot; its record then
# pushes next_attempt_at +90 s (see record_quote_poll_result).
DECISION_QUOTE_MIN_ATTEMPT_AGE_SECONDS = 75
DECISION_QUOTE_NEXT_ATTEMPT_SECONDS = 90
# Claim token of the in-flight observe_curve_mint in this task, so
# the caller's record_quote_poll_result clears only its own claim.
_QUOTE_CLAIM_CONTEXT: contextvars.ContextVar = contextvars.ContextVar(
    "pumppilot_quote_claim", default=None)


@dataclass(frozen=True)
class CurveState:
    mint: str
    address: str
    slot: int
    virtual_token_reserves: int
    virtual_quote_reserves: int
    real_token_reserves: int
    real_quote_reserves: int
    token_total_supply: int
    complete: bool
    creator: str
    quote_mint: str | None
    created_at_slot: int | None = None
    tax_exempt_creator: str | None = None
    # Quorum provider slots, set only by fetch_quorum_curve; the vault
    # identity proof requires both (single-provider states carry None).
    provider_a_slot: int | None = None
    provider_b_slot: int | None = None


@lru_cache(maxsize=16_384)
def derive_bonding_curve(mint: str) -> str:
    mint_key = Pubkey.from_string(mint)
    program = Pubkey.from_string(PUMP_PROGRAM_ID)
    address, _bump = Pubkey.find_program_address([b"bonding-curve", bytes(mint_key)], program)
    return str(address)


def decode_curve_account(mint: str, address: str, slot: int, owner: str, encoded: str) -> CurveState:
    raw = base64.b64decode(encoded, validate=True)
    return decode_curve_raw(mint, address, slot, owner, raw)


def decode_curve_raw(mint: str, address: str, slot: int, owner: str, raw: bytes) -> CurveState:
    if owner != PUMP_PROGRAM_ID:
        raise ValueError("pump_curve_owner_mismatch")
    if len(raw) < 81 or raw[:8] != BONDING_CURVE_DISCRIMINATOR:
        raise ValueError("pump_curve_account_layout_unrecognized")
    u64 = lambda offset: int.from_bytes(raw[offset:offset + 8], "little", signed=False)
    complete_byte = raw[48]
    if complete_byte not in (0, 1):
        raise ValueError("pump_curve_invalid_complete_flag")
    creator = str(Pubkey.from_bytes(raw[49:81]))
    # Current documented layout appends mayhem/cashback flags and quote mint.
    # Older 81-byte accounts predate quote_mint and are legacy SOL curves.
    quote_mint = None
    created_at_slot = None
    tax_exempt_creator = None
    if len(raw) >= 115:
        mayhem, cashback = raw[81], raw[82]
        if mayhem not in (0, 1) or cashback not in (0, 1):
            raise ValueError("pump_curve_invalid_extension_flags")
        quote_bytes = raw[83:115]
        quote_mint = str(Pubkey.from_bytes(quote_bytes))
        if quote_mint == "11111111111111111111111111111111":
            quote_mint = None
    if len(raw) >= 206:
        created_at_slot = u64(166)
        tax_exempt_creator = str(Pubkey.from_bytes(raw[174:206]))
    return CurveState(
        mint=mint, address=address, slot=slot,
        virtual_token_reserves=u64(8), virtual_quote_reserves=u64(16),
        real_token_reserves=u64(24), real_quote_reserves=u64(32),
        token_total_supply=u64(40), complete=bool(complete_byte),
        creator=creator, quote_mint=quote_mint,
        created_at_slot=created_at_slot, tax_exempt_creator=tax_exempt_creator,
    )


def _safe_fee_error_code(exc: Exception) -> str:
    import re
    value = str(exc).strip().lower().split(":", 1)[0]
    if 1 <= len(value) <= 96 and re.fullmatch(r"[a-z0-9_]+", value):
        return value
    return type(exc).__name__.lower()


def quote_curve_round_trip(state: CurveState, quote_lamports: int) -> dict[str, Any]:
    if quote_lamports <= 0 or state.virtual_token_reserves <= 0 or state.virtual_quote_reserves <= 0:
        raise ValueError("pump_curve_reserves_invalid")
    if state.complete:
        raise ValueError("pump_curve_graduated_to_pumpswap")
    if state.quote_mint is not None:
        raise ValueError("pump_curve_non_sol_quote_not_supported")
    vt, vq = state.virtual_token_reserves, state.virtual_quote_reserves
    k = vt * vq
    # Conservative integer rounding; gross constant-product math only.
    new_vq = vq + quote_lamports
    new_vt = (k + new_vq - 1) // new_vq
    tokens_out = vt - new_vt
    if tokens_out <= 0 or tokens_out > state.real_token_reserves:
        raise ValueError("pump_curve_insufficient_real_token_reserves")
    # Quote the sell against the post-buy reserves, not the pre-buy snapshot.
    post_buy_spot = Decimal(new_vq) / Decimal(new_vt)
    post_sell_vt = new_vt + tokens_out
    post_sell_vq = (k + post_sell_vt - 1) // post_sell_vt
    gross_sell_lamports = max(0, new_vq - post_sell_vq)
    spot_lamports_per_token_raw = Decimal(vq) / Decimal(vt)
    buy_effective = Decimal(quote_lamports) / Decimal(tokens_out)
    sell_effective = Decimal(gross_sell_lamports) / Decimal(tokens_out)
    buy_impact_pct = max(Decimal(0), (buy_effective / spot_lamports_per_token_raw - 1) * 100)
    sell_impact_pct = max(Decimal(0), (1 - sell_effective / post_buy_spot) * 100)
    return {
        "quote_size_lamports": quote_lamports,
        "buy_tokens_raw_gross": tokens_out,
        "sell_quote_lamports_gross": gross_sell_lamports,
        "spot_lamports_per_token_raw": str(spot_lamports_per_token_raw),
        "buy_impact_pct_gross": str(buy_impact_pct),
        "sell_impact_pct_gross": str(sell_impact_pct),
        "round_trip_gross_return_pct": str(
            (Decimal(gross_sell_lamports) / Decimal(quote_lamports) - 1) * 100
        ),
    }


def _fee_raw(amount: int, bps: int) -> int:
    if isinstance(amount, bool) or not isinstance(amount, int) or amount < 0:
        raise ValueError("pump_net_quote_amount_invalid")
    if isinstance(bps, bool) or not isinstance(bps, int) or not 0 <= bps <= 10_000:
        raise ValueError("pump_net_quote_fee_rate_invalid")
    return (amount * bps + 9_999) // 10_000 if amount and bps else 0


def quote_curve_net_round_trip(
    state: CurveState, quote_lamports: int, fee_evidence: tuple, *,
    trader_pubkey: str | None = None,
    buy_network_fee_lamports: int | None = None,
    sell_network_fee_lamports: int | None = None,
    buy_priority_fee_lamports: int | None = None,
    sell_priority_fee_lamports: int | None = None,
    buy_jito_tip_lamports: int | None = None,
    sell_jito_tip_lamports: int | None = None,
    ata_rent_evidence: dict[str, Any] | None = None,
    ata_rent_error: str | None = None,
    priority_fee_provenance: dict[str, Any] | None = None,
    priority_fee_error: str | None = None,
) -> dict[str, Any]:
    """Fee-aware round trip. Rent is a separate refundable cash requirement."""
    from .pump_account_decoders import TransferFee, calculate_transfer_fee
    schedule, rates, provenance = fee_evidence
    if not schedule.token_transfer_fee_complete:
        raise ValueError("pump_net_quote_transfer_fee_incomplete")
    if (schedule.source_slot <= 0 or schedule.observed_slot < schedule.source_slot
            or max(state.slot, schedule.observed_slot) - schedule.source_slot > schedule.max_slot_age):
        raise ValueError("pump_net_quote_fee_evidence_stale")
    if schedule.block0_fee_bps and state.created_at_slot is None:
        raise ValueError("pump_net_quote_block0_context_missing")
    if state.complete or state.quote_mint is not None:
        raise ValueError("pump_net_quote_curve_not_supported")
    if quote_lamports <= 0 or state.virtual_token_reserves <= 0 or state.virtual_quote_reserves <= 0:
        raise ValueError("pump_net_quote_reserves_invalid")
    # Block0 tax is only due in the creation slot and excludes the exact
    # tax_exempt_creator wallet. Without a trader wallet, assume non-exempt.
    block0_due = (
        state.created_at_slot is not None
        and state.slot == state.created_at_slot
        and trader_pubkey != state.tax_exempt_creator
    )
    block0_bps = schedule.block0_fee_bps if block0_due else 0
    buy_rates = {
        "protocol": rates.protocol_fee_bps,
        "creator": rates.creator_fee_bps,
        "lp": rates.lp_fee_bps,
        "block0": block0_bps,
    }
    buy_fees = {name: _fee_raw(quote_lamports, bps) for name, bps in buy_rates.items()}
    buy_fee_total = sum(buy_fees.values())
    if buy_fee_total >= quote_lamports:
        raise ValueError("pump_net_quote_buy_fees_exceed_input")
    pool_quote_in = quote_lamports - buy_fee_total
    k = state.virtual_token_reserves * state.virtual_quote_reserves
    post_buy_quote = state.virtual_quote_reserves + pool_quote_in
    post_buy_token = (k + post_buy_quote - 1) // post_buy_quote
    gross_tokens = state.virtual_token_reserves - post_buy_token
    if gross_tokens <= 0 or gross_tokens > state.real_token_reserves:
        raise ValueError("pump_net_quote_insufficient_real_tokens")
    transfer_cfg = provenance.get("token_transfer_fee_config")
    buy_transfer = sell_transfer = 0
    if transfer_cfg is not None:
        epoch = schedule.fee_epoch
        def fee_for_epoch(raw: dict[str, Any]) -> TransferFee:
            newer = transfer_cfg["newer"]
            older = transfer_cfg["older"]
            chosen = newer if epoch >= int(newer["epoch"]) else older
            return TransferFee(int(chosen["epoch"]), int(chosen["maximum_fee"]),
                               int(chosen["basis_points"]))
        transfer_fee = fee_for_epoch(transfer_cfg)
        buy_transfer = calculate_transfer_fee(gross_tokens, transfer_fee)
    received = gross_tokens - buy_transfer
    if received <= 0:
        raise ValueError("pump_net_quote_buy_transfer_fee_exceeds_output")
    if transfer_cfg is not None:
        sell_transfer = calculate_transfer_fee(received, transfer_fee)
    pool_token_in = received - sell_transfer
    if pool_token_in <= 0:
        raise ValueError("pump_net_quote_sell_transfer_fee_exceeds_input")
    post_sell_token = post_buy_token + pool_token_in
    post_sell_quote = (k + post_sell_token - 1) // post_sell_token
    gross_sell = max(0, post_buy_quote - post_sell_quote)
    if gross_sell <= 0:
        raise ValueError("pump_net_quote_sell_output_zero")
    sell_fees = {name: _fee_raw(gross_sell, bps) for name, bps in buy_rates.items()}
    sell_fee_total = sum(sell_fees.values())
    if sell_fee_total >= gross_sell:
        raise ValueError("pump_net_quote_sell_fees_exceed_output")
    net_sell = gross_sell - sell_fee_total
    pnl = net_sell - quote_lamports
    chain_fee_values = (
        buy_network_fee_lamports, sell_network_fee_lamports,
        buy_priority_fee_lamports, sell_priority_fee_lamports,
        buy_jito_tip_lamports, sell_jito_tip_lamports,
    )
    for value in chain_fee_values:
        if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
            raise ValueError("pump_net_quote_chain_cost_invalid")
    execution_costs_complete = all(value is not None for value in chain_fee_values)
    chain_fee_total = sum(chain_fee_values) if execution_costs_complete else None
    all_in_pnl = pnl - chain_fee_total if chain_fee_total is not None else None
    # Batch 26 economic contract: Token-2022 ATA rent is a labelled
    # conservative reserve, not the legacy exact figure; the sell
    # leg's post-buy state transition is stated and checked.
    # Recovered #690: when dual-RPC measured rent evidence is
    # attached (exact account size from this mint's extensions, both
    # providers agreeing), the reserve is that exact measured value
    # instead of the blanket conservative figure. Either way rent is
    # reserved capital: it enters cash requirements only, never
    # all_in_net_pnl or the round-trip cost.
    rent = rent_assessment(
        schedule.token_program,
        measured_reserve_lamports=(
            ata_rent_evidence["rent_reserve_lamports"]
            if ata_rent_evidence is not None else None),
        measured_account_data_len=(
            ata_rent_evidence["account_data_len"]
            if ata_rent_evidence is not None else None),
    )
    contract = economic_contract(
        {
            "buy_network_fee_lamports": buy_network_fee_lamports,
            "sell_network_fee_lamports": sell_network_fee_lamports,
            "buy_priority_fee_lamports": buy_priority_fee_lamports,
            "sell_priority_fee_lamports": sell_priority_fee_lamports,
            "buy_jito_tip_lamports": buy_jito_tip_lamports,
            "sell_jito_tip_lamports": sell_jito_tip_lamports,
        },
        token_program=schedule.token_program,
        measured_reserve_lamports=(
            ata_rent_evidence["rent_reserve_lamports"]
            if ata_rent_evidence is not None else None),
        measured_account_data_len=(
            ata_rent_evidence["account_data_len"]
            if ata_rent_evidence is not None else None),
    )
    rent_reserve_total = rent["ata_rent_deposit_lamports"]
    cash_required_total = (
        quote_lamports + chain_fee_total + rent_reserve_total
        if chain_fee_total is not None else None
    )
    proof = post_buy_sell_proof(
        pre_buy_quote_reserve=state.virtual_quote_reserves,
        pre_buy_token_reserve=state.virtual_token_reserves,
        post_buy_quote_reserve=post_buy_quote,
        post_buy_token_reserve=post_buy_token,
        tokens_received_raw=received,
        sell_token_input_raw=pool_token_in,
        sell_quote_gross_lamports=gross_sell,
        real_quote_reserve_after_buy=(
            state.real_quote_reserves + pool_quote_in),
    )
    return {
        "venue": "pump_bonding_curve",
        "quote_input_lamports": quote_lamports,
        "buy_tokens_gross_raw": gross_tokens,
        "buy_transfer_fee_tokens_raw": buy_transfer,
        "tokens_received_raw": received,
        "sell_transfer_fee_tokens_raw": sell_transfer,
        "tokens_delivered_to_curve_raw": pool_token_in,
        "sell_quote_gross_lamports": gross_sell,
        "buy_fees_lamports": buy_fees,
        "sell_fees_lamports": sell_fees,
        "sell_quote_net_lamports": net_sell,
        "trading_net_pnl_lamports": pnl,
        "trading_net_return_bps": (pnl * 10_000) // quote_lamports,
        "chain_costs": {
            "buy_network_fee_lamports": buy_network_fee_lamports,
            "sell_network_fee_lamports": sell_network_fee_lamports,
            "buy_priority_fee_lamports": buy_priority_fee_lamports,
            "sell_priority_fee_lamports": sell_priority_fee_lamports,
            "buy_ata_rent_deposit_lamports":
                rent["ata_rent_deposit_lamports"],
            "sell_ata_rent_deposit_lamports": 0,
            "rent_recoverable_if_closed_lamports":
                rent["rent_recoverable_if_closed_lamports"],
            "rent_recovered_actual_lamports": None,
            "buy_jito_tip_lamports": buy_jito_tip_lamports,
            "sell_jito_tip_lamports": sell_jito_tip_lamports,
            "rent_recoverable_lamports":
                rent["rent_recoverable_if_closed_lamports"],
            "rent_exact": rent["rent_exact"],
            "rent_complete": rent["rent_complete"],
            "rent_basis": rent["rent_basis"],
            "ata_rent_lower_bound_lamports":
                rent["ata_rent_lower_bound_lamports"],
            "rent_reserve_total_lamports": rent_reserve_total,
            "cash_required_total_lamports": cash_required_total,
            "rent_reserve_provenance": ata_rent_evidence,
            "rent_reserve_error": ata_rent_error,
            "rent_actual_deposit_known": False,
            "all_in_net_pnl_lamports": all_in_pnl,
            "all_in_net_return_bps": (
                (all_in_pnl * 10_000) // quote_lamports
                if all_in_pnl is not None else None
            ),
            "execution_costs_complete": execution_costs_complete,
            "cash_requirements_complete":
                contract["cash_requirements_complete"],
            "priority_fee_provenance": priority_fee_provenance,
            "priority_fee_error": priority_fee_error,
            "jito_tip_policy": "not_routed_in_paper",
            "network_fee_assumption": "not_observed_transaction_not_built",
            "complete": False,
        },
        "economic_contract": contract,
        "post_buy_sell_proof": proof,
        "execution_ready": False,
    }


def curve_authorization_failure(status: int) -> str | None:
    """A 401 or 403 never becomes a curve quote. It is an external credential or plan failure."""
    if status in (401, 403):
        return f"pump_curve_rpc_http_{status}_forbidden"
    return None


async def _rpc_curve(session: aiohttp.ClientSession, provider_id: str, url: str, bearer: str, mint: str,
                     *, priority: str = "background",
                     min_context_slot: int | None = None,
                     aged: bool = False) -> CurveState:
    address = derive_bonding_curve(mint)
    config = {"encoding": "base64", "commitment": "confirmed"}
    if min_context_slot is not None:
        config["minContextSlot"] = min_context_slot
    request = {
        "jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
        "params": [address, config],
    }
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    await wait_for_provider_slot(provider_id, priority=priority, caller="curve_quotes", aged=aged, deadline_seconds=20.0 if priority == "evidence" else 45.0)
    async with session.post(url, json=request, headers=headers) as response:
        forbidden = curve_authorization_failure(response.status)
        if forbidden is not None:
            LOG.warning(
                "pump_curve_rpc_authorization_rejected provider=%s status=%s fail_closed=true",
                provider_id, response.status,
            )
            raise RuntimeError(forbidden)
        if response.status == 429:
            record_provider_rate_limit(provider_id, response.headers.get("Retry-After"))
            raise RuntimeError("pump_curve_rpc_transient_http_429")
        if response.status >= 500:
            raise RuntimeError(f"pump_curve_rpc_transient_http_{response.status}")
        response.raise_for_status()
        raw = await response.content.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            raise RuntimeError("pump_curve_rpc_response_too_large")
        body = json.loads(raw)
    if body.get("error"):
        raise RuntimeError("pump_curve_rpc_error")
    result = body.get("result") or {}
    context = result.get("context") or {}
    value = result.get("value")
    if not isinstance(context.get("slot"), int) or not isinstance(value, dict):
        raise ValueError("pump_curve_rpc_account_missing")
    if min_context_slot is not None and context["slot"] < min_context_slot:
        raise ValueError("pump_curve_rpc_context_behind_minimum")
    data = value.get("data")
    if not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
        raise ValueError("pump_curve_rpc_encoding_invalid")
    return decode_curve_account(mint, address, context["slot"], value.get("owner", ""), data[0])


def _same_curve_state(a: CurveState, b: CurveState) -> bool:
    return (
        a.mint == b.mint and a.address == b.address
        and a.virtual_token_reserves == b.virtual_token_reserves
        and a.virtual_quote_reserves == b.virtual_quote_reserves
        and a.real_token_reserves == b.real_token_reserves
        and a.real_quote_reserves == b.real_quote_reserves
        and a.token_total_supply == b.token_total_supply
        and a.complete == b.complete and a.creator == b.creator
        and a.quote_mint == b.quote_mint
        and a.created_at_slot == b.created_at_slot
        and a.tax_exempt_creator == b.tax_exempt_creator
    )


async def fetch_quorum_curve(session: aiohttp.ClientSession, mint: str,
                             *, priority: str = "background") -> CurveState:
    """Dual curve state; one slot-aligned retry on pure timing gaps.

    Independent background queues granted the two sides minutes apart
    (quorum_conflict 100% on hot mints, 2026-12-18). Hot callers pass
    priority="evidence"; if states agree but slots still disperse past
    the unchanged 32-slot bar, the lagging side is re-read once with
    minContextSlot=<leading slot>. State disagreement never retries.
    """
    configs = []
    for suffix in ("A", "B"):
        url = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        bearer = os.getenv(f"SOLANA_PROVIDER_{suffix}_BEARER_TOKEN", "").strip()
        if not url.startswith("https://"):
            raise RuntimeError("two_https_solana_rpc_providers_required")
        provider_id = os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", suffix.lower()).strip() or suffix.lower()
        configs.append((provider_id, url, bearer))
    if configs[0][1] == configs[1][1]:
        raise RuntimeError("independent_solana_rpc_providers_required")
    a, b = await asyncio.gather(
        _rpc_curve(session, *configs[0], mint, priority=priority),
        _rpc_curve(session, *configs[1], mint, priority=priority),
    )
    # Volatile reserves: a trade between the two reads is a timing
    # artifact, not provider disagreement. Re-read the lagging side
    # aligned to the leading slot (max 2, alternating on overshoot)
    # and judge by the unchanged identity + gap bar. Same-slot
    # disagreement is real and never retried.
    for _ in range(2):
        if a.slot == b.slot:
            break
        if _same_curve_state(a, b) and abs(a.slot - b.slot) <= PUMP_PROVIDER_MAX_SLOT_GAP:
            break
        if a.slot < b.slot:
            a = await _rpc_curve(session, *configs[0], mint,
                                 priority=priority, min_context_slot=b.slot,
                                 aged=True)
        else:
            b = await _rpc_curve(session, *configs[1], mint,
                                 priority=priority, min_context_slot=a.slot,
                                 aged=True)
    if abs(a.slot - b.slot) > PUMP_PROVIDER_MAX_SLOT_GAP \
            or not _same_curve_state(a, b):
        raise RuntimeError("pump_curve_provider_quorum_conflict")
    # Keep the older of the two context slots as the conservative observation slot.
    older = a if a.slot <= b.slot else b
    return replace(older, provider_a_slot=a.slot, provider_b_slot=b.slot)


async def persist_quote(
    pool: asyncpg.Pool, state: CurveState, quote_size_sol: Decimal,
    fee_evidence: tuple | None = None, fee_evidence_error: str | None = None, *,
    ata_rent_evidence: dict[str, Any] | None = None,
    ata_rent_error: str | None = None,
    priority_fee_lamports: int | None = None,
    priority_fee_provenance: dict[str, Any] | None = None,
    priority_fee_error: str | None = None,
    sampled_at: datetime | None = None,
) -> None:
    quote_lamports = int((quote_size_sol * LAMPORTS_PER_SOL).to_integral_value(rounding=ROUND_CEILING))
    quote = quote_curve_round_trip(state, quote_lamports)
    async with pool.acquire() as conn:
        async with conn.transaction():
            fee_evidence_id = None
            if fee_evidence is not None:
                schedule, rates, provenance = fee_evidence
                fee_evidence_id = await persist_fee_schedule_evidence(
                    conn, mint=state.mint, schedule=schedule, rates=rates, provenance=provenance,
                )
            net_quote = None
            if fee_evidence is not None and not state.complete:
                try:
                    net_quote = quote_curve_net_round_trip(
                        state, quote_lamports, fee_evidence,
                        buy_network_fee_lamports=BASE_FEE_LAMPORTS_PER_SIGNATURE,
                        sell_network_fee_lamports=BASE_FEE_LAMPORTS_PER_SIGNATURE,
                        buy_priority_fee_lamports=priority_fee_lamports,
                        sell_priority_fee_lamports=priority_fee_lamports,
                        # PAPER does not route Jito bundles: explicit zero.
                        buy_jito_tip_lamports=0,
                        sell_jito_tip_lamports=0,
                        ata_rent_evidence=ata_rent_evidence,
                        ata_rent_error=ata_rent_error,
                        priority_fee_provenance=priority_fee_provenance,
                        priority_fee_error=priority_fee_error,
                    )
                except Exception as net_exc:
                    LOG.warning("pump_curve_net_quote_rejected mint=%s error=%s",
                                state.mint[:10], type(net_exc).__name__)
            await conn.execute(
                """INSERT INTO pumpfun_curve_quotes
                   (mint,curve_address,slot,virtual_token_reserves,virtual_quote_reserves,
                    real_token_reserves,real_quote_reserves,token_total_supply,curve_complete,
                    creator,quote_mint,quote_size_lamports,buy_tokens_raw_gross,
                    sell_quote_lamports_gross,buy_impact_pct_gross,sell_impact_pct_gross,
                    round_trip_gross_return_pct,provider_quorum,fee_schedule_complete,
                    execution_ready,fee_schedule_evidence_id,net_quote_payload,fee_evidence_error,observed_at)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
                          TRUE,$18,FALSE,$19,$20::jsonb,$21,$22)""",
                state.mint, state.address, state.slot, state.virtual_token_reserves,
                state.virtual_quote_reserves, state.real_token_reserves, state.real_quote_reserves,
                state.token_total_supply, state.complete, state.creator, state.quote_mint,
                quote["quote_size_lamports"], quote["buy_tokens_raw_gross"],
                quote["sell_quote_lamports_gross"], quote["buy_impact_pct_gross"],
                quote["sell_impact_pct_gross"], quote["round_trip_gross_return_pct"],
                fee_evidence is not None, fee_evidence_id,
                json.dumps(net_quote, sort_keys=True, separators=(",", ":")) if net_quote else None,
                fee_evidence_error,
                # observed_at is when sampling started, not persist
                # time (audit v2: age excluded sampling latency).
                sampled_at or datetime.now(timezone.utc),
            )
            # Vault identity for holder-concentration exclusion: only
            # a quorum state (both provider slots) on a non-graduated
            # curve proves the authority; the vault token account is
            # derived at evidence time from the holder owner program.
            if (not state.complete and state.provider_a_slot is not None
                    and state.provider_b_slot is not None):
                from .vault_identity import VENUE_CURVE, persist_vault_identity
                await persist_vault_identity(
                    conn, mint=state.mint, venue=VENUE_CURVE,
                    authority=state.address, vault_token_account=None,
                    token_program=None, slot=state.slot,
                    provider_a_slot=state.provider_a_slot,
                    provider_b_slot=state.provider_b_slot,
                    source="pump_bonding_curve_dual_rpc_quorum",
                )
            now = datetime.now(timezone.utc)
            await conn.execute(
                """INSERT INTO wallet_graph_nodes
                   (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                   VALUES($1,'token',$1,$2,$2,'pumpfun-curve-rpc')
                   ON CONFLICT(entity_id) DO UPDATE SET last_seen_at=GREATEST(
                     wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),updated_at=now()""",
                state.mint, now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_nodes
                   (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                   VALUES($1,'pool',$1,$2,$2,'pumpfun-curve-rpc')
                   ON CONFLICT(entity_id) DO UPDATE SET last_seen_at=GREATEST(
                     wallet_graph_nodes.last_seen_at,EXCLUDED.last_seen_at),updated_at=now()""",
                state.address, now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_edges
                   (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,'trades_in',$3,$3,0,0.95)
                   ON CONFLICT(from_entity_id,to_entity_id,relation) DO UPDATE SET
                     last_seen_at=GREATEST(wallet_graph_edges.last_seen_at,EXCLUDED.last_seen_at),
                     confidence=GREATEST(wallet_graph_edges.confidence,EXCLUDED.confidence)""",
                state.mint, state.address, now,
            )


async def claim_quote_fetch(pool, mint: str, *, source: str,
                            ttl_seconds: int = QUOTE_CLAIM_TTL_SECONDS,
                            min_attempt_age_seconds: int = 0,
                            substitution_period_seconds: int = 0,
                            substitution_advance_seconds: int = 0):
    """Atomically claim one mint's quote fetch; token or None.

    Single upsert guarded by claim expiry: exactly one producer
    (curve poller, PumpSwap loop, decision endpoint) wins, across
    processes. The claim stamps last_attempt_at/last_attempt_source
    immediately, so the source-aware due-override sees the
    in-flight attempt, not only completed ones. Losers spend
    zero RPC.

    Batch 22 anchored substitution: with a period (105 curve /
    60 PumpSwap) and advance window (55 / 15), a decision
    substitution may claim the poller's next slot up to
    ``advance`` seconds early -- exactly when the daemon's
    stored-age>=45 s trigger fires -- and the claim anchors
    ``next_attempt_at`` to the poller grid
    (``GREATEST(old_next, now) + period``). One attempt per
    anchored period: the phase advances, the rate does not.
    Before, the daemon fired at 45 s against a 60/100 s
    min-attempt-age claim, losing 40/48 attempts as false
    unavailable with zero RPC. ``min_attempt_age_seconds``
    remains the legacy gate when no period is given.
    """
    token = uuid.uuid4().hex
    period = max(0, int(substitution_period_seconds))
    advance = max(0, min(period, int(substitution_advance_seconds)))
    async with pool.acquire() as conn:
        won = await conn.fetchval(
            """INSERT INTO pump_quote_poll_state
               (mint,last_attempt_at,next_attempt_at,consecutive_failures,
                last_result,claim_token,claim_source,claim_expires_at,
                last_attempt_source)
               VALUES($1,now(),
                      now()+CASE WHEN $6::int>0 THEN $6::int
                                 ELSE $4::int END*interval '1 second',0,
                      'quote_claimed',$2,$3,
                      now()+$4::int*interval '1 second',$3)
               ON CONFLICT(mint) DO UPDATE SET
                 claim_token=EXCLUDED.claim_token,
                 claim_source=EXCLUDED.claim_source,
                 claim_expires_at=EXCLUDED.claim_expires_at,
                 last_attempt_at=now(),
                 last_attempt_source=EXCLUDED.last_attempt_source,
                 next_attempt_at=CASE
                   WHEN $6::int>0 THEN
                     GREATEST(pump_quote_poll_state.next_attempt_at,
                              now())
                     + $6::int*interval '1 second'
                   ELSE pump_quote_poll_state.next_attempt_at END,
                 updated_at=now()
               WHERE (pump_quote_poll_state.claim_expires_at IS NULL
                      OR pump_quote_poll_state.claim_expires_at<=now())
                 AND CASE
                   WHEN $6::int>0 THEN
                     pump_quote_poll_state.last_attempt_at
                       <= now()-$6::int*interval '1 second'
                     OR (pump_quote_poll_state.next_attempt_at
                           > now()
                         AND pump_quote_poll_state.next_attempt_at
                           <= now()+$7::int*interval '1 second'
                         AND pump_quote_poll_state.last_attempt_at
                           <= now()-($6::int-$7::int)
                                *interval '1 second')
                   ELSE pump_quote_poll_state.last_attempt_at
                     <= now()-$5::int*interval '1 second'
                 END
               RETURNING claim_token""",
            mint, token, source, int(ttl_seconds),
            max(0, int(min_attempt_age_seconds)), period, advance)
    return token if won == token else None


async def release_quote_claim(pool, mint: str, token: str | None) -> None:
    """Clear a claim only when the token still owns it."""
    if not token:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE pump_quote_poll_state
               SET claim_token=NULL,claim_source=NULL,claim_expires_at=NULL,
                   updated_at=now()
               WHERE mint=$1 AND claim_token=$2""",
            mint, token)


async def shared_quote_last_attempt_age_seconds(pool, mint: str):
    """Age of the shared last quote attempt, or None if never tried."""
    async with pool.acquire() as conn:
        age = await conn.fetchval(
            """SELECT EXTRACT(EPOCH FROM (now()-last_attempt_at))
               FROM pump_quote_poll_state WHERE mint=$1""", mint)
    return float(age) if age is not None else None


async def record_quote_poll_result(
    pool: asyncpg.Pool, mint: str, result: str, *, hot: bool = False,
    source: str = "poller", claim_token: str | None = None,
    substitution_next_seconds: int | None = None,
) -> None:
    """Persist per-mint due time and bounded exponential backoff.

    Clears the caller's own claim (explicit token, or the
    observe_curve_mint context token for this mint). A
    quote_claim_held result records nothing: the loser must not
    push the winner's schedule or clear its claim. A decision-
    endpoint record pushes next_attempt_at +90 s and stamps
    last_attempt_source so the hot due-override cannot re-spend
    the mint early from the poller side.
    """
    if result == QUOTE_CLAIM_HELD:
        return
    if claim_token is None:
        context = _QUOTE_CLAIM_CONTEXT.get()
        if context is not None and context[0] == mint:
            claim_token = context[1]
    rate_limited = result in {
        "rpc_http_429", "rpc_epoch_http_error", "rpc_epoch_transport_failed",
        "rpc_transport_failed", "rpc_timeout",
    }
    refresh_seconds = (
        substitution_next_seconds
        if substitution_next_seconds is not None
        else DECISION_QUOTE_NEXT_ATTEMPT_SECONDS
        if source == "decision_endpoint"
        else HOT_QUOTE_REFRESH_SECONDS if hot else QUOTE_REFRESH_SECONDS)
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO pump_quote_poll_state
               (mint,last_attempt_at,next_attempt_at,consecutive_failures,last_result,
                last_attempt_source)
               VALUES($1,now(),
                 now()+CASE WHEN $2='ok' THEN $3::int ELSE $4::int END*interval '1 second',
                 CASE WHEN $2='ok' THEN 0 ELSE 1 END,$2,$6)
               ON CONFLICT(mint) DO UPDATE SET
                 last_attempt_at=now(),
                 consecutive_failures=CASE WHEN $2='ok' THEN 0
                   ELSE LEAST(pump_quote_poll_state.consecutive_failures+1,8) END,
                 next_attempt_at=CASE
                   -- Batch 22 anchored substitution: success keeps
                   -- the claim's grid anchor (old_next+period);
                   -- failure retries at old_next+backoff, the same
                   -- sequence the poller would have had. $3 is
                   -- the substitution period when $8.
                   WHEN $8 AND $2='ok' THEN
                     pump_quote_poll_state.next_attempt_at
                   WHEN $8 THEN
                     pump_quote_poll_state.next_attempt_at
                     - $3::int*interval '1 second'
                     + LEAST($4::int * (1 << LEAST(
                         pump_quote_poll_state.consecutive_failures,3)),
                         $5::int)*interval '1 second'
                   ELSE now()+CASE
                     WHEN $2='ok' THEN $3::int
                     WHEN $6='decision_endpoint' AND $2='ok' THEN $3::int
                     ELSE LEAST($4::int * (1 << LEAST(
                       pump_quote_poll_state.consecutive_failures,3)),
                       $5::int)
                   END*interval '1 second'
                 END,
                 last_result=$2,last_attempt_source=$6,
                 claim_token=CASE WHEN $7::text IS NOT NULL
                                   AND pump_quote_poll_state.claim_token=$7
                                  THEN NULL
                                  ELSE pump_quote_poll_state.claim_token END,
                 claim_source=CASE WHEN $7::text IS NOT NULL
                                    AND pump_quote_poll_state.claim_token=$7
                                   THEN NULL
                                   ELSE pump_quote_poll_state.claim_source END,
                 claim_expires_at=CASE WHEN $7::text IS NOT NULL
                                        AND pump_quote_poll_state.claim_token=$7
                                       THEN NULL
                                       ELSE pump_quote_poll_state.claim_expires_at END,
                 updated_at=now()""",
            mint, result, refresh_seconds,
            (QUOTE_RETRY_BASE_SECONDS if rate_limited else 120)
            if not hot else HOT_QUOTE_RETRY_BASE_SECONDS,
            # Batch 43: hot/near-gate transient slot-timing failures
            # (state conflicts, slot gaps, limiter deadline expiries)
            # retry flat at the base delay -- max == base makes the
            # SQL exponent a no-op for this class only. The class is
            # a per-attempt timing lottery on active curves; other
            # failures keep the bounded 15/30/60 s exponent and the
            # generic schedule is unchanged.
            (HOT_QUOTE_RETRY_BASE_SECONDS
             if hot and is_transient_slot_timing_result(result)
             else HOT_QUOTE_RETRY_MAX_SECONDS if hot
             else QUOTE_RETRY_MAX_SECONDS),
            source, claim_token,
            substitution_next_seconds is not None,
        )


_record_quote_poll_result = record_quote_poll_result


def validate_quote_size_config() -> None:
    """Fail fast unless PUMPFUN_CURVE_QUOTE_SIZE_SOL is a finite 0.001-5 SOL size.

    The quote size is deterministic env config: a bad value can never become
    good by retrying, so validate it at collector startup (worker.py) instead
    of letting the background-task supervisor log and recreate this loop
    every few seconds forever. The loop still calls this first, as
    defence-in-depth for direct callers.
    """
    if not QUOTE_SIZE_SOL.is_finite() or not Decimal("0.001") <= QUOTE_SIZE_SOL <= Decimal("5"):
        raise RuntimeError("PUMPFUN_CURVE_QUOTE_SIZE_SOL_must_be_between_0.001_and_5")


async def _fetch_merged_curve_batch(session, mint: str, *, priority: str):
    """One dual getMultipleAccounts: curve + global + fee_config + mint.

    Previously curve (getAccountInfo), fee batch and priority fee
    were three sequential paced grants per provider and sampled_at
    was stamped at fetch start, so the quote was born older than
    the 1.5 s rugpull gate (2026-12-19). The merged batch is one
    grant/provider with the same byte-identity + 32-slot quorum
    bars; returns (state, addresses, account_pairs, sampled_at)
    where sampled_at is the coherent batch reception time.
    """
    from .pump_fee_evidence import (
        derive_pump_fee_account_addresses, fetch_dual_rpc_account_batch,
    )
    rpc_a = os.getenv("SOLANA_PROVIDER_A_HTTP", "").strip()
    rpc_b = os.getenv("SOLANA_PROVIDER_B_HTTP", "").strip()
    bearer_a = os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip()
    bearer_b = os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip()
    if not rpc_a.startswith("https://") or not rpc_b.startswith("https://"):
        raise RuntimeError("two_https_solana_rpc_providers_required")
    if rpc_a == rpc_b:
        raise RuntimeError("independent_solana_rpc_providers_required")
    curve_address = derive_bonding_curve(mint)
    addresses = derive_pump_fee_account_addresses(mint)
    account_pairs = await fetch_dual_rpc_account_batch(
        session,
        addresses=[curve_address, addresses["global"],
                   addresses["fee_config"], addresses["mint"]],
        rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        max_slot_gap=PUMP_PROVIDER_MAX_SLOT_GAP, priority=priority,
        account_classes=("curve", "global_config", "fee_config", "mint"),
    )
    sampled_at = datetime.now(timezone.utc)
    curve_a, curve_b = account_pairs[curve_address]
    state_a = decode_curve_raw(
        mint, curve_address, curve_a.slot, curve_a.owner, curve_a.data)
    state_b = decode_curve_raw(
        mint, curve_address, curve_b.slot, curve_b.owner, curve_b.data)
    if not _same_curve_state(state_a, state_b):
        raise RuntimeError("pump_curve_provider_quorum_conflict")
    older = state_a if state_a.slot <= state_b.slot else state_b
    state = replace(older, provider_a_slot=state_a.slot,
                    provider_b_slot=state_b.slot)
    return state, addresses, account_pairs, sampled_at


async def _known_pumpswap_venue(pool, mint: str) -> bool:
    """True when a persisted PumpSwap quote proves graduation.

    Graduation is irreversible and the quote row only exists after
    dual-RPC pool/vault quorum, so a hot mint with one never needs
    the bonding-curve batch again (2026-12-19: that batch spent a
    grant/provider and queued ahead of the PumpSwap snapshot that
    actually prices the mint). Fail-soft False: the full curve path
    remains the discovery route and fails closed on its own bars.
    """
    try:
        async with pool.acquire() as conn:
            return bool(await conn.fetchval(
                """SELECT EXISTS(
                     SELECT 1 FROM pumpfun_pumpswap_quotes
                     WHERE mint=$1)""", mint))
    except Exception:
        return False


async def _observe_pumpswap_mint(pool, session, mint: str, *, hot: bool,
                                 rpc_a: str, rpc_b: str,
                                 bearer_a: str, bearer_b: str,
                                 stage_ms: dict) -> str:
    """Fetch, price and persist one PumpSwap quote; return outcome.

    Shared by the graduated branch and the known-venue fast path so
    both are byte-identical. Snapshot/priority/persist timings are
    recorded into stage_ms: priority_wait and persist directly age
    the served quote from sampled_at, snapshot wait does not.
    """
    from .pumpswap_quotes import (
        ATA_RENT_EXEMPT_LAMPORTS, PumpSwapVaultIdentityError,
        fetch_pumpswap_snapshot_and_priority,
        quote_pumpswap_round_trip,
        persist_pool_vault_identity, persist_pumpswap_quote,
    )
    snapshot_started = time.monotonic()
    try:
        snapshot, priority_fee, priority_error = (
            await fetch_pumpswap_snapshot_and_priority(
                session, mint=mint, rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b, hot=hot,
                timings=stage_ms))
    except PumpSwapVaultIdentityError as identity_exc:
        stage_ms["pumpswap"] = int(
            (time.monotonic() - snapshot_started) * 1000)
        async with pool.acquire() as conn:
            await persist_pool_vault_identity(
                conn, identity_exc.identity)
        raise
    stage_ms["pumpswap"] = int(
        (time.monotonic() - snapshot_started) * 1000)
    outcome = priority_error or "ok"
    quote_lamports = int(
        (QUOTE_SIZE_SOL * LAMPORTS_PER_SOL).to_integral_value(
            rounding=ROUND_CEILING
        )
    )
    quote = quote_pumpswap_round_trip(
        snapshot, quote_lamports,
        buy_network_fee_raw=BASE_FEE_LAMPORTS_PER_SIGNATURE, sell_network_fee_raw=BASE_FEE_LAMPORTS_PER_SIGNATURE,
        buy_priority_fee_raw=priority_fee["priority_fee_lamports"] if priority_fee else None,
        sell_priority_fee_raw=priority_fee["priority_fee_lamports"] if priority_fee else None,
        buy_jito_tip_raw=0, sell_jito_tip_raw=0,
        buy_rent_raw=ATA_RENT_EXEMPT_LAMPORTS, sell_rent_raw=0,
    )
    quote = replace(
        quote,
        priority_fee_cu_price_micro_lamports=(
            priority_fee["price_micro_lamports_per_cu"] if priority_fee else None
        ),
        priority_fee_compute_unit_limit=(
            priority_fee["compute_unit_limit"] if priority_fee else 1_400_000
        ),
        priority_fee_common_samples=(
            priority_fee["common_samples"] if priority_fee else 0
        ),
        priority_fee_latest_common_slot=(
            priority_fee["latest_common_slot"] if priority_fee else None
        ),
        priority_fee_error=priority_error,
    )
    persist_started = time.monotonic()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await persist_pumpswap_quote(conn, snapshot, quote)
    stage_ms["persist"] = int(
        (time.monotonic() - persist_started) * 1000)
    return outcome


async def observe_curve_mint(pool: asyncpg.Pool, session: aiohttp.ClientSession, mint: str,
                             *, hot: bool = False, prewarm: bool = False,
                             source: str = "poller",
                             min_attempt_age_seconds: int = 0,
                             substitution_period_seconds: int = 0,
                             substitution_advance_seconds: int = 0) -> str:
    """Claim, then fetch and persist one quorum curve/PumpSwap quote.

    The shared atomic claim is taken before any RPC (2026-12-19):
    the loser returns quote_claim_held spending zero RPC. The claim
    is held until the caller's record_quote_poll_result clears it
    (closing the record-gap duplicate window) or the TTL expires;
    cancellation releases it immediately so the bounded retry
    schedule, not the TTL, governs the next attempt.
    """
    try:
        token = await claim_quote_fetch(
            pool, mint, source=source,
            min_attempt_age_seconds=min_attempt_age_seconds,
            substitution_period_seconds=substitution_period_seconds,
            substitution_advance_seconds=substitution_advance_seconds)
    except asyncio.CancelledError:
        raise
    except Exception:
        LOG.warning("quote_claim_unavailable mint=%s source=%s",
                    mint[:10], source)
        return "quote_claim_unavailable"
    if token is None:
        LOG.info("quote_claim_held mint=%s source=%s", mint[:10], source)
        return QUOTE_CLAIM_HELD
    _QUOTE_CLAIM_CONTEXT.set((mint, token))
    try:
        return await _observe_curve_mint_claimed(
            pool, session, mint, hot=hot, prewarm=prewarm)
    except asyncio.CancelledError:
        try:
            await release_quote_claim(pool, mint, token)
        except Exception:
            pass
        raise


async def _observe_curve_mint_claimed(pool: asyncpg.Pool, session: aiohttp.ClientSession, mint: str,
                             *, hot: bool = False,
                             prewarm: bool = False) -> str:
    """Fetch and persist one quorum curve/PumpSwap quote; return outcome code.

    Shared by the background quote loop and the decision-boundary
    fresh-quote endpoint, so both producers are byte-identical.
    One-round quote (2026-12-19): curve+fee in one dual batch,
    PumpSwap pool+vault candidates in one dual batch, priority fee
    (and Token-2022 epoch) in parallel for hot mints only, explicit
    Jito policy-zero. observed_at is the coherent batch reception
    time. Failures return a safe outcome code and persist nothing
    new (fail-closed); CancelledError propagates.
    """
    outcome = "ok"
    # Batch 32 near-gate pre-warm: a mature awaiting mint with
    # fresh unique>=20 (candidate tier 1) shares the hot RPC
    # priority class. Production 2026-12-25: non-hot curve quotes
    # expired on the 45 s background slot deadline in 54/56
    # attempts, so the pre-warm tier batch 27 added never landed
    # a quote before promotion. Evidence priority is share-bounded
    # inside the same 40/min/provider ceiling (rpc_rate_limit);
    # batch, due override and poll scheduling are unchanged --
    # only ordering inside the existing budget.
    rpc_priority = "evidence" if (hot or prewarm) else "background"
    graduated = False
    fast_path = False
    started = time.monotonic()
    stage_ms: dict[str, int] = {}
    rpc_a = os.getenv("SOLANA_PROVIDER_A_HTTP", "").strip()
    rpc_b = os.getenv("SOLANA_PROVIDER_B_HTTP", "").strip()
    bearer_a = os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip()
    bearer_b = os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip()
    priority_task = None
    epoch_task = None
    rent_task = None
    try:
        if (hot or prewarm) and await _known_pumpswap_venue(pool, mint):
            # Known-venue fast path: no curve batch, no curve-scoped
            # priority/epoch grants; PumpSwap failure is the outcome,
            # never a fallback that spends more (fail-closed).
            graduated = True
            fast_path = True
            outcome = await _observe_pumpswap_mint(
                pool, session, mint, hot=hot or prewarm,
                rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b,
                stage_ms=stage_ms)
        else:
            if hot or prewarm:
                # Priority fee in parallel with the pricing batch: the
                # writable account (curve PDA) is known upfront and the
                # sample-age bar is judged post-hoc against the batch
                # slot with the unchanged 20-slot bound. Graduated mints
                # discard this curve-scoped sample and use the PumpSwap
                # helper's own parallel read.
                from .pumpswap_quotes import (
                    PUMPSWAP_PRIORITY_FEE_MAX_SAMPLE_AGE_SLOTS,
                    fetch_dual_rpc_priority_fee_quote,
                )
                priority_task = asyncio.create_task(
                    fetch_dual_rpc_priority_fee_quote(
                        session, rpc_a=rpc_a, rpc_b=rpc_b,
                        bearer_a=bearer_a, bearer_b=bearer_b,
                        writable_accounts=[derive_bonding_curve(mint)],
                        reference_slot=None, priority=rpc_priority))
                # Epoch only when the mint is already known Token-2022
                # (dual authority observations): starting it blind would
                # spend a grant on SPL mints that never need it.
                known_owner = None
                try:
                    async with pool.acquire() as conn:
                        known_owner = await conn.fetchval(
                            """SELECT owner_program
                               FROM collector_mint_authority_observations
                               WHERE mint=$1
                               GROUP BY owner_program
                               HAVING count(DISTINCT provider_id) >= 2
                               LIMIT 1""", mint)
                except Exception:
                    known_owner = None
                if known_owner == "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb":
                    from .pump_fee_evidence import fetch_dual_rpc_epoch
                    epoch_task = asyncio.create_task(fetch_dual_rpc_epoch(
                        session, rpc_a=rpc_a, rpc_b=rpc_b,
                        bearer_a=bearer_a, bearer_b=bearer_b,
                        priority=rpc_priority))
            batch_started = time.monotonic()
            state, fee_addresses, account_pairs, sampled_at = (
                await _fetch_merged_curve_batch(
                    session, mint, priority=rpc_priority))
            stage_ms["batch"] = int((time.monotonic() - batch_started) * 1000)
            if state.complete:
                graduated = True
                if priority_task is not None:
                    priority_task.cancel()
                    priority_task = None
                if epoch_task is not None:
                    epoch_task.cancel()
                    epoch_task = None
                outcome = await _observe_pumpswap_mint(
                    pool, session, state.mint, hot=hot or prewarm,
                    rpc_a=rpc_a, rpc_b=rpc_b,
                    bearer_a=bearer_a, bearer_b=bearer_b,
                    stage_ms=stage_ms)
            else:
                from .pump_fee_quote_integration import (
                    build_fee_schedule_from_pairs,
                )
                fee_evidence = None
                fee_error = None
                rent_evidence = None
                rent_error = None
                try:
                    # Recovered #690: dynamic ATA rent evidence from
                    # the mint bytes already in this dual-RPC batch
                    # (no extra mint read). Runs parallel to the fee
                    # schedule build; the dual-RPC rent values are
                    # cached per account size, so this is normally a
                    # cache hit. Failure only loses exactness: the
                    # quote falls back to the labelled conservative
                    # reserve, never to a guessed deposit.
                    mint_a, mint_b = account_pairs[fee_addresses["mint"]]
                    if mint_a.owner != mint_b.owner or mint_a.data != mint_b.data:
                        rent_error = "pump_ata_rent_mint_provider_conflict"
                    else:
                        from .pump_ata_rent import (
                            fetch_dual_rpc_ata_rent_reserve)
                        rent_task = asyncio.create_task(
                            fetch_dual_rpc_ata_rent_reserve(
                                session, mint_owner=mint_a.owner,
                                mint_data=mint_a.data,
                                rpc_a=rpc_a, rpc_b=rpc_b,
                                bearer_a=bearer_a, bearer_b=bearer_b,
                                priority=rpc_priority,
                            )
                        )
                except Exception:
                    rent_error = "pump_ata_rent_mint_pair_unavailable"
                try:
                    fee_evidence = await build_fee_schedule_from_pairs(
                        session, curve_state=state, addresses=fee_addresses,
                        account_pairs=account_pairs, rpc_a=rpc_a, rpc_b=rpc_b,
                        bearer_a=bearer_a, bearer_b=bearer_b,
                        priority=rpc_priority, epoch_task=epoch_task)
                    epoch_task = None
                except Exception as fee_exc:
                    fee_error = _safe_fee_error_code(fee_exc)
                    outcome = fee_error
                    LOG.warning(
                        "pump_fee_schedule_unavailable mint=%s reason=%s",
                        mint[:10], fee_error,
                    )
                priority_fee = None
                priority_error = None
                if fee_evidence is None:
                    priority_error = (
                        "priority_fee_skipped_fee_evidence_unavailable"
                    )
                    if priority_task is not None:
                        priority_task.cancel()
                        priority_task = None
                elif priority_task is not None:
                    priority_wait_started = time.monotonic()
                    try:
                        priority_fee = await priority_task
                        if (priority_fee["latest_common_slot"] < state.slot
                                - PUMPSWAP_PRIORITY_FEE_MAX_SAMPLE_AGE_SLOTS):
                            priority_fee = None
                            priority_error = "priority_fee_samples_stale"
                            outcome = priority_error
                    except Exception as priority_exc:
                        priority_error = _safe_fee_error_code(priority_exc)
                        outcome = priority_error
                    stage_ms["priority_wait"] = int(
                        (time.monotonic() - priority_wait_started) * 1000)
                    priority_task = None
                elif fee_evidence is not None:
                    try:
                        from .pumpswap_quotes import (
                            fetch_dual_rpc_priority_fee_quote)
                        priority_fee = await fetch_dual_rpc_priority_fee_quote(
                            session, rpc_a=rpc_a, rpc_b=rpc_b,
                            bearer_a=bearer_a, bearer_b=bearer_b,
                            writable_accounts=[state.address],
                            reference_slot=state.slot, priority=rpc_priority,
                        )
                    except Exception as priority_exc:
                        priority_error = _safe_fee_error_code(priority_exc)
                        outcome = priority_error
                if "priority_wait_started" in locals():
                    stage_ms.setdefault("priority_wait", int(
                        (time.monotonic() - priority_wait_started) * 1000))
                if rent_task is not None:
                    if fee_evidence is None:
                        rent_task.cancel()
                        await asyncio.gather(
                            rent_task, return_exceptions=True)
                        rent_task = None
                    else:
                        try:
                            rent_evidence = await rent_task
                        except asyncio.CancelledError:
                            raise
                        except Exception as rent_exc:
                            rent_error = _safe_fee_error_code(rent_exc)
                            LOG.warning(
                                "pump_ata_rent_reserve_unavailable "
                                "mint=%s reason=%s", mint[:10], rent_error)
                        finally:
                            rent_task = None
                persist_started = time.monotonic()
                await persist_quote(
                    pool, state, QUOTE_SIZE_SOL, fee_evidence,
                    fee_evidence_error=fee_error,
                    ata_rent_evidence=rent_evidence,
                    ata_rent_error=rent_error,
                    priority_fee_lamports=(
                        priority_fee["priority_fee_lamports"] if priority_fee else None
                    ),
                    priority_fee_provenance=priority_fee,
                    priority_fee_error=priority_error,
                    sampled_at=sampled_at,
                )
                stage_ms["persist"] = int(
                    (time.monotonic() - persist_started) * 1000)
    except asyncio.CancelledError:
        if priority_task is not None:
            priority_task.cancel()
        if epoch_task is not None:
            epoch_task.cancel()
        if rent_task is not None:
            rent_task.cancel()
        raise
    except Exception as exc:
        if priority_task is not None:
            priority_task.cancel()
        if epoch_task is not None:
            epoch_task.cancel()
        if rent_task is not None:
            rent_task.cancel()
        outcome = _safe_fee_error_code(exc)
        LOG.warning(
            "pump_curve_quote_unavailable mint=%s reason=%s",
            mint[:10], outcome,
        )
    LOG.info(
        "quote_fetch mint=%s hot=%s prewarm=%s graduated=%s fast_path=%s outcome=%s "
        "total_ms=%d batch_ms=%s pumpswap_ms=%s snapshot_ms=%s "
        "priority_wait_ms=%s persist_ms=%s",
        mint[:10], hot, prewarm, graduated, fast_path, outcome,
        int((time.monotonic() - started) * 1000),
        stage_ms.get("batch"), stage_ms.get("pumpswap"),
        stage_ms.get("snapshot"), stage_ms.get("priority_wait"),
        stage_ms.get("persist"))
    if graduated and is_terminal_quote_outcome(outcome):
        # Cross-record only terminal verdicts (2026-12-23 batch 3):
        # recording ok/transient outcomes here pushed the PumpSwap
        # owner's next_attempt_at out by this producer's cadence
        # (non-hot 180 s > the 120 s envelope bound), so the owner
        # could not refresh its own quote in time. A terminal
        # verdict is still shared for KNOWN_NONQUOTABLE.
        try:
            from .pumpswap_quotes import record_pumpswap_quote_poll_result
            # Batch 40: a terminal verdict observed on a near-gate
            # (prewarm) fetch cross-records with the same hot
            # scheduling class the owner poller would have used.
            await record_pumpswap_quote_poll_result(
                pool, mint, outcome, hot=hot or prewarm)
        except Exception:
            LOG.warning(
                "pumpswap_poll_state_cross_record_failed mint=%s",
                mint[:10])
    return outcome


# Hot set first, then awaiting candidates by maturity-reachable
# (2026-12-18): mature complete (router tier 0 once quotable), mature
# partial (launch repair can create the tier-0 intersection), young
# complete, young partial, then the generic launch universe. Quoting
# young partials ahead of mature awaiting mints made the quotable set
# and the mature set disjoint, so the router promoted mints that
# could not reach 35 candles inside the hot lease. Hot mints are due
# HOT_QUOTE_DUE_OVERRIDE_SECONDS after their last attempt even when a
# pre-promotion non-hot schedule stored a later next_attempt_at.
CURVE_QUOTE_CANDIDATE_SQL = f"""SELECT l.mint,
          COALESCE(c.candidate_state='awaiting_engine_input',FALSE) AS is_hot,
          COALESCE({near_gate_sql('c')},FALSE)
            AS is_near_gate
   FROM token_launches l
   LEFT JOIN pump_quote_poll_state p ON p.mint=l.mint
   LEFT JOIN paper_candidate_queue c ON c.mint=l.mint
   WHERE l.program_id=$1 AND l.completeness<>'invalid'
     -- Single owner by proven venue (2026-12-23 batch 3): a mint
     -- with a persisted dual-RPC PumpSwap quote is graduated for
     -- good and owned by the PumpSwap producer; re-reading its
     -- bonding curve here burned a grant/provider per refresh
     -- (the hot fast path already skipped it, non-hot did not).
     AND NOT EXISTS (SELECT 1 FROM pumpfun_pumpswap_quotes pq
                     WHERE pq.mint=l.mint)
     AND (p.mint IS NULL OR p.claim_expires_at IS NULL
          OR p.claim_expires_at<=now())
     AND (p.mint IS NULL OR p.next_attempt_at<=now()
          OR ((c.candidate_state='awaiting_engine_input'
               -- Batch 27 near-gate pre-warm: mature awaiting
               -- with fresh unique>=20 shares the hot due
               -- override (sub-tier below hot in ORDER BY), so
               -- its quote is already fresh at promotion.
               OR ({near_gate_sql('c')}))
              -- Source-aware due-override: a decision-endpoint
              -- attempt pushed next_attempt_at +90 s on purpose;
              -- overriding it would re-spend the mint the
              -- endpoint just quoted. Poller attempts: 100 s.
              AND p.last_attempt_source IS DISTINCT FROM 'decision_endpoint'
              AND p.last_attempt_at
                    <= now()-interval '{HOT_QUOTE_DUE_OVERRIDE_SECONDS} seconds'))
   ORDER BY CASE
              WHEN c.candidate_state='awaiting_engine_input' THEN 0
              WHEN {near_gate_sql('c')} THEN 1
              WHEN c.candidate_state='awaiting_evidence'
                   AND l.completeness='complete'
                   AND l.created_slot IS NOT NULL
                   AND l.created_at IS NOT NULL
                   AND {maturity_reachable_sql('c', 'l')} THEN 2
              WHEN c.candidate_state='awaiting_evidence'
                   AND {maturity_reachable_sql('c', 'l')} THEN 3
              WHEN c.candidate_state='awaiting_evidence'
                   AND l.completeness='complete'
                   AND l.created_slot IS NOT NULL
                   AND l.created_at IS NOT NULL THEN 4
              WHEN c.candidate_state='awaiting_evidence' THEN 5
              ELSE 6 END,
            -- Proven activity inside the tier (shared liquid-pair
            -- buys_m5): quoting a dead mature mint ahead of a live
            -- one wastes the batch; unknown activity ranks last in
            -- tier but is never excluded.
            {activity_buys_m5_sql('c')} DESC NULLS LAST,
            p.last_attempt_at ASC NULLS FIRST,
            l.created_record_at DESC
   LIMIT $2"""



async def _dispatch_quote_batch(rows, observe, in_flight: dict,
                                *, wait_seconds: float) -> None:
    """Start one quote batch without head-of-line blocking on non-hot.

    The old gather waited for every mint in the batch: one slow
    non-hot fetch (60 s timeout) held the cycle while the hot
    mints' 100 s due override / 120 s envelope bound expired, so
    the next hot refresh started a full non-hot timeout late
    (2026-12-23 batch 3). Non-hot observes now continue as tracked
    background tasks across cycles; the cycle only waits briefly
    for hot observes. A mint already in flight is never dispatched
    twice (its claim may not be taken yet while it queues on the
    semaphore, so the SQL claim guard alone cannot dedupe it).
    ``rows`` is an iterable of (mint, is_hot, is_near_gate);
    ``in_flight`` maps mint -> Task and is owned by the loop.
    Batch 32: near-gate pre-warm observes do not block the cycle
    wait (only true hot does), but they bypass the non-hot
    semaphore in the loop so a slow background fetch cannot hold
    the pre-warm behind its 45 s deadline expiry.
    """
    for mint in [m for m, task in in_flight.items() if task.done()]:
        in_flight.pop(mint, None)
    hot_tasks = []
    for row in rows:
        mint, is_hot = row[0], row[1]
        is_near_gate = bool(row[2]) if len(row) > 2 else False
        task = in_flight.get(mint)
        if task is None:
            task = asyncio.create_task(
                observe(mint, is_hot, is_near_gate))
            in_flight[mint] = task

            def _done(done_task, _mint=mint):
                in_flight.pop(_mint, None)
                if not done_task.cancelled():
                    # Observe records its own outcome; retrieve any
                    # unexpected exception so it is logged, not
                    # swallowed by the task machinery.
                    exc = done_task.exception()
                    if exc is not None:
                        LOG.warning(
                            "pump_curve_quote_observe_failed mint=%s "
                            "error_type=%s", _mint[:10],
                            type(exc).__name__)

            task.add_done_callback(_done)
        if is_hot:
            hot_tasks.append(task)
    if hot_tasks:
        await asyncio.wait(hot_tasks, timeout=wait_seconds)


async def quote_loop(pool: asyncpg.Pool) -> None:
    validate_quote_size_config()
    timeout = aiohttp.ClientTimeout(total=12)
    connector = aiohttp.TCPConnector(limit=8, ttl_dns_cache=300)
    # Each fee-aware quote fans out to several independent RPC account reads.
    # A durable per-mint scheduler avoids repeatedly selecting the newest launch
    # batch, and backs off 429s without weakening dual-provider evidence.
    semaphore = asyncio.Semaphore(2)
    # Reserve one of the two slots for hot mints (2026-12-23
    # batch 3): non-hot observes hold at most one slot, so a hot
    # mint dispatched next cycle never queues behind two slow
    # non-hot fetches. Total concurrency (and grant pacing) is
    # unchanged. Non-hot observes run as tracked background tasks
    # across cycles (see _dispatch_quote_batch) instead of holding
    # the gather while hot freshness expires.
    nonhot_semaphore = asyncio.Semaphore(1)
    in_flight: dict[str, asyncio.Task] = {}
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        async def observe(mint: str, is_hot: bool,
                          is_near_gate: bool = False) -> None:
            if is_hot or is_near_gate:
                await _observe_quoted(pool, session, mint, is_hot,
                                      semaphore,
                                      prewarm=is_near_gate and not is_hot)
            else:
                async with nonhot_semaphore:
                    await _observe_quoted(pool, session, mint, is_hot,
                                          semaphore)

        try:
            while True:
                cycle_started = time.monotonic()
                try:
                    async with pool.acquire() as conn:
                        rows = await conn.fetch(
                            CURVE_QUOTE_CANDIDATE_SQL,
                            PUMP_PROGRAM_ID, BATCH_LIMIT,
                        )
                    await _dispatch_quote_batch(
                        [(row["mint"], bool(row["is_hot"]),
                          bool(row["is_near_gate"]))
                         for row in rows],
                        observe, in_flight,
                        wait_seconds=float(POLL_SECONDS))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning("pump_curve_quote_cycle_failed error=%s",
                                type(exc).__name__)
                await asyncio.sleep(max(
                    0.0, POLL_SECONDS - (time.monotonic() - cycle_started)))
        finally:
            for task in list(in_flight.values()):
                task.cancel()
            if in_flight:
                await asyncio.gather(*in_flight.values(),
                                     return_exceptions=True)


async def _observe_quoted(pool, session, mint: str, is_hot: bool,
                          semaphore: asyncio.Semaphore,
                          prewarm: bool = False) -> None:
    async with semaphore:
        observe_started = time.monotonic()

        async def fetch_and_record() -> str:
            # Record inside the wait_for task: the claim token lives
            # in a contextvar set by observe_curve_mint, and a child
            # task's context never propagates back to this caller.
            # Recording here clears exactly our claim; claim loser
            # records nothing (winner's schedule untouched).
            outcome = await observe_curve_mint(
                pool, session, mint, hot=is_hot, prewarm=prewarm)
            if outcome != QUOTE_CLAIM_HELD:
                # Batch 40: a near-gate (prewarm) observe records
                # with the hot scheduling class, like the PumpSwap
                # poller. Selection/fetch already treated prewarm
                # as hot-class (due override, tier-1 order,
                # evidence priority, 45 s deadline), but the
                # recorded schedule used the generic class:
                # success refreshed at 180 s (past the 120 s
                # envelope component bound) and failures backed
                # off 120-1800 s, so the quote the gate would
                # judge aged out between successes. Scheduling
                # class only: batch size, pacing and the
                # decision-endpoint +90 s guard are unchanged.
                await record_quote_poll_result(
                    pool, mint, outcome, hot=is_hot or prewarm)
            return outcome

        try:
            outcome = await asyncio.wait_for(
                fetch_and_record(),
                timeout=45 if (is_hot or prewarm) else 60)
        except asyncio.TimeoutError:
            # Head-of-line guard: one slow fetch must not hold its
            # slot past the freshness window. Cancellation releases
            # the claim inside observe_curve_mint. Record the
            # timeout schedule here (no claim token in this context,
            # so a newer claim is untouched).
            outcome = "observe_timeout"
            await record_quote_poll_result(
                pool, mint, outcome, hot=is_hot or prewarm)
        from .acceptance import record_acceptance_event
        await record_acceptance_event(
            pool, kind="quote_attempt", mint=mint,
            venue="curve_or_pumpswap", source="poller",
            outcome="served_fresh" if outcome == "ok" else outcome,
            fetch_ms=int((time.monotonic() - observe_started) * 1000),
            reused=False,
            duplicate=outcome == QUOTE_CLAIM_HELD,
            detail={"hot": is_hot, "prewarm": prewarm})


async def start_quote_task(pool: asyncpg.Pool) -> asyncio.Task:
    return asyncio.create_task(quote_loop(pool), name="pumpfun-curve-quotes")
