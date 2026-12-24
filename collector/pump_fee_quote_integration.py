"""Bridge verified dual-RPC Pump account evidence into the net-cost model.

This module does not infer missing fee rates. It binds decoded Global/FeeConfig
and mint transfer-fee evidence to one conservative source slot and can persist
the exact schedule consumed by a quote assessment.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict
from typing import Any

from .pump_account_decoders import (
    PUMP_FEES_PROGRAM_ID, PUMP_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, Token2022TransferFeeConfig,
    calculate_transfer_fee, decode_pump_global_fees, decode_pump_fee_config,
    decode_token2022_transfer_fee_config,
)
from .pump_fee_evidence import (
    DualRpcFeeEvidence, derive_pump_fee_account_addresses,
    fetch_dual_rpc_account_batch, fetch_dual_rpc_epoch,
)
from .pumpfun_net_quote import (
    FeeScheduleEvidence, FeeTier, NetQuoteError, PumpFeeRates, TokenProgram,
    bonding_curve_fee_rates, bonding_curve_market_cap_lamports,
)

PUMP_PROVIDER_MAX_SLOT_GAP = 32

SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


class PumpFeeIntegrationError(ValueError):
    pass


def _require_evidence(value: DualRpcFeeEvidence | None, kind: str) -> DualRpcFeeEvidence:
    if value is None or value.kind != kind:
        raise PumpFeeIntegrationError("required_" + kind + "_dual_rpc_evidence_missing")
    if (any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0
            for slot in (value.provider_a_slot, value.provider_b_slot, value.conservative_slot))
            or value.conservative_slot != min(value.provider_a_slot, value.provider_b_slot)
            or abs(value.provider_a_slot - value.provider_b_slot) > PUMP_PROVIDER_MAX_SLOT_GAP
            or not isinstance(value.account_digest, str)
            or len(value.account_digest) != 64
            or any(ch not in "0123456789abcdef" for ch in value.account_digest.lower())):
        raise PumpFeeIntegrationError("dual_rpc_fee_evidence_invalid")
    return value


def _dual_rpc_evidence_from_batch(kind: str, address: str, pair, expected_owner: str, decoder):
    account_a, account_b = pair
    if account_a.owner != expected_owner or account_b.owner != expected_owner:
        raise PumpFeeIntegrationError("fee_account_owner_mismatch")
    if account_a.owner != account_b.owner or account_a.data != account_b.data:
        raise PumpFeeIntegrationError("fee_account_provider_state_conflict")
    digest = hashlib.sha256(account_a.owner.encode() + b"\\0" + account_a.data).hexdigest()
    decoded = decoder(account_a.data, actual_owner=account_a.owner)
    return DualRpcFeeEvidence(
        kind, address, account_a.slot, account_b.slot,
        min(account_a.slot, account_b.slot), digest, decoded,
    )


def _mint_evidence_from_batch(address: str, pair):
    account_a, account_b = pair
    if account_a.owner != account_b.owner or account_a.data != account_b.data:
        raise PumpFeeIntegrationError("mint_provider_state_conflict")
    raw, owner = account_a.data, account_a.owner
    if owner == SPL_TOKEN_PROGRAM_ID:
        if len(raw) != 82 or raw[45] != 1:
            raise PumpFeeIntegrationError("spl_mint_layout_invalid")
        decoded = {
            "supply_raw": int.from_bytes(raw[36:44], "little"),
            "decimals": raw[44],
            "initialized": True,
            "account_data_len": len(raw),
        }
        kind = "spl_token_mint"
    elif owner == TOKEN_2022_PROGRAM_ID:
        if len(raw) < 82 or raw[45] != 1 or raw[44] > 18:
            raise PumpFeeIntegrationError("token_2022_mint_base_layout_invalid")
        if len(raw) == 82:
            decoded = None
        else:
            try:
                decoded = decode_token2022_transfer_fee_config(raw, actual_owner=owner)
            except Exception as exc:
                if "extension_missing" not in str(exc):
                    raise PumpFeeIntegrationError("token_2022_transfer_fee_config_invalid") from None
                decoded = None
        kind = "token_2022_mint"
    else:
        raise PumpFeeIntegrationError("mint_token_program_unknown")
    digest = hashlib.sha256(owner.encode() + b"\\0" + raw).hexdigest()
    evidence = DualRpcFeeEvidence(
        kind, address, account_a.slot, account_b.slot,
        min(account_a.slot, account_b.slot), digest, decoded,
    )
    return owner, evidence


async def fetch_bonding_curve_fee_schedule(session, *, curve_state: Any,
                                           priority: str = "background"):
    """Fetch Pump fee and mint evidence in one coherent dual-RPC account batch."""
    import os
    rpc_a = os.getenv("SOLANA_PROVIDER_A_HTTP", "").strip()
    rpc_b = os.getenv("SOLANA_PROVIDER_B_HTTP", "").strip()
    bearer_a = os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip()
    bearer_b = os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip()
    if (isinstance(curve_state.slot, bool) or not isinstance(curve_state.slot, int)
            or curve_state.slot <= 0):
        raise PumpFeeIntegrationError("pump_curve_slot_invalid")
    addresses = derive_pump_fee_account_addresses(curve_state.mint)
    account_pairs = await fetch_dual_rpc_account_batch(
        session, addresses=[addresses["global"], addresses["fee_config"], addresses["mint"]],
        rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        min_context_slot=curve_state.slot, max_slot_gap=PUMP_PROVIDER_MAX_SLOT_GAP,
        priority=priority,
        account_classes=("global_config", "fee_config", "mint"),
    )
    return await build_fee_schedule_from_pairs(
        session, curve_state=curve_state, addresses=addresses,
        account_pairs=account_pairs, rpc_a=rpc_a, rpc_b=rpc_b,
        bearer_a=bearer_a, bearer_b=bearer_b, priority=priority)


async def build_fee_schedule_from_pairs(session, *, curve_state, addresses,
                                        account_pairs, rpc_a, rpc_b,
                                        bearer_a="", bearer_b="",
                                        priority="background",
                                        epoch_task=None):
    """Fee schedule from an already-fetched dual batch (one-round quote).

    The curve+fee merged batch (2026-12-19) reads curve, global,
    fee_config and mint in one getMultipleAccounts per provider;
    this builds the identical schedule from those pairs. Only a
    Token-2022 mint still needs the dual epoch read; ``epoch_task``
    lets the caller run it in parallel with the priority-fee read.
    """
    global_ev = _dual_rpc_evidence_from_batch(
        "pump_global", addresses["global"], account_pairs[addresses["global"]],
        PUMP_PROGRAM_ID, decode_pump_global_fees,
    )
    config_ev = _dual_rpc_evidence_from_batch(
        "pump_fee_config", addresses["fee_config"], account_pairs[addresses["fee_config"]],
        PUMP_FEES_PROGRAM_ID, decode_pump_fee_config,
    )
    mint_owner, token_evidence = _mint_evidence_from_batch(
        addresses["mint"], account_pairs[addresses["mint"]],
    )
    epoch = None
    if mint_owner == TOKEN_2022_PROGRAM_ID:
        if epoch_task is not None:
            epoch = await epoch_task
        else:
            epoch = await fetch_dual_rpc_epoch(
                session, rpc_a=rpc_a, rpc_b=rpc_b,
                bearer_a=bearer_a, bearer_b=bearer_b, priority=priority,
            )
    elif epoch_task is not None:
        epoch_task.cancel()
    return build_bonding_curve_fee_schedule_for_state(
        curve_state=curve_state, global_evidence=global_ev,
        fee_config_evidence=config_ev, mint_owner=mint_owner,
        token_2022_evidence=token_evidence, epoch=epoch,
        observed_slot=curve_state.slot,
    )


def build_bonding_curve_fee_schedule_for_state(
    *,
    curve_state: Any,
    global_evidence: DualRpcFeeEvidence,
    fee_config_evidence: DualRpcFeeEvidence,
    mint_owner: str,
    token_2022_evidence: DualRpcFeeEvidence | None = None,
    epoch: int | None = None,
    observed_slot: int | None = None,
    max_slot_age: int = PUMP_PROVIDER_MAX_SLOT_GAP,
) -> tuple[FeeScheduleEvidence, PumpFeeRates, dict[str, Any]]:
    global_ev = _require_evidence(global_evidence, "pump_global")
    config_ev = _require_evidence(fee_config_evidence, "pump_fee_config")
    if not hasattr(global_ev.decoded, "block0_tax_bps"):
        raise PumpFeeIntegrationError("pump_global_evidence_invalid")
    if not hasattr(config_ev.decoded, "fee_tiers"):
        raise PumpFeeIntegrationError("pump_fee_config_evidence_invalid")
    if not all(hasattr(curve_state, field) for field in (
        "token_total_supply", "virtual_quote_reserves", "virtual_token_reserves", "slot"
    )):
        raise PumpFeeIntegrationError("pump_curve_state_invalid")
    if isinstance(curve_state.slot, bool) or not isinstance(curve_state.slot, int) or curve_state.slot <= 0:
        raise PumpFeeIntegrationError("pump_curve_slot_invalid")
    block0_bps = global_ev.decoded.block0_tax_bps
    if isinstance(block0_bps, bool) or not isinstance(block0_bps, int) or not 0 <= block0_bps <= 10_000:
        raise PumpFeeIntegrationError("pump_block0_fee_rate_invalid")

    market_cap = bonding_curve_market_cap_lamports(
        curve_state.token_total_supply,
        curve_state.virtual_quote_reserves,
        curve_state.virtual_token_reserves,
    )
    tiers = tuple(FeeTier(
        market_cap_threshold=t.market_cap_lamports_threshold,
        protocol_fee_bps=t.fees.protocol_fee_bps,
        creator_fee_bps=t.fees.creator_fee_bps,
        lp_fee_bps=t.fees.lp_fee_bps,
    ) for t in config_ev.decoded.fee_tiers)
    try:
        rates = bonding_curve_fee_rates(
            global_ev.decoded.fee_basis_points,
            global_ev.decoded.creator_fee_basis_points,
            tiers,
            market_cap,
        )
    except NetQuoteError as exc:
        raise PumpFeeIntegrationError(str(exc)) from None

    token_config: Token2022TransferFeeConfig | None = None
    if mint_owner == SPL_TOKEN_PROGRAM_ID:
        mint_ev = _require_evidence(token_2022_evidence, "spl_token_mint")
        if (not isinstance(mint_ev.decoded, dict)
                or mint_ev.decoded.get("initialized") is not True
                or not isinstance(mint_ev.decoded.get("decimals"), int)
                or not 0 <= mint_ev.decoded["decimals"] <= 18):
            raise PumpFeeIntegrationError("spl_mint_evidence_invalid")
        if epoch is not None:
            raise PumpFeeIntegrationError("legacy_token_epoch_unexpected")
        token_program = TokenProgram.LEGACY
        transfer_complete = True
        fee_epoch = None
        token_digest = mint_ev.account_digest
        token_config = None
    elif mint_owner == TOKEN_2022_PROGRAM_ID:
        token_ev = _require_evidence(token_2022_evidence, "token_2022_mint")
        if token_ev.decoded is not None and not isinstance(
            token_ev.decoded, Token2022TransferFeeConfig
        ):
            raise PumpFeeIntegrationError("token_2022_transfer_fee_decode_invalid")
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise PumpFeeIntegrationError("token_2022_epoch_required")
        token_program = TokenProgram.TOKEN_2022
        transfer_complete = True
        fee_epoch = epoch
        token_digest = token_ev.account_digest
        token_config = token_ev.decoded
    else:
        raise PumpFeeIntegrationError("mint_token_program_unknown")

    source_slot = min(
        global_ev.conservative_slot, config_ev.conservative_slot,
        token_2022_evidence.conservative_slot if token_2022_evidence else curve_state.slot,
    )
    observed = max(
        curve_state.slot, global_ev.conservative_slot, config_ev.conservative_slot,
        token_2022_evidence.conservative_slot if token_2022_evidence else 0,
        observed_slot or 0,
    )
    if observed < source_slot or observed - source_slot > max_slot_age:
        raise PumpFeeIntegrationError("pump_fee_schedule_evidence_stale")
    schedule = FeeScheduleEvidence(
        protocol_fee_bps=rates.protocol_fee_bps,
        creator_fee_bps=rates.creator_fee_bps,
        lp_fee_bps=rates.lp_fee_bps,
        block0_fee_bps=global_ev.decoded.block0_tax_bps,
        token_program=token_program,
        token_transfer_fee_complete=transfer_complete,
        fee_epoch=fee_epoch,
        source_slot=source_slot,
        observed_slot=observed,
        max_slot_age=max_slot_age,
    )
    provenance = {
        "venue": "pump_bonding_curve",
        "market_cap_lamports": str(market_cap),
        "fee_tier": {
            "protocol_fee_bps": rates.protocol_fee_bps,
            "creator_fee_bps": rates.creator_fee_bps,
            "lp_fee_bps": rates.lp_fee_bps,
            "block0_fee_bps": global_ev.decoded.block0_tax_bps,
        },
        "token_program": token_program.value,
        "token_2022_fee_epoch": fee_epoch,
        "token_transfer_fee_config": (
            {
                "older": asdict(token_config.older),
                "newer": asdict(token_config.newer),
            } if token_config is not None else None
        ),
        "account_digests": {
            "pump_global": global_ev.account_digest,
            "pump_fee_config": config_ev.account_digest,
            "mint_account": token_digest,
        },
        "source_slots": {
            "pump_global_a": global_ev.provider_a_slot,
            "pump_global_b": global_ev.provider_b_slot,
            "pump_fee_config_a": config_ev.provider_a_slot,
            "pump_fee_config_b": config_ev.provider_b_slot,
            "curve": curve_state.slot,
            "mint_provider_a_slot": token_2022_evidence.provider_a_slot if token_2022_evidence else None,
            "mint_provider_b_slot": token_2022_evidence.provider_b_slot if token_2022_evidence else None,
            "conservative": source_slot,
            "observed": observed,
        },
    }
    return schedule, rates, provenance


def calculate_pump_net_round_trip(*, curve_state: Any, global_evidence: DualRpcFeeEvidence, fee_config_evidence: DualRpcFeeEvidence, mint_owner: str, amounts, token_2022_evidence: DualRpcFeeEvidence | None = None, epoch: int | None = None, observed_slot: int | None = None, max_slot_age: int = PUMP_PROVIDER_MAX_SLOT_GAP):
    """Use the shared net-of-cost calculator with the verified Pump fee schedule."""
    from .pumpfun_net_quote import calculate_net_round_trip
    schedule, rates, provenance = build_bonding_curve_fee_schedule_for_state(
        curve_state=curve_state, global_evidence=global_evidence,
        fee_config_evidence=fee_config_evidence, mint_owner=mint_owner,
        token_2022_evidence=token_2022_evidence, epoch=epoch,
        observed_slot=observed_slot, max_slot_age=max_slot_age,
    )
    try:
        result = calculate_net_round_trip(schedule, amounts)
    except NetQuoteError as exc:
        raise PumpFeeIntegrationError(str(exc)) from None
    return result, rates, provenance


def token_2022_transfer_fee_raw(
    evidence: DualRpcFeeEvidence, *, amount_raw: int, epoch: int
) -> int:
    token_ev = _require_evidence(evidence, "token_2022_mint")
    if isinstance(amount_raw, bool) or not isinstance(amount_raw, int) or amount_raw < 0:
        raise PumpFeeIntegrationError("transfer_amount_invalid")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
        raise PumpFeeIntegrationError("token_2022_epoch_invalid")
    if token_ev.decoded is None:
        return 0
    if not isinstance(token_ev.decoded, Token2022TransferFeeConfig):
        raise PumpFeeIntegrationError("token_2022_transfer_fee_decode_invalid")
    try:
        return calculate_transfer_fee(amount_raw, token_ev.decoded.for_epoch(epoch))
    except (ValueError, TypeError) as exc:
        raise PumpFeeIntegrationError(str(exc)) from None


async def persist_fee_schedule_evidence(conn, *, mint: str, schedule: FeeScheduleEvidence,
                                        rates: PumpFeeRates, provenance: dict[str, Any]) -> int:
    """Persist immutable source digests and the exact schedule used by a quote."""
    if not isinstance(mint, str) or not mint:
        raise PumpFeeIntegrationError("fee_schedule_mint_missing")
    payload = {
        "protocol_fee_bps": rates.protocol_fee_bps,
        "creator_fee_bps": rates.creator_fee_bps,
        "lp_fee_bps": rates.lp_fee_bps,
        "block0_fee_bps": schedule.block0_fee_bps,
        "token_program": schedule.token_program.value,
        "token_transfer_fee_complete": schedule.token_transfer_fee_complete,
        "fee_epoch": schedule.fee_epoch,
        "source_slot": schedule.source_slot,
        "observed_slot": schedule.observed_slot,
        "provenance": provenance,
    }
    row = await conn.fetchrow(
        """INSERT INTO pump_fee_schedule_observations
           (mint,venue,source_slot,observed_slot,fee_epoch,fee_schedule,account_digests)
           VALUES($1,'pump_bonding_curve',$2,$3,$4,$5::jsonb,$6::jsonb)
           RETURNING evidence_id""",
        mint, schedule.source_slot, schedule.observed_slot, schedule.fee_epoch,
        json.dumps(payload, separators=(",", ":"), sort_keys=True),
        json.dumps(provenance.get("account_digests", {}), separators=(",", ":"), sort_keys=True),
    )
    return int(row["evidence_id"])
