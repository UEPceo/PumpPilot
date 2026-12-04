"""Bridge verified dual-RPC Pump account evidence into the net-cost model.

This module does not infer missing fee rates. It binds decoded Global/FeeConfig
and mint transfer-fee evidence to one conservative source slot and can persist
the exact schedule consumed by a quote assessment.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from typing import Any

from .pump_account_decoders import (
    PUMP_FEES_PROGRAM_ID, PUMP_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, Token2022TransferFeeConfig,
    calculate_transfer_fee,
)
from .pump_fee_evidence import (
    DualRpcFeeEvidence, derive_pump_fee_account_addresses,
    fetch_dual_rpc_epoch, fetch_dual_rpc_fee_evidence,
    fetch_dual_rpc_mint_fee_evidence,
)
from .pumpfun_net_quote import (
    FeeScheduleEvidence, FeeTier, NetQuoteError, PumpFeeRates, TokenProgram,
    bonding_curve_fee_rates, bonding_curve_market_cap_lamports,
)

SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


class PumpFeeIntegrationError(ValueError):
    pass


def _require_evidence(value: DualRpcFeeEvidence | None, kind: str) -> DualRpcFeeEvidence:
    if value is None or value.kind != kind:
        raise PumpFeeIntegrationError("required_" + kind + "_dual_rpc_evidence_missing")
    if (any(isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0
            for slot in (value.provider_a_slot, value.provider_b_slot, value.conservative_slot))
            or value.conservative_slot != min(value.provider_a_slot, value.provider_b_slot)
            or abs(value.provider_a_slot - value.provider_b_slot) > 2
            or not isinstance(value.account_digest, str)
            or len(value.account_digest) != 64
            or any(ch not in "0123456789abcdef" for ch in value.account_digest.lower())):
        raise PumpFeeIntegrationError("dual_rpc_fee_evidence_invalid")
    return value


async def fetch_bonding_curve_fee_schedule(session, *, curve_state: Any):
    """Fetch fee, mint-program and epoch evidence from the configured independent RPCs."""
    import os
    rpc_a = os.getenv("SOLANA_PROVIDER_A_HTTP", "").strip()
    rpc_b = os.getenv("SOLANA_PROVIDER_B_HTTP", "").strip()
    bearer_a = os.getenv("SOLANA_PROVIDER_A_BEARER_TOKEN", "").strip()
    bearer_b = os.getenv("SOLANA_PROVIDER_B_BEARER_TOKEN", "").strip()
    addresses = derive_pump_fee_account_addresses(curve_state.mint)
    global_ev, config_ev, mint_result = await asyncio.gather(
        fetch_dual_rpc_fee_evidence(
            session, kind="pump_global", address=addresses["global"],
            rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        ),
        fetch_dual_rpc_fee_evidence(
            session, kind="pump_fee_config", address=addresses["fee_config"],
            rpc_a=rpc_a, rpc_b=rpc_b, bearer_a=bearer_a, bearer_b=bearer_b,
        ),
        fetch_dual_rpc_mint_fee_evidence(
            session, mint=curve_state.mint, rpc_a=rpc_a, rpc_b=rpc_b,
            bearer_a=bearer_a, bearer_b=bearer_b,
        ),
    )
    mint_owner, token_evidence = mint_result
    epoch = None
    if token_evidence is not None:
        epoch = await fetch_dual_rpc_epoch(
            session, rpc_a=rpc_a, rpc_b=rpc_b,
            bearer_a=bearer_a, bearer_b=bearer_b,
        )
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
    max_slot_age: int = 2,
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


def calculate_pump_net_round_trip(*, curve_state: Any, global_evidence: DualRpcFeeEvidence, fee_config_evidence: DualRpcFeeEvidence, mint_owner: str, amounts, token_2022_evidence: DualRpcFeeEvidence | None = None, epoch: int | None = None, observed_slot: int | None = None, max_slot_age: int = 2):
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
