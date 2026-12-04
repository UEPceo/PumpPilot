"""Bridge verified dual-RPC Pump account evidence into the net-cost model.

This module does not infer missing fee rates. It binds decoded Global/FeeConfig
and mint transfer-fee evidence to one conservative source slot and can persist
the exact schedule consumed by a quote assessment.
"""
from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from .pump_account_decoders import (
    PUMP_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, Token2022TransferFeeConfig,
    calculate_transfer_fee,
)
from .pump_fee_evidence import DualRpcFeeEvidence, PumpFeeEvidenceError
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
    if (value.provider_a_slot <= 0 or value.provider_b_slot <= 0
            or value.conservative_slot != min(value.provider_a_slot, value.provider_b_slot)
            or abs(value.provider_a_slot - value.provider_b_slot) > 2
            or len(value.account_digest) != 64):
        raise PumpFeeIntegrationError("dual_rpc_fee_evidence_invalid")
    return value


def build_bonding_curve_fee_schedule(
    *,
    global_evidence: DualRpcFeeEvidence,
    fee_config_evidence: DualRpcFeeEvidence,
    mint_owner: str,
    token_2022_evidence: DualRpcFeeEvidence | None = None,
    epoch: int | None = None,
    observed_slot: int | None = None,
    max_slot_age: int = 2,
) -> tuple[FeeScheduleEvidence, PumpFeeRates, dict[str, Any]]:
    """Build a strict schedule from current Pump curve accounts and mint owner."""
    global_ev = _require_evidence(global_evidence, "pump_global")
    config_ev = _require_evidence(fee_config_evidence, "pump_fee_config")
    if global_ev.owner != PUMP_PROGRAM_ID or config_ev.owner == "":
        raise PumpFeeIntegrationError("pump_fee_account_owner_invalid")
    decoded_global = global_ev.decoded
    decoded_config = config_ev.decoded
    if not hasattr(decoded_global, "block0_tax_bps") or not hasattr(decoded_config, "fee_tiers"):
        raise PumpFeeIntegrationError("pump_fee_account_decode_type_invalid")

    market_cap = bonding_curve_market_cap_lamports(
        # The market cap is supplied by the same curve snapshot by the caller
        # through build_bonding_curve_fee_schedule_for_state below.
        1, 1, 1,
    )
    raise PumpFeeIntegrationError("curve_state_required_use_build_bonding_curve_fee_schedule_for_state")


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
    if global_ev.owner != PUMP_PROGRAM_ID or not hasattr(global_ev.decoded, "block0_tax_bps"):
        raise PumpFeeIntegrationError("pump_global_evidence_invalid")
    if not hasattr(config_ev.decoded, "fee_tiers"):
        raise PumpFeeIntegrationError("pump_fee_config_evidence_invalid")
    if not all(hasattr(curve_state, field) for field in (
        "token_total_supply", "virtual_quote_reserves", "virtual_token_reserves", "slot"
    )):
        raise PumpFeeIntegrationError("pump_curve_state_invalid")
    if curve_state.slot <= 0:
        raise PumpFeeIntegrationError("pump_curve_slot_invalid")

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
        if token_2022_evidence is not None or epoch is not None:
            raise PumpFeeIntegrationError("legacy_token_transfer_fee_evidence_unexpected")
        token_program = TokenProgram.LEGACY
        transfer_complete = True
        fee_epoch = None
        token_digest = None
    elif mint_owner == TOKEN_2022_PROGRAM_ID:
        token_ev = _require_evidence(token_2022_evidence, "token_2022_mint")
        if token_ev.owner != TOKEN_2022_PROGRAM_ID or not isinstance(
            token_ev.decoded, Token2022TransferFeeConfig
        ):
            raise PumpFeeIntegrationError("token_2022_transfer_fee_decode_invalid")
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise PumpFeeIntegrationError("token_2022_epoch_required")
        token_config = token_ev.decoded
        token_program = TokenProgram.TOKEN_2022
        transfer_complete = True
        fee_epoch = epoch
        token_digest = token_ev.account_digest
    else:
        raise PumpFeeIntegrationError("mint_token_program_unknown")

    source_slot = min(
        global_ev.conservative_slot, config_ev.conservative_slot,
        token_2022_evidence.conservative_slot if token_2022_evidence else curve_state.slot,
    )
    observed = max(curve_state.slot, observed_slot or curve_state.slot)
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
        "account_digests": {
            "pump_global": global_ev.account_digest,
            "pump_fee_config": config_ev.account_digest,
            "token_2022_mint": token_digest,
        },
        "source_slots": {
            "pump_global_a": global_ev.provider_a_slot,
            "pump_global_b": global_ev.provider_b_slot,
            "pump_fee_config_a": config_ev.provider_a_slot,
            "pump_fee_config_b": config_ev.provider_b_slot,
            "curve": curve_state.slot,
            "token_2022_mint_a": token_2022_evidence.provider_a_slot if token_2022_evidence else None,
            "token_2022_mint_b": token_2022_evidence.provider_b_slot if token_2022_evidence else None,
            "conservative": source_slot,
            "observed": observed,
        },
    }
    return schedule, rates, provenance


def token_2022_transfer_fee_raw(
    evidence: DualRpcFeeEvidence, *, amount_raw: int, epoch: int
) -> int:
    token_ev = _require_evidence(evidence, "token_2022_mint")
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
