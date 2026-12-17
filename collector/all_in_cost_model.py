"""Strict all-in accounting for landed and failed Solana transaction attempts.

Amounts are lamports and must come from finalized transaction metadata or
dual-RPC proof. Unknown outcomes are not treated as zero-cost attempts.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import re
from typing import Any, Iterable


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_LANDED = {"confirmed_success", "confirmed_failure"}
_ALLOWED = _LANDED | {"confirmed_not_landed"}


class AttemptCostError(ValueError):
    pass


@dataclass(frozen=True)
class AttemptCost:
    trade_id: str
    attempt_id: str
    status: str
    base_fee_lamports: int
    priority_fee_lamports: int
    total_network_fee_lamports: int
    jito_tip_paid_lamports: int
    rent_deposit_lamports: int
    rent_refund_lamports: int
    cash_cost_lamports: int
    evidence_sha256: str


@dataclass(frozen=True)
class TradeAttemptCosts:
    trade_id: str
    attempts: int
    landed_successes: int
    landed_failures: int
    confirmed_not_landed: int
    base_fee_lamports: int
    priority_fee_lamports: int
    total_network_fee_lamports: int
    jito_tip_paid_lamports: int
    realized_attempt_cost_lamports: int
    rent_deposit_lamports: int
    rent_refund_lamports: int
    rent_still_locked_lamports: int
    all_in_cash_cost_lamports: int


def _amount(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise AttemptCostError(f"{name}_invalid")
    return value


def _timestamp(value: Any) -> None:
    if not isinstance(value, str) or not value:
        raise AttemptCostError("observed_at_missing")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise AttemptCostError("observed_at_invalid") from None
    if parsed.tzinfo is None:
        raise AttemptCostError("observed_at_timezone_missing")


def _canonical_sha256(value: dict[str, Any]) -> str:
    try:
        encoded = json.dumps(
            value, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError):
        raise AttemptCostError("attempt_evidence_not_canonicalizable") from None
    return hashlib.sha256(encoded).hexdigest()


def validate_attempt_cost(raw: Any) -> AttemptCost:
    """Validate one transaction attempt; never infer zero from missing evidence."""
    if not isinstance(raw, dict):
        raise AttemptCostError("attempt_evidence_missing")
    trade_id, attempt_id, status = raw.get("trade_id"), raw.get("attempt_id"), raw.get("status")
    if not isinstance(trade_id, str) or not trade_id.strip():
        raise AttemptCostError("trade_id_missing")
    if not isinstance(attempt_id, str) or not attempt_id.strip():
        raise AttemptCostError("attempt_id_missing")
    if status not in _ALLOWED:
        raise AttemptCostError("attempt_outcome_unknown")
    digest = raw.get("evidence_sha256")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
        raise AttemptCostError("attempt_evidence_digest_invalid")
    _timestamp(raw.get("observed_at"))
    slot = _amount(raw.get("slot"), "slot")
    if slot <= 0:
        raise AttemptCostError("slot_invalid")
    if raw.get("provider_count") != 2 or raw.get("provider_agreement") is not True:
        raise AttemptCostError("attempt_dual_rpc_proof_missing")

    if status in _LANDED:
        if raw.get("dual_rpc_reconciled") is not True:
            raise AttemptCostError("attempt_dual_rpc_proof_missing")
        if raw.get("attempt_cost_evidence_complete") is not True:
            raise AttemptCostError("attempt_cost_evidence_incomplete")
        if raw.get("meta_fee_source") != "finalized_transaction_meta":
            raise AttemptCostError("attempt_meta_fee_provenance_missing")
        if raw.get("priority_fee_source") != "finalized_compute_budget_message":
            raise AttemptCostError("attempt_priority_fee_provenance_missing")
        if raw.get("jito_tip_evidence_complete") is not True:
            raise AttemptCostError("attempt_jito_evidence_incomplete")
        if raw.get("rent_evidence_complete") is not True:
            raise AttemptCostError("attempt_rent_evidence_incomplete")
        total_fee = _amount(raw.get("meta_fee_lamports"), "meta_fee_lamports")
        priority_fee = _amount(raw.get("priority_fee_lamports"), "priority_fee_lamports")
        tip = _amount(raw.get("jito_tip_paid_lamports"), "jito_tip_paid_lamports")
        rent_deposit = _amount(raw.get("rent_deposit_lamports"), "rent_deposit_lamports")
        rent_refund = _amount(raw.get("rent_refund_lamports"), "rent_refund_lamports")
        if priority_fee > total_fee:
            raise AttemptCostError("priority_fee_exceeds_transaction_fee")
        if rent_refund > rent_deposit + _amount(raw.get("prior_rent_balance_lamports", 0), "prior_rent_balance_lamports"):
            raise AttemptCostError("rent_refund_exceeds_observed_rent_balance")
        if status == "confirmed_failure" and raw.get("transaction_error") in (None, "", False):
            raise AttemptCostError("failed_attempt_error_missing")
        if status == "confirmed_failure":
            if raw.get("jito_tip_source") != "finalized_failed_transaction_atomic_rollback":
                raise AttemptCostError("failed_attempt_tip_rollback_proof_missing")
            if raw.get("rent_source") != "finalized_failed_transaction_atomic_rollback":
                raise AttemptCostError("failed_attempt_rent_rollback_proof_missing")
        else:
            if raw.get("jito_tip_source") != "finalized_system_program_transfer_instructions":
                raise AttemptCostError("attempt_jito_tip_provenance_missing")
            if raw.get("rent_source") != "finalized_system_create_and_token_close_instructions":
                raise AttemptCostError("attempt_rent_provenance_missing")
        if status == "confirmed_success" and raw.get("transaction_error") not in (None, "", False):
            raise AttemptCostError("successful_attempt_has_error")
        # Solana transaction state changes are atomic. A landed failure pays
        # meta.fee, but cannot commit a Jito transfer or account rent movement.
        if status == "confirmed_failure" and (tip != 0 or rent_deposit != 0 or rent_refund != 0):
            raise AttemptCostError("failed_attempt_has_state_change_costs")
        base_fee = total_fee - priority_fee
        # The RPC meta.fee is already the complete network fee. Do not add
        # priority fee to it a second time.
        cash_cost = total_fee + tip + rent_deposit - rent_refund
    else:
        proof = raw.get("not_landed_proof")
        if not isinstance(proof, dict):
            raise AttemptCostError("not_landed_proof_missing")
        provider_a, provider_b = proof.get("provider_a"), proof.get("provider_b")
        if (not isinstance(provider_a, str) or not provider_a.strip()
                or not isinstance(provider_b, str) or not provider_b.strip()
                or provider_a == provider_b
                or not isinstance(proof.get("signature"), str)
                or not proof.get("signature")
                or proof.get("status_a") is not None
                or proof.get("status_b") is not None):
            raise AttemptCostError("not_landed_proof_invalid")
        _timestamp(proof.get("checked_at"))
        proof_digest = raw.get("not_landed_proof_sha256")
        if (not isinstance(proof_digest, str) or not _SHA256.fullmatch(proof_digest)
                or proof_digest != _canonical_sha256(proof)):
            raise AttemptCostError("not_landed_proof_digest_invalid")
        for field in ("meta_fee_lamports", "priority_fee_lamports",
                      "jito_tip_paid_lamports", "rent_deposit_lamports",
                      "rent_refund_lamports"):
            if _amount(raw.get(field), field) != 0:
                raise AttemptCostError("not_landed_attempt_cannot_claim_chain_costs")
        base_fee = total_fee = priority_fee = tip = rent_deposit = rent_refund = cash_cost = 0

    evidence_payload = {key: value for key, value in raw.items() if key != "evidence_sha256"}
    if digest != _canonical_sha256(evidence_payload):
        raise AttemptCostError("attempt_evidence_digest_mismatch")

    return AttemptCost(
        trade_id=trade_id, attempt_id=attempt_id, status=status,
        base_fee_lamports=base_fee, priority_fee_lamports=priority_fee,
        total_network_fee_lamports=total_fee, jito_tip_paid_lamports=tip,
        rent_deposit_lamports=rent_deposit, rent_refund_lamports=rent_refund,
        cash_cost_lamports=cash_cost, evidence_sha256=digest,
    )


def aggregate_trade_attempt_costs(attempts: Iterable[dict[str, Any]]) -> tuple[TradeAttemptCosts, ...]:
    """Aggregate every attempt by trade; failed landed attempts remain charged."""
    parsed = [validate_attempt_cost(item) for item in attempts]
    seen: set[tuple[str, str]] = set()
    grouped: dict[str, list[AttemptCost]] = {}
    for item in parsed:
        key = (item.trade_id, item.attempt_id)
        if key in seen:
            raise AttemptCostError("duplicate_attempt_id")
        seen.add(key)
        grouped.setdefault(item.trade_id, []).append(item)

    output = []
    for trade_id in sorted(grouped):
        rows = grouped[trade_id]
        rent_deposit = sum(x.rent_deposit_lamports for x in rows)
        rent_refund = sum(x.rent_refund_lamports for x in rows)
        output.append(TradeAttemptCosts(
            trade_id=trade_id,
            attempts=len(rows),
            landed_successes=sum(x.status == "confirmed_success" for x in rows),
            landed_failures=sum(x.status == "confirmed_failure" for x in rows),
            confirmed_not_landed=sum(x.status == "confirmed_not_landed" for x in rows),
            base_fee_lamports=sum(x.base_fee_lamports for x in rows),
            priority_fee_lamports=sum(x.priority_fee_lamports for x in rows),
            total_network_fee_lamports=sum(x.total_network_fee_lamports for x in rows),
            jito_tip_paid_lamports=sum(x.jito_tip_paid_lamports for x in rows),
            realized_attempt_cost_lamports=(
                sum(x.total_network_fee_lamports for x in rows)
                + sum(x.jito_tip_paid_lamports for x in rows)
            ),
            rent_deposit_lamports=rent_deposit,
            rent_refund_lamports=rent_refund,
            rent_still_locked_lamports=max(0, rent_deposit - rent_refund),
            all_in_cash_cost_lamports=sum(x.cash_cost_lamports for x in rows),
        ))
    return tuple(output)


def apply_all_in_attempt_costs(
    gross_pnl_by_trade: dict[str, int],
    attempt_costs: Iterable[dict[str, Any]],
) -> dict[str, dict[str, int]]:
    """Apply realized attempt costs to gross PnL and report rent liquidity separately.

    Gross PnL must exclude network fees, tips and rent cash movements and must
    come from swap-side quote/token deltas, not wallet lamport deltas. Refundable
    rent still locked is a cash requirement, not a realized loss. It is not
    deducted from economic PnL unless a separate finalized closure proves loss.
    Trades with costs but no closed gross PnL are rejected.
    """
    if not isinstance(gross_pnl_by_trade, dict) or not gross_pnl_by_trade:
        raise AttemptCostError("gross_trade_pnl_missing")
    for trade_id, pnl in gross_pnl_by_trade.items():
        if not isinstance(trade_id, str) or not trade_id.strip():
            raise AttemptCostError("gross_trade_id_invalid")
        if isinstance(pnl, bool) or not isinstance(pnl, int):
            raise AttemptCostError("gross_trade_pnl_invalid")
    totals = aggregate_trade_attempt_costs(attempt_costs)
    cost_map = {x.trade_id: x.realized_attempt_cost_lamports for x in totals}
    cash_map = {x.trade_id: x.all_in_cash_cost_lamports for x in totals}
    locked_map = {x.trade_id: x.rent_still_locked_lamports for x in totals}
    if set(cost_map) - set(gross_pnl_by_trade):
        raise AttemptCostError("costs_without_closed_trade_pnl")
    # No silent zero: a closed trade without a complete attempt
    # manifest has unknown failure cost, not zero failure cost.
    if set(gross_pnl_by_trade) - set(cost_map):
        raise AttemptCostError("closed_trade_attempt_manifest_missing")
    result = {}
    for trade_id, gross in gross_pnl_by_trade.items():
        realized_costs = cost_map.get(trade_id, 0)
        cash_requirement = cash_map.get(trade_id, 0)
        locked_rent = locked_map.get(trade_id, 0)
        result[trade_id] = {
            "gross_pnl_lamports": gross,
            "realized_attempt_cost_lamports": realized_costs,
            "all_in_attempt_cash_requirement_lamports": cash_requirement,
            "rent_still_locked_lamports": locked_rent,
            "net_after_realized_attempt_cost_lamports": gross - realized_costs,
        }
    return result


def ex_ante_failure_cost_lamports(
    *, base_fee_lamports: int, priority_fee_lamports: int,
    jito_tip_lamports: int | None, failure_probability: float,
    expected_attempts: float = 1.0,
) -> int:
    """Expected failure-cost component for entry cost (audit 2.3).

    Unknown Jito tip is not zero: caller must pass an explicit policy
    value. Probability/attempts are bounded; result is rounded up so
    the estimate never understates by truncation.
    """
    import math
    for name, value in (("base_fee", base_fee_lamports),
                        ("priority_fee", priority_fee_lamports),
                        ("jito_tip", jito_tip_lamports)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise AttemptCostError(f"ex_ante_{name}_unknown_or_invalid")
    if not 0.0 <= failure_probability <= 1.0:
        raise AttemptCostError("ex_ante_failure_probability_invalid")
    if not 1.0 <= expected_attempts <= 10.0:
        raise AttemptCostError("ex_ante_expected_attempts_invalid")
    per_attempt = base_fee_lamports + priority_fee_lamports + jito_tip_lamports
    return math.ceil(per_attempt * failure_probability * expected_attempts)


def reconcile_closed_outcome(
    *, trade_id: str, gross_pnl_lamports: int,
    attempt_manifest: Iterable[dict[str, Any]],
) -> dict[str, int | str]:
    """ClosedTradeOutcome reconciliation with complete attempt manifest."""
    applied = apply_all_in_attempt_costs(
        {trade_id: gross_pnl_lamports}, attempt_manifest)[trade_id]
    return {"trade_id": trade_id, **applied}
