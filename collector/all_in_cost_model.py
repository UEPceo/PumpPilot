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
    success_cost_lamports: int
    failed_cost_lamports: int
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


canonical_sha256 = _canonical_sha256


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
    if raw.get("last_valid_block_height") is not None:
        if _amount(raw["last_valid_block_height"], "last_valid_block_height") <= 0:
            raise AttemptCostError("last_valid_block_height_invalid")
        recent = raw.get("recent_blockhash")
        base58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        if (not isinstance(recent, str) or not 32 <= len(recent) <= 44
                or any(char not in base58 for char in recent)):
            raise AttemptCostError("attempt_recent_blockhash_binding_missing")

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
        if (proof.get("genesis_hash") != "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
                or proof.get("commitment") != "finalized"
                or proof.get("search_transaction_history") is not True):
            raise AttemptCostError("not_landed_proof_mainnet_policy_invalid")
        expiry = _amount(proof.get("last_valid_block_height"), "last_valid_block_height")
        finalized_heights = (
            _amount(proof.get("finalized_block_height_a"), "finalized_block_height_a"),
            _amount(proof.get("finalized_block_height_b"), "finalized_block_height_b"),
        )
        finalized_slots = (
            _amount(proof.get("finalized_slot_a"), "finalized_slot_a"),
            _amount(proof.get("finalized_slot_b"), "finalized_slot_b"),
        )
        recent = proof.get("recent_blockhash")
        base58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        if (proof.get("signature") != raw.get("signature")
                or proof.get("recent_blockhash") != raw.get("recent_blockhash")
                or (raw.get("last_valid_block_height") is not None
                    and expiry != _amount(raw["last_valid_block_height"], "last_valid_block_height"))
                or not isinstance(recent, str) or not 32 <= len(recent) <= 44
                or any(char not in base58 for char in recent)
                or expiry <= 0
                or any(height <= expiry for height in finalized_heights)
                or any(value <= 0 for value in finalized_slots)
                or raw.get("observed_at") != proof.get("checked_at")
                or slot != min(finalized_slots)):
            raise AttemptCostError("not_landed_proof_expiry_or_binding_invalid")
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
            success_cost_lamports=sum(
                x.total_network_fee_lamports + x.jito_tip_paid_lamports
                for x in rows if x.status == "confirmed_success"),
            failed_cost_lamports=sum(
                x.total_network_fee_lamports
                for x in rows if x.status == "confirmed_failure"),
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


# Declared prior for ex-ante failure cost. q is a declared prior, not
# a measurement: it must be replaced by the measured landed-failure
# rate once sealed manifests exist, and its identity travels with the
# cost so stale priors are auditable. Absent prior -> unknown cost,
# never q=0 silently.
DECLARED_FAILURE_PRIOR = {
    "q": 0.10,
    "prior_id": "declared_failure_prior_v1",
    "source": "declared_prior",
}

# Measured prior (design docs/REAL_COST_PRODUCER_DESIGN.md section
# 3.6): a separately named input, published only from >=30 sealed
# manifests by collector/cost_manifest_publication.py. The declared
# prior above stays as the historical declared value; the measured
# one never overwrites it.
MEASURED_FAILURE_PRIOR_ID = "measured_failure_prior_v1"
MEASURED_FAILURE_PRIOR_SOURCE = "measured_sealed_manifests"
MINIMUM_SEALED_MANIFESTS_FOR_MEASURED_PRIOR = 30


def _validate_measured_failure_prior(prior: dict) -> float:
    """Return q for a measured prior, or raise if its provenance is
    incomplete or internally inconsistent. The counts must recompute
    the rate and the Wilson interval must contain it: a hand-typed q
    cannot pass as a measurement."""
    import math

    def _int_field(name: str) -> int:
        value = prior.get(name)
        if isinstance(value, bool) or not isinstance(value, int):
            raise AttemptCostError("ex_ante_failure_prior_measured_invalid")
        return value

    if prior.get("prior_id") != MEASURED_FAILURE_PRIOR_ID:
        raise AttemptCostError("ex_ante_failure_prior_measured_invalid")
    sealed_count = _int_field("sealed_manifest_count")
    landed = _int_field("landed_attempts")
    failures = _int_field("landed_failures")
    if (sealed_count < MINIMUM_SEALED_MANIFESTS_FOR_MEASURED_PRIOR
            or landed < 1 or not 0 <= failures <= landed):
        raise AttemptCostError("ex_ante_failure_prior_measured_invalid")
    q = prior.get("q")
    low, high = prior.get("wilson_low"), prior.get("wilson_high")
    for value in (q, low, high):
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value):
            raise AttemptCostError("ex_ante_failure_prior_measured_invalid")
    if abs(q - failures / landed) > 1e-12 or not 0.0 <= q < 1.0 \
            or not 0.0 <= low <= q <= high <= 1.0 \
            or not isinstance(prior.get("publication_digest"), str) \
            or not prior.get("publication_digest"):
        raise AttemptCostError("ex_ante_failure_prior_measured_invalid")
    return float(q)


def ex_ante_failure_cost_lamports(
    *, signature_fee_lamports: int, priority_fee_lamports: int,
    prior: dict | None = None,
) -> int:
    """Geometric ex-ante failure cost: q/(1-q) * (signature+priority).

    Expected landed failures before one success. Jito tip is excluded
    (rolled back on landed failure); rent is excluded (refundable /
    resolved at seal). q must come from a declared prior object.
    """
    import math
    for name, value in (("signature_fee", signature_fee_lamports),
                        ("priority_fee", priority_fee_lamports)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise AttemptCostError(f"ex_ante_{name}_unknown_or_invalid")
    if isinstance(prior, dict) \
            and prior.get("source") == MEASURED_FAILURE_PRIOR_SOURCE:
        q = _validate_measured_failure_prior(prior)
        return math.ceil(q / (1.0 - q)
                         * (signature_fee_lamports + priority_fee_lamports))
    if not isinstance(prior, dict) or prior.get("source") != "declared_prior" \
            or not prior.get("prior_id"):
        raise AttemptCostError("ex_ante_failure_prior_undeclared")
    q = prior.get("q")
    if isinstance(q, bool) or not isinstance(q, (int, float)) \
            or not math.isfinite(q) or not 0.0 <= q < 1.0:
        raise AttemptCostError("ex_ante_failure_probability_invalid")
    return math.ceil(q / (1.0 - q)
                     * (signature_fee_lamports + priority_fee_lamports))


def reconcile_closed_outcome(
    *, trade_id: str, gross_pnl_lamports: int,
    attempt_manifest: Iterable[dict[str, Any]],
) -> dict[str, int | str]:
    """ClosedTradeOutcome reconciliation with complete attempt manifest."""
    applied = apply_all_in_attempt_costs(
        {trade_id: gross_pnl_lamports}, attempt_manifest)[trade_id]
    return {"trade_id": trade_id, **applied}


def attempt_cost_from_reconcile(reconciled: dict, *, trade_id: str,
                                attempt_id: str, leg: str,
                                wallet: str,
                                last_valid_block_height: int | None = None,
                                recent_blockhash: str | None = None) -> dict:
    """Adapt finalized or expiry-proven attempt evidence into a sealed row."""
    if not isinstance(reconciled, dict):
        raise AttemptCostError("reconciled_attempt_missing")
    if reconciled.get("attempt_cost_evidence_complete") is not True:
        raise AttemptCostError("attempt_cost_evidence_incomplete")
    if not reconciled.get("observed_at"):
        raise AttemptCostError("observed_at_missing")
    if not reconciled.get("signature"):
        raise AttemptCostError("attempt_signature_missing")
    if leg not in {"buy", "sell"} or not isinstance(wallet, str) or not wallet.strip():
        raise AttemptCostError("attempt_leg_or_wallet_invalid")
    status = reconciled.get("status") or reconciled.get("attempt_status")
    manifest = {
        "trade_id": trade_id, "attempt_id": attempt_id,
        "leg": leg, "wallet": wallet,
        "signature": reconciled["signature"],
        "status": status,
        "slot": reconciled.get("slot") or reconciled.get("finalized_slot"),
        "observed_at": reconciled["observed_at"],
        "provider_count": reconciled.get("provider_count"),
        "provider_agreement": reconciled.get("provider_agreement"),
        "dual_rpc_reconciled": reconciled.get("dual_rpc_reconciled"),
    }
    bound_recent_blockhash = recent_blockhash or reconciled.get("recent_blockhash")
    if bound_recent_blockhash is not None:
        manifest["recent_blockhash"] = bound_recent_blockhash
    bound_expiry = last_valid_block_height or reconciled.get("last_valid_block_height")
    if bound_expiry is not None:
        manifest["last_valid_block_height"] = bound_expiry
    if status == "confirmed_not_landed":
        manifest.update({
            "meta_fee_lamports": 0, "priority_fee_lamports": 0,
            "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
            "rent_refund_lamports": 0,
            "not_landed_proof": reconciled.get("not_landed_proof"),
            "not_landed_proof_sha256": reconciled.get("not_landed_proof_sha256"),
        })
    else:
        manifest.update({
            "attempt_cost_evidence_complete": True,
            "meta_fee_lamports": reconciled.get("meta_fee_lamports"),
            "meta_fee_source": reconciled.get("meta_fee_source"),
            "priority_fee_lamports": reconciled.get("priority_fee_lamports"),
            "priority_fee_source": reconciled.get("priority_fee_source"),
            "jito_tip_paid_lamports": reconciled.get("jito_tip_paid_lamports"),
            "jito_tip_evidence_complete": reconciled.get("jito_tip_evidence_complete"),
            "jito_tip_source": reconciled.get("jito_tip_source"),
            "rent_deposit_lamports": reconciled.get("rent_deposit_lamports"),
            "rent_refund_lamports": reconciled.get("rent_refund_lamports"),
            "rent_evidence_complete": reconciled.get("rent_evidence_complete"),
            "rent_source": reconciled.get("rent_source"),
            "transaction_error": reconciled.get("transaction_error"),
            "prior_rent_balance_lamports": reconciled.get("prior_rent_balance_lamports", 0),
        })
        if last_valid_block_height is not None:
            manifest["last_valid_block_height"] = _amount(
                last_valid_block_height, "last_valid_block_height")
            if manifest["last_valid_block_height"] <= 0:
                raise AttemptCostError("last_valid_block_height_invalid")
    manifest["evidence_sha256"] = _canonical_sha256(manifest)
    validate_attempt_cost(manifest)
    return manifest


async def confirm_and_persist_not_landed_attempt(
    conn, *, session, rpc_a, rpc_b, signature: str,
    last_valid_block_height: int, recent_blockhash: str,
    trade_id: str, attempt_id: str, leg: str, wallet: str,
) -> dict:
    """Persist zero cost only after dual-RPC finalized expiry proof.

    If an earlier recovery already persisted the proof, reuse that immutable
    observation instead of generating a new timestamp/digest on every retry.
    """
    existing = await conn.fetchrow(
        """SELECT manifest,evidence_sha256 FROM paper_attempt_costs
           WHERE trade_id=$1 AND attempt_id=$2""",
        trade_id, attempt_id,
    )
    if existing is not None:
        stored = existing["manifest"]
        if isinstance(stored, str):
            stored = json.loads(stored)
        stored_parsed = validate_attempt_cost(stored)
        if (stored_parsed.trade_id != trade_id or stored_parsed.attempt_id != attempt_id):
            raise AttemptCostError("attempt_cost_idempotency_conflict")
        if existing["evidence_sha256"] != stored_parsed.evidence_sha256:
            raise AttemptCostError("attempt_cost_stored_digest_mismatch")
        proof = stored.get("not_landed_proof") or {}
        if (stored.get("status") != "confirmed_not_landed"
                or stored.get("signature") != signature
                or stored.get("leg") != leg or stored.get("wallet") != wallet
                or proof.get("last_valid_block_height") != last_valid_block_height
                or proof.get("recent_blockhash") != recent_blockhash):
            raise AttemptCostError("attempt_cost_idempotency_conflict")
        return stored
    from .live_rpc import confirm_not_landed_on_two_rpcs
    reconciled = await confirm_not_landed_on_two_rpcs(
        session, rpc_a, rpc_b, signature,
        last_valid_block_height=last_valid_block_height,
        recent_blockhash=recent_blockhash,
    )
    manifest = attempt_cost_from_reconcile(
        reconciled, trade_id=trade_id, attempt_id=attempt_id,
        leg=leg, wallet=wallet, last_valid_block_height=last_valid_block_height,
        recent_blockhash=recent_blockhash,
    )
    await persist_attempt_cost(conn, manifest)
    return manifest


async def persist_attempt_cost(conn, manifest: dict) -> None:
    """Persist one validated attempt manifest; restart retries retain evidence.

    For landed transactions, observed_at is only the collector's observation
    time. If recovery repeats the same finalized transaction, all
    transaction-bound fields must match and the first immutable timestamp and
    digest are retained. A not-landed proof includes checked_at inside its
    proof digest and therefore must match exactly.
    """
    parsed = validate_attempt_cost(manifest)

    def same_transaction_evidence(left: dict, right: dict) -> bool:
        left_core = {k: v for k, v in left.items()
                     if k not in {"observed_at", "evidence_sha256"}}
        right_core = {k: v for k, v in right.items()
                      if k not in {"observed_at", "evidence_sha256"}}
        return left_core == right_core

    stored = await conn.fetchrow(
        """SELECT status,manifest,evidence_sha256,signature,leg
           FROM paper_attempt_costs WHERE trade_id=$1 AND attempt_id=$2""",
        parsed.trade_id, parsed.attempt_id,
    )
    if stored is None:
        await conn.execute(
            """INSERT INTO paper_attempt_costs
                 (trade_id,attempt_id,status,manifest,evidence_sha256,
                  realized_cost_lamports,signature,leg)
               VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8)
               ON CONFLICT(trade_id,attempt_id) DO NOTHING""",
            parsed.trade_id, parsed.attempt_id, parsed.status,
            json.dumps(manifest, sort_keys=True), parsed.evidence_sha256,
            parsed.total_network_fee_lamports + parsed.jito_tip_paid_lamports,
            manifest.get("signature"), manifest.get("leg"),
        )
        stored = await conn.fetchrow(
            """SELECT status,manifest,evidence_sha256,signature,leg
               FROM paper_attempt_costs WHERE trade_id=$1 AND attempt_id=$2""",
            parsed.trade_id, parsed.attempt_id,
        )
    if stored is None:
        raise AttemptCostError("attempt_cost_persist_missing")
    stored_manifest = stored["manifest"]
    if isinstance(stored_manifest, str):
        stored_manifest = json.loads(stored_manifest)
    stored_parsed = validate_attempt_cost(stored_manifest)
    if (stored_parsed.trade_id != parsed.trade_id
            or stored_parsed.attempt_id != parsed.attempt_id):
        raise AttemptCostError("attempt_cost_idempotency_conflict")
    if stored_parsed.evidence_sha256 != stored["evidence_sha256"]:
        raise AttemptCostError("attempt_cost_stored_digest_mismatch")
    exact_match = (
        stored["status"] == parsed.status
        and stored["signature"] == manifest.get("signature")
        and stored["leg"] == manifest.get("leg")
        and stored_manifest == manifest
        and stored["evidence_sha256"] == parsed.evidence_sha256
    )
    retry_match = (
        parsed.status in _LANDED
        and stored["status"] == parsed.status
        and stored["signature"] == manifest.get("signature")
        and stored["leg"] == manifest.get("leg")
        and isinstance(stored_manifest, dict)
        and same_transaction_evidence(stored_manifest, manifest)
    )
    if not exact_match and not retry_match:
        raise AttemptCostError("attempt_cost_idempotency_conflict")


def seal_trade_cost_manifest(*, trade_id: str, gross_pnl_lamports: int,
                             attempt_manifest: Iterable[dict],
                             expected_attempt_ids: Iterable[str],
                             rent_loss_lamports: int,
                             entry_notional_lamports: int) -> dict:
    """Seal outcome v2 for one closed trade.

    net = gross - success_cost - failed_cost - rent_loss, where
    success_cost is meta fee + tip on confirmed successes and
    failed_cost is meta fee on landed failures (not-landed = 0).
    Sealing requires the attempt set to be exactly the expected set
    (completeness proof). Refundable rent still locked is reported separately
    as a cash requirement; it is not realized loss and is never deducted.
    Non-zero rent_loss is rejected until an explicit irreversible-loss proof
    contract is added.
    """
    attempts = list(attempt_manifest)
    totals = aggregate_trade_attempt_costs(attempts)
    if len(totals) != 1 or totals[0].trade_id != trade_id:
        raise AttemptCostError("sealed_manifest_trade_mismatch")
    expected = set(expected_attempt_ids)
    actual = {a["attempt_id"] for a in attempts}
    if not expected or actual != expected:
        raise AttemptCostError("sealed_manifest_attempt_set_incomplete")
    signatures = [a.get("signature") for a in attempts]
    if len(set(signatures)) != len(signatures) or None in signatures:
        raise AttemptCostError("sealed_manifest_duplicate_signature")
    total = totals[0]
    if isinstance(rent_loss_lamports, bool) or not isinstance(rent_loss_lamports, int) or rent_loss_lamports != 0:
        # Locked ATA rent is a cash requirement, not an economic loss. Until
        # an explicit irreversible-loss proof exists, it must never be
        # deducted from realized net PnL.
        raise AttemptCostError("sealed_manifest_rent_loss_requires_explicit_proof")
    if entry_notional_lamports <= 0:
        raise AttemptCostError("sealed_manifest_notional_invalid")
    net = (gross_pnl_lamports - total.success_cost_lamports
           - total.failed_cost_lamports - rent_loss_lamports)
    sealed = {
        "schema_version": 2, "trade_id": trade_id,
        "attempt_count": total.attempts,
        "success_count": total.landed_successes,
        "failed_count": total.landed_failures,
        "not_landed_count": total.confirmed_not_landed,
        "gross_lamports": gross_pnl_lamports,
        "success_cost_lamports": total.success_cost_lamports,
        "failed_cost_lamports": total.failed_cost_lamports,
        "base_fee_lamports": total.base_fee_lamports,
        "priority_fee_lamports": total.priority_fee_lamports,
        "network_fee_lamports": total.total_network_fee_lamports,
        "jito_tip_paid_lamports": total.jito_tip_paid_lamports,
        "realized_attempt_cost_lamports": total.realized_attempt_cost_lamports,
        "all_in_attempt_cash_requirement_lamports": total.all_in_cash_cost_lamports,
        "rent_deposit_lamports": total.rent_deposit_lamports,
        "rent_refund_lamports": total.rent_refund_lamports,
        "rent_still_locked_lamports": total.rent_still_locked_lamports,
        "rent_loss_lamports": rent_loss_lamports,
        "net_lamports": net,
        "entry_notional_lamports": entry_notional_lamports,
        "net_return_fraction": net / entry_notional_lamports,
        "attempt_evidence_sha256": sorted(
            a["evidence_sha256"] for a in attempts),
    }
    sealed["manifest_digest"] = _canonical_sha256(sealed)
    return sealed


async def seal_live_closed_trade_outcome(
    conn, *, buy_execution_id: str, sell_execution_id: str,
) -> dict | None:
    """Serialize closeout against new SELL reservations, then seal atomically."""
    async with conn.transaction():
        parent = await conn.fetchrow(
            "SELECT execution_id FROM live_executions WHERE execution_id=$1 FOR UPDATE",
            buy_execution_id,
        )
        if parent is None:
            return None
        return await _seal_live_closed_trade_outcome_locked(
            conn, buy_execution_id=buy_execution_id,
            sell_execution_id=sell_execution_id,
        )


async def _seal_live_closed_trade_outcome_locked(
    conn, *, buy_execution_id: str, sell_execution_id: str,
) -> dict | None:
    """Seal one fully reconciled LIVE BUY→SELL round trip.

    Returns None while any signed attempt is unresolved or any cost manifest
    is missing. Refundable rent remains visible as a cash requirement, not a
    realized loss. It never substitutes zero for missing attempts or evidence.
    The result is immutable and is not inserted into PAPER learner tables.
    """
    rows = await conn.fetch(
        """SELECT execution_id,account_id,leg,status,signature,closes_execution_id,
                  input_amount_raw,last_valid_block_height,recent_blockhash,final_evidence
           FROM live_executions
           WHERE execution_id=$1 OR closes_execution_id=$1
           ORDER BY created_at FOR UPDATE""",
        buy_execution_id,
    )
    executions = [dict(row) for row in rows]
    buy = next((row for row in executions
                if str(row["execution_id"]) == str(buy_execution_id)), None)
    sell = next((row for row in executions
                 if str(row["execution_id"]) == str(sell_execution_id)), None)
    reconciled_sells = [
        row for row in executions
        if row["leg"] == "sell" and row["status"] == "reconciled"
    ]
    if (buy is None or sell is None or buy["leg"] != "buy" or sell["leg"] != "sell"
            or str(sell.get("closes_execution_id")) != str(buy_execution_id)
            or buy["status"] != "reconciled" or sell["status"] != "reconciled"
            or len(reconciled_sells) != 1
            or str(reconciled_sells[0]["execution_id"]) != str(sell_execution_id)
            or str(buy["account_id"]) != str(sell["account_id"])):
        return None
    signed = [row for row in executions if row.get("signature")]
    if not signed or any(row["status"] not in {"reconciled", "failed"} for row in signed):
        return None
    for row in signed:
        evidence = row.get("final_evidence") or {}
        if isinstance(evidence, str):
            evidence = json.loads(evidence)
        if evidence.get("all_in_cost_complete") is not True:
            return None
        if row["status"] == "failed" and evidence.get("attempt_status") not in {
            "confirmed_failure", "confirmed_not_landed",
        }:
            return None
    manifests = await conn.fetch(
        """SELECT attempt_id,manifest FROM paper_attempt_costs
           WHERE trade_id=$1 ORDER BY attempt_id""",
        str(buy_execution_id),
    )
    attempt_rows = []
    for row in manifests:
        manifest = row["manifest"]
        if isinstance(manifest, str):
            manifest = json.loads(manifest)
        attempt_rows.append(manifest)
    expected_ids = {str(row["execution_id"]) for row in signed}
    actual_ids = {str(row.get("attempt_id")) for row in attempt_rows}
    if not expected_ids or actual_ids != expected_ids:
        return None
    manifest_by_id = {str(row["attempt_id"]): row for row in attempt_rows}
    for execution in signed:
        manifest = manifest_by_id.get(str(execution["execution_id"]))
        if (manifest is None
                or manifest.get("signature") != execution.get("signature")
                or manifest.get("recent_blockhash") != execution.get("recent_blockhash")
                or manifest.get("last_valid_block_height") != execution.get("last_valid_block_height")):
            return None
    totals = aggregate_trade_attempt_costs(attempt_rows)
    if len(totals) != 1:
        return None
    buy_evidence, sell_evidence = buy["final_evidence"], sell["final_evidence"]
    if isinstance(buy_evidence, str):
        buy_evidence = json.loads(buy_evidence)
    if isinstance(sell_evidence, str):
        sell_evidence = json.loads(sell_evidence)
    try:
        gross = int(sell_evidence["actual_output_amount_raw"]) - int(
            buy_evidence["input_amount_raw"])
        entry_notional = int(buy["input_amount_raw"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if entry_notional <= 0:
        return None
    sealed = seal_trade_cost_manifest(
        trade_id=str(buy_execution_id), gross_pnl_lamports=gross,
        attempt_manifest=attempt_rows, expected_attempt_ids=expected_ids,
        rent_loss_lamports=0, entry_notional_lamports=entry_notional,
    )
    await conn.execute(
        """INSERT INTO trade_cost_manifests
             (trade_id,account_id,manifest_digest,manifest,attempt_count,
              gross_lamports,success_cost_lamports,failed_cost_lamports,
              rent_loss_lamports,net_lamports,entry_notional_lamports)
           VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8,0,$9,$10)
           ON CONFLICT(trade_id) DO NOTHING""",
        str(buy_execution_id), buy["account_id"], sealed["manifest_digest"],
        json.dumps(sealed, sort_keys=True), sealed["attempt_count"],
        sealed["gross_lamports"], sealed["success_cost_lamports"],
        sealed["failed_cost_lamports"], sealed["net_lamports"], entry_notional,
    )
    stored = await conn.fetchrow(
        """SELECT manifest_digest,manifest FROM trade_cost_manifests
           WHERE trade_id=$1""",
        str(buy_execution_id),
    )
    if stored is None:
        raise AttemptCostError("live_trade_cost_manifest_persist_missing")
    stored_manifest = stored["manifest"]
    if isinstance(stored_manifest, str):
        stored_manifest = json.loads(stored_manifest)
    if (stored["manifest_digest"] != sealed["manifest_digest"]
            or stored_manifest != sealed):
        raise AttemptCostError("live_trade_cost_manifest_idempotency_conflict")
    await conn.execute(
        """INSERT INTO live_closed_trade_outcomes
             (trade_id,account_id,buy_execution_id,sell_execution_id,
              manifest_digest,gross_lamports,net_lamports,
              entry_notional_lamports,net_return_fraction,rent_still_locked_lamports)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
           ON CONFLICT(trade_id) DO NOTHING""",
        str(buy_execution_id), buy["account_id"], buy_execution_id,
        sell_execution_id, sealed["manifest_digest"], sealed["gross_lamports"],
        sealed["net_lamports"], entry_notional, sealed["net_return_fraction"],
        totals[0].rent_still_locked_lamports,
    )
    outcome = await conn.fetchrow(
        """SELECT manifest_digest,gross_lamports,net_lamports,
                  entry_notional_lamports,sell_execution_id,rent_still_locked_lamports
           FROM live_closed_trade_outcomes WHERE trade_id=$1""",
        str(buy_execution_id),
    )
    if (outcome is None
            or outcome["manifest_digest"] != sealed["manifest_digest"]
            or int(outcome["gross_lamports"]) != sealed["gross_lamports"]
            or int(outcome["net_lamports"]) != sealed["net_lamports"]
            or int(outcome["entry_notional_lamports"]) != entry_notional
            or str(outcome["sell_execution_id"]) != str(sell_execution_id)
            or int(outcome["rent_still_locked_lamports"]) != totals[0].rent_still_locked_lamports):
        raise AttemptCostError("live_closed_trade_outcome_idempotency_conflict")
    return sealed
