"""Dry stateful-evidence producer shell (batch 26).

The audit's true deficiency: ``assess_execution_readiness`` has no
production caller, and no authenticated producer builds the
stateful BUY->SELL simulation manifest it validates. Building that
producer for Mainnet (exact unsigned bytes, dual-RPC simulation,
authenticated manifest) is a separate reviewed step tied to draft
PRs #490/#414, deliberately not improvised here.

What this module does is the safe, testable part: it is the single
dry entry point that runs the validator over whatever evidence is
supplied (including none) and reports, fail-closed, that producer
authenticity is missing and execution is not ready. It imports no
signer, no sender and no RPC client, and it can never return
``execution_ready=True`` -- even for internally coherent synthetic
evidence, because reconstruction proves consistency, not origin.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from .execution_readiness import assess_execution_readiness

# What a real authenticated producer must supply before any of this
# can authorize execution. Named explicitly so the gap is a
# checklist, not folklore.
REQUIRED_PRODUCER_INPUTS = (
    "exact_unsigned_buy_transaction_bytes",
    "exact_unsigned_sell_transaction_bytes",
    "stateful_simulation_buy_then_sell_same_session",
    "dual_rpc_simulation_observations",
    "verifiable_manifest_with_producer_authentication",
    "ata_state_before_buy_and_after_buy",
    "fee_schedule_and_token_program_evidence",
)


def dry_stateful_evidence_assessment(
    evidence: Any = None, *, now: datetime | None = None,
    max_age_ms: int = 3_000,
) -> dict[str, Any]:
    """Validate supplied evidence in dry mode; never authorize.

    Returns the validator's verdict plus the producer gap. With no
    evidence (today's production reality) the verdict is the
    validator's own ``execution_evidence_missing``.
    """
    verdict = assess_execution_readiness(
        evidence, now=now, max_age_ms=max_age_ms)
    reasons = list(verdict.reasons)
    if "authenticated_stateful_producer_missing" not in reasons:
        reasons.append("authenticated_stateful_producer_missing")
    return {
        "mode": "dry_stateful_evidence",
        "producer_authenticity": "missing_authenticated_producer",
        "required_producer_inputs": list(REQUIRED_PRODUCER_INPUTS),
        "fee_schedule_complete": verdict.fee_schedule_complete,
        # Forced False: dry assessment never authorizes execution,
        # whatever the internal consistency of the evidence.
        "execution_ready": False,
        "validator_execution_ready": verdict.execution_ready,
        "reasons": reasons,
        "buy_all_in_fees_lamports": verdict.buy_all_in_fees_lamports,
        "sell_all_in_fees_lamports": verdict.sell_all_in_fees_lamports,
        "transaction_built": False,
        "signature_created": False,
        "network_broadcast": False,
    }
