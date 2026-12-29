"""Dry stateful-evidence producer shell (batch 26).

The audit's true deficiency: ``assess_execution_readiness`` has no
production caller, and no authenticated producer builds the
stateful BUY->SELL simulation manifest it validates.

The validator side of that gap is now consolidated: draft PRs #414
and #490 became the single ``MainnetExecutionEvidence`` contract in
``collector/mainnet_execution_evidence.py`` (the base validator from
#414's generation, already in main, plus #490's recomputable trust
layer: transaction account reconstruction, dual source-snapshot
attestations and a detached Ed25519 simulator attestation rooted in
an operator-configured trust anchor). What remains missing is the
producer itself -- an authenticated builder/simulator that can
supply the evidence that contract validates. Building it is a
separate reviewed step, deliberately not improvised here.

What this module does is the safe, testable part: it is the single
dry entry point that runs the consolidated contract over whatever
evidence is supplied (including none) and reports, fail-closed, that
producer authenticity is missing and execution is not ready. It
imports no signer, no sender and no RPC client, and it can never
return ``execution_ready=True`` -- even for internally coherent
synthetic evidence, because reconstruction proves consistency, not
origin, and dry mode holds no trust anchor.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from .mainnet_execution_evidence import assess_mainnet_execution_evidence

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
    "transaction_account_keys_reconstructed_from_serialized_bytes",
    "dual_rpc_source_snapshot_attestations",
    "detached_ed25519_simulator_attestation_from_trusted_signer",
)


def dry_stateful_evidence_assessment(
    evidence: Any = None, *, now: datetime | None = None,
    max_age_ms: int = 3_000,
) -> dict[str, Any]:
    """Validate supplied evidence in dry mode; never authorize.

    Returns the consolidated contract's verdict plus the producer
    gap. With no evidence (today's production reality) the verdict is
    the base validator's own ``execution_evidence_missing``. The dry
    shell passes no trust anchor, so even evidence the base
    validator accepts stops at
    ``stateful_simulator_trust_anchor_missing`` here.
    """
    verdict = assess_mainnet_execution_evidence(
        evidence, now=now, max_age_ms=max_age_ms,
        # Empty string pins "no trust anchor": the dry shell must
        # never pick up the operator's env-configured anchor, or a
        # dry run could start reporting a live verdict.
        trusted_simulator_pubkey="")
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
        "validator_execution_ready": verdict.mainnet_execution_ready,
        "localnet_paper_validated": verdict.localnet_paper_validated,
        "mainnet_execution_ready": verdict.mainnet_execution_ready,
        "reasons": reasons,
        "buy_all_in_fees_lamports": verdict.buy_all_in_fees_lamports,
        "sell_all_in_fees_lamports": verdict.sell_all_in_fees_lamports,
        "transaction_built": False,
        "signature_created": False,
        "network_broadcast": False,
    }


def producer_stateful_evidence_assessment(
    produced: Any, *, now: datetime | None = None,
    max_age_ms: int = 3_000,
) -> dict[str, Any]:
    """Dry assessment over a real producer's output (design P-B).

    The producer gap is closed: the evidence was built by
    ``collector/real_cost_producer`` as typed in-process objects, the
    simulator attestation verifies against the producer's own signer
    (the operator's trust anchor), and the internal verdict is
    reported verbatim. Dry mode still never authorizes:
    ``execution_ready`` stays False until P-D connects sealed
    manifests, exactly as the design sequences it.
    """
    from .real_cost_producer import ProducedEvidence

    if not isinstance(produced, ProducedEvidence):
        # A plain dict from the wire can never become producer
        # evidence, however coherent it looks.
        return {
            "mode": "dry_stateful_evidence",
            "producer_authenticity": "missing_authenticated_producer",
            "required_producer_inputs": list(REQUIRED_PRODUCER_INPUTS),
            "fee_schedule_complete": False,
            "execution_ready": False,
            "validator_execution_ready": False,
            "localnet_paper_validated": False,
            "mainnet_execution_ready": False,
            "reasons": [
                "authenticated_stateful_producer_missing",
                "producer_evidence_not_typed_producer_object",
            ],
            "buy_all_in_fees_lamports": None,
            "sell_all_in_fees_lamports": None,
            "transaction_built": False,
            "signature_created": False,
            "network_broadcast": False,
        }
    verdict = produced.assess(now=now, max_age_ms=max_age_ms)
    return {
        "mode": "dry_stateful_evidence",
        "producer_authenticity": "authenticated_producer",
        "required_producer_inputs": [],
        "producer_session_id": produced.session_id,
        "producer_venue_id": produced.venue_id,
        "fee_schedule_complete": verdict.fee_schedule_complete,
        # Forced False in dry mode until P-D, whatever the internal
        # verdict: the dry shell never authorizes execution.
        "execution_ready": False,
        "validator_execution_ready": verdict.mainnet_execution_ready,
        "localnet_paper_validated": verdict.localnet_paper_validated,
        "mainnet_execution_ready": verdict.mainnet_execution_ready,
        "reasons": list(verdict.reasons),
        "buy_all_in_fees_lamports": verdict.buy_all_in_fees_lamports,
        "sell_all_in_fees_lamports": verdict.sell_all_in_fees_lamports,
        "transaction_built": True,
        "signature_created": False,
        "network_broadcast": False,
    }
