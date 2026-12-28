"""Read-only Jito bundle landing evidence; never submits or signs transactions.

A sendBundle acknowledgement is not landing evidence. A successful landing
requires finalized Jito bundle status plus matching finalized transaction
metadata from two independent Mainnet RPCs. A not-landed result requires
expiry beyond lastValidBlockHeight and two history-enabled RPCs that both
report every bundle signature absent. Unknown is never converted to false.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from typing import Any, Sequence
from urllib.parse import urlparse

import aiohttp

from .jito_bundle_sender import MAX_RESPONSE_BYTES, parse_bundle_endpoints
from .live_rpc import (
    MAINNET_GENESIS_HASH,
    RpcEndpoint,
    _rpc,
    _validate_rpc_pair,
    fetch_finalized_transaction_pair,
    reconcile_dual_finalized_attempts,
)

MAX_BUNDLE_TRANSACTIONS = 5


class JitoLandingEvidenceError(ValueError):
    """Stable fail-closed error for read-only Jito landing evidence."""


def _positive_int(value: Any, code: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise JitoLandingEvidenceError(code)
    return value


def _bundle_signatures(transactions_b64: Sequence[str]) -> tuple[str, ...]:
    from solders.signature import Signature
    from solders.transaction import VersionedTransaction

    if not isinstance(transactions_b64, (list, tuple)) or not 1 <= len(transactions_b64) <= MAX_BUNDLE_TRANSACTIONS:
        raise JitoLandingEvidenceError("jito_bundle_transactions_invalid")
    signatures = []
    for encoded in transactions_b64:
        if not isinstance(encoded, str) or not encoded:
            raise JitoLandingEvidenceError("jito_bundle_transaction_invalid")
        try:
            import base64
            raw = base64.b64decode(encoded, validate=True)
            tx = VersionedTransaction.from_bytes(raw)
        except Exception:
            raise JitoLandingEvidenceError("jito_bundle_transaction_decode_failed") from None
        if not tx.signatures or any(sig == Signature.default() for sig in tx.signatures):
            raise JitoLandingEvidenceError("jito_bundle_transaction_unsigned")
        signatures.append(str(tx.signatures[0]))
    if len(set(signatures)) != len(signatures):
        raise JitoLandingEvidenceError("jito_bundle_duplicate_signature")
    return tuple(signatures)


async def _jito_status(session: aiohttp.ClientSession, endpoint: str, bundle_id: str) -> dict[str, Any]:
    try:
        urls = parse_bundle_endpoints(endpoint)
        if len(urls) != 1:
            raise JitoLandingEvidenceError("jito_bundle_status_endpoint_invalid")
        async with session.post(
            urls[0],
            json={"jsonrpc": "2.0", "id": 1, "method": "getBundleStatuses", "params": [[bundle_id]]},
            timeout=aiohttp.ClientTimeout(total=3.0),
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise JitoLandingEvidenceError("jito_bundle_status_http_error")
            raw = await response.content.read(MAX_RESPONSE_BYTES + 1)
            if len(raw) > MAX_RESPONSE_BYTES:
                raise JitoLandingEvidenceError("jito_bundle_status_response_too_large")
            payload = json.loads(raw)
    except JitoLandingEvidenceError:
        raise
    except Exception:
        raise JitoLandingEvidenceError("jito_bundle_status_transport_or_decode_error") from None
    if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0" or payload.get("id") != 1 or payload.get("error"):
        raise JitoLandingEvidenceError("jito_bundle_status_rpc_error")
    return payload


def validate_finalized_bundle_status(
    payload: dict[str, Any], *, bundle_id: str, expected_signatures: Sequence[str],
) -> dict[str, Any]:
    """Accept only a finalized, error-free status matching every signed transaction."""
    result = payload.get("result") if isinstance(payload, dict) else None
    values = result.get("value") if isinstance(result, dict) else None
    if not isinstance(values, list) or len(values) != 1 or not isinstance(values[0], dict):
        raise JitoLandingEvidenceError("jito_bundle_status_not_found_unknown")
    status = values[0]
    if status.get("bundle_id") != bundle_id:
        raise JitoLandingEvidenceError("jito_bundle_status_id_mismatch")
    tx_signatures = status.get("transactions")
    if (not isinstance(tx_signatures, list)
            or tuple(tx_signatures) != tuple(expected_signatures)
            or len(set(tx_signatures)) != len(tx_signatures)):
        raise JitoLandingEvidenceError("jito_bundle_status_signature_set_mismatch")
    slot = _positive_int(status.get("slot"), "jito_bundle_status_slot_invalid")
    if status.get("confirmation_status") != "finalized":
        raise JitoLandingEvidenceError("jito_bundle_not_finalized_unknown")
    if status.get("err") is not None:
        raise JitoLandingEvidenceError("jito_bundle_finalized_execution_error")
    return {
        "bundle_id": bundle_id,
        "signatures": list(expected_signatures),
        "landed": True,
        "confirmation_status": "finalized",
        "landed_slot": slot,
        "status_source": "jito_getBundleStatuses",
    }



def validate_absent_bundle_status(payload: dict[str, Any], *, bundle_id: str) -> None:
    """Require the Block Engine's explicit null result; malformed is UNKNOWN."""
    result = payload.get("result") if isinstance(payload, dict) else None
    values = result.get("value") if isinstance(result, dict) else None
    if not isinstance(values, list) or len(values) != 1 or values[0] is not None:
        raise JitoLandingEvidenceError("jito_bundle_status_not_absent_unknown")


async def reconcile_finalized_jito_bundle(
    session: aiohttp.ClientSession,
    *,
    jito_endpoint: str,
    bundle_id: str,
    transactions_b64: Sequence[str],
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    expected_wallet: str,
) -> dict[str, Any]:
    """Read-only reconciliation of a finalized bundle and every transaction."""
    if not isinstance(bundle_id, str) or len(bundle_id) != 64 or any(c not in "0123456789abcdefABCDEF" for c in bundle_id):
        raise JitoLandingEvidenceError("jito_bundle_id_invalid")
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    signatures = _bundle_signatures(transactions_b64)
    status_payload = await _jito_status(session, jito_endpoint, bundle_id)
    status = validate_finalized_bundle_status(
        status_payload, bundle_id=bundle_id, expected_signatures=signatures,
    )
    genesis_a, genesis_b = await asyncio.gather(
        _rpc(session, rpc_a, "getGenesisHash", []),
        _rpc(session, rpc_b, "getGenesisHash", []),
    )
    if genesis_a != MAINNET_GENESIS_HASH or genesis_b != MAINNET_GENESIS_HASH:
        raise JitoLandingEvidenceError("jito_bundle_rpc_genesis_mismatch")
    transaction_pairs = await asyncio.gather(*(
        fetch_finalized_transaction_pair(session, rpc_a, rpc_b, signature)
        for signature in signatures
    ))
    attempts = []
    for signature, (tx_a, tx_b) in zip(signatures, transaction_pairs):
        if tx_a.get("slot") != status["landed_slot"] or tx_b.get("slot") != status["landed_slot"]:
            raise JitoLandingEvidenceError("jito_bundle_transaction_slot_mismatch")
        attempt = reconcile_dual_finalized_attempts(
            tx_a, tx_b, expected_signature=signature, expected_wallet=expected_wallet,
        )
        if attempt.get("attempt_status") != "confirmed_success":
            raise JitoLandingEvidenceError("jito_bundle_transaction_not_successful")
        if attempt.get("attempt_cost_evidence_complete") is not True:
            raise JitoLandingEvidenceError("jito_bundle_attempt_cost_evidence_incomplete")
        attempts.append(attempt)
    reconciled_at_ms = time.time_ns() // 1_000_000
    return {
        **status,
        "attempts": attempts,
        "transaction_count": len(attempts),
        "dual_rpc_reconciled": True,
        "all_attempt_cost_evidence_complete": True,
        "observed_jito_tip_lamports": sum(item["jito_tip_paid_lamports"] for item in attempts),
        "network_fee_lamports": sum(item["meta_fee_lamports"] for item in attempts),
        "rent_deposit_lamports": sum(item["rent_deposit_lamports"] for item in attempts),
        "rent_refund_lamports": sum(item["rent_refund_lamports"] for item in attempts),
        "reconciled_at_ms": reconciled_at_ms,
        "reconciled_at_clock": "utc_epoch_ms",
        "evidence_sha256": hashlib.sha256(json.dumps(
            {"bundle_id": bundle_id, "signatures": list(signatures),
             "landed_slot": status["landed_slot"], "attempts": attempts},
            sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest(),
        "policy_action": "none_research_diagnostics_only",
    }


async def prove_bundle_not_landed(
    session: aiohttp.ClientSession,
    *,
    transactions_b64: Sequence[str],
    expiry_bindings: Sequence[dict[str, Any]],
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    bundle_id: str | None = None,
    jito_endpoint: str | None = None,
) -> dict[str, Any]:
    """Prove non-inclusion only after expiry and dual history lookups are null.

    A missing Jito status alone is not proof. Every signed transaction must
    share the supplied expiry contract; both RPCs must be Mainnet, finalized
    beyond that expiry, and report every signature absent from history.
    """
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    if bundle_id is not None and (
        not isinstance(bundle_id, str) or len(bundle_id) != 64
        or any(ch not in "0123456789abcdefABCDEF" for ch in bundle_id)
    ):
        raise JitoLandingEvidenceError("jito_bundle_id_invalid")
    if bundle_id is not None:
        if not isinstance(jito_endpoint, str) or not jito_endpoint:
            raise JitoLandingEvidenceError("jito_bundle_status_endpoint_required_for_expiry_proof")
        jito_payload = await _jito_status(session, jito_endpoint, bundle_id)
        validate_absent_bundle_status(jito_payload, bundle_id=bundle_id)
    signatures = _bundle_signatures(transactions_b64)
    if not isinstance(expiry_bindings, (list, tuple)) or len(expiry_bindings) != len(signatures):
        raise JitoLandingEvidenceError("jito_bundle_expiry_binding_invalid")
    from solders.transaction import VersionedTransaction
    import base64
    expiries = []
    recent_blockhashes = []
    for encoded, binding in zip(transactions_b64, expiry_bindings):
        if not isinstance(binding, dict):
            raise JitoLandingEvidenceError("jito_bundle_expiry_binding_invalid")
        try:
            tx = VersionedTransaction.from_bytes(base64.b64decode(encoded, validate=True))
        except Exception:
            raise JitoLandingEvidenceError("jito_bundle_transaction_decode_failed") from None
        recent = str(tx.message.recent_blockhash)
        if binding.get("recent_blockhash") != recent:
            raise JitoLandingEvidenceError("jito_bundle_expiry_blockhash_mismatch")
        expiries.append(_positive_int(binding.get("last_valid_block_height"), "jito_bundle_expiry_invalid"))
        recent_blockhashes.append(recent)
    expiry = max(expiries)
    genesis_a, genesis_b, height_a, height_b = await asyncio.gather(
        _rpc(session, rpc_a, "getGenesisHash", []),
        _rpc(session, rpc_b, "getGenesisHash", []),
        _rpc(session, rpc_a, "getBlockHeight", [{"commitment": "finalized"}]),
        _rpc(session, rpc_b, "getBlockHeight", [{"commitment": "finalized"}]),
    )
    if genesis_a != MAINNET_GENESIS_HASH or genesis_b != MAINNET_GENESIS_HASH:
        raise JitoLandingEvidenceError("jito_bundle_rpc_genesis_mismatch")
    height_a = _positive_int(height_a, "jito_bundle_finalized_height_invalid")
    height_b = _positive_int(height_b, "jito_bundle_finalized_height_invalid")
    if height_a <= expiry or height_b <= expiry:
        raise JitoLandingEvidenceError("jito_bundle_expiry_not_proven")
    params = [list(signatures), {"searchTransactionHistory": True}]
    status_a, status_b = await asyncio.gather(
        _rpc(session, rpc_a, "getSignatureStatuses", params),
        _rpc(session, rpc_b, "getSignatureStatuses", params),
    )
    values_a = status_a.get("value") if isinstance(status_a, dict) else None
    values_b = status_b.get("value") if isinstance(status_b, dict) else None
    if (not isinstance(values_a, list) or not isinstance(values_b, list)
            or len(values_a) != len(signatures) or len(values_b) != len(signatures)):
        raise JitoLandingEvidenceError("jito_bundle_history_status_incomplete")
    if any(value is not None for value in values_a + values_b):
        raise JitoLandingEvidenceError("jito_bundle_signature_observed_not_not_landed")
    checked_at_ms = time.time_ns() // 1_000_000
    proof = {
        "bundle_id": bundle_id,
        "jito_bundle_status_absent": bundle_id is not None,
        "signatures": list(signatures),
        "last_valid_block_heights": expiries,
        "recent_blockhashes": recent_blockhashes,
        "finalized_block_height_a": height_a,
        "finalized_block_height_b": height_b,
        "provider_a": urlparse(rpc_a.url).hostname,
        "provider_b": urlparse(rpc_b.url).hostname,
        "genesis_hash": MAINNET_GENESIS_HASH,
        "commitment": "finalized",
        "search_transaction_history": True,
        "status_a": values_a,
        "status_b": values_b,
        "checked_at_ms": checked_at_ms,
    }
    proof_digest = hashlib.sha256(json.dumps(
        proof, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    return {
        "landed": False,
        "status": "confirmed_not_landed",
        "bundle_id": bundle_id,
        "signatures": list(signatures),
        "last_valid_block_heights": expiries,
        "recent_blockhashes": recent_blockhashes,
        "finalized_block_height_a": height_a,
        "finalized_block_height_b": height_b,
        "dual_rpc_reconciled": True,
        "not_landed_proof": proof,
        "not_landed_proof_sha256": proof_digest,
        "reconciled_at_ms": checked_at_ms,
        "policy_action": "none_research_diagnostics_only",
    }


def build_calibration_arm_observation(
    assignment: dict[str, Any],
    *,
    landing_evidence: dict[str, Any],
    sealed_outcome: dict[str, Any],
) -> dict[str, Any]:
    """Join immutable experiment assignment, landing proof and sealed net outcome."""
    if not isinstance(assignment, dict) or assignment.get("schema_version") != 1:
        raise JitoLandingEvidenceError("jito_experiment_assignment_missing")
    required = ("assignment_id", "matched_pair_id", "opportunity_id", "mint",
                "market_context_sha256", "arm", "route", "region", "urgency",
                "regime", "assignment_method")
    if any(not isinstance(assignment.get(key), str) or not assignment[key].strip()
           for key in required):
        raise JitoLandingEvidenceError("jito_experiment_assignment_invalid")
    if assignment.get("assignment_method") != "randomized_pre_execution":
        raise JitoLandingEvidenceError("jito_experiment_randomization_not_proven")
    draw = assignment.get("randomization_draw")
    candidate_a = assignment.get("randomization_candidate_a_id")
    candidate_b = assignment.get("randomization_candidate_b_id")
    if (assignment.get("randomization_algorithm") != "python_secrets_randbelow_v1"
            or type(draw) is not int or draw not in (0, 1)
            or not isinstance(candidate_a, str) or not candidate_a
            or not isinstance(candidate_b, str) or not candidate_b
            or candidate_a == candidate_b):
        raise JitoLandingEvidenceError("jito_experiment_randomization_record_invalid")
    expected_opportunity = (
        candidate_a if (draw == 0) == (assignment.get("arm") == "treatment") else candidate_b
    )
    if assignment.get("opportunity_id") != expected_opportunity:
        raise JitoLandingEvidenceError("jito_experiment_randomization_assignment_mismatch")
    context_digest = assignment.get("market_context_sha256")
    if (not isinstance(context_digest, str) or len(context_digest) != 64
            or any(c not in "0123456789abcdef" for c in context_digest)):
        raise JitoLandingEvidenceError("jito_experiment_market_context_digest_invalid")
    try:
        from solders.pubkey import Pubkey
        Pubkey.from_string(assignment["mint"])
    except Exception:
        raise JitoLandingEvidenceError("jito_experiment_mint_invalid") from None
    _positive_int(assignment.get("observed_at_ms"), "jito_experiment_observed_at_invalid")
    assignment_digest = assignment.get("assignment_sha256")
    assignment_payload = {key: value for key, value in assignment.items() if key != "assignment_sha256"}
    expected_digest = hashlib.sha256(json.dumps(
        assignment_payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()
    if assignment_digest != expected_digest:
        raise JitoLandingEvidenceError("jito_experiment_assignment_digest_mismatch")
    if assignment.get("arm") not in {"treatment", "control"}:
        raise JitoLandingEvidenceError("jito_experiment_arm_invalid")
    if not isinstance(landing_evidence, dict) or landing_evidence.get("dual_rpc_reconciled") is not True:
        raise JitoLandingEvidenceError("jito_landing_dual_rpc_proof_missing")
    is_jito_route = assignment["route"].startswith("jito_bundle")
    if is_jito_route and not landing_evidence.get("bundle_id"):
        raise JitoLandingEvidenceError("jito_bundle_id_binding_missing")
    if not is_jito_route and landing_evidence.get("bundle_id") is not None:
        raise JitoLandingEvidenceError("jito_non_bundle_route_has_bundle_id")
    if type(landing_evidence.get("landed")) is not bool:
        raise JitoLandingEvidenceError("jito_landing_boolean_outcome_invalid")
    if landing_evidence["landed"] is True:
        attempts = landing_evidence.get("attempts")
        if (landing_evidence.get("confirmation_status") != "finalized"
                or landing_evidence.get("all_attempt_cost_evidence_complete") is not True
                or not isinstance(attempts, list) or not attempts
                or not isinstance(landing_evidence.get("evidence_sha256"), str)):
            raise JitoLandingEvidenceError("jito_landing_finalized_evidence_incomplete")
        # Bundle-id format is only meaningful on the bundle route; the
        # direct-route counterpart legitimately carries no bundle id
        # (its absence there is enforced above, as is its presence here).
        if is_jito_route:
            bundle_id = landing_evidence.get("bundle_id")
            if (not isinstance(bundle_id, str) or len(bundle_id) != 64
                    or any(ch not in "0123456789abcdefABCDEF" for ch in bundle_id)):
                raise JitoLandingEvidenceError("jito_landing_bundle_id_invalid")
        for attempt in attempts:
            if (not isinstance(attempt, dict)
                    or attempt.get("attempt_status") not in (
                        {"confirmed_success"} if is_jito_route else {"confirmed_success", "confirmed_failure"}
                    )
                    or attempt.get("dual_rpc_reconciled") is not True
                    or attempt.get("attempt_cost_evidence_complete") is not True
                    or attempt.get("provider_count") != 2
                    or not isinstance(attempt.get("signature"), str)
                    or attempt.get("slot") != landing_evidence.get("landed_slot")):
                raise JitoLandingEvidenceError("jito_landing_attempt_provenance_incomplete")
    elif landing_evidence["landed"] is False and landing_evidence.get("status") == "confirmed_not_landed":
        proof = landing_evidence.get("not_landed_proof")
        if not isinstance(proof, dict):
            raise JitoLandingEvidenceError("jito_landing_not_landed_proof_missing")
        expiries = proof.get("last_valid_block_heights")
        signatures = proof.get("signatures")
        heights = (proof.get("finalized_block_height_a"), proof.get("finalized_block_height_b"))
        recent_hashes = proof.get("recent_blockhashes")
        base58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
        if (not isinstance(signatures, list) or not signatures
                or any(not isinstance(x, str) or not 64 <= len(x) <= 88
                       or any(ch not in base58 for ch in x) for x in signatures)
                or len(set(signatures)) != len(signatures)
                or not isinstance(expiries, list) or len(expiries) != len(signatures)
                or not isinstance(recent_hashes, list) or len(recent_hashes) != len(signatures)
                or any(not isinstance(x, str) or not 32 <= len(x) <= 44
                       or any(ch not in base58 for ch in x) for x in recent_hashes)
                or any(isinstance(x, bool) or not isinstance(x, int) or x <= 0 for x in expiries)
                or any(isinstance(x, bool) or not isinstance(x, int) or x <= max(expiries) for x in heights)
                or not isinstance(proof.get("provider_a"), str)
                or not isinstance(proof.get("provider_b"), str)
                or proof["provider_a"] == proof["provider_b"]
                or proof.get("genesis_hash") != MAINNET_GENESIS_HASH
                or proof.get("commitment") != "finalized"
                or proof.get("search_transaction_history") is not True
                or proof.get("bundle_id") != landing_evidence.get("bundle_id")
                or proof.get("jito_bundle_status_absent") is not (proof.get("bundle_id") is not None)
                or proof.get("status_a") != [None] * len(signatures)
                or proof.get("status_b") != [None] * len(signatures)):
            raise JitoLandingEvidenceError("jito_landing_not_landed_proof_invalid")
        digest = hashlib.sha256(json.dumps(
            proof, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest()
        if landing_evidence.get("not_landed_proof_sha256") != digest:
            raise JitoLandingEvidenceError("jito_landing_not_landed_proof_digest_invalid")
    else:
        raise JitoLandingEvidenceError("jito_landing_outcome_unknown")
    if not isinstance(sealed_outcome, dict):
        raise JitoLandingEvidenceError("jito_sealed_outcome_missing")
    trade_id = sealed_outcome.get("trade_id")
    manifest_digest = sealed_outcome.get("manifest_digest")
    net = sealed_outcome.get("net_lamports")
    if (not isinstance(trade_id, str) or not trade_id.strip()
            or not isinstance(manifest_digest, str) or len(manifest_digest) != 64
            or any(c not in "0123456789abcdef" for c in manifest_digest)
            or isinstance(net, bool) or not isinstance(net, int)
            or sealed_outcome.get("sealed") is not True
            or sealed_outcome.get("all_attempts_cost_complete") is not True):
        raise JitoLandingEvidenceError("jito_sealed_outcome_not_complete")
    tip = landing_evidence.get("observed_jito_tip_lamports", 0)
    if isinstance(tip, bool) or not isinstance(tip, int) or tip < 0:
        raise JitoLandingEvidenceError("jito_observed_tip_invalid")
    return {
        "assignment_id": assignment["assignment_id"],
        "assignment_sha256": assignment_digest,
        "matched_pair_id": assignment["matched_pair_id"],
        "opportunity_id": assignment["opportunity_id"],
        "mint": assignment["mint"],
        "market_context_sha256": assignment["market_context_sha256"],
        "arm": assignment["arm"],
        "route": assignment["route"],
        "region": assignment["region"],
        "urgency": assignment["urgency"],
        "regime": assignment["regime"],
        "observed_at_ms": assignment["observed_at_ms"],
        "randomization_algorithm": assignment["randomization_algorithm"],
        "randomization_draw": assignment["randomization_draw"],
        "randomization_candidate_a_id": assignment["randomization_candidate_a_id"],
        "randomization_candidate_b_id": assignment["randomization_candidate_b_id"],
        "landed": landing_evidence["landed"],
        "tip_lamports": tip,
        "realized_net_pnl_lamports": net,
        "pnl_basis": "all_in_sealed_net_lamports",
        "sealed_trade_id": trade_id,
        "manifest_digest": manifest_digest,
        "landing_evidence_sha256": (
            landing_evidence.get("evidence_sha256")
            or landing_evidence.get("not_landed_proof_sha256")
        ),
        "landed_slot": landing_evidence.get("landed_slot"),
        "reconciled_at_ms": landing_evidence.get("reconciled_at_ms"),
    }



def build_calibration_pair_observation(
    treatment_assignment: dict[str, Any],
    treatment_evidence: dict[str, Any],
    treatment_outcome: dict[str, Any],
    control_assignment: dict[str, Any],
    control_evidence: dict[str, Any],
    control_outcome: dict[str, Any],
) -> dict[str, Any]:
    """Build one matched opportunity pair from two pre-assigned, closed arms."""
    treatment = build_calibration_arm_observation(
        treatment_assignment, landing_evidence=treatment_evidence,
        sealed_outcome=treatment_outcome,
    )
    control = build_calibration_arm_observation(
        control_assignment, landing_evidence=control_evidence,
        sealed_outcome=control_outcome,
    )
    if treatment["arm"] != "treatment" or control["arm"] != "control":
        raise JitoLandingEvidenceError("jito_experiment_arm_pair_invalid")
    if treatment["matched_pair_id"] != control["matched_pair_id"]:
        raise JitoLandingEvidenceError("jito_experiment_matched_pair_id_mismatch")
    if treatment["opportunity_id"] == control["opportunity_id"]:
        raise JitoLandingEvidenceError("jito_experiment_opportunity_reused_across_arms")
    if treatment["mint"] != control["mint"]:
        raise JitoLandingEvidenceError("jito_experiment_mint_pair_mismatch")
    if treatment["market_context_sha256"] != control["market_context_sha256"]:
        raise JitoLandingEvidenceError("jito_experiment_market_context_mismatch")
    if treatment["route"] == control["route"]:
        raise JitoLandingEvidenceError("jito_experiment_routes_identical")
    if (treatment["randomization_algorithm"] != control["randomization_algorithm"]
            or treatment["randomization_draw"] != control["randomization_draw"]
            or treatment["randomization_candidate_a_id"] != control["randomization_candidate_a_id"]
            or treatment["randomization_candidate_b_id"] != control["randomization_candidate_b_id"]):
        raise JitoLandingEvidenceError("jito_experiment_randomization_pair_mismatch")
    if treatment["sealed_trade_id"] == control["sealed_trade_id"]:
        raise JitoLandingEvidenceError("jito_experiment_trade_pair_duplicate")
    for field in ("region", "urgency", "regime"):
        if treatment[field] != control[field]:
            raise JitoLandingEvidenceError(f"jito_experiment_{field}_pair_mismatch")
    if abs(treatment["observed_at_ms"] - control["observed_at_ms"]) > 1_000:
        raise JitoLandingEvidenceError("jito_experiment_pair_timestamp_skew")
    return {
        "pair_id": treatment["matched_pair_id"],
        "treatment_opportunity_id": treatment["opportunity_id"],
        "control_opportunity_id": control["opportunity_id"],
        "treatment": treatment,
        "control": control,
    }



async def reconcile_finalized_direct_transaction(
    session: aiohttp.ClientSession,
    *,
    signature: str,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
    expected_wallet: str,
) -> dict[str, Any]:
    """Read-only dual-RPC finalized evidence for a non-bundle control route."""
    _validate_rpc_pair(rpc_a.url, rpc_b.url)
    genesis_a, genesis_b = await asyncio.gather(
        _rpc(session, rpc_a, "getGenesisHash", []),
        _rpc(session, rpc_b, "getGenesisHash", []),
    )
    if genesis_a != MAINNET_GENESIS_HASH or genesis_b != MAINNET_GENESIS_HASH:
        raise JitoLandingEvidenceError("jito_control_rpc_genesis_mismatch")
    tx_a, tx_b = await fetch_finalized_transaction_pair(
        session, rpc_a, rpc_b, signature,
    )
    attempt = reconcile_dual_finalized_attempts(
        tx_a, tx_b, expected_signature=signature, expected_wallet=expected_wallet,
    )
    if attempt.get("attempt_status") not in {"confirmed_success", "confirmed_failure"}:
        raise JitoLandingEvidenceError("jito_control_transaction_outcome_unknown")
    if attempt.get("attempt_cost_evidence_complete") is not True:
        raise JitoLandingEvidenceError("jito_control_attempt_cost_evidence_incomplete")
    reconciled_at_ms = time.time_ns() // 1_000_000
    return {
        "landed": True,
        "confirmation_status": "finalized",
        "landed_slot": attempt["slot"],
        "signatures": [signature],
        "attempts": [attempt],
        "transaction_count": 1,
        "dual_rpc_reconciled": True,
        "all_attempt_cost_evidence_complete": True,
        "observed_jito_tip_lamports": attempt["jito_tip_paid_lamports"],
        "network_fee_lamports": attempt["meta_fee_lamports"],
        "rent_deposit_lamports": attempt["rent_deposit_lamports"],
        "rent_refund_lamports": attempt["rent_refund_lamports"],
        "reconciled_at_ms": reconciled_at_ms,
        "reconciled_at_clock": "utc_epoch_ms",
        "evidence_sha256": hashlib.sha256(json.dumps(
            {"signature": signature, "attempt": attempt},
            sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest(),
        "policy_action": "none_research_diagnostics_only",
    }


async def prove_transaction_not_landed(
    session: aiohttp.ClientSession,
    *,
    transaction_b64: str,
    recent_blockhash: str,
    last_valid_block_height: int,
    rpc_a: RpcEndpoint,
    rpc_b: RpcEndpoint,
) -> dict[str, Any]:
    """Single-transaction control counterpart to the bundle expiry proof."""
    return await prove_bundle_not_landed(
        session,
        transactions_b64=[transaction_b64],
        expiry_bindings=[{
            "recent_blockhash": recent_blockhash,
            "last_valid_block_height": last_valid_block_height,
        }],
        rpc_a=rpc_a, rpc_b=rpc_b,
    )


async def persist_calibration_arm_observation(
    conn,
    assignment: dict[str, Any],
    *,
    trade_id: str,
    landing_evidence: dict[str, Any],
) -> dict[str, Any]:
    """Persist only when pre-existing assignment and immutable sealed trade agree.

    The randomized assignment must have been durably written before execution.
    This function never creates assignments, mutates trade outcomes, or writes
    PAPER fills. Retries are idempotent only for byte-equivalent evidence.
    """
    import uuid
    try:
        assignment_uuid = uuid.UUID(assignment["assignment_id"])
    except Exception:
        raise JitoLandingEvidenceError("jito_experiment_assignment_identity_invalid") from None
    async with conn.transaction():
        stored_assignment = await conn.fetchrow(
            """SELECT assignment_id,matched_pair_id,opportunity_id,mint,market_context_sha256,
                      arm,route,region,urgency,regime,assignment_method,
                      observed_at_ms,assignment_sha256,created_at
               FROM jito_landing_experiment_assignments
               WHERE assignment_id=$1 FOR SHARE""",
            assignment_uuid,
        )
        if stored_assignment is None:
            raise JitoLandingEvidenceError("jito_experiment_assignment_not_persisted")
        stored = dict(stored_assignment)
        for key in ("assignment_id", "matched_pair_id", "opportunity_id", "mint",
                    "market_context_sha256", "arm", "route", "region", "urgency",
                    "regime", "assignment_method", "observed_at_ms", "assignment_sha256"):
            expected = str(stored[key]) if key == "assignment_id" else stored[key]
            if assignment.get(key) != expected:
                raise JitoLandingEvidenceError("jito_experiment_assignment_store_mismatch")
        if not isinstance(trade_id, str) or not trade_id.strip():
            raise JitoLandingEvidenceError("jito_experiment_trade_binding_missing")
        sealed = await conn.fetchrow(
            """SELECT o.trade_id,o.manifest_digest,o.net_lamports,
                      m.attempt_count,m.manifest,
                      b.request_evidence AS buy_request_evidence,
                      LEAST(b.created_at,s.created_at) AS first_execution_at
               FROM live_closed_trade_outcomes o
               JOIN trade_cost_manifests m ON m.trade_id=o.trade_id
               JOIN live_executions b ON b.execution_id=o.buy_execution_id
               JOIN live_executions s ON s.execution_id=o.sell_execution_id
               WHERE o.trade_id=$1 FOR SHARE OF o,m,b,s""",
            trade_id,
        )
        if sealed is None or int(sealed["attempt_count"]) <= 0:
            raise JitoLandingEvidenceError("jito_sealed_trade_outcome_not_found")
        # The BUY execution must carry the experiment binding in its
        # request evidence; an unbound or differently bound trade can
        # never be attached to this assignment, however complete its
        # cost manifest is. Missing binding is a rejection, not a pass.
        request_evidence = sealed["buy_request_evidence"]
        if isinstance(request_evidence, str):
            try:
                request_evidence = json.loads(request_evidence)
            except Exception:
                raise JitoLandingEvidenceError(
                    "jito_experiment_execution_binding_invalid") from None
        if not isinstance(request_evidence, dict):
            raise JitoLandingEvidenceError("jito_experiment_execution_binding_invalid")
        expected_binding = {
            "jito_experiment_assignment_id": str(stored["assignment_id"]),
            "opportunity_id": stored["opportunity_id"],
            "mint": stored["mint"],
            "market_context_sha256": stored["market_context_sha256"],
            "route": stored["route"],
        }
        if any(request_evidence.get(key) != value
               for key, value in expected_binding.items()):
            raise JitoLandingEvidenceError("jito_experiment_execution_binding_mismatch")
        pair_assignments = await conn.fetch(
            """SELECT assignment_id,opportunity_id,mint,market_context_sha256,arm,
                      route,region,urgency,regime,randomization_algorithm,
                      randomization_draw,randomization_candidate_a_id,
                      randomization_candidate_b_id,observed_at_ms,created_at
               FROM jito_landing_experiment_assignments
               WHERE matched_pair_id=$1 FOR SHARE""",
            stored["matched_pair_id"],
        )
        pair_rows = [dict(item) for item in pair_assignments]
        if len(pair_rows) != 2 or {item["arm"] for item in pair_rows} != {"treatment", "control"}:
            raise JitoLandingEvidenceError("jito_experiment_assignment_pair_incomplete")
        treatment_row = next(item for item in pair_rows if item["arm"] == "treatment")
        control_row = next(item for item in pair_rows if item["arm"] == "control")
        if (treatment_row["opportunity_id"] == control_row["opportunity_id"]
                or treatment_row["mint"] != control_row["mint"]
                or treatment_row["market_context_sha256"] != control_row["market_context_sha256"]
                or treatment_row["route"] == control_row["route"]
                or treatment_row["randomization_algorithm"] != control_row["randomization_algorithm"]
                or treatment_row["randomization_draw"] != control_row["randomization_draw"]
                or treatment_row["randomization_algorithm"] != "python_secrets_randbelow_v1"
                or treatment_row["randomization_draw"] not in (0, 1)
                or treatment_row["randomization_candidate_a_id"] != control_row["randomization_candidate_a_id"]
                or treatment_row["randomization_candidate_b_id"] != control_row["randomization_candidate_b_id"]
                or treatment_row["opportunity_id"] != (
                    treatment_row["randomization_candidate_a_id"]
                    if treatment_row["randomization_draw"] == 0
                    else treatment_row["randomization_candidate_b_id"])
                or control_row["opportunity_id"] != (
                    treatment_row["randomization_candidate_b_id"]
                    if treatment_row["randomization_draw"] == 0
                    else treatment_row["randomization_candidate_a_id"])
                or any(treatment_row[field] != control_row[field]
                       for field in ("region", "urgency", "regime"))
                or abs(treatment_row["observed_at_ms"] - control_row["observed_at_ms"]) > 1_000):
            raise JitoLandingEvidenceError("jito_experiment_assignment_pair_mismatch")
        if any(item["created_at"] >= sealed["first_execution_at"] for item in pair_rows):
            raise JitoLandingEvidenceError("jito_assignment_not_persisted_before_execution")
        sealed_outcome = {
            "sealed": True,
            "all_attempts_cost_complete": True,
            "trade_id": str(sealed["trade_id"]),
            "manifest_digest": sealed["manifest_digest"],
            "net_lamports": int(sealed["net_lamports"]),
        }
        row = build_calibration_arm_observation(
            assignment, landing_evidence=landing_evidence, sealed_outcome=sealed_outcome,
        )
        landing_status = "finalized_landed" if row["landed"] else "confirmed_not_landed"
        landing_digest = row["landing_evidence_sha256"] or row["manifest_digest"]
        reconciled_at_ms = _positive_int(
            row.get("reconciled_at_ms"), "jito_landing_reconciliation_time_missing",
        )
        evidence_payload = {
            "assignment_sha256": row["assignment_sha256"],
            "trade_id": row["sealed_trade_id"],
            "landing_status": landing_status,
            "landing_evidence_sha256": landing_digest,
            "manifest_digest": row["manifest_digest"],
            "realized_net_pnl_lamports": row["realized_net_pnl_lamports"],
            "tip_lamports": row["tip_lamports"],
        }
        evidence_digest = hashlib.sha256(json.dumps(
            evidence_payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest()
        encoded_evidence = json.dumps(
            landing_evidence, sort_keys=True, separators=(",", ":"), allow_nan=False,
        )
        await conn.execute(
            """INSERT INTO jito_landing_experiment_observations
                 (assignment_id,trade_id,landing_status,landed,bundle_id,landed_slot,
                  observed_jito_tip_lamports,realized_net_pnl_lamports,pnl_basis,
                  manifest_digest,landing_evidence,landing_evidence_sha256,
                  evidence_sha256,reconciled_at_ms)
               VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14)
               ON CONFLICT(assignment_id) DO NOTHING""",
            assignment_uuid, row["sealed_trade_id"], landing_status, row["landed"],
            landing_evidence.get("bundle_id"), row["landed_slot"], row["tip_lamports"],
            row["realized_net_pnl_lamports"], row["pnl_basis"], row["manifest_digest"],
            encoded_evidence, landing_digest, evidence_digest, reconciled_at_ms,
        )
        persisted = await conn.fetchrow(
            """SELECT trade_id,evidence_sha256,manifest_digest,realized_net_pnl_lamports
               FROM jito_landing_experiment_observations WHERE assignment_id=$1""",
            assignment_uuid,
        )
        if (persisted is None
                or str(persisted["trade_id"]) != row["sealed_trade_id"]
                or persisted["evidence_sha256"] != evidence_digest
                or persisted["manifest_digest"] != row["manifest_digest"]
                or int(persisted["realized_net_pnl_lamports"]) != row["realized_net_pnl_lamports"]):
            raise JitoLandingEvidenceError("jito_landing_observation_idempotency_conflict")
        return {**row, "landing_status": landing_status, "evidence_sha256": evidence_digest}



async def persist_preexecution_assignment_pair(
    conn,
    treatment_assignment: dict[str, Any],
    control_assignment: dict[str, Any],
) -> dict[str, Any]:
    """Persist an already-randomized matched pair before either arm executes.

    This records an assignment supplied by a separate experiment scheduler;
    it does not choose routes, sign transactions, or dispatch opportunities.
    """
    import uuid

    assignments = (treatment_assignment, control_assignment)
    for assignment, expected_arm in zip(assignments, ("treatment", "control")):
        if not isinstance(assignment, dict) or assignment.get("schema_version") != 1:
            raise JitoLandingEvidenceError("jito_experiment_assignment_missing")
        required = ("assignment_id", "matched_pair_id", "opportunity_id", "mint",
                    "market_context_sha256", "route", "region", "urgency", "regime")
        if any(not isinstance(assignment.get(key), str) or not assignment[key].strip()
               for key in required):
            raise JitoLandingEvidenceError("jito_experiment_assignment_invalid")
        try:
            if str(uuid.UUID(assignment["assignment_id"])) != assignment["assignment_id"]:
                raise ValueError
            from solders.pubkey import Pubkey
            Pubkey.from_string(assignment["mint"])
        except Exception:
            raise JitoLandingEvidenceError("jito_experiment_assignment_identity_invalid") from None
        if assignment.get("arm") != expected_arm:
            raise JitoLandingEvidenceError("jito_experiment_arm_pair_invalid")
        if assignment.get("assignment_method") != "randomized_pre_execution":
            raise JitoLandingEvidenceError("jito_experiment_randomization_not_proven")
        if (assignment.get("randomization_algorithm") != "python_secrets_randbelow_v1"
                or type(assignment.get("randomization_draw")) is not int
                or assignment["randomization_draw"] not in (0, 1)
                or not isinstance(assignment.get("randomization_candidate_a_id"), str)
                or not assignment["randomization_candidate_a_id"]
                or not isinstance(assignment.get("randomization_candidate_b_id"), str)
                or not assignment["randomization_candidate_b_id"]
                or assignment["randomization_candidate_a_id"] == assignment["randomization_candidate_b_id"]):
            raise JitoLandingEvidenceError("jito_experiment_randomization_record_invalid")
        _positive_int(assignment.get("observed_at_ms"), "jito_experiment_observed_at_invalid")
        digest = assignment.get("market_context_sha256")
        if not isinstance(digest, str) or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise JitoLandingEvidenceError("jito_experiment_market_context_digest_invalid")
        payload = {key: value for key, value in assignment.items() if key != "assignment_sha256"}
        expected_digest = hashlib.sha256(json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode()).hexdigest()
        if assignment.get("assignment_sha256") != expected_digest:
            raise JitoLandingEvidenceError("jito_experiment_assignment_digest_mismatch")

    treatment, control = assignments
    if treatment["matched_pair_id"] != control["matched_pair_id"]:
        raise JitoLandingEvidenceError("jito_experiment_matched_pair_id_mismatch")
    if treatment["opportunity_id"] == control["opportunity_id"]:
        raise JitoLandingEvidenceError("jito_experiment_opportunity_reused_across_arms")
    if treatment["mint"] != control["mint"]:
        raise JitoLandingEvidenceError("jito_experiment_mint_pair_mismatch")
    if treatment["market_context_sha256"] != control["market_context_sha256"]:
        raise JitoLandingEvidenceError("jito_experiment_market_context_mismatch")
    if treatment["route"] == control["route"]:
        raise JitoLandingEvidenceError("jito_experiment_routes_identical")
    if (treatment["randomization_algorithm"] != control["randomization_algorithm"]
            or treatment["randomization_draw"] != control["randomization_draw"]
            or treatment["randomization_candidate_a_id"] != control["randomization_candidate_a_id"]
            or treatment["randomization_candidate_b_id"] != control["randomization_candidate_b_id"]):

        raise JitoLandingEvidenceError("jito_experiment_randomization_pair_mismatch")

    expected_treatment_id = (treatment["randomization_candidate_a_id"]
                              if treatment["randomization_draw"] == 0
                              else treatment["randomization_candidate_b_id"])
    expected_control_id = (treatment["randomization_candidate_b_id"]
                           if treatment["randomization_draw"] == 0
                           else treatment["randomization_candidate_a_id"])
    if (treatment["opportunity_id"] != expected_treatment_id
            or control["opportunity_id"] != expected_control_id):
        raise JitoLandingEvidenceError("jito_experiment_randomization_assignment_mismatch")
    for field in ("region", "urgency", "regime"):
        if treatment[field] != control[field]:
            raise JitoLandingEvidenceError(f"jito_experiment_{field}_pair_mismatch")
    if abs(treatment["observed_at_ms"] - control["observed_at_ms"]) > 1_000:
        raise JitoLandingEvidenceError("jito_experiment_pair_timestamp_skew")

    async with conn.transaction():
        for assignment in assignments:
            await conn.execute(
                """INSERT INTO jito_landing_experiment_assignments
                     (assignment_id,matched_pair_id,opportunity_id,mint,
                      market_context_sha256,arm,route,region,urgency,regime,
                      assignment_method,randomization_algorithm,randomization_draw,
                      randomization_candidate_a_id,randomization_candidate_b_id,
                      observed_at_ms,assignment_sha256)
                   VALUES($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
                   ON CONFLICT DO NOTHING""",
                uuid.UUID(assignment["assignment_id"]), assignment["matched_pair_id"],
                assignment["opportunity_id"], assignment["mint"],
                assignment["market_context_sha256"], assignment["arm"],
                assignment["route"], assignment["region"], assignment["urgency"],
                assignment["regime"], assignment["assignment_method"],
                assignment["randomization_algorithm"], assignment["randomization_draw"],
                assignment["randomization_candidate_a_id"], assignment["randomization_candidate_b_id"],
                assignment["observed_at_ms"], assignment["assignment_sha256"],
            )
            stored = await conn.fetchrow(
                """SELECT assignment_id,matched_pair_id,opportunity_id,mint,
                          market_context_sha256,arm,route,region,urgency,regime,
                          assignment_method,randomization_algorithm,randomization_draw,
                          randomization_candidate_a_id,randomization_candidate_b_id,
                          observed_at_ms,assignment_sha256
                   FROM jito_landing_experiment_assignments WHERE assignment_id=$1::uuid""",
                uuid.UUID(assignment["assignment_id"]),
            )
            if stored is None:
                raise JitoLandingEvidenceError("jito_experiment_assignment_conflict")
            stored = dict(stored)
            for key in ("assignment_id", "matched_pair_id", "opportunity_id", "mint",
                        "market_context_sha256", "arm", "route", "region", "urgency",
                        "regime", "assignment_method", "randomization_algorithm",
                        "randomization_draw", "randomization_candidate_a_id",
                        "randomization_candidate_b_id", "observed_at_ms", "assignment_sha256"):
                actual = str(stored[key]) if key == "assignment_id" else stored[key]
                if actual != assignment[key]:
                    raise JitoLandingEvidenceError("jito_experiment_assignment_idempotency_conflict")
    return {"matched_pair_id": treatment["matched_pair_id"],
            "treatment_assignment_id": treatment["assignment_id"],
            "control_assignment_id": control["assignment_id"],
            "assignments_persisted": True,
            "caller_must_persist_before_execution": True}



def build_persisted_calibration_pairs(records: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Reconstruct only complete treatment/control pairs from immutable DB rows."""
    from collections import defaultdict

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        if not isinstance(record, dict):
            continue
        pair_id = record.get("matched_pair_id")
        if isinstance(pair_id, str) and pair_id:
            grouped[pair_id].append(record)
    pairs = []
    incomplete = 0
    for pair_id, rows in sorted(grouped.items()):
        if len(rows) != 2 or {row.get("arm") for row in rows} != {"treatment", "control"}:
            incomplete += 1
            continue
        treatment_row = next(row for row in rows if row["arm"] == "treatment")
        control_row = next(row for row in rows if row["arm"] == "control")
        if any(row.get("observation_present") is not True for row in rows):
            incomplete += 1
            continue
        if any(row.get("landing_status") not in {"finalized_landed", "confirmed_not_landed"}
               for row in rows):
            incomplete += 1
            continue

        def arm(row):
            return {
                "route": row["route"],
                "region": row["region"],
                "urgency": row["urgency"],
                "regime": row["regime"],
                "mint": row["mint"],
                "market_context_sha256": row["market_context_sha256"],
                "observed_at_ms": row["observed_at_ms"],
                "landed": row["landed"],
                "tip_lamports": row["observed_jito_tip_lamports"],
                "realized_net_pnl_lamports": row["realized_net_pnl_lamports"],
                "pnl_basis": row["pnl_basis"],
            }

        pairs.append({
            "pair_id": pair_id,
            "treatment_opportunity_id": treatment_row["opportunity_id"],
            "control_opportunity_id": control_row["opportunity_id"],
            "treatment": arm(treatment_row),
            "control": arm(control_row),
        })
    return pairs, incomplete


async def calibrate_persisted_jito_observations(conn) -> dict[str, Any]:
    """Load immutable closed-arm evidence and run the research-only calibrator."""
    records = await conn.fetch(
        """SELECT a.matched_pair_id,a.opportunity_id,a.arm,a.route,a.region,
                  a.urgency,a.regime,a.mint,a.market_context_sha256,a.observed_at_ms,
                  o.assignment_id IS NOT NULL AS observation_present,
                  o.landing_status,o.landed,o.observed_jito_tip_lamports,
                  o.realized_net_pnl_lamports,o.pnl_basis,o.manifest_digest,
                  o.landing_evidence_sha256,o.evidence_sha256
           FROM jito_landing_experiment_assignments a
           LEFT JOIN jito_landing_experiment_observations o
             ON o.assignment_id=a.assignment_id
           ORDER BY a.matched_pair_id,a.arm"""
    )
    pairs, incomplete = build_persisted_calibration_pairs([dict(row) for row in records])
    from .jito_route_landing_calibration import calibrate_paired_observations
    report = calibrate_paired_observations(pairs)
    report["source"] = "immutable_dual_rpc_landing_and_sealed_trade_evidence"
    report["persisted_matched_pairs"] = len(pairs)
    report["incomplete_matched_pairs_excluded"] = incomplete
    report["policy_action"] = "none_research_diagnostics_only"
    return report
