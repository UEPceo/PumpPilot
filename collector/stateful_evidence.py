"""Canonical, recomputable stateful execution evidence validation."""
from __future__ import annotations

import base64
import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any

from .execution_readiness import ExecutionEvidenceError, MAINNET_GENESIS_HASH

_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def canonical_json_sha256(value: Any) -> str:
    try:
        encoded = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError):
        raise ExecutionEvidenceError("stateful_manifest_not_canonical_json") from None
    return hashlib.sha256(encoded).hexdigest()


def _digest(value: Any, reason: str) -> str:
    if not isinstance(value, str) or not _SHA256.fullmatch(value):
        raise ExecutionEvidenceError(reason)
    return value


def validate_recomputable_stateful_evidence(
    evidence: dict[str, Any], expected_provider_ids: set[str], *,
    now: datetime, max_age_ms: int, trusted_simulator_pubkey: str | None,
) -> None:
    """Reject opaque hashes: recompute manifest and ordered BUY→SELL trace digests."""
    manifest = evidence.get("stateful_context_manifest")
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise ExecutionEvidenceError("stateful_context_manifest_missing_or_unsupported")
    context_digest = canonical_json_sha256(manifest)
    if _digest(evidence.get("stateful_context_sha256"), "stateful_context_digest_invalid") != context_digest:
        raise ExecutionEvidenceError("stateful_context_digest_not_recomputable")

    if (manifest.get("cluster") != "mainnet-beta"
            or manifest.get("genesis_hash") != MAINNET_GENESIS_HASH):
        raise ExecutionEvidenceError("stateful_manifest_mainnet_identity_mismatch")
    for field in ("stateful_session_id", "payer", "wallet_owner", "mint",
                  "quote_mint", "venue", "route_fingerprint_sha256"):
        if not isinstance(manifest.get(field), str) or not manifest[field].strip():
            raise ExecutionEvidenceError(f"stateful_manifest_{field}_missing")
    _digest(manifest.get("route_fingerprint_sha256"), "stateful_manifest_route_digest_invalid")
    if manifest.get("mint") != evidence.get("mint") or manifest.get("wallet_owner") != evidence.get("owner"):
        raise ExecutionEvidenceError("stateful_manifest_wallet_or_mint_mismatch")
    source_snapshot_slot = manifest.get("source_snapshot_slot")
    if isinstance(source_snapshot_slot, bool) or not isinstance(source_snapshot_slot, int) or source_snapshot_slot <= 0:
        raise ExecutionEvidenceError("stateful_manifest_source_snapshot_slot_invalid")

    accounts = manifest.get("route_state_accounts")
    if (not isinstance(accounts, list) or not accounts
            or any(not isinstance(a, str) or not a for a in accounts)
            or accounts != sorted(set(accounts))):
        raise ExecutionEvidenceError("stateful_manifest_route_accounts_invalid")
    try:
        from solders.pubkey import Pubkey
        if any(str(Pubkey.from_string(address)) != address for address in accounts):
            raise ValueError("noncanonical pubkey")
    except Exception:
        raise ExecutionEvidenceError("stateful_manifest_route_account_pubkey_invalid") from None
    account_digest = canonical_json_sha256(accounts)
    if manifest.get("route_state_accounts_sha256") != account_digest:
        raise ExecutionEvidenceError("stateful_manifest_route_accounts_digest_mismatch")
    resolved_manifest = manifest.get("resolved_lookup_tables")
    if not isinstance(resolved_manifest, dict):
        raise ExecutionEvidenceError("stateful_manifest_lookup_tables_missing")
    lookup_manifest_digest = canonical_json_sha256(resolved_manifest)
    if manifest.get("resolved_lookup_tables_sha256") != lookup_manifest_digest:
        raise ExecutionEvidenceError("stateful_manifest_lookup_tables_digest_mismatch")

    attestations = manifest.get("source_rpc_attestations")
    if not isinstance(attestations, list) or len(attestations) != 2:
        raise ExecutionEvidenceError("stateful_manifest_source_rpc_quorum_missing")
    provider_ids = []
    slots = []
    for item in attestations:
        if not isinstance(item, dict):
            raise ExecutionEvidenceError("stateful_manifest_source_rpc_invalid")
        provider = item.get("provider_id")
        if not isinstance(provider, str) or not provider.strip():
            raise ExecutionEvidenceError("stateful_manifest_source_provider_missing")
        provider_ids.append(provider)
        if item.get("transport") != "https" or item.get("genesis_hash") != MAINNET_GENESIS_HASH:
            raise ExecutionEvidenceError("stateful_manifest_source_rpc_identity_mismatch")
        if item.get("account_set_sha256") != account_digest:
            raise ExecutionEvidenceError("stateful_manifest_source_account_set_mismatch")
        if item.get("lookup_tables_sha256") != lookup_manifest_digest:
            raise ExecutionEvidenceError("stateful_manifest_source_lookup_tables_mismatch")
        slot = item.get("observed_slot")
        if isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0:
            raise ExecutionEvidenceError("stateful_manifest_source_slot_invalid")
        slots.append(slot)
        observed_at = item.get("observed_at")
        if not isinstance(observed_at, str) or not observed_at:
            raise ExecutionEvidenceError("stateful_manifest_source_observation_time_missing")
        try:
            observed = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
        except ValueError:
            raise ExecutionEvidenceError("stateful_manifest_source_observation_time_invalid") from None
        if observed.tzinfo is None:
            raise ExecutionEvidenceError("stateful_manifest_source_observation_time_invalid")
        age_ms = (now - observed.astimezone(timezone.utc)).total_seconds() * 1000
        if age_ms < -250 or age_ms > max_age_ms:
            raise ExecutionEvidenceError("stateful_manifest_source_observation_stale")
    if len(set(provider_ids)) != 2:
        raise ExecutionEvidenceError("stateful_manifest_source_providers_not_independent")
    if set(provider_ids) != expected_provider_ids:
        raise ExecutionEvidenceError("stateful_manifest_source_provider_pair_mismatch")
    if abs(slots[0] - slots[1]) > 2:
        raise ExecutionEvidenceError("stateful_manifest_source_slots_disagree")
    if any(abs(slot - source_snapshot_slot) > 2 for slot in slots):
        raise ExecutionEvidenceError("stateful_manifest_source_snapshot_slot_mismatch")

    trace = evidence.get("stateful_trace")
    if not isinstance(trace, list) or len(trace) != 2:
        raise ExecutionEvidenceError("stateful_trace_must_have_two_transitions")
    expected = ("buy", "sell")
    for index, (transition, direction) in enumerate(zip(trace, expected)):
        if not isinstance(transition, dict):
            raise ExecutionEvidenceError("stateful_trace_transition_invalid")
        if transition.get("direction") != direction or transition.get("transition_index") != index:
            raise ExecutionEvidenceError("stateful_trace_transition_order_invalid")
        if transition.get("stateful_session_id") != manifest["stateful_session_id"]:
            raise ExecutionEvidenceError("stateful_trace_session_mismatch")
        if transition.get("context_sha256") != context_digest:
            raise ExecutionEvidenceError("stateful_trace_context_mismatch")
        if transition.get("route_fingerprint_sha256") != manifest["route_fingerprint_sha256"]:
            raise ExecutionEvidenceError("stateful_trace_route_mismatch")
        tx_b64 = transition.get("transaction_bytes_base64")
        if not isinstance(tx_b64, str) or not tx_b64:
            raise ExecutionEvidenceError("stateful_trace_transaction_bytes_missing")
        try:
            tx_bytes = base64.b64decode(tx_b64, validate=True)
        except (ValueError, TypeError):
            raise ExecutionEvidenceError("stateful_trace_transaction_bytes_invalid") from None
        if not tx_bytes:
            raise ExecutionEvidenceError("stateful_trace_transaction_bytes_empty")
        tx_digest = hashlib.sha256(tx_bytes).hexdigest()
        if _digest(transition.get("transaction_sha256"), "stateful_trace_transaction_digest_invalid") != tx_digest:
            raise ExecutionEvidenceError("stateful_trace_transaction_digest_mismatch")

        # Reconstruct the compiled Solana message account keys. A caller-provided
        # account manifest is not proof of the accounts actually referenced by
        # the serialized transaction, especially for v0 Address Lookup Tables.
        try:
            from solders.transaction import VersionedTransaction
            from solders.pubkey import Pubkey
            transaction = VersionedTransaction.from_bytes(tx_bytes)
            message = transaction.message
            static_keys = [str(key) for key in message.account_keys]
            lookups = list(getattr(message, "address_table_lookups", ()) or ())
            resolved = transition.get("resolved_lookup_tables")
            if not isinstance(resolved, dict):
                raise ValueError("lookup table resolution missing")
            lookup_keys = {str(item.account_key) for item in lookups}
            if set(resolved) != lookup_keys:
                raise ValueError("lookup table resolution incomplete")
            loaded_writable, loaded_readonly = [], []
            for lookup in lookups:
                table_key = str(lookup.account_key)
                addresses = resolved.get(table_key)
                if not isinstance(addresses, list) or not addresses or len(addresses) > 256:
                    raise ValueError("lookup table addresses invalid")
                for address in addresses:
                    if str(Pubkey.from_string(address)) != address:
                        raise ValueError("lookup table address noncanonical")
                writable_indexes = list(bytes(lookup.writable_indexes))
                readonly_indexes = list(bytes(lookup.readonly_indexes))
                if (len(set(writable_indexes)) != len(writable_indexes)
                        or len(set(readonly_indexes)) != len(readonly_indexes)
                        or set(writable_indexes) & set(readonly_indexes)
                        or any(i >= len(addresses) for i in writable_indexes + readonly_indexes)):
                    raise ValueError("lookup table index invalid")
                loaded_writable.extend(addresses[i] for i in writable_indexes)
                loaded_readonly.extend(addresses[i] for i in readonly_indexes)
            actual_keys = static_keys + loaded_writable + loaded_readonly
            if (not actual_keys or actual_keys[0] != manifest["payer"]
                    or len(actual_keys) != len(set(actual_keys))):
                raise ValueError("transaction account keys invalid")
            declared_keys = transition.get("transaction_account_keys")
            if declared_keys != actual_keys:
                raise ValueError("transaction account key list mismatch")
            if not set(actual_keys).issubset(set(accounts)):
                raise ValueError("transaction account absent from source snapshot")
            lookup_digest = canonical_json_sha256(resolved)
            if lookup_digest != manifest.get("resolved_lookup_tables_sha256"):
                raise ValueError("lookup table digest differs from source snapshot")
            if transition.get("resolved_lookup_tables_sha256") != lookup_digest:
                raise ValueError("transition lookup table digest mismatch")
        except Exception:
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_transaction_accounts_unverifiable") from None

        leg = evidence.get(direction)
        if not isinstance(leg, dict) or leg.get("transaction_sha256") != tx_digest:
            raise ExecutionEvidenceError(f"{direction}_transaction_bytes_not_bound_to_leg")
        sim = leg.get("simulation")
        if not isinstance(sim, dict):
            raise ExecutionEvidenceError(f"{direction}_simulation_missing")
        for field in ("pre_state_sha256", "post_state_sha256"):
            _digest(transition.get(field), f"stateful_trace_{direction}_{field}_invalid")
            if transition[field] != sim.get(field):
                raise ExecutionEvidenceError(f"stateful_trace_{direction}_{field}_mismatch")
        if transition.get("simulation_slot") != sim.get("simulation_slot"):
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_slot_mismatch")
        if transition.get("route_state_accounts_sha256") != account_digest:
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_account_set_mismatch")

        # Bind the trace to the exact balance deltas and all-in cost evidence
        # that the readiness calculator consumes; a trace hash alone is not enough.
        balance_fields = ("pre_token_raw", "post_token_raw", "pre_quote_lamports", "post_quote_lamports")
        for field in balance_fields:
            if transition.get(field) != sim.get(field):
                raise ExecutionEvidenceError(f"stateful_trace_{direction}_{field}_mismatch")
        raw_balance_fields = ("pre_token_raw", "post_token_raw", "pre_quote_lamports", "post_quote_lamports")
        if any(isinstance(sim.get(field), bool) or not isinstance(sim.get(field), int) for field in raw_balance_fields):
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_balance_evidence_invalid")
        if transition.get("token_delta_raw") != sim["post_token_raw"] - sim["pre_token_raw"]:
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_token_delta_mismatch")
        if transition.get("quote_delta_lamports") != sim["post_quote_lamports"] - sim["pre_quote_lamports"]:
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_quote_delta_mismatch")
        schedule = leg.get("fee_schedule")
        if not isinstance(schedule, dict) or transition.get("fee_schedule_digest") != schedule.get("account_digest"):
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_fee_schedule_digest_mismatch")
        trace_costs = transition.get("cost_components")
        if not isinstance(trace_costs, dict):
            raise ExecutionEvidenceError(f"stateful_trace_{direction}_cost_components_missing")
        for field in ("protocol_fee_lamports", "creator_fee_lamports", "lp_fee_lamports",
                      "block0_fee_lamports", "network_fee_lamports", "priority_fee_lamports",
                      "rent_lamports", "jito_tip_lamports", "token_transfer_fee_raw"):
            if trace_costs.get(field) != sim.get(field):
                raise ExecutionEvidenceError(f"stateful_trace_{direction}_{field}_mismatch")

    trace_digest = canonical_json_sha256(trace)
    if _digest(evidence.get("stateful_trace_sha256"), "stateful_trace_digest_invalid") != trace_digest:
        raise ExecutionEvidenceError("stateful_trace_digest_not_recomputable")
    for direction in expected:
        sim = evidence[direction]["simulation"]
        if (sim.get("stateful_context_sha256") != context_digest
                or sim.get("stateful_trace_sha256") != trace_digest
                or sim.get("stateful_session_id") != manifest["stateful_session_id"]):
            raise ExecutionEvidenceError(f"{direction}_simulation_stateful_manifest_binding_mismatch")

    # A caller-supplied simulator_id is descriptive, not an identity proof.
    # Require a detached Ed25519 attestation rooted in an operator-configured
    # public key; no embedded/untrusted key can establish its own trust.
    if not isinstance(trusted_simulator_pubkey, str) or not trusted_simulator_pubkey:
        raise ExecutionEvidenceError("stateful_simulator_trust_anchor_missing")
    attestation = evidence.get("stateful_simulator_attestation")
    if not isinstance(attestation, dict):
        raise ExecutionEvidenceError("stateful_simulator_attestation_missing")
    signature_text = attestation.get("signature_base58")
    signed_payload = {key: value for key, value in attestation.items() if key != "signature_base58"}
    required_digests = ("simulator_build_sha256", "fork_snapshot_sha256", "execution_trace_sha256",
                        "context_sha256", "trace_sha256")
    for field in required_digests:
        _digest(attestation.get(field), f"stateful_simulator_{field}_invalid")
    if (attestation.get("schema_version") != 1
            or attestation.get("execution_environment") != "mainnet_fork"
            or attestation.get("source_genesis_hash") != MAINNET_GENESIS_HASH
            or attestation.get("stateful_session_id") != manifest["stateful_session_id"]
            or attestation.get("context_sha256") != context_digest
            or attestation.get("trace_sha256") != trace_digest
            or attestation.get("execution_trace_sha256") != trace_digest):
        raise ExecutionEvidenceError("stateful_simulator_attestation_context_mismatch")
    simulator_id = attestation.get("simulator_id")
    if not isinstance(simulator_id, str) or not simulator_id.strip():
        raise ExecutionEvidenceError("stateful_simulator_attestation_identity_missing")
    if any(evidence[side]["simulation"].get("simulator_id") != simulator_id for side in expected):
        raise ExecutionEvidenceError("stateful_simulator_attestation_identity_mismatch")
    signer = attestation.get("signer_pubkey")
    if signer != trusted_simulator_pubkey:
        raise ExecutionEvidenceError("stateful_simulator_attestation_signer_untrusted")
    observed_at = attestation.get("observed_at")
    if not isinstance(observed_at, str) or not observed_at:
        raise ExecutionEvidenceError("stateful_simulator_attestation_time_missing")
    try:
        observed = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    except ValueError:
        raise ExecutionEvidenceError("stateful_simulator_attestation_time_invalid") from None
    if observed.tzinfo is None:
        raise ExecutionEvidenceError("stateful_simulator_attestation_time_invalid")
    age_ms = (now - observed.astimezone(timezone.utc)).total_seconds() * 1000
    if age_ms < -250 or age_ms > max_age_ms:
        raise ExecutionEvidenceError("stateful_simulator_attestation_stale")
    try:
        from solders.pubkey import Pubkey
        from solders.signature import Signature
        trusted_key = Pubkey.from_string(trusted_simulator_pubkey)
        if str(trusted_key) != trusted_simulator_pubkey:
            raise ValueError("noncanonical trusted key")
        signature = Signature.from_string(signature_text)
        signed_bytes = json.dumps(
            signed_payload, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        ).encode("utf-8")
        if not signature.verify(trusted_key, signed_bytes):
            raise ValueError("signature verification failed")
    except Exception:
        raise ExecutionEvidenceError("stateful_simulator_attestation_signature_invalid") from None
