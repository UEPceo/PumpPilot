"""MainnetExecutionEvidence: the single execution-evidence contract.

This module consolidates draft PRs #414 and #490 into one contract on
top of the validator already in main (``collector/execution_readiness.py``,
landed via PR #420 and hardened since):

- #414 contributed the venue-neutral strict validator generation:
  fresh fee schedules and account digests, exact transaction/route
  binding, dual-provider agreement, aligned slots, canonical ATA
  state, explicit Jito tip policy, successful simulation and exact
  BUY->SELL balance continuity. Those checks live in
  ``execution_readiness.py`` today and are NOT duplicated here.
- #490 contributed the trust contract this module adds: evidence must
  be *recomputable* and *attributed*, never caller-asserted. A
  coherent-looking payload whose digests merely match a hex regex is
  not evidence, and an untrusted simulator label is not an identity.

Two trust domains, strictly separate
------------------------------------
``localnet_paper_validated`` and ``mainnet_execution_ready`` are
independent verdicts carried by one type so reports can show both,
but neither assessor can set the other domain's flag:

- ``localnet_paper_evidence()`` is the localnet-domain constructor.
  Its ``mainnet_execution_ready`` is structurally ``False``. The only
  legitimate producer of ``validated=True`` is the reconciled localnet
  importer path (``local_pump_roundtrip`` / ``local_validator_paper``):
  a finalized, journaled localnet BUY->SELL. Localnet success says
  nothing about Mainnet.
- ``assess_mainnet_execution_evidence()`` is the mainnet-domain
  assessor. Its ``localnet_paper_validated`` is structurally
  ``False``. Localnet evidence fed to it fails the base validator's
  mainnet cluster/genesis checks and can never become
  ``mainnet_execution_ready``.

There is deliberately no merge/combine API: a caller that needs both
verdicts holds two ``MainnetExecutionEvidence`` values, one per
domain, so provenance can never blur.

Mainnet trust layer (the #490 contract, adapted to manifest v1)
---------------------------------------------------------------
The base validator proves internal consistency: every claimed digest
reconstructs from the verifiable manifest. It does not prove the
manifest came from a genuine producer, and it never parses the
serialized transactions. ``mainnet_execution_ready`` from THIS
contract additionally requires all of the following, fail-closed:

1. Transaction account reconstruction. Each leg's serialized
   transaction (``manifest.legs[direction].transaction_bytes_base64``,
   already digest-bound by the base validator) is parsed with solders.
   The ordered message account keys are reconstructed -- static keys
   plus Address Lookup Table loads (writable loads first, then
   read-only, in Solana message order) -- from the leg's declared
   ``resolved_lookup_tables`` material. The reconstruction must equal
   the leg's declared ``transaction_account_keys``, the fee payer
   (first key) must be the evidence owner, keys must be unique, and
   every key must be present in that leg's manifest account snapshot
   (pre U post accounts): a transaction that touches an account the
   source snapshot does not carry is not evidence about that snapshot.
   The combined lookup-table resolution is digest-bound with the
   ``stateful_lookup_tables`` domain.
2. Dual RPC source-snapshot attestations
   (``evidence["stateful_source_attestations"]``): exactly two,
   from the same provider pair as the evidence context, each binding
   the source account-set digest (``stateful_account_set`` domain
   over the BUY leg's pre-state account addresses, i.e. the fork's
   source snapshot) and the lookup-tables digest, at slots within 2
   of each other and of the BUY simulation slot, freshly observed.
   These attest the *source snapshot*, distinct from the single
   sequential stateful simulator that executed on it.
3. A detached Ed25519 simulator attestation
   (``evidence["stateful_simulator_attestation"]``) whose signer must
   equal the operator-configured trust anchor
   ``PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY`` (or the explicit
   ``trusted_simulator_pubkey`` argument). Absent or malformed trust
   configuration fails closed: no embedded or caller-supplied key can
   establish its own trust. The signed payload (canonical JSON of the
   attestation without ``signature_base58``) binds the simulator
   identity and build, the session, the stateful context and trace
   digests, the fork snapshot (= the source account-set digest), the
   lookup-tables digest, the Mainnet genesis hash and a fresh
   observation time. The signature proves provenance from the
   configured signer, not simulator correctness.

No production caller invokes this module today, and no producer
exists that can satisfy it: that gap is the point. Until an
authenticated producer is built and connected as a separate reviewed
step, every real input keeps ``mainnet_execution_ready`` false.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
import re
from typing import Any, Iterable

from .execution_readiness import (
    MAINNET_GENESIS_HASH,
    ExecutionEvidenceError,
    assess_execution_readiness,
)

TRUSTED_SIMULATOR_PUBKEY_ENV = "PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY"

_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_MAX_TX_BYTES = 8_192


@dataclass(frozen=True)
class MainnetExecutionEvidence:
    """One domain's verdict; see the module docstring for separation."""

    localnet_paper_validated: bool
    mainnet_execution_ready: bool
    fee_schedule_complete: bool
    reasons: tuple[str, ...]
    buy_all_in_fees_lamports: int | None
    sell_all_in_fees_lamports: int | None


def localnet_paper_evidence(
    *, validated: bool, reasons: Iterable[str] = (),
) -> MainnetExecutionEvidence:
    """Localnet-domain verdict (reconciled localnet BUY->SELL only).

    ``mainnet_execution_ready`` is structurally False here: a localnet
    round trip, however exact, is not Mainnet evidence and never
    elevates to it.
    """
    return MainnetExecutionEvidence(
        localnet_paper_validated=bool(validated),
        mainnet_execution_ready=False,
        fee_schedule_complete=False,
        reasons=tuple(reasons),
        buy_all_in_fees_lamports=None,
        sell_all_in_fees_lamports=None,
    )


def assess_mainnet_execution_evidence(
    evidence: Any, *, now: datetime | None = None, max_age_ms: int = 3_000,
    trusted_simulator_pubkey: str | None = None,
) -> MainnetExecutionEvidence:
    """Mainnet-domain verdict: base validator + producer trust layer.

    ``localnet_paper_validated`` is structurally False here. The base
    validator (``assess_execution_readiness``) runs first; only
    evidence it already accepts is examined by the trust layer, so a
    trust-layer reason never masks a more basic rejection.

    ``trusted_simulator_pubkey=None`` resolves the anchor from the
    ``PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY`` environment
    variable; an empty string pins "no anchor" and never reads the
    environment (the dry shell relies on this).
    """
    verdict = assess_execution_readiness(
        evidence, now=now, max_age_ms=max_age_ms)
    if not verdict.execution_ready:
        return MainnetExecutionEvidence(
            localnet_paper_validated=False,
            mainnet_execution_ready=False,
            fee_schedule_complete=verdict.fee_schedule_complete,
            reasons=verdict.reasons,
            buy_all_in_fees_lamports=verdict.buy_all_in_fees_lamports,
            sell_all_in_fees_lamports=verdict.sell_all_in_fees_lamports,
        )
    current = now or datetime.now(timezone.utc)
    anchor = trusted_simulator_pubkey
    if anchor is None:
        anchor = os.environ.get(TRUSTED_SIMULATOR_PUBKEY_ENV, "").strip() or None
    try:
        _check_producer_trust(
            evidence, now=current, max_age_ms=max_age_ms,
            trusted_simulator_pubkey=anchor,
        )
    except ExecutionEvidenceError as exc:
        return MainnetExecutionEvidence(
            localnet_paper_validated=False,
            mainnet_execution_ready=False,
            fee_schedule_complete=verdict.fee_schedule_complete,
            reasons=(str(exc),),
            buy_all_in_fees_lamports=None,
            sell_all_in_fees_lamports=None,
        )
    return MainnetExecutionEvidence(
        localnet_paper_validated=False,
        mainnet_execution_ready=True,
        fee_schedule_complete=True,
        reasons=(),
        buy_all_in_fees_lamports=verdict.buy_all_in_fees_lamports,
        sell_all_in_fees_lamports=verdict.sell_all_in_fees_lamports,
    )


# ---------------------------------------------------------------------------
# Trust layer helpers (same canonical-digest scheme as execution_readiness v1)
# ---------------------------------------------------------------------------


def _canonical_digest(domain: str, value: Any) -> str:
    try:
        encoded = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        ).encode("utf-8")
    except (TypeError, ValueError):
        raise ExecutionEvidenceError(
            f"stateful_trust_{domain}_not_canonicalisable") from None
    return hashlib.sha256(
        f"pumppilot.execution_readiness.v1:{domain}\n".encode("utf-8")
        + encoded
    ).hexdigest()


def _timestamp(value: Any, name: str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise ExecutionEvidenceError(f"{name}_invalid") from None
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ExecutionEvidenceError(f"{name}_invalid")
    return value.astimezone(timezone.utc)


def _check_fresh(value: Any, now: datetime, max_age_ms: int, name: str) -> None:
    observed = _timestamp(value, name)
    age_ms = (now - observed).total_seconds() * 1000
    if age_ms < -250 or age_ms > max_age_ms:
        raise ExecutionEvidenceError(f"{name}_stale")


def _integer(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ExecutionEvidenceError(f"{name}_invalid")
    return value


def _leg_transaction_keys(
    manifest_leg: dict[str, Any], *, direction: str, owner: str,
) -> tuple[list[str], dict[str, Any]]:
    """Reconstruct a leg's ordered message account keys from its bytes.

    Returns ``(actual_keys, resolved_lookup_tables)``. The declared
    resolution material is validated index-by-index; nothing about the
    transaction is taken on the caller's word.
    """
    raw_b64 = manifest_leg.get("transaction_bytes_base64")
    if not isinstance(raw_b64, str) or not raw_b64:
        raise ExecutionEvidenceError(
            f"{direction}_manifest_transaction_bytes_missing")
    try:
        tx_bytes = base64.b64decode(raw_b64, validate=True)
    except (ValueError, TypeError):
        raise ExecutionEvidenceError(
            f"{direction}_manifest_transaction_bytes_invalid") from None
    if not tx_bytes or len(tx_bytes) > _MAX_TX_BYTES:
        raise ExecutionEvidenceError(
            f"{direction}_manifest_transaction_bytes_size_invalid")
    try:
        from solders.pubkey import Pubkey
        from solders.transaction import VersionedTransaction

        transaction = VersionedTransaction.from_bytes(tx_bytes)
        message = transaction.message
        static_keys = [str(key) for key in message.account_keys]
        lookups = list(getattr(message, "address_table_lookups", ()) or ())
        resolved = manifest_leg.get("resolved_lookup_tables")
        if lookups:
            if not isinstance(resolved, dict):
                raise ValueError("lookup resolution missing")
            lookup_keys = {str(item.account_key) for item in lookups}
            if set(resolved) != lookup_keys:
                raise ValueError("lookup resolution incomplete")
        else:
            if resolved not in (None, {}):
                raise ValueError("lookup resolution unexpected")
            resolved = {}
        loaded_writable: list[str] = []
        loaded_readonly: list[str] = []
        for lookup in lookups:
            table_key = str(lookup.account_key)
            addresses = resolved.get(table_key)
            if (not isinstance(addresses, list) or not addresses
                    or len(addresses) > 256):
                raise ValueError("lookup table addresses invalid")
            for address in addresses:
                if (not isinstance(address, str)
                        or str(Pubkey.from_string(address)) != address):
                    raise ValueError("lookup table address noncanonical")
            writable_indexes = list(bytes(lookup.writable_indexes))
            readonly_indexes = list(bytes(lookup.readonly_indexes))
            if (len(set(writable_indexes)) != len(writable_indexes)
                    or len(set(readonly_indexes)) != len(readonly_indexes)
                    or set(writable_indexes) & set(readonly_indexes)
                    or any(index >= len(addresses)
                           for index in writable_indexes + readonly_indexes)):
                raise ValueError("lookup table index invalid")
            loaded_writable.extend(addresses[i] for i in writable_indexes)
            loaded_readonly.extend(addresses[i] for i in readonly_indexes)
        actual_keys = static_keys + loaded_writable + loaded_readonly
    except ExecutionEvidenceError:
        raise
    except Exception:
        raise ExecutionEvidenceError(
            f"{direction}_transaction_accounts_unverifiable") from None
    if not actual_keys or actual_keys[0] != owner:
        raise ExecutionEvidenceError(
            f"{direction}_transaction_fee_payer_not_owner")
    if len(actual_keys) != len(set(actual_keys)):
        raise ExecutionEvidenceError(
            f"{direction}_transaction_account_keys_duplicated")
    declared = manifest_leg.get("transaction_account_keys")
    if declared is None:
        raise ExecutionEvidenceError(
            f"{direction}_transaction_account_keys_missing")
    if declared != actual_keys:
        raise ExecutionEvidenceError(
            f"{direction}_transaction_account_keys_mismatch")
    snapshot_addresses = set()
    for phase in ("pre_accounts", "post_accounts"):
        accounts = manifest_leg.get(phase)
        if not isinstance(accounts, list):
            raise ExecutionEvidenceError(
                f"{direction}_manifest_{phase}_missing")
        for account in accounts:
            if isinstance(account, dict) and isinstance(
                    account.get("address"), str):
                snapshot_addresses.add(account["address"])
    if not set(actual_keys) <= snapshot_addresses:
        raise ExecutionEvidenceError(
            f"{direction}_transaction_account_absent_from_source_snapshot")
    return actual_keys, resolved


def _check_source_attestations(
    evidence: dict[str, Any], *, now: datetime, max_age_ms: int,
    account_set_sha256: str, lookup_tables_sha256: str,
) -> None:
    """Two independent RPC attestations over the fork's source snapshot."""
    attestations = evidence.get("stateful_source_attestations")
    if not isinstance(attestations, list) or len(attestations) != 2:
        raise ExecutionEvidenceError(
            "stateful_source_attestation_quorum_missing")
    expected_ids = {
        provider.get("provider_id")
        for provider in evidence.get("providers", [])
        if isinstance(provider, dict)
    }
    provider_ids: list[str] = []
    slots: list[int] = []
    for item in attestations:
        if not isinstance(item, dict):
            raise ExecutionEvidenceError("stateful_source_attestation_invalid")
        provider_id = item.get("provider_id")
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ExecutionEvidenceError(
                "stateful_source_attestation_provider_missing")
        provider_ids.append(provider_id)
        if (item.get("transport") != "https"
                or item.get("genesis_hash") != MAINNET_GENESIS_HASH):
            raise ExecutionEvidenceError(
                "stateful_source_attestation_identity_mismatch")
        if item.get("account_set_sha256") != account_set_sha256:
            raise ExecutionEvidenceError(
                "stateful_source_attestation_account_set_mismatch")
        if item.get("lookup_tables_sha256") != lookup_tables_sha256:
            raise ExecutionEvidenceError(
                "stateful_source_attestation_lookup_tables_mismatch")
        slot = _integer(item.get("observed_slot"),
                        "stateful_source_attestation_slot")
        if slot <= 0:
            raise ExecutionEvidenceError(
                "stateful_source_attestation_slot_invalid")
        slots.append(slot)
        _check_fresh(item.get("observed_at"), now, max_age_ms,
                     "stateful_source_attestation")
    if len(set(provider_ids)) != 2 or set(provider_ids) != expected_ids:
        raise ExecutionEvidenceError(
            "stateful_source_attestation_provider_pair_mismatch")
    if abs(slots[0] - slots[1]) > 2:
        raise ExecutionEvidenceError(
            "stateful_source_attestation_slots_disagree")
    buy_slot = _integer(
        evidence["buy"]["simulation"].get("simulation_slot"),
        "buy_simulation_slot")
    if any(abs(slot - buy_slot) > 2 for slot in slots):
        raise ExecutionEvidenceError(
            "stateful_source_attestation_snapshot_slot_mismatch")


def _check_simulator_attestation(
    evidence: dict[str, Any], *, now: datetime, max_age_ms: int,
    trusted_simulator_pubkey: str, account_set_sha256: str,
    lookup_tables_sha256: str,
) -> None:
    """Detached Ed25519 attestation rooted in the operator's trust anchor."""
    try:
        from solders.pubkey import Pubkey

        trusted_key = Pubkey.from_string(trusted_simulator_pubkey)
        if str(trusted_key) != trusted_simulator_pubkey:
            raise ValueError("noncanonical trusted key")
    except Exception:
        raise ExecutionEvidenceError(
            "stateful_simulator_trust_anchor_invalid") from None
    attestation = evidence.get("stateful_simulator_attestation")
    if not isinstance(attestation, dict):
        raise ExecutionEvidenceError("stateful_simulator_attestation_missing")
    for field in ("simulator_build_sha256", "fork_snapshot_sha256"):
        value = attestation.get(field)
        if not isinstance(value, str) or not _SHA256.fullmatch(value):
            raise ExecutionEvidenceError(
                f"stateful_simulator_{field}_invalid")
    buy_sim = evidence["buy"]["simulation"]
    manifest = evidence["manifest"]
    if (attestation.get("schema_version") != 1
            or attestation.get("execution_environment") != "mainnet_fork"
            or attestation.get("source_genesis_hash") != MAINNET_GENESIS_HASH
            or attestation.get("stateful_session_id")
            != manifest["context"].get("session_id")
            or attestation.get("context_sha256")
            != buy_sim.get("stateful_context_sha256")
            or attestation.get("trace_sha256")
            != buy_sim.get("stateful_trace_sha256")
            or attestation.get("fork_snapshot_sha256") != account_set_sha256
            or attestation.get("lookup_tables_sha256")
            != lookup_tables_sha256):
        raise ExecutionEvidenceError(
            "stateful_simulator_attestation_context_mismatch")
    simulator_id = attestation.get("simulator_id")
    if not isinstance(simulator_id, str) or not simulator_id.strip():
        raise ExecutionEvidenceError(
            "stateful_simulator_attestation_identity_missing")
    for direction in ("buy", "sell"):
        if evidence[direction]["simulation"].get("simulator_id") != simulator_id:
            raise ExecutionEvidenceError(
                "stateful_simulator_attestation_identity_mismatch")
    if attestation.get("signer_pubkey") != trusted_simulator_pubkey:
        raise ExecutionEvidenceError(
            "stateful_simulator_attestation_signer_untrusted")
    _check_fresh(attestation.get("observed_at"), now, max_age_ms,
                 "stateful_simulator_attestation")
    signature_text = attestation.get("signature_base58")
    signed_payload = {
        key: value for key, value in attestation.items()
        if key != "signature_base58"
    }
    try:
        from solders.signature import Signature

        signature = Signature.from_string(signature_text)
        signed_bytes = json.dumps(
            signed_payload, sort_keys=True, separators=(",", ":"),
            ensure_ascii=True, allow_nan=False,
        ).encode("utf-8")
        if not signature.verify(trusted_key, signed_bytes):
            raise ValueError("signature verification failed")
    except Exception:
        raise ExecutionEvidenceError(
            "stateful_simulator_attestation_signature_invalid") from None


def _check_producer_trust(
    evidence: dict[str, Any], *, now: datetime, max_age_ms: int,
    trusted_simulator_pubkey: str | None,
) -> None:
    """The #490 trust contract over a base-validated evidence package."""
    if (not isinstance(trusted_simulator_pubkey, str)
            or not trusted_simulator_pubkey):
        raise ExecutionEvidenceError("stateful_simulator_trust_anchor_missing")
    manifest = evidence["manifest"]
    owner = evidence["owner"]
    resolved_by_leg: dict[str, dict[str, Any]] = {}
    for direction in ("buy", "sell"):
        _keys, resolved = _leg_transaction_keys(
            manifest["legs"][direction], direction=direction, owner=owner)
        resolved_by_leg[direction] = resolved
    buy_pre = manifest["legs"]["buy"]["pre_accounts"]
    account_set = sorted(account["address"] for account in buy_pre)
    account_set_sha256 = _canonical_digest("stateful_account_set", account_set)
    lookup_tables_sha256 = _canonical_digest(
        "stateful_lookup_tables", resolved_by_leg)
    _check_source_attestations(
        evidence, now=now, max_age_ms=max_age_ms,
        account_set_sha256=account_set_sha256,
        lookup_tables_sha256=lookup_tables_sha256,
    )
    _check_simulator_attestation(
        evidence, now=now, max_age_ms=max_age_ms,
        trusted_simulator_pubkey=trusted_simulator_pubkey,
        account_set_sha256=account_set_sha256,
        lookup_tables_sha256=lookup_tables_sha256,
    )
