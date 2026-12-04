"""Append-only execution journal for Devnet Orca swap tests.

The journal is intentionally separate from PAPER fills and from Mainnet LIVE state.
It stores public transaction evidence only; never credentials or private key material.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any
from uuid import UUID

from .auth import contains_sensitive_key

_ALLOWED_TRANSITIONS = {
    "planned": {"signed", "failed", "unknown"},
    "signed": {"simulated", "failed", "unknown"},
    "simulated": {"broadcast", "failed", "unknown"},
    "broadcast": {"finalized", "failed", "unknown"},
    "finalized": {"reconciled", "unknown"},
    "reconciled": set(),
    "failed": set(),
    "unknown": {"broadcast", "finalized", "failed"},
}
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


class DevnetOrcaJournalConflict(RuntimeError):
    pass


def validate_execution_request(request: dict[str, Any]) -> dict[str, Any]:
    required = {
        "execution_id", "idempotency_key", "cluster", "wallet", "pool",
        "input_mint", "output_mint", "input_amount_raw", "minimum_output_raw",
        "request_evidence",
    }
    if not isinstance(request, dict) or set(request) != required:
        raise ValueError("devnet_orca_execution_request_shape_invalid")
    if request["cluster"] != "devnet":
        raise ValueError("devnet_orca_cluster_must_be_devnet")
    try:
        UUID(str(request["execution_id"]))
    except (ValueError, TypeError, AttributeError):
        raise ValueError("devnet_orca_execution_id_invalid") from None
    key = request["idempotency_key"]
    if not isinstance(key, str) or not 16 <= len(key) <= 128:
        raise ValueError("devnet_orca_idempotency_key_invalid")
    for field in ("wallet", "pool", "input_mint", "output_mint"):
        value = request[field]
        if not isinstance(value, str) or not 32 <= len(value) <= 64:
            raise ValueError(f"devnet_orca_{field}_invalid")
    if request["input_mint"] == request["output_mint"]:
        raise ValueError("devnet_orca_mints_must_differ")
    for field in ("input_amount_raw", "minimum_output_raw"):
        value = request[field]
        if isinstance(value, bool) or not str(value).isdigit() or int(value) <= 0:
            raise ValueError(f"devnet_orca_{field}_invalid")
    evidence = request["request_evidence"]
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("devnet_orca_sensitive_request_evidence_rejected")
    if len(json.dumps(evidence, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > 48 * 1024:
        raise ValueError("devnet_orca_request_evidence_too_large")
    return request


def validate_status_transition(current: str, next_status: str) -> None:
    if next_status not in _ALLOWED_TRANSITIONS.get(current, set()):
        raise ValueError("devnet_orca_status_transition_not_allowed")


def validate_event(event_type: str, provider: str, payload: dict[str, Any]) -> None:
    allowed = {
        "plan_reserved", "turnkey_signed", "dual_simulation_passed",
        "broadcast_accepted", "provider_finalized", "balances_reconciled",
        "execution_failed", "recovery_observed",
    }
    if event_type not in allowed:
        raise ValueError("devnet_orca_event_type_not_allowed")
    if not isinstance(provider, str) or not 1 <= len(provider) <= 64:
        raise ValueError("devnet_orca_event_provider_invalid")
    if not isinstance(payload, dict) or contains_sensitive_key(payload):
        raise ValueError("devnet_orca_sensitive_event_payload_rejected")
    if len(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > 48 * 1024:
        raise ValueError("devnet_orca_event_payload_too_large")


async def reserve_execution(conn, request: dict[str, Any]) -> dict[str, Any]:
    """Insert once; idempotent retries must match the original execution request."""
    validate_execution_request(request)
    execution_id = UUID(str(request["execution_id"]))
    await conn.execute(
        """INSERT INTO devnet_orca_executions
           (execution_id,idempotency_key,cluster,wallet,pool,input_mint,output_mint,
            input_amount_raw,minimum_output_raw,status,request_evidence)
           VALUES($1,$2,'devnet',$3,$4,$5,$6,$7,$8,'planned',$9::jsonb)
           ON CONFLICT (idempotency_key) DO NOTHING""",
        execution_id, request["idempotency_key"], request["wallet"], request["pool"],
        request["input_mint"], request["output_mint"], int(request["input_amount_raw"]),
        int(request["minimum_output_raw"]),
        json.dumps(request["request_evidence"], separators=(",", ":"), ensure_ascii=False),
    )
    row = await conn.fetchrow(
        """SELECT execution_id,idempotency_key,cluster,wallet,pool,input_mint,output_mint,
                  input_amount_raw,minimum_output_raw,status,request_evidence
           FROM devnet_orca_executions WHERE idempotency_key=$1""",
        request["idempotency_key"],
    )
    if row is None:
        raise DevnetOrcaJournalConflict("devnet_orca_execution_reservation_missing")
    stored_evidence = row["request_evidence"]
    if isinstance(stored_evidence, str):
        stored_evidence = json.loads(stored_evidence)
    same = (
        row["execution_id"] == execution_id
        and row["cluster"] == "devnet"
        and row["wallet"] == request["wallet"]
        and row["pool"] == request["pool"]
        and row["input_mint"] == request["input_mint"]
        and row["output_mint"] == request["output_mint"]
        and int(row["input_amount_raw"]) == int(request["input_amount_raw"])
        and int(row["minimum_output_raw"]) == int(request["minimum_output_raw"])
        and stored_evidence == request["request_evidence"]
    )
    if not same:
        raise DevnetOrcaJournalConflict("devnet_orca_idempotency_conflict")
    return {
        "execution_id": str(row["execution_id"]),
        "status": row["status"],
        "idempotent_replay": row["status"] != "planned",
    }


async def transition_execution(
    conn, execution_id: UUID, expected_status: str, next_status: str,
    *, signature: str | None = None, unsigned_hash: str | None = None,
    signed_hash: str | None = None, final_evidence: dict[str, Any] | None = None,
    failure_code: str | None = None,
) -> str:
    validate_status_transition(expected_status, next_status)
    if unsigned_hash is not None and not _HASH_RE.fullmatch(unsigned_hash):
        raise ValueError("devnet_orca_unsigned_hash_invalid")
    if signed_hash is not None and not _HASH_RE.fullmatch(signed_hash):
        raise ValueError("devnet_orca_signed_hash_invalid")
    evidence = final_evidence or {}
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("devnet_orca_sensitive_final_evidence_rejected")
    if failure_code is not None and (
        not isinstance(failure_code, str) or not 1 <= len(failure_code) <= 96
        or not re.fullmatch(r"[a-z0-9_]+", failure_code)
    ):
        raise ValueError("devnet_orca_failure_code_invalid")
    async with conn.transaction():
        row = await conn.fetchrow(
            """SELECT status,signature,unsigned_transaction_sha256,signed_transaction_sha256,
                      final_evidence,failure_code
               FROM devnet_orca_executions WHERE execution_id=$1 FOR UPDATE""",
            execution_id,
        )
        if row is None:
            raise DevnetOrcaJournalConflict("devnet_orca_execution_not_found")
        current = row["status"]
        if current == next_status:
            stored_evidence = row["final_evidence"]
            if isinstance(stored_evidence, str):
                stored_evidence = json.loads(stored_evidence)
            if ((signature is not None and row["signature"] != signature)
                    or (unsigned_hash is not None and row["unsigned_transaction_sha256"] != unsigned_hash)
                    or (signed_hash is not None and row["signed_transaction_sha256"] != signed_hash)
                    or (evidence and stored_evidence != evidence)
                    or (failure_code is not None and row["failure_code"] != failure_code)):
                raise DevnetOrcaJournalConflict("devnet_orca_transition_idempotency_conflict")
            return current
        if current != expected_status:
            raise DevnetOrcaJournalConflict("devnet_orca_execution_status_conflict")
        validate_status_transition(current, next_status)
        await conn.execute(
            """UPDATE devnet_orca_executions SET status=$2,signature=COALESCE($3,signature),
                 unsigned_transaction_sha256=COALESCE($4,unsigned_transaction_sha256),
                 signed_transaction_sha256=COALESCE($5,signed_transaction_sha256),
                 final_evidence=CASE WHEN $6::jsonb='{}'::jsonb THEN final_evidence ELSE $6::jsonb END,
                 failure_code=$7,updated_at=now(),
                 finalized_at=CASE WHEN $2='finalized' THEN now() ELSE finalized_at END,
                 reconciled_at=CASE WHEN $2='reconciled' THEN now() ELSE reconciled_at END
               WHERE execution_id=$1""",
            execution_id, next_status, signature, unsigned_hash, signed_hash,
            json.dumps(evidence, separators=(",", ":"), ensure_ascii=False), failure_code,
        )
    return next_status


async def append_execution_event(
    conn, execution_id: UUID, event_type: str, provider: str,
    payload: dict[str, Any], *, signature: str | None = None, slot: int | None = None,
) -> bool:
    """Append an immutable event. Duplicate event identity must have identical evidence."""
    validate_event(event_type, provider, payload)
    if slot is not None and (isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0):
        raise ValueError("devnet_orca_event_slot_invalid")
    serialized = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    identity = json.dumps(
        {"event_type": event_type, "provider": provider, "signature": signature,
         "slot": slot, "payload": payload},
        separators=(",", ":"), ensure_ascii=False, sort_keys=True,
    )
    event_hash = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    async with conn.transaction():
        await conn.execute(
            """INSERT INTO devnet_orca_execution_events
               (execution_id,event_hash,event_type,provider,signature,slot,payload)
               VALUES($1,$2,$3,$4,$5,$6,$7::jsonb)
               ON CONFLICT (execution_id,event_hash) DO NOTHING""",
            execution_id, event_hash, event_type, provider, signature, slot, serialized,
        )
        row = await conn.fetchrow(
            """SELECT signature,slot,payload FROM devnet_orca_execution_events
               WHERE execution_id=$1 AND event_hash=$2""",
            execution_id, event_hash,
        )
        if row is None:
            raise DevnetOrcaJournalConflict("devnet_orca_event_append_missing")
        stored_payload = row["payload"]
        if isinstance(stored_payload, str):
            stored_payload = json.loads(stored_payload)
        if row["signature"] != signature or row["slot"] != slot or stored_payload != payload:
            raise DevnetOrcaJournalConflict("devnet_orca_event_idempotency_conflict")
        return True


async def load_execution(conn, execution_id: UUID) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        """SELECT execution_id,idempotency_key,cluster,wallet,pool,input_mint,output_mint,
                  input_amount_raw,minimum_output_raw,status,signature,
                  unsigned_transaction_sha256,signed_transaction_sha256,
                  request_evidence,final_evidence,failure_code
           FROM devnet_orca_executions WHERE execution_id=$1""",
        execution_id,
    )
    if row is None:
        return None
    result = dict(row)
    for key in ("request_evidence", "final_evidence"):
        if isinstance(result.get(key), str):
            result[key] = json.loads(result[key])
    result["execution_id"] = str(result["execution_id"])
    result["input_amount_raw"] = str(result["input_amount_raw"])
    result["minimum_output_raw"] = str(result["minimum_output_raw"])
    return result
