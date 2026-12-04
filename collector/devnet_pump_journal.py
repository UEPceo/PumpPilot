"""Append-only Devnet Pump/PumpSwap execution journal; never stores secrets."""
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
    "reconciled": set(), "failed": set(), "unknown": {"finalized", "failed"},
}
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_EVENT_TYPES = {
    "plan_reserved", "turnkey_signed", "dual_simulation_passed",
    "broadcast_attempted", "broadcast_accepted", "provider_finalized", "balances_reconciled",
    "execution_failed", "recovery_observed",
}


class DevnetPumpJournalConflict(RuntimeError):
    pass


def validate_request(request: dict[str, Any]) -> dict[str, Any]:
    required = {
        "execution_id", "idempotency_key", "cluster", "venue", "leg", "wallet",
        "market_address", "mint", "quote_mint", "input_amount_raw",
        "minimum_output_raw", "request_evidence",
    }
    if not isinstance(request, dict) or set(request) != required:
        raise ValueError("devnet_pump_request_shape_invalid")
    if request["cluster"] != "devnet" or request["venue"] not in {"pump", "pumpswap"}:
        raise ValueError("devnet_pump_cluster_or_venue_invalid")
    if request["leg"] not in {"buy", "sell"}:
        raise ValueError("devnet_pump_leg_invalid")
    try:
        UUID(str(request["execution_id"]))
    except (ValueError, TypeError, AttributeError):
        raise ValueError("devnet_pump_execution_id_invalid") from None
    key = request["idempotency_key"]
    if not isinstance(key, str) or not 16 <= len(key) <= 128:
        raise ValueError("devnet_pump_idempotency_key_invalid")
    from solders.pubkey import Pubkey
    for field in ("wallet", "market_address", "mint", "quote_mint"):
        value = request[field]
        if not isinstance(value, str) or not 32 <= len(value) <= 64:
            raise ValueError(f"devnet_pump_{field}_invalid")
        try:
            if str(Pubkey.from_string(value)) != value:
                raise ValueError()
        except Exception:
            raise ValueError(f"devnet_pump_{field}_invalid") from None
    if request["mint"] == request["quote_mint"]:
        raise ValueError("devnet_pump_mints_must_differ")
    for field in ("input_amount_raw", "minimum_output_raw"):
        value = request[field]
        if isinstance(value, bool) or not str(value).isdigit() or int(value) <= 0:
            raise ValueError(f"devnet_pump_{field}_invalid")
    evidence = request["request_evidence"]
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("devnet_pump_sensitive_request_evidence_rejected")
    if len(json.dumps(evidence, separators=(",", ":"), ensure_ascii=False).encode()) > 48 * 1024:
        raise ValueError("devnet_pump_request_evidence_too_large")
    return request


async def reserve_execution(conn, request: dict[str, Any]) -> dict[str, Any]:
    validate_request(request)
    execution_id = UUID(str(request["execution_id"]))
    await conn.execute(
        """INSERT INTO devnet_pump_executions
           (execution_id,idempotency_key,cluster,venue,leg,wallet,market_address,mint,
            quote_mint,input_amount_raw,minimum_output_raw,status,request_evidence)
           VALUES($1,$2,'devnet',$3,$4,$5,$6,$7,$8,$9,$10,'planned',$11::jsonb)
           ON CONFLICT(idempotency_key) DO NOTHING""",
        execution_id, request["idempotency_key"], request["venue"], request["leg"],
        request["wallet"], request["market_address"], request["mint"],
        request["quote_mint"], int(request["input_amount_raw"]),
        int(request["minimum_output_raw"]),
        json.dumps(request["request_evidence"], separators=(",", ":"), ensure_ascii=False),
    )
    row = await conn.fetchrow(
        """SELECT execution_id,cluster,venue,leg,wallet,market_address,mint,quote_mint,
                  input_amount_raw,minimum_output_raw,status,request_evidence
           FROM devnet_pump_executions WHERE idempotency_key=$1""",
        request["idempotency_key"],
    )
    if row is None:
        raise DevnetPumpJournalConflict("devnet_pump_reservation_missing")
    stored = row["request_evidence"]
    if isinstance(stored, str):
        stored = json.loads(stored)
    same = (
        row["execution_id"] == execution_id and row["cluster"] == "devnet"
        and row["venue"] == request["venue"] and row["leg"] == request["leg"]
        and row["wallet"] == request["wallet"]
        and row["market_address"] == request["market_address"]
        and row["mint"] == request["mint"] and row["quote_mint"] == request["quote_mint"]
        and int(row["input_amount_raw"]) == int(request["input_amount_raw"])
        and int(row["minimum_output_raw"]) == int(request["minimum_output_raw"])
        and stored == request["request_evidence"]
    )
    if not same:
        raise DevnetPumpJournalConflict("devnet_pump_idempotency_conflict")
    return {"execution_id": str(row["execution_id"]), "status": row["status"],
            "idempotent_replay": row["status"] != "planned"}


async def bind_unsigned_plan(conn, execution_id: UUID, unsigned_hash: str) -> None:
    if not _HASH_RE.fullmatch(unsigned_hash):
        raise ValueError("devnet_pump_unsigned_hash_invalid")
    row = await conn.fetchrow(
        """UPDATE devnet_pump_executions
           SET unsigned_transaction_sha256=COALESCE(unsigned_transaction_sha256,$2),
               updated_at=now()
           WHERE execution_id=$1 AND status='planned'
             AND (unsigned_transaction_sha256 IS NULL OR unsigned_transaction_sha256=$2)
           RETURNING unsigned_transaction_sha256""",
        execution_id, unsigned_hash,
    )
    if row is None or row["unsigned_transaction_sha256"] != unsigned_hash:
        raise DevnetPumpJournalConflict("devnet_pump_unsigned_plan_binding_conflict")


async def transition_execution(
    conn, execution_id: UUID, expected_status: str, next_status: str, *,
    signature: str | None = None, unsigned_hash: str | None = None,
    signed_hash: str | None = None, signed_transaction_b64: str | None = None,
    final_evidence: dict[str, Any] | None = None,
    failure_code: str | None = None,
) -> str:
    if next_status not in _ALLOWED_TRANSITIONS.get(expected_status, set()):
        raise ValueError("devnet_pump_transition_not_allowed")
    for value, code in ((unsigned_hash, "unsigned"), (signed_hash, "signed")):
        if value is not None and not _HASH_RE.fullmatch(value):
            raise ValueError(f"devnet_pump_{code}_hash_invalid")
    evidence = final_evidence or {}
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("devnet_pump_sensitive_final_evidence_rejected")
    if failure_code is not None and (
        not isinstance(failure_code, str) or not 1 <= len(failure_code) <= 96
        or not re.fullmatch(r"[a-z0-9_]+", failure_code)
    ):
        raise ValueError("devnet_pump_failure_code_invalid")
    async with conn.transaction():
        row = await conn.fetchrow(
            """SELECT status,signature,unsigned_transaction_sha256,signed_transaction_sha256,
                      signed_transaction_base64,final_evidence,failure_code FROM devnet_pump_executions
               WHERE execution_id=$1 FOR UPDATE""", execution_id,
        )
        if row is None:
            raise DevnetPumpJournalConflict("devnet_pump_execution_not_found")
        if row["status"] == next_status:
            stored = row["final_evidence"]
            if isinstance(stored, str):
                stored = json.loads(stored)
            if ((signature is not None and row["signature"] != signature)
                    or (unsigned_hash is not None and row["unsigned_transaction_sha256"] != unsigned_hash)
                    or (signed_hash is not None and row["signed_transaction_sha256"] != signed_hash)
                    or (signed_transaction_b64 is not None and row["signed_transaction_base64"] != signed_transaction_b64)
                    or (evidence and stored != evidence)
                    or (failure_code is not None and row["failure_code"] != failure_code)):
                raise DevnetPumpJournalConflict("devnet_pump_transition_idempotency_conflict")
            return next_status
        if row["status"] != expected_status:
            raise DevnetPumpJournalConflict("devnet_pump_status_conflict")
        await conn.execute(
            """UPDATE devnet_pump_executions SET status=$2,signature=COALESCE($3,signature),
                 unsigned_transaction_sha256=COALESCE($4,unsigned_transaction_sha256),
                 signed_transaction_sha256=COALESCE($5,signed_transaction_sha256),
                 signed_transaction_base64=COALESCE($6,signed_transaction_base64),
                 final_evidence=CASE WHEN $7::jsonb='{}'::jsonb THEN final_evidence ELSE $7::jsonb END,
                 failure_code=$8,updated_at=now(),
                 finalized_at=CASE WHEN $2='finalized' THEN now() ELSE finalized_at END,
                 reconciled_at=CASE WHEN $2='reconciled' THEN now() ELSE reconciled_at END
               WHERE execution_id=$1""",
            execution_id, next_status, signature, unsigned_hash, signed_hash, signed_transaction_b64,
            json.dumps(evidence, separators=(",", ":"), ensure_ascii=False), failure_code,
        )
    return next_status


async def append_execution_event(
    conn, execution_id: UUID, event_type: str, provider: str, payload: dict[str, Any],
    *, signature: str | None = None, slot: int | None = None,
) -> bool:
    if event_type not in _EVENT_TYPES or not isinstance(provider, str) or not 1 <= len(provider) <= 64:
        raise ValueError("devnet_pump_event_type_or_provider_invalid")
    if not isinstance(payload, dict) or contains_sensitive_key(payload):
        raise ValueError("devnet_pump_sensitive_event_payload_rejected")
    if len(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode()) > 48 * 1024:
        raise ValueError("devnet_pump_event_payload_too_large")
    if slot is not None and (isinstance(slot, bool) or not isinstance(slot, int) or slot <= 0):
        raise ValueError("devnet_pump_event_slot_invalid")
    identity = json.dumps(
        {"event_type": event_type, "provider": provider, "signature": signature,
         "slot": slot, "payload": payload},
        separators=(",", ":"), ensure_ascii=False, sort_keys=True,
    )
    digest = hashlib.sha256(identity.encode()).hexdigest()
    serialized = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    async with conn.transaction():
        await conn.execute(
            """INSERT INTO devnet_pump_execution_events
               (execution_id,event_hash,event_type,provider,signature,slot,payload)
               VALUES($1,$2,$3,$4,$5,$6,$7::jsonb) ON CONFLICT DO NOTHING""",
            execution_id, digest, event_type, provider, signature, slot, serialized,
        )
        row = await conn.fetchrow(
            """SELECT signature,slot,payload FROM devnet_pump_execution_events
               WHERE execution_id=$1 AND event_hash=$2""", execution_id, digest,
        )
        stored = row["payload"]
        if isinstance(stored, str):
            stored = json.loads(stored)
        if row["signature"] != signature or row["slot"] != slot or stored != payload:
            raise DevnetPumpJournalConflict("devnet_pump_event_idempotency_conflict")
    return True


async def load_execution(conn, execution_id: UUID) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        """SELECT execution_id,idempotency_key,cluster,venue,leg,wallet,market_address,
                  mint,quote_mint,input_amount_raw,minimum_output_raw,status,signature,
                  unsigned_transaction_sha256,signed_transaction_sha256,signed_transaction_base64,request_evidence,
                  final_evidence,failure_code FROM devnet_pump_executions
           WHERE execution_id=$1""", execution_id,
    )
    if row is None:
        return None
    result = dict(row)
    for key in ("request_evidence", "final_evidence"):
        if isinstance(result.get(key), str):
            result[key] = json.loads(result[key])
    result["execution_id"] = str(result["execution_id"])
    return result
