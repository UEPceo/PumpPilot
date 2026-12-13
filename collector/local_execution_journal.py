"""Durable idempotent journal for loopback Solana validator PAPER execution.

Only public intent/evidence, transaction hashes and signatures are persisted.
The ephemeral local validator payer and raw signed transaction are never stored.
"""
from __future__ import annotations
import hashlib
import json
import re
from typing import Any
from uuid import UUID
from .auth import contains_sensitive_key

_ALLOWED = {
    "planned": {"signed", "failed", "unknown"},
    "signed": {"simulated", "failed", "unknown"},
    "simulated": {"broadcast_attempted", "failed", "unknown"},
    "broadcast_attempted": {"broadcast", "finalized", "failed", "unknown"},
    "broadcast": {"finalized", "failed", "unknown"},
    "finalized": {"reconciled", "unknown"},
    "unknown": {"finalized", "failed", "reconciled"},
    "reconciled": set(), "failed": set(),
}
_HASH = re.compile(r"^[0-9a-f]{64}$")
_EVENTS = {
    "execution_reserved", "transaction_signed", "simulation_passed",
    "broadcast_attempted", "broadcast_accepted", "provider_finalized",
    "account_deltas_reconciled", "stateful_round_trip_reconciled",
    "execution_failed", "recovery_observed",
}
class LocalExecutionJournalConflict(RuntimeError):
    pass

def validate_request(request: dict[str, Any]) -> dict[str, Any]:
    required = {"execution_id","idempotency_key","cluster","payer","mint","quote_mint",
        "leg","input_amount_raw","minimum_output_raw","unsigned_transaction_sha256","request_evidence"}
    if not isinstance(request, dict) or set(request) != required:
        raise ValueError("paper_local_journal_request_shape_invalid")
    try: UUID(str(request["execution_id"]))
    except (ValueError,TypeError,AttributeError): raise ValueError("paper_local_journal_execution_id_invalid") from None
    if request["cluster"] != "localnet": raise ValueError("paper_local_journal_cluster_must_be_localnet")
    key=request["idempotency_key"]
    if not isinstance(key,str) or not 16 <= len(key) <= 128: raise ValueError("paper_local_journal_idempotency_key_invalid")
    for field in ("payer","mint","quote_mint"):
        value=request[field]
        if not isinstance(value,str) or not 32 <= len(value) <= 64: raise ValueError(f"paper_local_journal_{field}_invalid")
    if request["mint"] == request["quote_mint"]: raise ValueError("paper_local_journal_mints_must_differ")
    if request["leg"] not in {"buy","sell"}: raise ValueError("paper_local_journal_leg_invalid")
    for field in ("input_amount_raw","minimum_output_raw"):
        value=request[field]
        if isinstance(value,bool) or not str(value).isdigit() or int(value)<=0: raise ValueError(f"paper_local_journal_{field}_invalid")
    if not isinstance(request["unsigned_transaction_sha256"],str) or not _HASH.fullmatch(request["unsigned_transaction_sha256"]):
        raise ValueError("paper_local_journal_unsigned_hash_invalid")
    evidence=request["request_evidence"]
    if not isinstance(evidence,dict) or contains_sensitive_key(evidence):
        raise ValueError("paper_local_journal_sensitive_request_evidence_rejected")
    if len(json.dumps(evidence,separators=(",",":"),ensure_ascii=False).encode()) > 32768:
        raise ValueError("paper_local_journal_request_evidence_too_large")
    return request

def validate_transition(current: str, next_status: str) -> None:
    if next_status not in _ALLOWED.get(current,set()):
        raise ValueError("paper_local_journal_transition_not_allowed")

def validate_event(event_type: str, provider: str, payload: dict[str,Any]) -> None:
    if event_type not in _EVENTS: raise ValueError("paper_local_journal_event_type_invalid")
    if not isinstance(provider,str) or not 1 <= len(provider) <= 64: raise ValueError("paper_local_journal_provider_invalid")
    if not isinstance(payload,dict) or contains_sensitive_key(payload): raise ValueError("paper_local_journal_sensitive_event_rejected")
    if len(json.dumps(payload,separators=(",",":"),ensure_ascii=False).encode()) > 32768:
        raise ValueError("paper_local_journal_event_payload_too_large")

async def reserve_execution(conn, request: dict[str,Any]) -> dict[str,Any]:
    validate_request(request)
    eid=UUID(str(request["execution_id"]))
    await conn.execute("""INSERT INTO paper_local_executions
      (execution_id,idempotency_key,cluster,payer,mint,quote_mint,leg,input_amount_raw,
       minimum_output_raw,status,unsigned_transaction_sha256,request_evidence)
      VALUES($1,$2,'localnet',$3,$4,$5,$6,$7,$8,'planned',$9,$10::jsonb)
      ON CONFLICT(idempotency_key) DO NOTHING""",
      eid,request["idempotency_key"],request["payer"],request["mint"],request["quote_mint"],
      request["leg"],int(request["input_amount_raw"]),int(request["minimum_output_raw"]),
      request["unsigned_transaction_sha256"],json.dumps(request["request_evidence"],separators=(",",":"),sort_keys=True))
    row=await conn.fetchrow("""SELECT execution_id,cluster,payer,mint,quote_mint,leg,input_amount_raw,
      minimum_output_raw,status,unsigned_transaction_sha256,request_evidence
      FROM paper_local_executions WHERE idempotency_key=$1""",request["idempotency_key"])
    if row is None: raise LocalExecutionJournalConflict("paper_local_journal_reservation_missing")
    ev=row["request_evidence"]
    if isinstance(ev,str): ev=json.loads(ev)
    same=(row["execution_id"]==eid and row["cluster"]=="localnet" and row["payer"]==request["payer"]
      and row["mint"]==request["mint"] and row["quote_mint"]==request["quote_mint"]
      and row["leg"]==request["leg"] and int(row["input_amount_raw"])==int(request["input_amount_raw"])
      and int(row["minimum_output_raw"])==int(request["minimum_output_raw"])
      and row["unsigned_transaction_sha256"]==request["unsigned_transaction_sha256"] and ev==request["request_evidence"])
    if not same: raise LocalExecutionJournalConflict("paper_local_journal_idempotency_conflict")
    return {"execution_id":str(row["execution_id"]),"status":row["status"],
      "idempotent_replay":row["status"]!="planned"}

async def transition_execution(conn, execution_id: UUID, expected_status: str, next_status: str,
    *, signature: str|None=None, signed_hash: str|None=None,
    final_evidence: dict[str,Any]|None=None, failure_code: str|None=None) -> str:
    validate_transition(expected_status,next_status)
    if signed_hash is not None and not _HASH.fullmatch(signed_hash): raise ValueError("paper_local_journal_signed_hash_invalid")
    evidence=final_evidence or {}
    if not isinstance(evidence,dict) or contains_sensitive_key(evidence): raise ValueError("paper_local_journal_sensitive_final_evidence_rejected")
    if failure_code is not None and (not isinstance(failure_code,str) or not re.fullmatch(r"[a-z0-9_]{1,96}",failure_code)):
        raise ValueError("paper_local_journal_failure_code_invalid")
    async with conn.transaction():
        row=await conn.fetchrow("""SELECT status,signature,signed_transaction_sha256,final_evidence,failure_code
          FROM paper_local_executions WHERE execution_id=$1 FOR UPDATE""",execution_id)
        if row is None: raise LocalExecutionJournalConflict("paper_local_journal_execution_missing")
        current=row["status"]
        if current==next_status:
            stored=row["final_evidence"]
            if isinstance(stored,str): stored=json.loads(stored)
            if ((signature is not None and row["signature"]!=signature)
              or (signed_hash is not None and row["signed_transaction_sha256"]!=signed_hash)
              or (evidence and stored!=evidence) or (failure_code is not None and row["failure_code"]!=failure_code)):
                raise LocalExecutionJournalConflict("paper_local_journal_transition_conflict")
            return current
        if current!=expected_status: raise LocalExecutionJournalConflict("paper_local_journal_status_conflict")
        await conn.execute("""UPDATE paper_local_executions SET status=$2,signature=COALESCE($3,signature),
          signed_transaction_sha256=COALESCE($4,signed_transaction_sha256),
          final_evidence=CASE WHEN $5::jsonb='{}'::jsonb THEN final_evidence ELSE $5::jsonb END,
          failure_code=$6,updated_at=now(),finalized_at=CASE WHEN $2='finalized' THEN now() ELSE finalized_at END,
          reconciled_at=CASE WHEN $2='reconciled' THEN now() ELSE reconciled_at END WHERE execution_id=$1""",
          execution_id,next_status,signature,signed_hash,json.dumps(evidence,separators=(",",":"),sort_keys=True),failure_code)
    return next_status

async def append_event(conn, execution_id: UUID, event_type: str, provider: str,
    payload: dict[str,Any], *, signature: str|None=None, slot: int|None=None) -> bool:
    validate_event(event_type,provider,payload)
    if slot is not None and (isinstance(slot,bool) or not isinstance(slot,int) or slot<=0):
        raise ValueError("paper_local_journal_slot_invalid")
    identity=json.dumps({"event_type":event_type,"provider":provider,"signature":signature,
      "slot":slot,"payload":payload},separators=(",",":"),sort_keys=True,ensure_ascii=False)
    digest=hashlib.sha256(identity.encode()).hexdigest()
    serialized=json.dumps(payload,separators=(",",":"),sort_keys=True,ensure_ascii=False)
    async with conn.transaction():
        await conn.execute("""INSERT INTO paper_local_execution_events
          (execution_id,event_hash,event_type,provider,signature,slot,payload)
          VALUES($1,$2,$3,$4,$5,$6,$7::jsonb) ON CONFLICT(execution_id,event_hash) DO NOTHING""",
          execution_id,digest,event_type,provider,signature,slot,serialized)
        row=await conn.fetchrow("""SELECT signature,slot,payload FROM paper_local_execution_events
          WHERE execution_id=$1 AND event_hash=$2""",execution_id,digest)
        if row is None: raise LocalExecutionJournalConflict("paper_local_journal_event_missing")
        stored=row["payload"]
        if isinstance(stored,str): stored=json.loads(stored)
        if row["signature"]!=signature or row["slot"]!=slot or stored!=payload:
            raise LocalExecutionJournalConflict("paper_local_journal_event_conflict")
    return True


async def abandon_prebroadcast_execution(conn, execution_id: UUID, expected_status: str,
    reason: str = "recovery_prebroadcast_abandoned") -> str:
    """Close a journal attempt only when it is proven no send was attempted."""
    if expected_status not in {"planned", "signed", "simulated"}:
        raise ValueError("paper_local_journal_prebroadcast_state_required")
    async with conn.transaction():
        status = await transition_execution(conn, execution_id, expected_status, "failed",
            failure_code=reason)
        await append_event(conn, execution_id, "execution_failed", "localnet",
            {"reason": reason, "broadcast_attempted": False})
    return status


async def load_recoverable_executions(conn, limit: int=100) -> list[dict[str,Any]]:
    if isinstance(limit,bool) or not isinstance(limit,int) or not 1<=limit<=1000:
        raise ValueError("paper_local_journal_recovery_limit_invalid")
    rows=await conn.fetch("""SELECT execution_id,idempotency_key,payer,mint,quote_mint,leg,
      input_amount_raw,minimum_output_raw,status,signature,unsigned_transaction_sha256,
      signed_transaction_sha256,updated_at FROM paper_local_executions
      WHERE status IN ('planned','signed','simulated','broadcast_attempted','broadcast','finalized','unknown')
      ORDER BY updated_at ASC LIMIT $1""",limit)
    result = []
    for row in rows:
        item = dict(row)
        item["recovery_action"] = (
            "safe_to_abandon_without_rpc" if item["status"] in {"planned", "signed", "simulated"}
            else "query_signature_status_only"
        )
        result.append(item)
    return result
