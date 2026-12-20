"""Append-only execution journal for Mainnet LIVE swaps.

The journal is intentionally separate from PAPER fills, from the Devnet
journal and from localnet state. It stores public transaction evidence only;
never credentials or private key material. Every execution is reserved by
``idempotency_key`` before anything is signed, so a retry replays the same
execution instead of creating a second one.

Dynamic risk accounting also lives here: open positions are reconciled BUYs
with no reconciled SELL closing them, and the daily realized P&L sums closed
round trips (sell output minus buy input minus both network fees, all in
lamports). The runner enforces ``max_open_positions`` and
``max_daily_loss_sol`` against these queries before signing.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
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
    "unknown": {"finalized", "failed"},
}
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


class LiveExecutionJournalConflict(RuntimeError):
    pass


def validate_execution_request(request: dict[str, Any]) -> dict[str, Any]:
    required = {
        "execution_id", "idempotency_key", "account_id", "cluster", "wallet",
        "venue", "leg", "pool", "input_mint", "output_mint",
        "input_amount_raw", "minimum_output_raw", "request_evidence",
    }
    if not isinstance(request, dict):
        raise ValueError("live_execution_request_shape_invalid")
    keys = set(request)
    if keys != required and keys != required | {"closes_execution_id"}:
        raise ValueError("live_execution_request_shape_invalid")
    if request["cluster"] != "mainnet-beta":
        raise ValueError("live_execution_cluster_must_be_mainnet")
    try:
        UUID(str(request["execution_id"]))
        UUID(str(request["account_id"]))
    except (ValueError, TypeError, AttributeError):
        raise ValueError("live_execution_id_invalid") from None
    key = request["idempotency_key"]
    if not isinstance(key, str) or not 16 <= len(key) <= 128:
        raise ValueError("live_execution_idempotency_key_invalid")
    if request["venue"] not in {"jupiter", "pump", "pumpswap"}:
        raise ValueError("live_execution_venue_invalid")
    if request["leg"] not in {"buy", "sell"}:
        raise ValueError("live_execution_leg_invalid")
    closes = request.get("closes_execution_id")
    if request["leg"] == "sell":
        if closes is None:
            raise ValueError("live_execution_sell_requires_closes_execution_id")
        try:
            UUID(str(closes))
        except (ValueError, TypeError, AttributeError):
            raise ValueError("live_execution_closes_execution_id_invalid") from None
        if str(closes) == str(request["execution_id"]):
            raise ValueError("live_execution_sell_cannot_close_itself")
    elif closes is not None:
        raise ValueError("live_execution_buy_must_not_close_an_execution")
    for field in ("wallet", "pool", "input_mint", "output_mint"):
        value = request[field]
        if not isinstance(value, str) or not 32 <= len(value) <= 64:
            raise ValueError(f"live_execution_{field}_invalid")
    if request["input_mint"] == request["output_mint"]:
        raise ValueError("live_execution_mints_must_differ")
    for field in ("input_amount_raw", "minimum_output_raw"):
        value = request[field]
        if isinstance(value, bool) or not str(value).isdigit() or int(value) <= 0:
            raise ValueError(f"live_execution_{field}_invalid")
    evidence = request["request_evidence"]
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("live_execution_sensitive_request_evidence_rejected")
    if len(json.dumps(evidence, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > 48 * 1024:
        raise ValueError("live_execution_request_evidence_too_large")
    return request


def validate_status_transition(current: str, next_status: str) -> None:
    if next_status not in _ALLOWED_TRANSITIONS.get(current, set()):
        raise ValueError("live_execution_status_transition_not_allowed")


def validate_event(event_type: str, provider: str, payload: dict[str, Any]) -> None:
    allowed = {
        "plan_reserved", "gate_passed", "gate_denied", "turnkey_signed",
        "dual_simulation_passed", "broadcast_accepted", "provider_finalized",
        "balances_reconciled", "execution_failed", "recovery_observed",
    }
    if event_type not in allowed:
        raise ValueError("live_execution_event_type_not_allowed")
    if not isinstance(provider, str) or not 1 <= len(provider) <= 64:
        raise ValueError("live_execution_event_provider_invalid")
    if not isinstance(payload, dict) or contains_sensitive_key(payload):
        raise ValueError("live_execution_sensitive_event_payload_rejected")
    if len(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > 48 * 1024:
        raise ValueError("live_execution_event_payload_too_large")


async def reserve_execution(conn, request: dict[str, Any]) -> dict[str, Any]:
    """Insert once; idempotent retries must match the original execution request."""
    validate_execution_request(request)
    execution_id = UUID(str(request["execution_id"]))
    account_id = UUID(str(request["account_id"]))
    closes = request.get("closes_execution_id")
    closes_uuid = UUID(str(closes)) if closes is not None else None
    inserted_id = await conn.fetchval(
        """INSERT INTO live_executions
           (execution_id,idempotency_key,account_id,cluster,wallet,venue,leg,pool,
            input_mint,output_mint,input_amount_raw,minimum_output_raw,
            closes_execution_id,status,request_evidence)
           VALUES($1,$2,$3,'mainnet-beta',$4,$5,$6,$7,$8,$9,$10,$11,$12,'planned',$13::jsonb)
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING execution_id""",
        execution_id, request["idempotency_key"], account_id, request["wallet"],
        request["venue"], request["leg"], request["pool"],
        request["input_mint"], request["output_mint"], int(request["input_amount_raw"]),
        int(request["minimum_output_raw"]), closes_uuid,
        json.dumps(request["request_evidence"], separators=(",", ":"), ensure_ascii=False),
    )
    # RETURNING yields the id only when this call inserted the row; on
    # conflict it yields nothing, so a retry is a replay even while the
    # execution is still 'planned'. (Deriving replay from the status is
    # wrong: a fresh reservation is 'planned' too.)
    replayed = inserted_id is None
    row = await conn.fetchrow(
        """SELECT execution_id,idempotency_key,account_id,cluster,wallet,venue,leg,pool,
                  input_mint,output_mint,input_amount_raw,minimum_output_raw,
                  closes_execution_id,status,request_evidence
           FROM live_executions WHERE idempotency_key=$1""",
        request["idempotency_key"],
    )
    if row is None:
        raise LiveExecutionJournalConflict("live_execution_reservation_missing")
    stored_evidence = row["request_evidence"]
    if isinstance(stored_evidence, str):
        stored_evidence = json.loads(stored_evidence)
    stored_closes = row["closes_execution_id"]
    same = (
        row["execution_id"] == execution_id
        and str(row["account_id"]) == str(account_id)
        and row["cluster"] == "mainnet-beta"
        and row["wallet"] == request["wallet"]
        and row["venue"] == request["venue"]
        and row["leg"] == request["leg"]
        and row["pool"] == request["pool"]
        and row["input_mint"] == request["input_mint"]
        and row["output_mint"] == request["output_mint"]
        and int(row["input_amount_raw"]) == int(request["input_amount_raw"])
        and int(row["minimum_output_raw"]) == int(request["minimum_output_raw"])
        and (str(stored_closes) if stored_closes is not None else None)
        == (str(closes_uuid) if closes_uuid is not None else None)
        and stored_evidence == request["request_evidence"]
    )
    if not same:
        raise LiveExecutionJournalConflict("live_execution_idempotency_conflict")
    return {
        "execution_id": str(row["execution_id"]),
        "status": row["status"],
        "idempotent_replay": replayed,
    }


async def bind_execution_expiry(
    conn, execution_id: UUID, last_valid_block_height: int,
    recent_blockhash: str, unsigned_transaction_sha256: str,
) -> int:
    """Bind expiry, recent blockhash and unsigned message hash before signing.

    All three values are write-once and must describe the same unsigned
    transaction. A resumed execution may repeat the exact tuple, never replace
    any member. Legacy signed rows missing the tuple remain unresolved.
    """
    if (isinstance(last_valid_block_height, bool)
            or not isinstance(last_valid_block_height, int)
            or last_valid_block_height <= 0):
        raise ValueError("live_execution_last_valid_block_height_invalid")
    if (not isinstance(recent_blockhash, str)
            or not 32 <= len(recent_blockhash) <= 44):
        raise ValueError("live_execution_recent_blockhash_invalid")
    if (not isinstance(unsigned_transaction_sha256, str)
            or len(unsigned_transaction_sha256) != 64
            or any(ch not in "0123456789abcdef" for ch in unsigned_transaction_sha256)):
        raise ValueError("live_execution_unsigned_hash_invalid")
    async with conn.transaction():
        row = await conn.fetchrow(
            """SELECT status,last_valid_block_height,recent_blockhash,
                      unsigned_transaction_sha256
               FROM live_executions WHERE execution_id=$1 FOR UPDATE""",
            execution_id,
        )
        if row is None:
            raise LiveExecutionJournalConflict("live_execution_not_found")
        existing = (
            row["last_valid_block_height"], row["recent_blockhash"],
            row["unsigned_transaction_sha256"],
        )
        requested = (last_valid_block_height, recent_blockhash,
                     unsigned_transaction_sha256)
        if any(value is not None and value != wanted
               for value, wanted in zip(existing, requested)):
            raise LiveExecutionJournalConflict("live_execution_transaction_binding_conflict")
        if all(value is not None for value in existing):
            return last_valid_block_height
        if any(value is not None for value in existing):
            raise LiveExecutionJournalConflict("live_execution_partial_transaction_binding")
        if row["status"] != "planned":
            raise LiveExecutionJournalConflict("live_execution_binding_too_late")
        await conn.execute(
            """UPDATE live_executions
               SET last_valid_block_height=$2,recent_blockhash=$3,
                   unsigned_transaction_sha256=$4,updated_at=now()
               WHERE execution_id=$1
                 AND last_valid_block_height IS NULL
                 AND recent_blockhash IS NULL
                 AND unsigned_transaction_sha256 IS NULL""",
            execution_id, last_valid_block_height, recent_blockhash,
            unsigned_transaction_sha256,
        )
    return last_valid_block_height


async def transition_execution(
    conn, execution_id: UUID, expected_status: str, next_status: str,
    *, signature: str | None = None, unsigned_hash: str | None = None,
    signed_hash: str | None = None, final_evidence: dict[str, Any] | None = None,
    failure_code: str | None = None,
) -> str:
    validate_status_transition(expected_status, next_status)
    if unsigned_hash is not None and not _HASH_RE.fullmatch(unsigned_hash):
        raise ValueError("live_execution_unsigned_hash_invalid")
    if signed_hash is not None and not _HASH_RE.fullmatch(signed_hash):
        raise ValueError("live_execution_signed_hash_invalid")
    evidence = final_evidence or {}
    if not isinstance(evidence, dict) or contains_sensitive_key(evidence):
        raise ValueError("live_execution_sensitive_final_evidence_rejected")
    if failure_code is not None and (
        not isinstance(failure_code, str) or not 1 <= len(failure_code) <= 96
        or not re.fullmatch(r"[a-z0-9_]+", failure_code)
    ):
        raise ValueError("live_execution_failure_code_invalid")
    async with conn.transaction():
        row = await conn.fetchrow(
            """SELECT status,signature,unsigned_transaction_sha256,signed_transaction_sha256,
                      final_evidence,failure_code
               FROM live_executions WHERE execution_id=$1 FOR UPDATE""",
            execution_id,
        )
        if row is None:
            raise LiveExecutionJournalConflict("live_execution_not_found")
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
                raise LiveExecutionJournalConflict("live_execution_transition_idempotency_conflict")
            return current
        if current != expected_status:
            raise LiveExecutionJournalConflict("live_execution_status_conflict")
        validate_status_transition(current, next_status)
        await conn.execute(
            """UPDATE live_executions SET status=$2,signature=COALESCE($3,signature),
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
        raise ValueError("live_execution_event_slot_invalid")
    serialized = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    identity = json.dumps(
        {"event_type": event_type, "provider": provider, "signature": signature,
         "slot": slot, "payload": payload},
        separators=(",", ":"), ensure_ascii=False, sort_keys=True,
    )
    event_hash = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    async with conn.transaction():
        await conn.execute(
            """INSERT INTO live_execution_events
               (execution_id,event_hash,event_type,provider,signature,slot,payload)
               VALUES($1,$2,$3,$4,$5,$6,$7::jsonb)
               ON CONFLICT (execution_id,event_hash) DO NOTHING""",
            execution_id, event_hash, event_type, provider, signature, slot, serialized,
        )
        row = await conn.fetchrow(
            """SELECT signature,slot,payload FROM live_execution_events
               WHERE execution_id=$1 AND event_hash=$2""",
            execution_id, event_hash,
        )
        if row is None:
            raise LiveExecutionJournalConflict("live_execution_event_append_missing")
        stored_payload = row["payload"]
        if isinstance(stored_payload, str):
            stored_payload = json.loads(stored_payload)
        if row["signature"] != signature or row["slot"] != slot or stored_payload != payload:
            raise LiveExecutionJournalConflict("live_execution_event_idempotency_conflict")
        return True


async def load_execution(conn, execution_id: UUID) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        """SELECT execution_id,idempotency_key,account_id,cluster,wallet,venue,leg,pool,
                  input_mint,output_mint,input_amount_raw,minimum_output_raw,
                  closes_execution_id,status,signature,last_valid_block_height,
                  recent_blockhash,unsigned_transaction_sha256,signed_transaction_sha256,
                  request_evidence,final_evidence,failure_code
           FROM live_executions WHERE execution_id=$1""",
        execution_id,
    )
    if row is None:
        return None
    result = dict(row)
    for key in ("request_evidence", "final_evidence"):
        if isinstance(result.get(key), str):
            result[key] = json.loads(result[key])
    result["execution_id"] = str(result["execution_id"])
    result["account_id"] = str(result["account_id"])
    if result.get("closes_execution_id") is not None:
        result["closes_execution_id"] = str(result["closes_execution_id"])
    result["input_amount_raw"] = str(result["input_amount_raw"])
    result["minimum_output_raw"] = str(result["minimum_output_raw"])
    return result


async def count_live_open_positions(conn, account_id: str) -> int:
    """Reconciled BUYs with no reconciled SELL closing them."""
    value = await conn.fetchval(
        """SELECT COUNT(*) FROM live_executions AS buy
           WHERE buy.account_id=$1 AND buy.leg='buy' AND buy.status='reconciled'
             AND NOT EXISTS (
               SELECT 1 FROM live_executions AS sell
               WHERE sell.closes_execution_id=buy.execution_id
                 AND sell.leg='sell' AND sell.status='reconciled'
             )""",
        account_id,
    )
    return int(value or 0)


async def live_daily_realized_pnl_lamports(
    conn, account_id: str, *, day_start: datetime,
) -> int:
    """Cash-adjusted daily result; refuse to score an incomplete attempt ledger.

    Closed swap-side PnL is sell output minus buy input. All landed BUY/SELL
    attempts in the day (including failed transactions) then contribute their
    network fee, observed Jito tip and rent deposit less actual rent refund.
    Priority fee is an attribution inside meta.fee and is not added twice.
    """
    unresolved = await conn.fetchval(
        """SELECT EXISTS(
             SELECT 1 FROM live_executions
             WHERE account_id=$1 AND status IN ('unknown','broadcast','finalized')
           )""",
        account_id,
    )
    if unresolved:
        raise LiveExecutionJournalConflict("live_attempt_outcome_unresolved")

    incomplete = await conn.fetchval(
        """SELECT EXISTS(
             SELECT 1 FROM live_executions
             WHERE account_id=$1 AND signature IS NOT NULL
               AND (
                 status='reconciled'
                 OR (status='failed' AND final_evidence->>'attempt_status'
                     IN ('confirmed_success','confirmed_failure'))
               )
               AND (
                 final_evidence->>'network_fee_lamports' IS NULL
                 OR final_evidence->>'priority_fee_lamports' IS NULL
                 OR final_evidence->>'jito_tip_paid_lamports' IS NULL
                 OR final_evidence->>'rent_deposit_lamports' IS NULL
                 OR final_evidence->>'rent_refund_lamports' IS NULL
                 OR final_evidence->>'all_in_cost_complete' IS DISTINCT FROM 'true'
               )
           )""",
        account_id,
    )
    if incomplete:
        raise LiveExecutionJournalConflict("live_attempt_costs_incomplete")

    missing_swap_delta = await conn.fetchval(
        """SELECT EXISTS(
             SELECT 1 FROM live_executions AS sell
             JOIN live_executions AS buy ON buy.execution_id=sell.closes_execution_id
             WHERE sell.account_id=$1 AND sell.leg='sell' AND sell.status='reconciled'
               AND sell.reconciled_at >= $2
               AND (
                 sell.final_evidence->>'actual_output_amount_raw' IS NULL
                 OR buy.final_evidence->>'input_amount_raw' IS NULL
               )
           )""",
        account_id, day_start,
    )
    if missing_swap_delta:
        raise LiveExecutionJournalConflict("live_swap_pnl_evidence_incomplete")

    gross = await conn.fetchval(
        """SELECT COALESCE(SUM(
             (sell.final_evidence->>'actual_output_amount_raw')::numeric
             - (buy.final_evidence->>'input_amount_raw')::numeric
           ), 0)
           FROM live_executions AS sell
           JOIN live_executions AS buy ON buy.execution_id=sell.closes_execution_id
           WHERE sell.account_id=$1 AND sell.leg='sell' AND sell.status='reconciled'
             AND sell.reconciled_at >= $2""",
        account_id, day_start,
    )
    attempt_cash_costs = await conn.fetchval(
        """WITH closed_trade_executions AS (
             SELECT buy.execution_id
             FROM live_executions AS sell
             JOIN live_executions AS buy ON buy.execution_id=sell.closes_execution_id
             WHERE sell.account_id=$1 AND sell.leg='sell' AND sell.status='reconciled'
               AND sell.reconciled_at >= $2
             UNION
             SELECT sell.execution_id
             FROM live_executions AS sell
             JOIN live_executions AS buy ON buy.execution_id=sell.closes_execution_id
             WHERE sell.account_id=$1 AND sell.leg='sell' AND sell.status='reconciled'
               AND sell.reconciled_at >= $2
           )
           SELECT COALESCE(SUM(
             (execution.final_evidence->>'network_fee_lamports')::numeric
             + (execution.final_evidence->>'jito_tip_paid_lamports')::numeric
             + (execution.final_evidence->>'rent_deposit_lamports')::numeric
             - (execution.final_evidence->>'rent_refund_lamports')::numeric
           ), 0)
           FROM live_executions AS execution
           WHERE execution.account_id=$1
             AND execution.signature IS NOT NULL
             AND (
               execution.created_at >= $2
               OR execution.execution_id IN (SELECT execution_id FROM closed_trade_executions)
             )
             AND (
               execution.status='reconciled'
               OR (execution.status='failed' AND execution.final_evidence->>'attempt_status'
                   IN ('confirmed_success','confirmed_failure'))
             )""",
        account_id, day_start,
    )
    return int(gross or 0) - int(attempt_cash_costs or 0)


async def is_buy_closed(conn, buy_execution_id: str) -> bool:
    """True when a reconciled SELL already closes this BUY."""
    value = await conn.fetchval(
        """SELECT EXISTS(SELECT 1 FROM live_executions
           WHERE closes_execution_id=$1 AND leg='sell' AND status='reconciled')""",
        buy_execution_id,
    )
    return bool(value)


async def load_open_buy_for_sell(conn, *, buy_execution_id: str, account_id: str) -> dict[str, Any] | None:
    """The reconciled BUY a SELL must close, with its exact filled quantity."""
    row = await conn.fetchrow(
        """SELECT execution_id,account_id,status,input_amount_raw,final_evidence
           FROM live_executions
           WHERE execution_id=$1 AND account_id=$2 AND leg='buy'""",
        buy_execution_id, account_id,
    )
    if row is None:
        return None
    result = dict(row)
    evidence = result.get("final_evidence")
    if isinstance(evidence, str):
        result["final_evidence"] = json.loads(evidence)
    result["execution_id"] = str(result["execution_id"])
    result["account_id"] = str(result["account_id"])
    return result
