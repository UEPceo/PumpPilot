"""Durable PAPER exit intents (audit 2.2).

State machine: observed -> exit_pending -> submitted ->
filled_partial/filled -> reconciled (failed is terminal from
submitted/filled_partial after bounded attempts). A directive never
completes TP/SL; only a persisted fill advances filled_fraction.
Creation and advancement are idempotent so a lost response replays
instead of duplicating a sale, and open intents resume after restart.

Decision->intent latency (2026-12-23, batch 4, migration 146): when
the caller supplies the decision timestamp, the elapsed time to
intent creation is persisted with the intent and aggregated
stratified by exit reason. Telemetry never blocks an exit: an
absent/implausible decision timestamp stores NULLs, counted as
missing in aggregation rather than as zero.
"""
from __future__ import annotations

from decimal import Decimal

STATES = (
    "observed", "exit_pending", "submitted",
    "filled_partial", "filled", "reconciled", "failed",
)
_TRANSITIONS = {
    "observed": {"exit_pending", "failed"},
    "exit_pending": {"submitted", "failed"},
    "submitted": {"filled_partial", "filled", "failed"},
    "filled_partial": {"submitted", "filled", "failed"},
    "filled": {"reconciled"},
    "reconciled": set(),
    "failed": set(),
}
MAX_ATTEMPTS = 5


class ExitIntentError(ValueError):
    pass


def validate_transition(current: str, target: str) -> None:
    if current not in _TRANSITIONS or target not in _TRANSITIONS.get(current, set()):
        raise ExitIntentError(f"exit_intent_transition_invalid:{current}->{target}")


def next_state_after_fill(requested: Decimal, filled: Decimal) -> str:
    if filled <= 0:
        return "submitted"
    if filled < requested:
        return "filled_partial"
    return "filled"


MAX_DECISION_TO_INTENT_MS = 7 * 24 * 60 * 60 * 1000


def _validated_decision_latency(decision_observed_at_ms,
                                decision_to_intent_ms):
    """(observed, elapsed) pair or (None, None); never raises.

    Both values must be present, integral and in range; anything
    else is telemetry loss, not a reason to trap a position.
    """
    if (isinstance(decision_observed_at_ms, bool)
            or not isinstance(decision_observed_at_ms, int)
            or decision_observed_at_ms <= 0
            or isinstance(decision_to_intent_ms, bool)
            or not isinstance(decision_to_intent_ms, int)
            or not 0 <= decision_to_intent_ms <= MAX_DECISION_TO_INTENT_MS):
        return None, None
    return decision_observed_at_ms, decision_to_intent_ms


async def create_exit_intent(conn, *, exit_intent_id, account_id, position_id,
                             mint, reason, requested_fraction,
                             idempotency_key, decision_observed_at_ms=None,
                             decision_to_intent_ms=None) -> dict:
    decision_observed_at_ms, decision_to_intent_ms = _validated_decision_latency(
        decision_observed_at_ms, decision_to_intent_ms)
    row = await conn.fetchrow(
        """INSERT INTO paper_exit_intents
             (exit_intent_id,account_id,position_id,mint,reason,state,
              requested_fraction,idempotency_key,
              decision_observed_at_ms,decision_to_intent_ms)
           VALUES($1,$2,$3,$4,$5,'exit_pending',$6,$7,$8,$9)
           ON CONFLICT(idempotency_key) DO UPDATE SET updated_at=now()
           RETURNING *""",
        exit_intent_id, account_id, position_id, mint, reason,
        requested_fraction, idempotency_key,
        decision_observed_at_ms, decision_to_intent_ms)
    if (str(row["account_id"]) != str(account_id)
            or row["position_id"] != position_id
            or Decimal(str(row["requested_fraction"])) != Decimal(str(requested_fraction))):
        raise ExitIntentError("exit_intent_idempotency_conflict")
    # First writer wins for latency: a replay carrying a different
    # decision timestamp for the same intent is a conflict, while a
    # legacy row without latency simply stays missing.
    stored_observed = row.get("decision_observed_at_ms") \
        if isinstance(row, dict) else row["decision_observed_at_ms"]
    if (stored_observed is not None and decision_observed_at_ms is not None
            and int(stored_observed) != decision_observed_at_ms):
        raise ExitIntentError("exit_intent_idempotency_conflict")
    return dict(row)


async def advance_intent_on_fill(conn, *, account_id, position_id, mint,
                                 idempotency_key, reason, close_fraction,
                                 position_closed) -> dict:
    """Advance (creating if absent) the intent for a persisted fill.

    Runs inside record_exit's transaction: the fill and the intent
    transition commit or roll back together, so a crash cannot leave
    a sale without its intent advanced or vice versa. Matching is by
    close idempotency key first, then the oldest open directive
    intent for the position with the same requested fraction.
    """
    close_fraction = Decimal(str(close_fraction))
    row = await conn.fetchrow(
        "SELECT * FROM paper_exit_intents WHERE idempotency_key=$1 FOR UPDATE",
        idempotency_key)
    if row is None:
        row = await conn.fetchrow(
            """SELECT * FROM paper_exit_intents
               WHERE account_id=$1 AND position_id=$2
                 AND state IN ('observed','exit_pending','submitted','filled_partial')
                 AND requested_fraction=$3
               ORDER BY created_at LIMIT 1 FOR UPDATE""",
            account_id, position_id, close_fraction)
    if row is None:
        row = await conn.fetchrow(
            """INSERT INTO paper_exit_intents
                 (exit_intent_id,account_id,position_id,mint,reason,state,
                  requested_fraction,idempotency_key)
               VALUES($1,$2,$3,$4,$5,'exit_pending',$6,$7)
               ON CONFLICT(idempotency_key) DO UPDATE SET updated_at=now()
               RETURNING *""",
            f"fill:{idempotency_key}"[:160], account_id, position_id, mint,
            reason or "unknown", close_fraction, idempotency_key)
    if row["state"] in ("reconciled", "failed"):
        return dict(row)
    requested = Decimal(str(row["requested_fraction"]))
    filled = requested if (position_closed or close_fraction >= requested) \
        else Decimal(str(row["filled_fraction"])) + close_fraction
    filled = min(filled, requested)
    target = "reconciled" if filled >= requested else "filled_partial"
    updated = await conn.fetchrow(
        """UPDATE paper_exit_intents
           SET state=$2, filled_fraction=$3, attempts=attempts+1,
               last_error=NULL, updated_at=now()
           WHERE exit_intent_id=$1 RETURNING *""",
        row["exit_intent_id"], target, filled)
    return dict(updated)


async def advance_exit_intent(conn, *, exit_intent_id, target,
                              filled_fraction=None, error=None) -> dict:
    async with conn.transaction():
        row = await conn.fetchrow(
            "SELECT * FROM paper_exit_intents WHERE exit_intent_id=$1 FOR UPDATE",
            exit_intent_id)
        if row is None:
            raise ExitIntentError("exit_intent_missing")
        current = row["state"]
        if current == target:
            return dict(row)  # idempotent replay
        validate_transition(current, target)
        attempts = int(row["attempts"]) + (1 if target == "submitted" else 0)
        if target == "submitted" and attempts > MAX_ATTEMPTS:
            target = "failed"
            error = error or "exit_intent_attempts_exhausted"
        filled = filled_fraction if filled_fraction is not None else row["filled_fraction"]
        if filled < row["filled_fraction"]:
            raise ExitIntentError("exit_intent_filled_fraction_regressed")
        updated = await conn.fetchrow(
            """UPDATE paper_exit_intents
               SET state=$2, filled_fraction=$3, attempts=$4,
                   last_error=$5, updated_at=now()
               WHERE exit_intent_id=$1 RETURNING *""",
            exit_intent_id, target, filled, attempts, error)
        return dict(updated)


async def open_exit_intents(conn, account_id) -> list[dict]:
    rows = await conn.fetch(
        """SELECT * FROM paper_exit_intents
           WHERE account_id=$1 AND state NOT IN ('reconciled','failed')
           ORDER BY created_at""",
        account_id)
    return [dict(r) for r in rows]
