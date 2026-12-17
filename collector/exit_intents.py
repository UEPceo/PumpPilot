"""Durable PAPER exit intents (audit 2.2).

State machine: observed -> exit_pending -> submitted ->
filled_partial/filled -> reconciled (failed is terminal from
submitted/filled_partial after bounded attempts). A directive never
completes TP/SL; only a persisted fill advances filled_fraction.
Creation and advancement are idempotent so a lost response replays
instead of duplicating a sale, and open intents resume after restart.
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


async def create_exit_intent(conn, *, exit_intent_id, account_id, position_id,
                             mint, reason, requested_fraction,
                             idempotency_key) -> dict:
    row = await conn.fetchrow(
        """INSERT INTO paper_exit_intents
             (exit_intent_id,account_id,position_id,mint,reason,state,
              requested_fraction,idempotency_key)
           VALUES($1,$2,$3,$4,$5,'exit_pending',$6,$7)
           ON CONFLICT(idempotency_key) DO UPDATE SET updated_at=now()
           RETURNING *""",
        exit_intent_id, account_id, position_id, mint, reason,
        requested_fraction, idempotency_key)
    return dict(row)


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
