"""Global LIVE kill switch (audit §6 F1).

The kill switch is a single global row (``live_kill_switch``, migration
066), engaged by default. Nothing can execute on Mainnet while it is
engaged: the gate in ``collector/live_gates.py`` denies, and the executor
re-reads the gate immediately before signing and before broadcast, so
engaging mid-flight aborts the run.

This module is the only operator path for the switch. Every mutation
requires an operator name and a reason and writes an append-only row to
``live_kill_switch_events`` in the same transaction. Engaging also disarms
every armed account in the same transaction, with one ``live_arming_events``
row per account (migration 065), so the arming audit stays the single
source for arming state; releasing the switch does not re-arm anything.

The audited arming path itself is ``collector/live_arm.py`` (audit §6 F2):
arming refuses while the switch is engaged only through the gate — the
arming CLI does not read the switch, because arming alone enables no
execution and the gate is the enforcement point. Nothing here weakens the
PAPER gates.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg

ACTIONS = ("engage", "release")


def _require_text(value: str | None, *, min_len: int, max_len: int, code: str) -> str:
    if (
        not isinstance(value, str)
        or any(ch in value for ch in "\n\r")
        or not min_len <= len(value) <= max_len
    ):
        raise ValueError(code)
    return value


def validate_operator_reason(operator: str | None, reason: str | None) -> None:
    """Operator/reason bounds shared with the arming path (live_arm.py)."""
    _require_text(
        operator, min_len=3, max_len=80, code="live_kill_switch_operator_required"
    )
    _require_text(
        reason, min_len=8, max_len=160, code="live_kill_switch_reason_required"
    )


def decide_kill_switch(action: str, *, engaged: bool) -> str:
    """Return the action taken, or ``already_<action>`` for a no-op.

    Any other action fails closed with a ValueError.
    """
    if action not in ACTIONS:
        raise ValueError("live_kill_switch_action_required")
    if action == "engage":
        return "already_engaged" if engaged else "engaged"
    return "already_released" if not engaged else "released"


def _payload(
    *,
    status: str,
    engaged: bool,
    reason: str | None,
    engaged_by: str | None,
    engaged_at: datetime | None,
    released_by: str | None,
    released_at: datetime | None,
    disarmed_accounts: list[uuid.UUID] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "engaged": engaged,
        "reason": reason,
        "engaged_by": engaged_by,
        "engaged_at": engaged_at.isoformat() if engaged_at is not None else None,
        "released_by": released_by,
        "released_at": released_at.isoformat() if released_at is not None else None,
        "disarmed_accounts": [str(a) for a in (disarmed_accounts or [])],
    }


def _row_payload(status: str, row: Any, disarmed_accounts=None) -> dict[str, Any]:
    return _payload(
        status=status,
        engaged=bool(row["engaged"]),
        reason=row["reason"],
        engaged_by=row["engaged_by"],
        engaged_at=row["engaged_at"],
        released_by=row["released_by"],
        released_at=row["released_at"],
        disarmed_accounts=disarmed_accounts,
    )


async def _lock_switch_row(conn) -> Any:
    row = await conn.fetchrow(
        """SELECT engaged,reason,engaged_by,engaged_at,released_by,released_at
           FROM live_kill_switch WHERE switch_id=1 FOR UPDATE"""
    )
    if row is None:
        # Migration 066 not applied: fail closed, never assume a state.
        raise ValueError("live_kill_switch_missing")
    return row


async def kill_switch_status(pool: asyncpg.Pool) -> dict[str, Any]:
    """Read the current switch state. Raises if the row is missing."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT engaged,reason,engaged_by,engaged_at,released_by,released_at
               FROM live_kill_switch WHERE switch_id=1"""
        )
    if row is None:
        raise ValueError("live_kill_switch_missing")
    return _row_payload("status", row)


async def engage_kill_switch(
    pool: asyncpg.Pool, *, operator: str, reason: str
) -> dict[str, Any]:
    """Engage the kill switch and disarm every armed account, atomically."""
    validate_operator_reason(operator, reason)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await _lock_switch_row(conn)
            decision = decide_kill_switch("engage", engaged=bool(row["engaged"]))
            # Always sweep armed accounts even if already engaged
            # (2026-12-22): arming does not read the switch, so an
            # account armed after the first engage must still be
            # disarmed by a repeated engage.
            armed_rows = await conn.fetch(
                "SELECT account_id FROM live_execution_controls "
                "WHERE mode='armed' FOR UPDATE"
            )
            disarmed: list[uuid.UUID] = []
            for armed_row in armed_rows:
                account_id = armed_row["account_id"]
                # Mirror the arming CLI's disarm write (live_arm.py): clear
                # every arming field so the migration 065 CHECK constraints
                # hold, and record the disarm in the arming audit.
                await conn.execute(
                    """UPDATE live_execution_controls SET
                         mode='disabled',cluster=NULL,
                         max_trade_sol=0,max_daily_loss_sol=0,
                         max_open_positions=0,require_wallet_confirmation=TRUE,
                         armed_by_user=FALSE,armed_at=NULL,
                         armed_by=NULL,armed_reason=NULL,capital_sol=NULL,
                         updated_at=now()
                       WHERE account_id=$1""",
                    account_id,
                )
                await conn.execute(
                    """INSERT INTO live_arming_events
                         (account_id,action,operator,reason,cluster,capital_sol,
                          max_trade_sol,max_daily_loss_sol,max_open_positions)
                       VALUES($1,'disabled',$2,$3,NULL,NULL,0,0,0)""",
                    account_id,
                    operator,
                    reason,
                )
                disarmed.append(account_id)
            await conn.execute(
                """UPDATE live_kill_switch SET
                     engaged=TRUE,reason=$1,engaged_by=$2,engaged_at=now(),
                     released_by=NULL,released_at=NULL,updated_at=now()
                   WHERE switch_id=1""",
                reason,
                operator,
            )
            await conn.execute(
                """INSERT INTO live_kill_switch_events
                     (action,operator,reason,disarmed_accounts)
                   VALUES('engaged',$1,$2,$3)""",
                operator,
                reason,
                len(disarmed),
            )
            row = await conn.fetchrow(
                """SELECT engaged,reason,engaged_by,engaged_at,released_by,released_at
                   FROM live_kill_switch WHERE switch_id=1"""
            )
    return _row_payload("engaged", row, disarmed_accounts=disarmed)


async def release_kill_switch(
    pool: asyncpg.Pool, *, operator: str, reason: str
) -> dict[str, Any]:
    """Release the kill switch. Does NOT re-arm anything."""
    validate_operator_reason(operator, reason)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await _lock_switch_row(conn)
            decision = decide_kill_switch("release", engaged=bool(row["engaged"]))
            if decision == "already_released":
                return _row_payload(decision, row)
            await conn.execute(
                """UPDATE live_kill_switch SET
                     engaged=FALSE,released_by=$1,released_at=now(),
                     updated_at=now()
                   WHERE switch_id=1""",
                operator,
            )
            await conn.execute(
                """INSERT INTO live_kill_switch_events
                     (action,operator,reason,disarmed_accounts)
                   VALUES('released',$1,$2,0)""",
                operator,
                reason,
            )
            row = await conn.fetchrow(
                """SELECT engaged,reason,engaged_by,engaged_at,released_by,released_at
                   FROM live_kill_switch WHERE switch_id=1"""
            )
    return _row_payload("released", row)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("engage", "release", "status"))
    parser.add_argument("--operator")
    parser.add_argument("--reason")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    database_url = os.environ.get("DATABASE_URL", "")
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=1, command_timeout=15
    )
    try:
        try:
            if args.action == "status":
                result = await kill_switch_status(pool)
            elif args.action == "engage":
                result = await engage_kill_switch(
                    pool, operator=args.operator, reason=args.reason
                )
            else:
                result = await release_kill_switch(
                    pool, operator=args.operator, reason=args.reason
                )
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
