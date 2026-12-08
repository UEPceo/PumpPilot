"""Clear one PAPER integrity pause. This does not arm live trading or signing."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid

import asyncpg


def decide_unpause(
    *,
    account_mode: str,
    paused: bool,
    entries_frozen: bool,
    entry_freeze_cause: str | None,
    live_mode: str | None,
    reason: str,
) -> str:
    """Return ``unpause`` or ``already_clear``. Any other state fails closed."""
    if account_mode not in {"research", "validated"}:
        raise ValueError("paper_account_mode_required")
    if live_mode != "disabled":
        raise ValueError("live_control_must_be_disabled")
    if not isinstance(reason, str) or any(ch in reason for ch in "\n\r") or not 8 <= len(reason) <= 160:
        raise ValueError("unpause_reason_required")
    cause = None if entry_freeze_cause in {None, ""} else entry_freeze_cause
    if cause == "risk_limit":
        raise ValueError("risk_limit_freeze_requires_separate_review")
    if cause == "stale_or_missing_inputs":
        raise ValueError("stale_freeze_clears_without_operator_unpause")
    if cause not in {None, "integrity"}:
        raise ValueError("unpause_cause_not_integrity")
    if not paused and not entries_frozen and cause is None:
        return "already_clear"
    return "unpause"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", required=True)
    parser.add_argument("--reason", required=True)
    return parser.parse_args()


async def unpause_account(pool: asyncpg.Pool, account_id: uuid.UUID, reason: str) -> dict:
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """SELECT a.account_mode,a.paused,a.entries_frozen,a.entry_freeze_cause,
                          c.mode AS live_mode
                   FROM paper_accounts a
                   LEFT JOIN live_execution_controls c ON c.account_id=a.account_id
                   WHERE a.account_id=$1
                   FOR UPDATE OF a""",
                account_id,
            )
            if row is None:
                raise ValueError("paper_account_not_found")
            decision = decide_unpause(
                account_mode=row["account_mode"],
                paused=bool(row["paused"]),
                entries_frozen=bool(row["entries_frozen"]),
                entry_freeze_cause=row["entry_freeze_cause"],
                live_mode=row["live_mode"],
                reason=reason,
            )
            if decision == "unpause":
                await conn.execute(
                    """UPDATE paper_accounts
                       SET paused=FALSE,entries_frozen=FALSE,entry_freeze_cause=NULL
                       WHERE account_id=$1""",
                    account_id,
                )
                await conn.execute(
                    """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                       VALUES($1,'operator_unpause',$2)""",
                    account_id, reason,
                )
    return {
        "status": decision,
        "account_id": str(account_id),
        "account_mode": row["account_mode"],
        "paused": False,
        "entries_frozen": False,
        "entry_freeze_cause": None,
        "live_mode": "disabled",
        "signing_enabled": False,
        "broadcast_enabled": False,
    }


async def main() -> None:
    args = parse_args()
    try:
        account_id = uuid.UUID(args.account_id)
    except ValueError as exc:
        raise SystemExit("invalid_account_id") from exc
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=1, command_timeout=15)
    try:
        try:
            result = await unpause_account(pool, account_id, args.reason)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
