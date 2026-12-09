"""Clear one PAPER risk_limit entry freeze after an audited operator review.

This is the only recovery path for a ``risk_limit`` latch: the plain
operator unpause refuses risk_limit, and the stale-input release refuses
non-stale causes, so without this tool a risk freeze could never be cleared.
Clearing requires the reconciled ledger snapshot to agree with the fill
history and the trailing-24h realized loss to be back inside the daily loss
bound the engine enforces (3%). Nothing here arms live trading or signing,
and nothing clears a pause of any other cause.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from decimal import Decimal

import asyncpg

from .paper_ledger import PaperAccountUnavailable
from .paper_recovery import PaperLedgerCorruption, recover_account_snapshot

# Same bound the Rust engine enforces on the account risk snapshot
# (strategy_input_builder.rs): a daily loss fraction at or above this value
# makes the account invalid for new entries, so a risk review must not
# clear the latch while the account is still in breach.
DAILY_LOSS_FRACTION_LIMIT = 0.03


def decide_risk_review(
    *,
    account_mode: str,
    paused: bool,
    entries_frozen: bool,
    entry_freeze_cause: str | None,
    live_mode: str | None,
    reason: str,
    daily_loss_fraction: float | None,
) -> str:
    """Return ``release`` or ``already_clear``. Any other state fails closed."""
    if account_mode not in {"research", "validated"}:
        raise ValueError("paper_account_mode_required")
    if live_mode != "disabled":
        raise ValueError("live_control_must_be_disabled")
    if not isinstance(reason, str) or any(ch in reason for ch in "\n\r") or not 8 <= len(reason) <= 160:
        raise ValueError("risk_review_reason_required")
    cause = None if entry_freeze_cause in {None, ""} else entry_freeze_cause
    if cause == "stale_or_missing_inputs":
        raise ValueError("stale_freeze_clears_without_operator_review")
    if cause == "integrity":
        raise ValueError("integrity_freeze_requires_operator_unpause")
    if cause not in {None, "risk_limit"}:
        raise ValueError("risk_review_cause_not_risk_limit")
    if not paused and not entries_frozen and cause is None:
        return "already_clear"
    if cause != "risk_limit":
        raise ValueError("risk_review_cause_not_risk_limit")
    if daily_loss_fraction is None:
        raise ValueError("risk_review_daily_loss_unavailable")
    if (
        not isinstance(daily_loss_fraction, (int, float))
        or daily_loss_fraction != daily_loss_fraction
        or daily_loss_fraction < 0
    ):
        raise ValueError("risk_review_daily_loss_invalid")
    if daily_loss_fraction >= DAILY_LOSS_FRACTION_LIMIT:
        raise ValueError("daily_loss_limit_still_breached")
    return "release"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", required=True)
    parser.add_argument("--reason", required=True)
    return parser.parse_args()


async def review_risk_freeze(pool: asyncpg.Pool, account_id: uuid.UUID, reason: str) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT a.account_mode,a.paused,a.entries_frozen,a.entry_freeze_cause,
                      c.mode AS live_mode,c.cluster AS live_cluster
               FROM paper_accounts a
               LEFT JOIN live_execution_controls c ON c.account_id=a.account_id
               WHERE a.account_id=$1""",
            account_id,
        )
    if row is None:
        raise ValueError("paper_account_not_found")
    # An already-clear account needs no snapshot read; decide() still
    # validates mode, live controls and the reason first.
    if not row["paused"] and not row["entries_frozen"] and not row["entry_freeze_cause"]:
        decision = decide_risk_review(
            account_mode=row["account_mode"],
            paused=False,
            entries_frozen=False,
            entry_freeze_cause=None,
            live_mode=row["live_mode"],
            reason=reason,
            daily_loss_fraction=None,
        )
        return {
            "status": decision,
            "account_id": str(account_id),
            "account_mode": row["account_mode"],
            "paused": False,
            "entries_frozen": False,
            "entry_freeze_cause": None,
            "live_mode": row["live_mode"],
            "cluster": row["live_cluster"],
            "signing_enabled": row["live_mode"] == "armed",
            "broadcast_enabled": row["live_mode"] == "armed",
        }
    # The snapshot read uses its own pool connection, so the first connection
    # is released before it: the CLI pool has max_size=1 and must not deadlock.
    try:
        snapshot = await recover_account_snapshot(pool, account_id)
    except (PaperLedgerCorruption, PaperAccountUnavailable) as exc:
        raise ValueError("risk_review_snapshot_reconciliation_failed") from exc
    risk = snapshot["risk"]
    equity = Decimal(str(risk["equity_realized_only_sol"]))
    daily_pnl = Decimal(str(risk["daily_realized_pnl_24h_sol"]))
    if not equity.is_finite() or equity <= 0:
        raise ValueError("risk_review_equity_not_positive")
    daily_loss_fraction = float(max(Decimal(0), -daily_pnl / equity))
    # Re-read the row under lock before mutating: the decision that clears
    # the latch is made on the locked row, never on the earlier unlocked read.
    async with pool.acquire() as conn:
        async with conn.transaction():
            locked = await conn.fetchrow(
                """SELECT a.account_mode,a.paused,a.entries_frozen,a.entry_freeze_cause,
                          c.mode AS live_mode,c.cluster AS live_cluster
                   FROM paper_accounts a
                   LEFT JOIN live_execution_controls c ON c.account_id=a.account_id
                   WHERE a.account_id=$1 FOR UPDATE OF a""",
                account_id,
            )
            if locked is None:
                raise ValueError("paper_account_not_found")
            decision = decide_risk_review(
                account_mode=locked["account_mode"],
                paused=bool(locked["paused"]),
                entries_frozen=bool(locked["entries_frozen"]),
                entry_freeze_cause=locked["entry_freeze_cause"],
                live_mode=locked["live_mode"],
                reason=reason,
                daily_loss_fraction=daily_loss_fraction,
            )
            if decision == "release":
                await conn.execute(
                    """UPDATE paper_accounts
                       SET paused=FALSE,entries_frozen=FALSE,entry_freeze_cause=NULL
                       WHERE account_id=$1""",
                    account_id,
                )
                await conn.execute(
                    """INSERT INTO paper_integrity_events(account_id,event_type,reason)
                       VALUES($1,'operator_risk_review',$2)""",
                    account_id, reason,
                )
    return {
        "status": decision,
        "account_id": str(account_id),
        "account_mode": locked["account_mode"],
        "paused": False,
        "entries_frozen": False,
        "entry_freeze_cause": None,
        "live_mode": locked["live_mode"],
        "cluster": locked["live_cluster"],
        "signing_enabled": locked["live_mode"] == "armed",
        "broadcast_enabled": locked["live_mode"] == "armed",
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
            result = await review_risk_freeze(pool, account_id, args.reason)
        except ValueError as exc:
            raise SystemExit(str(exc)) from exc
    finally:
        await pool.close()
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
