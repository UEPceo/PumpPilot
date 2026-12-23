"""Persistent CU usage for the Alchemy tiebreaker (PR 4).

The in-memory monthly budget gate in ``collector/alchemy_tiebreak.py``
stays the fast path (no DB round-trip in the hot path). This module is
the durable audit trail: one row per UTC day and method, plus the
recorder the worker and the reconcile command install at startup so the
in-memory counter can be re-hydrated from the table after a restart.

No secrets here: methods and CU counts only. The Alchemy dashboard
remains the authoritative meter; this table counts attempted calls
charged to the budget, which is what the gate enforces.
"""
from __future__ import annotations

from datetime import date, datetime, timezone

METHOD_GET_TRANSACTION = "getTransaction"
METHOD_GET_SLOT = "getSlot"
# Holder samples on provider C charge the same meter (migration 109).
METHOD_GET_TOKEN_LARGEST_ACCOUNTS = "getTokenLargestAccounts"
METHOD_GET_MULTIPLE_ACCOUNTS = "getMultipleAccounts"
# Census (migration 113) and slot-coverage fallback witness
# (migration 116) also charge Alchemy through this meter: the holder
# budget path records every Alchemy method it charges here, so omitting
# these two made record_cu raise and the persistent meter (and the
# post-restart hydration floor) silently undercount census/fallback
# spend while the in-memory counter had already charged it.
METHOD_GET_PROGRAM_ACCOUNTS = "getProgramAccounts"
METHOD_GET_BLOCK = "getBlock"
ALLOWED_METHODS = frozenset({
    METHOD_GET_TRANSACTION, METHOD_GET_SLOT,
    METHOD_GET_TOKEN_LARGEST_ACCOUNTS, METHOD_GET_MULTIPLE_ACCOUNTS,
    METHOD_GET_PROGRAM_ACCOUNTS, METHOD_GET_BLOCK,
})


async def record_cu(conn, *, method: str, cost: int, day: date | None = None) -> None:
    """Upsert one charged call into the daily per-method usage table."""
    if method not in ALLOWED_METHODS:
        raise ValueError("tiebreaker_cu_usage_method_invalid")
    if isinstance(cost, bool) or not isinstance(cost, int) or cost < 0:
        raise ValueError("tiebreaker_cu_usage_cost_invalid")
    usage_day = day if day is not None else datetime.now(timezone.utc).date()
    await conn.execute(
        """INSERT INTO collector_tiebreaker_cu_usage
             (usage_day, method, cu_spent, call_count, updated_at)
           VALUES ($1, $2, $3, 1, now())
           ON CONFLICT (usage_day, method) DO UPDATE SET
             cu_spent = collector_tiebreaker_cu_usage.cu_spent + EXCLUDED.cu_spent,
             call_count = collector_tiebreaker_cu_usage.call_count + 1,
             updated_at = now()""",
        usage_day, method, cost,
    )


async def monthly_total(conn, *, month: str | None = None) -> int:
    """Total CUs recorded in one UTC month (``YYYY-MM``); 0 when empty."""
    month = month if month is not None else datetime.now(timezone.utc).strftime("%Y-%m")
    total = await conn.fetchval(
        """SELECT COALESCE(SUM(cu_spent), 0) FROM collector_tiebreaker_cu_usage
           WHERE to_char(usage_day, 'YYYY-MM') = $1""",
        month,
    )
    return int(total or 0)


async def daily_breakdown(conn, *, day: date | None = None) -> list[dict]:
    """Per-method usage for one UTC day, ordered by method."""
    usage_day = day if day is not None else datetime.now(timezone.utc).date()
    rows = await conn.fetch(
        """SELECT method, cu_spent, call_count
           FROM collector_tiebreaker_cu_usage
           WHERE usage_day = $1 ORDER BY method""",
        usage_day,
    )
    return [dict(row) for row in rows]


def make_db_cu_recorder(pool):
    """Return an async ``(method, cost) -> None`` recorder bound to a pool.

    Records the charge, then — once per UTC month — re-hydrates the
    in-memory budget floor from the persisted monthly total, so a restart
    does not forget usage from before it. The caller
    (``alchemy_tiebreak.record_tiebreaker_cu``) already treats a recording
    failure as best-effort, so this recorder lets a DB error propagate
    instead of hiding it.
    """
    from .alchemy_tiebreak import cu_hydration_needed, hydrate_monthly_cu_floor

    async def recorder(method: str, cost: int) -> None:
        async with pool.acquire() as conn:
            await record_cu(conn, method=method, cost=cost)
            if cu_hydration_needed():
                total = await monthly_total(conn)
                hydrate_monthly_cu_floor(total)

    return recorder
