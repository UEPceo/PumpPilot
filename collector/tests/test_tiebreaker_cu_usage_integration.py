"""Persistent CU usage for the Alchemy tiebreaker (PR 4), against a real DB.

Covers migration 071, accumulation across calls and days, and the
restart hydration: after a reset, the first recorded charge brings the
in-memory budget floor back up to the persisted monthly total.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone

import asyncpg

from collector import alchemy_tiebreak, migrate
from collector.test_database_guard import integration_database_url
from collector.alchemy_tiebreak import (
    cumulative_monthly_cu,
    record_tiebreaker_cu,
    reset_tiebreak_state_for_tests,
    set_cu_recorder,
)
from collector.tiebreaker_cu_usage import (
    daily_breakdown,
    make_db_cu_recorder,
    monthly_total,
    record_cu,
)


DATABASE_URL = integration_database_url()

# UTC dates: the table keys usage by UTC day, like the production code.
TODAY = datetime.now(timezone.utc).date()
YESTERDAY = TODAY - timedelta(days=1)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class TiebreakerCuUsageIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=2)
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM collector_tiebreaker_cu_usage")
        reset_tiebreak_state_for_tests()

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM collector_tiebreaker_cu_usage")
        await self.pool.close()
        reset_tiebreak_state_for_tests()

    async def test_same_day_method_accumulates_cu_and_calls(self):
        async with self.pool.acquire() as conn:
            await record_cu(conn, method="getTransaction", cost=40, day=TODAY)
            await record_cu(conn, method="getTransaction", cost=40, day=TODAY)
            row = await conn.fetchrow(
                """SELECT cu_spent, call_count FROM collector_tiebreaker_cu_usage
                   WHERE usage_day=$1 AND method=$2""",
                TODAY, "getTransaction",
            )
        self.assertEqual(row["cu_spent"], 80)
        self.assertEqual(row["call_count"], 2)

    async def test_methods_are_separate_rows(self):
        async with self.pool.acquire() as conn:
            await record_cu(conn, method="getTransaction", cost=40, day=TODAY)
            await record_cu(conn, method="getSlot", cost=20, day=TODAY)
            rows = await daily_breakdown(conn, day=TODAY)
        self.assertEqual(
            [(row["method"], row["cu_spent"], row["call_count"]) for row in rows],
            [("getSlot", 20, 1), ("getTransaction", 40, 1)],
        )

    async def test_monthly_total_sums_across_days(self):
        # Both seeded days must fall inside TODAY's month: the
        # original version used YESTERDAY, which on the 1st of a
        # month belongs to the previous month and made the
        # (correct) monthly total 20 instead of 60 -- the test,
        # not monthly_total, was wrong (measured 2027-01-01,
        # when this failure blocked unrelated PRs' CI).
        first = TODAY.replace(day=1)
        other = TODAY if TODAY != first else first + timedelta(days=1)
        async with self.pool.acquire() as conn:
            await record_cu(conn, method="getTransaction", cost=40, day=first)
            await record_cu(conn, method="getSlot", cost=20, day=other)
            total = await monthly_total(
                conn, month=TODAY.strftime("%Y-%m"),
            )
        self.assertEqual(total, 60)

    async def test_restart_hydration_restores_the_floor(self):
        async with self.pool.acquire() as conn:
            await record_cu(conn, method="getTransaction", cost=40, day=TODAY)
            await record_cu(conn, method="getTransaction", cost=40, day=TODAY)
        # Simulate a restart: the in-memory counter is gone.
        reset_tiebreak_state_for_tests()
        self.assertEqual(cumulative_monthly_cu(), 0)
        # The first recorded charge after the restart hydrates the floor
        # from the persisted monthly total (80 already there + 40 new).
        set_cu_recorder(make_db_cu_recorder(self.pool))
        await record_tiebreaker_cu("getTransaction", 40)
        self.assertEqual(cumulative_monthly_cu(), 120)
        self.assertEqual(alchemy_tiebreak._hydrated_month, TODAY.strftime("%Y-%m"))


if __name__ == "__main__":
    unittest.main()
