"""Persistent CU usage for the Alchemy tiebreaker (PR 4).

Unit tests with fake connections: the upsert SQL and parameters, the
monthly/daily read helpers, the once-per-month budget warning and
exhausted events, and the optional recorder (absent = no-op, present =
records and hydrates the in-memory floor).
"""
import os
import unittest
from datetime import date
from unittest.mock import patch

from collector import alchemy_tiebreak
from collector.alchemy_tiebreak import (
    GET_TRANSACTION_CU,
    cu_hydration_needed,
    cumulative_monthly_cu,
    hydrate_monthly_cu_floor,
    record_tiebreaker_cu,
    reset_tiebreak_state_for_tests,
    set_cu_recorder,
    try_account_cus,
)
from collector.tiebreaker_cu_usage import (
    daily_breakdown,
    make_db_cu_recorder,
    monthly_total,
    record_cu,
)


class FakeConn:
    def __init__(self, fetchval_result=0, fetch_result=None):
        self.executed = []
        self.fetchval_result = fetchval_result
        self.fetch_result = fetch_result if fetch_result is not None else []
        self.fetchval_calls = []
        self.fetch_calls = []

    async def execute(self, sql, *args):
        self.executed.append((sql, args))

    async def fetchval(self, sql, *args):
        self.fetchval_calls.append((sql, args))
        return self.fetchval_result

    async def fetch(self, sql, *args):
        self.fetch_calls.append((sql, args))
        return self.fetch_result


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return FakeAcquire(self.conn)


class RecordCuTests(unittest.IsolatedAsyncioTestCase):
    async def test_upsert_sql_and_params(self):
        conn = FakeConn()
        await record_cu(conn, method="getTransaction", cost=40, day=date(2026, 12, 10))
        self.assertEqual(len(conn.executed), 1)
        sql, args = conn.executed[0]
        self.assertIn("INSERT INTO collector_tiebreaker_cu_usage", sql)
        self.assertIn("ON CONFLICT (usage_day, method) DO UPDATE", sql)
        self.assertEqual(args, (date(2026, 12, 10), "getTransaction", 40))

    async def test_unknown_method_rejected(self):
        conn = FakeConn()
        with self.assertRaises(ValueError):
            await record_cu(conn, method="getAccountInfo", cost=40)
        self.assertEqual(conn.executed, [])

    async def test_census_and_fallback_methods_are_recordable(self):
        # Census getProgramAccounts (20 CU) and slot-coverage fallback
        # getBlock (40 CU) charge the shared Alchemy meter through the
        # holder budget path; the DB constraint allows both
        # (migrations 113/116), so the Python allowlist must too, or
        # the persistent meter/hydration floor undercounts them.
        conn = FakeConn()
        await record_cu(
            conn, method="getProgramAccounts", cost=20,
            day=date(2026, 12, 10))
        await record_cu(conn, method="getBlock", cost=40, day=date(2026, 12, 10))
        self.assertEqual(
            [args for _sql, args in conn.executed],
            [(date(2026, 12, 10), "getProgramAccounts", 20),
             (date(2026, 12, 10), "getBlock", 40)],
        )

    async def test_negative_cost_rejected(self):
        conn = FakeConn()
        with self.assertRaises(ValueError):
            await record_cu(conn, method="getSlot", cost=-1)
        self.assertEqual(conn.executed, [])

    async def test_monthly_total_returns_sum(self):
        conn = FakeConn(fetchval_result=1234)
        self.assertEqual(await monthly_total(conn, month="2026-12"), 1234)
        sql, args = conn.fetchval_calls[0]
        self.assertIn("collector_tiebreaker_cu_usage", sql)
        self.assertEqual(args, ("2026-12",))

    async def test_monthly_total_empty_is_zero(self):
        conn = FakeConn(fetchval_result=None)
        self.assertEqual(await monthly_total(conn, month="2026-12"), 0)

    async def test_daily_breakdown_returns_dict_rows(self):
        rows = [
            {"method": "getSlot", "cu_spent": 220, "call_count": 11},
            {"method": "getTransaction", "cu_spent": 40, "call_count": 1},
        ]
        conn = FakeConn(fetch_result=rows)
        self.assertEqual(
            await daily_breakdown(conn, day=date(2026, 12, 10)), rows,
        )
        sql, args = conn.fetch_calls[0]
        self.assertIn("WHERE usage_day = $1", sql)
        self.assertEqual(args, (date(2026, 12, 10),))


class BudgetWarningTests(unittest.TestCase):
    def setUp(self):
        reset_tiebreak_state_for_tests()

    def tearDown(self):
        reset_tiebreak_state_for_tests()

    def test_warning_once_at_fifty_percent_and_exhausted_once_at_cap(self):
        env = {"SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET": "100"}
        with patch.dict(os.environ, env, clear=True):
            with self.assertLogs("pumppilot.collector", level="WARNING") as logs:
                self.assertTrue(try_account_cus(40))  # 40 < 50: no warning
                self.assertTrue(try_account_cus(40))  # 80 >= 50: warning
                self.assertTrue(try_account_cus(20))  # 100: no second warning
                self.assertFalse(try_account_cus(40))  # over cap: exhausted
                self.assertFalse(try_account_cus(40))  # still over: no second
        warning = [m for m in logs.output if "alchemy_tiebreak_budget_warning" in m]
        exhausted = [m for m in logs.output if "alchemy_tiebreak_budget_exhausted" in m]
        self.assertEqual(len(warning), 1)
        self.assertIn("cumulative_cu=80", warning[0])
        self.assertIn("budget=100", warning[0])
        self.assertEqual(len(exhausted), 1)
        self.assertIn("cumulative_cu=100", exhausted[0])

    def test_hydration_raises_floor_but_never_lowers_it(self):
        self.assertTrue(cu_hydration_needed())
        hydrate_monthly_cu_floor(500)
        self.assertEqual(cumulative_monthly_cu(), 500)
        self.assertFalse(cu_hydration_needed())
        # Same month: a second hydration is a no-op, even with a higher total.
        hydrate_monthly_cu_floor(900)
        self.assertEqual(cumulative_monthly_cu(), 500)
        # After reset the guard clears and a new floor applies.
        reset_tiebreak_state_for_tests()
        hydrate_monthly_cu_floor(700)
        self.assertEqual(cumulative_monthly_cu(), 700)

    def test_hydration_crossing_fifty_percent_warns_once(self):
        env = {"SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET": "100"}
        with patch.dict(os.environ, env, clear=True):
            with self.assertLogs("pumppilot.collector", level="WARNING") as logs:
                hydrate_monthly_cu_floor(60)
                hydrate_monthly_cu_floor(90)
        warning = [m for m in logs.output if "alchemy_tiebreak_budget_warning" in m]
        self.assertEqual(len(warning), 1)


class RecorderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        reset_tiebreak_state_for_tests()

    def tearDown(self):
        reset_tiebreak_state_for_tests()

    async def test_no_recorder_is_a_noop(self):
        await record_tiebreaker_cu("getTransaction", GET_TRANSACTION_CU)

    async def test_recorder_records_and_hydrates_floor(self):
        conn = FakeConn(fetchval_result=120)
        recorder = make_db_cu_recorder(FakePool(conn))
        set_cu_recorder(recorder)
        await record_tiebreaker_cu("getTransaction", GET_TRANSACTION_CU)
        self.assertEqual(len(conn.executed), 1)
        sql, args = conn.executed[0]
        self.assertIn("INSERT INTO collector_tiebreaker_cu_usage", sql)
        self.assertEqual(args[1:], ("getTransaction", GET_TRANSACTION_CU))
        # The monthly total read back (120) raises the in-memory floor.
        self.assertEqual(cumulative_monthly_cu(), 120)
        self.assertFalse(cu_hydration_needed())

    async def test_recorder_failure_is_best_effort(self):
        async def failing_recorder(method, cost):
            raise RuntimeError("db down")

        set_cu_recorder(failing_recorder)
        with self.assertLogs("pumppilot.collector", level="WARNING") as logs:
            await record_tiebreaker_cu("getSlot", 20)
        self.assertTrue(
            any("alchemy_tiebreak_cu_record_failed" in m for m in logs.output),
        )
        self.assertEqual(alchemy_tiebreak._tiebreak_cumulative_cu, 0)


if __name__ == "__main__":
    unittest.main()
