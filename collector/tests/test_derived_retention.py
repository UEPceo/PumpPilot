"""Derived tables must stay bounded without pruning live windows.

Incident 2026-12-19: disk critical at 86.4% and falling to 90% during a
1 h 45 min pre-deploy pg_dump. The derived tables had no retention at
all (n_tup_del = 0) and ~4.5 GB/day of combined inflow, so any backup
or backlog pushed the shared disk over the edge.
"""
import asyncio
import unittest

from collector.derived_retention import (
    DERIVED_TABLES,
    delete_batch_sql,
    derived_retention_cycle,
    derived_retention_policy_from_env,
)


class FakeConnection:
    def __init__(self, rows_per_call):
        self.calls = []
        self.rows_per_call = list(rows_per_call)

    async def fetch(self, sql, *args, timeout=None):
        self.calls.append((sql, args, timeout))
        count = self.rows_per_call.pop(0) if self.rows_per_call else 0
        if isinstance(count, Exception):
            raise count
        return [object()] * count


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return FakeAcquire(self.conn)


class SnapshotGuardTests(unittest.TestCase):
    def test_snapshots_skip_shadow_referenced_rows(self):
        # SET NULL on shadow entry/exit violates the label_source
        # check for dexscreener rows; the batch must skip referenced
        # snapshots instead of rolling back (2026-12-20 production).
        table = next(
            t for t in DERIVED_TABLES
            if t.name == "collector_market_snapshots"
        )
        sql = delete_batch_sql(table)
        self.assertIn("ref.entry_snapshot_id = candidate.snapshot_id", sql)
        self.assertIn("ref.exit_snapshot_id = candidate.snapshot_id", sql)


class CandleGuardTests(unittest.TestCase):
    def test_candles_skip_shadow_referenced_rows(self):
        # Composite SET NULL would null the label-required candle
        # provenance columns for GeckoTerminal shadow labels.
        table = next(
            t for t in DERIVED_TABLES
            if t.name == "collector_ohlcv_candles"
        )
        sql = delete_batch_sql(table)
        self.assertIn(
            "ref.entry_candle_opened_at = candidate.candle_opened_at",
            sql,
        )
        self.assertIn(
            "ref.exit_candle_opened_at = candidate.candle_opened_at",
            sql,
        )
        self.assertIn(
            "ref.candle_timeframe_seconds = candidate.timeframe_seconds",
            sql,
        )


class DerivedRetentionPolicyTests(unittest.TestCase):
    def test_defaults_protect_live_windows(self):
        policy = derived_retention_policy_from_env({})
        self.assertEqual(
            policy.windows_hours["paper_strategy_observations"], 72
        )
        self.assertEqual(
            policy.windows_hours["collector_market_snapshots"], 48
        )
        # Shadow is capped at the observation window: its FK to
        # observations is its primary key (2026-12-20).
        self.assertEqual(
            policy.windows_hours["paper_strategy_shadow_outcomes"], 72
        )
        self.assertEqual(policy.batch_size, 1000)
        # Batch 5 fixed floors: terminal intents and quotes 30 d,
        # acceptance at its existing 7 d.
        self.assertEqual(
            policy.windows_hours["paper_localnet_candidate_intents"], 720)
        for quote_table in ("pumpfun_curve_quotes",
                            "collector_jupiter_route_quotes",
                            "pumpfun_pumpswap_quotes"):
            self.assertEqual(policy.windows_hours[quote_table], 720)
        self.assertEqual(
            policy.windows_hours["collector_acceptance_events"], 168)

    def test_batch5_windows_cannot_be_shortened_by_env(self):
        for env_var in ("COLLECTOR_LOCALNET_INTENT_RETENTION_HOURS",
                        "COLLECTOR_QUOTE_RETENTION_HOURS",
                        "COLLECTOR_ACCEPTANCE_RETENTION_HOURS"):
            with self.assertRaises(RuntimeError, msg=env_var):
                derived_retention_policy_from_env({env_var: "24"})

    def test_observation_window_below_shadow_labeling_fails_closed(self):
        with self.assertRaises(RuntimeError):
            derived_retention_policy_from_env(
                {"COLLECTOR_OBSERVATION_RETENTION_HOURS": "24"}
            )

    def test_shadow_window_above_observations_is_clamped(self):
        # A stale .env value (pre-2026-12-20 default 168) must not
        # crash-loop the retention task; clamp to the observation
        # window instead of raising.
        with self.assertLogs("pumppilot.derived_retention", "WARNING"):
            policy = derived_retention_policy_from_env(
                {"COLLECTOR_SHADOW_RETENTION_HOURS": "168"}
            )
        self.assertEqual(
            policy.windows_hours["paper_strategy_shadow_outcomes"], 72
        )
        # Raising both together is allowed.
        policy = derived_retention_policy_from_env(
            {
                "COLLECTOR_SHADOW_RETENTION_HOURS": "168",
                "COLLECTOR_OBSERVATION_RETENTION_HOURS": "168",
            }
        )
        self.assertEqual(
            policy.windows_hours["paper_strategy_shadow_outcomes"], 168
        )

    def test_invalid_batch_fails_closed(self):
        with self.assertRaises(RuntimeError):
            derived_retention_policy_from_env(
                {"COLLECTOR_DERIVED_RETENTION_BATCH": "0"}
            )
        with self.assertRaises(RuntimeError):
            derived_retention_policy_from_env(
                {"COLLECTOR_DERIVED_RETENTION_BATCH": "soon"}
            )


class DerivedRetentionSqlTests(unittest.TestCase):
    def test_every_table_delete_is_bounded_and_skip_locked(self):
        for table in DERIVED_TABLES:
            sql = delete_batch_sql(table)
            self.assertIn(f"DELETE FROM {table.name}", sql)
            self.assertIn("LIMIT $2", sql)
            self.assertIn("FOR UPDATE SKIP LOCKED", sql)
            self.assertIn(f"ORDER BY candidate.{table.age_column}", sql)

    def test_observations_skip_still_referenced_rows(self):
        table = next(
            t for t in DERIVED_TABLES
            if t.name == "paper_strategy_observations"
        )
        sql = delete_batch_sql(table)
        self.assertIn("paper_strategy_shadow_outcomes", sql)
        self.assertIn("paper_localnet_candidate_intents", sql)
        self.assertEqual(sql.count("NOT EXISTS"), 2)

    def test_shadow_prunes_before_observations(self):
        names = [t.name for t in DERIVED_TABLES]
        self.assertLess(
            names.index("paper_strategy_shadow_outcomes"),
            names.index("paper_strategy_observations"),
        )

    def test_terminal_intents_prune_before_observations(self):
        # Intents reference observations (non-nullable FK): pruning
        # them first in the round releases the observation guard.
        names = [t.name for t in DERIVED_TABLES]
        self.assertLess(
            names.index("paper_localnet_candidate_intents"),
            names.index("paper_strategy_observations"),
        )
        table = next(
            t for t in DERIVED_TABLES
            if t.name == "paper_localnet_candidate_intents")
        sql = delete_batch_sql(table)
        # Terminal only, aged by completion; queued/claimed and
        # timestamp-less rows are never deleted.
        self.assertIn(
            "candidate.status IN ('completed','failed','expired')", sql)
        self.assertIn("candidate.completed_at IS NOT NULL", sql)
        self.assertEqual(table.age_column, "completed_at")

    def test_quotes_and_acceptance_are_bounded_batches(self):
        for name in ("pumpfun_curve_quotes",
                     "collector_jupiter_route_quotes",
                     "pumpfun_pumpswap_quotes",
                     "collector_acceptance_events"):
            table = next(t for t in DERIVED_TABLES if t.name == name)
            sql = delete_batch_sql(table)
            self.assertIn("LIMIT $2", sql)
            self.assertIn("FOR UPDATE SKIP LOCKED", sql)

    def test_transfer_ages_by_received_not_event_time(self):
        table = next(
            t for t in DERIVED_TABLES
            if t.name == "collector_transfer_observations"
        )
        self.assertEqual(table.age_column, "received_at")


class DerivedRetentionCycleTests(unittest.TestCase):
    def test_cycle_repeats_while_saturated_within_budget(self):
        policy = derived_retention_policy_from_env(
            {"COLLECTOR_DERIVED_RETENTION_BATCH": "2"}
        )
        # Round 1 saturates on shadow outcomes; round 2 drains.
        n = len(DERIVED_TABLES)
        shadow = [t.name for t in DERIVED_TABLES].index(
            "paper_strategy_shadow_outcomes")
        round1 = [0] * n
        round1[shadow] = 2
        round2 = [0] * n
        round2[shadow] = 1
        conn = FakeConnection(round1 + round2)
        ticks = iter([0.0, 0.0, 1.0, 2.0, 2.0, 3.0])
        sleeps = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)

        result = asyncio.run(
            derived_retention_cycle(
                FakePool(conn),
                policy,
                clock=lambda: next(ticks),
                sleep=fake_sleep,
            )
        )
        self.assertEqual(result["rounds"], 2)
        self.assertFalse(result["behind"])
        self.assertEqual(
            result["deleted"]["paper_strategy_shadow_outcomes"], 3
        )
        self.assertEqual(result["errors"], {})
        self.assertEqual(len(sleeps), 1)

    def test_cycle_stops_at_budget_when_behind(self):
        policy = derived_retention_policy_from_env(
            {
                "COLLECTOR_DERIVED_RETENTION_BATCH": "2",
                "COLLECTOR_DERIVED_RETENTION_CYCLE_BUDGET_SECONDS": "5",
            }
        )
        conn = FakeConnection([2] * len(DERIVED_TABLES))
        ticks = iter([0.0, 0.0, 10.0])
        result = asyncio.run(
            derived_retention_cycle(
                FakePool(conn),
                policy,
                clock=lambda: next(ticks),
                sleep=lambda seconds: asyncio.sleep(0),
            )
        )
        self.assertEqual(result["rounds"], 1)
        self.assertTrue(result["behind"])

    def test_one_table_failing_does_not_abort_the_round(self):
        # 2026-12-20: the snapshot batch timed out first every cycle
        # and no derived table was pruned at all.
        policy = derived_retention_policy_from_env(
            {
                "COLLECTOR_DERIVED_RETENTION_BATCH": "2",
                "COLLECTOR_DERIVED_RETENTION_CYCLE_BUDGET_SECONDS": "5",
            }
        )
        conn = FakeConnection(
            [TimeoutError()] + [1] * (len(DERIVED_TABLES) - 1)
        )
        ticks = iter([0.0, 0.0, 10.0])
        result = asyncio.run(
            derived_retention_cycle(
                FakePool(conn),
                policy,
                clock=lambda: next(ticks),
                sleep=lambda seconds: asyncio.sleep(0),
            )
        )
        self.assertEqual(
            result["errors"],
            {DERIVED_TABLES[0].name: "TimeoutError"},
        )
        self.assertEqual(
            result["deleted"]["paper_strategy_shadow_outcomes"], 1
        )
        self.assertTrue(result["behind"])


if __name__ == "__main__":
    unittest.main()
