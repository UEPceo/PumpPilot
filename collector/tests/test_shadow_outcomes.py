import unittest
from datetime import datetime, timedelta, timezone

from collector.shadow_outcomes import build_shadow_label, build_shadow_ohlcv_label


class ShadowOutcomeTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
        self.observation = {
            "observed_at_ms": int(self.start.timestamp() * 1000),
            "action": "Reject", "score": 42,
            "evidence": {"indicator_intelligence": {"version": 1, "values": [0.1] * 16}},
        }

    def rows(self, *, gaps=(60, 60, 60, 60, 60, 60), prices=(1, 1.1, 0.9, 1.2, 1.05, 1.15, 1.1)):
        rows = []
        current = self.start
        for index, (gap, price) in enumerate(zip((0, *gaps), prices)):
            current += timedelta(seconds=gap)
            rows.append({
                "snapshot_id": index + 1, "pair_address": "PairSame",
                "observed_at": current, "price_usd": str(price),
            })
        return rows

    def test_builds_same_pair_counterfactual_path_and_excursions(self):
        rows = self.rows()
        label = build_shadow_label(self.observation, rows, 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["pair_address"], "PairSame")
        self.assertEqual(label["sample_count"], 6)
        self.assertGreater(float(label["max_favorable_excursion_fraction"]), 0)
        self.assertLess(float(label["max_adverse_excursion_fraction"]), 0)
        self.assertEqual(label["indicator_features"]["version"], 1)
        self.assertEqual(label["exit_snapshot_id"], 6)

    def test_rejects_unsupported_horizon(self):
        with self.assertRaises(ValueError):
            build_shadow_label(self.observation, self.rows(), 600)

    def test_rejects_insufficient_samples_and_stale_gaps(self):
        self.assertIsNone(build_shadow_label(self.observation, self.rows(gaps=(60,)), 300))
        stale = self.rows(gaps=(60, 60, 60, 181, 60, 60))
        self.assertIsNone(build_shadow_label(self.observation, stale, 300))

    def test_all_dex_horizons_respect_database_two_minute_gap_constraint(self):
        accepted_5m = self.rows(gaps=(60, 60, 60, 120, 60, 60))
        self.assertIsNotNone(build_shadow_label(self.observation, accepted_5m, 300))
        rejected_5m = self.rows(gaps=(60, 60, 60, 121, 60, 60))
        self.assertIsNone(build_shadow_label(self.observation, rejected_5m, 300))
        prices_15m = (1, 1.1, 0.9, 1.2, 1.05, 1.15, 1.1, 1.08, 1.12)
        accepted_15m = self.rows(gaps=(120, 120, 120, 120, 120, 120, 120, 120), prices=prices_15m)
        self.assertIsNotNone(build_shadow_label(self.observation, accepted_15m, 900))
        rejected_15m = self.rows(gaps=(121, 121, 121, 121, 121, 121, 121, 121), prices=prices_15m)
        self.assertIsNone(build_shadow_label(self.observation, rejected_15m, 900))

    def test_does_not_label_without_mature_horizon_endpoint(self):
        short = self.rows(gaps=(30, 30))
        self.assertIsNone(build_shadow_label(self.observation, short, 300))

    def test_builds_source_separated_one_minute_ohlcv_label(self):
        candles = []
        prices = (1.0, 1.1, 0.9, 1.2, 1.05, 1.15, 1.1)
        for index, price in enumerate(prices):
            opened = self.start + timedelta(seconds=index * 60)
            candles.append({
                "pair_address": "PairSame",
                "candle_opened_at": opened,
                "open_usd": str(price),
                "high_usd": str(price * 1.1),
                "low_usd": str(price * 0.9),
                "close_usd": str(price * 1.02),
            })
        label = build_shadow_ohlcv_label(self.observation, candles, 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["pair_address"], "PairSame")
        self.assertEqual(label["candle_timeframe_seconds"], 60)
        self.assertEqual(label["entry_candle_opened_at"], self.start)
        self.assertEqual(label["exit_candle_opened_at"], self.start + timedelta(seconds=300))
        self.assertEqual(label["sample_count"], 6)
        self.assertEqual(label["exit_price_usd"], "1.15")
        self.assertEqual(label["label_source"], "geckoterminal_1m_ohlcv_same_pair_path")
        self.assertGreater(float(label["max_favorable_excursion_fraction"]), 0)
        self.assertLess(float(label["max_adverse_excursion_fraction"]), 0)

    def test_ohlcv_label_rejects_sparse_paths(self):
        candles = []
        for index, seconds in enumerate((0, 60, 120, 300, 480, 540)):
            price = 1 + index / 100
            candles.append({
                "pair_address": "PairSame",
                "candle_opened_at": self.start + timedelta(seconds=seconds),
                "open_usd": str(price), "high_usd": str(price * 1.1),
                "low_usd": str(price * 0.9), "close_usd": str(price),
            })
        self.assertIsNone(build_shadow_ohlcv_label(self.observation, candles, 300))


    def test_excursions_are_zero_clamped_when_price_moves_one_way(self):
        rows = self.rows(prices=(1, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6))
        label = build_shadow_label(self.observation, rows, 300)
        self.assertEqual(float(label["max_adverse_excursion_fraction"]), 0.0)


class ShadowLabelerQueryTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_mature_dense_same_pair_paths_enter_label_batch(self):
        from collector.shadow_outcomes import label_matured_observations

        class Transaction:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False

        class Connection:
            def __init__(self): self.query = None; self.args = None
            def transaction(self): return Transaction()
            async def execute(self, query, *args): return "SELECT 1"
            async def fetch(self, query, *args):
                self.query, self.args = query, args
                return []

        class Acquire:
            def __init__(self, conn): self.conn = conn
            async def __aenter__(self): return self.conn
            async def __aexit__(self, *args): return False

        class Pool:
            def __init__(self): self.conn = Connection()
            def acquire(self): return Acquire(self.conn)

        pool = Pool()
        self.assertEqual(await label_matured_observations(pool, limit=17), 0)
        query = pool.conn.query
        self.assertIn("WITH candidates AS MATERIALIZED", query)
        self.assertIn("LEFT JOIN LATERAL", query)
        self.assertIn("hashtextextended", query)
        self.assertIn("LIMIT $3", query)
        self.assertNotIn("lag(", query.lower())
        self.assertNotIn("count(*) FROM collector_market_snapshots", query)
        self.assertIn("ORDER BY c.observed_at_ms ASC", query)
        self.assertEqual(pool.conn.args[2], 17)


class ShadowOhlcvLabelerQueryTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_mature_dense_one_minute_paths_enter_label_batch(self):
        from collector.shadow_outcomes import label_matured_ohlcv_observations

        class Transaction:
            async def __aenter__(self): return self
            async def __aexit__(self, *args): return False

        class Connection:
            def __init__(self): self.query = None; self.args = None
            def transaction(self): return Transaction()
            async def execute(self, query, *args): return "SELECT 1"
            async def fetch(self, query, *args):
                self.query, self.args = query, args
                return []

        class Acquire:
            def __init__(self, conn): self.conn = conn
            async def __aenter__(self): return self.conn
            async def __aexit__(self, *args): return False

        class Pool:
            def __init__(self): self.conn = Connection()
            def acquire(self): return Acquire(self.conn)

        pool = Pool()
        self.assertEqual(await label_matured_ohlcv_observations(pool, limit=17), 0)
        query = pool.conn.query
        self.assertIn("collector_ohlcv_candles", query)
        self.assertIn("timeframe_seconds=60", query)
        self.assertIn("WITH candidates AS MATERIALIZED", query)
        self.assertIn("LEFT JOIN LATERAL", query)
        self.assertIn("hashtextextended", query)
        self.assertIn("LIMIT $3", query)
        self.assertNotIn("lag(", query.lower())
        self.assertNotIn("count(*) FROM collector_ohlcv_candles", query)
        self.assertEqual(pool.conn.args[2], 17)


if __name__ == "__main__":
    unittest.main()
