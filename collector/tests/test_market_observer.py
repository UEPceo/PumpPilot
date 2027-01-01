import asyncio
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from collector.market_observer import (
    DexScreenerRateLimited, claim_tokens, decimal_or_none,
    dexscreener_429_backoff_seconds, dexscreener_retry_after_seconds,
    fetch_pairs, int_or_none, parse_pair,
    period_sleep_seconds, run_with_pool,
)

TOKEN = "TokenMint111111111111111111111111111111111"
QUOTE = "So11111111111111111111111111111111111111112"


class MarketObserverTests(unittest.TestCase):
    def setUp(self):
        self.observed_at = datetime(2026, 12, 2, tzinfo=timezone.utc)

    def test_base_token_price_and_liquidity_are_normalized(self):
        pair = {
            "chainId": "solana", "dexId": "raydium", "pairAddress": "Pair111",
            "baseToken": {"address": TOKEN}, "quoteToken": {"address": QUOTE},
            "priceUsd": "0.00125", "priceNative": "0.00001",
            "liquidity": {"usd": 25000, "base": 1000000, "quote": 10},
            "volume": {"m5": 100, "h1": 500, "h6": 1200, "h24": 4000},
            "txns": {"m5": {"buys": 5, "sells": 2}},
            "pairCreatedAt": 1796169600000,
        }
        rows = parse_pair(pair, {TOKEN}, self.observed_at)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], TOKEN)
        self.assertTrue(rows[0][5])
        self.assertEqual(rows[0][6], Decimal("0.00125"))
        self.assertEqual(rows[0][8], Decimal("25000"))
        self.assertEqual(rows[0][11], Decimal("100"))
        self.assertEqual(rows[0][15], 5)
        self.assertEqual(rows[0][16], 2)

    def test_quote_side_token_does_not_inherit_base_price(self):
        pair = {
            "chainId": "solana", "pairAddress": "Pair222",
            "baseToken": {"address": "OtherMint"}, "quoteToken": {"address": TOKEN},
            "priceUsd": "2.5", "priceNative": "0.02",
            "liquidity": {"usd": 1000},
        }
        rows = parse_pair(pair, {TOKEN}, self.observed_at)
        self.assertEqual(len(rows), 1)
        self.assertFalse(rows[0][5])
        self.assertIsNone(rows[0][6])
        self.assertIsNone(rows[0][7])
        self.assertEqual(rows[0][8], Decimal("1000"))

    def test_rejects_non_solana_pairs_and_malformed_prices(self):
        pair = {
            "chainId": "ethereum", "pairAddress": "Pair333",
            "baseToken": {"address": TOKEN}, "quoteToken": {"address": QUOTE},
            "priceUsd": "NaN",
        }
        self.assertEqual(parse_pair(pair, {TOKEN}, self.observed_at), [])
        self.assertIsNone(decimal_or_none("NaN", positive=True))
        self.assertIsNone(decimal_or_none("-1"))
        self.assertIsNone(int_or_none(2.5))
        self.assertIsNone(int_or_none(True))
        self.assertEqual(int_or_none(2), 2)


class MarketObserverShadowPriorityTests(unittest.IsolatedAsyncioTestCase):
    async def test_unlabelled_shadow_cohorts_are_prioritized_and_round_robin_polled(self):
        class Conn:
            def __init__(self):
                self.query = ""
                self.params = None
                self.executed = []
            async def execute(self, query, *args):
                self.executed.append((query, args))
            async def fetch(self, query, *args):
                self.query, self.params = query, args
                return [{"mint": TOKEN}]
            def transaction(self):
                return FakeSessionContext(self)
        class Pool:
            def __init__(self):
                self.conn = Conn()
            def acquire(self):
                return FakeSessionContext(self.conn)
        pool = Pool()
        self.assertEqual(await claim_tokens(pool), [TOKEN])
        query = pool.conn.query
        self.assertIn("paper_strategy_observations", query)
        self.assertIn("paper_strategy_shadow_outcomes", query)
        self.assertIn("COALESCE(e.observed_at,e.received_at) >= now()-interval '62 minutes'", query)
        self.assertIn("ORDER BY lane ASC,priority ASC", query)  # batch32 lanes
        self.assertIn("awaiting_engine_input' THEN 0", query)
        self.assertEqual(pool.conn.params[1], 30)
        # Hot due window is 2 s minus the 250 ms boundary-jitter
        # allowance; the period-bound loop caps the actual rate.
        self.assertEqual(pool.conn.params[2], 1750)
        self.assertIn("$3::int * interval '1 millisecond'", query)
        self.assertTrue(any("collector_market_poll_state" in q for q, _ in pool.conn.executed))


class FakeSessionContext:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *args):
        return False


class MarketObserverRuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_pool_runtime_starts_and_cancels_ohlcv_task(self):
        pool = object()
        background = asyncio.create_task(asyncio.sleep(60))
        session = object()
        with patch("collector.market_observer.aiohttp.ClientSession",
                   return_value=FakeSessionContext(session)), \
             patch("collector.market_observer.start_ohlcv_task",
                   new=AsyncMock(return_value=background)) as start_ohlcv, \
             patch("collector.market_observer.claim_tokens",
                   new=AsyncMock(side_effect=asyncio.CancelledError)), \
             patch("collector.market_observer.ensure_learning_calibration_session",
                   new=AsyncMock()) as ensure_learning, \
             patch("collector.market_observer.persist_preselection_observations",
                   new=AsyncMock(return_value=0)) as persist_preselection:
            with self.assertRaises(asyncio.CancelledError):
                await run_with_pool(pool)
        start_ohlcv.assert_awaited_once_with(pool, session)
        ensure_learning.assert_awaited_once_with(pool)
        self.assertTrue(background.cancelled())


class ClaimRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_claim_timeout_does_not_kill_observer_loop(self):
        # asyncpg pool/command timeouts surface as asyncio.TimeoutError.
        calls = {"claim": 0}

        async def flaky_claim(pool):
            calls["claim"] += 1
            if calls["claim"] == 1:
                raise asyncio.TimeoutError("pool acquire timed out")
            return []

        async def _noop():
            return None

        fake_task = asyncio.create_task(_noop())
        await fake_task  # a finished real task: cancel() is a no-op, awaiting it is fine
        with (
            patch("collector.market_observer.claim_tokens", side_effect=flaky_claim),
            patch("collector.market_observer.ensure_learning_calibration_session",
                  new=AsyncMock()),
            patch("collector.market_observer.start_ohlcv_task",
                  new=AsyncMock(return_value=fake_task)),
            patch("collector.market_observer.persist_preselection_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_ohlcv_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.CLAIM_RETRY_DELAY_SECONDS", 0.01),
            patch("collector.market_observer.POLL_INTERVAL_SECONDS", 0.01),
        ):
            # The loop must survive the failed claim and keep polling; the
            # only way out is the wait_for timeout, i.e. the loop is alive.
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(run_with_pool(object()), timeout=0.5)
        self.assertGreaterEqual(calls["claim"], 2)


if __name__ == "__main__":
    unittest.main()


class MarketObserverWatchConstraintTests(unittest.IsolatedAsyncioTestCase):
    async def test_bootstrap_watch_uses_non_research_decision_mode(self):
        class Conn:
            def __init__(self):
                self.executed = []
            async def execute(self, query, *args):
                self.executed.append((query, args))
            async def fetchval(self, query, *args):
                return "3ecb9ccb-2aa4-458d-ae24-fccfcf8c9d05"
            async def fetch(self, query, *args):
                return [{
                    "mint": TOKEN, "candidate_state": "blocked", "preselection_score": 35,
                    "dual_provider_flow_events": 0, "unique_buyers_5m": 0,
                    "unique_sellers_5m": 0, "candles_1m_count": 0, "market_data_age_ms": 1000,
                    "missing_evidence": [], "readiness_evidence": {},
                    "snapshot_id": 501, "pair_address": "Pair501",
                    "price_usd": Decimal("0.001"), "liquidity_usd": Decimal("1000"),
                    "volume_m5_usd": Decimal("10"), "buys_m5": 1, "sells_m5": 0,
                    "observed_at": datetime(2026, 12, 4, tzinfo=timezone.utc),
                }]
            def transaction(self):
                return FakeSessionContext(self)
        class Pool:
            def __init__(self):
                self.conn = Conn()
            def acquire(self):
                return FakeSessionContext(self.conn)
        pool = Pool()
        inserted = await __import__(
            "collector.market_observer", fromlist=["persist_preselection_observations"]
        ).persist_preselection_observations(pool)
        self.assertEqual(inserted, 1)
        inserts = [q for q, _ in pool.conn.executed if "INSERT INTO paper_" in q]
        self.assertEqual(len(inserts), 2)
        for query in inserts:
            self.assertIn("'Watch',$4,FALSE,0,7", query)



class PeriodBoundHotLaneTests(unittest.IsolatedAsyncioTestCase):
    def test_period_sleep_is_remainder_never_negative(self):
        self.assertAlmostEqual(
            period_sleep_seconds(100.0, 2.0, now_monotonic=100.5), 1.5)
        self.assertEqual(
            period_sleep_seconds(100.0, 2.0, now_monotonic=103.0), 0.0)

    async def test_loop_period_bound_and_observed_at_at_fetch_start(self):
        # Work (fetch) takes ~80 ms of a 200 ms period: the next
        # claim must start ~200 ms after the previous period start,
        # not 200 ms after the work finished. observed_at is stamped
        # before the fetch starts, so source lag is honest.
        import time as time_module

        claim_starts = []
        fetch_starts = []
        persisted = []

        async def fake_claim(pool):
            claim_starts.append(time_module.monotonic())
            if len(claim_starts) >= 3:
                raise asyncio.CancelledError
            return [TOKEN]

        async def fake_fetch(session, mints):
            fetch_starts.append(datetime.now(timezone.utc))
            await asyncio.sleep(0.08)
            return []

        async def fake_persist(pool, mints, pairs, observed_at):
            persisted.append(observed_at)
            return 0

        async def _noop():
            return None

        fake_task = asyncio.create_task(_noop())
        await fake_task
        with (
            patch("collector.market_observer.aiohttp.ClientSession",
                  return_value=FakeSessionContext(object())),
            patch("collector.market_observer.claim_tokens", side_effect=fake_claim),
            patch("collector.market_observer.fetch_pairs", side_effect=fake_fetch),
            patch("collector.market_observer.persist_batch", side_effect=fake_persist),
            patch("collector.market_observer.ensure_learning_calibration_session",
                  new=AsyncMock()),
            patch("collector.market_observer.start_ohlcv_task",
                  new=AsyncMock(return_value=fake_task)),
            patch("collector.market_observer.persist_preselection_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_ohlcv_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.POLL_INTERVAL_SECONDS", 0.2),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await run_with_pool(object())
        self.assertEqual(len(persisted), 2)
        for observed_at, fetch_start in zip(persisted, fetch_starts):
            self.assertLessEqual(observed_at, fetch_start)
        period = claim_starts[1] - claim_starts[0]
        self.assertGreaterEqual(period, 0.19)
        # Period-bound: well under period + work (0.28 s).
        self.assertLess(period, 0.25)

class IndexPredicateAndDecouplingTests(unittest.TestCase):
    def test_preselection_dedup_repeats_partial_index_predicate(self):
        # Migration 119 partial index is unusable unless the query
        # repeats evidence ? 'bootstrap_snapshot_id' verbatim.
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.persist_preselection_observations)
        self.assertIn("o.evidence ? 'bootstrap_snapshot_id'", source)

    def test_snapshot_loop_does_not_run_shadow_or_preselection_inline(self):
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.run_with_pool)
        self.assertIn("_preselection_loop", source)
        self.assertIn("_shadow_label_loop", source)
        self.assertNotIn("label_matured_observations(pool)", source)
        self.assertNotIn("persist_preselection_observations(pool)", source)

    def test_quality_index_migration_registered(self):
        from collector.migrate import CONCURRENT_INDEX_MIGRATIONS
        self.assertEqual(
            CONCURRENT_INDEX_MIGRATIONS.get("121_shadow_quality_window_index.sql"),
            "idx_shadow_outcomes_quality_window",
        )

    def test_preselection_selection_is_two_phase_materialized(self):
        # Regression (2027-01-01): the single-statement lateral +
        # anti-join form stopped finishing inside the pool's 15 s
        # command timeout once the snapshot/observation tables grew
        # to multi-GB size, and paper_decisions froze from
        # 2026-12-31 11:48 UTC. The selection must materialise the
        # bounded top-by-score window first, then dedup against it.
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.persist_preselection_observations)
        self.assertIn("WITH ranked AS MATERIALIZED", source)
        self.assertIn("FROM ranked r", source)
        self.assertIn("limit * 5", source)

    def test_preselection_lateral_does_not_reference_its_own_alias(self):
        # Regression (2027-01-01, found in production minutes after
        # the two-phase deploy): the lateral subquery selected
        # s.sells_m5, referencing its own alias inside its own
        # definition -- Postgres 42P01, surfaced by asyncpg as
        # UndefinedTableError. Only the outer ranked SELECT may use
        # the s. prefix for that column.
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.persist_preselection_observations)
        self.assertEqual(source.count("s.sells_m5"), 1)
        self.assertIn("buys_m5,sells_m5,observed_at", source)

    def test_opportunity_age_sampler_is_supervised_by_observer(self):
        # Regression (2027-01-01): the opportunity-age sampler ran
        # as an unsupervised standalone process and died on
        # 2026-12-29, silently ending the simultaneity series. The
        # observer must run it as one of its own decoupled loops.
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.run_with_pool)
        self.assertIn("_opportunity_age_loop", source)
        loop_source = inspect.getsource(market_observer._opportunity_age_loop)
        self.assertIn("sample_opportunity_age", loop_source)

    def test_preselection_lock_does_not_collide_with_gecko_claim(self):
        import inspect
        from collector import market_observer
        source = inspect.getsource(market_observer.persist_preselection_observations)
        self.assertIn("731984214", source)
        self.assertNotIn("731984211)", source)


class DexScreener429BackoffTests(unittest.IsolatedAsyncioTestCase):
    def test_backoff_doubles_caps_and_honours_retry_after_as_floor(self):
        self.assertEqual(dexscreener_429_backoff_seconds(1), 60.0)
        self.assertEqual(dexscreener_429_backoff_seconds(2), 120.0)
        self.assertEqual(dexscreener_429_backoff_seconds(3), 240.0)
        self.assertEqual(dexscreener_429_backoff_seconds(99), 900.0)
        # Retry-After extends, never shortens, the exponential delay.
        self.assertEqual(dexscreener_429_backoff_seconds(1, 300.0), 300.0)
        self.assertEqual(dexscreener_429_backoff_seconds(3, 5.0), 240.0)
        self.assertEqual(dexscreener_429_backoff_seconds(1, 99999.0), 900.0)

    def test_retry_after_parsing_seconds_date_and_garbage(self):
        self.assertEqual(dexscreener_retry_after_seconds("120"), 120.0)
        self.assertEqual(dexscreener_retry_after_seconds("99999"), 900.0)
        self.assertIsNone(dexscreener_retry_after_seconds(None))
        self.assertIsNone(dexscreener_retry_after_seconds("soon"))
        now = datetime(2026, 12, 23, tzinfo=timezone.utc)
        self.assertEqual(
            dexscreener_retry_after_seconds(
                "Wed, 23 Dec 2026 00:02:00 GMT", now=now),
            120.0)

    async def test_fetch_pairs_429_raises_rate_limited_with_retry_after(self):
        class Response:
            status = 429
            headers = {"Retry-After": "180"}

        class Session:
            def get(self, url, headers=None):
                return FakeSessionContext(Response())

        with self.assertRaises(DexScreenerRateLimited) as ctx:
            await fetch_pairs(Session(), [TOKEN])
        self.assertEqual(ctx.exception.retry_after_seconds, 180.0)

    async def test_loop_backs_off_instead_of_retrying_next_period(self):
        # First fetch 429s: the loop must sleep the backoff, not the
        # 2 s period, before claiming again. Backoff base is patched
        # small so the test stays fast; the shape is what matters.
        import time as time_module

        claim_starts = []

        async def fake_claim(pool):
            claim_starts.append(time_module.monotonic())
            if len(claim_starts) >= 2:
                raise asyncio.CancelledError
            return [TOKEN]

        async def fake_fetch(session, mints):
            raise DexScreenerRateLimited(None)

        async def _noop():
            return None

        fake_task = asyncio.create_task(_noop())
        await fake_task
        with (
            patch("collector.market_observer.aiohttp.ClientSession",
                  return_value=FakeSessionContext(object())),
            patch("collector.market_observer.claim_tokens", side_effect=fake_claim),
            patch("collector.market_observer.fetch_pairs", side_effect=fake_fetch),
            patch("collector.market_observer.mark_batch_error",
                  new=AsyncMock()),
            patch("collector.market_observer.ensure_learning_calibration_session",
                  new=AsyncMock()),
            patch("collector.market_observer.start_ohlcv_task",
                  new=AsyncMock(return_value=fake_task)),
            patch("collector.market_observer.persist_preselection_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.label_matured_ohlcv_observations",
                  new=AsyncMock(return_value=0)),
            patch("collector.market_observer.POLL_INTERVAL_SECONDS", 0.01),
            patch("collector.market_observer.DEXSCREENER_429_BASE_BACKOFF_SECONDS",
                  0.3),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await run_with_pool(object())
        self.assertEqual(len(claim_starts), 2)
        self.assertGreaterEqual(claim_starts[1] - claim_starts[0], 0.29)
