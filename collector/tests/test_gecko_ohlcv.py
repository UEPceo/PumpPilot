import asyncio
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from collector.gecko_ohlcv import (
    parse_ohlcv_rows, _positive_decimal, fetch_ohlcv, run_ohlcv_loop,
    retry_after_seconds, _rate_limit_delay, parse_ohlcv_rows_with_quality,
)


class GeckoOhlcvTests(unittest.TestCase):
    def setUp(self):
        self.fetched = datetime(2026, 12, 2, 12, 5, tzinfo=timezone.utc)

    def test_parses_valid_rows_and_sorts_chronologically(self):
        body = {"data": {"attributes": {"ohlcv_list": [
            [1796212860, "1.2", "1.4", "1.1", "1.3", "1000"],
            [1796212800, "1.0", "1.3", "0.9", "1.2", "800"],
        ]}}}
        rows = parse_ohlcv_rows(body, pair_address="Pair1", token_mint="Mint1",
                                fetched_at=self.fetched)
        self.assertEqual(len(rows), 2)
        self.assertLess(rows[0][3], rows[1][3])
        self.assertEqual(rows[0][4], Decimal("1.0"))
        self.assertEqual(rows[0][8], Decimal("800"))
        self.assertEqual(rows[0][9], "geckoterminal")
        self.assertEqual(rows[0][2], 60)

    def test_rejects_bad_ohlc_relationships_and_non_finite_values(self):
        body = {"data": {"attributes": {"ohlcv_list": [
            [1796212800, "1.0", "0.8", "0.9", "1.2", "10"],
            [1796212860, "NaN", "1.4", "1.1", "1.3", "10"],
            [1796212920, "1.0", "1.4", "1.1", "1.3", "NaN"],
            [1796212980, "1.0", "1.4", "1.1", "1.3", "-1"],
            ["bad", "1", "1", "1", "1", "1"],
        ]}}}
        self.assertEqual(parse_ohlcv_rows(body, pair_address="Pair1", token_mint="Mint1",
                                          fetched_at=self.fetched), [])

    def test_deduplicates_timestamps_and_rejects_wrong_response_shape(self):
        row = [1796212800, "1.0", "1.2", "0.9", "1.1", "10"]
        body = {"data": {"attributes": {"ohlcv_list": [row, row]}}}
        parsed = parse_ohlcv_rows(body, pair_address="Pair1", token_mint="Mint1",
                                  fetched_at=self.fetched)
        self.assertEqual(len(parsed), 1)
        with self.assertRaises(ValueError):
            parse_ohlcv_rows({}, pair_address="Pair1", token_mint="Mint1",
                             fetched_at=self.fetched)

    def test_quality_report_counts_invalid_rows_and_keeps_valid_rows(self):
        body = {"data": {"attributes": {"ohlcv_list": [
            [1796212800, "1.0", "1.2", "0.9", "1.1", "10"],
            [1796212861, "1.0", "1.2", "0.9", "1.1", "10"],
            [1796213160, "1.0", "1.2", "0.9", "1.1", "10"],
            ["bad", "1", "1", "1", "1", "1"],
            ["short"],
        ]}}}
        rows, quality = parse_ohlcv_rows_with_quality(
            body, pair_address="Pair1", token_mint="Mint1", fetched_at=self.fetched,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(quality.raw_rows, 5)
        self.assertEqual(quality.accepted_rows, 1)
        self.assertEqual(quality.invalid_timestamp, 2)
        self.assertEqual(quality.future_timestamp, 1)
        self.assertEqual(quality.malformed_shape, 1)
        self.assertEqual(quality.rejected_rows, 4)
        self.assertEqual(quality.status, "partial")

    def test_conflicting_duplicate_timestamp_is_removed_not_arbitrarily_selected(self):
        first = [1796212800, "1.0", "1.2", "0.9", "1.1", "10"]
        conflict = [1796212800, "1.0", "1.3", "0.9", "1.2", "11"]
        body = {"data": {"attributes": {"ohlcv_list": [first, conflict]}}}
        rows, quality = parse_ohlcv_rows_with_quality(
            body, pair_address="Pair1", token_mint="Mint1", fetched_at=self.fetched,
        )
        self.assertEqual(rows, [])
        self.assertEqual(quality.duplicate_timestamp, 1)
        self.assertEqual(quality.conflicting_duplicate_timestamp, 1)
        self.assertEqual(quality.status, "partial")

    def test_identical_duplicate_timestamp_is_deduplicated_without_quality_failure(self):
        row = [1796212800, "1.0", "1.2", "0.9", "1.1", "10"]
        body = {"data": {"attributes": {"ohlcv_list": [row, row]}}}
        rows, quality = parse_ohlcv_rows_with_quality(
            body, pair_address="Pair1", token_mint="Mint1", fetched_at=self.fetched,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(quality.duplicate_timestamp, 1)
        self.assertEqual(quality.rejected_rows, 0)
        self.assertEqual(quality.status, "ok")

    def test_retry_after_parses_seconds_and_http_dates_with_bounds(self):
        now = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(retry_after_seconds("120"), 120.0)
        self.assertEqual(retry_after_seconds("99999"), 900.0)
        self.assertEqual(
            retry_after_seconds("Wed, 02 Dec 2026 12:02:00 GMT", now=now),
            120.0,
        )
        self.assertEqual(retry_after_seconds("invalid", now=now), 60.0)
        self.assertEqual(_rate_limit_delay(RuntimeError(
            "gecko_transient_http_429_retry_after_240"
        )), 240.0)
        self.assertEqual(_rate_limit_delay(RuntimeError(
            "gecko_transient_http_429"
        )), 60.0)

    def test_positive_decimal_rejects_nan_and_zero(self):
        self.assertIsNone(_positive_decimal("NaN"))
        self.assertIsNone(_positive_decimal("0"))
        self.assertEqual(_positive_decimal("1.25"), Decimal("1.25"))
        self.assertIsNone(_positive_decimal("1e30"))

    def test_parses_provider_filled_empty_intervals(self):
        # GeckoTerminal fills no-trade minutes with O=H=L=C=previous close
        # and volume 0 when include_empty_intervals=true; those rows must
        # survive parsing or every quiet minute breaks contiguity.
        body = {"data": {"attributes": {"ohlcv_list": [
            [1796212800, "1.0", "1.3", "0.9", "1.2", "800"],
            [1796212860, "1.2", "1.2", "1.2", "1.2", "0"],
            [1796212920, "1.2", "1.2", "1.2", "1.2", "0"],
        ]}}}
        rows = parse_ohlcv_rows(body, pair_address="Pair1", token_mint="Mint1",
                                fetched_at=self.fetched)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[1][8], Decimal("0"))
        self.assertEqual(rows[2][8], Decimal("0"))


class _FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class _FakeConn:
    def __init__(self):
        self.statements = []
        self.executemany_calls = []

    def transaction(self):
        return _FakeTransaction()

    async def execute(self, sql, *args):
        self.statements.append((sql, args))

    async def executemany(self, sql, args):
        self.executemany_calls.append((sql, list(args)))

    async def fetchrow(self, sql, *args):
        self.statements.append((sql, args))
        return None


class _FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _FakeAcquire(self.conn)


class GeckoOhlcvSchedulingTests(unittest.IsolatedAsyncioTestCase):
    def _reload_with_env(self, env):
        import importlib
        import os
        import collector.gecko_ohlcv as module
        with patch.dict(os.environ, env, clear=True):
            importlib.reload(module)
        return module

    def test_min_interval_defaults_to_thirteen_seconds_and_floor_is_twelve(self):
        import importlib
        module = self._reload_with_env({"GECKO_MIN_REQUEST_INTERVAL_SECONDS": "1"})
        try:
            self.assertEqual(module.MIN_REQUEST_INTERVAL_SECONDS, 12.0)
        finally:
            importlib.reload(module)
        module = self._reload_with_env({})
        try:
            self.assertEqual(module.MIN_REQUEST_INTERVAL_SECONDS, 13.0)
            self.assertEqual(module.POLL_INTERVAL_SECONDS, 120)
            self.assertEqual(module.COLD_POLL_INTERVAL_SECONDS, 180)
        finally:
            importlib.reload(module)

    def test_is_rate_limited_only_matches_429(self):
        from collector.gecko_ohlcv import _is_rate_limited
        self.assertTrue(_is_rate_limited(RuntimeError("gecko_transient_http_429")))
        self.assertFalse(_is_rate_limited(RuntimeError("gecko_transient_http_500")))
        self.assertFalse(_is_rate_limited(ValueError("gecko_transient_http_429")))

    async def test_claim_next_pair_uses_tiered_refresh_intervals(self):
        import collector.gecko_ohlcv as module
        from collector.gecko_ohlcv import claim_next_pair
        conn = _FakeConn()
        self.assertIsNone(await claim_next_pair(_FakePool(conn)))
        sql, args = conn.statements[-1]
        self.assertIn("CASE WHEN c.priority <= 1", sql)
        # Ready candidates are the hot tier; awaiting-evidence joins tier 2
        # only once mature, younger pairs stay cold so they cannot starve
        # mature refresh under the measured ~5/min provider ceiling.
        self.assertIn(
            "CASE WHEN q.candidate_state='awaiting_engine_input' THEN 1",
            sql,
        )
        self.assertIn("interval '29 minutes'", sql)
        # Shared sticky-pair lateral in every branch: a pair with
        # persisted candles wins over a liquidity flip. Five
        # branches since batch 60 added the graduated-shadow one.
        self.assertEqual(sql.count("sticky.candle_count>0"), 5)
        self.assertIn("DISTINCT ON (pair_address)", sql)
        self.assertIn("ORDER BY pair_address,observed_at DESC", sql)
        # Bounded cold rotation: rank over the collapsed candidate
        # set (not over snapshot rows), cold tier capped by $3.
        self.assertIn("PARTITION BY c.priority,c.subpriority", sql)
        self.assertNotIn("PARTITION BY pair_address", sql)
        # Tier-2 rotation capped too (2026-12-23 batch 3).
        self.assertIn("c.priority = 1 AND c.tier_rank <= 2", sql)
        self.assertIn("c.priority = 2 AND c.tier_rank <= $4::int", sql)
        self.assertIn("c.priority = 3 AND c.tier_rank <= $3::int", sql)
        self.assertIn("$2", sql)
        self.assertEqual(
            args,
            (module.POLL_INTERVAL_SECONDS, module.COLD_POLL_INTERVAL_SECONDS,
             module.COLD_ROTATION_MAX_PAIRS,
             module.TIER2_ROTATION_MAX_PAIRS,
             module.ERROR_RETRY_DUE_SECONDS),
        )
        # 180 s cold cycle / 13 s pacing ~= 13 slots: cap stays
        # completable inside the due window.
        self.assertLessEqual(module.COLD_ROTATION_MAX_PAIRS, 13)

    def test_claim_sql_includes_graduated_shadow_cold_subtier(self):
        import collector.gecko_ohlcv as module
        sql = module.CLAIM_NEXT_PAIR_SQL
        # Batch 60: graduated shadow pairs ride the cold class in
        # their own (3,1) partition, only while the M3 window is
        # open, under the same cold cap and due cadence.
        self.assertIn("paper_graduated_shadow_mode", sql)
        self.assertIn("3 AS priority, 1 AS subpriority", sql)
        self.assertIn("volume_h1_usd >= 10000", sql)
        self.assertIn("dex_id='pumpswap'", sql)

    def test_sticky_best_pair_sql_is_shared_and_sticky(self):
        from collector.gecko_ohlcv import sticky_best_pair_sql

        sql = sticky_best_pair_sql("$1")
        self.assertIn("WITH recent AS MATERIALIZED", sql)
        self.assertIn("token_mint=$1", sql)
        self.assertIn("sticky.token_mint=$1", sql)
        self.assertIn("sticky.candle_count>0", sql)
        # Sticky first, then the previous liquidity ordering.
        self.assertLess(
            sql.index("(sticky.pair_address IS NOT NULL) DESC"),
            sql.index("latest_pairs.liquidity_usd DESC"),
        )
        correlated = sticky_best_pair_sql("q.mint")
        self.assertIn("token_mint=q.mint", correlated)
        self.assertIn("sticky.token_mint=q.mint", correlated)

    async def test_rate_limit_backoff_pushes_shared_budget_by_one_slot(self):
        import collector.gecko_ohlcv as module
        from collector.gecko_ohlcv import delay_global_request_slot
        conn = _FakeConn()
        await delay_global_request_slot(_FakePool(conn), module.MIN_REQUEST_INTERVAL_SECONDS)
        sql, args = conn.statements[-1]
        self.assertIn("collector_provider_rate_limits", sql)
        self.assertIn("next_request_at", sql)
        self.assertEqual(args, (module.MIN_REQUEST_INTERVAL_SECONDS,))
        self.assertIn("now() +", sql)
        self.assertIn("GREATEST(", sql)

    async def test_persist_refreshes_forming_candle_values_but_not_closed_ones(self):
        from collector.gecko_ohlcv import persist_ohlcv
        fetched = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
        forming_opened = datetime(2026, 12, 2, 11, 59, tzinfo=timezone.utc)
        closed_opened = datetime(2026, 12, 2, 11, 58, tzinfo=timezone.utc)
        candles = [
            ("Pair1", "Mint1", 60, closed_opened,
             Decimal("1.0"), Decimal("1.3"), Decimal("0.9"), Decimal("1.2"),
             Decimal("800"), "geckoterminal", fetched, "{}"),
            ("Pair1", "Mint1", 60, forming_opened,
             Decimal("1.2"), Decimal("1.4"), Decimal("1.1"), Decimal("1.3"),
             Decimal("1000"), "geckoterminal", fetched, "{}"),
        ]
        conn = _FakeConn()
        from collector.gecko_ohlcv import OhlcvParseQuality
        quality = OhlcvParseQuality(
            raw_rows=3, accepted_rows=2, malformed_shape=0, invalid_timestamp=0,
            future_timestamp=0, invalid_ohlcv=1, duplicate_timestamp=0,
            conflicting_duplicate_timestamp=0,
        )
        self.assertEqual(await persist_ohlcv(_FakePool(conn), "Mint1", "Pair1",
                                             candles, fetched, quality), 2)
        self.assertEqual(len(conn.executemany_calls), 1)
        status_args = conn.statements[-1][1]
        self.assertEqual(status_args[3], "partial")
        self.assertEqual(status_args[4], "invalid_rows=1/3;conflicting_duplicates=0")
        sql, rows = conn.executemany_calls[0]
        self.assertEqual(rows, candles)
        # The candle still in formation at fetch time gets fresh OHLCV
        # values; a closed candle keeps its immutable values.
        for column in ("open_usd", "high_usd", "low_usd", "close_usd", "volume_usd"):
            self.assertIn(f"{column}=CASE WHEN", sql)
        normalized = " ".join(sql.split())
        self.assertIn(
            "candle_opened_at + (collector_ohlcv_candles.timeframe_seconds "
            "* interval '1 second') > EXCLUDED.fetched_at",
            normalized,
        )
        self.assertIn("fetched_at=EXCLUDED.fetched_at", sql)
        self.assertIn("raw_payload=EXCLUDED.raw_payload", sql)
        self.assertIn("WHERE collector_ohlcv_candles.provider=EXCLUDED.provider", sql)


class FakeContent:
    def __init__(self, chunks):
        self.chunks = iter(chunks)

    async def read(self, limit):
        return next(self.chunks, b"")


class FakeResponse:
    def __init__(self, chunks, content_type="application/json", status=200):
        self.status = status
        self.headers = {"Content-Type": content_type}
        self.content = FakeContent(chunks)

    def raise_for_status(self):
        return None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeSession:
    def __init__(self, response):
        self.response = response

    def get(self, *args, **kwargs):
        return self.response


class GeckoFetchDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_json_error_includes_safe_response_context(self):
        response = FakeResponse(
            [b"<html>temporary upstream challenge</html>"],
            content_type="text/html",
        )
        with self.assertRaisesRegex(RuntimeError, "gecko_invalid_json_status_200_content_type_text/html"):
            await fetch_ohlcv(FakeSession(response), "Pool1")

    async def test_reads_full_json_response_across_multiple_chunks(self):
        payload = b'{"data":{"attributes":{"ohlcv_list":[]}}}'
        response = FakeResponse([payload[:9], payload[9:21], payload[21:]])
        result = await fetch_ohlcv(FakeSession(response), "Pool1")
        self.assertEqual(result, {"data": {"attributes": {"ohlcv_list": []}}})


class ClaimRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_claim_timeout_does_not_kill_ohlcv_loop(self):
        # asyncpg pool/command timeouts surface as asyncio.TimeoutError.
        calls = {"claim": 0}

        async def flaky_claim(pool):
            calls["claim"] += 1
            if calls["claim"] == 1:
                raise asyncio.TimeoutError("pool acquire timed out")
            return None

        async def reserve_now(pool):
            return datetime.now(timezone.utc)

        with (
            patch("collector.gecko_ohlcv.claim_next_pair", side_effect=flaky_claim),
            patch("collector.gecko_ohlcv.reserve_global_request_slot",
                  side_effect=reserve_now),
            patch("collector.gecko_ohlcv.CLAIM_RETRY_DELAY_SECONDS", 0.01),
        ):
            # The loop must survive the failed claim and keep polling; the
            # only way out is the wait_for timeout, i.e. the loop is alive.
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(run_ohlcv_loop(object(), object()), timeout=0.5)
        self.assertGreaterEqual(calls["claim"], 2)

    async def test_reservation_timeout_does_not_kill_ohlcv_loop(self):
        calls = {"claim": 0, "reserve": 0}

        async def flaky_claim(pool):
            calls["claim"] += 1
            return None

        async def flaky_reserve(pool):
            calls["reserve"] += 1
            if calls["reserve"] == 1:
                raise asyncio.TimeoutError("pool acquire timed out")
            return datetime.now(timezone.utc)

        with (
            patch("collector.gecko_ohlcv.claim_next_pair", side_effect=flaky_claim),
            patch("collector.gecko_ohlcv.reserve_global_request_slot",
                  side_effect=flaky_reserve),
            patch("collector.gecko_ohlcv.CLAIM_RETRY_DELAY_SECONDS", 0.01),
        ):
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(run_ohlcv_loop(object(), object()), timeout=0.5)
        self.assertGreaterEqual(calls["reserve"], 2)
        self.assertGreaterEqual(calls["claim"], 1)


if __name__ == "__main__":
    unittest.main()
