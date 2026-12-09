import importlib
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest import mock

from collector.gecko_ohlcv import parse_ohlcv_rows, _positive_decimal, fetch_ohlcv


class GeckoOhlcvTests(unittest.TestCase):
    def setUp(self):
        self.fetched = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)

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


class _FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class _FakeConn:
    def __init__(self):
        self.statements = []

    def transaction(self):
        return _FakeTransaction()

    async def execute(self, sql, *args):
        self.statements.append((sql, args))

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
        import collector.gecko_ohlcv as module
        with mock.patch.dict(os.environ, env, clear=True):
            importlib.reload(module)
        return module

    def test_min_interval_defaults_to_six_seconds_and_floor_is_six(self):
        module = self._reload_with_env({"GECKO_MIN_REQUEST_INTERVAL_SECONDS": "1"})
        try:
            self.assertEqual(module.MIN_REQUEST_INTERVAL_SECONDS, 6.0)
        finally:
            importlib.reload(module)
        module = self._reload_with_env({})
        try:
            self.assertEqual(module.MIN_REQUEST_INTERVAL_SECONDS, 6.0)
            self.assertEqual(module.POLL_INTERVAL_SECONDS, 60)
            self.assertEqual(module.COLD_POLL_INTERVAL_SECONDS, 600)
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
        self.assertIn("$2", sql)
        self.assertEqual(
            args,
            (module.POLL_INTERVAL_SECONDS, module.COLD_POLL_INTERVAL_SECONDS),
        )

    async def test_rate_limit_backoff_pushes_shared_budget_by_one_slot(self):
        import collector.gecko_ohlcv as module
        from collector.gecko_ohlcv import delay_global_request_slot
        conn = _FakeConn()
        await delay_global_request_slot(_FakePool(conn), module.MIN_REQUEST_INTERVAL_SECONDS)
        sql, args = conn.statements[-1]
        self.assertIn("collector_provider_rate_limits", sql)
        self.assertIn("next_request_at", sql)
        self.assertEqual(args, (module.MIN_REQUEST_INTERVAL_SECONDS,))


if __name__ == "__main__":
    unittest.main()
