import asyncio
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from collector.gecko_ohlcv import parse_ohlcv_rows, _positive_decimal, fetch_ohlcv, run_ohlcv_loop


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

        with (
            patch("collector.gecko_ohlcv.claim_next_pair", side_effect=flaky_claim),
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
            return ("Mint1", "Pair1") if calls["claim"] == 1 else None

        async def flaky_reserve(pool):
            calls["reserve"] += 1
            raise asyncio.TimeoutError("pool acquire timed out")

        with (
            patch("collector.gecko_ohlcv.claim_next_pair", side_effect=flaky_claim),
            patch("collector.gecko_ohlcv.reserve_global_request_slot",
                  side_effect=flaky_reserve),
            patch("collector.gecko_ohlcv.CLAIM_RETRY_DELAY_SECONDS", 0.01),
        ):
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(run_ohlcv_loop(object(), object()), timeout=0.5)
        self.assertEqual(calls["reserve"], 1)
        self.assertGreaterEqual(calls["claim"], 2)


if __name__ == "__main__":
    unittest.main()
