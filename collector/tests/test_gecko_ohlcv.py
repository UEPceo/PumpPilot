import unittest
from datetime import datetime, timezone
from decimal import Decimal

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


class FakeContent:
    async def read(self, limit):
        return b"<html>temporary upstream challenge</html>"


class FakeResponse:
    status = 200
    headers = {"Content-Type": "text/html"}
    content = FakeContent()

    def raise_for_status(self):
        return None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeSession:
    def get(self, *args, **kwargs):
        return FakeResponse()


class GeckoFetchDiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_json_error_includes_safe_response_context(self):
        with self.assertRaisesRegex(RuntimeError, "gecko_invalid_json_status_200_content_type_text/html"):
            await fetch_ohlcv(FakeSession(), "Pool1")


if __name__ == "__main__":
    unittest.main()
