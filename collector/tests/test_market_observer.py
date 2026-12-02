import unittest
from datetime import datetime, timezone
from decimal import Decimal

from collector.market_observer import decimal_or_none, int_or_none, parse_pair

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


if __name__ == "__main__":
    unittest.main()
