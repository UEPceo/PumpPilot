import unittest
from decimal import Decimal

from collector.api import WRAPPED_SOL_MINT, _sol_market_metrics


class StrategyInputSolMarketMetricTests(unittest.TestCase):
    def test_derives_sol_liquidity_and_market_cap_only_for_wrapped_sol_pairs(self):
        market = {
            "target_is_base": True,
            "quote_token_address": WRAPPED_SOL_MINT,
            "price_native": "0.000002",
            "liquidity_quote": "18.5",
        }
        authority = {"supply_raw": "1000000000000000", "decimals": 6}
        metrics = _sol_market_metrics(market, authority)
        self.assertEqual(Decimal(metrics["liquidity_sol"]), Decimal("18.5"))
        self.assertEqual(Decimal(metrics["market_cap_sol"]), Decimal("2000"))
        self.assertEqual(Decimal(metrics["price_sol"]), Decimal("0.000002"))

    def test_does_not_convert_usdc_quote_values_to_sol(self):
        metrics = _sol_market_metrics({
            "quote_token_address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
            "price_native": "0.2",
            "liquidity_quote": "10000",
        }, {"supply_raw": "1000000", "decimals": 6})
        self.assertIsNone(metrics["liquidity_sol"])
        self.assertIsNone(metrics["market_cap_sol"])
        self.assertIsNone(metrics["price_sol"])

    def test_does_not_invert_pair_when_target_is_quote_asset(self):
        metrics = _sol_market_metrics({
            "target_is_base": False,
            "quote_token_address": WRAPPED_SOL_MINT,
            "price_native": "0.01",
            "liquidity_quote": "5",
        }, {"supply_raw": "1000000", "decimals": 6})
        self.assertIsNone(metrics["liquidity_sol"])
        self.assertIsNone(metrics["market_cap_sol"])
        self.assertIsNone(metrics["price_sol"])

    def test_market_cap_remains_missing_without_dual_provider_supply(self):
        metrics = _sol_market_metrics({
            "target_is_base": True,
            "quote_token_address": WRAPPED_SOL_MINT,
            "price_native": "0.01",
            "liquidity_quote": "5",
        }, None)
        self.assertEqual(metrics["liquidity_sol"], "5")
        self.assertIsNone(metrics["market_cap_sol"])


if __name__ == "__main__":
    unittest.main()
