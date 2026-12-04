import unittest
from datetime import datetime, timezone, timedelta
from decimal import Decimal

from collector.paper_quote_contract import (
    PaperQuoteContractError,
    assess_round_trip,
)


class PaperQuoteContractTests(unittest.TestCase):
    def observation(self):
        return {
            "mint": "TokenMintExample",
            "quote_provider": "jupiter_swap_v2_order",
            "observed_at": datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc),
            "quote_only": True,
            "transaction_built": False,
            "simulated": False,
            "network_fees_complete": True,
            "transfer_fee_complete": True,
            "execution_ready": False,
            "buy": {
                "in_amount": "100000000",
                "out_amount": "2000000000",
                "router": "metis",
                "price_impact_pct": "0.1",
                "signature_fee_lamports": 5000,
                "priority_fee_lamports": 10000,
                "rent_fee_lamports": 0,
            },
            "sell": {
                "in_amount": "2000000000",
                "out_amount": "102000000",
                "router": "metis",
                "price_impact_pct": "0.1",
                "signature_fee_lamports": 5000,
                "priority_fee_lamports": 10000,
                "rent_fee_lamports": 0,
            },
        }

    def assess(self, observation=None, **kwargs):
        return assess_round_trip(
            observation or self.observation(),
            expected_size_lamports=100_000_000,
            token_decimals=9,
            token_decimals_verified=True,
            transfer_fee_complete=True,
            now=kwargs.pop("now", datetime(2026, 12, 3, 12, 0, 5, tzinfo=timezone.utc)),
            **kwargs,
        )

    def test_exact_round_trip_is_indicative_not_execution_authorized(self):
        result = self.assess()
        self.assertTrue(result.indicative_only)
        self.assertFalse(result.entry_eligible)
        self.assertEqual(result.buy_output_raw, result.sell_input_raw)
        self.assertEqual(result.route_return_pct, Decimal("2"))
        self.assertIn("execution_readiness_not_proven", result.reasons)

    def test_rejects_mismatched_notional_and_sell_quantity(self):
        payload = self.observation()
        payload["buy"]["in_amount"] = "99999999"
        with self.assertRaisesRegex(PaperQuoteContractError, "buy_notional_mismatch"):
            self.assess(payload)
        payload = self.observation()
        payload["sell"]["in_amount"] = "1999999999"
        with self.assertRaisesRegex(PaperQuoteContractError, "sell_quantity_mismatch"):
            self.assess(payload)

    def test_rejects_stale_quotes_and_unverified_decimals(self):
        payload = self.observation()
        with self.assertRaisesRegex(PaperQuoteContractError, "quote_stale_or_future"):
            self.assess(payload, now=datetime(2026, 12, 3, 12, 1, tzinfo=timezone.utc))
        with self.assertRaisesRegex(PaperQuoteContractError, "token_decimals_unverified"):
            assess_round_trip(
                payload, expected_size_lamports=100_000_000,
                token_decimals=None, token_decimals_verified=False,
                transfer_fee_complete=False,
                now=datetime(2026, 12, 3, 12, 0, 5, tzinfo=timezone.utc),
            )

    def test_large_negative_price_impact_is_rejected(self):
        payload = self.observation()
        payload["buy"]["price_impact_pct"] = "-2.5"
        result = self.assess(payload)
        self.assertIn("route_impact_exceeds_limit", result.reasons)
        self.assertLess(result.stressed_net_return_pct, Decimal("0"))

    def test_missing_fee_or_transfer_tax_keeps_gate_closed(self):
        payload = self.observation()
        payload["buy"]["rent_fee_lamports"] = None
        result = self.assess(payload)
        self.assertFalse(result.entry_eligible)
        self.assertIn("network_fees_incomplete", result.reasons)
        result = assess_round_trip(
            self.observation(), expected_size_lamports=100_000_000,
            token_decimals=9, token_decimals_verified=True,
            transfer_fee_complete=False,
            now=datetime(2026, 12, 3, 12, 0, 5, tzinfo=timezone.utc),
        )
        self.assertFalse(result.entry_eligible)
        self.assertIn("token_transfer_fees_unverified", result.reasons)


if __name__ == "__main__":
    unittest.main()
