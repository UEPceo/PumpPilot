import unittest

from collector.jupiter_route_quotes import JupiterQuoteError, parse_order_quote


class JupiterOrderQuoteTests(unittest.TestCase):
    def payload(self):
        return {
            "transaction": None,
            "inAmount": "100000000",
            "outAmount": "123456789",
            "router": "metis",
            "priceImpactPct": "0.0125",
            "feeBps": 50,
            "feeMint": "So11111111111111111111111111111111111111112",
            "routePlan": [{"swapInfo": {"label": "PumpSwap"}}],
        }

    def test_parses_quote_only_response_and_impact_fraction(self):
        quote = parse_order_quote(self.payload(), "100000000")
        self.assertEqual(quote["out_amount"], "123456789")
        self.assertEqual(quote["route_labels"], ["PumpSwap"])
        self.assertEqual(quote["price_impact_pct"], "1.2500")
        self.assertEqual(quote["fee_bps"], 50)

    def test_rejects_transaction_or_input_mismatch(self):
        payload = self.payload()
        payload["transaction"] = "base64-unsigned-transaction"
        with self.assertRaisesRegex(JupiterQuoteError, "unexpected_transaction_without_taker"):
            parse_order_quote(payload, "100000000")
        payload = self.payload()
        with self.assertRaisesRegex(JupiterQuoteError, "quote_input_amount_mismatch"):
            parse_order_quote(payload, "200000000")

    def test_rejects_missing_route_and_invalid_impact(self):
        payload = self.payload()
        payload["routePlan"] = []
        with self.assertRaisesRegex(JupiterQuoteError, "route_plan_missing"):
            parse_order_quote(payload, "100000000")
        payload = self.payload()
        payload["priceImpactPct"] = "1.01"
        with self.assertRaisesRegex(JupiterQuoteError, "price_impact_out_of_range"):
            parse_order_quote(payload, "100000000")


if __name__ == "__main__":
    unittest.main()
