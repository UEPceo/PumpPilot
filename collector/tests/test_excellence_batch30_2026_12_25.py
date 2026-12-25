from __future__ import annotations

import inspect
import unittest
from pathlib import Path

from collector.decoder import _exact_quote_in_argument
from collector.onchain_flows import (
    MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL,
    MISSING_QUOTE_KIND_UNATTRIBUTED,
    classify_capital_flow_event,
)

WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
ROOT = Path(__file__).resolve().parents[2]


def missing_balance():
    return {
        "balance_status": "quote_delta_missing",
        "direction_consistent": True,
        "quote_direction_consistent": None,
        "quote_mint": None,
        "quote_delta_raw": None,
        "token_delta_raw": -1000,
        "details": {
            "quote_candidates_with_nonzero_delta": 0,
            "native_sol_is_not_quote": True,
        },
    }


class Batch30Tests(unittest.TestCase):
    def test_pump_curve_exact_quote_layout(self):
        definition = {
            "name": "buy_exact_quote_in_v2",
            "args": [
                {"name": "spendable_quote_in", "type": "u64"},
                {"name": "min_tokens_out", "type": "u64"},
                {"name": "partial_fill",
                 "type": {"defined": {"name": "OptionBool"}}},
            ],
        }
        amount = 125_000_000
        base = bytes(8) + amount.to_bytes(8, "little") + (500).to_bytes(8, "little")
        self.assertEqual(_exact_quote_in_argument(base + b"\x00", definition), amount)
        self.assertEqual(_exact_quote_in_argument(base + b"\x01\x01", definition), amount)
        with self.assertRaises(ValueError):
            _exact_quote_in_argument(base, definition)
        with self.assertRaises(ValueError):
            _exact_quote_in_argument(base + b"\x01\x02", definition)

    def test_wsol_v2_sell_by_construction_usdc_blocks(self):
        flow = classify_capital_flow_event(
            "sold", missing_balance(), 1,
            {"quote_mint": WSOL, "quote_amount_raw": None, "source": None})
        self.assertEqual(flow["details"]["missing_quote_kind"],
                         MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL)
        self.assertTrue(flow["details"]["coverage_denominator_excluded"])
        blocked = classify_capital_flow_event(
            "sold", missing_balance(), 1,
            {"quote_mint": USDC, "quote_amount_raw": None, "source": None})
        self.assertEqual(blocked["details"]["missing_quote_kind"],
                         MISSING_QUOTE_KIND_UNATTRIBUTED)
        self.assertFalse(blocked["details"]["coverage_denominator_excluded"])

    def test_api_denominator_excludes_buy_and_sell(self):
        src = (ROOT / "collector/api.py").read_text()
        self.assertIn("MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY", src)
        self.assertIn("missing_quote_kind'=ANY($3::text[])", src)
        self.assertIn("missing_quote_kind'=ANY($4::text[])", src)

    def test_decision_quote_no_self_block(self):
        src = (ROOT / "collector/pumpfun_curve_quotes.py").read_text()
        self.assertIn("WHEN $6='decision_endpoint' AND $2='ok'", src)
        api = (ROOT / "collector/api.py").read_text()
        self.assertIn('row["age_ms"] <= 3_000', api)
        self.assertIn("demand_confirmed and not substitution", api)
        self.assertIn("venue_fallback", api)

    def test_coverage_excludes_proven_impossible(self):
        for rel in ("collector/slot_coverage.py", "collector/worker.py"):
            src = (ROOT / rel).read_text()
            self.assertIn("KNOWN_NONQUOTABLE", src)
            self.assertIn("KNOWN_IRRECOVERABLE", src)
        self.assertIn(
            "ORDER BY pairs.near_gate_tier ASC, pairs.hot_tier ASC",
            (ROOT / "collector/worker.py").read_text())


if __name__ == "__main__":
    unittest.main()
