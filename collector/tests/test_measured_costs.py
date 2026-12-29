"""Measured quote-implied costs: extraction gates and distributions."""
from __future__ import annotations

import unittest

from collector.measured_costs import summarize_measured_costs


def _curve_payload(all_in_bps=-252, *, continuity=True, complete=True):
    return {
        "post_buy_sell_proof": {"state_continuity_verified": continuity},
        "chain_costs": {
            "all_in_net_return_bps": all_in_bps,
            "execution_costs_complete": complete,
        },
        "trading_net_return_bps": -249,
    }


def _pumpswap_payload(pnl_raw=-57000, size_raw=30_000_000, *, complete=True):
    return {
        "costs_complete": complete,
        "all_in_net_pnl_raw": pnl_raw,
        "quote_input_raw": size_raw,
    }


class CurveExtractionTests(unittest.TestCase):
    def test_verified_complete_quote_yields_positive_cost(self):
        report = summarize_measured_costs([_curve_payload()], [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertEqual(venue["n"], 1)
        self.assertEqual(venue["p50_bps"], 252.0)
        self.assertEqual(report["cost_basis"], "quote_implied_not_landed")

    def test_unverified_continuity_is_excluded(self):
        report = summarize_measured_costs([_curve_payload(continuity=False)], [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertEqual(venue["n"], 0)
        self.assertEqual(
            venue["exclusions"], {"curve_state_continuity_unverified": 1})

    def test_incomplete_execution_costs_are_excluded(self):
        report = summarize_measured_costs([_curve_payload(complete=False)], [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertEqual(venue["n"], 0)
        self.assertEqual(
            venue["exclusions"], {"curve_execution_costs_incomplete": 1})

    def test_bool_is_not_an_int(self):
        payload = _curve_payload()
        payload["chain_costs"]["all_in_net_return_bps"] = True
        report = summarize_measured_costs([payload], [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertEqual(venue["n"], 0)
        self.assertEqual(
            venue["exclusions"], {"curve_all_in_return_missing": 1})

    def test_deterministic_fee_schedule_is_flagged(self):
        report = summarize_measured_costs([_curve_payload()] * 5, [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertTrue(venue["deterministic"])
        self.assertEqual(venue["min_bps"], venue["max_bps"])


class PumpSwapExtractionTests(unittest.TestCase):
    def test_cost_from_net_pnl_over_input(self):
        # -57_000 raw on 30_000_000 raw input = -19 bps PnL = 19 bps cost.
        report = summarize_measured_costs([], [_pumpswap_payload()])
        venue = report["venues"]["pumpswap"]
        self.assertEqual(venue["n"], 1)
        self.assertAlmostEqual(venue["p50_bps"], 19.0)

    def test_incomplete_costs_are_excluded(self):
        report = summarize_measured_costs([], [_pumpswap_payload(complete=False)])
        venue = report["venues"]["pumpswap"]
        self.assertEqual(venue["n"], 0)
        self.assertEqual(venue["exclusions"], {"pumpswap_costs_incomplete": 1})

    def test_missing_figures_are_excluded_not_zeroed(self):
        payload = _pumpswap_payload()
        del payload["all_in_net_pnl_raw"]
        report = summarize_measured_costs([], [payload])
        venue = report["venues"]["pumpswap"]
        self.assertEqual(venue["n"], 0)
        self.assertEqual(
            venue["exclusions"], {"pumpswap_all_in_figures_missing": 1})


class DistributionTests(unittest.TestCase):
    def test_nearest_rank_percentiles(self):
        payloads = [
            _pumpswap_payload(pnl_raw=-30_000),    # 10 bps
            _pumpswap_payload(pnl_raw=-60_000),    # 20 bps
            _pumpswap_payload(pnl_raw=-90_000),    # 30 bps
            _pumpswap_payload(pnl_raw=-120_000),   # 40 bps
        ]
        venue = summarize_measured_costs([], payloads)["venues"]["pumpswap"]
        self.assertEqual(venue["p50_bps"], 20.0)
        self.assertEqual(venue["max_bps"], 40.0)
        self.assertFalse(venue["deterministic"])

    def test_reference_haircut_comparison(self):
        # Curve at 252 bps vs the 206 bps reference: always worse.
        report = summarize_measured_costs([_curve_payload()] * 4, [])
        venue = report["venues"]["pump_bonding_curve"]
        self.assertEqual(venue["share_worse_than_reference_pct"], 100.0)
        self.assertEqual(venue["median_minus_reference_bps"], 46.0)

    def test_empty_inputs_report_no_samples(self):
        report = summarize_measured_costs([], [])
        for venue in report["venues"].values():
            self.assertEqual(venue["n"], 0)
            self.assertIsNone(venue["p50_bps"])
            self.assertIsNone(venue["share_worse_than_reference_pct"])

    def test_malformed_rows_are_counted_not_raised(self):
        report = summarize_measured_costs([None, "junk"], [42])
        self.assertEqual(
            report["venues"]["pump_bonding_curve"]["exclusions"],
            {"row_malformed": 2})
        self.assertEqual(
            report["venues"]["pumpswap"]["exclusions"], {"row_malformed": 1})

    def test_invalid_reference_is_rejected(self):
        with self.assertRaises(ValueError):
            summarize_measured_costs([], [], reference_haircut_bps=-1)
        with self.assertRaises(ValueError):
            summarize_measured_costs([], [], reference_haircut_bps=True)


if __name__ == "__main__":
    unittest.main()
