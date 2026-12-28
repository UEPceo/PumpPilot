import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from collector.market_replay import Candidate
from collector.strategy_research import (
    StrategySpec,
    _eligible,
    _in_window,
    run_walk_forward,
    strategy_grid,
)


class StrategyResearchTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 1, tzinfo=timezone.utc)

    def candidate(self, entry_minute, exit_minute):
        return Candidate(
            entry_minute, exit_minute, f"mint-{entry_minute}", f"pair-{entry_minute}",
            self.start + timedelta(minutes=entry_minute),
            self.start + timedelta(minutes=exit_minute),
            D("1"), D("1.1"), D("50000"), D("50000"), D("200"),
        )

    def test_strategy_grid_is_bounded_and_deterministic(self):
        first = strategy_grid()
        self.assertEqual(len(first), 36)
        self.assertEqual(first, strategy_grid())
        self.assertEqual(len({item.name for item in first}), 36)

    def test_window_excludes_trades_that_finish_after_boundary(self):
        candidates = [
            self.candidate(10, 15),
            self.candidate(18, 22),
            self.candidate(20, 25),
            self.candidate(21, 26),
        ]
        selected = _in_window(
            candidates, self.start, self.start + timedelta(minutes=20)
        )
        self.assertEqual([item.entry_snapshot_id for item in selected], [10])
        oos = _in_window(
            candidates, self.start + timedelta(minutes=20),
            self.start + timedelta(minutes=30), strict_start=True,
        )
        self.assertEqual([item.entry_snapshot_id for item in oos], [21])

    def test_training_gate_requires_sample_profit_factor_and_positive_lower_bound(self):
        base = {
            "trades": 40,
            "net_pnl_usd": "20",
            "profit_factor": "1.5",
            "expectancy_lcb_95_hac": 0.0001,
            "max_drawdown_pct_starting_equity": "4",
        }
        self.assertTrue(_eligible(base, 30))
        self.assertFalse(_eligible({**base, "trades": 29}, 30))
        self.assertTrue(_eligible({**base, "profit_factor": "1.35"}, 30))
        self.assertFalse(_eligible({**base, "profit_factor": "1.34"}, 30))
        self.assertFalse(_eligible({**base, "max_drawdown_pct_starting_equity": "15.1"}, 30))
        self.assertFalse(_eligible({**base, "expectancy_lcb_95_hac": -0.0001}, 30))
        self.assertFalse(_eligible({**base, "net_pnl_usd": "-1"}, 30))
        self.assertFalse(_eligible({**base, "unresolved_exit_data_candidates": 1}, 30))

    def test_no_candidate_history_falls_back_to_no_trade(self):
        series = {
            ("mint-a", "pair-a"): [
                type("Snapshot", (), {
                    "observed_at": self.start + timedelta(minutes=i),
                    "price_usd": D("1"),
                    "liquidity_usd": D("50000"),
                    "snapshot_id": i,
                    "mint": "mint-a",
                    "pair": "pair-a",
                })()
                for i in range(60)
            ]
        }
        report = run_walk_forward(series, [])
        self.assertEqual(report["status"], "insufficient_out_of_sample_evidence")
        self.assertEqual(report["out_of_sample"]["trades"], 0)
        # Insufficient OOS evidence is UNKNOWN with the missing sample
        # named, consistent with status — never a "fail" verdict.
        self.assertEqual(report["out_of_sample"]["profitability_gate"], "UNKNOWN")
        self.assertIn("insufficient_oos_folds_0_of_3",
                      report["out_of_sample"]["profitability_gate_reason"])
        self.assertIn("insufficient_oos_trades_0_of_500",
                      report["out_of_sample"]["profitability_gate_reason"])
        self.assertEqual(report["no_trade_baseline"]["net_pnl_usd"], "0")
        self.assertTrue(all(fold["selected_strategy"] is None for fold in report["folds"]))

    def test_too_little_history_is_not_mislabeled_as_a_backtest(self):
        report = run_walk_forward({}, [])
        self.assertEqual(report["status"], "insufficient_market_history")
        self.assertEqual(report["snapshot_timestamps"], 0)


if __name__ == "__main__":
    unittest.main()
