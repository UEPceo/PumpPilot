import sys
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from collector.market_replay import Candidate, Snapshot
from collector.multi_strategy_research import (
    _eligible,
    _evaluate,
    _in_window,
    apply_oos_gate,
    build_candidates,
    filter_candidates_by_onchain_evidence,
    multi_strategy_grid,
    preview_allocation_ceilings,
    run_multi_strategy_walk_forward,
)
import collector.market_replay as market_replay
import collector.strategy_research as strategy_research


class MultiStrategyResearchTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 6, 1, tzinfo=timezone.utc)

    def test_helpers_are_the_main_implementations(self):
        self.assertIs(_evaluate, strategy_research._evaluate)
        self.assertIs(_eligible, strategy_research._eligible)
        self.assertIs(_in_window, strategy_research._in_window)
        self.assertIs(build_candidates, market_replay.build_candidates)
        self.assertIs(
            filter_candidates_by_onchain_evidence,
            market_replay.filter_candidates_by_onchain_evidence,
        )
        self.assertNotIn("collector.portfolio_allocation", sys.modules)

    def test_grid_ceilings_match_the_stricter_family_caps(self):
        grid = multi_strategy_grid()
        self.assertEqual(
            [spec.family_key for spec in grid],
            [
                "selective_launch",
                "smart_money_wallet_alpha",
                "liquidity_range",
                "momentum_breakout_htf",
                "mean_reversion_range",
            ],
        )
        self.assertAlmostEqual(sum(spec.max_weight for spec in grid), 0.92)
        preview = preview_allocation_ceilings([(spec.family_key, spec.max_weight) for spec in grid])
        allocated = sum(value for key, value in preview.items() if key != "cash")
        self.assertLessEqual(allocated, 0.92 + 1e-12)
        self.assertGreaterEqual(preview["cash"], 0.08 - 1e-12)
        self.assertAlmostEqual(allocated + preview["cash"], 1.0)
        for spec in grid:
            self.assertLessEqual(preview[spec.family_key], spec.max_weight + 1e-12)
        empty = preview_allocation_ceilings([])
        self.assertEqual(empty, {"cash": 1.0})

    def test_oos_gate_boundaries_fail_closed(self):
        passing = {
            "trades": 300,
            "expectancy_lcb_95_approx": 0.001,
            "profit_factor": "1.35",
            "max_drawdown_pct_starting_equity": "15",
            "unresolved_exit_data_candidates": 0,
        }
        self.assertTrue(apply_oos_gate(passing, fee_drag_fraction=D("0.40"))["passed"])
        self.assertFalse(apply_oos_gate(passing, fee_drag_fraction=D("0.40"))["historical_oos_results_available"])

        short = apply_oos_gate({**passing, "trades": 299}, fee_drag_fraction=D("0.40"))
        self.assertFalse(short["passed"])
        self.assertIn("insufficient_oos_trades", short["reasons"])

        at_zero = apply_oos_gate({**passing, "expectancy_lcb_95_approx": 0}, fee_drag_fraction=D("0.40"))
        self.assertIn("expectancy_lcb_not_positive", at_zero["reasons"])
        self.assertFalse(apply_oos_gate(
            {**passing, "expectancy_lcb_95_approx": float("nan")},
            fee_drag_fraction=D("0.40"),
        )["passed"])

        self.assertFalse(apply_oos_gate({**passing, "profit_factor": "1.349"}, fee_drag_fraction=D("0.40"))["passed"])
        self.assertFalse(apply_oos_gate(passing, fee_drag_fraction=D("0.40"), min_profit_factor=D("1.40"))["passed"])
        self.assertTrue(apply_oos_gate(
            {**passing, "profit_factor": "1.40"},
            fee_drag_fraction=D("0.40"),
            min_profit_factor=D("1.40"),
        )["passed"])
        self.assertFalse(apply_oos_gate(
            {**passing, "max_drawdown_pct_starting_equity": "15.01"},
            fee_drag_fraction=D("0.40"),
        )["passed"])
        self.assertFalse(apply_oos_gate(passing, fee_drag_fraction=D("0.41"))["passed"])
        self.assertFalse(apply_oos_gate(passing, fee_drag_fraction=None)["passed"])
        self.assertFalse(apply_oos_gate({}, fee_drag_fraction=D("0"))["passed"])

    def test_training_window_excludes_candidates_that_exit_in_the_test_fold(self):
        train_end = self.start + timedelta(minutes=20)
        test_end = self.start + timedelta(minutes=30)
        candidates = [
            self.candidate(1, 5, 15),
            self.candidate(2, 18, 25),
            self.candidate(3, 21, 28),
        ]
        training = _in_window(candidates, self.start, train_end, strict_start=False)
        testing = _in_window(candidates, train_end, test_end, strict_start=True)
        self.assertEqual([item.entry_snapshot_id for item in training], [1])
        self.assertEqual([item.entry_snapshot_id for item in testing], [3])
        self.assertTrue(all(item.exit_at <= train_end for item in training))
        self.assertTrue(all(item.entry_at > train_end for item in testing))

    def test_walk_forward_fails_closed_and_does_not_leak_the_test_window(self):
        series, snapshots = self.rising_series(90)
        events = self.events_for(snapshots)
        report = run_multi_strategy_walk_forward(series, events, min_train_trades=1)
        self.assertFalse(report["historical_oos_results_available"])
        self.assertFalse(report["portfolio_summary"]["oos_gate_passed"])
        self.assertGreaterEqual(report["portfolio_summary"]["cash_reserve_fraction"], 0.08)
        self.assertAlmostEqual(report["portfolio_summary"]["suggested_weights_sum_with_cash"], 1.0)
        self.assertEqual(report["portfolio_summary"]["total_suggested_allocation_fraction"], 0.0)

        momentum = next(row for row in report["strategy_results"] if row["spec"]["strategy_type"] == "momentum")
        self.assertIn("insufficient_oos_trades", momentum["reasons"])
        self.assertIn("venue_not_verified", momentum["reasons"])
        self.assertFalse(momentum["oos_gate_passed"])
        self.assertEqual(momentum["suggested_allocation_fraction"], 0.0)
        self.assertIsNotNone(momentum["onchain_evidence_gate"])
        self.assertGreater(momentum["folds"][0]["training_trades"], 0)
        self.assertGreater(momentum["folds"][0]["audit_test_trades"], 0)

        for row in report["strategy_results"]:
            if row["spec"]["strategy_type"] != "momentum":
                self.assertIn("signal_generator_not_on_main", row["reasons"])
                self.assertFalse(row["implemented"])
                self.assertIsNone(row["onchain_evidence_gate"])
                self.assertEqual(row["oos_trades"], 0)
                self.assertEqual(row["suggested_allocation_fraction"], 0.0)

        fold = momentum["folds"][0]
        cutoff = datetime.fromisoformat(fold["training_end"])
        for exit_at in fold["training_candidate_exit_at"]:
            self.assertLessEqual(datetime.fromisoformat(exit_at), cutoff)
        for exit_at in fold["training_exit_at"]:
            self.assertLessEqual(datetime.fromisoformat(exit_at), cutoff)
        for entry_at in fold["test_candidate_entry_at"]:
            self.assertGreater(datetime.fromisoformat(entry_at), cutoff)

        corrupted = run_multi_strategy_walk_forward(
            self.corrupt_after(series, cutoff), events, min_train_trades=1,
        )
        other = next(row for row in corrupted["strategy_results"] if row["spec"]["strategy_type"] == "momentum")
        other_fold = other["folds"][0]
        self.assertEqual(fold["training_trades"], other_fold["training_trades"])
        self.assertEqual(fold["training_net_pnl_usd"], other_fold["training_net_pnl_usd"])
        self.assertEqual(fold["training_selectable"], other_fold["training_selectable"])
        self.assertEqual(fold["training_candidate_exit_at"], other_fold["training_candidate_exit_at"])
        self.assertNotEqual(fold["audit_test_net_pnl_usd"], other_fold["audit_test_net_pnl_usd"])
        self.assertEqual(other["oos_trades"], momentum["oos_trades"])

    def test_short_history_is_not_a_backtest(self):
        report = run_multi_strategy_walk_forward({}, [])
        self.assertEqual(report["status"], "insufficient_market_history")
        self.assertFalse(report["portfolio_summary"]["oos_gate_passed"])
        self.assertEqual(report["portfolio_summary"]["total_suggested_allocation_fraction"], 0.0)
        self.assertEqual(report["portfolio_summary"]["cash_reserve_fraction"], 1.0)
        self.assertTrue(all(row["oos_trades"] == 0 for row in report["strategy_results"]))
        self.assertIn("insufficient_oos_trades", report["strategy_results"][0]["reasons"])

    def candidate(self, entry_id, entry_minute, exit_minute):
        return Candidate(
            entry_id, entry_id + 1, "mint-a", "pair-a",
            self.start + timedelta(minutes=entry_minute),
            self.start + timedelta(minutes=exit_minute),
            D("1"), D("1.1"), D("50000"), D("50000"), D("200"),
        )

    def rising_series(self, count):
        price = D("1")
        snapshots = []
        for index in range(count):
            snapshots.append(Snapshot(
                index, "mint-a", "pair-a",
                self.start + timedelta(minutes=index),
                price, D("50000"),
            ))
            price *= D("1.02")
        return {("mint-a", "pair-a"): snapshots}, snapshots

    def corrupt_after(self, series, cutoff):
        return {
            key: [replace(snapshot, price_usd=D("0.01")) if snapshot.observed_at > cutoff else snapshot
                  for snapshot in snapshots]
            for key, snapshots in series.items()
        }

    def events_for(self, snapshots):
        events = []
        for snapshot in snapshots:
            observed = snapshot.observed_at - timedelta(seconds=10)
            for event_index, relation, actor in (
                (1, "bought", "wallet-a"),
                (2, "bought", "wallet-b"),
                (3, "created", "creator-a"),
            ):
                for provider in ("rpc-a", "rpc-b"):
                    events.append({
                        "mint": snapshot.mint,
                        "signature": f"sig-{snapshot.snapshot_id}-{event_index}",
                        "event_index": event_index,
                        "program_id": "pump",
                        "actor_wallet": actor,
                        "relation": relation,
                        "provider_id": provider,
                        "_provider_count": 2,
                        "creator": "creator-a",
                        "observed_at": observed,
                    })
        return events


if __name__ == "__main__":
    unittest.main()
