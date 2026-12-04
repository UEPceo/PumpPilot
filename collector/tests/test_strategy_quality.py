from decimal import Decimal
import unittest

from collector.strategy_quality import evaluate_strategy_health


def rows(values, scores=None):
    scores = scores or [50] * len(values)
    return [
        {"net_return_fraction": str(value), "profit_score": score}
        for value, score in zip(reversed(values), reversed(scores))
    ]


class StrategyQualityTests(unittest.TestCase):
    def test_requires_minimum_reconciled_trade_sample(self):
        report = evaluate_strategy_health(rows([Decimal("0.02")] * 11))
        self.assertEqual(report["status"], "insufficient_data")
        self.assertEqual(report["recommended_action"], "observe")

    def test_healthy_positive_net_edge(self):
        report = evaluate_strategy_health(rows([Decimal("0.02")] * 12))
        self.assertEqual(report["status"], "healthy")
        self.assertEqual(report["recommended_action"], "maintain")

    def test_critical_loss_streak_recommends_entry_freeze(self):
        report = evaluate_strategy_health(rows([Decimal("-0.03")] * 12, [25] * 12))
        self.assertEqual(report["status"], "critical")
        self.assertEqual(report["recommended_action"], "freeze_new_entries")

    def test_recent_deterioration_against_baseline(self):
        values = [Decimal("0.03")] * 30 + [Decimal("-0.01")] * 12
        report = evaluate_strategy_health(rows(values))
        self.assertEqual(report["status"], "degraded")
        self.assertEqual(report["recommended_action"], "reduce_new_risk")

    def test_shadow_deterioration_warns_before_realized_sample_is_large(self):
        shadow = {
            300: {"count": 10, "mean_return": "-0.05"},
            900: {"count": 9, "mean_return": "-0.03"},
        }
        report = evaluate_strategy_health(rows([Decimal("0.01")] * 5), shadow)
        self.assertEqual(report["status"], "degraded")
        self.assertEqual(report["recommended_action"], "reduce_new_risk")
        self.assertIn("shadow_forward_returns_deteriorating", report["reasons"])


    def test_watch_shadow_outcomes_feed_conservative_risk_feedback(self):
        shadow = {
            300: {"count": 10, "mean_return": "-0.05"},
            900: {"count": 9, "mean_return": "-0.03"},
        }
        report = evaluate_strategy_health([], shadow)
        self.assertEqual(report["status"], "degraded")
        self.assertEqual(report["recommended_action"], "reduce_new_risk")
        self.assertEqual(report["recent_trade_count"], 0)

    def test_invalid_returns_are_excluded(self):
        report = evaluate_strategy_health([
            {"net_return_fraction": "NaN", "profit_score": 99},
            *rows([Decimal("0.01")] * 12),
        ])
        self.assertEqual(report["recent_trade_count"], 12)


if __name__ == "__main__":
    unittest.main()
