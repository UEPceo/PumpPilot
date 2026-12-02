import unittest

from collector.trade_scoring import score_closed_trade


class TradeScoringTests(unittest.TestCase):
    def test_break_even_scores_fifty(self):
        self.assertEqual(score_closed_trade("0", "1")["profit_score"], 50)

    def test_profit_scores_above_break_even(self):
        score = score_closed_trade("0.05", "1")
        self.assertGreater(score["profit_score"], 80)
        self.assertEqual(score["grade"], "excellent")

    def test_loss_scores_below_break_even(self):
        score = score_closed_trade("-0.05", "1")
        self.assertLess(score["profit_score"], 20)
        self.assertEqual(score["grade"], "very_poor")

    def test_score_is_monotonic_and_size_normalized(self):
        a = score_closed_trade("0.01", "1")["profit_score"]
        b = score_closed_trade("0.02", "2")["profit_score"]
        self.assertEqual(a, b)
        self.assertLess(a, score_closed_trade("0.03", "1")["profit_score"])

    def test_invalid_inputs_are_rejected(self):
        for pnl, notional in [("NaN", "1"), ("0.1", "0"), ("Infinity", "2")]:
            with self.assertRaises(ValueError):
                score_closed_trade(pnl, notional)


if __name__ == "__main__":
    unittest.main()
