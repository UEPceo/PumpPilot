import unittest
from decimal import Decimal

from collector.api import _derive_paper_strategy_cohort


class StrategyCohortApiTests(unittest.TestCase):
    def test_empty_closed_history_is_explicitly_unproven(self):
        result = _derive_paper_strategy_cohort([])
        self.assertEqual(result["cohort"], "unproven")
        self.assertEqual(result["closed_trades"], 0)

    def test_small_positive_sample_remains_unproven(self):
        rows = [
            {"net_pnl_sol": "0.01", "closed_at_ms": 1_700_000_000_000 + i * 60_000}
            for i in range(29)
        ]
        self.assertEqual(_derive_paper_strategy_cohort(rows)["cohort"], "unproven")

    def test_sufficient_positive_history_can_be_consistently_profitable(self):
        first_period = 1_700_000_000_000
        second_period = first_period + 45 * 24 * 60 * 60 * 1000
        rows = [
            {"net_pnl_sol": "0.01", "closed_at_ms": first_period + i * 60_000}
            for i in range(15)
        ] + [
            {"net_pnl_sol": "0.01", "closed_at_ms": second_period + i * 60_000}
            for i in range(15)
        ]
        result = _derive_paper_strategy_cohort(rows)
        self.assertEqual(result["cohort"], "consistently_profitable")
        self.assertEqual(result["closed_trades"], 30)
        self.assertEqual(result["positive_30d_periods"], 2)

    def test_sufficient_negative_history_is_losing(self):
        first_period = 1_700_000_000_000
        second_period = first_period + 45 * 24 * 60 * 60 * 1000
        rows = [
            {"net_pnl_sol": "-0.01", "closed_at_ms": first_period + i * 60_000}
            for i in range(15)
        ] + [
            {"net_pnl_sol": "-0.01", "closed_at_ms": second_period + i * 60_000}
            for i in range(15)
        ]
        self.assertEqual(_derive_paper_strategy_cohort(rows)["cohort"], "losing")


if __name__ == "__main__":
    unittest.main()
