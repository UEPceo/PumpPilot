import json
import unittest

from collector.portfolio_allocation import (
    STRATEGY_POLICIES,
    StrategyObservation,
    allocate_capital,
    evaluate_strategy as _evaluate_strategy,
    evaluate_wallet,
    portfolio_risk_guard,
)


EDGE_OK = {"action": "AllowValidated", "risk_multiplier": 1.0}


def evaluate_strategy(key, obs, regime):
    return _evaluate_strategy(key, obs, regime, edge_assessment=EDGE_OK)


def evaluate(key, obs, regime):
    return evaluate_strategy(key, obs, regime)


def allocate(observations, regime, **kwargs):
    assessments = {key: EDGE_OK for key in observations}
    return allocate_capital(
        observations, regime, edge_assessments=assessments, **kwargs
    )


def observation(*, gross=None, costs=None, drawdown=0.05, losses=2, health="healthy"):
    gross = tuple(gross if gross is not None else [0.02 + (i % 3) * 0.001 for i in range(300)])
    costs = tuple(costs if costs is not None else [0.001] * len(gross))
    return StrategyObservation(gross, costs, drawdown, losses, health)


class MultiStrategyPortfolioTests(unittest.TestCase):
    def test_registry_contains_five_distinct_strategies(self):
        self.assertEqual(len(STRATEGY_POLICIES), 5)
        self.assertIn("selective_launch", STRATEGY_POLICIES)
        self.assertIn("smart_money_wallet_alpha", STRATEGY_POLICIES)
        self.assertIn("liquidity_range", STRATEGY_POLICIES)
        self.assertIn("momentum_breakout_htf", STRATEGY_POLICIES)
        self.assertIn("mean_reversion_range", STRATEGY_POLICIES)

    def test_strategy_passes_only_with_three_hundred_oos_trades_and_positive_lcb(self):
        report = evaluate("selective_launch", observation(), "Expansion")
        self.assertTrue(report["eligible"])
        self.assertEqual(report["trades"], 300)
        self.assertGreater(report["expectancy_lcb95_net_stressed"], 0)
        self.assertEqual(report["cost_stress_multiplier"], 1.5)
        self.assertEqual(report["rolling_50_trades"], 50)
        self.assertEqual(report["rolling_100_trades"], 100)
        self.assertIsNotNone(report["fee_drag_pct_gross_pnl"])
        json.dumps(report, allow_nan=False)

    def test_strategy_fails_closed_without_rust_edge_optimizer_approval(self):
        report = _evaluate_strategy("selective_launch", observation(), "Expansion")
        self.assertFalse(report["eligible"])
        self.assertIn("rust_edge_optimizer_not_validated", report["reasons"])

    def test_constant_oos_sample_does_not_manufacture_zero_uncertainty(self):
        report = evaluate(
            "selective_launch",
            observation(gross=[0.02] * 300, costs=[0.001] * 300),
            "Expansion",
        )
        self.assertFalse(report["eligible"])
        self.assertIsNone(report["expectancy_lcb95_net_stressed"])

    def test_two_hundred_ninety_nine_oos_trades_are_rejected(self):
        report = evaluate_strategy(
            "momentum_breakout_htf",
            observation(gross=[0.02] * 299, costs=[0.001] * 299),
            "Expansion",
        )
        self.assertFalse(report["eligible"])
        self.assertIn("insufficient_oos_trades", report["reasons"])

    def test_cost_stress_can_remove_apparent_gross_edge(self):
        report = evaluate_strategy(
            "selective_launch",
            observation(gross=[0.001] * 300, costs=[0.001] * 300),
            "Expansion",
        )
        self.assertFalse(report["eligible"])
        self.assertIn("oos_expectancy_lcb95_not_positive_after_cost_stress", report["reasons"])

    def test_profit_factor_threshold_is_strategy_specific(self):
        mixed = [0.02 if i % 4 else -0.01 for i in range(300)]
        report = evaluate_strategy(
            "liquidity_range",
            observation(gross=mixed, costs=[0.001] * 300),
            "Range",
        )
        self.assertTrue(report["eligible"])
        self.assertGreaterEqual(report["profit_factor_net_stressed"], 1.30)

    def test_drawdown_over_fifteen_percent_is_rejected(self):
        report = evaluate_strategy(
            "mean_reversion_range", observation(drawdown=0.151), "Range"
        )
        self.assertFalse(report["eligible"])
        self.assertIn("max_drawdown_exceeds_policy", report["reasons"])

    def test_more_than_five_consecutive_losses_is_rejected(self):
        report = evaluate_strategy(
            "momentum_breakout_htf", observation(losses=6), "Expansion"
        )
        self.assertFalse(report["eligible"])
        self.assertIn("consecutive_loss_limit_exceeded", report["reasons"])

    def test_non_healthy_strategy_is_rejected_immediately(self):
        report = evaluate_strategy(
            "selective_launch", observation(health="degraded"), "Expansion"
        )
        self.assertFalse(report["eligible"])
        self.assertIn("strategy_health_not_healthy", report["reasons"])

    def test_regime_filter_blocks_strategies_outside_their_regime(self):
        launch = evaluate("selective_launch", observation(), "Range")
        mean_reversion = evaluate("mean_reversion_range", observation(), "Range")
        self.assertFalse(launch["eligible"])
        self.assertTrue(mean_reversion["eligible"])

    def test_non_positive_rolling_lcb_after_twenty_trades_auto_pauses(self):
        returns = [0.02] * 280 + [-0.03] * 20
        report = evaluate_strategy(
            "selective_launch",
            observation(gross=returns, costs=[0.001] * 300),
            "Expansion",
        )
        self.assertFalse(report["eligible"])
        self.assertEqual(report["status"], "paused")
        self.assertIn("rolling_lcb95_non_positive_auto_pause", report["reasons"])

    def test_missing_costs_fail_closed(self):
        bad = StrategyObservation((0.02,) * 300, (0.001,) * 299, 0.05, 0)
        report = evaluate_strategy("selective_launch", bad, "Expansion")
        self.assertFalse(report["eligible"])
        self.assertIn("invalid_or_missing_return_or_cost_series", report["reasons"])

    def test_wallet_requires_consistently_profitable_cohort_and_fifty_trades(self):
        gross = [0.02 + (i % 3) * 0.001 for i in range(50)]
        costs = [0.001] * 50
        good = evaluate_wallet(
            closed_trades=50, gross_returns=gross, all_in_cost_fractions=costs,
            profit_factor=1.6, cohort="ConsistentlyProfitable",
            consistency_30d=0.70, consistency_90d=0.65,
        )
        self.assertTrue(good["eligible"])
        weak = evaluate_wallet(
            closed_trades=49, gross_returns=gross[:49], all_in_cost_fractions=costs[:49],
            profit_factor=1.6, cohort="Unproven",
            consistency_30d=0.70, consistency_90d=0.65,
        )
        self.assertFalse(weak["eligible"])

    def test_wallet_rejects_missing_or_weak_30_90_day_consistency(self):
        report = evaluate_wallet(
            closed_trades=50, gross_returns=[0.02] * 50,
            all_in_cost_fractions=[0.001] * 50, profit_factor=1.6,
            cohort="ConsistentlyProfitable", consistency_30d=0.55,
            consistency_90d=None,
        )
        self.assertFalse(report["eligible"])
        self.assertIn("wallet_30d_consistency_below_60pct_or_missing", report["reasons"])
        self.assertIn("wallet_90d_consistency_below_60pct_or_missing", report["reasons"])

    def test_allocator_only_assigns_capital_to_eligible_strategies_and_keeps_cash(self):
        result = allocate(
            {
                "selective_launch": observation(),
                "liquidity_range": observation(),
                "momentum_breakout_htf": observation(health="degraded"),
            },
            "Expansion",
            fractional_kelly=0.25,
        )
        self.assertEqual(set(result["eligible_strategies"]), {"selective_launch"})
        self.assertGreater(result["weights"]["selective_launch"], 0)
        self.assertEqual(result["weights"]["momentum_breakout_htf"], 0)
        self.assertGreater(result["cash_reserve_fraction"], 0)
        self.assertLessEqual(result["weights"]["selective_launch"], 0.15)

    def test_allocator_exposes_strategy_correlation_matrix(self):
        result = allocate(
            {
                "smart_money_wallet_alpha": observation(),
                "liquidity_range": observation(),
            },
            "Range",
        )
        self.assertEqual(
            result["correlation_matrix"]["smart_money_wallet_alpha"]["liquidity_range"],
            1.0,
        )

    def test_allocator_rejects_kelly_outside_quarter_to_half(self):
        with self.assertRaises(ValueError):
            allocate_capital({}, "Expansion", fractional_kelly=0.75)

    def test_circuit_breaker_freezes_at_two_percent_daily_loss(self):
        result = portfolio_risk_guard(
            daily_loss_fraction=0.02, health_score=95, trade_risk_fraction=0.005
        )
        self.assertTrue(result["freeze_all"])
        self.assertFalse(result["allow_new_risk"])
        self.assertIn("daily_loss_limit_reached_freeze_all", result["reasons"])

    def test_circuit_breaker_freezes_on_low_health_or_oversized_trade(self):
        low_health = portfolio_risk_guard(
            daily_loss_fraction=0.0, health_score=60, trade_risk_fraction=0.005
        )
        oversized = portfolio_risk_guard(
            daily_loss_fraction=0.0, health_score=95, trade_risk_fraction=0.011
        )
        self.assertTrue(low_health["freeze_all"])
        self.assertTrue(oversized["freeze_all"])

    def test_valid_risk_state_allows_new_risk_within_limits(self):
        result = portfolio_risk_guard(
            daily_loss_fraction=0.01, health_score=90, trade_risk_fraction=0.005
        )
        self.assertTrue(result["allow_new_risk"])
        self.assertFalse(result["freeze_all"])


if __name__ == "__main__":
    unittest.main()
