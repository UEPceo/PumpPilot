import unittest
from decimal import Decimal

from collector.liquidity_hub_core import (
    CostEstimate, DataQuality, PoolKind, PoolObservation, RiskLevel,
    assess_pool, constant_product_impermanent_loss, rank_opportunities,
)


NOW = 1_800_000_000_000


def make_pool(**overrides):
    values = dict(
        protocol="raydium",
        pool_address="Pool111111111111111111111111111111111111",
        program_id="Program1111111111111111111111111111111111",
        mint_a="MintA111111111111111111111111111111111111",
        mint_b="MintB111111111111111111111111111111111111",
        symbol_a="SOL", symbol_b="USDC",
        kind=PoolKind.CPMM,
        observed_at_ms=NOW - 10_000,
        source="fixture",
        slot=123,
        tvl_usd=Decimal("1000000"),
        volume_24h_usd=Decimal("500000"),
        fees_24h_usd=Decimal("1000"),
        fee_bps=Decimal("30"),
        incentive_apr_pct=Decimal("0"),
        identity_verified=True,
        source_verified=True,
        risk_checks_complete=True,
    )
    values.update(overrides)
    return PoolObservation(**values)


def complete_costs():
    return CostEstimate(
        entry_network_usd=Decimal("0.02"),
        exit_network_usd=Decimal("0.02"),
        account_rent_usd=Decimal("0"),
        entry_swap_usd=Decimal("0.10"),
        exit_swap_usd=Decimal("0.10"),
        protocol_cost_usd=Decimal("0"),
    )


class PoolModelTests(unittest.TestCase):
    def test_rejects_same_mint_and_non_finite_tvl(self):
        with self.assertRaises(ValueError):
            make_pool(mint_b="MintA111111111111111111111111111111111111")
        with self.assertRaises(ValueError):
            make_pool(tvl_usd=Decimal("NaN"))

    def test_rejects_invalid_timestamp_and_fee(self):
        with self.assertRaises(ValueError):
            make_pool(observed_at_ms=0)
        with self.assertRaises(ValueError):
            make_pool(fee_bps=Decimal("10001"))

    def test_decimal_parser_rejects_bool(self):
        with self.assertRaises(ValueError):
            make_pool(tvl_usd=True)


class YieldAnalysisTests(unittest.TestCase):
    def test_fee_apr_is_annualized_from_observed_fees(self):
        result = assess_pool(
            make_pool(), now_ms=NOW, observation_days=Decimal("1"),
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertEqual(result.yield_estimate.fee_apr_pct, Decimal("36.500"))
        self.assertTrue(result.yield_estimate.rankable)
        self.assertIsNotNone(result.yield_estimate.net_apr_pct)
        self.assertEqual(result.risk_level, RiskLevel.LOW)

    def test_unknown_costs_are_not_zero_and_block_ranking(self):
        result = assess_pool(
            make_pool(), now_ms=NOW, capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIsNone(result.yield_estimate.round_trip_cost_usd)
        self.assertIsNone(result.yield_estimate.net_apr_pct)
        self.assertFalse(result.yield_estimate.rankable)
        self.assertIn("round_trip_costs_incomplete", result.flags)

    def test_incomplete_token_and_protocol_risk_checks_block_ranking(self):
        result = assess_pool(
            make_pool(risk_checks_complete=False), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertEqual(result.risk_level, RiskLevel.UNKNOWN)
        self.assertIn("risk_checks_incomplete", result.flags)
        self.assertEqual(rank_opportunities([result]), [])

    def test_incomplete_risk_checks_never_appear_low_risk(self):
        result = assess_pool(
            make_pool(risk_checks_complete=False), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertNotEqual(result.risk_level, RiskLevel.LOW)
        self.assertEqual(result.quality, DataQuality.PARTIAL)

    def test_small_future_clock_skew_is_partial_and_not_rankable(self):
        result = assess_pool(
            make_pool(observed_at_ms=NOW + 1_000), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIn("clock_skew_within_tolerance", result.flags)
        self.assertEqual(result.quality, DataQuality.PARTIAL)
        self.assertEqual(rank_opportunities([result]), [])

    def test_rejects_non_boolean_evidence_flags_and_invalid_risk_labels(self):
        with self.assertRaises(ValueError):
            make_pool(identity_verified=1)
        with self.assertRaises(ValueError):
            make_pool(token_risk_flags=("   ",))

    def test_missing_fee_revenue_blocks_net_apr(self):
        result = assess_pool(
            make_pool(fees_24h_usd=None), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIsNone(result.yield_estimate.fee_apr_pct)

    def test_incentives_are_separate_from_fee_apr(self):
        result = assess_pool(
            make_pool(incentive_apr_pct=Decimal("12")), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertEqual(result.yield_estimate.fee_apr_pct, Decimal("36.500"))
        self.assertEqual(result.yield_estimate.incentive_apr_pct, Decimal("12"))
        self.assertEqual(result.yield_estimate.gross_apr_pct, Decimal("48.500"))

    def test_unknown_incentives_are_not_silently_treated_as_zero(self):
        result = assess_pool(
            make_pool(incentive_apr_pct=None), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIsNone(result.yield_estimate.gross_apr_pct)
        self.assertIsNone(result.yield_estimate.net_apr_pct)
        self.assertFalse(result.yield_estimate.rankable)
        self.assertIn("incentive_data_incomplete", result.flags)

    def test_24h_fee_snapshot_rejects_mismatched_observation_window(self):
        result = assess_pool(
            make_pool(), now_ms=NOW, observation_days=Decimal("7"),
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIsNone(result.yield_estimate.fee_apr_pct)
        self.assertIn("fee_window_must_match_24h_snapshot", result.flags)

    def test_stale_or_unverified_pool_never_ranks(self):
        stale = assess_pool(
            make_pool(observed_at_ms=NOW - 500_000), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        unverified = assess_pool(
            make_pool(identity_verified=False), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertEqual(stale.quality, DataQuality.STALE)
        self.assertEqual(stale.risk_level, RiskLevel.HIGH)
        self.assertEqual(unverified.risk_level, RiskLevel.CRITICAL)

    def test_future_observation_is_flagged_and_not_ranked(self):
        result = assess_pool(
            make_pool(observed_at_ms=NOW + 120_000), now_ms=NOW,
            costs=complete_costs(), capital_usd=Decimal("1000"),
            holding_days=Decimal("30"),
        )
        self.assertIn("future_observation_timestamp", result.flags)
        self.assertEqual(result.quality, DataQuality.INVALID)

    def test_ranking_omits_incomplete_and_sorts_by_net_apr(self):
        complete = []
        for volume in (Decimal("100000"), Decimal("800000")):
            complete.append(assess_pool(
                make_pool(volume_24h_usd=volume), now_ms=NOW,
                costs=complete_costs(), capital_usd=Decimal("1000"),
                holding_days=Decimal("30"),
            ))
        incomplete = assess_pool(make_pool(), now_ms=NOW)
        ranked = rank_opportunities([complete[0], incomplete, complete[1]])
        self.assertEqual(len(ranked), 2)
        self.assertGreaterEqual(ranked[0].yield_estimate.net_apr_pct,
                                ranked[1].yield_estimate.net_apr_pct)


class ImpermanentLossTests(unittest.TestCase):
    def test_no_price_change_has_zero_il(self):
        self.assertEqual(constant_product_impermanent_loss("1"), Decimal("0"))

    def test_two_x_price_move_matches_cpmm_formula(self):
        loss = constant_product_impermanent_loss("2")
        self.assertLess(loss, Decimal("0"))
        self.assertAlmostEqual(float(loss), -0.0571909584, places=8)

    def test_invalid_price_ratio_rejected(self):
        for value in ("0", "-1", "NaN"):
            with self.assertRaises(ValueError):
                constant_product_impermanent_loss(value)


if __name__ == "__main__":
    unittest.main()
