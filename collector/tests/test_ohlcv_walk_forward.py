import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

from collector.market_replay import Snapshot, build_candidates
from collector.ohlcv_walk_forward import load_ohlcv_series


class OhlcvWalkForwardTests(unittest.TestCase):
    def setUp(self):
        self.close = datetime(2026, 12, 3, 12, 1, tzinfo=timezone.utc)

    def row(self, **overrides):
        row = {
            "candle_id": 1796299260,
            "token_mint": "mint-a",
            "pair_address": "pair-a",
            "candle_closed_at": self.close,
            "open_usd": D("1.0"),
            "high_usd": D("1.1"),
            "low_usd": D("0.9"),
            "close_usd": D("1.05"),
            "volume_usd": D("1000"),
            "liquidity_usd": D("50000"),
            "liquidity_observed_at": self.close - timedelta(seconds=20),
        }
        row.update(overrides)
        return row

    def test_research_pass_is_never_reported_as_promotion_eligible(self):
        from collector.ohlcv_walk_forward import apply_execution_evidence_promotion_gate

        report = apply_execution_evidence_promotion_gate({
            "status": "passed",
            "out_of_sample": {"trades": 600, "profit_factor": "1.5"},
        })
        self.assertEqual(report["research_status"], "passed")
        self.assertEqual(report["status"], "research_only_not_promotable")
        self.assertFalse(report["promotion_eligible"])
        self.assertFalse(report["promotion_gate"]["eligible"])
        self.assertIn(
            "historical_size_specific_execution_quotes_missing",
            report["promotion_gate"]["blockers"],
        )
        self.assertFalse(report["execution_cost_model"]["promotion_grade"])

    def test_failed_research_gate_remains_failed_and_not_promotable(self):
        from collector.ohlcv_walk_forward import apply_execution_evidence_promotion_gate

        report = apply_execution_evidence_promotion_gate({
            "status": "profitability_gate_failed",
        })
        self.assertEqual(report["status"], "profitability_gate_failed")
        self.assertEqual(report["research_status"], "profitability_gate_failed")
        self.assertFalse(report["promotion_eligible"])


    def test_loads_closed_ohlcv_with_backward_asof_liquidity(self):
        series, quality = load_ohlcv_series([self.row()])
        self.assertEqual(quality["rows_loaded"], 1)
        point = series[("mint-a", "pair-a")][0]
        self.assertEqual(point.price_usd, D("1.05"))
        self.assertEqual(point.volume_usd, D("1000"))
        self.assertEqual(point.liquidity_usd, D("50000"))

    def test_rejects_future_liquidity_observation(self):
        series, quality = load_ohlcv_series([
            self.row(liquidity_observed_at=self.close + timedelta(seconds=1))
        ])
        self.assertEqual(series, {})
        self.assertEqual(quality["missing_or_stale_liquidity"], 1)

    def test_rejects_stale_liquidity_and_malformed_ohlcv(self):
        series, quality = load_ohlcv_series([
            self.row(liquidity_observed_at=self.close - timedelta(seconds=181)),
            self.row(candle_id=1796299320, high_usd=D("0.8")),
        ])
        self.assertEqual(series, {})
        self.assertEqual(quality["missing_or_stale_liquidity"], 1)
        self.assertEqual(quality["invalid_ohlcv"], 1)

    def test_momentum_signal_requires_prior_volume_confirmation(self):
        start = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
        points = []
        prices = ["1.00", "1.01", "1.02", "1.04", "1.05", "1.06"]
        volumes = ["10", "10", "10", "20", "20", "20"]
        for index, (price, volume) in enumerate(zip(prices, volumes)):
            points.append(Snapshot(
                index, "mint-a", "pair-a", start + timedelta(minutes=index),
                D(price), D("50000"), D(volume),
            ))
        candidates = build_candidates(
            {("mint-a", "pair-a"): points},
            lookback=2, holding_snapshots=1,
            momentum_threshold_bps=D("100"),
            min_liquidity_usd=D("10000"),
            max_gap_seconds=180,
            min_volume_ratio=D("1.5"),
            volume_lookback=3,
        )
        self.assertGreaterEqual(len(candidates), 1)
        self.assertGreaterEqual(candidates[0].momentum_bps, D("100"))

    def test_missing_volume_fails_closed_when_volume_filter_enabled(self):
        start = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
        points = [
            Snapshot(i, "mint-a", "pair-a", start + timedelta(minutes=i),
                     D("1") + D(i) / D("100"), D("50000"), None)
            for i in range(6)
        ]
        candidates = build_candidates(
            {("mint-a", "pair-a"): points},
            lookback=2, holding_snapshots=1,
            momentum_threshold_bps=D("100"),
            min_volume_ratio=D("1.0"),
            volume_lookback=3,
        )
        self.assertEqual(candidates, [])


if __name__ == "__main__":
    unittest.main()
