import unittest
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


import asyncio
import hashlib
import json
import uuid

from collector import api as api_module
from collector.api import (
    _CURVE_DECISION_QUOTE_THROTTLE_SECONDS,
    _arm_decision_quote_throttle,
    _decision_quote_throttle_age,
    _fetch_cohort_rows,
    _sealed_manifest_verified,
)


def _sealed_row(position_id="pos-1", *, net_lamports=500_000_000,
                gross_lamports=600_000_000, success=100_000_000):
    manifest = {
        "schema_version": 2, "trade_id": position_id,
        "source": "paper_model_fills", "attempt_count": 2,
        "gross_lamports": gross_lamports,
        "success_cost_lamports": success,
        "failed_cost_lamports": 0, "rent_loss_lamports": 0,
        "net_lamports": net_lamports,
        "entry_notional_lamports": 5_000_000_000,
    }
    digest = hashlib.sha256(json.dumps(
        manifest, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False).encode()).hexdigest()
    manifest["manifest_digest"] = digest
    return {
        "position_id": position_id,
        "net_pnl_sol": str(net_lamports / 1_000_000_000),
        "closed_at_ms": 1_700_000_000_000,
        "outcome_version": 2,
        "outcome_manifest_digest": digest,
        "net_return_fraction": str(net_lamports / 5_000_000_000),
        "outcome_gross_lamports": gross_lamports,
        "outcome_success_cost_lamports": success,
        "outcome_failed_cost_lamports": 0,
        "outcome_rent_loss_lamports": 0,
        "outcome_net_lamports": net_lamports,
        "manifest_digest": digest,
        "manifest": manifest,
        "attempt_count": 2,
        "gross_lamports": gross_lamports,
        "success_cost_lamports": success,
        "failed_cost_lamports": 0,
        "rent_loss_lamports": 0,
        "net_lamports": net_lamports,
        "entry_notional_lamports": 5_000_000_000,
    }


class SealedCohortVerificationTests(unittest.TestCase):
    def test_verified_sealed_manifest_enters_cohort(self):
        self.assertTrue(_sealed_manifest_verified(_sealed_row()))

    def test_tampered_manifest_digest_is_excluded(self):
        row = _sealed_row()
        row["manifest"] = {**row["manifest"], "net_lamports": 900_000_000}
        self.assertFalse(_sealed_manifest_verified(row))

    def test_incoherent_net_is_excluded(self):
        # Digest recomputed over an incoherent net still fails:
        # net != gross - costs.
        row = _sealed_row(net_lamports=550_000_000)
        self.assertFalse(_sealed_manifest_verified(row))

    def test_position_pnl_mismatch_is_excluded(self):
        row = _sealed_row()
        row["net_pnl_sol"] = "0.9"
        self.assertFalse(_sealed_manifest_verified(row))

    def test_unsealed_close_is_excluded(self):
        row = _sealed_row()
        row["manifest"] = None
        row["manifest_digest"] = None
        row["outcome_manifest_digest"] = None
        self.assertFalse(_sealed_manifest_verified(row))

    def test_fetch_counts_excluded_and_surfaces_them(self):
        api_module._cohort_cache.clear()
        good = _sealed_row("pos-good")
        bad = _sealed_row("pos-bad")
        bad["manifest"] = {**bad["manifest"], "gross_lamports": 1}

        class _Conn:
            async def fetch(self, *_args):
                return [good, bad]

        rows, excluded = asyncio.run(
            _fetch_cohort_rows(_Conn(), uuid.uuid4()))
        self.assertEqual(len(rows), 1)
        self.assertEqual(excluded, 1)
        result = _derive_paper_strategy_cohort(rows, excluded_unverified=excluded)
        self.assertEqual(result["closed_trades"], 1)
        self.assertEqual(result["excluded_unverified"], 1)
        api_module._cohort_cache.clear()


class DecisionQuoteThrottleTests(unittest.TestCase):
    def test_fresh_serve_throttle_is_45_seconds(self):
        self.assertEqual(_CURVE_DECISION_QUOTE_THROTTLE_SECONDS, 45.0)
        window = _arm_decision_quote_throttle("mint-throttle-test", 1_000)
        self.assertEqual(window, 45.0)
        served_mono, _ = api_module._curve_decision_quote_last_success[
            "mint-throttle-test"]
        # Still throttled at 44 s, free at 45 s: claim/freshness
        # semantics unchanged, only the window halved.
        self.assertIsNotNone(
            _decision_quote_throttle_age("mint-throttle-test", served_mono + 44))
        self.assertIsNone(
            _decision_quote_throttle_age("mint-throttle-test", served_mono + 45))
        # Already-stale serve keeps the 5 s retry window.
        self.assertEqual(
            _arm_decision_quote_throttle("mint-throttle-test", 2_000), 5.0)
        api_module._curve_decision_quote_last_success.pop(
            "mint-throttle-test", None)
