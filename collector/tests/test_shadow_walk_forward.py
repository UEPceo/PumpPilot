import json
import math
import tempfile
import unittest
from pathlib import Path

from collector.shadow_walk_forward import (
    FOLD_FRACTIONS,
    MIN_BUCKET_SAMPLES,
    bucket_key,
    bucket_metrics_by_horizon,
    bucket_metrics_by_source,
    bucket_source,
    build_report,
    dataset_digest,
    learner_coverage,
    load_rows_from_json,
    normalize_shadow_row,
    prepare_rows,
    rows_by_bucket_source,
    run_walk_forward,
    score_band,
    select_buckets,
    select_buckets_by_horizon,
    series_metrics,
)

BASE_MS = 1_764_000_000_000  # 2025-11-27T00:00:00Z-ish, chronological fixture time


def row(*, index=0, offset_ms=0, action="EnterPaper", score=80,
        gross=0.03, mfe=0.05, mae=-0.01, horizon=300, regime=None,
        setup=None, account="acct-1", observation=None, mint="MintA"):
    result = {
        "account_id": account,
        "observation_id": observation or f"obs-{index:04d}",
        "mint": mint,
        "horizon_seconds": horizon,
        "observed_at_ms": BASE_MS + offset_ms,
        "decision_action": action,
        "decision_score": score,
        "shadow_return_fraction": gross,
        "max_favorable_excursion_fraction": mfe,
        "max_adverse_excursion_fraction": mae,
        "sample_count": 5,
        "max_gap_seconds": 60,
        "label_source": "dexscreener_same_pair_snapshot_path",
    }
    if regime is not None:
        result["regime"] = regime
    if setup is not None:
        result["setup"] = setup
    return result


def series(*, count, start_offset_ms=0, step_ms=60_000, index_base=0, **kwargs):
    return [row(index=index_base + i, offset_ms=start_offset_ms + i * step_ms,
                **kwargs)
            for i in range(count)]


class BucketKeyTests(unittest.TestCase):
    def test_regime_setup_bucket_when_evidence_present(self):
        self.assertEqual(
            bucket_key({"regime": 2, "setup": 17, "decision_action": "Watch",
                        "decision_score": 42}),
            "regime=2/setup=17")

    def test_action_score_band_fallback_without_regime_setup(self):
        self.assertEqual(
            bucket_key({"regime": None, "setup": None,
                        "decision_action": "EnterPaper", "decision_score": 85}),
            "action=EnterPaper/score_band=80-99")
        self.assertEqual(score_band(0), "0-19")
        self.assertEqual(score_band(100), "100-100")

    def test_partial_regime_setup_falls_back(self):
        self.assertEqual(
            bucket_key({"regime": 2, "setup": None,
                        "decision_action": "Watch", "decision_score": 10}),
            "action=Watch/score_band=0-19")


class BucketSourceTests(unittest.TestCase):
    def test_learner_source_only_with_int_regime_and_setup(self):
        self.assertEqual(bucket_source({"regime": 2, "setup": 17}), "learner")

    def test_fallback_source_without_regime_or_setup(self):
        self.assertEqual(bucket_source({"regime": None, "setup": None}),
                         "fallback")
        self.assertEqual(bucket_source({"regime": 2, "setup": None}),
                         "fallback")
        self.assertEqual(bucket_source({"regime": None, "setup": 17}),
                         "fallback")

    def test_bool_regime_or_setup_is_fallback_not_learner(self):
        self.assertEqual(bucket_source({"regime": True, "setup": 17}),
                         "fallback")
        self.assertEqual(bucket_source({"regime": 2, "setup": False}),
                         "fallback")

    def test_normalized_row_carries_bucket_source(self):
        learner, _ = normalize_shadow_row(row(regime=1, setup=3))
        self.assertEqual(learner["bucket_source"], "learner")
        fallback, _ = normalize_shadow_row(row())
        self.assertEqual(fallback["bucket_source"], "fallback")

    def test_bucket_metrics_by_source_splits_learner_from_fallback(self):
        rows, _ = prepare_rows(
            series(count=5, gross=0.04, regime=2, setup=17)
            + series(count=5, gross=-0.02, start_offset_ms=5 * 60_000,
                     index_base=100))
        split = bucket_metrics_by_source(
            rows, round_trip_cost_fraction=0.0206, cost_stress_multiplier=1.5)
        self.assertEqual(set(split), {"learner", "fallback"})
        self.assertEqual(list(split["learner"]), ["regime=2/setup=17"])
        self.assertEqual(list(split["fallback"]),
                         ["action=EnterPaper/score_band=80-99"])
        self.assertAlmostEqual(
            split["learner"]["regime=2/setup=17"]["mean_gross_return"], 0.04)
        self.assertAlmostEqual(
            split["fallback"]["action=EnterPaper/score_band=80-99"]
            ["mean_gross_return"], -0.02)

    def test_bucket_metrics_by_source_keeps_both_keys_when_one_is_empty(self):
        rows, _ = prepare_rows(series(count=5, gross=0.04, regime=2, setup=17))
        split = bucket_metrics_by_source(
            rows, round_trip_cost_fraction=0.0206, cost_stress_multiplier=1.5)
        self.assertEqual(split["fallback"], {})
        self.assertEqual(rows_by_bucket_source(rows),
                         {"learner": 5, "fallback": 0})


class NormalizeTests(unittest.TestCase):
    def test_valid_row_normalizes_and_keeps_bucket(self):
        normalized, reason = normalize_shadow_row(
            row(regime=1, setup=3, gross=0.02))
        self.assertIsNone(reason)
        self.assertEqual(normalized["bucket"], "regime=1/setup=3")
        self.assertAlmostEqual(normalized["gross_return"], 0.02)
        self.assertEqual(normalized["horizon_seconds"], 300)

    def test_calibration_mode_label_defaults_false_and_rejects_non_bool(self):
        # PAPER calibration mode (D1): rows whose decision passed stage 5
        # via the exemption carry the label; old exports without the field
        # read as standard rows, never as calibration rows.
        normalized, reason = normalize_shadow_row(
            {**row(), "calibration_mode": True})
        self.assertIsNone(reason)
        self.assertTrue(normalized["calibration_mode"])
        normalized, reason = normalize_shadow_row(row())
        self.assertIsNone(reason)
        self.assertFalse(normalized["calibration_mode"])
        normalized, reason = normalize_shadow_row(
            {**row(), "calibration_mode": "yes"})
        self.assertIsNone(normalized)
        self.assertEqual(reason, "invalid_calibration_mode")

    def test_report_counts_calibration_cohort_separately(self):
        rows = series(count=3, gross=0.04) + [
            {**row(index=100 + i, offset_ms=(3 + i) * 60_000,
                   action="EnterPaperResearch", gross=0.02),
             "calibration_mode": True}
            for i in range(2)
        ]
        report = build_report(rows, min_bucket_samples=MIN_BUCKET_SAMPLES,
                              round_trip_cost_fraction=0.0,
                              cost_stress_multiplier=1.0)
        self.assertEqual(report["rows_by_calibration_mode"],
                         {"calibration_mode": 2, "standard": 3})

    def test_rejects_invalid_rows_without_clipping(self):
        bad = [
            ("unsupported_horizon", row(horizon=60)),
            ("unknown_decision_action", row(action="Buy")),
            ("invalid_decision_score", row(score=101)),
            ("invalid_shadow_return_fraction", row(gross=11.0)),
            ("invalid_shadow_return_fraction", row(gross=float("nan"))),
            ("invalid_max_favorable_excursion", row(mfe=-0.01)),
            ("invalid_max_adverse_excursion", row(mae=0.01)),
            ("insufficient_path_samples",
             {**row(), "sample_count": 2}),
            ("invalid_max_gap_seconds", {**row(), "max_gap_seconds": 121}),
            ("unknown_label_source",
             {**row(), "label_source": "made_up_source"}),
            ("missing_identity_fields", {**row(), "mint": ""}),
        ]
        for expected_reason, bad_row in bad:
            with self.subTest(reason=expected_reason):
                normalized, reason = normalize_shadow_row(bad_row)
                self.assertIsNone(normalized)
                self.assertEqual(reason, expected_reason)

    def test_prepare_dedupes_and_sorts_chronologically(self):
        rows = [row(index=2, offset_ms=2000), row(index=1, offset_ms=1000),
                row(index=1, offset_ms=1000), row(index=0, offset_ms=0)]
        prepared, counts = prepare_rows(rows)
        self.assertEqual(counts["duplicate_rows"], 1)
        self.assertEqual([r["observation_id"] for r in prepared],
                         ["obs-0000", "obs-0001", "obs-0002"])
        self.assertEqual([r["observed_at_ms"] for r in prepared],
                         sorted(r["observed_at_ms"] for r in prepared))

    def test_same_observation_different_horizon_is_not_a_duplicate(self):
        prepared, counts = prepare_rows(
            [row(index=0, horizon=300), row(index=0, horizon=900)])
        self.assertEqual(len(prepared), 2)
        self.assertEqual(counts["duplicate_rows"], 0)


class MetricsTests(unittest.TestCase):
    def test_cost_haircut_and_stress_are_applied(self):
        rows, _ = prepare_rows(series(count=10, gross=0.05))
        metrics = series_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        self.assertEqual(metrics["n"], 10)
        self.assertAlmostEqual(metrics["mean_gross_return"], 0.05)
        self.assertAlmostEqual(metrics["mean_net_return"], 0.05 - 0.0206)
        self.assertAlmostEqual(metrics["mean_net_return_stressed"],
                               0.05 - 1.5 * 0.0206)
        self.assertAlmostEqual(metrics["win_rate"], 1.0)
        # Constant series: no variance, HAC lower bound fails closed.
        self.assertIsNone(metrics["lcb95_hac_gross"])

    def test_profit_factor_and_win_rate(self):
        rows, _ = prepare_rows(
            series(count=4, gross=0.04)
            + series(count=4, gross=-0.02, start_offset_ms=4 * 60_000,
                     index_base=100))
        metrics = series_metrics(rows, round_trip_cost_fraction=0.0,
                                 cost_stress_multiplier=1.0)
        self.assertAlmostEqual(metrics["profit_factor"], 2.0)
        self.assertAlmostEqual(metrics["win_rate"], 0.5)

    def test_empty_series_reports_n_zero(self):
        metrics = series_metrics([], round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        self.assertEqual(metrics["n"], 0)
        self.assertIsNone(metrics["mean_gross_return"])


class SelectionTests(unittest.TestCase):
    def test_positive_hac_lower_bound_selects_varied_positive_bucket(self):
        varied = [0.03 if i % 2 == 0 else 0.05 for i in range(40)]
        rows, _ = prepare_rows(
            [row(index=i, offset_ms=i * 60_000, gross=value)
             for i, value in enumerate(varied)])
        from collector.shadow_walk_forward import bucket_metrics
        metrics = bucket_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        bucket = rows[0]["bucket"]
        self.assertIsNotNone(metrics[bucket]["lcb95_hac_gross"])
        self.assertGreater(metrics[bucket]["lcb95_hac_gross"], 0)
        self.assertEqual(select_buckets(metrics, min_bucket_samples=30),
                         [bucket])

    def test_constant_series_fails_closed_and_is_not_selected(self):
        rows, _ = prepare_rows(series(count=40, gross=0.04))
        from collector.shadow_walk_forward import bucket_metrics
        metrics = bucket_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        self.assertIsNone(metrics[rows[0]["bucket"]]["lcb95_hac_gross"])
        self.assertEqual(select_buckets(metrics, min_bucket_samples=30), [])

    def test_small_bucket_is_not_selected(self):
        varied = [0.03 if i % 2 == 0 else 0.05 for i in range(10)]
        rows, _ = prepare_rows(
            [row(index=i, offset_ms=i * 60_000, gross=value)
             for i, value in enumerate(varied)])
        from collector.shadow_walk_forward import bucket_metrics
        metrics = bucket_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        self.assertEqual(select_buckets(metrics, min_bucket_samples=30), [])

    def test_negative_edge_bucket_is_not_selected(self):
        varied = [-0.03 if i % 2 == 0 else -0.01 for i in range(40)]
        rows, _ = prepare_rows(
            [row(index=i, offset_ms=i * 60_000, gross=value)
             for i, value in enumerate(varied)])
        from collector.shadow_walk_forward import bucket_metrics
        metrics = bucket_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        self.assertEqual(select_buckets(metrics, min_bucket_samples=30), [])


class LearnerAlignedSelectionTests(unittest.TestCase):
    def test_gross_positive_but_net_nonpositive_bucket_is_not_selected(self):
        # Gross +1%/+3% alternating: mean gross 0.02, HAC LCB gross > 0 --
        # but after the 0.0206 flat cost haircut the mean net is -0.0006
        # and the HAC LCB net is <= 0, so the learner's AllowValidated
        # mirror (mean net > 0 and LCB95 HAC net > 0) must reject it.
        varied = [0.01 if i % 2 == 0 else 0.03 for i in range(40)]
        rows, _ = prepare_rows(
            [row(index=i, offset_ms=i * 60_000, gross=value)
             for i, value in enumerate(varied)])
        from collector.shadow_walk_forward import bucket_metrics
        metrics = bucket_metrics(rows, round_trip_cost_fraction=0.0206,
                                 cost_stress_multiplier=1.5)
        bucket = rows[0]["bucket"]
        self.assertIsNotNone(metrics[bucket]["lcb95_hac_gross"])
        self.assertGreater(metrics[bucket]["lcb95_hac_gross"], 0)
        self.assertLess(metrics[bucket]["mean_net_return"], 0)
        self.assertIsNotNone(metrics[bucket]["lcb95_hac_net"])
        self.assertLessEqual(metrics[bucket]["lcb95_hac_net"], 0)
        self.assertEqual(select_buckets(metrics, min_bucket_samples=30), [])

    def test_same_bucket_selected_only_at_positive_horizon(self):
        # Same learner bucket, same observations: negative at 5m, positive
        # at 60m. The bucket key is (horizon, bucket), so it must be
        # selected at 60m only -- never on its mixed-horizon average.
        rows = []
        for i in range(100):
            rows.append(row(index=i, offset_ms=i * 60_000,
                            gross=-0.03 if i % 2 == 0 else -0.01,
                            horizon=300, action="EnterPaper", score=80,
                            regime=2, setup=17))
            rows.append(row(index=i, offset_ms=i * 60_000,
                            gross=0.03 if i % 2 == 0 else 0.05,
                            horizon=3600, action="EnterPaper", score=80,
                            regime=2, setup=17,
                            observation=f"obs-{i:04d}"))
        prepared, _ = prepare_rows(rows)
        report = run_walk_forward(prepared)
        self.assertEqual(len(report["folds"]), len(FOLD_FRACTIONS))
        for fold in report["folds"]:
            selected_by_horizon = fold["selected_buckets_by_horizon"]
            self.assertEqual(selected_by_horizon[300], [])
            self.assertEqual(selected_by_horizon[3600],
                             ["regime=2/setup=17"])
            # Flat union still lists the bucket (selected at 60m).
            self.assertIn("regime=2/setup=17", fold["selected_buckets"])
            # OOS metrics for the bucket exist only at 60m.
            test_by_horizon = fold["test_metrics_selected_by_horizon"]
            self.assertNotIn("regime=2/setup=17",
                             test_by_horizon.get(300, {}))
            self.assertIn("regime=2/setup=17", test_by_horizon[3600])
            # Learner buckets by horizon keep the two horizons apart
            # (train counts per fold are odd/even, so compare to 2 places).
            learner_by_horizon = fold["learner_buckets_by_horizon"]
            self.assertAlmostEqual(
                learner_by_horizon[300]["regime=2/setup=17"]
                ["mean_gross_return"], -0.02, places=2)
            self.assertAlmostEqual(
                learner_by_horizon[3600]["regime=2/setup=17"]
                ["mean_gross_return"], 0.04, places=2)

    def test_no_learner_rows_reports_zero_coverage_with_warning(self):
        prepared, _ = prepare_rows(series(count=100, gross=0.04))
        self.assertEqual(learner_coverage(prepared)["learner_fraction"], 0)
        self.assertIsNotNone(learner_coverage(prepared)["warning"])
        report = build_report(
            series(count=100, gross=0.04),
            min_bucket_samples=MIN_BUCKET_SAMPLES,
            round_trip_cost_fraction=0.0206, cost_stress_multiplier=1.5)
        coverage = report["learner_coverage"]
        self.assertEqual(coverage["learner_rows"], 0)
        self.assertEqual(coverage["total_rows"], 100)
        self.assertEqual(coverage["learner_fraction"], 0)
        self.assertIsNotNone(coverage["warning"])
        self.assertIn("no_learner_rows", coverage["warning"])
        self.assertEqual(report["rows_by_bucket_source"],
                         {"learner": 0, "fallback": 100})
        for fold in report["folds"]:
            training_coverage = fold["learner_coverage"]["training"]
            self.assertEqual(training_coverage["learner_rows"], 0)
            self.assertEqual(training_coverage["learner_fraction"], 0)
            self.assertIsNotNone(training_coverage["warning"])
            self.assertEqual(fold["learner_buckets_by_horizon"], {300: {}})


class WalkForwardTests(unittest.TestCase):
    def _mixed_rows(self, *, count_per_bucket=1000):
        # Good bucket: alternating +3%/+5% gross; bad bucket: -3%/-1%.
        good = [row(index=i, offset_ms=i * 60_000,
                    gross=0.03 if i % 2 == 0 else 0.05,
                    action="EnterPaper", score=80, regime=2, setup=17)
                for i in range(count_per_bucket)]
        bad = [row(index=10000 + i, offset_ms=i * 60_000,
                   gross=-0.03 if i % 2 == 0 else -0.01,
                   action="EnterPaper", score=80, regime=2, setup=99,
                   observation=f"bad-{i:04d}")
               for i in range(count_per_bucket)]
        return good + bad

    def test_no_leakage_between_train_and_test_windows(self):
        prepared, _ = prepare_rows(self._mixed_rows())
        report = run_walk_forward(prepared)
        for fold in report["folds"]:
            self.assertLessEqual(fold["training_end_ms"],
                                 fold["test_start_ms_exclusive"])
            self.assertEqual(fold["training_end_ms"],
                             fold["test_start_ms_exclusive"])
            self.assertLess(fold["test_start_ms_exclusive"],
                            fold["test_end_ms"])

    def test_good_bucket_selected_and_bad_bucket_excluded_out_of_sample(self):
        prepared, _ = prepare_rows(self._mixed_rows())
        report = run_walk_forward(prepared)
        self.assertEqual(len(report["folds"]), len(FOLD_FRACTIONS))
        for fold in report["folds"]:
            self.assertIn("regime=2/setup=17", fold["selected_buckets"])
            self.assertNotIn("regime=2/setup=99", fold["selected_buckets"])
        pooled = report["pooled_out_of_sample"]["metrics"]
        self.assertGreater(pooled["n"], 0)
        self.assertAlmostEqual(pooled["mean_gross_return"], 0.04, places=6)
        self.assertGreater(pooled["lcb95_hac_gross"], 0)
        self.assertEqual(report["status"], "reported")
        self.assertEqual(report["calibration_status"],
                         "uncalibrated_no_closed_cohort")
        self.assertIsNone(report["expected_gross_edge_fraction"])

    def test_learner_and_fallback_buckets_reported_separately(self):
        # Good learner bucket and good fallback bucket, same returns: both
        # must be selected, but never merged into one bucket class.
        learner_good = [row(index=i, offset_ms=i * 60_000,
                            gross=0.03 if i % 2 == 0 else 0.05,
                            action="EnterPaper", score=80, regime=2, setup=17)
                        for i in range(1000)]
        fallback_good = [row(index=10000 + i, offset_ms=i * 60_000,
                             gross=0.03 if i % 2 == 0 else 0.05,
                             action="EnterPaper", score=80,
                             observation=f"fb-{i:04d}")
                         for i in range(1000)]
        prepared, _ = prepare_rows(learner_good + fallback_good)
        report = run_walk_forward(prepared)
        self.assertEqual(report["status"], "reported")
        for fold in report["folds"]:
            by_source = fold["selected_buckets_by_source"]
            self.assertEqual(set(by_source), {"learner", "fallback"})
            self.assertEqual(by_source["learner"], ["regime=2/setup=17"])
            self.assertEqual(by_source["fallback"],
                             ["action=EnterPaper/score_band=80-99"])
            # The per-source selection partitions the flat selection.
            self.assertEqual(sorted(by_source["learner"] + by_source["fallback"]),
                             sorted(fold["selected_buckets"]))
            self.assertEqual(
                fold["rows_by_bucket_source"]["training"],
                {"learner": fold["training_rows"] // 2,
                 "fallback": fold["training_rows"] // 2})
            # Selection is per (horizon, bucket): both buckets selected at 300s.
            self.assertEqual(fold["selected_buckets_by_horizon"],
                             {300: ["action=EnterPaper/score_band=80-99",
                                    "regime=2/setup=17"]})
            selected_by_horizon_source = \
                fold["test_metrics_selected_by_horizon_and_source"]
            self.assertEqual(set(selected_by_horizon_source), {300})
            self.assertEqual(set(selected_by_horizon_source[300]),
                             {"learner", "fallback"})
            self.assertIn("regime=2/setup=17",
                          selected_by_horizon_source[300]["learner"])
            self.assertIn("action=EnterPaper/score_band=80-99",
                          selected_by_horizon_source[300]["fallback"])
            # Learner buckets by horizon: only the learner bucket, at 300s.
            self.assertEqual(
                list(fold["learner_buckets_by_horizon"][300]),
                ["regime=2/setup=17"])
        pooled = report["pooled_out_of_sample"]
        self.assertEqual(set(pooled["by_horizon_and_source"]), {300})
        self.assertEqual(
            list(pooled["by_horizon_and_source"][300]["learner"]),
            ["regime=2/setup=17"])
        self.assertEqual(
            list(pooled["by_horizon_and_source"][300]["fallback"]),
            ["action=EnterPaper/score_band=80-99"])
        self.assertEqual(pooled["rows_by_bucket_source"],
                         {"learner": pooled["metrics"]["n"] // 2,
                          "fallback": pooled["metrics"]["n"] // 2})
        self.assertEqual(
            pooled["by_horizon_and_source"][300]["learner"]
            ["regime=2/setup=17"]["n"]
            + pooled["by_horizon_and_source"][300]["fallback"]
            ["action=EnterPaper/score_band=80-99"]["n"],
            pooled["metrics"]["n"])

    def test_counterfactual_split_separates_entered_from_not_entered(self):
        entered = [row(index=i, offset_ms=i * 60_000, gross=0.04,
                       action="EnterPaper", score=80)
                   for i in range(600)]
        watched = [row(index=10000 + i, offset_ms=i * 60_000, gross=-0.02,
                       action="Watch", score=40,
                       observation=f"watch-{i:04d}")
                   for i in range(600)]
        prepared, _ = prepare_rows(entered + watched)
        report = run_walk_forward(prepared)
        fold = report["folds"][0]
        counterfactual = fold["test_counterfactual"]
        self.assertGreater(counterfactual["entered_rows"], 0)
        self.assertGreater(counterfactual["not_entered_rows"], 0)
        self.assertAlmostEqual(counterfactual["entered_mean_gross_return"],
                               0.04, places=6)
        self.assertAlmostEqual(counterfactual["not_entered_mean_gross_return"],
                               -0.02, places=6)

    def test_insufficient_data_below_500_oos(self):
        prepared, _ = prepare_rows(series(count=100, gross=0.04))
        report = run_walk_forward(prepared)
        self.assertEqual(report["status"], "insufficient_data")
        self.assertIn("500", report["reason"])
        self.assertIsNone(report["expected_gross_edge_fraction"])

    def test_empty_input_is_insufficient(self):
        report = run_walk_forward([])
        self.assertEqual(report["status"], "insufficient_data")
        self.assertEqual(report["reason"], "no_shadow_rows")

    def test_report_never_claims_what_shadow_data_cannot_prove(self):
        raw = self._mixed_rows()
        report = build_report(raw,
                              min_bucket_samples=MIN_BUCKET_SAMPLES,
                              round_trip_cost_fraction=0.0206,
                              cost_stress_multiplier=1.5)
        self.assertEqual(report["service"], "pumppilot-shadow-walk-forward")
        self.assertFalse(report["execution"]["fills"])
        self.assertFalse(report["execution"]["gate_changes"])
        self.assertTrue(any("No fills exist" in item
                            for item in report["does_not_prove"]))
        self.assertEqual(report["row_counts"]["rows_loaded"], 2000)
        self.assertEqual(report["rows_by_horizon_seconds"], {300: 2000})
        self.assertEqual(report["rows_by_bucket_source"],
                         {"learner": 2000, "fallback": 0})


class DigestAndLoadTests(unittest.TestCase):
    def test_digest_is_order_independent_but_content_sensitive(self):
        rows = series(count=5, gross=0.03)
        self.assertEqual(dataset_digest(rows), dataset_digest(list(reversed(rows))))
        changed = [dict(rows[0], shadow_return_fraction=0.09), *rows[1:]]
        self.assertNotEqual(dataset_digest(rows), dataset_digest(changed))

    def test_load_json_array_and_ndjson(self):
        rows = series(count=3, gross=0.02)
        with tempfile.TemporaryDirectory() as tmp:
            array_path = Path(tmp) / "rows.json"
            array_path.write_text(json.dumps(rows), encoding="utf-8")
            self.assertEqual(len(load_rows_from_json(array_path)), 3)
            ndjson_path = Path(tmp) / "rows.ndjson"
            ndjson_path.write_text(
                "\n".join(json.dumps(item) for item in rows), encoding="utf-8")
            self.assertEqual(len(load_rows_from_json(ndjson_path)), 3)
            empty_path = Path(tmp) / "empty.json"
            empty_path.write_text("[]", encoding="utf-8")
            self.assertEqual(load_rows_from_json(empty_path), [])


if __name__ == "__main__":
    unittest.main()
