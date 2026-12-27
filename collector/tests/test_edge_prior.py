"""Educational prior (F1-F3, design 2026-12-27) unit tests.

Pure tests only: the offline constructor's mathematics (validation,
winsorize + haircut, deterministic quantiles, dataset digest) and
the Python mirror of the combined estimator in shadow_walk_forward.
The invariants they pin are the design's: kappa is bounded by
construction, a prior alone never estimates, every combined result
carries its provenance triple, and the faithful pool — net of the
repo's own cost haircut — is centred negative.
"""
import math
import unittest

from collector.build_bucket_prior import (
    MAX_KAPPA,
    build_artifact,
    equispaced_quantiles,
    net_pool,
    validate_kappa,
)
from collector.shadow_walk_forward import assess_with_prior

NOW_MS = 1_767_000_000_000
WINDOW_START = NOW_MS - 14 * 86_400_000


def _row(value, *, at_ms=NOW_MS - 1000, horizon=900, obs="obs-1", account="acc-1"):
    return {
        "account_id": account, "observation_id": obs,
        "horizon_seconds": horizon, "observed_at_ms": at_ms,
        "shadow_return_fraction": value,
    }


class KappaBoundsTests(unittest.TestCase):
    def test_kappa_bounds_are_hard(self):
        self.assertEqual(validate_kappa(1), 1)
        self.assertEqual(validate_kappa(5), 5)
        self.assertEqual(validate_kappa(MAX_KAPPA), MAX_KAPPA)
        for bad in (0, 11, 30, -1, 2.5, "5", True, None):
            with self.assertRaises(ValueError, msg=f"kappa={bad!r}"):
                validate_kappa(bad)


class NetPoolTests(unittest.TestCase):
    def test_haircut_and_winsorize(self):
        rows = [
            _row(0.10, obs="a"),            # plain: 0.10 - 0.0256
            _row(5.0, obs="b"),             # winsorized to 2.0
            _row(-0.5, obs="c"),            # plain negative
        ]
        pool, counts = net_pool(rows, horizon_seconds=900,
                                window_start_ms=WINDOW_START, window_end_ms=NOW_MS)
        self.assertEqual(counts["rows_used"], 3)
        self.assertEqual(counts["winsorized"], 1)
        self.assertAlmostEqual(pool[0], 0.10 - 0.0256)
        self.assertAlmostEqual(pool[1], 2.0 - 0.0256)
        self.assertAlmostEqual(pool[2], -0.5 - 0.0256)

    def test_rejections_are_counted_never_imputed(self):
        rows = [
            _row(0.01, obs="ok"),
            _row(0.01, obs="old", at_ms=WINDOW_START - 1),
            _row(0.01, obs="other-horizon", horizon=300),
            _row(-1.5, obs="corrupt"),
            _row(float("nan"), obs="nan"),
            _row(500.0, obs="absurd"),
        ]
        pool, counts = net_pool(rows, horizon_seconds=900,
                                window_start_ms=WINDOW_START, window_end_ms=NOW_MS)
        self.assertEqual(len(pool), 1)
        self.assertEqual(counts["rejected_window"], 1)
        self.assertEqual(counts["rejected_horizon"], 1)
        self.assertEqual(counts["rejected_invalid"], 3)


class QuantileTests(unittest.TestCase):
    def test_equispaced_quantiles_are_deterministic_and_spread(self):
        values = [i / 100.0 - 0.5 for i in range(101)]  # -0.50 .. +0.50
        pseudo = equispaced_quantiles(values, 5)
        self.assertEqual(pseudo, equispaced_quantiles(values, 5))
        self.assertEqual(len(pseudo), 5)
        self.assertLess(pseudo[0], -0.35)
        self.assertGreater(pseudo[-1], 0.35)
        # Median quantile lands on the pool median.
        self.assertAlmostEqual(pseudo[2], 0.0, places=9)

    def test_pool_smaller_than_kappa_is_an_error(self):
        with self.assertRaises(ValueError):
            equispaced_quantiles([0.01, -0.02], 5)


class BuildArtifactTests(unittest.TestCase):
    def _rows(self):
        rows = []
        for i in range(60):
            rows.append(_row(-0.10 + (i % 9) * 0.02, obs=f"obs-{i}",
                             at_ms=WINDOW_START + i * 1000))
        return rows

    def test_artifact_shape_and_digest_stability(self):
        artifact, counts = build_artifact(
            self._rows(), kappa=5, built_at_ms=NOW_MS)
        self.assertEqual(artifact["source"], "synthetic_prior")
        self.assertEqual(artifact["scope"], "regime")
        self.assertIsNone(artifact["regime"])
        self.assertEqual(artifact["kappa"], 5)
        self.assertEqual(len(artifact["pseudo_values"]), 5)
        self.assertAlmostEqual(
            artifact["prior_mean"],
            sum(artifact["pseudo_values"]) / 5)
        self.assertEqual(artifact["dataset"]["n_rows"], counts["rows_used"])
        self.assertEqual(len(artifact["dataset"]["digest"]), 64)
        # Digest is independent of input order.
        shuffled, _ = build_artifact(
            list(reversed(self._rows())), kappa=5, built_at_ms=NOW_MS)
        self.assertEqual(shuffled["dataset"]["digest"],
                         artifact["dataset"]["digest"])
        self.assertEqual(shuffled["pseudo_values"], artifact["pseudo_values"])

    def test_window_cap_is_enforced(self):
        with self.assertRaises(ValueError):
            build_artifact(self._rows(), kappa=5, window_days=15,
                           built_at_ms=NOW_MS)


class MirrorEstimatorTests(unittest.TestCase):
    POOL = [-0.14, -0.06, -0.021, 0.004, 0.062]

    def test_prior_alone_never_estimates(self):
        result = assess_with_prior([], self.POOL * 2)  # kappa 10, no real
        self.assertEqual(result["sample_count"], 10)
        self.assertEqual(result["action"], "ReduceResearchOnly")
        self.assertIsNone(result["mean_net_return"])
        self.assertIsNone(result["lower_confidence_bound"])

    def test_combined_reaches_estimation_earlier(self):
        real = [self.POOL[i % len(self.POOL)] for i in range(25)]
        real_only = assess_with_prior(real, [])
        self.assertIsNone(real_only["mean_net_return"])
        combined = assess_with_prior(real, self.POOL)
        self.assertEqual(combined["sample_count"], 30)
        self.assertIsNotNone(combined["mean_net_return"])
        # Faithful prior + consistent real stream: negative estimate.
        self.assertEqual(combined["action"], "Block")
        self.assertLess(combined["mean_net_return"], 0)

    def test_provenance_triple_is_inseparable(self):
        result = assess_with_prior([0.01] * 3, self.POOL)
        self.assertEqual(result["source"], "synthetic_prior")
        self.assertEqual(result["n_real"], 3)
        self.assertEqual(result["kappa"], 5)
        self.assertAlmostEqual(result["prior_mean"], sum(self.POOL) / 5)

    def test_constant_combined_series_fails_closed(self):
        # Fabricated certainty: a constant series has no estimable
        # uncertainty, exactly like the Rust statistics guard.
        result = assess_with_prior([0.01] * 25, [0.01] * 5)
        self.assertEqual(result["action"], "Block")
        self.assertEqual(result["reason"], "invalid_hac_edge_statistics")

    def test_cooldown_precedes_sample_minimum(self):
        real = [0.02] * 25 + [-0.01] * 5
        result = assess_with_prior(real, self.POOL)
        self.assertEqual(result["action"], "Block")
        self.assertEqual(result["reason"], "five_consecutive_net_losses_cooldown")


if __name__ == "__main__":
    unittest.main()
