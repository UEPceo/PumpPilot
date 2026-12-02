import unittest
from datetime import datetime, timedelta, timezone

from collector.shadow_outcomes import build_shadow_label


class ShadowOutcomeTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
        self.observation = {
            "observed_at_ms": int(self.start.timestamp() * 1000),
            "action": "Reject", "score": 42,
            "evidence": {"indicator_intelligence": {"version": 1, "values": [0.1] * 16}},
        }

    def rows(self, *, gaps=(60, 60, 60, 60, 60, 60), prices=(1, 1.1, 0.9, 1.2, 1.05, 1.15, 1.1)):
        rows = []
        current = self.start
        for index, (gap, price) in enumerate(zip((0, *gaps), prices)):
            current += timedelta(seconds=gap)
            rows.append({
                "snapshot_id": index + 1, "pair_address": "PairSame",
                "observed_at": current, "price_usd": str(price),
            })
        return rows

    def test_builds_same_pair_counterfactual_path_and_excursions(self):
        rows = self.rows()
        label = build_shadow_label(self.observation, rows, 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["pair_address"], "PairSame")
        self.assertEqual(label["sample_count"], 6)
        self.assertGreater(float(label["max_favorable_excursion_fraction"]), 0)
        self.assertLess(float(label["max_adverse_excursion_fraction"]), 0)
        self.assertEqual(label["indicator_features"]["version"], 1)
        self.assertEqual(label["exit_snapshot_id"], 6)

    def test_rejects_unsupported_horizon(self):
        with self.assertRaises(ValueError):
            build_shadow_label(self.observation, self.rows(), 600)

    def test_rejects_insufficient_samples_and_stale_gaps(self):
        self.assertIsNone(build_shadow_label(self.observation, self.rows(gaps=(60,)), 300))
        stale = self.rows(gaps=(60, 60, 60, 180, 60, 60))
        self.assertIsNone(build_shadow_label(self.observation, stale, 300))

    def test_does_not_label_without_mature_horizon_endpoint(self):
        short = self.rows(gaps=(30, 30))
        self.assertIsNone(build_shadow_label(self.observation, short, 300))

    def test_excursions_are_zero_clamped_when_price_moves_one_way(self):
        rows = self.rows(prices=(1, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6))
        label = build_shadow_label(self.observation, rows, 300)
        self.assertEqual(float(label["max_adverse_excursion_fraction"]), 0.0)


if __name__ == "__main__":
    unittest.main()
