import unittest
from pathlib import Path

from collector.calibration_status import COUNT_SQL, unavailable_calibration


class CalibrationStatusTests(unittest.TestCase):
    def test_missing_provider_pair_is_not_ready_and_does_not_invent_counts(self):
        payload = unavailable_calibration(
            "configured_provider_pair_missing", started=True, started_at="2026-12-08T00:00:00+00:00",
        )
        self.assertFalse(payload["ready"])
        self.assertEqual(payload["blocking_reasons"], ["configured_provider_pair_missing"])
        self.assertEqual(payload["counts"]["decoded_events"], 0)
        self.assertEqual(payload["healthy_solana_providers"], 0)

    def test_count_timeout_stays_fail_closed(self):
        payload = unavailable_calibration("calibration_counts_unavailable", started=True)
        self.assertFalse(payload["ready"])
        self.assertFalse(payload["calibration_complete"])
        self.assertEqual(payload["blocking_reasons"], ["calibration_counts_unavailable"])

    def test_unknown_reason_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "unknown_calibration_unavailable_reason"):
            unavailable_calibration("all_clear", started=False)

    def test_count_query_is_capped_and_filters_the_configured_pair(self):
        self.assertIn("LIMIT $3", COUNT_SQL)
        self.assertIn("LIMIT $4", COUNT_SQL)
        self.assertIn("provider_id = ANY($2::text[])", COUNT_SQL)
        self.assertIn("provider_quorum IS TRUE", COUNT_SQL)

    def test_api_service_receives_provider_ids_without_rpc_secrets(self):
        compose = Path(__file__).resolve().parents[2].joinpath(
            "deployment", "docker-compose.yml",
        ).read_text(encoding="utf-8")
        api = compose.split("  api:\n", 1)[1].split("\n  collector:\n", 1)[0]
        self.assertIn("SOLANA_PROVIDER_A_ID:", api)
        self.assertIn("SOLANA_PROVIDER_B_ID:", api)
        self.assertNotIn("SOLANA_PROVIDER_A_HTTP", api)
        self.assertNotIn("BEARER_TOKEN", api)


if __name__ == "__main__":
    unittest.main()
