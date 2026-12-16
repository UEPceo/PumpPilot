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
        self.assertIn("LIMIT $5", COUNT_SQL)
        self.assertIn("LIMIT $6", COUNT_SQL)
        self.assertIn("provider_quorum IS TRUE", COUNT_SQL)

    def test_dual_provider_is_two_exists_probes_not_a_correlated_count(self):
        # COUNT(DISTINCT provider_id) per event with no ordering took 19.3 s
        # on the VPS against the 3 s budget (2026-12-16), so ready could
        # never become true. Both configured providers must be probed
        # explicitly; that is exactly distinct=2 over the configured pair.
        self.assertNotIn("COUNT(DISTINCT", COUNT_SQL)
        self.assertEqual(COUNT_SQL.count("s.provider_id = ($2::text[])[1]"), 2)
        self.assertEqual(COUNT_SQL.count("s.provider_id = ($2::text[])[2]"), 2)

    def test_counts_scan_newest_first_so_the_cap_is_reached_early(self):
        self.assertEqual(COUNT_SQL.count("ORDER BY e.observed_at DESC"), 2)
        self.assertEqual(COUNT_SQL.count("ORDER BY observed_at DESC"), 2)
        self.assertEqual(COUNT_SQL.count("observed_at >= $1"), 4)

    def test_calibration_indexes_are_registered_concurrent_migrations(self):
        collector = Path(__file__).resolve().parents[1]
        runner = collector.joinpath("migrate.py").read_text(encoding="utf-8")
        for name, index in (
            ("084_decoded_event_sources_dual_provider_index.sql",
             "idx_decoded_event_sources_dual_provider"),
            ("085_decoded_events_observed_covering_index.sql",
             "idx_decoded_events_observed_covering"),
            ("086_curve_quotes_quorum_observed_index.sql",
             "idx_curve_quotes_quorum_observed"),
            ("087_market_snapshots_observed_index.sql",
             "idx_market_snapshots_observed"),
        ):
            self.assertIn(f'"{name}": "{index}"', runner)
            sql = collector.joinpath("migrations", name).read_text(
                encoding="utf-8")
            self.assertIn("CREATE INDEX CONCURRENTLY", sql)
            self.assertIn(index, sql)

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
