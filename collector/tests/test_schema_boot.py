import unittest

from collector.migrate import (
    CONCURRENT_INDEX_MIGRATIONS,
    REQUIRED_SCHEMA_COLUMNS,
    concurrent_index_name,
)
from collector.raw_retention import (
    TERMINAL_DECODE_STATUSES,
    retention_settings_from_env,
    terminal_status_list,
)
from collector.runtime_entry import parse_module_command


class SchemaBootTests(unittest.TestCase):
    def test_concurrent_indexes_match_migration_files(self):
        self.assertEqual(
            concurrent_index_name("058_raw_notification_received_at_index.sql"),
            "idx_collector_raw_received_at",
        )
        self.assertEqual(
            concurrent_index_name("059_decoded_events_observed_at_index.sql"),
            "idx_collector_decoded_events_observed_at",
        )
        self.assertEqual(
            concurrent_index_name("067_market_snapshot_ohlcv_lookup_index.sql"),
            "idx_market_snapshots_ohlcv_lookup",
        )
        self.assertIsNone(concurrent_index_name("054_jupiter_unsigned_order_transactions.sql"))
        for name, index_name in CONCURRENT_INDEX_MIGRATIONS.items():
            self.assertTrue(index_name.isidentifier())
            self.assertTrue(name.endswith(".sql"))

    def test_jupiter_transaction_hash_columns_are_required_after_migrate(self):
        self.assertIn(
            ("collector_jupiter_route_quotes", "buy_transaction_sha256"),
            REQUIRED_SCHEMA_COLUMNS,
        )
        self.assertIn(
            ("collector_jupiter_route_quotes", "sell_transaction_sha256"),
            REQUIRED_SCHEMA_COLUMNS,
        )


    def test_jito_landing_research_schema_is_required_and_immutable(self):
        required = {
            ("jito_landing_experiment_assignments", "assignment_sha256"),
            ("jito_landing_experiment_assignments", "matched_pair_id"),
            ("jito_landing_experiment_assignments", "mint"),
            ("jito_landing_experiment_assignments", "market_context_sha256"),
            ("jito_landing_experiment_assignments", "observed_at_ms"),
            ("jito_landing_experiment_observations", "landing_evidence"),
            ("jito_landing_experiment_observations", "manifest_digest"),
            ("jito_landing_experiment_observations", "realized_net_pnl_lamports"),
        }
        self.assertTrue(required.issubset(set(REQUIRED_SCHEMA_COLUMNS)))
        from pathlib import Path
        root = Path(__file__).resolve().parents[2]
        migration = (root / "collector/migrations/143_jito_landing_experiment_evidence.sql").read_text()
        self.assertIn("REFERENCES live_closed_trade_outcomes(trade_id)", migration)
        self.assertIn("jito_landing_outcome_not_bound_to_sealed_trade", migration)
        self.assertIn("jito_landing_experiment_evidence_is_immutable", migration)
        self.assertIn("randomized_pre_execution", migration)

    def test_runtime_entry_accepts_compose_python_module_commands(self):
        module, extra = parse_module_command(
            ["python", "-m", "collector.api"]
        )
        self.assertEqual(module, "collector.api")
        self.assertEqual(extra, [])
        module, extra = parse_module_command(
            ["python", "-m", "collector.backfill", "--max-signatures", "10"]
        )
        self.assertEqual(module, "collector.backfill")
        self.assertEqual(extra, ["--max-signatures", "10"])

    def test_runtime_entry_rejects_unrelated_commands(self):
        with self.assertRaises(SystemExit):
            parse_module_command(["python", "-m", "collector.runtime_entry"])
        with self.assertRaises(SystemExit):
            parse_module_command(["python", "collector/api.py"])
        with self.assertRaises(SystemExit):
            parse_module_command(["python", "-m", "collector.api.py"])
        with self.assertRaises(SystemExit):
            parse_module_command(["python", "-m", "os.system"])

    def test_runtime_entry_rejection_names_the_module_and_the_allowed_form(self):
        with self.assertRaisesRegex(
            SystemExit,
            r"collector_runtime_module_not_allowed.*collector\.api\.py.*"
            r"python -m collector\.<name>",
        ):
            parse_module_command(["python", "-m", "collector.api.py"])

    def test_retention_keeps_retry_rows_and_rejects_a_short_window(self):
        self.assertEqual(
            terminal_status_list(),
            ["decoded", "no_matching_instruction", "expired"],
        )
        self.assertNotIn("failed_transaction", TERMINAL_DECODE_STATUSES)
        self.assertNotIn("pending", TERMINAL_DECODE_STATUSES)
        self.assertNotIn("transaction_unavailable", TERMINAL_DECODE_STATUSES)
        self.assertNotIn("decode_error", TERMINAL_DECODE_STATUSES)
        seconds, batch = retention_settings_from_env({})
        self.assertEqual(seconds, 48 * 3600)
        self.assertEqual(batch, 1000)
        with self.assertRaisesRegex(RuntimeError, "raw_retention_hours_out_of_range"):
            retention_settings_from_env({"COLLECTOR_RAW_RETENTION_HOURS": "1"})
        with self.assertRaisesRegex(RuntimeError, "raw_retention_configuration_invalid"):
            retention_settings_from_env({"COLLECTOR_RAW_RETENTION_HOURS": "nope"})


class DeploymentEntrypointTests(unittest.TestCase):
    def test_image_entrypoint_migrates_before_compose_command(self):
        from pathlib import Path
        root = Path(__file__).resolve().parents[2]
        dockerfile = (root / "collector" / "Dockerfile").read_text(encoding="utf-8")
        compose = (root / "deployment" / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn(
            'ENTRYPOINT ["python", "-m", "collector.runtime_entry"]',
            dockerfile,
        )
        self.assertIn('command: ["python", "-m", "collector.worker"]', compose)
        self.assertIn("COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS", compose)
        self.assertIn('command: ["python", "-m", "collector.api"]', compose)
        self.assertIn("start_period: 60s", compose)
        self.assertIn("pull_policy: build", compose)
        self.assertIn("mem_limit: 4g", compose)
        self.assertEqual(compose.count("image: pumppilot-collector:latest"), 3)
        script = (root / "deployment" / "apply_vps_update.sh").read_text(encoding="utf-8")
        self.assertIn("057_mint_extension_controls.sql", script)
        self.assertIn("058_raw_notification_received_at_index.sql", script)
        self.assertIn("062_raw_notification_expired_status.sql", script)
        self.assertIn("idx_collector_raw_received_at", script)
        self.assertIn("idx_collector_decoded_events_observed_at", script)
        self.assertIn("067_market_snapshot_ohlcv_lookup_index.sql", script)
        self.assertIn("074_raw_notification_autovacuum_tuning.sql", script)
        self.assertIn("072_paper_localnet_candidate_intents.sql", script)
        self.assertIn("073_paper_localnet_pump_curve_intents.sql", script)
        self.assertIn("--profile localnet", script)
        self.assertIn('--profile localnet config --format json | python3 -c', script)
        self.assertIn('fallocate -l "$((minimum_kb * 1024))" "$BACKUP_RESERVE_FILE"', script)
        self.assertIn("5 GiB reserve held", script)
        self.assertIn("cleanup_backup_reserve", script)
        self.assertNotIn("REQUIRED_BACKUP_KB", script)
        self.assertNotIn("pg_database_size(current_database())", script)
        self.assertIn("PAPER_LOCALNET_WORKER_ENABLED", script)
        self.assertIn("autovacuum_vacuum_scale_factor", script)
        self.assertIn("idx_market_snapshots_ohlcv_lookup", script)
        self.assertNotIn("getSlot(finalized)", script)
        self.assertNotIn("finalized slots", script)


if __name__ == "__main__":
    unittest.main()
