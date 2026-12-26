import pathlib
import unittest

from collector.candidate_discovery import demand_flow_lateral_sql
from collector.derived_retention import DERIVED_TABLES, derived_retention_policy_from_env
from collector.worker import (
    HOT_SIBLING_CLAIM_SQL,
    PENDING_RETRY_CLAIM_SQL,
    decoded_view_fingerprint,
)

ROOT = pathlib.Path(__file__).resolve().parents[2]


class Batch11Tests(unittest.TestCase):
    def test_claim_tier_first_union_and_exempt_sql(self):
        self.assertIn("hot_siblings AS MATERIALIZED", PENDING_RETRY_CLAIM_SQL)
        self.assertIn("eligible_all", PENDING_RETRY_CLAIM_SQL)
        self.assertIn("awaiting_engine_input", HOT_SIBLING_CLAIM_SQL)
        self.assertIn("decode_attempts < 20", HOT_SIBLING_CLAIM_SQL)

    def test_demand_cross_wash_both_twins(self):
        sql = demand_flow_lateral_sql("p.mint", "p.creator", "$3", "$4")
        for marker in ("transfer_out", "cross_wash", "fee_payer_wallet",
                       "provider_agreement_count>=2"):
            self.assertIn(marker, sql)
        # Batch 37: api renders the same canonical chain.
        from collector import api as collector_api
        api = collector_api.launch_flow_sql()
        for marker in ("transfer_out", "cross_wash", "fee_payer_wallet"):
            self.assertIn(marker, api)

    def test_retention_repair_tombstones_preserved(self):
        table = next(t for t in DERIVED_TABLES
                     if t.name == "launch_repair_progress")
        self.assertEqual(table.min_hours, 24 * 30)
        self.assertIn("failed", table.extra_predicate)
        policy = derived_retention_policy_from_env(
            {"COLLECTOR_LAUNCH_REPAIR_RETENTION_HOURS": str(24 * 30)})
        self.assertEqual(policy.windows_hours["launch_repair_progress"], 720)
        with self.assertRaises(RuntimeError):
            derived_retention_policy_from_env(
                {"COLLECTOR_LAUNCH_REPAIR_RETENTION_HOURS": "24"})

    def test_fingerprint_includes_fee_payer(self):
        src = (ROOT / "collector/worker.py").read_text()
        self.assertIn('delta.get("fee_payer_wallet")', src)
        self.assertIn("deadline_seconds=6.0", src)
        self.assertIn("_provider_queued", src)

    def test_signature_page_cap(self):
        src = (ROOT / "collector/rpc_rate_limit.py").read_text()
        self.assertIn("hot_signature_grant_history", src)
        self.assertIn("len(state.hot_signature_grant_history) < 4", src)

    def test_migration_152_registered(self):
        self.assertTrue(
            (ROOT / "collector/migrations/152_batch11_indexes.sql").exists())
        self.assertIn("152_batch11_indexes.sql",
                      (ROOT / "collector/migrate.py").read_text())


if __name__ == "__main__":
    unittest.main()
