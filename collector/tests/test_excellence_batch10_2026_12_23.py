"""Batch 10 (2026-12-23): admission class, persisted repair backoff,
intra-tx wash quarantine, dual delta fingerprint, hot dwell.

Thresholds unchanged (organic 8/30s, unique 20/5m), quorum dual
intact, free-tier ceilings unchanged, LIVE disabled. CI rerun 2.
"""
import asyncio
import pathlib
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from collector import worker
from collector.candidate_discovery import demand_flow_lateral_sql

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _item(raw_id, cls, age_s=0):
    provider = SimpleNamespace(provider_id="publicnode")
    received = datetime.now(timezone.utc) - timedelta(seconds=age_s)
    return (provider, raw_id, f"sig{raw_id}", 100 + raw_id, received,
            None, None, 0.0, {"duration_us": None,
                              "admission_class": cls})


class AdmissionClassQueueTests(unittest.TestCase):
    def setUp(self):
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
    def test_create_evicts_oldest_unknown_when_full(self):
        async def run():
            queue = worker.FreshnessDecodeQueue(maxsize=2)
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(1, "unknown")[:5], "publicnode",
                admission="unknown"))
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(2, "unknown")[:5], "publicnode",
                admission="unknown"))
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(3, "create")[:5], "publicnode",
                admission="create"))
            self.assertEqual(queue.qsize(), 2)
            first = queue.get_nowait()
            self.assertEqual(first[1], 3)  # create dequeues first
        asyncio.run(run())

    def test_unknown_never_evicts_create(self):
        async def run():
            queue = worker.FreshnessDecodeQueue(maxsize=1)
            worker.enqueue_persisted_notification(
                queue, _item(1, "create")[:5], "publicnode",
                admission="create")
            accepted = worker.enqueue_persisted_notification(
                queue, _item(2, "unknown")[:5], "publicnode",
                admission="unknown")
            self.assertFalse(accepted)
            self.assertEqual(queue.get_nowait()[1], 1)
        asyncio.run(run())

    def test_admission_class_names(self):
        self.assertIn("create", worker.ADMISSION_CLASS_RANK)
        self.assertGreater(worker.ADMISSION_CLASS_RANK["create"],
                           worker.ADMISSION_CLASS_RANK["trade"])
        self.assertGreater(worker.ADMISSION_CLASS_RANK["trade"],
                           worker.ADMISSION_CLASS_RANK["unknown"])


class RepairBackoffTests(unittest.TestCase):
    def test_geometric_backoff_capped(self):
        base = worker.LAUNCH_REPAIR_TRANSIENT_COOLDOWN_SECONDS
        self.assertEqual(worker.launch_repair_backoff_seconds(1), base)
        self.assertEqual(worker.launch_repair_backoff_seconds(2), base * 2)
        self.assertEqual(
            worker.launch_repair_backoff_seconds(99),
            worker.LAUNCH_REPAIR_BACKOFF_CAP_SECONDS)

    def test_deterministic_reasons(self):
        self.assertTrue(worker.launch_repair_is_deterministic("invalid_page"))
        self.assertTrue(worker.launch_repair_is_deterministic("http_404"))
        self.assertFalse(worker.launch_repair_is_deterministic("http_429"))
        self.assertFalse(worker.launch_repair_is_deterministic("http_503"))
        self.assertFalse(
            worker.launch_repair_is_deterministic("slot_wait_timeout"))

    def test_combined_offered_rate_clamp(self):
        offered = (worker.LAUNCH_REPAIR_BATCH
                   * worker.LAUNCH_REPAIR_PAGES_PER_ATTEMPT * 60
                   / worker.LAUNCH_REPAIR_POLL_SECONDS)
        self.assertLessEqual(
            offered, worker.LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE)

    def test_candidate_sql_gates_on_persisted_backoff(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("next_attempt_at", sql)
        self.assertIn("NOT IN ('exhausted','failed')", sql)
        self.assertNotIn("cooldown_until", pathlib.Path(
            worker.__file__).read_text())

    def test_migration_151(self):
        sql = (ROOT / "collector/migrations"
               / "151_launch_repair_persisted_backoff.sql").read_text()
        for token in ("next_attempt_at", "consecutive_failures",
                      "'failed'", "attempt_count"):
            self.assertIn(token, sql)


class WashDemandSqlTests(unittest.TestCase):
    def test_lateral_quarantines_intra_tx_and_dedupes_delta(self):
        sql = demand_flow_lateral_sql("q.mint", "l.creator", "$1", "$2")
        self.assertIn("quarantined", sql)
        self.assertIn("HAVING COUNT(*) > 1", sql)
        self.assertIn("DISTINCT ON (signature, actor_wallet, relation)",
                      sql)
        self.assertIn("balance_status IN ('complete','quote_delta_missing')",
                      sql)
        self.assertIn("ORDER BY slot, observed_at", sql)

    def test_api_twin_matches(self):
        # Batch 37: the twin is now one canonical chain in
        # funding_links_sql, rendered by api.launch_flow_sql().
        from collector import api as collector_api
        source = (ROOT / "collector/funding_links_sql.py").read_text()
        self.assertIn("quarantined AS", source)
        self.assertIn("DISTINCT ON (signature, actor_wallet, relation)",
                      source)
        rendered = collector_api.launch_flow_sql()
        self.assertIn("quarantined AS", rendered)
        self.assertIn("DISTINCT ON (signature, actor_wallet, relation)",
                      rendered)


class DualDeltaFingerprintTests(unittest.TestCase):
    def _tx(self, post_amount):
        return {
            "slot": 10,
            "meta": {
                "err": None, "fee": 5000,
                "preBalances": [10_000_000], "postBalances": [9_000_000],
                "preTokenBalances": [{
                    "mint": "MintX", "owner": "WalletA",
                    "uiTokenAmount": {"amount": "100", "decimals": 6}}],
                "postTokenBalances": [{
                    "mint": "MintX", "owner": "WalletA",
                    "uiTokenAmount": {"amount": str(post_amount),
                                      "decimals": 6}}],
            },
            "transaction": {"message": {"accountKeys": ["WalletA"]}},
        }

    def test_delta_disagreement_changes_fingerprint(self):
        event = {"relation": "bought", "actor_wallet": "WalletA",
                 "mint": "MintX"}
        a = worker.decoded_view_fingerprint([event], self._tx(300))
        b = worker.decoded_view_fingerprint([event], self._tx(250))
        self.assertNotEqual(a, b)
        self.assertEqual(
            a, worker.decoded_view_fingerprint([event], self._tx(300)))


class HotDwellTests(unittest.TestCase):
    def test_dwell_two_cycles_wired(self):
        source = pathlib.Path(worker.__file__).read_text()
        self.assertIn("focus_cycles >= 2", source)
        # Thresholds unchanged.
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)


if __name__ == "__main__":
    unittest.main()
