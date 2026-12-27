"""Batch 9 (2026-12-23): dual decode on time, focused admission,
launch-partial repair, measurable dual demand.

Pinned root causes: hot todo newest-first spent the last grant on
the buy closest to organic expiry; decode waited deadline-free
through 429 cooldowns; repair could never re-decode an origin
provider B already knew (UNIQUE conflict -> raw_id None forever);
complete was born single-source and a create_pool coin_creator
argument survived into it; discovery lookback (10 m) was shorter
than pending retry (15 m); demand had no as_of or attribution.
Thresholds, quorum and free-tier ceilings unchanged; LIVE off.
"""
import inspect
import unittest
from datetime import datetime, timezone
from pathlib import Path

from collector import candidate_discovery as cd
from collector import worker

ROOT = Path(__file__).resolve().parents[2]


class LaunchRepairTests(unittest.TestCase):
    def test_repair_returns_existing_raw_and_requeues(self):
        src = inspect.getsource(worker.store_raw_notification)
        self.assertIn("return_existing", src)
        self.assertIn("OR $9::boolean", src)
        self.assertIn("'retry_exhausted','transaction_unavailable'", src)
        attempt = inspect.getsource(worker._launch_repair_attempt)
        self.assertIn("return_existing=True", attempt)
        self.assertIn("created_anchor_shortcut", attempt)
        # Pending judged before completeness.
        self.assertLess(attempt.index('decode_status in ("pending"'),
                        attempt.index('completeness == "complete"'))

    def test_candidate_sql_has_created_anchor(self):
        self.assertIn("created_anchor_signature",
                      worker.LAUNCH_REPAIR_CANDIDATE_SQL)
        self.assertIn("instruction_name<>'create_pool'",
                      worker.LAUNCH_REPAIR_CANDIDATE_SQL)


class CompleteOnlyDualTests(unittest.IsolatedAsyncioTestCase):
    async def _record(self, dual):
        class FakeConnection:
            async def execute(self, sql, *args):
                self.sql, self.args = sql, args
        conn = FakeConnection()
        event = {"relation": "created", "mint": "M",
                 "actor_wallet": "Creator",
                 "program_id": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
                 "decoder_version": "test"}
        await worker.persist_token_launch_record(
            conn, "a", 456, datetime(2026, 12, 3, tzinfo=timezone.utc),
            event, dual_complete=dual)
        return conn

    async def test_single_view_stays_partial(self):
        conn = await self._record(False)
        self.assertEqual(conn.args[6], "partial")
        self.assertEqual(conn.args[1], "Creator")
        # Batch 52 supersedes the batch-9 withholding of the
        # timestamp: a partial row now carries the creation time its
        # own create event supplies. Completeness (the quorum
        # property this test pins) is unchanged: still partial.
        self.assertEqual(
            conn.args[3], datetime(2026, 12, 3, tzinfo=timezone.utc))

    async def test_dual_view_completes_atomically(self):
        conn = await self._record(True)
        self.assertEqual(conn.args[6], "complete")
        self.assertIn("creator=CASE WHEN EXCLUDED.completeness='complete'",
                      conn.sql)
        self.assertIn("THEN EXCLUDED.creator", conn.sql)


class HotDecodeTimingTests(unittest.TestCase):
    def test_edf_and_deadline(self):
        cycle = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("hot_decode_yield_rank(known.get(item[0]))", cycle)
        # Batch 16 realistic latency model replaces 1.5 s + 2 s.
        self.assertIn("hot_deficit_admits(", cycle)  # batch25 grant-cost aware
        fetch = inspect.getsource(worker.fetch_transaction)
        self.assertIn("deadline_seconds=(", fetch)
        self.assertIn('"hot_activity_decode"', fetch)
        self.assertIn('"launch_repair_decode"', fetch)

    def test_graph_slot_serves_demand_window(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertIn("de.relation IN ('bought','sold')", src)
        self.assertIn("interval '5 minutes'", src)


class DiscoveryDemandTests(unittest.TestCase):
    def test_lookback_covers_retry_horizon(self):
        self.assertGreaterEqual(cd.CANDIDATE_LOOKBACK_MINUTES, 20)

    def test_probe_by_age_and_null_lease(self):
        src = (ROOT / "collector/candidate_discovery.py").read_text()
        self.assertIn("unique_buyers_as_of < now()-interval '30 seconds'", src)
        self.assertIn("organic_buyers_30s IS NOT NULL", src)

    def test_demand_diagnostics_exposed(self):
        src = (ROOT / "collector/api.py").read_text()
        for field in ("demand_as_of_ms", "raw_dual_buyers_30s",
                      "excluded_creator_buyers_5m",
                      "excluded_related_buyers_5m",
                      "excluded_wash_buyers_5m",
                      "demand_unknown_reason", "demand_diagnostics"):
            self.assertIn(field, src)


if __name__ == "__main__":
    unittest.main()
