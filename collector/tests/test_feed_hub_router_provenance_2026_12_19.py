"""2026-12-19 block: shared paper image, feed-hub shedding/batch,
live provenance, router tiering/organic unification.

Diagnosis recap: research spender ran the previous deploy's image;
FeedPersistenceHub saturation disconnected both feeds in a 1 s loop
while prefiltered firehose rows saturated Postgres; launch
provenance fell back to an old checkpoint so stale_component masked
feed_gap; the router filled the hot set with tier-4 launches and
counted organic buyers from any two providers, not A/B.
"""
import asyncio
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from collector import worker
from collector.candidate_discovery import HOT_ROUTER_SQL, KNOWN_IRRECOVERABLE_SQL

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime.now(timezone.utc)


class SharedPaperImageTests(unittest.TestCase):
    def test_both_runtimes_share_image_tag(self):
        compose = (ROOT / "deployment/docker-compose.yml").read_text()
        research = (
            ROOT / "deployment/docker-compose.research.yml").read_text()
        self.assertEqual(
            compose.count("image: pumppilot-paper-runtime:latest"), 1)
        self.assertEqual(
            research.count("image: pumppilot-paper-runtime:latest"), 1)
        # Decision-quote spender stays research-only.
        self.assertIn('PAPER_DECISION_QUOTE_SPENDER: "false"', compose)
        self.assertIn('PAPER_DECISION_QUOTE_SPENDER: "true"', research)

    def test_deploy_verifies_shared_image_ids(self):
        script = (ROOT / "deployment/apply_vps_update.sh").read_text()
        self.assertIn("Shared paper-runtime image verified", script)
        self.assertIn("paper-runtime/research image mismatch", script)
        self.assertIn("Shared collector image verified", script)


class HubSheddingBackoffTests(unittest.TestCase):
    def _hub(self, queue_size=4):
        hub = worker.FeedPersistenceHub(
            object(), queue_size=queue_size, workers=1)
        hub.ensure_started = lambda: None
        return hub

    def test_prefiltered_shed_above_watermark_pending_never_shed(self):
        hub = self._hub()
        for index in range(3):  # fraction reaches 0.75
            self.assertTrue(hub.enqueue_log(
                {"dedup_key": ("a", f"p{index}", "prog"),
                 "provider_id": "a"}))
        # Conclusively terminal item: shed with counter, no disconnect.
        self.assertTrue(hub.enqueue_log(
            {"dedup_key": ("a", "term", "prog"), "provider_id": "a"},
            sheddable=True))
        self.assertEqual(hub.shed_prefiltered_count, 1)
        self.assertEqual(hub._log_queue.qsize(), 3)
        self.assertEqual(hub.saturation_count, 0)
        # Pending evidence still queues, then saturates honestly.
        self.assertTrue(hub.enqueue_log(
            {"dedup_key": ("a", "p3", "prog"), "provider_id": "a"}))
        self.assertFalse(hub.enqueue_log(
            {"dedup_key": ("a", "p4", "prog"), "provider_id": "a"}))
        self.assertEqual(hub.saturation_count, 1)
        # Sheddable at full queue also sheds instead of disconnecting.
        self.assertTrue(hub.enqueue_log(
            {"dedup_key": ("a", "term2", "prog"), "provider_id": "a"},
            sheddable=True))
        self.assertEqual(hub.shed_prefiltered_count, 2)
        self.assertEqual(hub.saturation_count, 1)

    def test_saturation_backoff_not_reset_until_drained(self):
        hub = self._hub()
        for index in range(4):
            hub.enqueue_log({"dedup_key": ("a", f"p{index}", "prog"),
                             "provider_id": "a"})
        self.assertFalse(hub.enqueue_log(
            {"dedup_key": ("a", "px", "prog"), "provider_id": "a"}))
        self.assertGreaterEqual(hub.saturation_backoff_seconds(), 5.0)
        # Bare resubscribe must not reset the delay.
        self.assertFalse(hub.reconnect_delay_reset_allowed())
        # Drain to the low watermark (1/4): backoff clears.
        for _ in range(3):
            hub._log_queue.get_nowait()
            hub._log_queue.task_done()
        self.assertTrue(hub.reconnect_delay_reset_allowed())
        self.assertEqual(hub.saturation_backoff_seconds(), 0.0)

    def test_reception_classification_marks_terminal_sheddable(self):
        source = Path(worker.__file__).read_text()
        self.assertIn("sheddable=prefilter_status is not None", source)
        self.assertIn("sheddable=sheddable", source)
        self.assertIn('"prefilter_by_program": prefilter_by_program',
                      source)
        failed = {"params": {"result": {"value": {
            "err": {"x": 1}, "logs": []}}}}
        self.assertEqual(
            worker.classify_notification_before_hydration(
                failed, "prog", {}),
            "failed_transaction")


class _FakeConn:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        return self.rows


class _FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _FakeAcquire(self.conn)


class BatchInsertTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_multirow_statement_and_dedup_merge(self):
        conn = _FakeConn([
            {"id": 11, "provider_id": "a", "signature": "s1",
             "program_id": "prog"},
            {"id": 12, "provider_id": "b", "signature": "s2",
             "program_id": "prog"},
        ])
        provider_a = SimpleNamespace(provider_id="a")
        provider_b = SimpleNamespace(provider_id="b")
        rows = [
            {"provider": provider_a, "signature": "s1", "slot": 10,
             "program_id": "prog", "payload": {"x": 1},
             "transaction": None,
             "prefilter_status": "no_matching_instruction",
             "transaction_index": None},
            # Duplicate key, pending + transaction: merged, pending wins.
            {"provider": provider_a, "signature": "s1", "slot": 10,
             "program_id": "prog", "payload": {"x": 1},
             "transaction": {"signature": "s1"},
             "prefilter_status": None, "transaction_index": 3},
            {"provider": provider_b, "signature": "s2", "slot": 11,
             "program_id": "prog", "payload": {"y": 2},
             "transaction": None, "prefilter_status": None,
             "transaction_index": None},
        ]
        ids = await worker.store_raw_notifications_batch(
            _FakePool(conn), rows)
        self.assertEqual(ids, {("a", "s1", "prog"): 11,
                               ("b", "s2", "prog"): 12})
        self.assertEqual(len(conn.calls), 1)  # one statement
        sql, args = conn.calls[0]
        self.assertIn("unnest($1::text[]", sql)
        self.assertIn("ON CONFLICT(provider_id,signature,program_id)",
                      sql)
        # Two unique rows after merge; s1 pending with transaction.
        self.assertEqual(len(args[0]), 2)
        self.assertIsNone(args[6][0])
        self.assertIsNotNone(args[5][0])
        self.assertEqual(args[7][0], 3)

    async def test_batch_persist_enqueues_only_pending(self):
        conn = _FakeConn([
            {"id": 21, "provider_id": "a", "signature": "s1",
             "program_id": "prog"},
            {"id": 22, "provider_id": "a", "signature": "s2",
             "program_id": "prog"},
        ])
        hub = worker.FeedPersistenceHub(
            _FakePool(conn), queue_size=8, workers=1)
        decode_queue = asyncio.Queue(maxsize=8)
        provider = SimpleNamespace(provider_id="a")
        batch = [
            {"kind": "websocket", "provider": provider,
             "provider_id": "a", "registry": {},
             "decode_queue": decode_queue, "received_at": NOW,
             "signature": "s1", "slot": 10, "program_id": "prog",
             "message": {"m": 1}, "prefilter_status": None},
            {"kind": "websocket", "provider": provider,
             "provider_id": "a", "registry": {},
             "decode_queue": decode_queue, "received_at": NOW,
             "signature": "s2", "slot": 10, "program_id": "prog",
             "message": {"m": 2},
             "prefilter_status": "failed_transaction"},
        ]
        with patch.object(
                worker, "enqueue_persisted_notification",
                return_value=True) as enqueue:
            await hub._persist_log_batch(batch)
        enqueue.assert_called_once()
        self.assertEqual(enqueue.call_args[0][1][1], 21)


class ProvenanceTests(unittest.TestCase):
    def test_live_provenance_and_atomic_feed_reread(self):
        source = (ROOT / "collector/api.py").read_text()
        self.assertIn('"feeds_final"', source)
        # Launch + graph observed live; checkpoint fallback gone.
        self.assertNotIn("launch_observed = checkpoint", source)
        launch_block = source[source.index(
            'if launch is not None or checkpoint is not None'):]
        launch_block = launch_block[:launch_block.index(
            "# The Rust StrategyInput decoder")]
        self.assertIn("observed_ms = now_ms", launch_block)
        # Real blockers stay explicit and hard-blocking.
        self.assertIn('"feed_gap_detected": not feed_healthy',
                      launch_block)
        self.assertIn(
            '"organic_buyers_30s": int(launch_flow["organic_buyers_30s"] or 0) if feed_healthy else None',
            launch_block)


class RouterTests(unittest.TestCase):
    def test_organic_unified_ab_exact(self):
        self.assertIn("s.provider_id=$3", HOT_ROUTER_SQL)
        self.assertIn("s.provider_id=$4", HOT_ROUTER_SQL)
        self.assertNotIn(
            "count(DISTINCT s.provider_id)", HOT_ROUTER_SQL)

    def test_tier4_never_fills_hot_set(self):
        self.assertIn("reachability_tier < 4", HOT_ROUTER_SQL)
        hot = HOT_ROUTER_SQL[HOT_ROUTER_SQL.index("), hot AS ("):]
        self.assertIn("WHERE rn <= $1::int AND reachability_tier < 4",
                      hot)

    def test_coverage_attempted_incomplete_tier(self):
        self.assertIn("THEN 2 ELSE 1 END", HOT_ROUTER_SQL)
        self.assertLess(
            HOT_ROUTER_SQL.index("coverage_tier ASC"),
            HOT_ROUTER_SQL.index(
                "(CASE WHEN lease_tier=1 THEN buys_m5 END)"))

    def test_single_witness_gap_irrecoverable(self):
        self.assertIn("provider_block_disagreement",
                      KNOWN_IRRECOVERABLE_SQL)
        self.assertIn("count(DISTINCT w)", KNOWN_IRRECOVERABLE_SQL)


if __name__ == "__main__":
    unittest.main()
