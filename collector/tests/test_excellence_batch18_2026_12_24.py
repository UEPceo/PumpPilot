# Batch 18: create_v2 admission (anti-drift from SUPPORTED_RELATIONS),
# stale-eviction class guard, class/unknown-shed metrics, pending
# light payload stub, unknown saturation shed, refcounted active
# decode registry, sentinel signature lease with release, sealed
# single-UPDATE pending claim, launch-repair registration/defer.
# Thresholds unchanged (organic 8/30s, unique 20/5m), free ceilings
# unchanged (hot 30/min, repair 4 pages/min), LIVE disabled.
import asyncio
import inspect
import json
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import rpc_rate_limit, worker
from collector.decoder import SUPPORTED_RELATIONS


def _notification(logs):
    return {"params": {"result": {"value": {
        "err": None, "logs": logs, "signature": "sig"}}}}


def _scan(instruction):
    program = worker.PUMP_PROGRAM_ID
    logs = [
        f"Program {program} invoke [1]",
        f"Program log: Instruction: {instruction}",
        f"Program {program} success",
    ]
    return worker._scan_watched_instructions(
        _notification(logs), program)


def _item(raw_id, provider_id="provider-a", age_s=0, signature=None):
    provider = SimpleNamespace(provider_id=provider_id)
    received = datetime.now(timezone.utc) - timedelta(seconds=age_s)
    return (provider, raw_id, signature or f"sig{raw_id}",
            100 + raw_id, received)


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class _Pool:
    def __init__(self, conn):
        self.connection = conn

    def acquire(self):
        return _Acquire(self.connection)


class CreateAdmissionTests(unittest.TestCase):
    def test_create_instructions_derived_from_decoder(self):
        self.assertEqual(
            worker._CREATE_INSTRUCTIONS,
            frozenset(name for name, rel in SUPPORTED_RELATIONS.items()
                      if rel == "created"))
        self.assertIn("create_v2", worker._CREATE_INSTRUCTIONS)

    def test_create_v2_is_create_class(self):
        self.assertEqual(
            worker._admission_class_from_scan(_scan("CreateV2")),
            "create")
        self.assertEqual(
            worker._admission_class_from_scan(_scan("Create")),
            "create")
        self.assertEqual(
            worker._admission_class_from_scan(_scan("CreatePool")),
            "create")
        self.assertEqual(
            worker._admission_class_from_scan(_scan("Buy")), "trade")
        # A create hiding beside a trade still wins.
        program = worker.PUMP_PROGRAM_ID
        logs = [
            f"Program {program} invoke [1]",
            "Program log: Instruction: CreateV2",
            f"Program {program} success",
            f"Program {program} invoke [1]",
            "Program log: Instruction: Buy",
            f"Program {program} success",
        ]
        scanned = worker._scan_watched_instructions(
            _notification(logs), program)
        self.assertEqual(
            worker._admission_class_from_scan(scanned), "create")

    def test_thresholds_and_ceilings_unchanged(self):
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)
        self.assertEqual(rpc_rate_limit.HOT_ACTIVITY_CAP_PER_MINUTE, 30)
        self.assertEqual(worker.LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE, 4)


class QueueEvictionTests(unittest.TestCase):
    def setUp(self):
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
        worker._ACTIVE_DECODE_SIGNATURES.clear()
        worker.decode_queue_metrics_snapshot(reset=True)

    def test_stale_create_never_evicted_by_lower_class(self):
        async def run():
            queue = worker.FreshnessDecodeQueue(maxsize=1)
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(1, age_s=300), "provider-a",
                admission="create"))
            for cls in ("unknown", "trade"):
                with patch.object(
                        worker, "UNKNOWN_SATURATION_SHED_DENOMINATOR", 1):
                    accepted = worker.enqueue_persisted_notification(
                        queue, _item(2, age_s=0), "provider-a",
                        admission=cls)
                self.assertFalse(accepted, cls)
                self.assertEqual(queue.qsize(), 1)
            # Equal class may stale-evict.
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(3, age_s=0), "provider-a",
                admission="create"))
            self.assertEqual(queue.get_nowait()[1], 3)
        asyncio.run(run())

    def test_class_evictions_snapshot_keyed_by_evicted_provider(self):
        async def run():
            queue = worker.FreshnessDecodeQueue(maxsize=1)
            worker.enqueue_persisted_notification(
                queue, _item(1, provider_id="provider-b"),
                "provider-b", admission="unknown")
            worker.enqueue_persisted_notification(
                queue, _item(2, provider_id="provider-a"),
                "provider-a", admission="create")
            snapshot = worker.decode_queue_metrics_snapshot(reset=True)
            by_provider = {row["provider_id"]: row for row in snapshot}
            self.assertEqual(
                by_provider["provider-b"]["class_evictions"], 1)
            self.assertEqual(
                worker.decode_queue_metrics_snapshot(), [])
        asyncio.run(run())

    def test_eviction_logs_carry_evicted_class(self):
        stale = inspect.getsource(worker._evict_stale_decode_queue_head)
        self.assertIn("evicted_class=%s", stale)
        enqueue = inspect.getsource(
            worker.enqueue_persisted_notification)
        self.assertIn("evicted_class=%s", enqueue)
        pressure = inspect.getsource(
            worker.rpc_capacity_diagnostics_loop)
        self.assertIn("class_evictions=%s", pressure)
        self.assertIn("unknown_shed_saturation=%s", pressure)

    def test_unknown_shed_only_under_saturation_deterministic(self):
        async def run():
            queue = worker.FreshnessDecodeQueue(maxsize=1)
            # Not saturated: unknown queues normally.
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(1, signature="shed-me-please"),
                "provider-a", admission="unknown"))
            queue.get_nowait()
            queue.task_done()
            worker._DECODE_QUEUE_ACTIVE_IDS.clear()
            worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
            # Full queue: find a deterministically shed signature.
            shed_sig = next(
                f"unknown-{i}" for i in range(1000)
                if worker._unknown_saturation_shed(f"unknown-{i}"))
            worker.enqueue_persisted_notification(
                queue, _item(2, signature="occupant"),
                "provider-a", admission="unknown")
            self.assertFalse(worker.enqueue_persisted_notification(
                queue, _item(3, signature=shed_sig),
                "provider-a", admission="unknown"))
            # Same signature, same decision (both providers).
            self.assertFalse(worker.enqueue_persisted_notification(
                queue, _item(4, provider_id="provider-b",
                             signature=shed_sig),
                "provider-b", admission="unknown"))
            snapshot = worker.decode_queue_metrics_snapshot(reset=True)
            by_provider = {row["provider_id"]: row for row in snapshot}
            self.assertEqual(
                by_provider["provider-a"]["unknown_shed_saturation"], 1)
            self.assertEqual(
                by_provider["provider-b"]["unknown_shed_saturation"], 1)
            self.assertEqual(
                by_provider["provider-a"]["deferred_queue_full"], 0)
            # Create is never shed: it class-evicts the occupant.
            self.assertTrue(worker.enqueue_persisted_notification(
                queue, _item(5, signature=shed_sig),
                "provider-a", admission="create"))
        asyncio.run(run())


class PendingStubBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_merge_create_wins_full_payload(self):
        class Conn:
            def __init__(self):
                self.calls = []

            async def fetch(self, sql, *args):
                self.calls.append((sql, args))
                return [{"id": 9, "provider_id": "provider-a",
                         "signature": "sig-x", "program_id": "prog"}]

        provider = SimpleNamespace(provider_id="provider-a")
        payload = {"logs": ["evidence"]}
        rows = [
            {"provider": provider, "program_id": "prog",
             "signature": "sig-x", "slot": 1, "payload": payload,
             "transaction": None, "prefilter_status": None,
             "transaction_index": None, "admission": "unknown"},
            {"provider": provider, "program_id": "prog",
             "signature": "sig-x", "slot": 1, "payload": payload,
             "transaction": None, "prefilter_status": None,
             "transaction_index": None, "admission": "create"},
        ]
        conn = Conn()
        ids = await worker.store_raw_notifications_batch(
            _Pool(conn), rows)
        self.assertEqual(ids, {("provider-a", "sig-x", "prog"): 9})
        stored = json.loads(conn.calls[0][1][4][0])
        self.assertEqual(stored, payload)

    async def test_batch_trade_unknown_stubbed(self):
        class Conn:
            def __init__(self):
                self.calls = []

            async def fetch(self, sql, *args):
                self.calls.append((sql, args))
                return [{"id": 9, "provider_id": "provider-a",
                         "signature": "sig-y", "program_id": "prog"}]

        provider = SimpleNamespace(provider_id="provider-a")
        rows = [{"provider": provider, "program_id": "prog",
                 "signature": "sig-y", "slot": 1,
                 "payload": {"logs": ["x" * 500]},
                 "transaction": None, "prefilter_status": None,
                 "transaction_index": None, "admission": "unknown"}]
        conn = Conn()
        await worker.store_raw_notifications_batch(_Pool(conn), rows)
        stored = json.loads(conn.calls[0][1][4][0])
        self.assertEqual(stored, {
            "_pruned": True,
            "prune_reason": "pending_at_insert:admission=unknown"})


class RegistryRefcountTests(unittest.TestCase):
    def setUp(self):
        worker._ACTIVE_DECODE_SIGNATURES.clear()

    def test_refcount_survives_first_finisher(self):
        worker._register_active_decode_signature("sig")
        worker._register_active_decode_signature("sig")
        worker._unregister_active_decode_signature("sig")
        self.assertIn("sig", worker._ACTIVE_DECODE_SIGNATURES)
        worker._unregister_active_decode_signature("sig")
        self.assertNotIn("sig", worker._ACTIVE_DECODE_SIGNATURES)
        # Never negative.
        worker._unregister_active_decode_signature("sig")
        self.assertEqual(worker._ACTIVE_DECODE_SIGNATURES, {})

    def test_context_manager_nested(self):
        with worker._active_decode_signature("sig"):
            with worker._active_decode_signature("sig"):
                pass
            self.assertIn("sig", worker._ACTIVE_DECODE_SIGNATURES)
        self.assertNotIn("sig", worker._ACTIVE_DECODE_SIGNATURES)


class _LeaseConn:
    """Simulates the sentinel lease row."""

    def __init__(self):
        self.rows = {}
        self.sql = []

    async def fetchrow(self, sql, signature, owner, seconds):
        self.sql.append(sql)
        key = (signature, "", "*")
        if key in self.rows:
            return None
        self.rows[key] = owner
        return {"lease_owner": owner}

    async def execute(self, sql, signature, owner):
        self.sql.append(sql)
        key = (signature, "", "*")
        if self.rows.get(key) == owner:
            del self.rows[key]
        return "DELETE 1"


class LeaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_sentinel_lease_blocks_second_attempt_until_release(self):
        conn = _LeaseConn()
        pool = _Pool(conn)
        owner = await worker.acquire_signature_decode_lease(pool, "sig")
        self.assertIsNotNone(owner)
        # Same process, second attempt: blocked (per-attempt owner).
        self.assertIsNone(
            await worker.acquire_signature_decode_lease(pool, "sig"))
        await worker.release_signature_decode_lease(pool, "sig", owner)
        owner2 = await worker.acquire_signature_decode_lease(pool, "sig")
        self.assertIsNotNone(owner2)
        self.assertNotEqual(owner, owner2)
        self.assertIn("'','*'", conn.sql[0])
        self.assertEqual(worker.DECODE_LEASE_SECONDS, 120)

    async def test_lease_fail_soft_on_db_error(self):
        class BoomConn:
            async def fetchrow(self, *args):
                raise RuntimeError("db down")

            async def execute(self, *args):
                raise RuntimeError("db down")

        pool = _Pool(BoomConn())
        before = worker._DECODE_LEASE_UNAVAILABLE_COUNT
        owner = await worker.acquire_signature_decode_lease(pool, "sig")
        self.assertIsNotNone(owner)
        self.assertEqual(
            worker._DECODE_LEASE_UNAVAILABLE_COUNT, before + 1)
        # Release fail-soft too.
        await worker.release_signature_decode_lease(pool, "sig", owner)

    async def test_decode_and_persist_lease_held_and_release(self):
        provider = SimpleNamespace(provider_id="provider-a")
        with patch.object(
                worker, "acquire_signature_decode_lease",
                new=AsyncMock(return_value=None)), patch.object(
                worker, "_decode_and_persist_attempt",
                new=AsyncMock()) as attempt:
            result = await worker.decode_and_persist(
                object(), object(), provider, 1, "sig", 1,
                datetime.now(timezone.utc), {})
            self.assertEqual(result, "lease_held")
            attempt.assert_not_awaited()
        with patch.object(
                worker, "acquire_signature_decode_lease",
                new=AsyncMock(return_value="owner")), patch.object(
                worker, "_decode_and_persist_attempt",
                new=AsyncMock()) as attempt, patch.object(
                worker, "release_signature_decode_lease",
                new=AsyncMock()) as release:
            result = await worker.decode_and_persist(
                object(), object(), provider, 1, "sig", 1,
                datetime.now(timezone.utc), {})
            self.assertEqual(result, "attempted")
            attempt.assert_awaited_once()
            release.assert_awaited_once()

    async def test_graph_finalize_lease_held_returns_false(self):
        class Conn:
            async def fetchval(self, *args):
                return 42

        candidate = {
            "missing_provider_id": "provider-b", "signature": "sig",
            "slot": 1, "program_id": "prog", "mint": "mint1234",
        }
        provider_map = {
            "provider-b": SimpleNamespace(provider_id="provider-b")}
        with patch.object(
                worker, "decode_and_persist",
                new=AsyncMock(return_value="lease_held")):
            result = await worker._hot_graph_finalize_one(
                _Pool(Conn()), object(), provider_map, {}, candidate)
        self.assertFalse(result)
        self.assertNotIn("sig", worker._ACTIVE_DECODE_SIGNATURES)


class ClaimSealTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        worker._DECODE_QUEUE_ACTIVE_IDS.clear()
        worker._DECODE_QUEUE_ACTIVE_SIGNATURES.clear()
        worker._ACTIVE_DECODE_SIGNATURES.clear()

    async def test_single_seal_only_sealed_claimed(self):
        class Conn:
            def __init__(self):
                self.calls = []

            async def fetch(self, sql, *args):
                self.calls.append((sql, args))
                return [{"id": 1}]

        rows = [
            {"id": 1, "signature": "sig1"},
            {"id": 2, "signature": "sig2"},
            {"id": 3, "signature": "directed"},
        ]
        worker._register_active_decode_signature("directed")
        conn = Conn()
        claimed = []
        await worker._claim_pending_rows(conn, rows, claimed)
        self.assertEqual([row["id"] for row in claimed], [1])
        self.assertEqual(len(conn.calls), 1)
        sql, args = conn.calls[0]
        self.assertEqual(args[0], [1, 2])
        for token in ("FOR UPDATE OF r SKIP LOCKED", "RETURNING r.id",
                      "retry_exhausted=FALSE", "decode_attempts < 20",
                      "make_interval", "decoder_version IS DISTINCT"):
            self.assertIn(token, sql)
        # Unsealed candidate unregistered; sealed stays registered.
        self.assertIn(1, worker._DECODE_QUEUE_ACTIVE_IDS)
        self.assertNotIn(2, worker._DECODE_QUEUE_ACTIVE_IDS)
        self.assertNotIn("sig2", worker._DECODE_QUEUE_ACTIVE_SIGNATURES)

    async def test_seal_failure_unregisters_candidates(self):
        class Conn:
            async def fetch(self, sql, *args):
                raise RuntimeError("db down")

        claimed = []
        with self.assertRaises(RuntimeError):
            await worker._claim_pending_rows(
                Conn(), [{"id": 1, "signature": "sig1"}], claimed)
        self.assertEqual(claimed, [])
        self.assertEqual(worker._DECODE_QUEUE_ACTIVE_IDS, set())
        self.assertEqual(worker._DECODE_QUEUE_ACTIVE_SIGNATURES, set())


class LaunchRepairLeaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_lease_held_defers_30s_without_failure_registered(self):
        row = {
            "mint": "mint12345678", "cursor_signature": None,
            "oldest_signature": None, "oldest_slot": None,
            "anchor_signature": None, "anchor_slot": None,
            "created_anchor_signature": "origin-sig",
            "created_anchor_slot": 123,
            "pages_scanned": 0, "signatures_scanned": 0,
            "candles_1m_count": 0,
        }
        registered_during_store = []

        async def fake_store(*args, **kwargs):
            registered_during_store.append(
                "origin-sig" in worker._ACTIVE_DECODE_SIGNATURES)
            return 5

        resolver = SimpleNamespace(provider_id="provider-b")
        with patch.object(
                worker, "_persist_launch_repair_progress",
                new=AsyncMock()), patch.object(
                worker, "store_raw_notification",
                new=AsyncMock(side_effect=fake_store)), patch.object(
                worker, "decode_and_persist",
                new=AsyncMock(return_value="lease_held")), patch.object(
                worker, "_record_launch_repair_outcome",
                new=AsyncMock()) as outcome:
            await worker._launch_repair_attempt(
                object(), object(), resolver, {}, {}, row)
        self.assertEqual(registered_during_store, [True])
        outcome.assert_awaited_once()
        kwargs = outcome.await_args.kwargs
        self.assertEqual(kwargs["reason"], "origin_decode_lease_held")
        self.assertFalse(kwargs["failure"])
        self.assertEqual(kwargs["defer_seconds"], 30)
        self.assertNotIn(
            "origin-sig", worker._ACTIVE_DECODE_SIGNATURES)


if __name__ == "__main__":
    unittest.main()
