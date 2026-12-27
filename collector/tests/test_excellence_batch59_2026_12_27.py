"""Batch 59 (2026-12-27): an inconclusive reception scan is not a
verdict -- do not prune the create evidence at insert.

Diagnosis (batch 58 production measurement): of the signatures that
decoded `created` in 2 h, only ~31% kept a row whose stored payload
carried the create evidence the fresh-create claim reads; ~63% had
every row reduced to the batch-18 admission stub. The stub is correct
for a *conclusive* trade/unknown classification, but the reception
scan also returns "unknown" when it could not read the log stack at
all -- truncated logs or >= 9,000 bytes of logs (typical of bundled
creates) -- and stubbing those rows destroyed exactly the evidence
that could have identified a create hiding in the unread tail.

Batch 59 threads the scan's conclusiveness from reception (websocket
and Yellowstone lanes) through every persist path to
``stored_payload``: a pending trade/unknown row whose scan was
inconclusive stores a logs-retained payload (only the
``params.result.value.logs`` array the fresh-create predicate reads,
plus a ``_logs_retained`` marker) instead of the light stub. Queue
admission classes, ranking and sheds are untouched; conclusive
trade/unknown rows keep the batch-18 stub, terminal rows keep the
fingerprinted stub, and a payload without a usable logs array falls
back to the stub (nothing to retain).
"""
import inspect
import json
import unittest
from types import SimpleNamespace

from collector import worker
from collector.raw_payload_policy import (
    logs_retained_payload,
    stored_payload,
)

PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"


def _notification(logs, signature="sig"):
    return {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": {"slot": 123},
                "value": {"signature": signature, "err": None,
                          "logs": logs},
            },
            "subscription": 42,
        },
    }


def _create_logs(pad_bytes=0):
    logs = [
        f"Program {PUMP} invoke [1]",
        "Program log: Instruction: CreateV2",
        "Program log: Create",
    ]
    if pad_bytes:
        logs.append("Program log: " + "x" * pad_bytes)
    logs.append(f"Program {PUMP} success")
    return logs


class LogsRetainedPayloadTests(unittest.TestCase):
    def test_retains_only_the_logs_path(self):
        payload = _notification(_create_logs())
        payload["params"]["result"]["value"]["extra"] = "drop me"
        retained = logs_retained_payload(payload, "unknown")
        self.assertTrue(retained["_logs_retained"])
        self.assertEqual(
            retained["retain_reason"], "inconclusive_scan:admission=unknown")
        self.assertNotIn("_pruned", retained)
        logs = retained["params"]["result"]["value"]["logs"]
        self.assertEqual(logs, _create_logs())
        # Nothing else of the notification survives.
        self.assertNotIn("extra", retained["params"]["result"]["value"])
        self.assertNotIn("subscription", retained["params"])

    def test_unusable_logs_return_none(self):
        for bad in (
            {},
            {"params": {"result": {"value": {}}}},
            {"params": {"result": {"value": {"logs": []}}}},
            {"params": {"result": {"value": {"logs": "notalist"}}}},
            {"params": {"result": {"value": {"logs": ["ok", 7]}}}},
        ):
            self.assertIsNone(logs_retained_payload(bad, "unknown"), bad)


class StoredPayloadInconclusiveTests(unittest.TestCase):
    def test_inconclusive_unknown_retains_logs(self):
        payload = _notification(_create_logs())
        stored = stored_payload(
            payload, None, admission="unknown", scan_inconclusive=True)
        self.assertTrue(stored["_logs_retained"])
        # The fresh-create predicate reads exactly this path.
        logs = stored["params"]["result"]["value"]["logs"]
        self.assertIn("Program log: Instruction: CreateV2", logs)

    def test_inconclusive_trade_retains_logs(self):
        payload = _notification(_create_logs())
        stored = stored_payload(
            payload, "pending", admission="trade", scan_inconclusive=True)
        self.assertTrue(stored["_logs_retained"])

    def test_conclusive_unknown_keeps_light_stub(self):
        payload = _notification(_create_logs())
        for kwargs in ({}, {"scan_inconclusive": False}):
            stored = stored_payload(
                payload, None, admission="unknown", **kwargs)
            self.assertEqual(stored, {
                "_pruned": True,
                "prune_reason": "pending_at_insert:admission=unknown",
            })

    def test_inconclusive_without_logs_falls_back_to_stub(self):
        stored = stored_payload(
            {"params": {"result": {"value": {}}}}, None,
            admission="unknown", scan_inconclusive=True)
        self.assertEqual(stored, {
            "_pruned": True,
            "prune_reason": "pending_at_insert:admission=unknown",
        })

    def test_terminal_and_create_paths_unaffected_by_flag(self):
        payload = _notification(_create_logs())
        terminal = stored_payload(
            payload, "failed_transaction", admission="unknown",
            scan_inconclusive=True)
        self.assertTrue(terminal["_pruned"])
        self.assertEqual(
            terminal["prune_reason"],
            "terminal_at_insert:failed_transaction")
        self.assertEqual(
            stored_payload(payload, None, admission="create",
                           scan_inconclusive=True),
            payload)
        self.assertEqual(
            stored_payload(payload, "transaction_unavailable",
                           admission="unknown", scan_inconclusive=True),
            payload)


class ScanConclusivenessTests(unittest.TestCase):
    def test_oversized_logs_are_inconclusive(self):
        # >= 9,000 bytes of logs: the scan refuses to judge, even
        # though a create marker sits in the unread tail.
        notification = _notification(_create_logs(pad_bytes=9500))
        scanned = worker._scan_watched_instructions(notification, PUMP)
        self.assertIsNone(scanned)
        self.assertEqual(
            worker._admission_class_from_scan(scanned), "unknown")

    def test_truncated_logs_are_inconclusive(self):
        logs = _create_logs()
        logs.insert(1, "Program log: log truncated")
        scanned = worker._scan_watched_instructions(
            _notification(logs), PUMP)
        self.assertIsNone(scanned)

    def test_small_create_stack_is_conclusive_create(self):
        scanned = worker._scan_watched_instructions(
            _notification(_create_logs()), PUMP)
        self.assertIsNotNone(scanned)
        self.assertEqual(
            worker._admission_class_from_scan(scanned), "create")


class _Acquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *args):
        return False


class _Pool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return _Acquire(self.connection)


class _FetchrowConn:
    def __init__(self):
        self.calls = []

    async def fetchrow(self, sql, *args):
        self.calls.append((sql, args))
        return {"id": 7}


class _BatchConn:
    def __init__(self):
        self.calls = []

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        payloads = args[4]
        return [{"id": 9 + i, "provider_id": "provider-a",
                 "signature": f"sig-{i}", "program_id": PUMP}
                for i in range(len(payloads))]


class StorePathTests(unittest.IsolatedAsyncioTestCase):
    async def test_single_store_inconclusive_retains_logs(self):
        pool = _Pool(_FetchrowConn())
        payload = _notification(_create_logs(pad_bytes=9500))
        await worker.store_raw_notification(
            pool, "provider-a", "sig-inc", 123, PUMP, payload,
            admission="unknown", scan_inconclusive=True)
        stored = json.loads(pool.connection.calls[0][1][4])
        self.assertTrue(stored["_logs_retained"])
        self.assertIn(
            "Program log: Create",
            stored["params"]["result"]["value"]["logs"])

    async def test_single_store_conclusive_keeps_stub(self):
        pool = _Pool(_FetchrowConn())
        payload = _notification(_create_logs())
        await worker.store_raw_notification(
            pool, "provider-a", "sig-con", 123, PUMP, payload,
            admission="unknown")
        stored = json.loads(pool.connection.calls[0][1][4])
        self.assertEqual(stored, {
            "_pruned": True,
            "prune_reason": "pending_at_insert:admission=unknown",
        })

    async def test_yellowstone_store_inconclusive_retains_logs(self):
        pool = _Pool(_FetchrowConn())
        payload = _notification(_create_logs(pad_bytes=9500))
        await worker.store_raw_yellowstone_notification(
            pool, "provider-a", "sig-y", 125, PUMP, payload,
            {"transaction": {"signatures": ["sig-y"]}, "meta": {}},
            admission="unknown", scan_inconclusive=True)
        stored = json.loads(pool.connection.calls[0][1][4])
        self.assertTrue(stored["_logs_retained"])

    async def test_batch_store_inconclusive_retains_logs(self):
        provider = SimpleNamespace(provider_id="provider-a")
        rows = [{
            "provider": provider, "program_id": PUMP,
            "signature": "sig-0", "slot": 1,
            "payload": _notification(_create_logs(pad_bytes=9500)),
            "transaction": None, "prefilter_status": None,
            "transaction_index": None, "admission": "unknown",
            "scan_inconclusive": True,
        }]
        conn = _BatchConn()
        await worker.store_raw_notifications_batch(_Pool(conn), rows)
        stored = json.loads(conn.calls[0][1][4][0])
        self.assertTrue(stored["_logs_retained"])

    async def test_batch_merge_flag_follows_replaced_payload(self):
        # Duplicate keys in one batch: the row carrying the
        # transaction replaces the payload, so its scan verdict
        # (conclusive) replaces the first row's flag too -- the
        # stored payload is the conclusive one and must stub.
        provider = SimpleNamespace(provider_id="provider-a")
        base = {
            "provider": provider, "program_id": PUMP,
            "signature": "sig-0", "slot": 1,
            "transaction_index": None, "admission": "unknown",
            "prefilter_status": None,
        }
        rows = [
            dict(base, payload=_notification(_create_logs(9500)),
                 transaction=None, scan_inconclusive=True),
            dict(base, payload=_notification(_create_logs()),
                 transaction={"transaction": {"signatures": ["sig-0"]}},
                 scan_inconclusive=False),
        ]
        conn = _BatchConn()
        await worker.store_raw_notifications_batch(_Pool(conn), rows)
        stored = json.loads(conn.calls[0][1][4][0])
        self.assertEqual(stored, {
            "_pruned": True,
            "prune_reason": "pending_at_insert:admission=unknown",
        })


class WiringTests(unittest.TestCase):
    def test_reception_sites_stamp_the_flag(self):
        src = inspect.getsource(worker)
        self.assertIn('"scan_inconclusive": scanned is None', src)
        self.assertIn('"scan_inconclusive_by_program"', src)
        self.assertIn(
            "program_id: scans_by_program[program_id] is None", src)

    def test_persist_paths_thread_the_flag(self):
        batch_src = inspect.getsource(worker.FeedPersistenceHub
                                      ._persist_log_batch)
        self.assertIn('"scan_inconclusive"', batch_src)
        item_src = inspect.getsource(worker.FeedPersistenceHub
                                     ._persist_log_item)
        self.assertIn("scan_inconclusive=bool(scan_inconclusive)",
                      item_src)
        yellow_src = inspect.getsource(worker.FeedPersistenceHub
                                       ._persist_yellowstone_item)
        self.assertIn("scan_inconclusive=bool(scan_inconclusive)",
                      yellow_src)

    def test_fresh_create_predicate_reads_retained_path(self):
        # The retained payload must expose the logs at the exact
        # JSON path the batch-58 claim predicate queries.
        self.assertIn(
            "r.raw_payload->'params'->'result'->'value'->'logs'",
            worker.FRESH_CREATE_CLAIM_SQL)
        retained = logs_retained_payload(
            _notification(_create_logs()), "unknown")
        logs = (retained["params"]["result"]["value"]["logs"])
        self.assertTrue(
            any(marker in logs for marker in worker._CREATE_LOG_MARKERS))


if __name__ == "__main__":
    unittest.main()
