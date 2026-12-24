import hashlib
import json
import unittest

from collector.raw_payload_policy import (
    PRUNABLE_PAYLOAD_STATUSES,
    PRUNABLE_TRANSACTION_STATUSES,
    payload_stub,
    stored_payload,
)


class PayloadStubTests(unittest.TestCase):
    """Terminal payloads become audit stubs; retryable rows keep evidence.

    See collector/raw_payload_policy.py for the full rationale.
    """
    def test_stub_records_size_and_fingerprint_not_content(self):
        payload = {"params": {"result": {"value": {"logs": ["x" * 500]}}}}
        stub = payload_stub(payload, "terminal_at_insert:failed_transaction")
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        self.assertTrue(stub["_pruned"])
        self.assertEqual(stub["prune_reason"], "terminal_at_insert:failed_transaction")
        self.assertEqual(stub["original_bytes"], len(canonical.encode()))
        self.assertEqual(
            stub["payload_md5"],
            hashlib.md5(canonical.encode()).hexdigest(),
        )
        self.assertNotIn("params", stub)
        self.assertLess(len(json.dumps(stub)), 200)

    def test_terminal_statuses_store_stub_retryable_keep_payload(self):
        payload = {"logs": ["evidence"]}
        for status in ("decoded", "no_matching_instruction",
                       "failed_transaction", "expired"):
            self.assertTrue(stored_payload(payload, status)["_pruned"], status)
        # Fail-closed: quarantined, unknown, or pending without a
        # trade/unknown admission keeps the full payload.
        for status in (None, "pending", "transaction_unavailable",
                       "decode_error", "something_new"):
            self.assertEqual(stored_payload(payload, status), payload, status)
        for admission in ("create", None, "bogus"):
            self.assertEqual(
                stored_payload(payload, None, admission=admission),
                payload, admission)
        for status in ("transaction_unavailable", "decode_error"):
            self.assertEqual(
                stored_payload(payload, status, admission="trade"),
                payload, status)

    def test_pending_trade_unknown_store_light_stub(self):
        # Batch 18: light stub only -- no canonical JSON/MD5/size.
        payload = {"logs": ["x" * 2000]}
        for admission in ("trade", "unknown"):
            for status in (None, "pending"):
                stub = stored_payload(payload, status, admission=admission)
                self.assertEqual(stub, {
                    "_pruned": True,
                    "prune_reason":
                        f"pending_at_insert:admission={admission}",
                })

    def test_policy_sets_never_include_retryable_or_quarantine(self):
        for status in ("pending", "transaction_unavailable", "decode_error"):
            self.assertNotIn(status, PRUNABLE_PAYLOAD_STATUSES)
            self.assertNotIn(status, PRUNABLE_TRANSACTION_STATUSES)
        # Decoded keeps raw_transaction for offline re-decode.
        self.assertIn("decoded", PRUNABLE_PAYLOAD_STATUSES)
        self.assertNotIn("decoded", PRUNABLE_TRANSACTION_STATUSES)


class _Connection:
    def __init__(self):
        self.calls = []

    async def fetchrow(self, sql, *args):
        self.calls.append((sql, args))
        return {"id": 7}

    async def execute(self, sql, *args):
        self.calls.append((sql, args))
        return "UPDATE 1"


class _Acquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *args):
        return False


class _Pool:
    def __init__(self):
        self.connection = _Connection()

    def acquire(self):
        return _Acquire(self.connection)


class WorkerPruningTests(unittest.IsolatedAsyncioTestCase):
    async def test_prefilter_terminal_insert_stores_stub_not_payload(self):
        from collector.worker import store_raw_notification

        pool = _Pool()
        await store_raw_notification(
            pool, "provider-a", "signature-a", 123, "program-a",
            {"logs": ["conclusive unsupported"]}, "no_matching_instruction",
        )
        _sql, args = pool.connection.calls[0]
        stored = json.loads(args[4])
        self.assertTrue(stored["_pruned"])
        self.assertEqual(
            stored["prune_reason"], "terminal_at_insert:no_matching_instruction",
        )

    async def test_pending_insert_keeps_full_payload(self):
        # No admission class: fail-closed to the full payload.
        from collector.worker import store_raw_notification

        pool = _Pool()
        payload = {"logs": ["maybe supported"]}
        await store_raw_notification(
            pool, "provider-a", "signature-b", 124, "program-a", payload,
        )
        _sql, args = pool.connection.calls[0]
        self.assertEqual(json.loads(args[4]), payload)

    async def test_pending_trade_insert_stores_light_stub_create_full(self):
        from collector.worker import store_raw_notification

        payload = {"logs": ["maybe supported"]}
        pool = _Pool()
        await store_raw_notification(
            pool, "provider-a", "signature-t", 124, "program-a", payload,
            admission="trade",
        )
        stored = json.loads(pool.connection.calls[0][1][4])
        self.assertEqual(stored, {
            "_pruned": True,
            "prune_reason": "pending_at_insert:admission=trade",
        })
        pool = _Pool()
        await store_raw_notification(
            pool, "provider-a", "signature-c2", 124, "program-a", payload,
            admission="create",
        )
        self.assertEqual(
            json.loads(pool.connection.calls[0][1][4]), payload)

    async def test_yellowstone_terminal_insert_stubs_payload_keeps_transaction(self):
        from collector.worker import store_raw_yellowstone_notification

        pool = _Pool()
        transaction = {"transaction": {"signatures": ["signature-c"]}, "meta": {}}
        await store_raw_yellowstone_notification(
            pool, "provider-a", "signature-c", 125, "program-a",
            {"logs": ["failed"]}, transaction, "failed_transaction",
        )
        _sql, args = pool.connection.calls[0]
        self.assertTrue(json.loads(args[4])["_pruned"])
        self.assertEqual(json.loads(args[5]), transaction)

    async def test_mark_classified_prunes_payload_and_transaction(self):
        from collector.worker import mark_raw_notification_classified

        pool = _Pool()
        await mark_raw_notification_classified(pool, 42, "failed_transaction")
        sql, _args = pool.connection.calls[0]
        self.assertIn("'_pruned'", sql)
        self.assertIn("raw_transaction=NULL", sql)
        self.assertIn("decode_status='pending'", sql)


if __name__ == "__main__":
    unittest.main()
