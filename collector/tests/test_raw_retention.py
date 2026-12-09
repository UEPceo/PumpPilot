import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from collector.raw_retention import (
    DEFAULT_PENDING_EXPIRY_BATCH_SIZE,
    DEFAULT_PENDING_EXPIRY_HOURS,
    delete_expired_terminal_notifications,
    expire_stale_pending_notifications,
    pending_expiry_settings_from_env,
    pending_expiry_status_list,
    retention_loop,
    retention_settings_from_env,
    terminal_status_list,
)


class FakeConnection:
    def __init__(self):
        self.calls = []
        self.rows = []

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        return list(self.rows)


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return FakeAcquire(self.conn)


class RetentionSettingsTests(unittest.TestCase):
    def test_defaults(self):
        seconds, batch = retention_settings_from_env({})
        self.assertEqual((seconds, batch), (48 * 3600, 2000))
        expiry_seconds, expiry_batch = pending_expiry_settings_from_env({})
        self.assertEqual(
            (expiry_seconds, expiry_batch),
            (DEFAULT_PENDING_EXPIRY_HOURS * 3600, DEFAULT_PENDING_EXPIRY_BATCH_SIZE),
        )
        self.assertEqual(DEFAULT_PENDING_EXPIRY_HOURS, 48)

    def test_env_overrides(self):
        self.assertEqual(
            pending_expiry_settings_from_env({
                "COLLECTOR_PENDING_EXPIRY_HOURS": "72",
                "COLLECTOR_PENDING_EXPIRY_BATCH": "100",
            }),
            (72 * 3600, 100),
        )

    def test_invalid_values_fail_closed(self):
        for env in (
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "not-a-number"},
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "23"},
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "337"},
            {"COLLECTOR_PENDING_EXPIRY_BATCH": "0"},
            {"COLLECTOR_PENDING_EXPIRY_BATCH": "5001"},
        ):
            with self.assertRaises(RuntimeError, msg=str(env)):
                pending_expiry_settings_from_env(env)


class ExpireStalePendingTests(unittest.IsolatedAsyncioTestCase):
    async def test_expire_marks_only_retryable_statuses_older_than_cutoff(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}, {"id": 2}]
        expired = await expire_stale_pending_notifications(
            FakePool(conn), expiry_seconds=48 * 3600, batch_size=5000,
        )
        self.assertEqual(expired, 2)
        self.assertEqual(len(conn.calls), 1)
        sql, args = conn.calls[0]
        self.assertEqual(list(args[0]), ["pending", "transaction_unavailable"])
        self.assertEqual(args[1], 48 * 3600)
        self.assertEqual(args[2], 5000)
        self.assertEqual(args[3], "expired")
        self.assertEqual(args[4], "pending_expired")
        self.assertIn("retry_exhausted = TRUE", sql)
        self.assertIn("decode_status = $4", sql)
        # Decoded, terminal and decode-error rows are never a source here.
        for forbidden in ("'decoded'", "'no_matching_instruction'",
                          "'failed_transaction'", "'decode_error'"):
            self.assertNotIn(forbidden, sql)

    async def test_expire_rejects_too_short_age(self):
        conn = FakeConnection()
        with self.assertRaises(RuntimeError):
            await expire_stale_pending_notifications(
                FakePool(conn), expiry_seconds=23 * 3600, batch_size=100,
            )
        self.assertEqual(conn.calls, [])

    async def test_expired_rows_are_terminal_for_delete(self):
        self.assertIn("expired", terminal_status_list())
        self.assertEqual(
            pending_expiry_status_list(),
            ["pending", "transaction_unavailable"],
        )
        conn = FakeConnection()
        conn.rows = [{"id": 7}]
        deleted = await delete_expired_terminal_notifications(
            FakePool(conn), retention_seconds=48 * 3600, batch_size=2000,
        )
        self.assertEqual(deleted, 1)
        sql, args = conn.calls[0]
        self.assertIn("expired", list(args[0]))
        self.assertIn("DELETE FROM collector_raw_notifications", sql)

    async def test_retention_loop_expires_before_it_deletes(self):
        order = []

        async def fake_expire(pool, **kwargs):
            order.append("expire")
            return 0

        async def fake_delete(pool, **kwargs):
            order.append("delete")
            return 0

        with (
            patch(
                "collector.raw_retention.expire_stale_pending_notifications",
                side_effect=fake_expire,
            ),
            patch(
                "collector.raw_retention.delete_expired_terminal_notifications",
                side_effect=fake_delete,
            ),
            patch("collector.raw_retention.asyncio.sleep", new=AsyncMock(
                side_effect=asyncio.CancelledError(),
            )),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await retention_loop(FakePool(FakeConnection()))
        self.assertEqual(order, ["expire", "delete"])


if __name__ == "__main__":
    unittest.main()
