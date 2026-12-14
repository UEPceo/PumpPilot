import asyncio
import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import AsyncMock, patch

from collector.raw_retention import (
    DEFAULT_PENDING_EXPIRY_BATCH_SIZE,
    DEFAULT_PENDING_EXPIRY_HOURS,
    delete_expired_terminal_notifications,
    expire_stale_pending_notifications,
    main,
    parse_args,
    pending_expiry_settings_from_env,
    pending_expiry_status_list,
    retention_loop,
    retention_settings_from_env,
    run_retention_once,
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
        self.closed = False

    def acquire(self):
        return FakeAcquire(self.conn)

    async def close(self):
        self.closed = True


class RetentionSettingsTests(unittest.TestCase):
    def test_defaults(self):
        seconds, batch = retention_settings_from_env({})
        self.assertEqual((seconds, batch), (48 * 3600, 500))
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
        self.assertIn("FOR UPDATE SKIP LOCKED", sql)
        # Decoded, terminal and decode-error rows are never a source here.
        for forbidden in ("'decoded'", "'no_matching_instruction'",
                          "'failed_transaction'", "'decode_error'"):
            self.assertNotIn(forbidden, sql)

    async def test_expire_includes_attempts_exhausted_rows_and_keeps_their_reason(self):
        # Rows whose attempts are exhausted keep decode_status 'pending'
        # while the retry claim never reclaims them; excluding exhausted
        # rows from expiry leaked them forever.
        conn = FakeConnection()
        conn.rows = [{"id": 9}]
        expired = await expire_stale_pending_notifications(
            FakePool(conn), expiry_seconds=48 * 3600, batch_size=5000,
        )
        self.assertEqual(expired, 1)
        sql, _args = conn.calls[0]
        self.assertNotIn("retry_exhausted = FALSE", sql)
        self.assertIn("WHEN raw.retry_exhausted THEN raw.retry_exhaustion_reason", sql)
        self.assertIn("ELSE $5 END", sql)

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
        self.assertEqual(args, (48 * 3600, 2000))
        self.assertIn("DELETE FROM collector_raw_notifications", sql)
        self.assertIn("last_decode_attempt_at < now()", sql)
        self.assertIn("received_at < now()", sql)
        self.assertIn("FOR UPDATE SKIP LOCKED", sql)
        self.assertNotIn("'failed_transaction'", sql)
        self.assertNotIn("'decode_error'", sql)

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


class RetentionCliTests(unittest.IsolatedAsyncioTestCase):
    def test_parse_args_defaults_to_database_url_env(self):
        args = parse_args([])
        self.assertIsNone(args.database_url)
        args = parse_args(["--database-url", "postgresql://db/test"])
        self.assertEqual(args.database_url, "postgresql://db/test")

    def test_main_refuses_without_database_url(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(main([]), 2)

    def test_main_refuses_invalid_settings(self):
        env = {"DATABASE_URL": "postgresql://db/test",
               "COLLECTOR_RAW_RETENTION_HOURS": "1"}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(main([]), 2)

    async def test_run_retention_once_expires_then_deletes_and_closes_pool(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}]
        pool = FakePool(conn)
        with patch(
            "collector.raw_retention.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ) as create_pool:
            result = await run_retention_once("postgresql://db/test")
        create_pool.assert_awaited_once()
        self.assertEqual(result, {"expired": 1, "deleted": 1})
        self.assertTrue(pool.closed)
        statements = [sql for sql, _ in conn.calls]
        self.assertTrue(any("decode_status = $4" in sql for sql in statements))
        self.assertTrue(any("DELETE FROM collector_raw_notifications" in sql
                            for sql in statements))

    def test_main_prints_counts_as_json(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}, {"id": 2}]
        pool = FakePool(conn)
        env = {"DATABASE_URL": "postgresql://db/test"}
        with (
            patch.dict(os.environ, env, clear=True),
            patch(
                "collector.raw_retention.asyncpg.create_pool",
                new=AsyncMock(return_value=pool),
            ),
            redirect_stdout(io.StringIO()) as out,
        ):
            self.assertEqual(main([]), 0)
        self.assertEqual(json.loads(out.getvalue()), {"deleted": 2, "expired": 2})


if __name__ == "__main__":
    unittest.main()
