import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from collector.worker import Provider, decode_and_persist


class FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self):
        self.executes = []
        self.fetchval_result = 1

    def transaction(self):
        return FakeTransaction()

    async def fetchval(self, sql, *args):
        return self.fetchval_result

    async def fetchrow(self, sql, *args):
        if "collector_signature_decode_leases" in sql:
            return {"lease_owner": "test"}
        if "RETURNING decode_attempts" in sql:
            return {"decode_attempts": self.fetchval_result, "yellowstone_trace": bool(args[5])}
        return None

    async def execute(self, sql, *args):
        self.executes.append((sql, args))
        return "UPDATE 1"

    async def fetch(self, sql, *args):
        return []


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


class DecodeErrorQuarantineTests(unittest.IsolatedAsyncioTestCase):
    async def test_decoder_failure_marks_row_decode_error_and_quarantines_it(self):
        conn = FakeConnection()
        provider = Provider(
            provider_id="solana-public",
            ws_url="wss://example.invalid",
            http_url="https://example.invalid",
        )
        transaction = {
            "slot": 100,
            "result": {"meta": {"err": None}, "blockTime": 1796212800},
        }
        received_at = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
        with (
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=[(provider, transaction)]),
            ),
            patch(
                "collector.worker.decode_transaction",
                side_effect=RuntimeError("decoder bug"),
            ),
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider, 42, "sig", 100,
                received_at, {}, {provider.provider_id: provider},
            )
        statements = [sql for sql, _args in conn.executes]
        # The row is marked decode_error, never left pending to retry.
        # (The peer-marking update for the same signature also sets a
        # decode_status, so select the row's own WHERE id=$1 update.)
        status_updates = [
            (sql, args) for sql, args in conn.executes
            if "SET decode_status=$2" in sql and "WHERE id=$1" in sql
        ]
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1][1], "decode_error")
        # The row is quarantined so the retry loop never reclaims it and
        # retention never expires decoder evidence.
        self.assertTrue(any(
            "retry_exhausted=TRUE" in sql
            and "retry_exhaustion_reason='decode_error'" in sql
            for sql in statements
        ))
        # Peer rows for the same signature/slot are marked too, since the
        # same transaction fails the same decoder.
        self.assertTrue(any(
            "WHERE signature=$1 AND id<>$4 AND slot=$5" in sql
            for sql in statements
        ))

    async def test_successful_decode_does_not_write_decode_error(self):
        conn = FakeConnection()
        provider = Provider(
            provider_id="solana-public",
            ws_url="wss://example.invalid",
            http_url="https://example.invalid",
        )
        transaction = {
            "slot": 100,
            "result": {"meta": {"err": None}, "blockTime": 1796212800},
        }
        received_at = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
        with (
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=[(provider, transaction)]),
            ),
            patch(
                "collector.worker.decode_transaction",
                return_value=[],
            ),
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider, 42, "sig", 100,
                received_at, {}, {provider.provider_id: provider},
            )
        status_updates = [
            args for sql, args in conn.executes
            if "SET decode_status=$2" in sql and "WHERE id=$1" in sql
        ]
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "no_matching_instruction")
        self.assertFalse(any("decode_error" in sql for sql, _ in conn.executes))


if __name__ == "__main__":
    unittest.main()
