"""Decode tiebreak wiring: a disputed signature resolves via Alchemy (PR 2).

Regression tests for the Alchemy tiebreaker gate in `decode_and_persist`.
When A and B disagree, the resolver decides; when it cannot, the flow
keeps its previous behaviour. When A and B agree, the resolver is never
invoked, and without C configured a dispute stays pending.
"""
import asyncio
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import worker
from collector.worker import Provider, decode_and_persist

MINT = "Mint111111111111111111111111111111111111111111"
CREATOR = "Creator11111111111111111111111111111111111111"


class FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self):
        self.executes = []
        self.fetchrows = []
        self.fetchval_result = 1
        self.fetch_result = []

    def transaction(self):
        return FakeTransaction()

    async def fetchval(self, sql, *args):
        return self.fetchval_result

    async def fetchrow(self, sql, *args):
        self.fetchrows.append((sql, args))
        if "RETURNING decode_attempts" in sql:
            return {"decode_attempts": self.fetchval_result, "yellowstone_trace": bool(args[5])}
        if "SELECT id,edge_id FROM wallet_graph_evidence" in sql:
            return None
        return {"id": 7}

    async def execute(self, sql, *args):
        self.executes.append((sql, args))
        return "UPDATE 1"

    async def fetch(self, sql, *args):
        return self.fetch_result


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


def drain_deferred_queue():
    queue = worker._DEFERRED_TOKEN_RISK_QUEUE
    while not queue.empty():
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        queue.task_done()
    worker._DEFERRED_TOKEN_RISK_PENDING.clear()


def make_providers():
    provider_a = Provider(
        provider_id="solana-public",
        ws_url="wss://example.invalid",
        http_url="https://example.invalid",
    )
    provider_b = Provider(
        provider_id="publicnode",
        ws_url="wss://example.invalid",
        http_url="https://example.invalid",
    )
    return provider_a, provider_b


def make_transaction():
    return {
        "slot": 100,
        "result": {"meta": {"err": None}, "blockTime": 1796212800},
    }


def make_created_event():
    return {
        "relation": "created",
        "mint": MINT,
        "actor_wallet": CREATOR,
        "event_index": 0,
        "program_id": "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
        "instruction_name": "create",
        "decoder_version": 1,
        "account_map": {},
    }


def tiebreaker_source():
    return SimpleNamespace(
        provider_id="alchemy",
        http_url="https://solana-mainnet.g.alchemy.com/v2/test-key",
        ws_url="",
    )


class DecodeTiebreakTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        drain_deferred_queue()

    async def asyncTearDown(self):
        drain_deferred_queue()

    def _status_updates(self, conn):
        return [
            args for sql, args in conn.executes
            if "SET decode_status=$2" in sql and "WHERE id=$1" in sql
        ]

    async def _run(self, conn, provider_a, providers, fetched, resolver, attempt=3):
        conn.fetchval_result = attempt
        received_at = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        with (
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=fetched),
            ),
            patch(
                "collector.worker.decode_transaction",
                return_value=[make_created_event()],
            ),
            patch(
                "collector.worker.resolve_decode_dispute",
                new=AsyncMock(return_value=resolver),
            ) as resolve_mock,
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider_a, 42, "sig", 100,
                received_at, {}, providers,
            )
        return resolve_mock

    async def test_tiebreaker_without_ab_complete_stays_pending(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        resolved = [(provider_a, transaction), (tiebreaker_source(), transaction)]
        resolve_mock = await self._run(
            conn, provider_a, providers, [(provider_a, transaction)], resolved,
        )
        resolve_mock.assert_awaited_once()
        status_updates = self._status_updates(conn)
        # Identity completeness (2026-12-19): A + tiebreaker is not
        # A/B; B stays retryable and the row stays pending, with the
        # fetched sources persisted as evidence.
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "pending")
        statements = [sql for sql, _args in conn.executes]
        self.assertTrue(any(
            "INSERT INTO collector_decoded_event_sources" in sql
            for sql in statements
        ))

    async def test_dispute_without_tiebreaker_stays_pending(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        resolve_mock = await self._run(
            conn, provider_a, providers, [(provider_a, transaction)], None,
        )
        resolve_mock.assert_awaited_once()
        status_updates = self._status_updates(conn)
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "pending")

    async def test_early_missing_provider_does_not_spend_tiebreaker(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        resolve_mock = await self._run(
            conn, provider_a, providers, [(provider_a, transaction)], None, attempt=1,
        )
        resolve_mock.assert_not_called()
        self.assertEqual(self._status_updates(conn)[0][1], "pending")

    async def test_agreeing_pair_does_not_call_tiebreaker(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        resolve_mock = await self._run(
            conn, provider_a, providers,
            [(provider_a, transaction), (provider_b, transaction)], None,
        )
        resolve_mock.assert_not_called()
        status_updates = self._status_updates(conn)
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "decoded")

    async def test_c_absent_is_inert(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        received_at = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        env = {
            key: value for key, value in os.environ.items()
            if not key.startswith("SOLANA_PROVIDER_C_")
        }
        with (
            patch.dict(os.environ, env, clear=True),
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=[(provider_a, transaction)]),
            ),
            patch(
                "collector.worker.decode_transaction",
                return_value=[make_created_event()],
            ),
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider_a, 42, "sig", 100,
                received_at, {}, providers,
            )
        status_updates = self._status_updates(conn)
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "pending")
