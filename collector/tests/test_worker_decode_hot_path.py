"""Decode hot path: `created` events persist without inline mint/holder quorum.

Regression tests for the brain batch-1 PR 4 (quorum mint/holder off the decode
path). The decode worker used to run `observe_mint_with_quorum` (2x
getAccountInfo) plus `observe_holder_sample_external` (2x
getTokenLargestAccounts + getMultipleAccounts per provider) inline for every
`created` event: up to 8 RPC calls, ~6 s of pacing, on one of the two decode
workers. Enrichment is now deferred: decode only enqueues the mint, a
dedicated loop enriches it with its own retry budget, and the token-risk
observer loop remains the backstop.

The dual-provider terminal semantics of decode are unchanged: a signature
still needs both providers for `decoded`; a lone provider stays `pending`.
"""
import asyncio
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from collector import worker
from collector.worker import (
    TOKEN_RISK_CANDIDATE_SQL,
    Provider,
    decode_and_persist,
    deferred_token_risk_loop,
    enqueue_deferred_token_risk,
    refresh_deferred_token_risk,
    token_risk_observer_loop,
)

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


class DecodeHotPathTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        drain_deferred_queue()

    async def asyncTearDown(self):
        drain_deferred_queue()

    def _status_updates(self, conn):
        return [
            args for sql, args in conn.executes
            if "SET decode_status=$2" in sql and "WHERE id=$1" in sql
        ]

    async def test_created_event_decodes_without_inline_mint_holder_quorum(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        received_at = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        with (
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=[
                    (provider_a, transaction), (provider_b, transaction),
                ]),
            ),
            patch(
                "collector.worker.decode_transaction",
                return_value=[make_created_event()],
            ),
            patch(
                "collector.worker.observe_mint_with_quorum", new=AsyncMock()
            ) as authority,
            patch(
                "collector.worker.observe_holder_sample_external", new=AsyncMock()
            ) as holders,
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider_a, 42, "sig", 100,
                received_at, {}, providers,
            )
        # No RPC quorum work ran on the decode worker.
        authority.assert_not_called()
        holders.assert_not_called()
        # Dual-provider decode still reaches the terminal state.
        status_updates = self._status_updates(conn)
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "decoded")
        # The event and the launch record were persisted.
        statements = [sql for sql, _args in conn.executes]
        fetchrow_statements = [sql for sql, _args in conn.fetchrows]
        self.assertTrue(any(
            "INSERT INTO collector_decoded_events" in sql
            for sql in fetchrow_statements
        ))
        self.assertTrue(any(
            "INSERT INTO token_launches" in sql for sql in statements
        ))
        # The mint was handed to deferred enrichment instead.
        self.assertIn(MINT, worker._DEFERRED_TOKEN_RISK_PENDING)

    async def test_single_provider_created_event_stays_pending_without_quorum(self):
        conn = FakeConnection()
        provider_a, provider_b = make_providers()
        providers = {p.provider_id: p for p in (provider_a, provider_b)}
        transaction = make_transaction()
        received_at = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
        with (
            patch(
                "collector.worker.fetch_transactions_from_providers",
                new=AsyncMock(return_value=[(provider_a, transaction)]),
            ),
            patch(
                "collector.worker.decode_transaction",
                return_value=[make_created_event()],
            ),
            patch(
                "collector.worker.observe_mint_with_quorum", new=AsyncMock()
            ) as authority,
            patch(
                "collector.worker.observe_holder_sample_external", new=AsyncMock()
            ) as holders,
        ):
            await decode_and_persist(
                FakePool(conn), object(), provider_a, 42, "sig", 100,
                received_at, {}, providers,
            )
        authority.assert_not_called()
        holders.assert_not_called()
        # Dual-provider terminal semantics intact: one provider is not enough.
        status_updates = self._status_updates(conn)
        self.assertEqual(len(status_updates), 1)
        self.assertEqual(status_updates[0][1], "pending")
        # The event was still persisted as single-source evidence.
        self.assertTrue(any(
            "INSERT INTO collector_decoded_events" in sql
            for sql, _args in conn.fetchrows
        ))
        self.assertIn(MINT, worker._DEFERRED_TOKEN_RISK_PENDING)


class DeferredTokenRiskTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        drain_deferred_queue()

    async def asyncTearDown(self):
        drain_deferred_queue()

    def test_enqueue_dedupes_and_drops_when_full(self):
        self.assertTrue(enqueue_deferred_token_risk(MINT))
        # Same mint twice: the second enqueue is a no-op, not a second entry.
        self.assertFalse(enqueue_deferred_token_risk(MINT))
        self.assertEqual(worker._DEFERRED_TOKEN_RISK_QUEUE.qsize(), 1)
        # Fill the bounded queue; the overflow mint is dropped (the observer
        # backstop still covers it) instead of blocking the decode worker.
        capacity = worker.DEFERRED_TOKEN_RISK_QUEUE_SIZE - 1
        for i in range(capacity):
            self.assertTrue(enqueue_deferred_token_risk(f"mint-{i}"))
        self.assertFalse(enqueue_deferred_token_risk("mint-overflow"))

    async def test_refresh_retries_transient_failures_within_budget(self):
        with (
            patch(
                "collector.worker.observe_token_risk_for_mint",
                new=AsyncMock(side_effect=[
                    RuntimeError("rpc down"),
                    {"authority_status": "available", "holder_status": "available"},
                ]),
            ) as observe,
            patch.object(worker, "DEFERRED_TOKEN_RISK_RETRY_DELAY_SECONDS", 0),
        ):
            result = await refresh_deferred_token_risk(
                object(), object(), [], MINT,
            )
        self.assertEqual(observe.await_count, 2)
        self.assertEqual(result["holder_status"], "available")

    async def test_refresh_exhausts_budget_and_leaves_mint_to_observer(self):
        with (
            patch(
                "collector.worker.observe_token_risk_for_mint",
                new=AsyncMock(side_effect=RuntimeError("rpc down")),
            ) as observe,
            patch.object(worker, "DEFERRED_TOKEN_RISK_RETRY_DELAY_SECONDS", 0),
        ):
            result = await refresh_deferred_token_risk(
                object(), object(), [], MINT,
            )
        self.assertEqual(observe.await_count, worker.DEFERRED_TOKEN_RISK_MAX_ATTEMPTS)
        self.assertEqual(result["authority_status"], "deferred_exhausted")

    async def test_deferred_loop_drains_queue_and_releases_mint(self):
        refreshed = asyncio.Event()

        seen_kwargs = {}

        async def observe_and_signal(*args, **kwargs):
            seen_kwargs.update(kwargs)
            refreshed.set()
            return {"authority_status": "available", "holder_status": "reserved_for_token_risk_observer"}

        with patch(
            "collector.worker.observe_token_risk_for_mint",
            new=AsyncMock(side_effect=observe_and_signal),
        ):
            self.assertTrue(enqueue_deferred_token_risk(MINT))
            task = asyncio.create_task(
                deferred_token_risk_loop(object(), object(), [])
            )
            try:
                await asyncio.wait_for(refreshed.wait(), timeout=5)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertNotIn(MINT, worker._DEFERRED_TOKEN_RISK_PENDING)
        self.assertTrue(worker._DEFERRED_TOKEN_RISK_QUEUE.empty())
        # Deferred enrichment must not spend the holder-method budget
        # ahead of the hot set; the observer loop is the only spender.
        self.assertEqual(seen_kwargs, {"include_holders": False})

    def test_token_risk_observer_sql_covers_recent_created_mints(self):
        # The observer is the backstop for any mint the deferred queue drops:
        # it must select mints with a decoded event in the last 2 hours that
        # still lack dual-provider authority/holders or whose coverage is stale.
        self.assertIn("FROM collector_decoded_events", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("received_at >= now()-interval '2 hours'", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("COALESCE(a.provider_count,0)<2", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("COALESCE(h.provider_count,0)<2", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("a.authority_oldest_at < now()-interval '55 seconds'", TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn("h.oldest_at < now()-interval '55 seconds'", TOKEN_RISK_CANDIDATE_SQL)

    async def test_token_risk_observer_loop_still_covers_the_mint(self):
        conn = FakeConnection()
        conn.fetch_result = [{"mint": MINT, "priority": 0}]
        refreshed = asyncio.Event()

        async def observe_and_signal(*args, **kwargs):
            refreshed.set()
            return {"authority_status": "available", "holder_status": "available"}

        with (
            patch(
                "collector.worker.observe_token_risk_for_mint",
                new=AsyncMock(side_effect=observe_and_signal),
            ) as observe,
            patch.object(worker, "TOKEN_RISK_REFRESH_SECONDS", 0),
        ):
            task = asyncio.create_task(
                token_risk_observer_loop(FakePool(conn), object(), [])
            )
            try:
                await asyncio.wait_for(refreshed.wait(), timeout=5)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        observe.assert_awaited_once()
        self.assertEqual(observe.await_args.args[3], MINT)


if __name__ == "__main__":
    unittest.main()
