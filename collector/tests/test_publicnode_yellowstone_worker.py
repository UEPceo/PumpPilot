import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

from collector import worker
from collector.worker import (
    Provider,
    fetch_transactions_from_providers,
    load_prehydrated_provider_transactions,
)


class FakeAcquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self, rows):
        self.rows = rows
        self.query = None

    async def fetch(self, query, *args):
        self.query = (query, args)
        return self.rows


class FakePool:
    def __init__(self, rows):
        self.connection = FakeConnection(rows)

    def acquire(self):
        return FakeAcquire(self.connection)


class YellowstoneDurableHydrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        worker._SIGNATURE_HYDRATION_CACHE.clear()
        worker._SIGNATURE_HYDRATION_TASKS.clear()
        worker._PROVIDER_TRANSACTION_CACHE.clear()
        self.provider_a = Provider(
            "publicnode", "wss://solana-rpc.publicnode.com", "https://solana-rpc.publicnode.com",
        )
        self.provider_b = Provider(
            "solana-public", "wss://api.mainnet-beta.solana.com", "https://api.mainnet-beta.solana.com",
        )
        self.providers = {
            self.provider_a.provider_id: self.provider_a,
            self.provider_b.provider_id: self.provider_b,
        }

    async def test_loads_only_slot_matched_provider_specific_transactions(self):
        rows = [
            {"provider_id": "publicnode", "raw_transaction": json.dumps({"slot": 100, "source": "grpc", "transaction": {"signatures": ["signature"]}, "meta": {}})},
            {"provider_id": "solana-public", "raw_transaction": {"slot": 99, "source": "stale", "transaction": {"signatures": ["signature"]}, "meta": {}}},
            {"provider_id": "unknown", "raw_transaction": {"slot": 100, "source": "foreign", "transaction": {"signatures": ["signature"]}, "meta": {}}},
        ]
        pool = FakePool(rows)
        result = await load_prehydrated_provider_transactions(
            pool, "signature", 100, self.providers,
        )
        self.assertEqual(result, {"publicnode": {"slot": 100, "source": "grpc", "transaction": {"signatures": ["signature"]}, "meta": {}}})
        self.assertIn("provider_id=ANY", pool.connection.query[0])

    async def test_conflicting_durable_payloads_for_one_provider_fail_closed(self):
        rows = [
            {"provider_id": "publicnode", "raw_transaction": {"slot": 100, "value": "a", "transaction": {"signatures": ["signature"]}, "meta": {}}},
            {"provider_id": "publicnode", "raw_transaction": {"slot": 100, "value": "b", "transaction": {"signatures": ["signature"]}, "meta": {}}},
        ]
        result = await load_prehydrated_provider_transactions(
            FakePool(rows), "signature", 100, self.providers,
        )
        self.assertEqual(result, {})

    async def test_preloaded_publicnode_view_skips_only_provider_a_http_call(self):
        transaction_a = {"slot": 100, "source": "publicnode-yellowstone"}
        transaction_b = {"slot": 100, "source": "solana-public-http"}
        async def fake_fetch(session, provider, signature, slot=None, caller="decode_get_transaction", deadline_seconds=None):
            self.assertEqual(provider.provider_id, "solana-public")
            return transaction_b

        with patch("collector.worker.fetch_transaction", new=AsyncMock(side_effect=fake_fetch)) as fetch:
            result = await fetch_transactions_from_providers(
                object(), self.provider_a, self.providers, "yellowstone-signature-unique",
                prehydrated={"publicnode": transaction_a},
            )
        self.assertEqual(
            [(provider.provider_id, transaction) for provider, transaction in result],
            [("publicnode", transaction_a), ("solana-public", transaction_b)],
        )
        fetch.assert_awaited_once()

    async def test_missing_publicnode_view_still_fetches_both_independent_providers(self):
        async def fake_fetch(session, provider, signature, slot=None, caller="decode_get_transaction", deadline_seconds=None):
            return {"slot": 100, "source": provider.provider_id}
        with patch("collector.worker.fetch_transaction", new=AsyncMock(side_effect=fake_fetch)) as fetch:
            result = await fetch_transactions_from_providers(
                object(), self.provider_a, self.providers, "yellowstone-signature-missing",
            )
        self.assertEqual(len(result), 2)
        self.assertEqual(fetch.await_count, 2)


if __name__ == "__main__":
    unittest.main()
