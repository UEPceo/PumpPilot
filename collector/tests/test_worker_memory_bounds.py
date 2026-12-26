"""Batch 38: hydration caches must stay bounded by their TTL window.

Production evidence (2026-12-25 23:47 UTC and 2026-12-26 05:53 UTC):
the collector worker grew from ~134 MiB after start to the 1.5 GiB
cgroup limit in ~3 h and was kernel OOM-killed (Docker reported
OOMKilled=false). Root cause: _PROVIDER_TRANSACTION_CACHE (batch 33)
and _SIGNATURE_HYDRATION_CACHE retained full getTransaction payloads
with lazy expiry -- expired entries were only dropped when their own
key was re-read or an insert happened at caps of 20_000 / 10_000
entries, ~50x the legitimate 300 s working set. These tests pin the
proactive sweep, the reduced caps and the FIFO backstop.
"""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch

import collector.worker as worker
from collector.worker import (
    Provider,
    fetch_transactions_from_providers,
)


def _clear_caches():
    worker._SIGNATURE_HYDRATION_TASKS.clear()
    worker._SIGNATURE_HYDRATION_CACHE.clear()
    worker._PROVIDER_TRANSACTION_CACHE.clear()


class SweepExpiredTransactionCachesTests(unittest.TestCase):
    def setUp(self):
        _clear_caches()

    def tearDown(self):
        _clear_caches()

    def test_sweep_removes_only_expired_entries_from_both_caches(self):
        worker._PROVIDER_TRANSACTION_CACHE[("sig-old", "alpha")] = (10.0, {"slot": 1})
        worker._PROVIDER_TRANSACTION_CACHE[("sig-new", "alpha")] = (1_000.0, {"slot": 2})
        worker._SIGNATURE_HYDRATION_CACHE[("sig-old", ())] = (10.0, [])
        worker._SIGNATURE_HYDRATION_CACHE[("sig-new", ())] = (1_000.0, [])
        removed = worker._sweep_expired_transaction_caches(100.0)
        self.assertEqual(removed, {
            "provider_entries_removed": 1,
            "hydration_entries_removed": 1,
        })
        self.assertEqual(list(worker._PROVIDER_TRANSACTION_CACHE), [("sig-new", "alpha")])
        self.assertEqual(list(worker._SIGNATURE_HYDRATION_CACHE), [("sig-new", ())])

    def test_caps_are_sized_to_the_ttl_window_not_the_oom(self):
        # Regression guard: the pre-batch-38 caps (20_000 provider /
        # 10_000 hydration full transactions) are what OOM-killed the
        # worker. The 300 s TTL at production rates needs only a few
        # hundred live entries.
        self.assertLessEqual(worker._PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES, 4096)
        self.assertLessEqual(worker._SIGNATURE_HYDRATION_CACHE_MAX_ENTRIES, 2048)
        self.assertGreater(worker._PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES, 0)
        self.assertGreater(worker._SIGNATURE_HYDRATION_CACHE_MAX_ENTRIES, 0)

    def test_metrics_snapshot_reports_cache_sizes(self):
        worker._PROVIDER_TRANSACTION_CACHE[("sig", "alpha")] = (1_000.0, {"slot": 1})
        snapshot = worker._transaction_cache_metrics_snapshot()
        self.assertEqual(snapshot["provider_transaction_cache_entries"], 1)
        self.assertEqual(snapshot["hydration_cache_entries"], 0)
        self.assertEqual(
            snapshot["provider_transaction_cache_max_entries"],
            worker._PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES,
        )


class HydrationInsertSweepTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _clear_caches()

    async def asyncTearDown(self):
        _clear_caches()

    async def test_provider_insert_sweeps_expired_entries(self):
        now = asyncio.get_running_loop().time()
        worker._PROVIDER_TRANSACTION_CACHE[("stale-sig", "alpha")] = (now - 1.0, {"slot": 1})
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")

        async def fake_fetch(_session, provider, _signature, slot=None,
                             caller="decode_get_transaction", deadline_seconds=None):
            if provider.provider_id == "beta":
                return None
            return {"slot": 900, "meta": {"err": None}}

        with patch("collector.worker.fetch_transaction",
                   new=AsyncMock(side_effect=fake_fetch)):
            results = await fetch_transactions_from_providers(
                object(), primary, {"alpha": primary, "beta": peer}, "fresh-sig",
            )
        self.assertEqual(len(results), 1)
        # The expired entry from another signature is gone even though
        # the cache was nowhere near its cap: expiry is proactive.
        self.assertNotIn(("stale-sig", "alpha"), worker._PROVIDER_TRANSACTION_CACHE)
        self.assertIn(("fresh-sig", "alpha"), worker._PROVIDER_TRANSACTION_CACHE)

    async def test_provider_cache_fifo_backstop_at_cap(self):
        now = asyncio.get_running_loop().time()
        primary = Provider("alpha", "wss://alpha.example/ws", "https://alpha.example/rpc")
        peer = Provider("beta", "wss://beta.example/ws", "https://beta.example/rpc")

        async def fake_fetch(_session, provider, signature, slot=None,
                             caller="decode_get_transaction", deadline_seconds=None):
            return {"slot": 900, "meta": {"err": None}, "signature": signature}

        with patch.object(worker, "_PROVIDER_TRANSACTION_CACHE_MAX_ENTRIES", 4), \
             patch("collector.worker.fetch_transaction",
                   new=AsyncMock(side_effect=fake_fetch)):
            for index in range(3):
                await fetch_transactions_from_providers(
                    object(), primary, {"alpha": primary, "beta": peer},
                    f"sig-{index}",
                )
            self.assertLessEqual(len(worker._PROVIDER_TRANSACTION_CACHE), 4)
            self.assertGreater(len(worker._PROVIDER_TRANSACTION_CACHE), 0)
            self.assertTrue(all(
                expiry > now for expiry, _tx
                in worker._PROVIDER_TRANSACTION_CACHE.values()
            ))


if __name__ == "__main__":
    unittest.main()
