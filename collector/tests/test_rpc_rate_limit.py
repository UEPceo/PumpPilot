import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from collector.rpc_rate_limit import (
    _PROVIDER_RATE_STATES,
    ProviderRateState,
    provider_id_for_url,
    record_provider_rate_limit,
    provider_rate_metrics_snapshot,
    wait_for_provider_slot,
)
from collector.worker import _record_provider_rate_limit


class SharedProviderRateLimitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _PROVIDER_RATE_STATES.clear()

    async def test_url_and_worker_paths_share_the_same_provider_state(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "helius",
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.5",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(provider_id_for_url("https://rpc-a.example"), "helius")
            with patch("collector.rpc_rate_limit.asyncio.sleep", new=AsyncMock()):
                await wait_for_provider_slot(provider_id_for_url("https://rpc-a.example"))
                first = _PROVIDER_RATE_STATES["helius"].next_request_at
            _record_provider_rate_limit("helius", "45")
            self.assertGreater(_PROVIDER_RATE_STATES["helius"].cooldown_until, first)

    async def test_429_cooldown_is_shared_and_honours_retry_after(self):
        with patch.dict("os.environ", {"COLLECTOR_RPC_429_COOLDOWN_SECONDS": "30"}):
            delay = record_provider_rate_limit("helius", "45")
            state = _PROVIDER_RATE_STATES["helius"]
            self.assertEqual(delay, 45.0)
            self.assertGreater(state.cooldown_until, asyncio.get_running_loop().time())
            self.assertEqual(_record_provider_rate_limit("helius", "5"), 30.0)

    async def test_unknown_url_uses_its_host_as_isolated_provider_key(self):
        self.assertEqual(
            provider_id_for_url("https://other-rpc.example/path"),
            "other-rpc.example",
        )

    async def test_tiebreaker_url_resolves_to_the_configured_id(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_A_HTTP": "https://solana-rpc.publicnode.com",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "SOLANA_PROVIDER_B_HTTP": "https://api.mainnet-beta.solana.com",
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(
                provider_id_for_url("https://solana-mainnet.g.alchemy.com/v2/key"),
                "alchemy",
            )
            # The pair still resolves to its own ids.
            self.assertEqual(
                provider_id_for_url("https://solana-rpc.publicnode.com"), "publicnode")
            self.assertEqual(
                provider_id_for_url("https://api.mainnet-beta.solana.com"), "solana-public")

    async def test_tiebreaker_url_without_id_falls_back_to_the_suffix(self):
        env = {
            "SOLANA_PROVIDER_C_HTTP": "https://solana-mainnet.g.alchemy.com/v2/key",
        }
        with patch.dict("os.environ", env, clear=True):
            self.assertEqual(
                provider_id_for_url("https://solana-mainnet.g.alchemy.com/v2/key"), "c")

    async def test_unknown_priority_is_rejected(self):
        with self.assertRaises(ValueError):
            await wait_for_provider_slot("helius", priority="urgent")

    async def test_decode_waiters_counter_is_released_after_slot(self):
        with patch.dict(
            "os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}, clear=True
        ):
            await wait_for_provider_slot("helius", priority="decode")
        self.assertEqual(_PROVIDER_RATE_STATES["helius"].decode_waiters, 0)

    async def test_background_defers_to_waiting_decode_under_contention(self):
        env = {
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "5",
        }
        with patch.dict("os.environ", env, clear=True):
            loop = asyncio.get_running_loop()
            background_slots = 0
            decode_slots = 0
            stop = asyncio.Event()

            async def background_loop():
                nonlocal background_slots
                while not stop.is_set():
                    await wait_for_provider_slot("helius", priority="background")
                    background_slots += 1
                    await asyncio.sleep(0)

            async def decode_burst():
                nonlocal decode_slots
                for _ in range(4):
                    await wait_for_provider_slot("helius", priority="decode")
                    decode_slots += 1

            background = asyncio.create_task(background_loop())
            await asyncio.sleep(0.1)
            background_before = background_slots
            start = loop.time()
            await asyncio.wait_for(decode_burst(), timeout=5)
            decode_elapsed = loop.time() - start
            background_during = background_slots - background_before
            stop.set()
            await asyncio.wait_for(background, timeout=5)
            self.assertEqual(decode_slots, 4)
            # At most one background slot can slip through while the decode
            # burst is being registered; the rest of the burst must own the
            # shared budget.
            self.assertLessEqual(background_during, 1)
            self.assertLess(decode_elapsed, 2.0)
            # Background work is deferred, not starved: it progresses once
            # the decode burst drains.
            self.assertGreater(background_slots, background_before)

    async def test_background_proceeds_after_defer_cap_when_decode_keeps_waiting(self):
        env = {
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05",
            "COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS": "0.2",
        }
        with patch.dict("os.environ", env, clear=True):
            # Simulate a decode caller stuck waiting for a slot.
            state = _PROVIDER_RATE_STATES.get("helius")
            if state is None:
                state = ProviderRateState(asyncio.Lock())
                _PROVIDER_RATE_STATES["helius"] = state
            state.decode_waiters = 1
            loop = asyncio.get_running_loop()
            start = loop.time()
            await asyncio.wait_for(
                wait_for_provider_slot("helius", priority="background"), timeout=5
            )
            self.assertGreaterEqual(loop.time() - start, 0.15)
            _PROVIDER_RATE_STATES["helius"].decode_waiters = 0

    async def test_provider_specific_intervals_override_shared_default(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "1.5",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A": "0.8",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_B": "2.0",
        }
        with patch.dict("os.environ", env, clear=True):
            with patch("collector.rpc_rate_limit.asyncio.sleep", new=AsyncMock()):
                await wait_for_provider_slot("publicnode")
                await wait_for_provider_slot("solana-public")
            self.assertAlmostEqual(
                _PROVIDER_RATE_STATES["publicnode"].next_request_at
                - _PROVIDER_RATE_STATES["publicnode"].slot_wait_seconds_total, 0.8, delta=0.1
            )
            self.assertAlmostEqual(
                _PROVIDER_RATE_STATES["solana-public"].next_request_at
                - _PROVIDER_RATE_STATES["solana-public"].slot_wait_seconds_total, 2.0, delta=0.1
            )

    async def test_slot_metrics_separate_decode_and_background_traffic(self):
        with patch.dict("os.environ", {"COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "0.05"}, clear=True):
            await wait_for_provider_slot("helius", priority="decode")
            await wait_for_provider_slot("helius", priority="background")
            snapshot = provider_rate_metrics_snapshot(reset=True)[0]
            self.assertEqual(snapshot["slot_grants"], 2)
            self.assertEqual(snapshot["decode_slot_grants"], 1)
            self.assertEqual(snapshot["background_slot_grants"], 1)
            self.assertGreaterEqual(snapshot["slot_wait_seconds_total"], 0)
            self.assertEqual(provider_rate_metrics_snapshot()[0]["slot_grants"], 0)

    async def test_invalid_provider_interval_fails_closed(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "helius",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS": "1.0",
            "COLLECTOR_RPC_MIN_INTERVAL_SECONDS_A": "0.001",
        }
        with patch.dict("os.environ", env, clear=True):
            with self.assertRaises(ValueError):
                await wait_for_provider_slot("helius")


if __name__ == "__main__":
    unittest.main()
