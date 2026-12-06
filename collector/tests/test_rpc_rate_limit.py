import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from collector.rpc_rate_limit import (
    _PROVIDER_RATE_STATES,
    provider_id_for_url,
    record_provider_rate_limit,
    wait_for_provider_slot,
)
from collector.worker import _record_provider_rate_limit, _wait_for_provider_slot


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
                await _wait_for_provider_slot("helius")
                second = _PROVIDER_RATE_STATES["helius"].next_request_at
            self.assertGreater(second, first)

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


if __name__ == "__main__":
    unittest.main()
