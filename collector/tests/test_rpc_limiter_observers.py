import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.holder_samples import HolderSampleError, _rpc as holder_rpc
from collector.mint_authorities import MintAccountError, fetch_mint_account


class _Response:
    status = 429
    headers = {"Retry-After": "4"}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    def raise_for_status(self):
        raise RuntimeError("http_429")


class _Session:
    def post(self, *args, **kwargs):
        return _Response()


class SharedRpcLimiterObserverTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # Holder tests pollute the method-cooldown globals.
        from collector import holder_samples as hs
        hs._HOLDER_PROVIDER_FORBIDDEN_UNTIL.clear()
        hs._HOLDER_PROVIDER_COOLDOWN_REASON.clear()
        self.provider = SimpleNamespace(
            provider_id="helius",
            http_url="https://rpc.example",
            bearer_token="",
        )

    async def test_mint_authority_rpc_records_429_cooldown(self):
        with patch("collector.mint_authorities.wait_for_provider_slot", new=AsyncMock()) as wait, \
             patch("collector.mint_authorities.record_provider_rate_limit") as record:
            with self.assertRaises(RuntimeError):
                await fetch_mint_account(_Session(), self.provider, "mint")
        wait.assert_awaited_once_with("helius", priority="background", caller="mint_authorities", aged=False, deadline_seconds=30.0)
        record.assert_called_once_with("helius", "4")

    async def test_holder_sample_rpc_429_backs_off_method_not_provider(self):
        # getTokenLargestAccounts is limited on its own on the free
        # providers while authority/decode on the same provider keep
        # succeeding; recording the shared cooldown froze every caller
        # for 60 s after each holder probe.
        with patch("collector.holder_samples.wait_for_provider_slot", new=AsyncMock()) as wait, \
             patch("collector.holder_samples.record_provider_rate_limit") as record:
            with self.assertRaises(HolderSampleError):
                await holder_rpc(_Session(), self.provider, "getTokenLargestAccounts", ["mint"])
        # Hot-set evidence class with the 20 s evidence deadline
        # (batch 5); share-bounded inside the same provider ceiling.
        wait.assert_awaited_once_with("helius", priority="evidence", caller="holder_samples",
                                      cu_cost=1, method="getTokenLargestAccounts",
                                      aged=False, deadline_seconds=20.0)
        record.assert_not_called()


if __name__ == "__main__":
    unittest.main()
