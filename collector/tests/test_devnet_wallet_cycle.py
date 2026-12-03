import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch

from collector.devnet_wallet_cycle import (
    DevnetCycleError, _confirm, _wait_balance, configured_rpc_url,
)


class DevnetWalletCycleUnitTests(unittest.TestCase):
    def test_wait_balance_returns_when_funded(self):
        rpc = type("Rpc", (), {"call": AsyncMock(return_value={"value": 100})})()
        self.assertEqual(asyncio.run(_wait_balance(rpc, "test", 100)), 100)

    def test_confirmation_rejects_transaction_error(self):
        rpc = type("Rpc", (), {"call": AsyncMock(return_value={
            "value": [{"err": {"InstructionError": [0, "Custom"]}, "confirmationStatus": "confirmed"}]
        })})()
        with self.assertRaisesRegex(DevnetCycleError, "devnet_transaction_failed"):
            asyncio.run(_confirm(rpc, "signature"))

    def test_confirmation_accepts_finalized(self):
        rpc = type("Rpc", (), {"call": AsyncMock(return_value={
            "value": [{"err": None, "confirmationStatus": "finalized"}]
        })})()
        result = asyncio.run(_confirm(rpc, "signature"))
        self.assertEqual(result["confirmationStatus"], "finalized")

    def test_missing_provider_fails_with_actionable_message(self):
        with patch.dict(os.environ, {"DEVNET_RPC_URL": ""}):
            with self.assertRaisesRegex(DevnetCycleError, "devnet_faucet_provider_required"):
                configured_rpc_url()

    def test_mainnet_provider_is_rejected(self):
        with patch.dict(os.environ, {"DEVNET_RPC_URL": "https://api.mainnet-beta.solana.com"}):
            with self.assertRaisesRegex(DevnetCycleError, "mainnet_rpc_forbidden"):
                configured_rpc_url()

    def test_https_provider_is_accepted(self):
        with patch.dict(os.environ, {"DEVNET_RPC_URL": "https://devnet.example-rpc.com/?api-key=hidden"}):
            self.assertEqual(configured_rpc_url(), "https://devnet.example-rpc.com/?api-key=hidden")


if __name__ == "__main__":
    unittest.main()
