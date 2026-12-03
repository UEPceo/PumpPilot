import asyncio
import unittest
from unittest.mock import AsyncMock

from collector.devnet_wallet_cycle import (
    DevnetCycleError, _confirm, _wait_balance, MAX_WAIT_SECONDS,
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


if __name__ == "__main__":
    unittest.main()
