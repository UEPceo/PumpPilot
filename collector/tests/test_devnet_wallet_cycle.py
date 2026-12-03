import asyncio
import base64
import json
import unittest
from unittest.mock import AsyncMock

from solders.keypair import Keypair

from collector.devnet_wallet_cycle import (
    DevnetCycleError, _confirm, _wait_balance, load_fee_payer_secret,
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

    def test_missing_fee_payer_secret_is_actionable(self):
        with self.assertRaisesRegex(DevnetCycleError, "devnet_pow_fee_payer_secret_required"):
            load_fee_payer_secret("")

    def test_fee_payer_secret_must_match_funded_address(self):
        keypair = Keypair()
        encoded = base64.b64encode(json.dumps(list(bytes(keypair))).encode()).decode()
        with self.assertRaisesRegex(DevnetCycleError, "devnet_pow_fee_payer_pubkey_mismatch"):
            load_fee_payer_secret(encoded)

    def test_invalid_fee_payer_secret_is_rejected(self):
        with self.assertRaisesRegex(DevnetCycleError, "devnet_pow_fee_payer_secret_invalid"):
            load_fee_payer_secret("not-base64")


if __name__ == "__main__":
    unittest.main()
