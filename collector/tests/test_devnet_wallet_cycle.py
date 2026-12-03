import asyncio
import json
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from collector.devnet_wallet_cycle import (
    DevnetCycleError, MIN_FUNDING_LAMPORTS, _confirm, _publish_funding_address,
    _wait_balance, validate_refund_address,
)


class DevnetWalletCycleUnitTests(unittest.TestCase):
    def test_refund_address_accepts_canonical_phantom_public_key(self):
        address = "6tdpXFYyeNCjNhrpkPZkYhGupU6uSiDAJigZRhiSG4tk"
        self.assertEqual(validate_refund_address(address), address)

    def test_refund_address_rejects_invalid_input(self):
        with self.assertRaisesRegex(DevnetCycleError, "devnet_refund_address_invalid"):
            validate_refund_address("not-a-solana-address")

    def test_publisher_exposes_only_public_address_in_live_log_and_summary(self):
        address = "6tdpXFYyeNCjNhrpkPZkYhGupU6uSiDAJigZRhiSG4tk"
        with tempfile.TemporaryDirectory() as directory:
            summary = os.path.join(directory, "summary.md")
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": summary}, clear=True):
                with patch("builtins.print") as output:
                    _publish_funding_address(address)
            payload = json.loads(output.call_args.args[0])
            self.assertEqual(payload["address"], address)
            self.assertEqual(payload["cluster"], "devnet")
            self.assertFalse(payload["private_key_persisted"])
            with open(summary, encoding="utf-8") as handle:
                content = handle.read()
            self.assertIn(address, content)
            self.assertIn("Devnet only", content)
            self.assertNotIn("private key", payload)

    def test_wait_balance_returns_when_funded(self):
        rpc = type("Rpc", (), {"call": AsyncMock(return_value={"value": MIN_FUNDING_LAMPORTS})})()
        self.assertEqual(asyncio.run(_wait_balance(rpc, "test", MIN_FUNDING_LAMPORTS)), MIN_FUNDING_LAMPORTS)

    def test_wait_balance_times_out_cleanly(self):
        rpc = type("Rpc", (), {"call": AsyncMock(return_value={"value": 0})})()
        with patch("collector.devnet_wallet_cycle.MAX_WAIT_SECONDS", 0):
            with self.assertRaisesRegex(DevnetCycleError, "devnet_funding_timeout"):
                asyncio.run(_wait_balance(rpc, "test", 1))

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
