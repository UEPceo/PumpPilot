import base64
import os
import unittest
from unittest.mock import patch

from solders.hash import Hash
from solders.pubkey import Pubkey
from solders.message import to_bytes_versioned

from collector.devnet_turnkey_smoke import (
    DEVNET_GENESIS_HASH,
    DevnetSmokeError,
    _build_unsigned_memo_transaction,
    _decode_signed_transaction,
    _ensure_devnet_fee_balance,
    _validate_transaction_result,
    configured_devnet_rpc_url,
)


class DevnetFaucetFundingTests(unittest.IsolatedAsyncioTestCase):
    async def test_requests_only_bounded_devnet_faucet_funding_when_balance_is_low(self):
        class FakeRpc:
            def __init__(self):
                self.calls = []
            async def call(self, method, params):
                self.calls.append((method, params))
                if method == "requestAirdrop":
                    return "devnet-airdrop-signature"
                if method == "getSignatureStatuses":
                    return {"value": [{"err": None, "confirmationStatus": "finalized"}]}
                if method == "getBalance":
                    return {"value": 20_000_000}
                raise AssertionError(f"unexpected_rpc_method:{method}")

        rpc = FakeRpc()
        balance = await _ensure_devnet_fee_balance(rpc, "11111111111111111111111111111111", 0, 15_000)
        self.assertEqual(balance, 20_000_000)
        self.assertEqual(rpc.calls[0][0], "requestAirdrop")
        self.assertEqual(rpc.calls[0][1][1], 20_000_000)
        self.assertIn(("getSignatureStatuses", [["devnet-airdrop-signature"], {"searchTransactionHistory": True}]), rpc.calls)

    async def test_does_not_request_faucet_when_wallet_is_already_funded(self):
        class FakeRpc:
            async def call(self, method, params):
                raise AssertionError("faucet_or_rpc_must_not_be_called_when_funded")
        balance = await _ensure_devnet_fee_balance(
            FakeRpc(), "11111111111111111111111111111111", 50_000, 15_000,
        )
        self.assertEqual(balance, 50_000)


class DevnetTurnkeySmokeTests(unittest.TestCase):
    def setUp(self):
        self.wallet = "11111111111111111111111111111111"
        self.blockhash = str(Hash.default())

    def test_requires_faucet_capable_devnet_rpc_provider(self):
        with patch.dict(os.environ, {"DEVNET_RPC_URL": ""}):
            with self.assertRaisesRegex(DevnetSmokeError, "devnet_faucet_provider_required"):
                configured_devnet_rpc_url()

    def test_rejects_mainnet_rpc_provider(self):
        with patch.dict(os.environ, {"DEVNET_RPC_URL": "https://api.mainnet-beta.solana.com"}):
            with self.assertRaisesRegex(DevnetSmokeError, "mainnet_rpc_forbidden"):
                configured_devnet_rpc_url()

    def test_accepts_https_devnet_provider(self):
        url = "https://devnet.example-rpc.com/?api-key=redacted"
        with patch.dict(os.environ, {"DEVNET_RPC_URL": url}):
            self.assertEqual(configured_devnet_rpc_url(), url)

    def test_builds_bounded_memo_transaction_for_bound_wallet(self):
        unsigned, encoded = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        self.assertTrue(encoded)
        self.assertEqual(len(unsigned.signatures), 1)
        self.assertEqual(unsigned.message.account_keys[0], Pubkey.from_string(self.wallet))

    def test_fee_rpc_message_uses_versioned_wire_encoding(self):
        unsigned, _ = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        encoded_message = base64.b64encode(to_bytes_versioned(unsigned.message)).decode("ascii")
        decoded = base64.b64decode(encoded_message, validate=True)
        self.assertEqual(decoded, to_bytes_versioned(unsigned.message))
        self.assertEqual(decoded[0] & 0x80, 0x80)

    def test_signed_transaction_must_preserve_exact_message_and_signature(self):
        unsigned, _ = _build_unsigned_memo_transaction(self.wallet, self.blockhash)
        fake = {
            "signed_transaction": "not-base64",
            "signature": "invalid",
            "cluster": "devnet",
            "broadcasted": False,
        }
        with self.assertRaisesRegex(DevnetSmokeError, "turnkey_signed_transaction_invalid"):
            _decode_signed_transaction(fake, unsigned, self.wallet)

    def test_reconciles_exact_fee_and_payer_delta(self):
        info = {
            "meta": {"err": None, "fee": 5000, "preBalances": [10000, 1], "postBalances": [5000, 1]},
            "transaction": {"signatures": ["signature"], "message": {"accountKeys": [self.wallet, "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"]}},
        }
        self.assertEqual(_validate_transaction_result(info, 5000, "signature", self.wallet), 5000)

    def test_rejects_fee_or_balance_mismatch(self):
        info = {
            "meta": {"err": None, "fee": 5000, "preBalances": [10000, 1], "postBalances": [1000, 1]},
            "transaction": {"signatures": ["signature"], "message": {"accountKeys": [self.wallet, "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"]}},
        }
        with self.assertRaisesRegex(DevnetSmokeError, "devnet_payer_balance_delta_mismatch"):
            _validate_transaction_result(info, 5000, "signature", self.wallet)

    def test_rejects_non_devnet_or_unapproved_signing_before_rpc(self):
        from collector.devnet_turnkey_smoke import run_turnkey_devnet_smoke
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SMOKE_BROADCAST_APPROVED": "true",
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
        }, clear=False):
            import asyncio
            with self.assertRaisesRegex(DevnetSmokeError, "devnet_signing_not_approved"):
                asyncio.run(run_turnkey_devnet_smoke("account", self.wallet))

    def test_rejects_broadcast_without_explicit_smoke_approval(self):
        # Audit §6 F4: signing approval alone must not broadcast. The
        # broadcast gate is checked first, before any signing or RPC call.
        from collector.devnet_turnkey_smoke import run_turnkey_devnet_smoke
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SMOKE_BROADCAST_APPROVED": "",
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
        }, clear=False):
            import asyncio
            with self.assertRaisesRegex(DevnetSmokeError, "devnet_smoke_broadcast_not_approved"):
                asyncio.run(run_turnkey_devnet_smoke("account", self.wallet))


if __name__ == "__main__":
    unittest.main()
