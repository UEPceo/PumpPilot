import base64
import os
import unittest
from unittest.mock import AsyncMock, patch

from collector.turnkey_signer import (
    reset_turnkey_status_cache_for_tests,
    turnkey_connection_status,
    sign_devnet_transaction,
)


class TurnkeyPreflightTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        reset_turnkey_status_cache_for_tests()

    async def test_unconfigured_status_is_fail_closed_and_redacted(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "",
            "TURNKEY_API_PRIVATE_KEY": "",
            "TURNKEY_ORGANIZATION_ID": "",
            "TURNKEY_PRIVATE_KEY_ID": "",
            "TURNKEY_SOLANA_PUBLIC_KEY": "",
            "TURNKEY_PAPER_ACCOUNT_ID": "",
        }, clear=False):
            result = await turnkey_connection_status(force_refresh=True)
        self.assertEqual(result["status"], "not_configured")
        self.assertFalse(result["configured"])
        self.assertFalse(result["available"])
        self.assertFalse(result["signing_enabled"])
        self.assertFalse(result["live_execution_enabled"])
        self.assertIn("api_private_key", result["missing_fields"])

    async def test_account_binding_mismatch_fails_closed(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "public-placeholder",
            "TURNKEY_API_PRIVATE_KEY": "private-placeholder",
            "TURNKEY_ORGANIZATION_ID": "org-placeholder",
            "TURNKEY_PRIVATE_KEY_ID": "key-placeholder",
            "TURNKEY_SOLANA_PUBLIC_KEY": "11111111111111111111111111111111",
            "TURNKEY_PAPER_ACCOUNT_ID": "account-a",
            "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
        }, clear=False):
            result = await turnkey_connection_status(
                expected_account_id="account-b", force_refresh=True
            )
        self.assertEqual(result["status"], "account_binding_mismatch")
        self.assertFalse(result["available"])
        self.assertFalse(result["signing_enabled"])

    async def test_non_https_turnkey_endpoint_is_rejected(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "public-placeholder",
            "TURNKEY_API_PRIVATE_KEY": "private-placeholder",
            "TURNKEY_ORGANIZATION_ID": "org-placeholder",
            "TURNKEY_PRIVATE_KEY_ID": "key-placeholder",
            "TURNKEY_SOLANA_PUBLIC_KEY": "11111111111111111111111111111111",
            "TURNKEY_PAPER_ACCOUNT_ID": "account-placeholder",
            "TURNKEY_API_BASE_URL": "http://localhost:3000",
        }, clear=False):
            result = await turnkey_connection_status(expected_account_id="account-placeholder", force_refresh=True)
        self.assertEqual(result["status"], "invalid_configuration")
        self.assertFalse(result["available"])
        self.assertFalse(result["signing_enabled"])
        self.assertFalse(result["live_execution_enabled"])



    async def test_devnet_signing_is_disabled_without_explicit_approval(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
        }, clear=False):
            with self.assertRaisesRegex(RuntimeError, "devnet_signing_not_approved"):
                await sign_devnet_transaction("dHh4", expected_account_id="acct", expected_public_key="wallet")

    async def test_devnet_signing_rejects_mainnet_even_when_approved(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
        }, clear=False):
            with self.assertRaisesRegex(RuntimeError, "signing_cluster_must_be_devnet"):
                await sign_devnet_transaction("dHh4", expected_account_id="acct", expected_public_key="wallet")

    async def test_devnet_signing_rejects_wallet_binding_mismatch(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
            "TURNKEY_SOLANA_PUBLIC_KEY": "configured-wallet",
            "TURNKEY_PAPER_ACCOUNT_ID": "acct",
        }, clear=False):
            with self.assertRaisesRegex(RuntimeError, "turnkey_public_key_binding_mismatch"):
                await sign_devnet_transaction("dHh4", expected_account_id="acct", expected_public_key="other-wallet")

    async def test_devnet_signing_returns_signed_payload_without_broadcast(self):
        class FakeSigned:
            encoded_transaction = base64.b64encode(b"signed-transaction").decode()
            signature = "devnet-signature"
            is_complete = True

        class FakeSigner:
            pubkey = "wallet"
            async def is_available(self):
                return True
            async def sign_transaction(self, transaction):
                self.assert_transaction = transaction
                return FakeSigned()

        fake_signer = FakeSigner()
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
            "TURNKEY_API_PUBLIC_KEY": "api-public",
            "TURNKEY_API_PRIVATE_KEY": "api-private",
            "TURNKEY_ORGANIZATION_ID": "org",
            "TURNKEY_PRIVATE_KEY_ID": "key",
            "TURNKEY_SOLANA_PUBLIC_KEY": "wallet",
            "TURNKEY_PAPER_ACCOUNT_ID": "acct",
            "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
        }, clear=False):
            with patch("collector.turnkey_signer.turnkey_connection_status", new=AsyncMock(return_value={
                "available": True, "wallet_public_key": "wallet"
            })), patch("collector.turnkey_signer._decode_versioned_transaction", return_value="decoded-tx"), patch(
                "collector.turnkey_signer._create_turnkey_signer", return_value=fake_signer
            ):
                result = await sign_devnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="acct", expected_public_key="wallet",
                )
        self.assertEqual(result["signature"], "devnet-signature")
        self.assertTrue(result["is_complete"])
        self.assertFalse(result["broadcasted"])
        self.assertFalse(result["execution_enabled"])


    async def test_pump_devnet_uses_dedicated_account_binding_not_paper_wallet(self):
        class FakeSigned:
            encoded_transaction = base64.b64encode(b"signed-transaction").decode()
            signature = "devnet-signature"
            is_complete = True
        class FakeSigner:
            pubkey = "wallet"
            async def is_available(self):
                return True
            async def sign_transaction(self, transaction):
                return FakeSigned()
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
            "TURNKEY_API_PUBLIC_KEY": "api-public",
            "TURNKEY_API_PRIVATE_KEY": "api-private",
            "TURNKEY_ORGANIZATION_ID": "org",
            "TURNKEY_PRIVATE_KEY_ID": "key",
            "TURNKEY_SOLANA_PUBLIC_KEY": "wallet",
            "TURNKEY_PAPER_ACCOUNT_ID": "paper-account",
            "TURNKEY_DEVNET_PUMP_ACCOUNT_ID": "pump-devnet-account",
            "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
        }, clear=False):
            with patch("collector.turnkey_signer.turnkey_connection_status", new=AsyncMock(return_value={
                "available": True, "wallet_public_key": "wallet"
            })) as status, patch("collector.turnkey_signer._decode_versioned_transaction", return_value="decoded-tx"), patch(
                "collector.turnkey_signer._create_turnkey_signer", return_value=FakeSigner()
            ):
                result = await sign_devnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="pump-devnet-account",
                    expected_public_key="wallet",
                    account_binding="devnet_pump_account_id",
                )
        status.assert_awaited_once_with(
            expected_account_id="pump-devnet-account",
            force_refresh=True,
            account_binding="devnet_pump_account_id",
        )
        self.assertEqual(result["cluster"], "devnet")
        self.assertFalse(result["broadcasted"])

if __name__ == "__main__":
    unittest.main()
