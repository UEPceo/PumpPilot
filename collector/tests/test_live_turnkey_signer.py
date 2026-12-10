import base64
import os
import unittest
from unittest.mock import AsyncMock, patch

from collector.turnkey_signer import (
    _sign_validated_mainnet_transaction,
    reset_turnkey_status_cache_for_tests,
    sign_mainnet_jupiter_transaction,
    sign_mainnet_pump_transaction,
    turnkey_connection_status,
)


def _env(wallet="wallet", account="mainnet-account", cluster="mainnet-beta",
         signing="true", **extra):
    env = {
        "PUMPPILOT_LIVE_SIGNING_APPROVED": signing,
        "PUMPPILOT_EXECUTION_CLUSTER": cluster,
        "TURNKEY_API_PUBLIC_KEY": "api-public",
        "TURNKEY_API_PRIVATE_KEY": "api-private",
        "TURNKEY_PARENT_ORGANIZATION_ID": "parent-org",
        "TURNKEY_SUB_ORGANIZATION_ID": "suborg",
        "TURNKEY_PRIVATE_KEY_ID": "key",
        "TURNKEY_SOLANA_PUBLIC_KEY": wallet,
        "TURNKEY_PAPER_ACCOUNT_ID": "paper-acct",
        "TURNKEY_DEVNET_PUMP_ACCOUNT_ID": "devnet-acct",
        "TURNKEY_MAINNET_ACCOUNT_ID": account,
        "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
    }
    env.update(extra)
    return env


class FakeSigned:
    encoded_transaction = base64.b64encode(b"signed-transaction").decode()
    signature = "mainnet-signature"
    is_complete = True


class FakeSigner:
    pubkey = "wallet"

    async def is_available(self):
        return True

    async def sign_transaction(self, transaction):
        return FakeSigned()


class MainnetSignerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        reset_turnkey_status_cache_for_tests()

    async def test_signing_disabled_without_explicit_approval(self):
        with patch.dict(os.environ, _env(signing="false"), clear=False):
            with self.assertRaisesRegex(RuntimeError, "live_signing_not_approved"):
                await _sign_validated_mainnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="mainnet-account", expected_public_key="wallet",
                )

    async def test_signing_rejects_devnet_cluster_even_when_approved(self):
        with patch.dict(os.environ, _env(cluster="devnet"), clear=False):
            with self.assertRaisesRegex(RuntimeError, "signing_cluster_must_be_mainnet"):
                await _sign_validated_mainnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="mainnet-account", expected_public_key="wallet",
                )

    async def test_signing_rejects_mainnet_account_binding_mismatch(self):
        with patch.dict(os.environ, _env(), clear=False):
            with self.assertRaisesRegex(RuntimeError, "turnkey_account_binding_mismatch"):
                await _sign_validated_mainnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="other-account", expected_public_key="wallet",
                )

    async def test_signing_rejects_wallet_binding_mismatch(self):
        with patch.dict(os.environ, _env(), clear=False):
            with self.assertRaisesRegex(RuntimeError, "turnkey_public_key_binding_mismatch"):
                await _sign_validated_mainnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="mainnet-account", expected_public_key="other-wallet",
                )

    async def test_signing_returns_signed_payload_without_broadcast(self):
        fake_signer = FakeSigner()
        fake_signer.pubkey = "wallet"
        with patch.dict(os.environ, _env(), clear=False):
            with patch("collector.turnkey_signer.turnkey_connection_status",
                       new=AsyncMock(return_value={
                           "available": True, "wallet_public_key": "wallet",
                       })), patch("collector.turnkey_signer._decode_versioned_transaction",
                                  return_value="decoded-tx"), patch(
                "collector.turnkey_signer._create_turnkey_signer", return_value=fake_signer,
            ):
                result = await _sign_validated_mainnet_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="mainnet-account", expected_public_key="wallet",
                )
        self.assertEqual(result["cluster"], "mainnet-beta")
        self.assertEqual(result["signature"], "mainnet-signature")
        self.assertTrue(result["is_complete"])
        self.assertFalse(result["broadcasted"])
        self.assertFalse(result["execution_enabled"])

    async def test_connection_status_reports_mainnet_cluster_for_mainnet_binding(self):
        # Unconfigured (no SDK probe): the status is fail-closed but the
        # cluster label must follow the execution cluster env.
        with patch.dict(os.environ, {
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
            "TURNKEY_MAINNET_ACCOUNT_ID": "mainnet-account",
        }, clear=True):
            reset_turnkey_status_cache_for_tests()
            status = await turnkey_connection_status(
                expected_account_id="mainnet-account",
                account_binding="mainnet_account_id",
            )
        self.assertEqual(status["cluster"], "mainnet-beta")
        self.assertFalse(status["available"])
        self.assertFalse(status["signing_enabled"])
        self.assertFalse(status["live_execution_enabled"])

    async def test_jupiter_signing_requires_the_program_allowlist(self):
        with patch.dict(os.environ, _env(), clear=False):
            with self.assertRaisesRegex(RuntimeError, "jupiter_program_allowlist_missing"):
                await sign_mainnet_jupiter_transaction(
                    base64.b64encode(b"unsigned-transaction").decode(),
                    expected_account_id="mainnet-account", expected_public_key="wallet",
                )

    async def test_pump_signing_rejects_an_undecodable_transaction(self):
        with patch.dict(os.environ, _env(), clear=False):
            with self.assertRaisesRegex(RuntimeError, "pump_unsigned_transaction_decode_failed"):
                await sign_mainnet_pump_transaction(
                    "not-base64!!!",
                    expected_account_id="mainnet-account", expected_public_key="wallet",
                    expected_mint="M" * 44, expected_quote_mint="S" * 44,
                    expected_curve_or_pool="C" * 44, expected_amount=1000,
                    expected_limit_amount=900, venue="pump", leg="buy",
                )


if __name__ == "__main__":
    unittest.main()
