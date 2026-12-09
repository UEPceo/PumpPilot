import base64
import os
import unittest
from unittest.mock import AsyncMock, patch

from solders.hash import Hash
from solders.instruction import Instruction
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.turnkey_signer import (
    describe_turnkey_credential_exposure,
    reset_turnkey_status_cache_for_tests,
    turnkey_connection_status,
    sign_devnet_transaction,
    _sign_validated_devnet_transaction,
    validate_devnet_memo_transaction,
)


MEMO_PROGRAM_ID = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr"
MEMO_PAYLOAD = b"PumpPilot Devnet Turnkey signer smoke test"


def _unsigned_memo(wallet: Pubkey | None = None, payload: bytes = MEMO_PAYLOAD) -> tuple[str, str]:
    wallet = wallet or Pubkey.new_unique()
    instruction = Instruction(Pubkey.from_string(MEMO_PROGRAM_ID), payload, [])
    message = MessageV0.try_compile(wallet, [instruction], [], Hash.default())
    transaction = VersionedTransaction.populate(message, [Signature.default()])
    return base64.b64encode(bytes(transaction)).decode("ascii"), str(wallet)


class TurnkeyPreflightTests(unittest.IsolatedAsyncioTestCase):
    def test_suborganization_policy_templates_are_explicit_deny_rules(self):
        import json
        from pathlib import Path

        root = Path(__file__).resolve().parents[2]
        signing = json.loads((root / "deployment/turnkey/policies/deny_all_signing.json").read_text())
        exports = json.loads((root / "deployment/turnkey/policies/deny_all_exports.json").read_text())
        self.assertEqual(signing["effect"], "EFFECT_DENY")
        self.assertEqual(signing["condition"], "activity.action == 'SIGN'")
        self.assertEqual(exports["effect"], "EFFECT_DENY")
        self.assertEqual(exports["condition"], "activity.action == 'EXPORT'")

    async def asyncSetUp(self):
        reset_turnkey_status_cache_for_tests()

    async def test_unconfigured_status_is_fail_closed_and_redacted(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "",
            "TURNKEY_API_PRIVATE_KEY": "",
            "TURNKEY_PARENT_ORGANIZATION_ID": "",
            "TURNKEY_SUB_ORGANIZATION_ID": "",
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
            "TURNKEY_PARENT_ORGANIZATION_ID": "parent-org-placeholder",
            "TURNKEY_SUB_ORGANIZATION_ID": "suborg-placeholder",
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

    async def test_parent_organization_cannot_be_used_as_signing_organization(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "public-placeholder",
            "TURNKEY_API_PRIVATE_KEY": "private-placeholder",
            "TURNKEY_PARENT_ORGANIZATION_ID": "same-org",
            "TURNKEY_SUB_ORGANIZATION_ID": "same-org",
            "TURNKEY_PRIVATE_KEY_ID": "key-placeholder",
            "TURNKEY_SOLANA_PUBLIC_KEY": "11111111111111111111111111111111",
            "TURNKEY_PAPER_ACCOUNT_ID": "account-placeholder",
            "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
        }, clear=False):
            result = await turnkey_connection_status(
                expected_account_id="account-placeholder", force_refresh=True
            )
        self.assertEqual(result["status"], "parent_organization_cannot_sign")
        self.assertFalse(result["available"])
        self.assertFalse(result["signing_enabled"])

    async def test_non_https_turnkey_endpoint_is_rejected(self):
        with patch.dict(os.environ, {
            "TURNKEY_API_PUBLIC_KEY": "public-placeholder",
            "TURNKEY_API_PRIVATE_KEY": "private-placeholder",
            "TURNKEY_PARENT_ORGANIZATION_ID": "parent-org-placeholder",
            "TURNKEY_SUB_ORGANIZATION_ID": "suborg-placeholder",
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


    async def test_generic_signer_rejects_unallowlisted_transaction_kind(self):
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
            "TURNKEY_SOLANA_PUBLIC_KEY": "11111111111111111111111111111111",
            "TURNKEY_PAPER_ACCOUNT_ID": "paper-acct",
            "TURNKEY_DEVNET_PUMP_ACCOUNT_ID": "acct",
        }, clear=False):
            with self.assertRaisesRegex(
                RuntimeError, "generic_signer_transaction_kind_not_allowlisted"
            ):
                await sign_devnet_transaction(
                    "dHh4", expected_account_id="acct",
                    expected_public_key="11111111111111111111111111111111",
                )

    def test_memo_guard_accepts_only_fixed_program_and_payload(self):
        encoded, wallet = _unsigned_memo()
        result = validate_devnet_memo_transaction(encoded, expected_wallet=wallet)
        self.assertEqual(result["kind"], "memo_smoke")
        self.assertFalse(result["value_transfer"])

    def test_memo_guard_rejects_wrong_wallet_and_payload(self):
        encoded, wallet = _unsigned_memo()
        with self.assertRaisesRegex(RuntimeError, "devnet_memo_account_allowlist_mismatch"):
            validate_devnet_memo_transaction(encoded, expected_wallet=str(Pubkey.new_unique()))
        altered, _ = _unsigned_memo(wallet=Pubkey.from_string(wallet), payload=b"unexpected instruction")
        with self.assertRaisesRegex(RuntimeError, "devnet_memo_payload_mismatch"):
            validate_devnet_memo_transaction(altered, expected_wallet=wallet)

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
        unsigned_b64, wallet = _unsigned_memo()
        fake_signer.pubkey = wallet
        with patch.dict(os.environ, {
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "true",
            "PUMPPILOT_EXECUTION_CLUSTER": "devnet",
            "TURNKEY_API_PUBLIC_KEY": "api-public",
            "TURNKEY_API_PRIVATE_KEY": "api-private",
            "TURNKEY_PARENT_ORGANIZATION_ID": "parent-org",
            "TURNKEY_SUB_ORGANIZATION_ID": "suborg",
            "TURNKEY_PRIVATE_KEY_ID": "key",
            "TURNKEY_SOLANA_PUBLIC_KEY": wallet,
            "TURNKEY_PAPER_ACCOUNT_ID": "paper-acct",
            "TURNKEY_DEVNET_PUMP_ACCOUNT_ID": "acct",
            "TURNKEY_API_BASE_URL": "https://api.turnkey.com",
        }, clear=False):
            with patch("collector.turnkey_signer.turnkey_connection_status", new=AsyncMock(return_value={
                "available": True, "wallet_public_key": wallet
            })), patch("collector.turnkey_signer._decode_versioned_transaction", return_value="decoded-tx"), patch(
                "collector.turnkey_signer._create_turnkey_signer", return_value=fake_signer
            ):
                result = await sign_devnet_transaction(
                    unsigned_b64, expected_account_id="acct",
                    expected_public_key=wallet, transaction_kind="memo_smoke",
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
            "TURNKEY_PARENT_ORGANIZATION_ID": "parent-org",
            "TURNKEY_SUB_ORGANIZATION_ID": "suborg",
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
                result = await _sign_validated_devnet_transaction(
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


class TurnkeyCredentialExposureTests(unittest.TestCase):
    """Audit §6 F5: flag a Turnkey private key loaded without a signing path."""

    def _env(self, **overrides):
        base = {
            "TURNKEY_API_PUBLIC_KEY": "",
            "TURNKEY_API_PRIVATE_KEY": "",
            "PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED": "false",
            "PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED": "false",
            "PUMPPILOT_DEVNET_SIGNING_APPROVED": "false",
            "PUMPPILOT_EXECUTION_CLUSTER": "paper",
        }
        base.update(overrides)
        return base

    def test_unused_private_key_is_flagged_when_no_signing_path_is_enabled(self):
        with patch.dict(os.environ, self._env(TURNKEY_API_PRIVATE_KEY="k" * 32)):
            exposure = describe_turnkey_credential_exposure()
        self.assertTrue(exposure["private_key_configured"])
        self.assertFalse(exposure["signing_possible"])
        self.assertTrue(exposure["unused_signing_credential"])

    def test_enabled_devnet_signing_path_is_not_flagged(self):
        with patch.dict(os.environ, self._env(
            TURNKEY_API_PRIVATE_KEY="k" * 32,
            PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED="true",
            PUMPPILOT_DEVNET_SIGNING_APPROVED="true",
            PUMPPILOT_EXECUTION_CLUSTER="devnet",
        )):
            exposure = describe_turnkey_credential_exposure()
        self.assertTrue(exposure["signing_possible"])
        self.assertFalse(exposure["unused_signing_credential"])

    def test_no_private_key_is_not_an_exposure(self):
        with patch.dict(os.environ, self._env()):
            exposure = describe_turnkey_credential_exposure()
        self.assertFalse(exposure["private_key_configured"])
        self.assertFalse(exposure["unused_signing_credential"])

    def test_exposure_report_never_contains_secret_values(self):
        with patch.dict(os.environ, self._env(TURNKEY_API_PRIVATE_KEY="k" * 32)):
            exposure = describe_turnkey_credential_exposure()
        for value in exposure.values():
            self.assertNotEqual(value, "k" * 32)
            self.assertIsInstance(value, (bool, str))


if __name__ == "__main__":
    unittest.main()
