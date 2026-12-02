import os
import unittest
from unittest.mock import patch

from collector.turnkey_signer import (
    reset_turnkey_status_cache_for_tests,
    turnkey_connection_status,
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


if __name__ == "__main__":
    unittest.main()
