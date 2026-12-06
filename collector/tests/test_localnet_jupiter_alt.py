import base64
import hashlib
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from collector.localnet_jupiter_alt import _verify_local_alt_payload
from collector.live_jupiter_alt_resolver import ALT_PROGRAM_ID
from collector.local_validator_paper import LocalValidatorError


class LocalnetJupiterAltAttestationTests(unittest.TestCase):
    def setUp(self):
        self.table_key = "Table1111111111111111111111111111111111111"
        self.addresses = [
            "Address1111111111111111111111111111111111111",
            "Address2222222222222222222222222222222222222",
        ]
        self.raw = b"serialized-address-lookup-table"
        self.digest = hashlib.sha256(self.raw).hexdigest()
        self.account = {
            "owner": ALT_PROGRAM_ID,
            "data": [base64.b64encode(self.raw).decode("ascii"), "base64"],
        }

    def test_accepts_exact_owner_bytes_and_decoded_address_order(self):
        decoded = SimpleNamespace(addresses=self.addresses)
        with patch("collector.localnet_jupiter_alt.AddressLookupTable.deserialize", return_value=decoded):
            result = _verify_local_alt_payload(
                table_key=self.table_key, account_value=self.account,
                expected_sha256=self.digest, expected_addresses=self.addresses,
            )
        self.assertEqual(result["table"], self.table_key)
        self.assertEqual(result["account_sha256"], self.digest)
        self.assertTrue(result["localnet_bytes_match"])

    def test_rejects_wrong_owner(self):
        account = {**self.account, "owner": "NotTheALTProgram"}
        with self.assertRaisesRegex(LocalValidatorError, "owner_mismatch"):
            _verify_local_alt_payload(
                table_key=self.table_key, account_value=account,
                expected_sha256=self.digest, expected_addresses=self.addresses,
            )

    def test_rejects_byte_mismatch_even_when_addresses_could_look_valid(self):
        with self.assertRaisesRegex(LocalValidatorError, "bytes_do_not_match"):
            _verify_local_alt_payload(
                table_key=self.table_key, account_value=self.account,
                expected_sha256="0" * 64, expected_addresses=self.addresses,
            )

    def test_rejects_decoded_address_order_or_content_mismatch(self):
        decoded = SimpleNamespace(addresses=list(reversed(self.addresses)))
        with patch("collector.localnet_jupiter_alt.AddressLookupTable.deserialize", return_value=decoded):
            with self.assertRaisesRegex(LocalValidatorError, "addresses_do_not_match"):
                _verify_local_alt_payload(
                    table_key=self.table_key, account_value=self.account,
                    expected_sha256=self.digest, expected_addresses=self.addresses,
                )

    def test_rejects_non_base64_account_data(self):
        account = {"owner": ALT_PROGRAM_ID, "data": ["%%%not-base64%%%", "base64"]}
        with self.assertRaisesRegex(LocalValidatorError, "base64_invalid"):
            _verify_local_alt_payload(
                table_key=self.table_key, account_value=account,
                expected_sha256=self.digest, expected_addresses=self.addresses,
            )


if __name__ == "__main__":
    unittest.main()
