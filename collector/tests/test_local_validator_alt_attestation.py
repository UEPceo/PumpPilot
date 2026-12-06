import base64
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.local_validator_paper import (
    LocalValidatorError, _attest_transaction_lookup_tables,
)


class EnforcedAltAttestationTests(unittest.IsolatedAsyncioTestCase):
    async def test_legacy_or_static_transaction_needs_no_alt_rpc(self):
        message = SimpleNamespace(address_table_lookups=[])
        fake_tx = SimpleNamespace(message=message)
        with patch("solders.transaction.VersionedTransaction.from_bytes", return_value=fake_tx):
            result = await _attest_transaction_lookup_tables(
                encoded_transaction=base64.b64encode(b"tx").decode(),
                expected_signer="Signer111111111111111111111111111111111",
                rpc_url="http://127.0.0.1:8899", supplied=None,
            )
        self.assertEqual(result, {})

    async def test_v0_transaction_uses_only_dual_rpc_and_local_byte_attested_mapping(self):
        message = SimpleNamespace(address_table_lookups=[object()])
        fake_tx = SimpleNamespace(message=message)
        verified = {"Table1111111111111111111111111111111111111": [
            "Address1111111111111111111111111111111111111"
        ]}
        attestor = AsyncMock(return_value=(verified, [{"localnet_bytes_match": True}]))
        with patch("solders.transaction.VersionedTransaction.from_bytes", return_value=fake_tx), \
             patch("collector.localnet_jupiter_alt.resolve_and_attest_localnet_jupiter_alts", attestor):
            result = await _attest_transaction_lookup_tables(
                encoded_transaction=base64.b64encode(b"tx").decode(),
                expected_signer="Signer111111111111111111111111111111111",
                rpc_url="http://127.0.0.1:8899", supplied=None,
            )
        self.assertEqual(result, verified)
        attestor.assert_awaited_once()

    async def test_rejects_caller_mapping_that_differs_from_attested_state(self):
        message = SimpleNamespace(address_table_lookups=[object()])
        fake_tx = SimpleNamespace(message=message)
        verified = {"Table1111111111111111111111111111111111111": [
            "Address1111111111111111111111111111111111111"
        ]}
        with patch("solders.transaction.VersionedTransaction.from_bytes", return_value=fake_tx), \
             patch("collector.localnet_jupiter_alt.resolve_and_attest_localnet_jupiter_alts",
                   new=AsyncMock(return_value=(verified, []))):
            with self.assertRaisesRegex(LocalValidatorError, "differs_from_attested_state"):
                await _attest_transaction_lookup_tables(
                    encoded_transaction=base64.b64encode(b"tx").decode(),
                    expected_signer="Signer111111111111111111111111111111111",
                    rpc_url="http://127.0.0.1:8899",
                    supplied={"Table1111111111111111111111111111111111111": ["WrongAddress11111111111111111111111111111111111"]},
                )

    async def test_rejects_supplied_mapping_when_transaction_has_no_alt(self):
        message = SimpleNamespace(address_table_lookups=[])
        fake_tx = SimpleNamespace(message=message)
        with patch("solders.transaction.VersionedTransaction.from_bytes", return_value=fake_tx):
            with self.assertRaisesRegex(LocalValidatorError, "unexpected_address_lookup"):
                await _attest_transaction_lookup_tables(
                    encoded_transaction=base64.b64encode(b"tx").decode(),
                    expected_signer="Signer111111111111111111111111111111111",
                    rpc_url="http://127.0.0.1:8899",
                    supplied={"Table1111111111111111111111111111111111111": []},
                )


if __name__ == "__main__":
    unittest.main()
