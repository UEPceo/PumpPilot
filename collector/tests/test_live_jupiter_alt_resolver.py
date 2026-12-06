import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from solders.pubkey import Pubkey

from collector.live_jupiter_alt_resolver import (
    ALT_PROGRAM_ID, LookupTableResolutionError, resolve_jupiter_lookup_tables,
)


class LookupTableResolverTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.env = patch.dict("os.environ", {
            "SOLANA_PROVIDER_A_HTTP": "https://rpc-a.example",
            "SOLANA_PROVIDER_A_BEARER_TOKEN": "a-token",
            "SOLANA_PROVIDER_B_HTTP": "https://rpc-b.example",
            "SOLANA_PROVIDER_B_BEARER_TOKEN": "b-token",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.table_key = Pubkey.new_unique()
        self.lookup = SimpleNamespace(
            account_key=self.table_key,
            writable_indexes=bytes([0]),
            readonly_indexes=bytes([1]),
        )

    async def test_resolves_exact_table_only_after_dual_provider_byte_and_slot_agreement(self):
        account_a = {"slot": 100, "owner": ALT_PROGRAM_ID, "data": b"identical-alt-bytes"}
        account_b = {"slot": 101, "owner": ALT_PROGRAM_ID, "data": b"identical-alt-bytes"}
        addresses = [str(Pubkey.new_unique()), str(Pubkey.new_unique())]
        with patch(
            "collector.live_jupiter_alt_resolver._fetch_lookup_table_account",
            new=AsyncMock(side_effect=[account_a, account_b]),
        ), patch(
            "collector.live_jupiter_alt_resolver._decode_active_lookup_table",
            return_value=addresses,
        ):
            resolved, evidence = await resolve_jupiter_lookup_tables(object(), [self.lookup])
        self.assertEqual(resolved[str(self.table_key)], addresses)
        self.assertEqual(evidence[0]["slot_delta"], 1)
        self.assertTrue(evidence[0]["dual_provider_agreement"])

    async def test_rejects_different_lookup_table_bytes(self):
        account_a = {"slot": 100, "owner": ALT_PROGRAM_ID, "data": b"table-a"}
        account_b = {"slot": 100, "owner": ALT_PROGRAM_ID, "data": b"table-b"}
        with patch(
            "collector.live_jupiter_alt_resolver._fetch_lookup_table_account",
            new=AsyncMock(side_effect=[account_a, account_b]),
        ):
            with self.assertRaisesRegex(
                LookupTableResolutionError, "lookup_table_provider_account_conflict"
            ):
                await resolve_jupiter_lookup_tables(object(), [self.lookup])

    async def test_rejects_provider_slot_disagreement(self):
        account_a = {"slot": 100, "owner": ALT_PROGRAM_ID, "data": b"same"}
        account_b = {"slot": 104, "owner": ALT_PROGRAM_ID, "data": b"same"}
        with patch(
            "collector.live_jupiter_alt_resolver._fetch_lookup_table_account",
            new=AsyncMock(side_effect=[account_a, account_b]),
        ):
            with self.assertRaisesRegex(
                LookupTableResolutionError, "lookup_table_provider_slot_disagreement"
            ):
                await resolve_jupiter_lookup_tables(object(), [self.lookup])

    async def test_rejects_lookup_index_outside_resolved_table(self):
        account_a = {"slot": 100, "owner": ALT_PROGRAM_ID, "data": b"same"}
        account_b = {"slot": 101, "owner": ALT_PROGRAM_ID, "data": b"same"}
        with patch(
            "collector.live_jupiter_alt_resolver._fetch_lookup_table_account",
            new=AsyncMock(side_effect=[account_a, account_b]),
        ), patch(
            "collector.live_jupiter_alt_resolver._decode_active_lookup_table",
            return_value=[str(Pubkey.new_unique())],
        ):
            with self.assertRaisesRegex(
                LookupTableResolutionError, "lookup_table_requested_index_out_of_bounds"
            ):
                await resolve_jupiter_lookup_tables(object(), [self.lookup])

    async def test_no_lookup_tables_requires_no_rpc_reads(self):
        with patch(
            "collector.live_jupiter_alt_resolver._fetch_lookup_table_account",
            new=AsyncMock(),
        ) as fetch:
            resolved, evidence = await resolve_jupiter_lookup_tables(object(), [])
        self.assertEqual(resolved, {})
        self.assertEqual(evidence, [])
        fetch.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
