import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_ata_rent import (
    AtaRentEvidenceError,
    account_extensions_for_data_len,
    clear_rent_cache,
    fetch_dual_rpc_ata_rent_reserve,
    fetch_dual_rpc_rent_reserve_for_size,
    token_account_data_len_for_mint,
)
from collector.pump_account_decoders import TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID


def legacy_mint():
    raw = bytearray(82)
    raw[44] = 6
    raw[45] = 1
    return bytes(raw)


def mint_with_extensions(*extensions):
    raw = bytearray(166)
    raw[44] = 6
    raw[45] = 1
    raw[165] = 1
    for extension_type, payload in extensions:
        raw.extend(extension_type.to_bytes(2, "little"))
        raw.extend(len(payload).to_bytes(2, "little"))
        raw.extend(payload)
    return bytes(raw)


class PumpAtaRentSizingTests(unittest.TestCase):
    def test_spl_mint_uses_legacy_token_account_size(self):
        self.assertEqual(
            token_account_data_len_for_mint(TOKEN_PROGRAM_ID, legacy_mint()),
            (165, ()),
        )

    def test_token2022_without_mint_extensions_still_adds_immutable_owner(self):
        self.assertEqual(
            token_account_data_len_for_mint(
                TOKEN_2022_PROGRAM_ID, mint_with_extensions()),
            (170, (7,)),
        )

    def test_transfer_fee_mint_accounts_for_transfer_fee_amount_extension(self):
        size, extensions = token_account_data_len_for_mint(
            TOKEN_2022_PROGRAM_ID,
            mint_with_extensions((1, bytes(108))),
        )
        self.assertEqual(size, 182)
        self.assertEqual(extensions, (2, 7))

    def test_non_transferable_and_transfer_hook_account_extensions_are_sized(self):
        size, extensions = token_account_data_len_for_mint(
            TOKEN_2022_PROGRAM_ID,
            mint_with_extensions((9, b""), (14, bytes(64))),
        )
        self.assertEqual(size, 179)
        self.assertEqual(extensions, (7, 13, 15))

    def test_metadata_pointer_mint_keeps_exact_size(self):
        # Canonical ExtensionType numbering (token2022_extensions.py):
        # MetadataPointer is 18, TokenMetadata 19; neither adds ATA
        # storage, so exactness must survive them.
        size, extensions = token_account_data_len_for_mint(
            TOKEN_2022_PROGRAM_ID,
            mint_with_extensions((18, bytes(64)), (1, bytes(108))),
        )
        self.assertEqual(size, 182)
        self.assertEqual(extensions, (2, 7))

    def test_unknown_token2022_extension_fails_closed(self):
        with self.assertRaisesRegex(AtaRentEvidenceError, "unrecognized"):
            token_account_data_len_for_mint(
                TOKEN_2022_PROGRAM_ID,
                mint_with_extensions((99, bytes(8))),
            )

    def test_malformed_tlv_fails_closed(self):
        raw = bytearray(mint_with_extensions((1, bytes(108),)))
        raw[168:170] = (109).to_bytes(2, "little")
        with self.assertRaises(AtaRentEvidenceError):
            token_account_data_len_for_mint(TOKEN_2022_PROGRAM_ID, bytes(raw))

    def test_data_len_inversion_round_trips_supported_sizes(self):
        for size, extensions in (
            (165, ()), (170, (7,)), (182, (2, 7)), (174, (7, 13)),
            (175, (7, 15)), (179, (7, 13, 15)), (186, (2, 7, 13)),
            (187, (2, 7, 15)), (191, (2, 7, 13, 15)),
        ):
            program = TOKEN_PROGRAM_ID if size == 165 else TOKEN_2022_PROGRAM_ID
            self.assertEqual(
                account_extensions_for_data_len(program, size), extensions)

    def test_data_len_inversion_rejects_unmatched_size(self):
        with self.assertRaisesRegex(AtaRentEvidenceError, "unmatched"):
            account_extensions_for_data_len(TOKEN_2022_PROGRAM_ID, 171)


class DualRpcAtaRentTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        clear_rent_cache()

    async def test_dual_provider_rent_is_returned_as_missing_ata_reserve(self):
        with patch(
            "collector.pump_ata_rent._post_rpc_json",
            new=AsyncMock(return_value={"result": 2_100_000}),
        ) as rpc:
            evidence = await fetch_dual_rpc_ata_rent_reserve(
                object(),
                mint_owner=TOKEN_2022_PROGRAM_ID,
                mint_data=mint_with_extensions((1, bytes(108))),
                rpc_a="https://rpc-a.example",
                rpc_b="https://rpc-b.example",
            )
        self.assertEqual(evidence["rent_reserve_lamports"], 2_100_000)
        self.assertEqual(evidence["account_data_len"], 182)
        self.assertEqual(evidence["ata_existence"], "unknown_assume_missing")
        self.assertIsNone(evidence["actual_deposit_lamports"])
        self.assertIsNone(evidence["recoverable_rent_lamports"])
        self.assertEqual(evidence["cache_state"], "refreshed")
        self.assertEqual(rpc.await_count, 2)

    async def test_second_fetch_for_same_size_is_a_cache_hit(self):
        with patch(
            "collector.pump_ata_rent._post_rpc_json",
            new=AsyncMock(return_value={"result": 2_100_000}),
        ) as rpc:
            first = await fetch_dual_rpc_ata_rent_reserve(
                object(),
                mint_owner=TOKEN_2022_PROGRAM_ID,
                mint_data=mint_with_extensions((1, bytes(108))),
                rpc_a="https://rpc-a.example",
                rpc_b="https://rpc-b.example",
            )
            second = await fetch_dual_rpc_rent_reserve_for_size(
                object(),
                token_program=TOKEN_2022_PROGRAM_ID,
                data_len=182,
                rpc_a="https://rpc-a.example",
                rpc_b="https://rpc-b.example",
            )
        self.assertEqual(first["rent_reserve_lamports"], 2_100_000)
        self.assertEqual(second["rent_reserve_lamports"], 2_100_000)
        self.assertEqual(second["account_extensions"], [2, 7])
        self.assertEqual(second["cache_state"], "hit")
        # Two providers queried once for the size, not once per fetch.
        self.assertEqual(rpc.await_count, 2)

    async def test_provider_rent_disagreement_is_rejected(self):
        with patch(
            "collector.pump_ata_rent._post_rpc_json",
            new=AsyncMock(side_effect=[
                {"result": 2_100_000}, {"result": 2_039_280},
            ]),
        ):
            with self.assertRaisesRegex(
                    AtaRentEvidenceError, "provider_value_conflict"):
                await fetch_dual_rpc_ata_rent_reserve(
                    object(),
                    mint_owner=TOKEN_PROGRAM_ID,
                    mint_data=legacy_mint(),
                    rpc_a="https://rpc-a.example",
                    rpc_b="https://rpc-b.example",
                )

    async def test_failed_refresh_does_not_poison_the_cache(self):
        with patch(
            "collector.pump_ata_rent._post_rpc_json",
            new=AsyncMock(side_effect=[
                {"result": 2_100_000}, {"result": 2_039_280},
                {"result": 2_100_000}, {"result": 2_100_000},
            ]),
        ) as rpc:
            with self.assertRaises(AtaRentEvidenceError):
                await fetch_dual_rpc_rent_reserve_for_size(
                    object(), token_program=TOKEN_2022_PROGRAM_ID,
                    data_len=182,
                    rpc_a="https://rpc-a.example",
                    rpc_b="https://rpc-b.example",
                )
            evidence = await fetch_dual_rpc_rent_reserve_for_size(
                object(), token_program=TOKEN_2022_PROGRAM_ID,
                data_len=182,
                rpc_a="https://rpc-a.example",
                rpc_b="https://rpc-b.example",
            )
        self.assertEqual(evidence["rent_reserve_lamports"], 2_100_000)
        self.assertEqual(rpc.await_count, 4)


if __name__ == "__main__":
    unittest.main()
