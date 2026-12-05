from __future__ import annotations

import unittest

from solders.pubkey import Pubkey

from collector.pump_account_decoders import (
    AccountDecodeError, PUMPSWAP_PROGRAM_ID, TOKEN_PROGRAM_ID,
    PUMPSWAP_POOL_DISC, decode_pumpswap_pool, decode_pumpswap_vault,
)


class PumpSwapPoolDecoderTests(unittest.TestCase):
    def _pool_fixture(self):
        creator = Pubkey.new_unique()
        base = Pubkey.new_unique()
        quote = Pubkey.from_string("So11111111111111111111111111111111111111112")
        lp = Pubkey.new_unique()
        base_vault = Pubkey.new_unique()
        quote_vault = Pubkey.new_unique()
        pool, bump = Pubkey.find_program_address(
            [b"pool", (0).to_bytes(2, "little"), bytes(creator),
             bytes(base), bytes(quote)], Pubkey.from_string(PUMPSWAP_PROGRAM_ID),
        )
        fields = (
            bytes((bump,)) + (0).to_bytes(2, "little") + bytes(creator) + bytes(base)
            + bytes(quote) + bytes(lp) + bytes(base_vault) + bytes(quote_vault)
            + (1_000_000).to_bytes(8, "little") + bytes(creator)
            + bytes((0, 0)) + (0).to_bytes(16, "little", signed=True)
            + (0).to_bytes(8, "little") + bytes((0, 0))
            + (0).to_bytes(8, "little") + (0).to_bytes(8, "little")
        )
        return pool, base, quote, fields

    def test_decodes_current_pool_layout_and_checks_pda(self):
        pool, base, quote, fields = self._pool_fixture()
        decoded = decode_pumpswap_pool(
            PUMPSWAP_POOL_DISC + fields, actual_owner=PUMPSWAP_PROGRAM_ID,
            address=str(pool), expected_base_mint=str(base), expected_quote_mint=str(quote),
        )
        self.assertEqual(decoded.index, 0)
        self.assertEqual(decoded.base_mint, str(base))
        self.assertEqual(decoded.quote_mint, str(quote))

    def test_decodes_negative_signed_virtual_quote_reserves(self):
        pool, base, quote, fields = self._pool_fixture()
        fields = fields[:237] + (-12345).to_bytes(16, "little", signed=True) + fields[253:]
        decoded = decode_pumpswap_pool(
            PUMPSWAP_POOL_DISC + fields, actual_owner=PUMPSWAP_PROGRAM_ID,
            address=str(pool), expected_base_mint=str(base), expected_quote_mint=str(quote),
        )
        self.assertEqual(decoded.virtual_quote_reserves, -12345)

    def test_rejects_wrong_pda_and_layout_length(self):
        pool, base, quote, fields = self._pool_fixture()
        with self.assertRaisesRegex(AccountDecodeError, "pda_mismatch"):
            decode_pumpswap_pool(
                PUMPSWAP_POOL_DISC + fields, actual_owner=PUMPSWAP_PROGRAM_ID,
                address=str(Pubkey.new_unique()),
            )
        with self.assertRaisesRegex(AccountDecodeError, "layout_length"):
            decode_pumpswap_pool(
                PUMPSWAP_POOL_DISC + fields + b"\x00", actual_owner=PUMPSWAP_PROGRAM_ID,
                address=str(pool),
            )

    def test_accepts_observed_zero_filled_allocation_padding_without_decoding_it(self):
        pool, base, quote, fields = self._pool_fixture()
        decoded = decode_pumpswap_pool(
            PUMPSWAP_POOL_DISC + fields + bytes(14),
            actual_owner=PUMPSWAP_PROGRAM_ID, address=str(pool),
            expected_base_mint=str(base), expected_quote_mint=str(quote),
        )
        self.assertEqual(decoded.index, 0)

    def test_rejects_nonzero_unknown_pool_extension(self):
        pool, base, quote, fields = self._pool_fixture()
        with self.assertRaisesRegex(AccountDecodeError, "unknown_nonzero_extension"):
            decode_pumpswap_pool(
                PUMPSWAP_POOL_DISC + fields + bytes(13) + b"\\x01",
                actual_owner=PUMPSWAP_PROGRAM_ID, address=str(pool),
                expected_base_mint=str(base), expected_quote_mint=str(quote),
            )

    def test_vault_requires_exact_mint_and_pool_authority(self):
        mint, pool = Pubkey.new_unique(), Pubkey.new_unique()
        raw = (bytes(mint) + bytes(pool) + (1234).to_bytes(8, "little")
               + bytes(36) + bytes((1,)) + bytes(12) + bytes(8) + bytes(36))
        decoded = decode_pumpswap_vault(
            raw, actual_owner=TOKEN_PROGRAM_ID,
            expected_mint=str(mint), expected_authority=str(pool),
        )
        self.assertEqual(decoded.amount_raw, 1234)
        with self.assertRaisesRegex(AccountDecodeError, "binding_mismatch"):
            decode_pumpswap_vault(
                raw, actual_owner=TOKEN_PROGRAM_ID,
                expected_mint=str(Pubkey.new_unique()), expected_authority=str(pool),
            )


if __name__ == "__main__":
    unittest.main()
