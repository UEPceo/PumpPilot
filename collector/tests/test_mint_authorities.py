import unittest

from collector.mint_authorities import (
    MintAccountError, TOKEN_PROGRAM, TOKEN_2022_PROGRAM, parse_mint_account,
)


class MintAuthorityParserTests(unittest.TestCase):
    def mint_bytes(self, mint_tag=0, freeze_tag=0, size=82):
        data = bytearray(size)
        data[0:4] = mint_tag.to_bytes(4, "little")
        data[36:44] = (123456).to_bytes(8, "little")
        data[44] = 9
        data[45] = 1
        data[46:50] = freeze_tag.to_bytes(4, "little")
        return bytes(data)

    def test_parses_spl_mint_base_layout(self):
        result = parse_mint_account(TOKEN_PROGRAM, self.mint_bytes())
        self.assertIsNone(result.mint_authority)
        self.assertIsNone(result.freeze_authority)
        self.assertEqual(result.supply_raw, 123456)
        self.assertEqual(result.decimals, 9)
        self.assertTrue(result.initialized)

    def test_accepts_token_2022_base_layout_and_marks_extensions(self):
        result = parse_mint_account(TOKEN_2022_PROGRAM, self.mint_bytes(size=100))
        self.assertEqual(result.owner_program, TOKEN_2022_PROGRAM)

    def test_decodes_active_authority_pubkey_as_base58(self):
        data = bytearray(self.mint_bytes(mint_tag=1))
        data[4:36] = bytes([1]) * 32
        result = parse_mint_account(TOKEN_PROGRAM, bytes(data))
        self.assertIsNotNone(result.mint_authority)
        self.assertTrue(32 <= len(result.mint_authority) <= 44)

    def test_rejects_unknown_owner(self):
        with self.assertRaisesRegex(MintAccountError, "unsupported_token_program_owner"):
            parse_mint_account("not-a-token-program", self.mint_bytes())

    def test_rejects_short_data_and_invalid_coption(self):
        with self.assertRaisesRegex(MintAccountError, "mint_account_too_short"):
            parse_mint_account(TOKEN_PROGRAM, b"\0" * 81)
        data = bytearray(self.mint_bytes())
        data[0:4] = (2).to_bytes(4, "little")
        with self.assertRaisesRegex(MintAccountError, "invalid_coption_tag"):
            parse_mint_account(TOKEN_PROGRAM, bytes(data))


if __name__ == "__main__":
    unittest.main()
