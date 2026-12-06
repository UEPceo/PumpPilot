import base64
import unittest

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.devnet_orca_signer_guard import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    MEMO_PROGRAM_ID,
    ORCA_PROGRAM_ID,
    SYSTEM_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    SWAP_V2_DISCRIMINATOR,
    parse_swap_v2_data,
    validate_orca_swap_v2_transaction,
)


WSOL = "So11111111111111111111111111111111111111112"


def _ata(owner: Pubkey, mint: Pubkey) -> Pubkey:
    ata, _ = Pubkey.find_program_address(
        [bytes(owner), bytes(Pubkey.from_string(TOKEN_PROGRAM_ID)), bytes(mint)],
        Pubkey.from_string(ASSOCIATED_TOKEN_PROGRAM_ID),
    )
    return ata


def _build_transaction(amount=1_000_000, min_out=500_000, extra_instructions=None):
    wallet = Pubkey.new_unique()
    pool = Pubkey.new_unique()
    mint_a = Pubkey.from_string(WSOL)
    mint_b = Pubkey.new_unique()
    vault_a = Pubkey.new_unique()
    vault_b = Pubkey.new_unique()
    tick_arrays = [Pubkey.new_unique() for _ in range(3)]
    oracle = Pubkey.new_unique()
    data = (
        SWAP_V2_DISCRIMINATOR
        + amount.to_bytes(8, "little")
        + min_out.to_bytes(8, "little")
        + (0).to_bytes(16, "little")
        + b"\x01\x01\x00"
    )
    keys = [
        AccountMeta(Pubkey.from_string(TOKEN_PROGRAM_ID), False, False),
        AccountMeta(Pubkey.from_string(TOKEN_PROGRAM_ID), False, False),
        AccountMeta(Pubkey.from_string(MEMO_PROGRAM_ID), False, False),
        AccountMeta(wallet, True, False),
        AccountMeta(pool, False, True),
        AccountMeta(mint_a, False, False),
        AccountMeta(mint_b, False, False),
        AccountMeta(_ata(wallet, mint_a), False, True),
        AccountMeta(vault_a, False, True),
        AccountMeta(_ata(wallet, mint_b), False, True),
        AccountMeta(vault_b, False, True),
        *[AccountMeta(key, False, True) for key in tick_arrays],
        AccountMeta(oracle, False, True),
    ]
    instructions = [Instruction(Pubkey.from_string(ORCA_PROGRAM_ID), data, keys)]
    instructions.extend(extra_instructions or [])
    message = MessageV0.try_compile(wallet, instructions, [], Hash.default())
    tx = VersionedTransaction.populate(message, [Signature.default()])
    encoded = base64.b64encode(bytes(tx)).decode("ascii")
    expected = {
        "expected_wallet": str(wallet),
        "expected_pool": str(pool),
        "expected_input_mint": WSOL,
        "expected_output_mint": str(mint_b),
        "expected_input_amount": amount,
        "expected_min_output": min_out,
        "expected_token_mint_a": WSOL,
        "expected_token_mint_b": str(mint_b),
        "expected_token_vault_a": str(vault_a),
        "expected_token_vault_b": str(vault_b),
        "expected_tick_arrays": [str(key) for key in tick_arrays],
        "expected_oracle": str(oracle),
        "expected_recent_blockhash": str(Hash.default()),
    }
    return encoded, expected


class OrcaSwapV2GuardTests(unittest.TestCase):
    def test_decodes_swap_v2_fixed_data(self):
        data = (
            SWAP_V2_DISCRIMINATOR
            + (123).to_bytes(8, "little")
            + (100).to_bytes(8, "little")
            + (0).to_bytes(16, "little")
            + b"\x01\x01\x00"
        )
        parsed = parse_swap_v2_data(data)
        self.assertEqual(parsed["amount"], 123)
        self.assertEqual(parsed["other_amount_threshold"], 100)
        self.assertIs(parsed["amount_specified_is_input"], True)
        self.assertIs(parsed["a_to_b"], True)

    def test_rejects_bad_discriminator_and_truncated_data(self):
        with self.assertRaisesRegex(ValueError, "orca_swap_v2_discriminator_mismatch"):
            parse_swap_v2_data(b"bad-data" + bytes(40))
        with self.assertRaisesRegex(ValueError, "orca_swap_v2_data_truncated"):
            parse_swap_v2_data(bytes(42))

    def test_accepts_single_exact_input_orca_swap(self):
        encoded, expected = _build_transaction()
        result = validate_orca_swap_v2_transaction(encoded, **expected)
        self.assertEqual(result["status"], "validated_for_devnet_signing")
        self.assertEqual(result["input_amount_raw"], "1000000")
        self.assertEqual(result["swap_instruction_count"], 1)

    def test_rejects_exact_input_amount_mismatch(self):
        encoded, expected = _build_transaction()
        expected["expected_input_amount"] = 1_000_001
        with self.assertRaisesRegex(ValueError, "orca_swap_exact_input_mismatch"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_rejects_minimum_output_mismatch(self):
        encoded, expected = _build_transaction()
        expected["expected_min_output"] = 499_999
        with self.assertRaisesRegex(ValueError, "orca_swap_min_output_mismatch"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_enforces_signer_level_wsol_amount_cap(self):
        encoded, expected = _build_transaction(amount=5_000_001)
        with self.assertRaisesRegex(ValueError, "orca_wsol_input_exceeds_devnet_cap"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_rejects_recent_blockhash_binding_mismatch(self):
        encoded, expected = _build_transaction()
        expected["expected_recent_blockhash"] = str(Hash.new_unique())
        with self.assertRaisesRegex(ValueError, "orca_recent_blockhash_binding_mismatch"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_rejects_tick_array_and_oracle_binding_mismatch(self):
        encoded, expected = _build_transaction()
        expected["expected_tick_arrays"] = [str(Pubkey.new_unique()) for _ in range(3)]
        with self.assertRaisesRegex(ValueError, "orca_swap_tick_array_binding_mismatch"):
            validate_orca_swap_v2_transaction(encoded, **expected)
        encoded, expected = _build_transaction()
        expected["expected_oracle"] = str(Pubkey.new_unique())
        with self.assertRaisesRegex(ValueError, "orca_swap_oracle_binding_mismatch"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_rejects_unapproved_program_even_when_instruction_is_after_swap(self):
        encoded, expected = _build_transaction(extra_instructions=[
            Instruction(Pubkey.new_unique(), b"", [])
        ])
        with self.assertRaisesRegex(ValueError, "orca_unapproved_top_level_program"):
            validate_orca_swap_v2_transaction(encoded, **expected)

    def test_rejects_additional_top_level_program(self):
        encoded, expected = _build_transaction(extra_instructions=[
            Instruction(Pubkey.from_string(SYSTEM_PROGRAM_ID), bytes(12), [])
        ])
        with self.assertRaisesRegex(ValueError, "orca_system_transfer_order_or_duplicate_invalid"):
            validate_orca_swap_v2_transaction(encoded, **expected)


if __name__ == "__main__":
    unittest.main()
