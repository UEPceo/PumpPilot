import base64
import unittest

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.devnet_pump_signer_guard import (
    PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID,
    PumpDevnetGuardError, SWAPS, validate_pump_devnet_transaction,
)


def build_swap_transaction(venue, leg, *, amount=123_456, limit=789_012, extra_instruction=False):
    wallet = Pubkey.new_unique()
    mint = Pubkey.new_unique()
    quote_mint = Pubkey.new_unique()
    curve_or_pool = Pubkey.new_unique()
    program = Pubkey.from_string(PUMP_PROGRAM_ID if venue == "pump" else PUMPSWAP_PROGRAM_ID)
    token_program = Pubkey.from_string(TOKEN_PROGRAM_ID)
    keys = [Pubkey.new_unique() for _ in range(17)]
    if venue == "pump":
        keys[1] = mint
        keys[2] = quote_mint
        keys[3] = token_program
        keys[4] = token_program
        keys[5] = curve_or_pool
        keys[8] = wallet
        keys[16] = program
        tail = b"\x00"
    else:
        keys[0] = curve_or_pool
        keys[1] = wallet
        keys[3] = mint
        keys[4] = quote_mint
        keys[9] = token_program
        keys[10] = token_program
        keys[16] = program
        tail = b""
    data = (
        SWAPS[(venue, leg)]
        + amount.to_bytes(8, "little")
        + limit.to_bytes(8, "little")
        + tail
    )
    instruction = Instruction(
        program,
        data,
        [AccountMeta(key, key == wallet, False) for key in keys],
    )
    instructions = [instruction]
    if extra_instruction:
        instructions.append(Instruction(Pubkey.from_string(SYSTEM_PROGRAM_ID), b"", []))
    message = MessageV0.try_compile(wallet, instructions, [], Hash.default())
    tx = VersionedTransaction.populate(message, [Signature.default()])
    expected = {
        "expected_wallet": str(wallet),
        "expected_mint": str(mint),
        "expected_quote_mint": str(quote_mint),
        "expected_curve_or_pool": str(curve_or_pool),
        "expected_amount": amount,
        "expected_limit_amount": limit,
        "venue": venue,
        "leg": leg,
    }
    return base64.b64encode(bytes(tx)).decode("ascii"), expected


class PumpDevnetTransactionGuardTests(unittest.TestCase):
    def test_accepts_exact_unsigned_pump_and_pumpswap_transactions(self):
        for venue, leg in (("pump", "buy"), ("pump", "sell"), ("pumpswap", "buy"), ("pumpswap", "sell")):
            with self.subTest(venue=venue, leg=leg):
                encoded, expected = build_swap_transaction(venue, leg)
                result = validate_pump_devnet_transaction(encoded, **expected)
                self.assertEqual(result["cluster"], "devnet")
                self.assertFalse(result["broadcasted"])
                self.assertFalse(result["signing_performed"])
                self.assertEqual(result["amount"], 123_456)

    def test_rejects_extra_top_level_instruction(self):
        encoded, expected = build_swap_transaction("pump", "buy", extra_instruction=True)
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_only_one_swap_instruction_allowed"):
            validate_pump_devnet_transaction(encoded, **expected)

    def test_rejects_wrong_pool_or_curve_binding(self):
        encoded, expected = build_swap_transaction("pumpswap", "sell")
        expected["expected_curve_or_pool"] = str(Pubkey.new_unique())
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_account_binding_mismatch"):
            validate_pump_devnet_transaction(encoded, **expected)

    def test_rejects_wrong_expected_amount_before_signing(self):
        encoded, expected = build_swap_transaction("pump", "buy")
        expected["expected_amount"] = 123_457
        with self.assertRaisesRegex(PumpDevnetGuardError, "pump_swap_amount_or_limit_mismatch"):
            validate_pump_devnet_transaction(encoded, **expected)


if __name__ == "__main__":
    unittest.main()
