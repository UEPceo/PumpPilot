import base64
import unittest

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.devnet_pump_signer_guard import (
    PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID, SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID,
    PumpDevnetGuardError, SWAPS, validate_pump_devnet_transaction,
)


def build_swap_transaction(venue, leg, *, amount=123_456, limit=789_012, extra_instruction=False):
    wallet = Pubkey.new_unique()
    mint = Pubkey.new_unique()
    quote_mint = Pubkey.new_unique()
    program = Pubkey.from_string(PUMP_PROGRAM_ID if venue == "pump" else PUMPSWAP_PROGRAM_ID)
    if venue == "pump":
        writable_positions = {5, 6, 7, 8, 9, 10, 11, 13}
        curve_or_pool = Pubkey.find_program_address([b"bonding-curve", bytes(mint)], program)[0]
    else:
        curve_or_pool = Pubkey.new_unique()
        writable_positions = {0, 1, 5, 6, 7, 8, 12, 14}
    fee_program = Pubkey.from_string(PUMP_FEE_PROGRAM_ID)
    fee_config = Pubkey.find_program_address([b"fee_config", bytes(program)], fee_program)[0]
    event_authority = Pubkey.find_program_address([b"__event_authority"], program)[0]
    token_program = Pubkey.from_string(TOKEN_PROGRAM_ID)
    keys = [Pubkey.new_unique() for _ in range(17)]
    if venue == "pump":
        keys[0] = Pubkey.find_program_address([b"global"], program)[0]
        keys[1] = mint
        keys[2] = quote_mint
        keys[3] = token_program
        keys[4] = token_program
        keys[5] = curve_or_pool
        keys[8] = wallet
        keys[12] = fee_config
        keys[14] = Pubkey.from_string(SYSTEM_PROGRAM_ID)
        keys[15] = event_authority
        keys[16] = program
        tail = b"\x00" if leg == "buy" else b""
    else:
        keys[0] = curve_or_pool
        keys[1] = wallet
        keys[2] = Pubkey.find_program_address([b"global_config"], program)[0]
        keys[3] = mint
        keys[4] = quote_mint
        keys[9] = token_program
        keys[10] = token_program
        keys[11] = Pubkey.from_string(SYSTEM_PROGRAM_ID)
        keys[13] = fee_config
        keys[15] = event_authority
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
        [AccountMeta(key, key == wallet, index in writable_positions) for index, key in enumerate(keys)],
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
