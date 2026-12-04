import base64
import unittest

from solders.hash import Hash
from solders.instruction import AccountMeta, Instruction
from solders.message import MessageV0
from solders.pubkey import Pubkey
from solders.signature import Signature
from solders.transaction import VersionedTransaction

from collector.pump_instruction_builder import (
    PUMP_PROGRAM_ID as BUILDER_PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID as BUILDER_PUMPSWAP_PROGRAM_ID,
    PUMP_FEE_PROGRAM_ID as BUILDER_FEE_PROGRAM_ID, TOKEN_PROGRAM_ID as BUILDER_TOKEN_PROGRAM_ID,
    SYSTEM_PROGRAM_ID as BUILDER_SYSTEM_PROGRAM_ID, ASSOCIATED_TOKEN_PROGRAM_ID,
    BUYBACK_FEE_RECIPIENT_WALLETS, WSOL_MINT, build_swap_instruction, build_unsigned_swap_transaction,
)

from collector.devnet_pump_signer_guard import (
    PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID, SYSTEM_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID, TOKEN_PROGRAM_ID,
    PumpDevnetGuardError, SWAPS, validate_pump_devnet_transaction,
)


def _pda(seeds, program):
    return Pubkey.find_program_address(seeds, program)[0]


def _ata(owner, mint, token_program):
    return Pubkey.find_program_address(
        [bytes(owner), bytes(token_program), bytes(mint)], ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0]


def build_swap_transaction(venue, leg, *, amount=123_456, limit=789_012, extra_instruction=False):
    wallet = Pubkey.new_unique()
    mint = Pubkey.new_unique()
    quote_mint = WSOL_MINT
    token_program = BUILDER_TOKEN_PROGRAM_ID
    if venue == "pump":
        program = BUILDER_PUMP_PROGRAM_ID
        curve = _pda([b"bonding-curve", bytes(mint)], program)
        accounts = {
            "global": str(_pda([b"global"], program)),
            "base_mint": str(mint), "quote_mint": str(quote_mint),
            "base_token_program": str(token_program), "quote_token_program": str(token_program),
            "bonding_curve": str(curve),
            "associated_base_bonding_curve": str(_ata(curve, mint, token_program)),
            "associated_quote_bonding_curve": str(_ata(curve, quote_mint, token_program)),
            "user": str(wallet),
            "associated_base_user": str(_ata(wallet, mint, token_program)),
            "associated_quote_user": str(_ata(wallet, quote_mint, token_program)),
            "user_volume_accumulator": str(_pda([b"user_volume_accumulator", bytes(wallet)], program)),
            "fee_config": str(_pda([b"fee_config", bytes(program)], BUILDER_FEE_PROGRAM_ID)),
            "buyback_fee_recipient": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
            "system_program": str(BUILDER_SYSTEM_PROGRAM_ID),
            "event_authority": str(_pda([b"__event_authority"], program)),
            "program": str(program),
        }
        curve_or_pool = str(curve)
        pool_base_vault = pool_quote_vault = None
    else:
        program = BUILDER_PUMPSWAP_PROGRAM_ID
        pool = Pubkey.new_unique()
        accounts = {
            "pool": str(pool), "user": str(wallet),
            "global_config": str(_pda([b"global_config"], program)),
            "base_mint": str(mint), "quote_mint": str(quote_mint),
            "user_base_token_account": str(_ata(wallet, mint, token_program)),
            "user_quote_token_account": str(_ata(wallet, quote_mint, token_program)),
            "pool_base_token_account": str(_ata(pool, mint, token_program)),
            "pool_quote_token_account": str(_ata(pool, quote_mint, token_program)),
            "base_token_program": str(token_program), "quote_token_program": str(token_program),
            "system_program": str(BUILDER_SYSTEM_PROGRAM_ID),
            "user_volume_accumulator": str(_pda([b"user_volume_accumulator", bytes(wallet)], program)),
            "fee_config": str(_pda([b"fee_config", bytes(program)], BUILDER_FEE_PROGRAM_ID)),
            "buyback_fee_recipient": str(_ata(BUYBACK_FEE_RECIPIENT_WALLETS[0], quote_mint, token_program)),
            "event_authority": str(_pda([b"__event_authority"], program)),
            "program": str(program),
        }
        curve_or_pool = str(pool)
        pool_base_vault = accounts["pool_base_token_account"]
        pool_quote_vault = accounts["pool_quote_token_account"]
    expected = {
        "expected_wallet": str(wallet), "expected_mint": str(mint),
        "expected_quote_mint": str(quote_mint), "expected_curve_or_pool": curve_or_pool,
        "expected_amount": amount, "expected_limit_amount": limit,
        "venue": venue, "leg": leg,
        "expected_pool_base_vault": pool_base_vault,
        "expected_pool_quote_vault": pool_quote_vault,
        "expected_base_token_program": str(token_program),
        "expected_quote_token_program": str(token_program),
    }
    if extra_instruction:
        ix = build_swap_instruction(
            venue=venue, leg=leg, accounts=accounts,
            amount_raw=amount, limit_amount_raw=limit,
        )
        message = MessageV0.try_compile(
            wallet, [ix, Instruction(BUILDER_SYSTEM_PROGRAM_ID, b"", [])], [], Hash.default(),
        )
        tx = VersionedTransaction.populate(message, [Signature.default()])
        encoded = base64.b64encode(bytes(tx)).decode("ascii")
    else:
        encoded = build_unsigned_swap_transaction(
            venue=venue, leg=leg, accounts=accounts,
            amount_raw=amount, limit_amount_raw=limit,
            recent_blockhash=str(Hash.default()),
        )
    return encoded, expected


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
