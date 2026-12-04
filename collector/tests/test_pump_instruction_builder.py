import unittest

from solders.pubkey import Pubkey

from collector.pump_instruction_builder import (
    PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID, PUMP_FEE_PROGRAM_ID,
    TOKEN_PROGRAM_ID, SYSTEM_PROGRAM_ID, ASSOCIATED_TOKEN_PROGRAM_ID,
    PUMP_ACCOUNTS, PUMPSWAP_ACCOUNTS, BUYBACK_FEE_RECIPIENT_WALLETS, WSOL_MINT,
    build_swap_instruction, build_unsigned_swap_transaction, PumpInstructionBuildError,
)
from collector.devnet_pump_signer_guard import validate_pump_swap_data, validate_pump_devnet_transaction
from solders.hash import Hash


def pda(seeds, program):
    return str(Pubkey.find_program_address(seeds, program)[0])


class PumpInstructionBuilderTests(unittest.TestCase):
    def account_map(self, venue):
        names = PUMP_ACCOUNTS if venue == "pump" else PUMPSWAP_ACCOUNTS
        values = {name: str(Pubkey.new_unique()) for name in names}
        values["quote_mint"] = str(WSOL_MINT)
        if venue == "pump":
            mint = Pubkey.from_string(values["base_mint"])
            user = Pubkey.from_string(values["user"])
            curve = Pubkey.from_string(pda([b"bonding-curve", bytes(mint)], PUMP_PROGRAM_ID))
            values["global"] = pda([b"global"], PUMP_PROGRAM_ID)
            values["bonding_curve"] = str(curve)
            values["associated_base_bonding_curve"] = pda([bytes(curve), bytes(TOKEN_PROGRAM_ID), bytes(mint)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["associated_quote_bonding_curve"] = pda([bytes(curve), bytes(TOKEN_PROGRAM_ID), bytes(WSOL_MINT)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["associated_base_user"] = pda([bytes(user), bytes(TOKEN_PROGRAM_ID), bytes(mint)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["associated_quote_user"] = pda([bytes(user), bytes(TOKEN_PROGRAM_ID), bytes(WSOL_MINT)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["user_volume_accumulator"] = pda([b"user_volume_accumulator", bytes(user)], PUMP_PROGRAM_ID)
            values["buyback_fee_recipient"] = str(BUYBACK_FEE_RECIPIENT_WALLETS[0])
            values["fee_config"] = pda([b"fee_config", bytes(PUMP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID)
            values["event_authority"] = pda([b"__event_authority"], PUMP_PROGRAM_ID)
            values["program"] = str(PUMP_PROGRAM_ID)
            values["system_program"] = str(SYSTEM_PROGRAM_ID)
            values["base_token_program"] = str(TOKEN_PROGRAM_ID)
            values["quote_token_program"] = str(TOKEN_PROGRAM_ID)
        else:
            pool = Pubkey.from_string(values["pool"])
            user = Pubkey.from_string(values["user"])
            base = Pubkey.from_string(values["base_mint"])
            quote = WSOL_MINT
            values["global_config"] = pda([b"global_config"], PUMPSWAP_PROGRAM_ID)
            values["fee_config"] = pda([b"fee_config", bytes(PUMPSWAP_PROGRAM_ID)], PUMP_FEE_PROGRAM_ID)
            values["event_authority"] = pda([b"__event_authority"], PUMPSWAP_PROGRAM_ID)
            values["program"] = str(PUMPSWAP_PROGRAM_ID)
            values["system_program"] = str(SYSTEM_PROGRAM_ID)
            values["base_token_program"] = str(TOKEN_PROGRAM_ID)
            values["quote_token_program"] = str(TOKEN_PROGRAM_ID)
            values["user_base_token_account"] = pda([bytes(user), bytes(TOKEN_PROGRAM_ID), bytes(base)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["user_quote_token_account"] = pda([bytes(user), bytes(TOKEN_PROGRAM_ID), bytes(quote)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["pool_base_token_account"] = pda([bytes(pool), bytes(TOKEN_PROGRAM_ID), bytes(base)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["pool_quote_token_account"] = pda([bytes(pool), bytes(TOKEN_PROGRAM_ID), bytes(quote)], ASSOCIATED_TOKEN_PROGRAM_ID)
            values["buyback_fee_recipient"] = pda(
                [bytes(BUYBACK_FEE_RECIPIENT_WALLETS[0]), bytes(TOKEN_PROGRAM_ID), bytes(quote)],
                ASSOCIATED_TOKEN_PROGRAM_ID,
            )
            values["user_volume_accumulator"] = pda([b"user_volume_accumulator", bytes(user)], PUMPSWAP_PROGRAM_ID)
        return values

    def test_builds_pump_v3_buy_and_sell_with_guard_compatible_data(self):
        for leg in ("buy", "sell"):
            ix = build_swap_instruction(venue="pump", leg=leg, accounts=self.account_map("pump"),
                                        amount_raw=123, limit_amount_raw=456)
            policy = validate_pump_swap_data(bytes(ix.data), venue="pump", leg=leg,
                                             expected_amount=123, expected_limit_amount=456)
            self.assertEqual(policy["amount"], 123)
            self.assertEqual(len(ix.accounts), 17)
            self.assertTrue(ix.accounts[8].is_signer)
            self.assertTrue(ix.accounts[8].is_writable)

    def test_builds_pumpswap_v2_buy_and_sell_from_pinned_idl_order(self):
        for leg in ("buy", "sell"):
            ix = build_swap_instruction(venue="pumpswap", leg=leg, accounts=self.account_map("pumpswap"),
                                        amount_raw=123, limit_amount_raw=456)
            policy = validate_pump_swap_data(bytes(ix.data), venue="pumpswap", leg=leg,
                                             expected_amount=123, expected_limit_amount=456)
            self.assertEqual(policy["amount"], 123)
            self.assertEqual(len(ix.accounts), 17)
            self.assertTrue(ix.accounts[1].is_signer)
            self.assertTrue(ix.accounts[1].is_writable)

    def test_compiled_unsigned_transactions_pass_existing_fail_closed_guard(self):
        for venue in ("pump", "pumpswap"):
            accounts = self.account_map(venue)
            encoded = build_unsigned_swap_transaction(
                venue=venue, leg="sell", accounts=accounts,
                amount_raw=123, limit_amount_raw=456,
                recent_blockhash=str(Hash.default()),
            )
            result = validate_pump_devnet_transaction(
                encoded, expected_wallet=accounts["user"],
                expected_mint=accounts["base_mint"],
                expected_quote_mint=accounts["quote_mint"],
                expected_curve_or_pool=accounts["bonding_curve"] if venue == "pump" else accounts["pool"],
                expected_amount=123, expected_limit_amount=456,
                venue=venue, leg="sell",
            )
            self.assertEqual(result["amount"], 123)
            self.assertEqual(result["cluster"], "devnet")

    def test_rejects_account_map_drift_and_bad_amounts(self):
        accounts = self.account_map("pumpswap")
        accounts["unexpected"] = accounts.pop("pool")
        with self.assertRaisesRegex(PumpInstructionBuildError, "account_map_must_match"):
            build_swap_instruction(venue="pumpswap", leg="buy", accounts=accounts,
                                   amount_raw=1, limit_amount_raw=1)
        with self.assertRaisesRegex(PumpInstructionBuildError, "invalid_amount"):
            build_swap_instruction(venue="pumpswap", leg="buy", accounts=self.account_map("pumpswap"),
                                   amount_raw=True, limit_amount_raw=1)

    def test_rejects_pda_substitution_and_partial_fill(self):
        accounts = self.account_map("pump")
        accounts["bonding_curve"] = str(Pubkey.new_unique())
        with self.assertRaisesRegex(PumpInstructionBuildError, "pump_pda_binding"):
            build_swap_instruction(venue="pump", leg="sell", accounts=accounts,
                                   amount_raw=1, limit_amount_raw=1)
        with self.assertRaisesRegex(PumpInstructionBuildError, "partial_fill_policy"):
            build_swap_instruction(venue="pumpswap", leg="buy", accounts=self.account_map("pumpswap"),
                                   amount_raw=1, limit_amount_raw=1, allow_partial_fill=True)


if __name__ == "__main__":
    unittest.main()
