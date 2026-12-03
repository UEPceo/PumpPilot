import unittest

from collector.balance_deltas import (
    QUOTE_MINTS, extract_event_balance_deltas,
)

WALLET = "11111111111111111111111111111111"
OTHER = "22222222222222222222222222222222"
TOKEN = "TokenMint111111111111111111111111111111111"
WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def balance(owner, mint, amount, decimals):
    return {
        "owner": owner, "mint": mint,
        "uiTokenAmount": {"amount": str(amount), "decimals": decimals},
    }


def tx(pre, post, pre_lamports=None, post_lamports=None, fee=5000, keys=None):
    keys = keys or [WALLET, "program"]
    return {
        "transaction": {"message": {"accountKeys": keys, "instructions": []}},
        "meta": {
            "err": None,
            "preTokenBalances": pre,
            "postTokenBalances": post,
            "preBalances": pre_lamports if pre_lamports is not None else [1_000_000_000] + [0] * (len(keys)-1),
            "postBalances": post_lamports if post_lamports is not None else [999_995_000] + [0] * (len(keys)-1),
            "fee": fee,
        },
    }


def event(relation="bought", actor=WALLET, mint=TOKEN):
    return {"relation": relation, "actor_wallet": actor, "mint": mint}


class BalanceDeltaTests(unittest.TestCase):
    def test_buy_wsol_records_exact_raw_deltas_and_fee_separately(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 0, 6), balance(WALLET, WSOL, 1_000_000_000, 9)],
            [balance(WALLET, TOKEN, 5_000_000, 6), balance(WALLET, WSOL, 800_000_000, 9)],
            [1_000_000_000, 0], [799_995_000, 0], 5_000,
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["balance_status"], "complete")
        self.assertEqual(result["token_delta_raw"], 5_000_000)
        self.assertEqual(result["token_decimals"], 6)
        self.assertEqual(result["quote_mint"], WSOL)
        self.assertEqual(result["quote_delta_raw"], -200_000_000)
        self.assertEqual(result["quote_decimals"], 9)
        self.assertEqual(result["wallet_lamport_delta_raw"], -200_005_000)
        self.assertEqual(result["transaction_fee_lamports"], 5_000)
        self.assertEqual(result["actor_paid_fee_lamports"], 5_000)
        self.assertTrue(result["direction_consistent"])
        self.assertTrue(result["quote_direction_consistent"])
        self.assertIn("not_instruction_amount", result["quote_delta_attribution"])

    def test_sell_usdc_uses_owner_token_balances(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 9_000_000, 6), balance(WALLET, USDC, 100_000_000, 6)],
            [balance(WALLET, TOKEN, 4_000_000, 6), balance(WALLET, USDC, 250_000_000, 6)],
        )
        result = extract_event_balance_deltas(transaction, event("sold"))
        self.assertEqual(result["balance_status"], "complete")
        self.assertEqual(result["token_delta_raw"], -5_000_000)
        self.assertEqual(result["quote_mint"], USDC)
        self.assertEqual(result["quote_delta_raw"], 150_000_000)

    def test_native_sol_delta_is_not_mislabelled_as_quote(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 0, 6)],
            [balance(WALLET, TOKEN, 1_000, 6)],
            [1_000_000_000, 0], [900_000_000, 0],
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["balance_status"], "quote_delta_missing")
        self.assertIsNone(result["quote_mint"])
        self.assertEqual(result["wallet_lamport_delta_raw"], -100_000_000)

    def test_usdt_is_a_supported_quote_asset(self):
        self.assertIn("Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB", QUOTE_MINTS)

    def test_event_quote_mint_allows_nonstandard_spl_quote_asset(self):
        quote = "QuoteTokenMint111111111111111111111111111"
        transaction = tx(
            [balance(WALLET, TOKEN, 0, 6), balance(WALLET, quote, 1_000, 6)],
            [balance(WALLET, TOKEN, 5_000, 6), balance(WALLET, quote, 900, 6)],
        )
        result = extract_event_balance_deltas(transaction, {**event(), "quote_mint": quote})
        self.assertEqual(result["balance_status"], "complete")
        self.assertEqual(result["quote_mint"], quote)
        self.assertEqual(result["quote_delta_raw"], -100)

    def test_multiple_quote_assets_are_ambiguous(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 0, 6), balance(WALLET, WSOL, 100, 9), balance(WALLET, USDC, 100, 6)],
            [balance(WALLET, TOKEN, 1, 6), balance(WALLET, WSOL, 90, 9), balance(WALLET, USDC, 90, 6)],
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["balance_status"], "quote_delta_ambiguous")
        self.assertIsNone(result["quote_mint"])
        self.assertIsNone(result["quote_delta_raw"])

    def test_missing_owner_or_token_balance_fails_closed(self):
        transaction = tx(
            [balance(OTHER, TOKEN, 0, 6)],
            [balance(OTHER, TOKEN, 1, 6)],
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["balance_status"], "token_delta_missing")
        self.assertIsNone(result["token_delta_raw"])

    def test_direction_mismatch_is_not_marked_complete(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 100, 6)],
            [balance(WALLET, TOKEN, 90, 6)],
        )
        result = extract_event_balance_deltas(transaction, event("bought"))
        self.assertEqual(result["balance_status"], "direction_mismatch")
        self.assertFalse(result["direction_consistent"])

    def test_fee_is_attributed_only_to_actual_fee_payer(self):
        transaction = tx(
            [balance(WALLET, TOKEN, 0, 6), balance(WALLET, WSOL, 10, 9)],
            [balance(WALLET, TOKEN, 1, 6), balance(WALLET, WSOL, 9, 9)],
            [50, 100], [40, 90], 5, [OTHER, WALLET, "program"],
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["fee_payer_wallet"], OTHER)
        self.assertEqual(result["actor_paid_fee_lamports"], 0)
        self.assertEqual(result["wallet_lamport_delta_raw"], -10)

    def test_invalid_raw_amount_is_preserved_as_invalid_status(self):
        transaction = tx(
            [{"owner": WALLET, "mint": TOKEN, "uiTokenAmount": {"amount": "NaN", "decimals": 6}}],
            [],
        )
        result = extract_event_balance_deltas(transaction, event())
        self.assertEqual(result["balance_status"], "invalid_balances")


    def test_rejects_non_integer_or_negative_lamport_metadata(self):
        base = tx([balance(WALLET, TOKEN, 0, 6)],
                  [balance(WALLET, TOKEN, 1, 6)])
        for bad in (True, 1.5, "100", -1):
            transaction = {**base, "meta": {**base["meta"], "preBalances": [bad, 0]}}
            result = extract_event_balance_deltas(transaction, event())
            self.assertEqual(result["balance_status"], "invalid_balances")
            self.assertIsNone(result["wallet_lamport_delta_raw"])

    def test_rejects_invalid_transaction_fee_type(self):
        base = tx([balance(WALLET, TOKEN, 0, 6)],
                  [balance(WALLET, TOKEN, 1, 6)])
        for bad in (True, 1.5, "5000", -1):
            transaction = {**base, "meta": {**base["meta"], "fee": bad}}
            result = extract_event_balance_deltas(transaction, event())
            self.assertEqual(result["balance_status"], "invalid_balances")
            self.assertIsNone(result["transaction_fee_lamports"])


    def test_missing_fee_metadata_remains_unknown_not_zero(self):
        base = tx(
            [balance(WALLET, TOKEN, 0, 6), balance(WALLET, WSOL, 10, 9)],
            [balance(WALLET, TOKEN, 1, 6), balance(WALLET, WSOL, 9, 9)],
        )
        base["meta"].pop("fee")
        result = extract_event_balance_deltas(base, event())
        self.assertEqual(result["balance_status"], "complete")
        self.assertIsNone(result["transaction_fee_lamports"])
        self.assertIsNone(result["actor_paid_fee_lamports"])

    def test_create_instruction_has_no_trade_balance_record(self):
        self.assertIsNone(extract_event_balance_deltas({}, event("created")))

    def test_missing_meta_is_explicit(self):
        result = extract_event_balance_deltas({"transaction": {}}, event())
        self.assertEqual(result["balance_status"], "meta_missing")


if __name__ == "__main__":
    unittest.main()
