import unittest

from collector.swap_reconciliation import reconcile_token_side


def event(*, mint="mint-A", actor="wallet-A", relation="bought", event_index=0):
    return {"mint": mint, "actor_wallet": actor, "relation": relation,
            "event_index": event_index, "instruction_data_hex": "00"}


def balance(mint, owner, amount, decimals=6):
    return {"mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": str(amount), "decimals": decimals}}


def transaction(pre, post, err=None):
    return {"result": {"meta": {"err": err, "preTokenBalances": pre,
                                 "postTokenBalances": post}}}


class SwapTokenReconciliationTests(unittest.TestCase):
    def test_buy_reconciles_exact_token_side_and_never_marks_ohlcv_eligible(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 100)],
                        [balance("mint-A", "wallet-A", 175)]),
            [event()],
        )[0]
        self.assertEqual(result["reconciliation_status"],
                         "token_side_reconciled_quote_unavailable")
        self.assertEqual(result["token_delta_raw"], "75")
        self.assertEqual(result["token_amount_raw"], "75")
        self.assertEqual(result["token_decimals"], 6)
        self.assertIsNone(result["quote_amount_raw"])
        self.assertFalse(result["ohlcv_eligible"])

    def test_sell_reconciles_negative_token_delta_as_absolute_amount(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 175)],
                        [balance("mint-A", "wallet-A", 100)]),
            [event(relation="sold")],
        )[0]
        self.assertEqual(result["token_delta_raw"], "-75")
        self.assertEqual(result["token_amount_raw"], "75")

    def test_new_token_account_is_reconciled_from_zero(self):
        result = reconcile_token_side(
            transaction([], [balance("mint-A", "wallet-A", 75)]),
            [event()],
        )[0]
        self.assertEqual(result["token_delta_raw"], "75")
        self.assertEqual(result["token_decimals"], 6)

    def test_closed_token_account_is_reconciled_to_zero(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 75)], []),
            [event(relation="sold")],
        )[0]
        self.assertEqual(result["token_delta_raw"], "-75")
        self.assertEqual(result["token_amount_raw"], "75")

    def test_missing_owner_mint_on_both_sides_is_rejected(self):
        result = reconcile_token_side(transaction([], []), [event()])[0]
        self.assertEqual(result["reconciliation_status"],
                         "rejected_missing_owner_mint_balances")

    def test_multiple_same_mint_swaps_are_quarantined(self):
        events = [event(event_index=1), event(event_index=2)]
        results = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 100)],
                        [balance("mint-A", "wallet-A", 175)]), events)
        self.assertTrue(all(r["reconciliation_status"] ==
                            "rejected_ambiguous_multiple_swaps_same_mint" for r in results))

    def test_direction_mismatch_is_rejected(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 175)],
                        [balance("mint-A", "wallet-A", 100)]),
            [event(relation="bought")],
        )[0]
        self.assertEqual(result["reconciliation_status"], "rejected_direction_mismatch")

    def test_missing_balance_evidence_is_rejected(self):
        tx = {"result": {"meta": {"err": None, "preTokenBalances": []}}}
        result = reconcile_token_side(tx, [event()])[0]
        self.assertEqual(result["reconciliation_status"],
                         "rejected_missing_token_balance_evidence")

    def test_failed_transaction_is_rejected(self):
        result = reconcile_token_side(
            transaction([], [], err={"InstructionError": [0, "Custom"]}),
            [event()],
        )[0]
        self.assertEqual(result["reconciliation_status"], "rejected_failed_transaction")

    def test_invalid_raw_amount_is_rejected(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 100)],
                        [{"mint": "mint-A", "owner": "wallet-A",
                          "uiTokenAmount": {"amount": "NaN", "decimals": 6}}]),
            [event()],
        )[0]
        self.assertEqual(result["reconciliation_status"], "rejected_invalid_token_balance")

    def test_decimal_mismatch_is_rejected(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 100, 6)],
                        [balance("mint-A", "wallet-A", 175, 9)]),
            [event()],
        )[0]
        self.assertEqual(result["reconciliation_status"], "rejected_decimal_scale_mismatch")

    def test_zero_delta_is_rejected(self):
        result = reconcile_token_side(
            transaction([balance("mint-A", "wallet-A", 100)],
                        [balance("mint-A", "wallet-A", 100)]),
            [event()],
        )[0]
        self.assertEqual(result["reconciliation_status"], "rejected_zero_token_delta")


if __name__ == "__main__":
    unittest.main()
