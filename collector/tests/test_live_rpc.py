                    session, RPC_A, RPC_B, signed_b64, signature,
                    expected_wallet=wallet, simulation_evidence=simulation,
                    execution_status="simulated", confirm_live_execution=True,
                )
        self.assertFalse(session.sent)


class RentAccountHistoryTests(unittest.TestCase):
    def _attempt(self, signature, slot, deposits=None, refunds=None):
        return {
            "signature": signature,
            "slot": slot,
            "finalized_slot": slot,
            "attempt_status": "confirmed_success",
            "dual_rpc_reconciled": True,
            "rent_evidence_complete": True,
            "rent_deposit_accounts": deposits or [],
            "rent_refund_accounts": refunds or [],
        }

    def test_create_then_close_across_transactions_reconciles_by_address(self):
        account = str(Pubkey.new_unique())
        result = reconcile_rent_account_history([
            self._attempt("create-signature", 100, deposits=[
                {"account": account, "lamports": 2_039_280, "account_index": 3},
            ]),
            self._attempt("close-signature", 120, refunds=[
                {"account": account, "lamports": 2_039_280, "account_index": 9},
            ]),
        ], history_complete=True)
        self.assertEqual(result["rent_deposit_lamports"], 2_039_280)
        self.assertEqual(result["rent_refund_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 0)
        self.assertTrue(result["rent_history_complete"])

    def test_replayed_signature_is_idempotent(self):
        account = str(Pubkey.new_unique())
        attempt = self._attempt("create-signature", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        result = reconcile_rent_account_history(
            [attempt, dict(attempt)], history_complete=True,
        )
        self.assertEqual(result["attempt_count"], 1)
        self.assertEqual(result["duplicate_replay_count"], 1)
        self.assertEqual(result["rent_deposit_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 2_039_280)

    def test_history_without_coverage_attestation_fails_closed(self):
        with self.assertRaisesRegex(LiveExecutionError, "coverage_unproven"):
            reconcile_rent_account_history([
                self._attempt("signature", 100),
            ])

    def test_refund_without_observed_creation_fails_closed(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "refund_without_deposit"):
            reconcile_rent_account_history([
                self._attempt("close-signature", 120, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ], history_complete=True)

    def test_duplicate_close_fails_closed(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "refund_without_deposit"):
            reconcile_rent_account_history([
                self._attempt("create-signature", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ]),
                self._attempt("close-signature", 120, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
                self._attempt("duplicate-close", 130, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ], history_complete=True)

    def test_same_slot_cross_transaction_order_is_ambiguous(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "same_slot_order_ambiguous"):
            reconcile_rent_account_history([
                self._attempt("create-signature", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ]),
                self._attempt("close-signature", 100, refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 9},
                ]),
            ], history_complete=True)

    def test_conflicting_duplicate_signature_fails_closed(self):
        account = str(Pubkey.new_unique())
        first = self._attempt("same-signature", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        conflicting = self._attempt("same-signature", 100, deposits=[
            {"account": account, "lamports": 2_000_000, "account_index": 3},
        ])
        with self.assertRaisesRegex(LiveExecutionError, "duplicate_signature_conflict"):
            reconcile_rent_account_history(
                [first, conflicting], history_complete=True,
            )

    def test_account_can_be_recreated_after_a_fully_reconciled_close(self):
        account = str(Pubkey.new_unique())
        result = reconcile_rent_account_history([
            self._attempt("create-1", 100, deposits=[
                {"account": account, "lamports": 2_039_280, "account_index": 3},
            ]),
            self._attempt("close-1", 110, refunds=[
                {"account": account, "lamports": 2_039_280, "account_index": 8},
            ]),
            self._attempt("create-2", 120, deposits=[
                {"account": account, "lamports": 2_050_000, "account_index": 4},
            ]),
        ], history_complete=True)
        self.assertEqual(result["rent_deposit_lamports"], 4_089_280)
        self.assertEqual(result["rent_refund_lamports"], 2_039_280)
        self.assertEqual(result["rent_still_locked_lamports"], 2_050_000)

    def test_same_transaction_create_close_must_bind_same_account_index(self):
        account = str(Pubkey.new_unique())
        with self.assertRaisesRegex(LiveExecutionError, "same_transaction_account_index_disagreement"):
            reconcile_rent_account_history([
                self._attempt("same-tx", 100, deposits=[
                    {"account": account, "lamports": 2_039_280, "account_index": 3},
                ], refunds=[
                    {"account": account, "lamports": 2_039_280, "account_index": 4},
                ]),
            ], history_complete=True)

    def test_invalid_account_address_fails_closed(self):
        with self.assertRaisesRegex(LiveExecutionError, "account_address_invalid"):
            reconcile_rent_account_history([
                self._attempt("bad-address", 100, deposits=[
                    {"account": "not-a-solana-address", "lamports": 2_039_280, "account_index": 3},
                ]),
            ], history_complete=True)

    def test_failed_attempt_cannot_claim_committed_rent_events(self):
        account = str(Pubkey.new_unique())
        attempt = self._attempt("failed-tx", 100, deposits=[
            {"account": account, "lamports": 2_039_280, "account_index": 3},
        ])
        attempt["attempt_status"] = "confirmed_failure"
        with self.assertRaisesRegex(LiveExecutionError, "failed_attempt_has_rent_events"):
            reconcile_rent_account_history([attempt], history_complete=True)


if __name__ == "__main__":
    unittest.main()