import unittest
from decimal import Decimal

from collector.all_in_cost_model import (
    AttemptCostError, attempt_cost_from_reconcile, canonical_sha256,
    seal_trade_cost_manifest,
)
from collector.candidate_discovery import HOT_LEASE_MINUTES, HOT_SET_MAX
from collector.jupiter_gateway import (
    PRIORITY_BACKGROUND, PRIORITY_ENTRY, PRIORITY_LADDER, PRIORITY_ROUTE,
)


def reconciled(status="confirmed_success", **overrides):
    base = {
        "status": status, "signature": "sig-" + status, "slot": 123,
        "observed_at": "2026-12-17T12:00:00Z",
        "provider_count": 2, "provider_agreement": True,
        "dual_rpc_reconciled": True, "attempt_cost_evidence_complete": True,
        "meta_fee_lamports": 15000, "meta_fee_source": "finalized_transaction_meta",
        "priority_fee_lamports": 10000,
        "priority_fee_source": "finalized_compute_budget_message",
        "jito_tip_paid_lamports": 1000, "jito_tip_evidence_complete": True,
        "jito_tip_source": "finalized_system_program_transfer_instructions",
        "rent_deposit_lamports": 2039280, "rent_refund_lamports": 2039280,
        "rent_evidence_complete": True,
        "rent_source": "finalized_system_create_and_token_close_instructions",
        "transaction_error": None, "prior_rent_balance_lamports": 0,
    }
    base.update(overrides)
    return base


class HotBudgetTests(unittest.TestCase):
    def test_hot_set_sustainable_with_slack(self):
        # Holder samples make one 2-mint token-risk cycle ~100 s;
        # only 2 mints hold fresh authority+holders simultaneously.
        self.assertEqual(HOT_SET_MAX, 2)
        self.assertGreaterEqual(HOT_LEASE_MINUTES, 8)

    def test_route_quotes_outrank_ladders(self):
        self.assertLess(PRIORITY_ENTRY, PRIORITY_ROUTE)
        self.assertLess(PRIORITY_ROUTE, PRIORITY_LADDER)
        self.assertLess(PRIORITY_LADDER, PRIORITY_BACKGROUND)


class CostAdapterSealTests(unittest.TestCase):
    def test_adapter_round_trip_and_seal_v2(self):
        buy = attempt_cost_from_reconcile(
            reconciled(), trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        failed = attempt_cost_from_reconcile(
            reconciled("confirmed_failure", signature="sig-fail",
                       jito_tip_paid_lamports=0,
                       jito_tip_source="finalized_failed_transaction_atomic_rollback",
                       rent_deposit_lamports=0, rent_refund_lamports=0,
                       rent_source="finalized_failed_transaction_atomic_rollback",
                       transaction_error={"InstructionError": [0, "Custom"]}),
            trade_id="t1", attempt_id="a2", leg="sell", wallet="w")
        sealed = seal_trade_cost_manifest(
            trade_id="t1", gross_pnl_lamports=1_000_000,
            attempt_manifest=[buy, failed], expected_attempt_ids=["a1", "a2"],
            rent_loss_lamports=0, entry_notional_lamports=30_000_000)
        self.assertEqual(sealed["success_cost_lamports"], 16000)
        self.assertEqual(sealed["failed_cost_lamports"], 15000)
        self.assertEqual(sealed["base_fee_lamports"], 10000)
        self.assertEqual(sealed["priority_fee_lamports"], 20000)
        self.assertEqual(sealed["network_fee_lamports"], 30000)
        self.assertEqual(sealed["jito_tip_paid_lamports"], 1000)
        self.assertEqual(sealed["realized_attempt_cost_lamports"], 31000)
        self.assertEqual(sealed["all_in_attempt_cash_requirement_lamports"], 31000)
        self.assertEqual(sealed["net_lamports"], 1_000_000 - 31000)
        self.assertEqual(len(sealed["manifest_digest"]), 64)

    def test_confirmed_not_landed_adapter_binds_expiry_signature_and_slots(self):
        checked_at = "2026-12-20T12:00:00Z"
        proof = {
            "provider_a": "rpc-a.example", "provider_b": "rpc-b.example",
            "signature": "sig-never-landed", "status_a": None, "status_b": None,
            "recent_blockhash": "11111111111111111111111111111111",
            "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
            "commitment": "finalized", "search_transaction_history": True,
            "last_valid_block_height": 500,
            "finalized_block_height_a": 501, "finalized_block_height_b": 502,
            "finalized_slot_a": 700, "finalized_slot_b": 701,
            "checked_at": checked_at,
        }
        raw = reconciled(
            "confirmed_not_landed", signature="sig-never-landed", slot=700,
            observed_at=checked_at, meta_fee_lamports=0,
            priority_fee_lamports=0, jito_tip_paid_lamports=0,
            rent_deposit_lamports=0, rent_refund_lamports=0,
            not_landed_proof=proof,
            not_landed_proof_sha256=canonical_sha256(proof),
        )
        manifest = attempt_cost_from_reconcile(
            raw, trade_id="t1", attempt_id="a-not-landed",
            leg="sell", wallet="w", last_valid_block_height=500,
            recent_blockhash="11111111111111111111111111111111")
        self.assertEqual(manifest["status"], "confirmed_not_landed")
        self.assertEqual(manifest["signature"], "sig-never-landed")
        self.assertEqual(manifest["not_landed_proof"]["last_valid_block_height"], 500)

    def test_adapter_rejects_incomplete_and_seal_rejects_subset(self):
        with self.assertRaises(AttemptCostError):
            attempt_cost_from_reconcile(
                reconciled(attempt_cost_evidence_complete=False),
                trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        with self.assertRaises(AttemptCostError):
            attempt_cost_from_reconcile(
                reconciled(observed_at=None),
                trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        buy = attempt_cost_from_reconcile(
            reconciled(), trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        with self.assertRaises(AttemptCostError):
            seal_trade_cost_manifest(
                trade_id="t1", gross_pnl_lamports=0, attempt_manifest=[buy],
                expected_attempt_ids=["a1", "a2"], rent_loss_lamports=0,
                entry_notional_lamports=30_000_000)

    def test_locked_refundable_rent_is_not_deducted_as_realized_loss(self):
        buy = attempt_cost_from_reconcile(
            reconciled(rent_refund_lamports=0),
            trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        sealed = seal_trade_cost_manifest(
            trade_id="t1", gross_pnl_lamports=0, attempt_manifest=[buy],
            expected_attempt_ids=["a1"], rent_loss_lamports=0,
            entry_notional_lamports=30_000_000)
        self.assertEqual(sealed["rent_loss_lamports"], 0)
        self.assertEqual(sealed["rent_still_locked_lamports"], 2039280)
        with self.assertRaisesRegex(AttemptCostError, "rent_loss_requires_explicit_proof"):
            seal_trade_cost_manifest(
                trade_id="t1", gross_pnl_lamports=0, attempt_manifest=[buy],
                expected_attempt_ids=["a1"], rent_loss_lamports=2039280,
                entry_notional_lamports=30_000_000)


if __name__ == "__main__":
    unittest.main()

# CI retrigger: Android job flaky on unrelated change.
