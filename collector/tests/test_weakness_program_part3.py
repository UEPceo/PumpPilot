import unittest
from decimal import Decimal
from unittest.mock import AsyncMock, patch

from collector.all_in_cost_model import (
    AttemptCostError, attempt_cost_from_reconcile, confirm_and_persist_not_landed_attempt,
    seal_trade_cost_manifest, validate_attempt_cost,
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
        self.assertEqual(sealed["net_lamports"], 1_000_000 - 31000)
        self.assertEqual(len(sealed["manifest_digest"]), 64)

    def test_confirmed_not_landed_adapter_requires_dual_rpc_expiry_proof(self):
        import hashlib, json
        proof = {
            "provider_a": "a.example", "provider_b": "b.example",
            "signature": "sig-not-landed", "status_a": None, "status_b": None,
            "last_valid_block_height": 500,
            "finalized_block_height_a": 501, "finalized_block_height_b": 502,
            "finalized_slot_a": 600, "finalized_slot_b": 601,
            "checked_at": "2026-12-20T12:00:00Z",
        }
        proof_digest = hashlib.sha256(json.dumps(
            proof, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")).hexdigest()
        row = attempt_cost_from_reconcile({
            "attempt_status": "confirmed_not_landed", "signature": "sig-not-landed",
            "slot": 600, "observed_at": proof["checked_at"],
            "provider_count": 2, "provider_agreement": True,
            "dual_rpc_reconciled": True, "attempt_cost_evidence_complete": True,
            "not_landed_proof": proof,
            "not_landed_proof_sha256": proof_digest,
            "meta_fee_lamports": 0, "priority_fee_lamports": 0,
            "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
            "rent_refund_lamports": 0,
        }, trade_id="t1", attempt_id="a-not-landed", leg="sell", wallet="w")
        self.assertEqual(validate_attempt_cost(row).cash_cost_lamports, 0)
        row["not_landed_proof"]["provider_b"] = "tampered.example"
        with self.assertRaisesRegex(AttemptCostError, "not_landed_proof_digest_invalid"):
            validate_attempt_cost(row)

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

    def test_seal_rejects_unresolved_rent(self):
        buy = attempt_cost_from_reconcile(
            reconciled(rent_refund_lamports=0),
            trade_id="t1", attempt_id="a1", leg="buy", wallet="w")
        with self.assertRaises(AttemptCostError):
            seal_trade_cost_manifest(
                trade_id="t1", gross_pnl_lamports=0, attempt_manifest=[buy],
                expected_attempt_ids=["a1"], rent_loss_lamports=0,
                entry_notional_lamports=30_000_000)
        sealed = seal_trade_cost_manifest(
            trade_id="t1", gross_pnl_lamports=0, attempt_manifest=[buy],
            expected_attempt_ids=["a1"], rent_loss_lamports=2039280,
            entry_notional_lamports=30_000_000)
        self.assertEqual(sealed["rent_loss_lamports"], 2039280)


class ConfirmNotLandedPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_persists_manifest_only_after_dual_rpc_proof(self):
        proof = {
            "provider_a": "a.example", "provider_b": "b.example",
            "signature": "sig-not-landed", "status_a": None, "status_b": None,
            "last_valid_block_height": 500,
            "finalized_block_height_a": 501, "finalized_block_height_b": 502,
            "finalized_slot_a": 600, "finalized_slot_b": 601,
            "checked_at": "2026-12-20T12:00:00Z",
        }
        import hashlib, json
        proof_digest = hashlib.sha256(json.dumps(
            proof, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")).hexdigest()
        reconciled = {
            "attempt_status": "confirmed_not_landed", "signature": "sig-not-landed",
            "slot": 600, "observed_at": proof["checked_at"],
            "provider_count": 2, "provider_agreement": True,
            "dual_rpc_reconciled": True, "attempt_cost_evidence_complete": True,
            "not_landed_proof": proof, "not_landed_proof_sha256": proof_digest,
            "meta_fee_lamports": 0, "priority_fee_lamports": 0,
            "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
            "rent_refund_lamports": 0,
        }
        class Conn:
            def __init__(self):
                self.calls = []
            async def execute(self, *args):
                self.calls.append(args)
        conn = Conn()
        with patch("collector.live_rpc.confirm_not_landed_on_two_rpcs",
                   new=AsyncMock(return_value=reconciled)) as producer:
            manifest = await confirm_and_persist_not_landed_attempt(
                conn, session=object(), rpc_a=object(), rpc_b=object(),
                signature="sig-not-landed", last_valid_block_height=500,
                trade_id="t1", attempt_id="a1", leg="sell", wallet="w",
            )
        producer.assert_awaited_once()
        self.assertEqual(len(conn.calls), 1)
        self.assertEqual(manifest["status"], "confirmed_not_landed")
        self.assertEqual(manifest["evidence_sha256"], conn.calls[0][5])


if __name__ == "__main__":
    unittest.main()

# CI retrigger: Android job flaky on unrelated change.
