"""Measured failure-rate publication tests (design P-D, section 3.6).

Sealed manifests are fabricated through the real sealing path
(``attempt_cost_from_reconcile`` + ``seal_trade_cost_manifest``), so
the publication is measured over exactly the artefacts production
sealing produces. Below 30 manifests no prior is published and the
declared q stays in force; at 30, the measured prior is accepted by
``ex_ante_failure_cost_lamports`` only with complete, consistent
provenance.
"""
import math
import unittest

from collector.all_in_cost_model import (
    AttemptCostError, attempt_cost_from_reconcile,
    ex_ante_failure_cost_lamports, seal_trade_cost_manifest,
)
from collector.cost_manifest_publication import (
    CostPublicationError, publish_measured_failure_rate, wilson_interval,
)


def reconciled(status="confirmed_success", **overrides):
    base = {
        "status": status, "signature": "sig-" + status, "slot": 123,
        "observed_at": "2026-12-29T12:00:00Z",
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


def failed_reconciled(signature):
    return reconciled(
        "confirmed_failure", signature=signature,
        jito_tip_paid_lamports=0,
        jito_tip_source="finalized_failed_transaction_atomic_rollback",
        rent_deposit_lamports=0, rent_refund_lamports=0,
        rent_source="finalized_failed_transaction_atomic_rollback",
        transaction_error={"InstructionError": [0, "Custom"]})


def sealed_trade(index, *, with_failure=False):
    trade_id = f"trade-{index:03d}"
    attempts = [
        attempt_cost_from_reconcile(
            reconciled(signature=f"sig-{index}-buy"),
            trade_id=trade_id, attempt_id=f"{trade_id}-buy",
            leg="buy", wallet="w"),
    ]
    if with_failure:
        attempts.append(attempt_cost_from_reconcile(
            failed_reconciled(f"sig-{index}-fail"),
            trade_id=trade_id, attempt_id=f"{trade_id}-fail",
            leg="sell", wallet="w"))
    attempts.append(attempt_cost_from_reconcile(
        reconciled(signature=f"sig-{index}-sell"),
        trade_id=trade_id, attempt_id=f"{trade_id}-sell",
        leg="sell", wallet="w"))
    return seal_trade_cost_manifest(
        trade_id=trade_id, gross_pnl_lamports=500_000,
        attempt_manifest=attempts,
        expected_attempt_ids=[a["attempt_id"] for a in attempts],
        rent_loss_lamports=0, entry_notional_lamports=30_000_000)


def sealed_set(count, *, failures_in_first=6):
    return [
        sealed_trade(i, with_failure=i < failures_in_first)
        for i in range(count)
    ]


class PublicationTests(unittest.TestCase):
    def test_below_threshold_publishes_counts_without_prior(self):
        publication = publish_measured_failure_rate(sealed_set(29))
        self.assertEqual(publication["status"], "insufficient_sealed_manifests")
        self.assertIsNone(publication["prior"])
        self.assertEqual(publication["sealed_manifest_count"], 29)
        self.assertEqual(publication["landed_failures"], 6)
        self.assertEqual(publication["landed_attempts"], 29 * 2 + 6)

    def test_at_threshold_publishes_measured_prior(self):
        publication = publish_measured_failure_rate(sealed_set(30))
        self.assertEqual(publication["status"], "measured")
        prior = publication["prior"]
        self.assertIsNotNone(prior)
        self.assertEqual(prior["prior_id"], "measured_failure_prior_v1")
        self.assertEqual(prior["source"], "measured_sealed_manifests")
        self.assertAlmostEqual(prior["q"], 6 / 66, places=15)
        self.assertLessEqual(prior["wilson_low"], prior["q"])
        self.assertLessEqual(prior["q"], prior["wilson_high"])
        self.assertEqual(len(publication["manifest_digests"]), 30)

    def test_measured_prior_drives_ex_ante_cost(self):
        prior = publish_measured_failure_rate(sealed_set(30))["prior"]
        cost = ex_ante_failure_cost_lamports(
            signature_fee_lamports=10_000, priority_fee_lamports=5_000,
            prior=prior)
        expected = math.ceil((6 / 66) / (1 - 6 / 66) * 15_000)
        self.assertEqual(cost, expected)

    def test_measured_prior_with_weak_provenance_is_rejected(self):
        prior = publish_measured_failure_rate(sealed_set(30))["prior"]
        for mutation in (
            {"sealed_manifest_count": 29},
            {"q": 0.5},
            {"wilson_high": 0.01},
            {"prior_id": "measured_failure_prior_v9"},
            {"publication_digest": ""},
        ):
            forged = {**prior, **mutation}
            with self.assertRaises(AttemptCostError):
                ex_ante_failure_cost_lamports(
                    signature_fee_lamports=10_000, priority_fee_lamports=0,
                    prior=forged)

    def test_declared_prior_still_accepted(self):
        cost = ex_ante_failure_cost_lamports(
            signature_fee_lamports=10_000, priority_fee_lamports=0,
            prior={"q": 0.10, "prior_id": "declared_failure_prior_v1",
                   "source": "declared_prior"})
        self.assertEqual(cost, math.ceil(0.10 / 0.90 * 10_000))

    def test_tampered_or_duplicate_manifests_are_rejected(self):
        manifests = sealed_set(30)
        tampered = [dict(m) for m in manifests]
        tampered[0]["failed_count"] = 99
        with self.assertRaises(CostPublicationError):
            publish_measured_failure_rate(tampered)
        with self.assertRaises(CostPublicationError):
            publish_measured_failure_rate(manifests + [manifests[0]])

    def test_wilson_interval_bounds(self):
        low, high = wilson_interval(0, 40)
        self.assertEqual(low, 0.0)
        self.assertGreater(high, 0.0)
        low, high = wilson_interval(40, 40)
        self.assertLess(low, 1.0)
        self.assertEqual(high, 1.0)
        with self.assertRaises(CostPublicationError):
            wilson_interval(0, 0)


if __name__ == "__main__":
    unittest.main()
