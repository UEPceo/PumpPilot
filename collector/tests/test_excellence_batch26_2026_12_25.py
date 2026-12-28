"""Batch 26: audit true-deficiency closures (25 Dec 2026)."""
from __future__ import annotations

import unittest

from collector.decode_config import validate_collector_commitment
from collector.economic_contract import (
    TOKEN_2022_ATA_RENT_RESERVE_LAMPORTS, economic_contract,
    post_buy_sell_proof, rent_assessment)
from collector.latency_aggregation import (
    SPAN_REGISTRY, aggregate_curve_mirror_shadow,
    aggregate_latency_traces)
from collector.publicnode_yellowstone import (
    ConfirmedSignatureConflictTracker, build_subscribe_request)
from collector.pumpfun_curve_quotes import CurveState, quote_curve_net_round_trip
from collector.pumpfun_net_quote import (
    FeeScheduleEvidence, PumpFeeRates, TokenProgram)
from collector.stateful_evidence_dry import dry_stateful_evidence_assessment
from collector.yellowstone_stream_metrics import YellowstoneStreamWindow


class EconomicContractTests(unittest.TestCase):
    def test_legacy_rent_exact_token2022_reserve_not_exact(self):
        legacy = rent_assessment("spl_token")
        self.assertTrue(legacy["rent_exact"])
        self.assertEqual(legacy["ata_rent_deposit_lamports"], 2_039_280)
        t22 = rent_assessment("token_2022")
        self.assertFalse(t22["rent_exact"])
        self.assertFalse(t22["rent_complete"])
        self.assertTrue(t22["cash_reserve_complete"])
        self.assertEqual(
            t22["ata_rent_deposit_lamports"],
            TOKEN_2022_ATA_RENT_RESERVE_LAMPORTS)
        self.assertIsNone(t22["rent_recoverable_if_closed_lamports"])
        unknown = rent_assessment(None)
        self.assertFalse(unknown["rent_exact"])

    def test_contract_never_observed(self):
        contract = economic_contract(
            {"buy_network_fee_lamports": 5000}, token_program="token_2022")
        self.assertEqual(
            contract["cost_basis"], "quote_estimate_not_observed")
        self.assertFalse(contract["observed_complete"])
        self.assertFalse(contract["execution_ready"])
        self.assertFalse(contract["cash_requirements_complete"])
        self.assertIn(
            "sell_jito_tip_lamports", contract["missing_chain_components"])

    def test_post_buy_proof_continuity(self):
        proof = post_buy_sell_proof(
            pre_buy_quote_reserve=100, pre_buy_token_reserve=1000,
            post_buy_quote_reserve=110, post_buy_token_reserve=900,
            tokens_received_raw=90, sell_token_input_raw=90,
            sell_quote_gross_lamports=9,
            real_quote_reserve_after_buy=50)
        self.assertTrue(proof["state_continuity_verified"])
        bad = post_buy_sell_proof(
            pre_buy_quote_reserve=100, pre_buy_token_reserve=1000,
            post_buy_quote_reserve=110, post_buy_token_reserve=900,
            tokens_received_raw=90, sell_token_input_raw=91,
            sell_quote_gross_lamports=9)
        self.assertFalse(bad["state_continuity_verified"])


class CurveQuoteContractTests(unittest.TestCase):
    def _quote(self, program):
        state = CurveState(
            mint="mint", address="curve", slot=100,
            virtual_token_reserves=1_000_000_000,
            virtual_quote_reserves=10_000_000_000,
            real_token_reserves=900_000_000,
            real_quote_reserves=9_000_000_000,
            token_total_supply=1_000_000_000,
            complete=False, creator="creator", quote_mint=None)
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=0, token_program=program,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=99, observed_slot=100, max_slot_age=2)
        return quote_curve_net_round_trip(
            state, 100_000_000, (schedule, PumpFeeRates(100, 50, 20), {}),
            buy_network_fee_lamports=5000, sell_network_fee_lamports=5000,
            buy_priority_fee_lamports=0, sell_priority_fee_lamports=0,
            buy_jito_tip_lamports=0, sell_jito_tip_lamports=0)

    def test_token2022_curve_quote_reserves_rent_and_proves_sell(self):
        payload = self._quote(TokenProgram.TOKEN_2022)
        chain = payload["chain_costs"]
        self.assertEqual(
            chain["buy_ata_rent_deposit_lamports"],
            TOKEN_2022_ATA_RENT_RESERVE_LAMPORTS)
        self.assertFalse(chain["rent_exact"])
        self.assertIsNone(chain["rent_recoverable_lamports"])
        self.assertTrue(chain["cash_requirements_complete"])
        self.assertFalse(
            payload["economic_contract"]["observed_complete"])
        proof = payload["post_buy_sell_proof"]
        self.assertEqual(proof["sell_priced_on"], "post_buy_state")
        self.assertTrue(proof["state_continuity_verified"])
        self.assertFalse(payload["execution_ready"])

    def test_legacy_curve_quote_rent_exact(self):
        payload = self._quote(TokenProgram.LEGACY)
        self.assertTrue(payload["chain_costs"]["rent_exact"])
        self.assertEqual(
            payload["chain_costs"]["buy_ata_rent_deposit_lamports"],
            2_039_280)


class DryStatefulEvidenceTests(unittest.TestCase):
    def test_no_evidence_never_authorizes(self):
        result = dry_stateful_evidence_assessment(None)
        self.assertFalse(result["execution_ready"])
        self.assertEqual(
            result["producer_authenticity"],
            "missing_authenticated_producer")
        self.assertIn(
            "authenticated_stateful_producer_missing", result["reasons"])
        self.assertFalse(result["transaction_built"])
        self.assertFalse(result["network_broadcast"])


class TemporalIntegrityTests(unittest.TestCase):
    def test_commitment_confirmed_only(self):
        self.assertEqual(validate_collector_commitment(None), "confirmed")
        self.assertEqual(
            validate_collector_commitment(" Confirmed "), "confirmed")
        with self.assertRaises(ValueError):
            validate_collector_commitment("processed")

    def test_confirmed_signature_conflict_tracker(self):
        tracker = ConfirmedSignatureConflictTracker(
            capacity=4, ttl_seconds=60)
        self.assertEqual(tracker.observe("sig", 100, 1, now=0.0), "new")
        self.assertEqual(
            tracker.observe("sig", 100, 1, now=1.0), "duplicate")
        self.assertEqual(
            tracker.observe("sig", 101, 1, now=2.0), "conflict")
        self.assertEqual(
            tracker.observe("sig", 100, 1, now=3.0), "conflict")
        self.assertEqual(tracker.conflicts, 2)

    def test_slot_parent_dead_and_status_high_water(self):
        metrics = YellowstoneStreamWindow(interval_seconds=10**9)
        metrics.record_stream_connected(now=0.0)
        metrics.record_slot_update(100, 1, now=0.0, parent=99)
        # Finalized trailing confirmed is not a regression.
        metrics.record_slot_update(98, 2, now=0.1, parent=97)
        self.assertEqual(metrics.slot_regressions, 0)
        metrics.record_slot_update(101, 1, now=0.2, parent=101)
        self.assertEqual(metrics.slot_parent_regressions, 1)
        metrics.record_slot_update(102, 6, now=0.3, parent=101, dead=True)
        self.assertEqual(metrics.slot_dead_updates, 1)

    def test_from_slot_request_validation(self):
        request = build_subscribe_request(["prog"], from_slot=12345)
        self.assertEqual(request.from_slot, 12345)
        plain = build_subscribe_request(["prog"])
        self.assertFalse(plain.HasField("from_slot"))
        with self.assertRaises(ValueError):
            build_subscribe_request(["prog"], from_slot=0)


class LatencyRegistryTests(unittest.TestCase):
    def test_span_completeness_denominators(self):
        result = aggregate_latency_traces(
            [{"trace_id": "a", "collector_server_duration_ms": 5,
              "collector_request_to_decision_us": 100}],
            generated_at_ms=1000)
        self.assertIn("T5", SPAN_REGISTRY)
        completeness = result["span_completeness"]
        self.assertEqual(completeness["T6"]["present"], 1)
        self.assertEqual(completeness["T6"]["denominator"], 1)
        # T2-T5 anchors landed with migration 166 (latency census,
        # 2026-12-28): instants persisted on collector_raw_notifications.
        self.assertEqual(
            completeness["T5"]["status"], "canonical_commit_persisted")
        self.assertEqual(
            completeness["T3"]["status"], "instant_persisted")
        self.assertEqual(
            completeness["T0"]["status"], "unavailable_no_anchor")

    def test_curve_mirror_shadow_comparable_and_exclusions(self):
        rows = [
            {"curve_mirror_round_trip": {
                "status": "indicative", "slot": 100, "age_slots": 1,
                "input_lamports": 30_000_000, "tokens_out_raw": 1010,
                "net_sell_lamports": 29_000_000},
             "pumpfun_curve_quote": {
                "provider_quorum": True, "fee_schedule_complete": True,
                "slot": 101, "quote_size_lamports": 30_000_000,
                "net_quote": {"tokens_received_raw": 1000,
                              "sell_quote_net_lamports": 29_100_000}}},
            {"curve_mirror_round_trip": {"status": "stale",
                                         "age_slots": 40},
             "pumpfun_curve_quote": None},
            {"curve_mirror_round_trip": None, "pumpfun_curve_quote": None},
        ]
        result = aggregate_curve_mirror_shadow(rows)
        self.assertEqual(result["comparable_count"], 1)
        self.assertEqual(result["status_counts"]["stale"], 1)
        self.assertEqual(result["status_counts"]["null"], 1)
        self.assertAlmostEqual(
            result["tokens_out_error"]["signed_bps"]["p50"], 100.0)
        self.assertFalse(result["execution_ready"])


if __name__ == "__main__":
    unittest.main()
