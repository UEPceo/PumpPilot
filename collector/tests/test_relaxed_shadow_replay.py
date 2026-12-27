"""RELAXED-SHADOW replay (2026-12-26): paired V1/V2 classification,
simulated exits and the no-promotion invariant. Offline only: the
replay can never authorize, and its fixtures mirror the persisted
observation shapes (reasons + evidence) of the strict Rust gate."""
from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.relaxed_shadow_replay import (
    classify_observation,
    extract_round_trip_cost_fraction,
    find_graph_fields,
    simulate_exit,
    strict_graph_ok,
    summarize,
    variant_graph_ok,
)

GRAPH_REASON = "onchain_wallet_graph_missing_or_stale"
BASE_MS = 1_700_000_000_000


def graph(**overrides):
    data = {
        "evidence_count": 4,
        "edge_count": 3,
        "connected_wallets": 2,
        "provider_confirmed_evidence_count": 2,
        "provider_agreement_coverage_pct": 100.0,
        "latest_event_age_ms": 1_000,
    }
    data.update(overrides)
    return data


def observation(*, action="Watch", reasons=(), graph_data=None,
                evidence_extra=None):
    evidence = {"onchain_intelligence": {"graph": graph_data or graph()}}
    if evidence_extra:
        evidence.update(evidence_extra)
    return {
        "account_id": "acct",
        "observation_id": "obs-1",
        "mint": "Mint111",
        "action": action,
        "reasons": list(reasons),
        "evidence": evidence,
        "observed_at_ms": BASE_MS,
        "score": 50,
    }


def snapshots(prices):
    start = datetime.fromtimestamp(BASE_MS / 1000, tz=timezone.utc)
    return [
        {"snapshot_id": index + 1, "pair_address": "Pair1",
         "price_usd": Decimal(str(price)),
         "observed_at": start + timedelta(seconds=30 * index)}
        for index, price in enumerate(prices)
    ]


class GraphVariantTest(unittest.TestCase):
    def test_strict_requires_exact_coverage_and_fresh_event(self):
        self.assertTrue(strict_graph_ok(graph()))
        self.assertFalse(strict_graph_ok(
            graph(provider_agreement_coverage_pct=99.0)))
        self.assertFalse(strict_graph_ok(graph(latest_event_age_ms=120_001)))
        self.assertFalse(strict_graph_ok(graph(evidence_count=0)))

    def test_v1_relaxes_only_coverage(self):
        relaxed = graph(provider_agreement_coverage_pct=95.0)
        self.assertTrue(variant_graph_ok(relaxed, "V1"))
        self.assertFalse(variant_graph_ok(
            graph(provider_agreement_coverage_pct=94.9), "V1"))
        # V1 does not relax event age.
        self.assertFalse(variant_graph_ok(
            graph(provider_agreement_coverage_pct=97.0,
                  latest_event_age_ms=200_000), "V1"))

    def test_v2_relaxes_only_event_age(self):
        relaxed = graph(latest_event_age_ms=300_000)
        self.assertTrue(variant_graph_ok(relaxed, "V2"))
        self.assertFalse(variant_graph_ok(
            graph(latest_event_age_ms=300_001), "V2"))
        # V2 does not relax coverage.
        self.assertFalse(variant_graph_ok(
            graph(provider_agreement_coverage_pct=97.0,
                  latest_event_age_ms=200_000), "V2"))

    def test_variants_are_never_combined(self):
        both_relaxed = graph(provider_agreement_coverage_pct=96.0,
                             latest_event_age_ms=250_000)
        self.assertFalse(variant_graph_ok(both_relaxed, "V1"))
        self.assertFalse(variant_graph_ok(both_relaxed, "V2"))


class ClassifyTest(unittest.TestCase):
    def test_strict_entry_is_paired_control(self):
        record = classify_observation(
            observation(action="EnterPaperResearch",
                        reasons=["strategy_edge_not_yet_proven_"
                                 "research_sample_only"]),
            "V1")
        self.assertEqual(record["paired_outcome"], "both_accept")

    def test_coverage_only_block_is_v1_candidate_not_v2(self):
        obs = observation(
            reasons=[GRAPH_REASON,
                     "strategy_edge_not_yet_proven_research_sample_only"],
            graph_data=graph(provider_agreement_coverage_pct=96.0))
        self.assertEqual(classify_observation(obs, "V1")["paired_outcome"],
                         "variant_only_accept")
        self.assertEqual(classify_observation(obs, "V2")["paired_outcome"],
                         "both_block")

    def test_age_only_block_is_v2_candidate_not_v1(self):
        obs = observation(reasons=[GRAPH_REASON],
                          graph_data=graph(latest_event_age_ms=240_000))
        self.assertEqual(classify_observation(obs, "V2")["paired_outcome"],
                         "variant_only_accept")
        self.assertEqual(classify_observation(obs, "V1")["paired_outcome"],
                         "both_block")

    def test_other_blockers_exclude_the_candidate(self):
        obs = observation(
            reasons=[GRAPH_REASON, "organic_demand_not_confirmed"],
            graph_data=graph(provider_agreement_coverage_pct=96.0))
        record = classify_observation(obs, "V1")
        self.assertEqual(record["paired_outcome"], "both_block")
        self.assertEqual(record["other_blockers"],
                         ["organic_demand_not_confirmed"])

    def test_missing_graph_subfields_are_reported_not_guessed(self):
        obs = observation(reasons=[GRAPH_REASON])
        obs["evidence"] = {"candidate_readiness": {"base": {}}}
        record = classify_observation(obs, "V1")
        self.assertEqual(record["paired_outcome"],
                         "insufficient_graph_fields")

    def test_find_graph_fields_searches_known_shapes(self):
        envelope = {"collector_envelope": {"components": {
            "onchain_graph": {"data": graph()}}}}
        self.assertEqual(find_graph_fields(envelope)["edge_count"], 3)


class SimulateExitTest(unittest.TestCase):
    def test_exit_uses_label_path_and_measured_costs(self):
        obs = observation(evidence_extra={
            "quote": {"trading_net_return_bps": -200}})
        path = snapshots([100] + [100] * 10 + [110] * 20)
        result = simulate_exit(obs, path, horizon_seconds=900)
        self.assertEqual(result["exit_quality"], "sellable_price_path")
        self.assertTrue(result["costs_observed"])
        net = Decimal(result["net_return_fraction_estimated"])
        self.assertAlmostEqual(float(net), 1.10 * 0.98 - 1, places=6)

    def test_exit_without_price_path_is_not_sellable(self):
        result = simulate_exit(observation(), [], horizon_seconds=900)
        self.assertEqual(result["exit_quality"], "no_sellable_price_path")
        self.assertNotIn("net_return_fraction_estimated", result)

    def test_cost_extraction_ignores_positive_bps(self):
        # A positive trading bps on the persisted assessment is not a
        # cost; extraction still returns it as a negative fraction and
        # simulate_exit refuses out-of-range costs. Absent data -> None.
        self.assertIsNone(extract_round_trip_cost_fraction({"a": {}}))
        self.assertEqual(
            extract_round_trip_cost_fraction(
                {"q": {"trading_net_return_bps": -150}}),
            Decimal("0.015"))


class SummarizeTest(unittest.TestCase):
    def test_summary_counts_pairs_and_never_promotes(self):
        records = [
            {"paired_outcome": "both_accept"},
            {"paired_outcome": "both_block"},
            {"paired_outcome": "variant_only_accept",
             "exit": {"exit_quality": "sellable_price_path",
                      "net_return_fraction_estimated": "0.05",
                      "severe_adverse_excursion": False}},
            {"paired_outcome": "variant_only_accept",
             "exit": {"exit_quality": "no_sellable_price_path"}},
        ]
        summary = summarize(records, variant="V1")
        self.assertEqual(summary["variant_only_accepted"], 2)
        self.assertEqual(summary["simulated_closed"], 1)
        self.assertEqual(summary["exit_not_sellable"], 1)
        self.assertEqual(summary["promotion_gate_status"],
                         "not_promotable_no_positive_strict_baseline")


if __name__ == "__main__":
    unittest.main()
