import unittest

from collector.candidate_discovery import assess_candidate


class CandidateDiscoveryTests(unittest.TestCase):
    def test_incomplete_candidate_never_authorizes_entry(self):
        result = assess_candidate({})
        self.assertEqual(result["candidate_state"], "awaiting_evidence")
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])
        self.assertNotIn("rust_strategy_input_adapter", result["missing_evidence"])

    def test_complete_prefilter_is_ready_for_rust_evaluation_but_never_authorizes_entry(self):
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 24, "launch_completeness": "complete",
            "checkpoint_completeness": "complete",
            "creator_sold_supply_pct": "0", "related_wallet_sold_supply_pct": "0",
            "top1_holder_pct": "10", "top5_holder_pct": "25", "top10_holder_pct": "40",
            "sell_quote_available": True,
            "sell_quote_age_ms": 1000, "sell_depth_to_position_ratio": 3,
            "sell_price_impact_pct": 2,
            "graph_edge_count": 4, "graph_evidence_count": 8, "graph_latest_event_age_ms": 500,
        }
        result = assess_candidate(row)
        self.assertEqual(result["candidate_state"], "awaiting_engine_input")
        self.assertGreaterEqual(result["preselection_score"], 70)
        self.assertEqual(result["missing_evidence"], [])\n        self.assertFalse(result["strategy_input_ready"])\n        self.assertFalse(result["entry_authorized"])
        self.assertFalse(result["entry_authorized"])

    def test_missing_or_stale_graph_is_required_evidence(self):
        result = assess_candidate({
            "graph_edge_count": 2, "graph_evidence_count": 4,
            "graph_latest_event_age_ms": 120001,
        })
        self.assertIn("fresh_onchain_wallet_graph", result["missing_evidence"])
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])

    def test_creator_or_holder_distribution_blocks_candidate(self):
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 24, "launch_completeness": "complete",
            "checkpoint_completeness": "complete",
            "creator_sold_supply_pct": "0", "related_wallet_sold_supply_pct": "0",
            "top1_holder_pct": "25", "top5_holder_pct": "55", "top10_holder_pct": "70",
            "sell_quote_available": True, "sell_quote_age_ms": 1000,
            "sell_depth_to_position_ratio": 3, "sell_price_impact_pct": 2,
        }
        result = assess_candidate(row)
        self.assertEqual(result["candidate_state"], "blocked")
        self.assertIn("holder_concentration_above_preselection_limits", result["missing_evidence"])
        self.assertFalse(result["entry_authorized"])

    def test_stale_market_and_unreconciled_flow_are_missing(self):
        result = assess_candidate({
            "market_data_age_ms": 90000, "price_usd": "1", "liquidity_usd": "10000",
            "dual_provider_flow_events": 1, "unique_buyers_5m": 1,
        })
        self.assertIn("fresh_market_snapshot", result["missing_evidence"])
        self.assertIn("dual_provider_reconciled_flow", result["missing_evidence"])


if __name__ == "__main__":
    unittest.main()
