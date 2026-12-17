import unittest

from collector.candidate_discovery import (
    assess_candidate, is_candidate_mint, block_stale_quote_asset_candidates,
    expire_stale_candidates, emit_candidate_wakeup, emit_trade_event_wakeup,
)


class TradeEventWakeupTests(unittest.TestCase):
    def test_wakeup_requires_both_runtime_and_confirmed_feed_flags(self):
        calls = []
        class FakeSocket:
            def __enter__(self): return self
            def __exit__(self, *exc): return False
            def setblocking(self, value): calls.append(("blocking", value))
            def sendto(self, payload, address): calls.append((payload, address))
        def factory(*args): return FakeSocket()
        base = {
            "PAPER_RUNTIME_WAKEUP_ENABLED": "true",
            "PAPER_RUNTIME_WAKEUP_HOST": "paper-runtime",
            "PAPER_RUNTIME_WAKEUP_PORT": "8091",
        }
        self.assertFalse(emit_trade_event_wakeup(1, environ=base, socket_factory=factory))
        enabled = {**base, "PAPER_TRADE_EVENT_FEED_ENABLED": "true"}
        self.assertTrue(emit_trade_event_wakeup(2, environ=enabled, socket_factory=factory))
        self.assertIn((b"confirmed_trade_events_committed", ("paper-runtime", 8091)), calls)

    def test_wakeup_is_disabled_for_zero_count_or_invalid_flags(self):
        env = {
            "PAPER_RUNTIME_WAKEUP_ENABLED": "true",
            "PAPER_TRADE_EVENT_FEED_ENABLED": "true",
        }
        self.assertFalse(emit_trade_event_wakeup(0, environ=env))
        self.assertFalse(emit_trade_event_wakeup(1, environ={**env, "PAPER_RUNTIME_WAKEUP_ENABLED": "yes"}))


class CandidateDiscoveryTests(unittest.TestCase):
    def test_quote_assets_are_never_discovered_as_token_candidates(self):
        self.assertFalse(is_candidate_mint("So11111111111111111111111111111111111111112"))
        self.assertFalse(is_candidate_mint("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"))
        self.assertTrue(is_candidate_mint("8QD88G1bSuig2NwVgcQsL8oKpQQyhkWGynxAqwgwpump"))

    def test_quote_asset_cleanup_blocks_old_rows_and_clears_authorization(self):
        class FakeConnection:
            def __init__(self):
                self.sql = ""
                self.args = None
            async def execute(self, sql, *args):
                self.sql = sql
                self.args = args

        connection = FakeConnection()
        import asyncio
        asyncio.run(block_stale_quote_asset_candidates(connection))
        self.assertIn("candidate_state='blocked'", connection.sql)
        self.assertIn("strategy_input_ready=FALSE", connection.sql)
        self.assertIn("entry_authorized=FALSE", connection.sql)
        self.assertIn("quote_asset_not_candidate", connection.sql)
        self.assertIn("So11111111111111111111111111111111111111112", connection.args[0])


    def test_expiration_preserves_explicit_quote_asset_blocks(self):
        class FakeConnection:
            async def execute(self, sql, *args):
                self.sql = sql
                self.args = args

        connection = FakeConnection()
        import asyncio
        asyncio.run(expire_stale_candidates(connection))
        self.assertIn("mint<>ALL($1::text[])", connection.sql)
        self.assertIn("So11111111111111111111111111111111111111112", connection.args[0])


    def test_incomplete_candidate_never_authorizes_entry(self):
        result = assess_candidate({})
        self.assertEqual(result["candidate_state"], "awaiting_evidence")
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])
        self.assertIn("fresh_market_snapshot", result["missing_evidence"])
        self.assertNotIn("rust_strategy_input_adapter", result["missing_evidence"])

    def test_complete_prefilter_routes_to_connected_rust_input_evaluator(self):
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 40, "launch_completeness": "complete",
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
        self.assertEqual(result["missing_evidence"], [])
        self.assertEqual(result["engine_handoff_reason"], "mandatory_evidence_complete")
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])

    def test_partial_checkpoint_candidate_can_reach_engine_handoff(self):
        # Production shape: checkpoints are partial with NULL risk/sell
        # fields by construction. That must not make awaiting_engine_input
        # unreachable (it disabled every hot-tier refresh keyed on it).
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 40, "launch_completeness": "complete",
            "checkpoint_completeness": "partial",
            "creator_sold_supply_pct": None, "related_wallet_sold_supply_pct": None,
            "top1_holder_pct": None, "top5_holder_pct": None, "top10_holder_pct": None,
            "sell_quote_available": None, "sell_quote_age_ms": None,
            "sell_depth_to_position_ratio": None, "sell_price_impact_pct": None,
            "graph_edge_count": 4, "graph_evidence_count": 8,
            "graph_latest_event_age_ms": 300000,
        }
        result = assess_candidate(row)
        self.assertEqual(result["candidate_state"], "awaiting_engine_input")
        self.assertEqual(result["missing_evidence"], [])
        self.assertFalse(result["entry_authorized"])

    def test_missing_graph_is_required_evidence_but_event_age_is_not(self):
        # Cumulative graph evidence: a quiet mint's newest event can be
        # older than 120 s without the graph being incomplete.
        result = assess_candidate({
            "graph_edge_count": 2, "graph_evidence_count": 4,
            "graph_latest_event_age_ms": 120001,
        })
        self.assertNotIn("fresh_onchain_wallet_graph", result["missing_evidence"])
        result = assess_candidate({"graph_edge_count": 0, "graph_evidence_count": 0})
        self.assertIn("fresh_onchain_wallet_graph", result["missing_evidence"])
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])

    def test_creator_or_holder_distribution_blocks_candidate(self):
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 40, "launch_completeness": "complete",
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

    def test_sell_quote_within_poller_cadence_routes_to_engine(self):
        # The Jupiter poller refreshes every 30 s, so a 15 s old quote is
        # fresh enough for preselection; the daemon re-validates with a
        # fresh quote before Enter.
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 40, "launch_completeness": "complete",
            "checkpoint_completeness": "complete",
            "creator_sold_supply_pct": "0", "related_wallet_sold_supply_pct": "0",
            "top1_holder_pct": "10", "top5_holder_pct": "25", "top10_holder_pct": "40",
            "sell_quote_available": True,
            "sell_quote_age_ms": 15_000, "sell_depth_to_position_ratio": 3,
            "sell_price_impact_pct": 2,
            "graph_edge_count": 4, "graph_evidence_count": 8, "graph_latest_event_age_ms": 500,
        }
        result = assess_candidate(row)
        self.assertEqual(result["candidate_state"], "awaiting_engine_input")
        self.assertEqual(result["missing_evidence"], [])
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])

    def test_sell_quote_beyond_poller_cadence_stays_awaiting_evidence(self):
        row = {
            "market_data_age_ms": 1000, "price_usd": "0.00001", "liquidity_usd": "10000",
            "dual_provider_flow_events": 12, "unique_buyers_5m": 5,
            "candles_1m_count": 40, "launch_completeness": "complete",
            "checkpoint_completeness": "complete",
            "creator_sold_supply_pct": "0", "related_wallet_sold_supply_pct": "0",
            "top1_holder_pct": "10", "top5_holder_pct": "25", "top10_holder_pct": "40",
            "sell_quote_available": True,
            "sell_quote_age_ms": 45_000, "sell_depth_to_position_ratio": 3,
            "sell_price_impact_pct": 2,
            "graph_edge_count": 4, "graph_evidence_count": 8, "graph_latest_event_age_ms": 500,
        }
        result = assess_candidate(row)
        self.assertEqual(result["candidate_state"], "awaiting_evidence")
        self.assertIn("fresh_exit_quote_depth_and_impact", result["missing_evidence"])
        self.assertFalse(result["strategy_input_ready"])
        self.assertFalse(result["entry_authorized"])

    def test_stale_market_and_unreconciled_flow_are_missing(self):
        result = assess_candidate({
            "market_data_age_ms": 90000, "price_usd": "1", "liquidity_usd": "10000",
            "dual_provider_flow_events": 1, "unique_buyers_5m": 1,
        })
        self.assertIn("fresh_market_snapshot", result["missing_evidence"])
        self.assertIn("dual_provider_reconciled_flow", result["missing_evidence"])


    def test_candidate_wakeup_disabled_by_default_and_for_empty_batches(self):
        calls = []
        def factory(*args):
            calls.append(args)
            raise AssertionError("socket must not be opened")
        self.assertFalse(emit_candidate_wakeup(3, environ={}, socket_factory=factory))
        self.assertFalse(emit_candidate_wakeup(0, environ={"PAPER_RUNTIME_WAKEUP_ENABLED":"true"}, socket_factory=factory))
        self.assertEqual(calls, [])

    def test_candidate_wakeup_sends_constant_advisory_datagram(self):
        from collector.candidate_discovery import WAKEUP_PAYLOAD
        calls = []
        class FakeSocket:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def setblocking(self, value): calls.append(("blocking", value))
            def sendto(self, payload, address): calls.append(("sendto", payload, address))
        def factory(*args):
            calls.append(("socket", args))
            return FakeSocket()
        self.assertTrue(emit_candidate_wakeup(2, environ={
            "PAPER_RUNTIME_WAKEUP_ENABLED":"true",
            "PAPER_RUNTIME_WAKEUP_HOST":"paper-runtime",
            "PAPER_RUNTIME_WAKEUP_PORT":"8091",
        }, socket_factory=factory))
        self.assertIn(("sendto", WAKEUP_PAYLOAD, ("paper-runtime", 8091)), calls)

    def test_candidate_wakeup_invalid_port_fails_without_network_io(self):
        calls = []
        self.assertFalse(emit_candidate_wakeup(1, environ={
            "PAPER_RUNTIME_WAKEUP_ENABLED":"true",
            "PAPER_RUNTIME_WAKEUP_HOST":"paper-runtime",
            "PAPER_RUNTIME_WAKEUP_PORT":"70000",
        }, socket_factory=lambda *args: calls.append(args)))
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
