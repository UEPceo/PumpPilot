import unittest

from collector.candidate_discovery import (
    HOT_ELIGIBILITY_COUNTS_SQL, HOT_LEASE_MINUTES, HOT_ROUTER_SQL,
    HOT_SET_MAX, MATURITY_AGE_MINUTES, MATURITY_CANDLES_1M,
    MATURITY_LEASE_BUFFER_MINUTES, MATURITY_NEAR_CANDLES_1M,
    MATURITY_REACHABLE_SQL, MATURITY_REACHABLE_WITHIN_MINUTES,
    assess_candidate, is_candidate_mint, block_stale_quote_asset_candidates,
    expire_stale_candidates, emit_candidate_wakeup, emit_trade_event_wakeup,
    wakeup_hosts,
    maturity_reachable_sql, route_hot_candidates,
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
            async def execute(self, sql, *args, **kwargs):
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
            async def execute(self, sql, *args, **kwargs):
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


    def test_wakeup_hosts_multi_destination_and_fallback(self):
        self.assertEqual(
            wakeup_hosts({"PAPER_RUNTIME_WAKEUP_HOSTS":
                          "paper-runtime, paper-runtime-research,paper-runtime"}),
            ["paper-runtime", "paper-runtime-research"])
        # Empty HOSTS falls back to the single HOST, then the default.
        self.assertEqual(
            wakeup_hosts({"PAPER_RUNTIME_WAKEUP_HOSTS": "  ",
                          "PAPER_RUNTIME_WAKEUP_HOST": "custom-runtime"}),
            ["custom-runtime"])
        self.assertEqual(wakeup_hosts({}), ["paper-runtime"])
        # Invalid lists send nothing rather than guessing a destination.
        for raw in ("a,,b", "a b,c", ",".join(f"h{i}" for i in range(9))):
            self.assertEqual(
                wakeup_hosts({"PAPER_RUNTIME_WAKEUP_HOSTS": raw}), [])

    def test_candidate_wakeup_sends_to_every_configured_host(self):
        calls = []
        class FakeSocket:
            def __enter__(self): return self
            def __exit__(self, *exc): return False
            def setblocking(self, value): pass
            def sendto(self, payload, address): calls.append((payload, address))
        env = {
            "PAPER_RUNTIME_WAKEUP_ENABLED": "true",
            "PAPER_RUNTIME_WAKEUP_HOSTS": "paper-runtime,paper-runtime-research",
            "PAPER_RUNTIME_WAKEUP_HOST": "ignored-fallback",
            "PAPER_RUNTIME_WAKEUP_PORT": "8091",
        }
        self.assertTrue(emit_candidate_wakeup(
            2, environ=env, socket_factory=lambda *a: FakeSocket()))
        self.assertEqual(
            [address for _payload, address in calls],
            [("paper-runtime", 8091), ("paper-runtime-research", 8091)])

    def test_wakeup_one_host_down_still_wakes_the_spender(self):
        calls = []
        class FakeSocket:
            def __enter__(self): return self
            def __exit__(self, *exc): return False
            def setblocking(self, value): pass
            def sendto(self, payload, address):
                if address[0] == "paper-runtime":
                    raise OSError("unreachable")
                calls.append((payload, address))
        env = {
            "PAPER_RUNTIME_WAKEUP_ENABLED": "true",
            "PAPER_TRADE_EVENT_FEED_ENABLED": "true",
            "PAPER_RUNTIME_WAKEUP_HOSTS": "paper-runtime,paper-runtime-research",
        }
        self.assertTrue(emit_trade_event_wakeup(
            1, environ=env, socket_factory=lambda *a: FakeSocket()))
        self.assertEqual(
            calls,
            [(b"confirmed_trade_events_committed",
              ("paper-runtime-research", 8091))])
        # Every destination down: honestly report no wakeup sent.
        env["PAPER_RUNTIME_WAKEUP_HOSTS"] = "paper-runtime"
        self.assertFalse(emit_trade_event_wakeup(
            1, environ=env, socket_factory=lambda *a: FakeSocket()))


class HotSetRouterTests(unittest.TestCase):
    def test_hot_set_capacity_constants(self):
        # Authority refresh sustains ~2 mints/min against a 120 s freshness
        # bound: 2/min x 120 s = 4 simultaneously fresh mints.
        self.assertEqual(HOT_SET_MAX, 2)
        self.assertEqual(HOT_LEASE_MINUTES, 8)

    def test_maturity_reachable_predicate_constants_and_shape(self):
        # 35 candles / 35 minutes is the unchanged evidence bar; the
        # near clause only admits mints that mature inside the
        # 8-minute lease with a 2-minute buffer (within 6m, >=29
        # candles already).
        self.assertEqual(MATURITY_CANDLES_1M, 35)
        self.assertEqual(MATURITY_AGE_MINUTES, 35)
        self.assertEqual(MATURITY_LEASE_BUFFER_MINUTES, 2)
        self.assertEqual(MATURITY_REACHABLE_WITHIN_MINUTES,
                         HOT_LEASE_MINUTES - MATURITY_LEASE_BUFFER_MINUTES)
        self.assertEqual(MATURITY_NEAR_CANDLES_1M, 29)
        sql = MATURITY_REACHABLE_SQL
        self.assertIn("q.candles_1m_count>=35", sql)
        self.assertIn("l.created_at\n           <= now()-interval '35 minutes'", sql)
        self.assertIn("+ interval '35 minutes'\n            <= now()+interval '6 minutes'", sql)
        self.assertIn("q.candles_1m_count>=29", sql)
        # Alias-parameterised for producers whose queue/launch rows
        # carry different aliases; partials without created_at only
        # qualify through candles (NULL age clauses are never true).
        aliased = maturity_reachable_sql("c", "l")
        self.assertIn("c.candles_1m_count>=35", aliased)
        self.assertNotIn("q.candles_1m_count", aliased)
        with self.assertRaises(ValueError):
            maturity_reachable_sql("q; DROP TABLE x", "l")

    def test_hot_eligibility_counts_maturity_split(self):
        for field in ("mature_complete", "quotable_mature",
                      "quotable_young"):
            self.assertIn(f"AS {field}", HOT_ELIGIBILITY_COUNTS_SQL)
        # quotable_young is quotable AND NOT maturity-reachable, so
        # mature + young partition the quotable eligible set.
        self.assertIn("AND NOT (q.candles_1m_count>=35",
                      HOT_ELIGIBILITY_COUNTS_SQL)

    def test_router_sql_shape_sticky_then_score_fill_capped(self):
        sql = HOT_ROUTER_SQL
        # Eligible pool is only the awaiting states: blocked/expired rows
        # are never promoted or demoted by the router.
        self.assertIn(
            "q.candidate_state IN ('awaiting_engine_input','awaiting_evidence')", sql)
        self.assertNotIn("'blocked'", sql)
        self.assertNotIn("'expired'", sql)
        # Sticky tier: lease still valid, oldest lease first.
        self.assertIn("hot_since_at >= now()-($2::int*interval '1 minute')", sql)
        self.assertIn("(CASE WHEN lease_tier=0 THEN hot_since_at END) ASC NULLS LAST", sql)
        # Reachability tiers rank before lease/coverage/score:
        # quotable x maturity-reachable, so a young quotable mint
        # (tier 2) never displaces a mature candidate (tiers 0-1)
        # that can reach 35 candles inside the lease, and
        # known-non-quotable is last at any maturity (tier 4).
        self.assertIn("AS reachability_tier", sql)
        self.assertIn("WHEN is_quotable AND is_mature THEN 0", sql)
        self.assertIn(
            "WHEN is_known_nonquotable OR is_known_irrecoverable THEN 4", sql)
        # Known-irrecoverable traits only: dual-proven permanent
        # delegate, archival-dead launch slot, top1>=20 ex-vault.
        self.assertIn("mao.permanent_delegate=TRUE", sql)
        self.assertIn("cov.gap_reason='block_unavailable'", sql)
        self.assertIn("collector_venue_vault_observations", sql)
        self.assertIn("WHEN is_mature THEN 1", sql)
        self.assertIn("WHEN is_quotable THEN 2", sql)
        self.assertIn("ELSE 3 END AS reachability_tier", sql)
        self.assertLess(
            sql.index("WHEN is_quotable AND is_mature THEN 0"),
            sql.index("WHEN is_mature THEN 1"))
        self.assertLess(sql.index("WHEN is_mature THEN 1"),
                        sql.index("WHEN is_quotable THEN 2"))
        # Lease stickiness requires maturity: a young sticky member
        # cannot block a mature arrival.
        self.assertIn("AND is_mature AND NOT is_known_irrecoverable", sql)
        # Boost pools are quotable since 2026-12-18, never known-nonquotable.
        self.assertNotIn("pumpswap_boost_pool_not_supported", sql)
        self.assertIn("pumpfun_pumpswap_quotes", sql)
        self.assertIn("pq.quote_input_raw=30000000", sql)
        self.assertIn("pumpswap_special_fee_mode_not_supported", sql)
        self.assertIn("pump_curve_non_sol_quote_not_supported", sql)
        self.assertLess(sql.index("reachability_tier ASC"),
                        sql.index("lease_tier ASC"))
        self.assertLess(sql.index("lease_tier ASC"),
                        sql.index("coverage_tier ASC"))
        # Coverage needs all three launch slots, and the related
        # bound needs top20 accounted >75 to be reachable at all.
        self.assertIn("l.created_slot+2", sql)
        self.assertIn("accounted_tier ASC", sql)
        self.assertLess(sql.index("coverage_tier ASC"),
                        sql.index("accounted_tier ASC"))
        # Coverage-complete ranks before preselection score.
        self.assertLess(
            sql.index("coverage_tier ASC"),
            sql.index("(CASE WHEN lease_tier=1 THEN preselection_score END)"),
        )
        # Quotable mirrors the envelope predicates.
        self.assertIn("cq.provider_quorum=TRUE", sql)
        self.assertIn("cq.net_quote_payload IS NOT NULL", sql)
        self.assertIn("jq.network_fees_complete=TRUE", sql)
        self.assertIn("jq.transfer_fee_complete=TRUE", sql)
        # Total cap across both tiers.
        self.assertIn("rn <= $1::int", sql)
        # Promotion stamps the lease only when NULL or expired, so a
        # surviving sticky member does not renew its lease each cycle.
        # Proven-dead rows keep their latch stamp (2026-12-23 batch 3).
        self.assertIn("hot_since_at=CASE WHEN EXISTS (SELECT 1 FROM hot h", sql)
        self.assertIn("THEN q.hot_since_at", sql)
        self.assertIn("WHEN q.hot_since_at IS NULL", sql)
        self.assertIn("THEN now() ELSE q.hot_since_at END", sql)
        # Activity ranking (2026-12-18): latest fresh snapshot
        # buys_m5, non-lease rows only, before coverage and score;
        # proven-dead lease (known buys_m5<20, zero unique buyers)
        # loses stickiness, missing snapshot never evicts.
        self.assertIn("collector_market_snapshots ms", sql)
        self.assertIn("ms.target_is_base=TRUE", sql)
        self.assertIn("ms.observed_at >= now()-interval '10 minutes'", sql)
        self.assertIn("ms.observed_at <= now()", sql)
        self.assertIn("AS buys_m5", sql)
        self.assertIn(
            "AND NOT (buys_m5 IS NOT NULL AND buys_m5 < 40)", sql)
        self.assertIn("CASE WHEN buys_m5 >= 120 THEN 0 ELSE 1 END", sql)
        # Batch 8: lease stickiness ranks before raw activity so a
        # newcomer cannot evict a nearly-complete sticky mint.
        self.assertLess(
            sql.index("lease_tier ASC"),
            sql.index("CASE WHEN buys_m5 >= 120"))
        self.assertLess(
            sql.index("lease_tier ASC"),
            sql.index("(CASE WHEN lease_tier=1 THEN buys_m5 END)"))
        # Coverage state ranks before non-lease activity since
        # 2026-12-19 (attempted-incomplete first-3-slots demoted).
        self.assertLess(
            sql.index("coverage_tier ASC"),
            sql.index("(CASE WHEN lease_tier=1 THEN buys_m5 END)"))
        self.assertLess(
            sql.index("(CASE WHEN lease_tier=1 THEN buys_m5 END)"),
            sql.index("(CASE WHEN lease_tier=1 THEN preselection_score END)"))
        # The rest of the awaiting pool is demoted and its lease
        # cleared, except proven-dead rows (below).
        self.assertIn("SET candidate_state='awaiting_evidence',", sql)
        self.assertIn("q.mint NOT IN (SELECT mint FROM hot)", sql)

    def test_router_proven_dead_ranks_last_and_reprobes_empty_slot(self):
        sql = HOT_ROUTER_SQL
        # Definition: organic<=2 after 2 min grace, or after 90 s
        # when snapshot activity is known below buys_m5<120
        # (2026-12-20 aggressive coincidence, rotation only).
        self.assertIn("AND organic_buyers_30s <= 2", sql)
        self.assertIn("hot_since_at <= now()-interval '2 minutes'", sql)
        self.assertIn("buys_m5 IS NOT NULL AND buys_m5 < 120", sql)
        self.assertIn("now()-interval '90 seconds'", sql)
        self.assertIn("AS proven_dead", sql)
        # Near-miss jump ahead of reachability/lease, tier 4 never.
        self.assertIn("organic_buyers_30s >= 5", sql)
        self.assertIn("unique_buyers_5m >= 14", sql)
        self.assertLess(sql.index("organic_buyers_30s >= 8"),
                        sql.index("organic_buyers_30s >= 5"))
        self.assertLess(sql.index("organic_buyers_30s >= 5"),
                        sql.index("reachability_tier ASC"))
        # Ranked behind every live row but not ranked out
        # (2026-12-22): organic can only rise inside the hot set,
        # so permanent exclusion left the hot set empty while
        # eligible mints waited. A proven-dead mint only fills a
        # slot no live mint takes (re-probe, oldest stamp first);
        # tier 4 still never fills.
        self.assertNotIn("WHERE NOT proven_dead", sql)
        self.assertIn(
            "(CASE WHEN proven_dead THEN 1 ELSE 0 END) ASC", sql)
        self.assertLess(
            sql.index("(CASE WHEN proven_dead THEN 1 ELSE 0 END) ASC"),
            sql.index("organic_buyers_30s >= 8"))
        self.assertIn(
            "WHERE rn <= $1::int AND reachability_tier < 4\n", sql)
        # Re-probe never refreshes the latch stamp (2026-12-23
        # batch 3): refreshing erased the proven-dead proof and
        # the mint read as a fresh live lease next cycle.
        self.assertIn("SELECT mint,proven_dead FROM ranked", sql)
        self.assertIn("AND h.proven_dead", sql)
        # Demotion keeps the stamp only for proven-dead rows, so
        # the latch persists across cycles; re-entry is automatic
        # once organic>=3 because proven_dead then evaluates false
        # (no other state to clear). Fresh mints (NULL stamp) are
        # never proven-dead by construction of the predicate.
        self.assertIn(
            "hot_since_at=CASE WHEN COALESCE(t.proven_dead,FALSE)\n"
            "                      THEN q.hot_since_at ELSE NULL END", sql)
        self.assertIn("LEFT JOIN tiered t ON t.mint=q2.mint", sql)
        # Top1 alone never excludes: the proven_dead predicate
        # mentions no holder concentration (that stays tier 4 with
        # proven vault identity).
        predicate = sql.split("AS proven_dead")[0].rsplit(
            "-- Proven dead (2026-12-19)", 1)[1]
        self.assertNotIn("top1", predicate)

    def test_discovery_fetch_has_explicit_timeout_budget(self):
        import inspect

        from collector.candidate_discovery import discover_candidates
        source = inspect.getsource(discover_candidates)
        # Above the worker pool's 10 s command timeout: a cold-cache
        # aggregate must be able to finish or the queue expires
        # wholesale and the hot set stays empty (2026-12-22).
        self.assertIn("timeout=60", source)

    def test_discovery_flow_window_is_bounded_above(self):
        import inspect

        from collector.candidate_discovery import discover_candidates
        source = inspect.getsource(discover_candidates)
        self.assertIn(
            "COALESCE(e.observed_at,e.received_at) <= now()", source)

    def test_route_hot_candidates_passes_cap_and_lease(self):
        class FakeConnection:
            def __init__(self):
                self.calls = []

            async def fetchrow(self, sql, *args, **kwargs):
                self.calls.append(("fetchrow", sql, args))
                return {
                    "awaiting": 64, "eligible_complete": 0,
                    "quotable": 0, "mature_complete": 0,
                    "quotable_mature": 0, "quotable_young": 0,
                    "unknown_quotable": 0,
                    "known_nonquotable": 0, "coverage_complete": 0,
                    "known_irrecoverable": 0,
                    "partial": 64,
                    "partial_creator_slot_no_created_at": 0,
                    "partial_missing_creator": 64,
                    "partial_missing_slot": 64, "no_launch_row": 0,
                    "candles_ge_35": 7, "candles_ge_35_complete": 0,
                }

            async def execute(self, sql, *args, **kwargs):
                self.calls.append(("execute", sql, args))
                self.sql = sql
                self.args = args

            async def fetchval(self, sql, *args):
                self.calls.append(("fetchval", sql, args))
                return 0

        connection = FakeConnection()
        import asyncio

        from collector import candidate_discovery as cd
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None
        with self.assertLogs(
            "pumppilot.candidate_discovery", level="INFO",
        ) as logs:
            asyncio.run(route_hot_candidates(connection))
        self.assertEqual(connection.sql, HOT_ROUTER_SQL)
        self.assertEqual(connection.args[:2],
                         (HOT_SET_MAX, HOT_LEASE_MINUTES))
        # Provider A/B ids ride along for the envelope-identical
        # organic count ($3/$4); empty when unconfigured.
        self.assertEqual(len(connection.args), 4)
        # Eligibility funnel is logged even when eligible_complete=0.
        self.assertTrue(any(
            "hot_eligibility awaiting=64 eligible_complete=0" in line
            and "quotable=0" in line
            and "mature_complete=0" in line
            and "quotable_mature=0" in line
            and "quotable_young=0" in line
            and "known_nonquotable=0" in line
            and "hot_after=0" in line
            for line in logs.output
        ))

    def test_router_maintenance_decoupled_from_discovery_fetch(self):
        import inspect
        from collector.candidate_discovery import discovery_loop, hot_router_maintenance
        self.assertIn("maintenance_loop", inspect.getsource(discovery_loop))
        self.assertIn("route_hot_candidates", inspect.getsource(hot_router_maintenance))

    def test_flow_driven_by_recent_events_and_graph_evidence_boolean(self):
        import inspect
        from collector.candidate_discovery import discover_candidates
        source = inspect.getsource(discover_candidates)
        self.assertIn("recent_flow_events AS MATERIALIZED", source)
        self.assertIn("CASE WHEN EXISTS", source)
        self.assertNotIn("COUNT(DISTINCT e.id) AS evidence_count", source)

    def test_hot_lease_migration_adds_column_idempotently(self):
        from pathlib import Path
        migration = (
            Path(__file__).resolve().parents[1]
            / "migrations" / "101_candidate_hot_lease.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("ALTER TABLE paper_candidate_queue", migration)
        self.assertIn("ADD COLUMN IF NOT EXISTS hot_since_at TIMESTAMPTZ", migration)


class RouterCountsCacheAndMaintenanceSkipTests(unittest.TestCase):
    """Batch 5 wiring of the batch 4 router-cost constants.

    Counts are logging-only and cached 60 s; the router still runs
    every discovery cycle. Maintenance skips expire+route when a
    route completed <8 s ago. Selection/thresholds unchanged.
    """

    def setUp(self):
        from collector import candidate_discovery as cd
        self.cd = cd
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None

    def tearDown(self):
        self.cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        self.cd._LAST_HOT_ROUTE_AT = None

    def _connection(self, fail_execute=False):
        counts = {
            "awaiting": 3, "eligible_complete": 1, "quotable": 1,
            "mature_complete": 1, "quotable_mature": 1,
            "quotable_young": 0, "unknown_quotable": 0,
            "known_nonquotable": 0, "coverage_complete": 1,
            "known_irrecoverable": 0, "partial": 2,
            "partial_creator_slot_no_created_at": 0,
            "partial_missing_creator": 2, "partial_missing_slot": 2,
            "no_launch_row": 0, "candles_ge_35": 1,
            "candles_ge_35_complete": 1,
        }

        class FakeConnection:
            def __init__(self):
                self.fetchrow_calls = 0
                self.execute_sql = []

            async def fetchrow(self, sql, *args, **kwargs):
                self.fetchrow_calls += 1
                return dict(counts)

            async def execute(self, sql, *args, **kwargs):
                self.execute_sql.append(sql)
                if fail_execute:
                    raise RuntimeError("router_failed")

            async def fetchval(self, sql, *args):
                return 1

        return FakeConnection()

    def test_counts_cached_60s_but_router_runs_every_cycle(self):
        import asyncio
        conn = self._connection()
        with self.assertLogs(
                "pumppilot.candidate_discovery", level="INFO") as logs:
            self.assertTrue(asyncio.run(
                route_hot_candidates(conn, now=1000.0)))
            self.assertTrue(asyncio.run(
                route_hot_candidates(conn, now=1030.0)))
        self.assertEqual(conn.fetchrow_calls, 1)
        self.assertEqual(conn.execute_sql, [HOT_ROUTER_SQL, HOT_ROUTER_SQL])
        self.assertTrue(any("counts_age_seconds=0.0" in line
                            for line in logs.output))
        self.assertTrue(any("counts_age_seconds=30.0" in line
                            for line in logs.output))
        # Cache expires at the 60 s boundary: counts recomputed.
        asyncio.run(route_hot_candidates(conn, now=1060.0))
        self.assertEqual(conn.fetchrow_calls, 2)

    def test_maintenance_skips_route_under_8s_discovery_never(self):
        import asyncio
        conn = self._connection()
        asyncio.run(route_hot_candidates(conn, now=1000.0))
        self.assertFalse(asyncio.run(route_hot_candidates(
            conn, maintenance=True, now=1007.9)))
        self.assertEqual(len(conn.execute_sql), 1)
        # Discovery carries fresh upserts: it never skips.
        self.assertTrue(asyncio.run(
            route_hot_candidates(conn, now=1001.0)))
        # Exactly 8 s after the last route, maintenance resumes.
        self.assertTrue(asyncio.run(route_hot_candidates(
            conn, maintenance=True, now=1009.0)))

    def test_failed_route_does_not_stamp_skip_window(self):
        import asyncio
        failing = self._connection(fail_execute=True)
        with self.assertRaises(RuntimeError):
            asyncio.run(route_hot_candidates(failing, now=1000.0))
        self.assertIsNone(self.cd._LAST_HOT_ROUTE_AT)
        conn = self._connection()
        self.assertTrue(asyncio.run(route_hot_candidates(
            conn, maintenance=True, now=1001.0)))

    def test_maintenance_skips_without_acquiring_pool(self):
        import asyncio
        conn = self._connection()
        asyncio.run(route_hot_candidates(conn, now=1000.0))

        class ExplodingPool:
            def acquire(self):
                raise AssertionError("pool must not be acquired on skip")

        self.assertFalse(asyncio.run(
            self.cd.hot_router_maintenance(ExplodingPool(), now=1005.0)))

    def test_maintenance_expires_and_routes_when_stale(self):
        import asyncio
        conn = self._connection()

        class FakeTransaction:
            async def __aenter__(self):
                return None

            async def __aexit__(self, *exc):
                return False

        conn.transaction = lambda: FakeTransaction()

        class FakeAcquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        class FakePool:
            def acquire(self):
                return FakeAcquire()

        self.assertTrue(asyncio.run(
            self.cd.hot_router_maintenance(FakePool(), now=1000.0)))
        # Expire first, then the router, in one transaction.
        self.assertEqual(len(conn.execute_sql), 2)
        self.assertIn("candidate_state='expired'", conn.execute_sql[0])
        self.assertEqual(conn.execute_sql[1], HOT_ROUTER_SQL)


if __name__ == "__main__":
    unittest.main()


class ImprovementPlanRouterTests(unittest.TestCase):
    def test_tier4_does_not_consume_rn_slots(self):
        sql = HOT_ROUTER_SQL
        # Batch 14 adds the re-probe dwell cap to the same WHERE.
        self.assertIn("WHERE reachability_tier < 4\n      AND NOT (proven_dead", sql)
