"""Regression tests for excellence batch 3 (2026-12-23).

Each test pins one audit finding so the fix cannot silently revert:
single venue owner + terminal-only cross-record, curve batch
head-of-line, gate-identical router demand, proven-dead latch,
contiguous sticky-pair candles, token-risk per-mint timeout,
Jupiter hot backoff cap/override, Gecko error due + tier-2 cap,
launch-repair quotable/activity, slot-coverage completion order,
and global RPC pacing fields in the capacity log.
"""
from __future__ import annotations

import asyncio
import inspect
import unittest

from collector import candidate_discovery as discovery
from collector import gecko_ohlcv as gecko
from collector import jupiter_route_quotes as jupiter
from collector import pumpfun_curve_quotes as curve
from collector import pumpswap_quotes as pumpswap
from collector import slot_coverage
from collector import worker


class VenueOwnershipTests(unittest.TestCase):
    def test_pumpswap_universe_requires_proven_venue_for_awaiting(self):
        sql = pumpswap.PUMPSWAP_QUOTE_CANDIDATE_SQL
        self.assertIn("EXISTS (SELECT 1 FROM pumpfun_pumpswap_quotes pq", sql)
        self.assertIn("collector_venue_vault_observations v", sql)
        self.assertIn("v.venue='pumpswap_pool'", sql)

    def test_curve_universe_excludes_proven_pumpswap(self):
        sql = curve.CURVE_QUOTE_CANDIDATE_SQL
        self.assertIn(
            "NOT EXISTS (SELECT 1 FROM pumpfun_pumpswap_quotes pq", sql)

    def test_terminal_outcomes_are_the_nonquotable_verdicts(self):
        self.assertTrue(discovery.is_terminal_quote_outcome(
            "pumpswap_special_fee_mode_not_supported"))
        self.assertTrue(discovery.is_terminal_quote_outcome(
            "pump_curve_non_sol_quote_not_supported"))
        for outcome in ("ok", "observe_timeout", "rpc_http_429",
                        "quote_claim_held"):
            self.assertFalse(
                discovery.is_terminal_quote_outcome(outcome), outcome)
        for outcome in discovery.TERMINAL_QUOTE_OUTCOMES:
            self.assertIn(outcome, discovery.KNOWN_NONQUOTABLE_EXISTS_SQL)

    def test_cross_record_only_terminal_both_directions(self):
        pumpswap_source = inspect.getsource(pumpswap.pumpswap_quote_loop)
        self.assertIn("is_terminal_quote_outcome(outcome)", pumpswap_source)
        # Non-terminal releases the claim instead of recording into
        # the curve owner's schedule.
        self.assertIn("release_quote_claim", pumpswap_source)
        curve_source = inspect.getsource(curve._observe_curve_mint_claimed)
        self.assertIn(
            "if graduated and is_terminal_quote_outcome(outcome):",
            curve_source)


class CurveBatchDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_nonhot_does_not_block_hot_dispatch(self):
        started = []
        release = asyncio.Event()

        async def observe(mint, is_hot, is_near_gate=False):
            started.append(mint)
            if not is_hot:
                await release.wait()

        in_flight = {}
        await asyncio.wait_for(
            curve._dispatch_quote_batch(
                [("hotmint", True), ("slowmint", False)],
                observe, in_flight, wait_seconds=1.0),
            timeout=2.0)
        # Hot finished, non-hot still tracked in flight.
        self.assertEqual(sorted(started), ["hotmint", "slowmint"])
        self.assertIn("slowmint", in_flight)
        self.assertNotIn("hotmint", in_flight)
        release.set()
        await asyncio.gather(*in_flight.values())

    async def test_in_flight_mint_is_not_dispatched_twice(self):
        calls = []
        release = asyncio.Event()

        async def observe(mint, is_hot, is_near_gate=False):
            calls.append(mint)
            await release.wait()

        in_flight = {}
        await curve._dispatch_quote_batch(
            [("mint1", False)], observe, in_flight, wait_seconds=0.01)
        await curve._dispatch_quote_batch(
            [("mint1", False)], observe, in_flight, wait_seconds=0.01)
        await asyncio.sleep(0)
        self.assertEqual(calls, ["mint1"])
        release.set()
        await asyncio.gather(*in_flight.values())

    def test_nonhot_holds_at_most_one_slot(self):
        source = inspect.getsource(curve.quote_loop)
        self.assertIn("nonhot_semaphore = asyncio.Semaphore(1)", source)
        self.assertIn("async with nonhot_semaphore:", source)


class RouterDemandTests(unittest.TestCase):
    def test_demand_lateral_excludes_creator_related_wash(self):
        sql = discovery.demand_flow_lateral_sql(
            "q.mint", "l.creator", "$3", "$4")
        self.assertIn("collector_wallet_funding_links", sql)
        self.assertIn("wallet_graph_edges", sql)
        self.assertIn("matched_sold * 100 >= bought * 80", sql)
        self.assertIn("e.actor_wallet <> l.creator", sql)
        self.assertIn("NOT IN", sql)
        # Unknown creator -> NULL, never a partial count; exact
        # membership (batch 8), no enumeration caps.
        self.assertIn("CASE WHEN (SELECT known FROM related_known)", sql)
        self.assertNotIn("LIMIT 2001", sql)
        self.assertNotIn("LIMIT 501", sql)
        self.assertIn("related_actors AS", sql)

    def test_router_and_hot_activity_use_gate_identical_demand(self):
        self.assertIn("flow.organic_buyers_30s", discovery.HOT_ROUTER_SQL)
        self.assertIn("flow.unique_buyers_5m", discovery.HOT_ROUTER_SQL)
        source = inspect.getsource(worker.hot_activity_loop) \
            if hasattr(worker, "hot_activity_loop") else ""
        if not source:
            # The loop function name may differ; fall back to module
            # source so the pin survives a rename.
            source = inspect.getsource(worker)
        self.assertIn("demand_flow_lateral_sql(", source)
        self.assertIn("flow.organic_buyers_30s", source)


class ProvenDeadLatchTests(unittest.TestCase):
    def test_reprobe_preserves_latch_stamp(self):
        sql = discovery.HOT_ROUTER_SQL
        promoted = sql.split("promoted AS (", 1)[1]
        self.assertIn("THEN q.hot_since_at", promoted)
        # Lease-expiry refresh exempts proven-dead rows.
        self.assertIn("AND NOT EXISTS (SELECT 1 FROM hot h", promoted)
        self.assertIn("AND h.proven_dead", promoted)


class ContiguousCandlesTests(unittest.TestCase):
    def test_suffix_sql_is_single_pair_contiguous_closed(self):
        sql = gecko.contiguous_candle_suffix_sql("q.mint", "s.pair_address")
        self.assertIn("oc.pair_address=s.pair_address", sql)
        self.assertIn("row_number() OVER", sql)
        self.assertIn("suffix.latest", sql)
        self.assertIn("interval '60 seconds'", sql)

    def test_discovery_and_gecko_tier2_use_suffix(self):
        source = inspect.getsource(discovery.discover_candidates)
        self.assertIn("contiguous_candle_suffix_sql('r.mint'", source)
        self.assertIn("sticky_best_pair_sql('r.mint')", source)
        self.assertNotIn(
            "JOIN collector_ohlcv_candles c ON c.token_mint=r.mint", source)
        claim = gecko.CLAIM_NEXT_PAIR_SQL
        self.assertIn("oc.pair_address=s.pair_address", claim)
        self.assertNotIn(
            "(SELECT count(*) FROM collector_ohlcv_candles oc", claim)


class TokenRiskTimeoutTests(unittest.TestCase):
    def test_per_mint_wait_for_in_gather(self):
        source = inspect.getsource(worker.token_risk_observer_loop)
        self.assertIn("asyncio.wait_for(", source)
        self.assertIn("TOKEN_RISK_MINT_TIMEOUT_SECONDS", source)
        self.assertIn("token risk refresh timeout", source)
        self.assertLessEqual(
            worker.TOKEN_RISK_MINT_TIMEOUT_SECONDS,
            worker.TOKEN_RISK_MAX_CYCLE_PERIOD_SECONDS + 5)


class JupiterBackoffTests(unittest.TestCase):
    def test_hot_backoff_capped_at_30(self):
        source = inspect.getsource(
            jupiter.record_jupiter_quote_poll_result)
        self.assertIn("LEAST(", source)
        self.assertIn("15 * (1 << LEAST(", source)
        self.assertIn("), 30)", source)

    def test_hot_override_only_without_failures(self):
        sql = jupiter.QUOTE_CANDIDATE_SQL
        self.assertIn("ps.consecutive_failures=0", sql)
        self.assertNotIn("ps.consecutive_failures<=1", sql)


class GeckoSchedulingTests(unittest.TestCase):
    def test_error_due_short_for_priority_up_to_2(self):
        sql = gecko.CLAIM_NEXT_PAIR_SQL
        self.assertIn("c.priority <= 2", sql)
        self.assertIn("p.last_status='error'", sql)
        self.assertLessEqual(gecko.ERROR_RETRY_DUE_SECONDS, 30)

    def test_tier2_rotation_capped(self):
        sql = gecko.CLAIM_NEXT_PAIR_SQL
        self.assertIn("c.priority = 2 AND c.tier_rank <= $4::int", sql)
        self.assertLessEqual(gecko.TIER2_ROTATION_MAX_PAIRS, 13)


class LaunchRepairTests(unittest.TestCase):
    def test_full_quotable_nonquotable_excluded_activity_ranked(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        # Full quotable predicate: curve + route + pumpswap legs.
        self.assertIn("collector_jupiter_route_quotes jq", sql)
        self.assertIn("pumpfun_pumpswap_quotes pq", sql)
        self.assertIn("pumpfun_curve_quotes cq", sql)
        # Known-nonquotable excluded.
        self.assertIn("AND NOT (", sql)
        self.assertIn("pumpswap_special_fee_mode_not_supported", sql)
        # Proven activity ranks before preselection score.
        # Batch 14 CTE: activity jump/order before score.
        self.assertLess(sql.index("buys_m5 >= 120"),
                        sql.index("preselection_score DESC"))


class SlotCoverageOrderTests(unittest.TestCase):
    def test_closest_to_complete_first(self):
        for sql in (slot_coverage.RPC_SELECTION_SQL,
                    slot_coverage.RECHECK_SELECTION_SQL):
            self.assertIn("3 - (SELECT count(*)", sql)
            self.assertIn("done.complete=TRUE", sql)
            self.assertLess(
                sql.index("3 - (SELECT count(*)"),
                sql.index("c.preselection_score DESC"))


class RpcCapacityLogTests(unittest.TestCase):
    def test_global_pacing_fields_logged(self):
        source = inspect.getsource(worker.rpc_capacity_diagnostics_loop)
        for field in ("global_pacing_configured", "global_reservations",
                      "global_wait_seconds_total",
                      "global_pacing_failures"):
            self.assertIn(field, source)


if __name__ == "__main__":
    unittest.main()
