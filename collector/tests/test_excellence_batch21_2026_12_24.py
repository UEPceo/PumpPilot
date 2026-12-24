"""Batch 21 (2026-12-24): first hot mint with six typed-complete
components and organic demand.

Production diagnosis: 53.6% of hot decode cycles were empty with
the other mint starved, organic max 3/8 while unique reached
29/20, five components are born "partial" so status could never
measure 6/6, market_final was judged against a stale clock, and
Jupiter without ladder depth masked complete local tuples. Every
change reorders/substitutes inside existing free ceilings;
organic 8 / unique 20 entry bars and LIVE-off are unchanged.
"""
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)


class FocusTests(unittest.TestCase):
    def test_unique_proven_organic3_sticky(self):
        from collector import worker
        self.assertEqual(
            worker.hot_demand_focus_index([(3, 34), (1, 5)], 1), 0)
        self.assertEqual(
            worker.hot_demand_focus_index([(3, 92), (7, 7)], 0), 0)
        # Gate-met never holds; organic 2 does not stick.
        self.assertEqual(
            worker.hot_demand_focus_index([(8, 20), (1, 5)], 1), 1)
        self.assertEqual(
            worker.hot_demand_focus_index([(1, 34), (1, 5)], 1), 1)

    def test_known_yield_counted_and_best_event(self):
        from collector.worker import hot_known_yield, hot_decode_yield_rank
        rows = [
            {"signature": "s1", "relation": "bought",
             "actor_wallet": "counted"},
            {"signature": "s2", "relation": "sold",
             "actor_wallet": "new"},
            {"signature": "s2", "relation": "bought",
             "actor_wallet": "new"},
            {"signature": "s3", "relation": "bought",
             "actor_wallet": "new"},
            {"signature": "s4", "relation": "bought",
             "actor_wallet": "creator"},
        ]
        known = hot_known_yield(rows, {"counted"}, {"creator"})
        self.assertEqual(hot_decode_yield_rank(known["s1"]), 2)
        # Batch 22: buy+sell same actor/signature is intra-tx
        # quarantined (rank 3); the later clean buy carries rank 0.
        self.assertEqual(hot_decode_yield_rank(known["s2"]), 3)
        self.assertEqual(hot_decode_yield_rank(known["s3"]), 0)
        self.assertEqual(hot_decode_yield_rank(known["s4"]), 2)

    def test_failover_and_empty_period_source(self):
        source = (ROOT / "collector" / "worker.py").read_text()
        self.assertIn("hot_activity_failover", source)
        self.assertIn("unused = activity_total - focus_attempts", source)
        self.assertIn("empty cycles do not count", source)
        self.assertIn("no_candidates_270s", source)
        self.assertIn("grant_cost(item[0])", source)
        # Graph repair spans the 30 m coverage window, reserved
        # only fresh or on surplus budget.
        self.assertIn("interval '30 minutes'", source)
        self.assertIn("graph_reserved", source)
        self.assertIn("Surplus graph repair", source)


class TypedCompletenessTests(unittest.TestCase):
    def _components(self, generated_ms):
        def comp(age_ms, status="partial", data=None):
            return {"status": status,
                    "observed_at_ms": generated_ms - age_ms,
                    "data": data if data is not None else {}}
        return {
            "token_snapshot": comp(1_000),
            "onchain_graph": comp(1_000, data={
                "provider_agreement_coverage_pct": 100.0,
                "latest_event_age_ms": 5_000}),
            "launch_behaviour": comp(1_000),
            "ohlcv_history": comp(200_000, status="available"),
            "token_control_and_ownership_risk": comp(30_000),
            "execution_readiness": comp(40_000, data={
                "sell_depth_to_position_ratio": 3.0}),
        }

    def test_six_typed_complete_despite_partial_status(self):
        from collector.hot_coincidence import typed_complete_components
        generated = 1_800_000_000_000
        complete = typed_complete_components(
            self._components(generated), generated_at_ms=generated)
        self.assertEqual(len(complete), 6)

    def test_gaps_and_graph_coverage_block(self):
        from collector.hot_coincidence import typed_complete_components
        generated = 1_800_000_000_000
        components = self._components(generated)
        components["onchain_graph"]["data"][
            "provider_agreement_coverage_pct"] = 98.0
        complete = typed_complete_components(
            components, generated_at_ms=generated,
            typed_gaps=["token_control.liquidity_60s_ago_quote"])
        self.assertNotIn("onchain_graph", complete)
        self.assertNotIn("token_control_and_ownership_risk", complete)
        self.assertEqual(len(complete), 4)

    def test_ohlcv_ledger_budget_300s(self):
        from collector.hot_coincidence import component_ledger
        generated = 1_800_000_000_000
        ledger = component_ledger(
            {"ohlcv_history": {
                "status": "available",
                "observed_at_ms": generated - 200_000, "data": {}}},
            generated_at_ms=generated)
        self.assertFalse(ledger["ohlcv_history"]["stale"])


class AssemblyTests(unittest.TestCase):
    def _evidence_input(self, then_pair, market_pair):
        from collector.strategy_evidence import build_evidence_input
        market = {
            "observed_at": NOW - timedelta(seconds=1),
            "quote_token_address": "SOL", "pair_address": market_pair,
            "liquidity_quote": "40", "price_native": "1",
        }
        fetched = {"liquidity_then": {
            "observed_at": NOW - timedelta(seconds=60),
            "quote_token_address": "SOL", "pair_address": then_pair,
            "liquidity_quote": "50", "price_native": "2",
        }}
        return build_evidence_input(
            now=NOW, launch=None, feed_healthy=False,
            provider_ids=["a", "b"], authority_rows=[],
            authority_quorum=False, holder_data=None, market=market,
            route_quote=None, launch_flow=None, fetched=fetched)

    def test_same_pair_liquidity_then(self):
        same = self._evidence_input("pair1", "pair1")
        self.assertTrue(same["liquidity_then_same_market"])
        self.assertEqual(same["market_age_ms"], 1000)
        flipped = self._evidence_input("pair1", "pair2")
        self.assertFalse(flipped["liquidity_then_same_market"])

    def test_evidence_clock_and_venue_tuple_source(self):
        source = (ROOT / "collector" / "api.py").read_text()
        self.assertIn("evidence_now = datetime.now(timezone.utc)",
                      source)
        self.assertIn("now=evidence_now", source)
        self.assertIn("cached_sell_depth_ratio", source)
        self.assertIn("local_data is None or jupiter_depth_cached",
                      source)
        self.assertIn("hot_typed_complete", source)

    def test_cached_depth_ratio(self):
        import collector.sell_depth as sell_depth
        sell_depth.clear_depth_cache()
        now_ms = 1_800_000_000_000
        quotes = [{
            "multiple": multiple, "successful": True, "age_ms": 0,
            "sell_impact_pct": "0.5",
            "buy_in_lamports": 100 * multiple,
            "sell_out_lamports": 100 * multiple,
        } for multiple in (1, 2, 3, 5)]
        sell_depth._cache[("mint", 100)] = (now_ms, quotes)
        self.assertEqual(
            sell_depth.cached_sell_depth_ratio("mint", 100, now_ms),
            5.0)
        self.assertIsNone(sell_depth.cached_sell_depth_ratio(
            "mint", 100, now_ms + sell_depth.CACHE_TTL_MS + 1))
        sell_depth.clear_depth_cache()

    def test_latest_per_provider_reuse_source(self):
        worker = (ROOT / "collector" / "worker.py").read_text()
        mint = (ROOT / "collector" / "mint_authorities.py").read_text()
        self.assertIn("SELECT DISTINCT ON (provider_id)", worker)
        self.assertIn("SELECT DISTINCT ON (provider_id)", mint)
        self.assertIn("ORDER BY provider_id,observed_at DESC", mint)

    def test_gecko_sub_tier(self):
        from collector.gecko_ohlcv import CLAIM_NEXT_PAIR_SQL
        self.assertIn("subpriority", CLAIM_NEXT_PAIR_SQL)
        self.assertIn("c.priority = 1 AND c.tier_rank <= 2",
                      CLAIM_NEXT_PAIR_SQL)
        self.assertIn("ORDER BY c.priority ASC,c.subpriority ASC",
                      CLAIM_NEXT_PAIR_SQL)


if __name__ == "__main__":
    unittest.main()
