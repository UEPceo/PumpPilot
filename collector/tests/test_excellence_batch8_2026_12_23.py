"""Batch 8 (2026-12-23): hot coincidence + hyperactive creator.

Root causes pinned here:
- Demand enumeration truncated permanently for hyperactive
  creators (>2000 funding pairs / >500 graph edges; the funding
  table only grows), reading organic/unique NULL forever and
  selecting for fresh disposable creators. Demand now classifies
  each distinct observed buyer by exact membership probes.
- The funding UNION's caller LIMIT sat outside the dedup, so cost
  was O(creator degree); each branch is now DISTINCT-capped, and
  migration 150 adds partial covering indexes. Strategy-evidence
  owner branches (never read by _related_set) poisoned truncation
  and are gone.
- Hot coincidence: 15-minute expiry with frozen last_seen killed
  35-minute maturity and lease renewal; the demand jump ignored
  maturity and the near-miss gated on a stale proxy stamp; lease
  stickiness ranked behind raw buys; proven-dead latches never
  expired (12 h latches in production); launch repair rotated
  half-paged mints.

Safety invariants: thresholds unchanged (organic 8/30 s, unique
20/5 m, 35 candles), related definition identical, truncation
still fail-closed where enumeration remains, LIVE untouched.
"""
import inspect
import unittest
from pathlib import Path

from collector import candidate_discovery as cd
from collector import worker
from collector.funding_links_sql import (
    creator_funding_links_sql,
    related_membership_sql,
)
from collector.migrate import CONCURRENT_MULTI_INDEX_MIGRATIONS

ROOT = Path(__file__).resolve().parents[2]


class MembershipDemandTests(unittest.TestCase):
    def test_membership_is_exact_related_definition(self):
        sql = related_membership_sql("l.creator", "b.actor_wallet")
        # creator->wallet, funder-of-creator->wallet, graph edge.
        self.assertIn("fl.source_wallet=l.creator", sql)
        self.assertIn("fl.destination_wallet=b.actor_wallet", sql)
        self.assertIn("fc.destination_wallet=l.creator", sql)
        self.assertIn("fw.destination_wallet=b.actor_wallet", sql)
        self.assertIn("wallet_graph_edges", sql)
        self.assertIn("'funded_by','cluster_candidate'", sql)
        self.assertIn("COUNT(DISTINCT provider_id)", sql)
        self.assertEqual(sql.count("provider_agreement_count >= 2"), 3)

    def test_demand_lateral_no_enumeration_caps(self):
        sql = cd.demand_flow_lateral_sql("q.mint", "l.creator", "$3", "$4")
        self.assertNotIn("LIMIT 2001", sql)
        self.assertNotIn("LIMIT 501", sql)
        self.assertIn("related_actors AS", sql)
        self.assertIn("SELECT DISTINCT actor_wallet FROM events", sql)
        # NULL only when the creator is unknown.
        self.assertIn("CASE WHEN (SELECT known FROM related_known)", sql)
        self.assertIn("l.creator IS NOT NULL", sql)
        # Wash exclusion unchanged.
        self.assertIn("matched_sold * 100 >= bought * 80", sql)

    def test_api_gate_uses_same_membership(self):
        source = (ROOT / "collector" / "api.py").read_text(encoding="utf-8")
        self.assertIn("related_membership_sql", source)
        self.assertNotIn("creator_funding_links_sql", source)
        # Batch 37: related_actors lives in the canonical chain
        # that api.launch_flow_sql() renders.
        from collector import api as collector_api
        self.assertIn("related_actors AS",
                      collector_api.launch_flow_sql())


class FundingEnumerationBoundTests(unittest.TestCase):
    def test_each_branch_distinct_capped(self):
        sql = creator_funding_links_sql("$1")
        # Three branches + funder subquery, each capped at 2001.
        self.assertEqual(sql.count("LIMIT 2001"), 4)
        self.assertEqual(sql.count("SELECT DISTINCT"), 4)
        self.assertEqual(sql.count("UNION"), 2)

    def test_branch_limit_follows_caller_probe(self):
        sql = creator_funding_links_sql("$1", branch_limit=2001)
        self.assertIn("LIMIT 2001", sql)
        with self.assertRaises(ValueError):
            creator_funding_links_sql("$1", branch_limit=1)

    def test_strategy_no_owner_branches(self):
        source = (ROOT / "collector" / "strategy_evidence.py").read_text(
            encoding="utf-8")
        self.assertNotIn("owners_expr", source)
        self.assertIn("branch_limit=EVENT_ROW_LIMIT + 1", source)

    def test_migration_150_covering_indexes_registered(self):
        names = CONCURRENT_MULTI_INDEX_MIGRATIONS[
            "150_funding_links_covering_indexes.sql"]
        self.assertEqual(names, (
            "idx_funding_links_source_dest_dual",
            "idx_funding_links_dest_source_dual",
        ))
        sql = (ROOT / "collector" / "migrations"
               / "150_funding_links_covering_indexes.sql").read_text(
                   encoding="utf-8")
        self.assertEqual(sql.count("CREATE INDEX CONCURRENTLY"), 2)
        self.assertEqual(
            sql.count("WHERE provider_agreement_count >= 2"), 2)
        for name in names:
            self.assertIn(name, sql)


class HotCoincidenceTests(unittest.TestCase):
    def test_demand_jump_requires_maturity(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("organic_buyers_30s >= 8", sql)
        self.assertIn("candles_1m_count >= 29", sql)
        # Near-miss no longer gated on the stale proxy stamp.
        self.assertNotIn(
            "unique_buyers_as_of >= now()-interval '60 seconds'", sql)

    def test_lease_stickiness_before_raw_activity(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertLess(sql.index("lease_tier ASC"),
                        sql.index("CASE WHEN buys_m5 >= 120"))
        # Candle-proven maturity before age-only maturity.
        self.assertIn("candles_1m_count >= 35", sql)

    def test_proven_dead_latch_expires(self):
        self.assertIn(
            "hot_since_at >= now()-interval '60 minutes'",
            cd.HOT_ROUTER_SQL)

    def test_mature_surge_is_probed(self):
        # Batch 37: the surge probe fires at any maturity (a young
        # surging mint waited a full queue-refresh rotation).
        self.assertIn("OR buys_m5 >= 40", cd.HOT_ROUTER_SQL)
        self.assertNotIn("(is_mature AND buys_m5 >= 40)",
                         cd.HOT_ROUTER_SQL)

    def test_expiry_mature_grace_and_last_seen_advance(self):
        source = inspect.getsource(cd.expire_stale_candidates)
        self.assertIn("interval '6 hours'", source)
        self.assertIn("completeness='complete'", source)
        discovery = inspect.getsource(cd.discover_candidates)
        self.assertIn("GREATEST(r.last_seen,m.observed_at)", discovery)

    def test_launch_repair_finishes_started_paging(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("COALESCE(pages_scanned,0)>0", sql)
        # Batch 14: unique counts only when fresh, in the CTE
        # ordering after started paging, before score.
        self.assertLess(sql.index("COALESCE(pages_scanned,0)>0"),
                        sql.index("THEN unique_buyers_5m END"))
        self.assertLess(sql.index("THEN unique_buyers_5m END"),
                        sql.index("preselection_score DESC"))


if __name__ == "__main__":
    unittest.main()
