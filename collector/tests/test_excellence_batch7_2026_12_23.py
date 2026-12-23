"""Batch 7 (2026-12-23): hot router starvation + deploy verification.

Root causes pinned here:
- The creator funding-link lookup was spelled as an OR predicate
  PostgreSQL cannot BitmapOr, so every related-set call seq-scanned
  collector_wallet_funding_links (1.68 M rows, 6.4 s/creator). The
  hot router probes ~5 latched mints per cycle, exceeded the pool
  10 s command timeout every cycle (expire_route=10.2 s), and
  hot_received stayed 0 sustained while funnel received=20.
- collector.migrate's repair loop recreated
  idx_collector_raw_retry_fair (778 MB) on every run because 052
  stayed in the create registry after drops 124/135, so deploy
  verification failed rc=1 after a healthy recreate.

Safety invariants: related-set definition, demand thresholds
(organic 8 / unique 20), truncation fail-closed semantics and hot
selection are unchanged; only the SQL spelling, budgets and the
superseded-index repair rule change.
"""
import asyncio
import inspect
import unittest
from pathlib import Path

from collector import candidate_discovery as cd
from collector.funding_links_sql import creator_funding_links_sql
from collector.migrate import (
    CONCURRENT_DROP_INDEX_MIGRATIONS,
    CONCURRENT_INDEX_MIGRATIONS,
    CONCURRENT_MULTI_INDEX_MIGRATIONS,
    SUPERSEDED_INDEXES,
)

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "collector" / "migrations"

OR_SPELLING = "OR destination_wallet"
OR_SPELLING_SOURCE = "OR source_wallet"


class FundingLinksUnionTests(unittest.TestCase):
    def test_union_spelling_is_index_driven_branches(self):
        sql = creator_funding_links_sql("$1")
        # Three branches, each an equality the source/destination
        # indexes can drive; no OR predicate over the whole table.
        self.assertEqual(sql.count("UNION"), 2)
        self.assertIn("source_wallet=$1", sql)
        self.assertIn("destination_wallet=$1", sql)
        self.assertIn("funders.source_wallet=f.source_wallet", sql)
        self.assertNotIn(OR_SPELLING, sql)
        self.assertNotIn(OR_SPELLING_SOURCE, sql)
        self.assertEqual(
            sql.count("provider_agreement_count >= 2"), 4)

    def test_owners_variant_unions_holder_wallets(self):
        # Batch 8 removed the owners branches: they never fed the
        # related set and a hyperactive holder poisoned truncation.
        sql = creator_funding_links_sql(
            "$1",
            columns=("source_wallet, destination_wallet, "
                     "provider_agreement_count"))
        self.assertEqual(sql.count("UNION"), 2)
        self.assertNotIn("ANY(", sql)
        self.assertIn("provider_agreement_count", sql)
        self.assertNotIn(OR_SPELLING, sql)

    def test_no_related_set_site_keeps_or_spelling(self):
        for name in ("candidate_discovery.py", "api.py",
                     "holder_samples.py", "strategy_evidence.py"):
            source = (ROOT / "collector" / name).read_text(
                encoding="utf-8")
            # Demand sites use membership (batch 8); enumeration
            # sites keep the UNION helper.
            self.assertTrue(
                "creator_funding_links_sql" in source
                or "related_membership_sql" in source, name)
            self.assertNotIn(OR_SPELLING, source, name)
            self.assertNotIn(OR_SPELLING_SOURCE, source, name)

    def test_demand_lateral_keeps_truncation_and_null_semantics(self):
        # Batch 8: membership, no enumeration caps; NULL only for
        # an unknown creator.
        sql = cd.demand_flow_lateral_sql("q.mint", "l.creator", "$3", "$4")
        self.assertNotIn("LIMIT 2001", sql)
        self.assertNotIn("LIMIT 501", sql)
        self.assertIn("related_actors AS", sql)
        self.assertIn("CASE WHEN (SELECT known FROM related_known)", sql)
        self.assertIn("matched_sold * 100 >= bought * 80", sql)
        self.assertNotIn(OR_SPELLING, sql)
        # Router SQL carries the same lateral.
        self.assertNotIn(OR_SPELLING, cd.HOT_ROUTER_SQL)

    def test_router_flow_and_tiered_materialized_once(self):
        # Without MATERIALIZED the planner re-ran the demand
        # lateral per (base x probed) pair (180x for 4 probed).
        self.assertIn("flow AS MATERIALIZED", cd.HOT_ROUTER_SQL)
        self.assertIn("tiered AS MATERIALIZED", cd.HOT_ROUTER_SQL)


class RouterResilienceTests(unittest.TestCase):
    def setUp(self):
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None

    def tearDown(self):
        cd._HOT_ELIGIBILITY_COUNTS_CACHE.clear()
        cd._LAST_HOT_ROUTE_AT = None

    def test_router_budget_above_pool_timeout(self):
        self.assertGreater(cd.HOT_ROUTER_TIMEOUT_SECONDS, 10)
        source = inspect.getsource(cd.route_hot_candidates)
        self.assertIn("timeout=HOT_ROUTER_TIMEOUT_SECONDS", source)
        self.assertIn(
            "timeout=HOT_ELIGIBILITY_COUNTS_TIMEOUT_SECONDS", source)

    def test_counts_failure_never_blocks_routing(self):
        class Conn:
            def __init__(self):
                self.execute_calls = []

            async def fetchrow(self, sql, *args, **kwargs):
                raise TimeoutError("counts slow")

            async def execute(self, sql, *args, **kwargs):
                self.execute_calls.append((sql, args, kwargs))

            async def fetchval(self, sql, *args, **kwargs):
                return 2

        conn = Conn()
        with self.assertLogs(
                "pumppilot.candidate_discovery", level="WARNING"):
            self.assertTrue(asyncio.run(
                cd.route_hot_candidates(conn, now=1000.0)))
        self.assertEqual(len(conn.execute_calls), 1)
        sql, args, kwargs = conn.execute_calls[0]
        self.assertEqual(sql, cd.HOT_ROUTER_SQL)
        self.assertEqual(
            kwargs.get("timeout"), cd.HOT_ROUTER_TIMEOUT_SECONDS)


class SupersededIndexTests(unittest.TestCase):
    def test_retry_fair_is_superseded_and_dropped_by_149(self):
        self.assertIn("idx_collector_raw_retry_fair", SUPERSEDED_INDEXES)
        self.assertEqual(
            CONCURRENT_DROP_INDEX_MIGRATIONS[
                "149_raw_retry_fair_index_drop_final.sql"],
            ("idx_collector_raw_retry_fair",))
        migration = (
            MIGRATIONS / "149_raw_retry_fair_index_drop_final.sql"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "DROP INDEX CONCURRENTLY IF EXISTS "
            "idx_collector_raw_retry_fair", migration)
        # Create migration stays registered for fresh installs
        # (CONCURRENTLY cannot run in the transactional path); the
        # repair loop is what must skip it.
        self.assertEqual(
            CONCURRENT_INDEX_MIGRATIONS[
                "052_retry_queue_fairness_index.sql"],
            "idx_collector_raw_retry_fair")

    def test_every_drop_index_is_superseded(self):
        for index_names in CONCURRENT_DROP_INDEX_MIGRATIONS.values():
            for index_name in index_names:
                self.assertIn(index_name, SUPERSEDED_INDEXES)

    def test_repair_loop_skips_superseded(self):
        import collector.migrate as migrate
        source = inspect.getsource(migrate.main)
        self.assertIn("if index_name in SUPERSEDED_INDEXES", source)
        self.assertIn("if name not in SUPERSEDED_INDEXES", source)

    def test_multi_registry_members_not_silently_superseded(self):
        # If a future drop supersedes a 148 member, the repair loop
        # filters it; today none are superseded, so the full set
        # must still be repaired/verified.
        for index_names in CONCURRENT_MULTI_INDEX_MIGRATIONS.values():
            for index_name in index_names:
                self.assertNotIn(index_name, SUPERSEDED_INDEXES)

    def test_deploy_verification_names_149(self):
        script = (ROOT / "deployment" / "apply_vps_update.sh").read_text(
            encoding="utf-8")
        self.assertIn("migrations 124/135/149 drop it", script)


if __name__ == "__main__":
    unittest.main()
