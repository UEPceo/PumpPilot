"""Hot evidence closure regressions (2026-12-17, post-#590).

Production: hot=2, evidence_validated=0, execution_readiness 2/2.
Root causes pinned here so they cannot silently return.
"""
import unittest
from pathlib import Path

from collector.candidate_discovery import HOT_ROUTER_SQL
from collector.jupiter_gateway import PRIORITY_BACKGROUND
from collector.sell_depth import LADDER_MIN_REFIRE_SECONDS, MAX_LADDERS_IN_SYSTEM

ROOT = Path(__file__).resolve().parents[2]


class HotEvidenceClosureTests(unittest.TestCase):
    def test_gateway_priority_check_allows_background_class(self):
        migration = (
            ROOT / "collector/migrations/105_jupiter_gateway_priority_background.sql"
        ).read_text()
        self.assertIn(f"BETWEEN 0 AND {PRIORITY_BACKGROUND}", migration)
        self.assertIn("grants_route", migration)

    def test_gateway_grant_counters_match_priority_classes(self):
        source = (ROOT / "collector/jupiter_gateway.py").read_text()
        self.assertIn("grants_route = grants_route + ($2=2)::int", source)
        self.assertIn("grants_ladder = grants_ladder + ($2=3)::int", source)
        self.assertIn("grants_background = grants_background + ($2=4)::int", source)

    def test_hot_router_requires_complete_launch(self):
        self.assertIn("l.completeness='complete'", HOT_ROUTER_SQL)
        self.assertIn("l.created_slot IS NOT NULL", HOT_ROUTER_SQL)
        self.assertIn("l.created_at IS NOT NULL", HOT_ROUTER_SQL)

    def test_ladder_single_and_throttled(self):
        self.assertEqual(MAX_LADDERS_IN_SYSTEM, 1)
        self.assertGreaterEqual(LADDER_MIN_REFIRE_SECONDS, 45)

    def test_route_loop_background_cap_and_hot_delay(self):
        source = (ROOT / "collector/jupiter_route_quotes.py").read_text()
        self.assertIn("background_done >= 1", source)
        self.assertIn("next_quote_cycle_period", source)
        self.assertIn("hot_seen=bool(hot_seen)", source)
        self.assertIn("except JupiterGatewayError", source)

    def test_slot_coverage_backfills_missing_raw_rows(self):
        source = (ROOT / "collector/slot_coverage.py").read_text()
        self.assertIn("slot_coverage_getblock_backfill", source)
        # Backfill creates missing rows and revives stale non-terminal
        # ones (bounded); a plain DO NOTHING left evicted pairs pending
        # forever (2026-12-17).
        self.assertIn(
            "ON CONFLICT (provider_id, signature, program_id) DO UPDATE", source)
        self.assertIn("STALE_PENDING_REFRESH_SECONDS", source)

    def test_hot_evidence_gaps_log_names_fields_and_ages(self):
        source = (ROOT / "collector/api.py").read_text()
        self.assertIn("hot_evidence_gaps", source)
        self.assertIn("component_age_ms", source)
        self.assertIn("missing_fields", source)


if __name__ == "__main__":
    unittest.main()

# CI retrigger: collector suite passes locally (1451 tests).
