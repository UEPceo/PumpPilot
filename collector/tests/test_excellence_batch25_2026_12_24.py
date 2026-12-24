# Batch 25 aggressive allocation: shadow near-gate on unused hot
# budget, dead-mint page economy, grant-cost admission, backfill
# only when unique is in deficit and rank can move it, adaptive
# hot period, halved slot-coverage batch, and no diagnostic
# Jupiter pair after a validated local tuple. Organic>=8,
# unique>=20, quorum, freshness and free quotas unchanged.
import inspect
import unittest
from pathlib import Path

from collector import rpc_rate_limit, slot_coverage, worker


class AggressiveHotAllocationTests(unittest.TestCase):
    def test_gates_and_caps_unchanged(self):
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)
        self.assertEqual(
            rpc_rate_limit.HOT_ACTIVITY_CAP_PER_MINUTE, 30)
        self.assertEqual(worker.HOT_ACTIVITY_SIGNATURES_PER_CYCLE, 10)

    def test_dual_prehydrated_admission_costs_no_grant_slot(self):
        # Behind 9 queued grant slots at age 20 s a normal buy
        # cannot persist in-window; a dual-prehydrated one can.
        self.assertFalse(worker.hot_deficit_admits(20.0, 9, 2))
        self.assertFalse(worker.hot_deficit_admits(20.0, 9, 1))
        self.assertTrue(worker.hot_deficit_admits(20.0, 9, 0))
        self.assertTrue(worker.hot_deficit_admits(5.0, 7, 2))

    def test_shadow_only_on_unused_budget(self):
        loop = inspect.getsource(worker.hot_activity_loop)
        self.assertIn("_hot_shadow_candidate(", loop)
        self.assertIn("if unused > 0:", loop)
        self.assertIn("hot_activity_shadow", loop)
        shadow = inspect.getsource(worker._hot_shadow_candidate)
        self.assertIn("awaiting_evidence", shadow)
        self.assertIn("unique_buyers_5m >= 12", shadow)
        self.assertIn(">= 120", shadow)
        self.assertIn("completeness='complete'", shadow)

    def test_dead_page_cooldown_and_peer_fallback(self):
        cycle = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("page_cooldown_dead", cycle)
        self.assertIn("_HOT_PAGE_COOLDOWN_UNTIL", cycle)
        self.assertIn("except Exception:", cycle)
        self.assertEqual(
            worker.HOT_PAGE_DEAD_COOLDOWN_SECONDS, 60.0)

    def test_backfill_only_unique_deficit_rank_can_move(self):
        cycle = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("if unique_deficit else 0", cycle)
        # Rank filter appears in both fresh and backfill tranches.
        self.assertGreaterEqual(
            cycle.count(
                "<= HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK"), 2)

    def test_adaptive_period_under_page_cap(self):
        loop = inspect.getsource(worker.hot_activity_loop)
        self.assertIn("cycle_unused > 0", loop)
        self.assertIn("period = min(10.0", loop)

    def test_slot_coverage_batch_halved(self):
        self.assertEqual(slot_coverage.BATCH_SIZE, 2)


class DiagnosticQuoteSkipTests(unittest.TestCase):
    def test_skip_when_local_tuple_validates(self):
        source = Path(
            "engine/src/bin/paper_runtime_daemon.rs").read_text()
        self.assertIn("skipped_local_tuple_validated", source)
        self.assertIn(
            ") && decision_quote_tuple_validates {", source)


if __name__ == "__main__":
    unittest.main()

# CI rerun: local full collector suite 2084 OK; first CI collector
# job failed without annotation detail (known timing flake class).

# Second CI rerun: Android job failed only on Maven Central HTTP 429
# after three Gradle attempts; other 6 jobs success.
# Third CI rerun: collector job alternating failure, local 2084 OK x3;
# Android success this run, other 5 success.
