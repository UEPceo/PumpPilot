"""Batch 36 (2026-12-26): conversion coincidence.

Production diagnosis: demand coincidences (organic>=8, unique>=20)
kept failing to convert because (a) graph coverage is judged over
every decoded event of the mint in 5 minutes, so single-source
events kept provider_agreement_coverage_pct below 100 and the
decision quote was never spent (coverage_cannot_unblock), while
graph finalization repaired only ONE event per hot cycle; and
(b) the router's organic jump still required maturity/candles
even when BOTH entry bars were already proven, so a young mint's
30 s window expired outside the hot set.

Fixes, allocation only (thresholds, quorum, caps unchanged):
- Near the gate, up to HOT_GRAPH_FINALIZATION_MAX_SLOTS slots of
  the same per-cycle total are reserved for graph finalization,
  with distinct signatures per batch.
- A full coincidence (organic>=8 AND unique>=20, gate-identical
  probe) jumps the hot router without the maturity condition.
"""
import inspect
import unittest

from collector import candidate_discovery as cd
from collector import worker


class GraphReservedSlotsTests(unittest.TestCase):
    def test_no_candidates_reserve_nothing(self):
        self.assertEqual(worker.hot_graph_reserved_slots(
            0, any_meets=True, max_proximity=1.0,
            primary_fresh=True), 0)

    def test_gate_met_reserves_up_to_max(self):
        self.assertEqual(worker.hot_graph_reserved_slots(
            5, any_meets=True, max_proximity=1.0,
            primary_fresh=False),
            worker.HOT_GRAPH_FINALIZATION_MAX_SLOTS)

    def test_near_miss_reserves_up_to_max(self):
        self.assertEqual(worker.hot_graph_reserved_slots(
            2, any_meets=False,
            max_proximity=worker.HOT_NEAR_MISS_PROXIMITY,
            primary_fresh=False), 2)

    def test_fresh_far_candidate_keeps_single_slot(self):
        self.assertEqual(worker.hot_graph_reserved_slots(
            3, any_meets=False, max_proximity=0.1,
            primary_fresh=True), 1)

    def test_stale_far_candidate_reserves_nothing(self):
        self.assertEqual(worker.hot_graph_reserved_slots(
            3, any_meets=False, max_proximity=0.1,
            primary_fresh=False), 0)


class GraphDistinctCandidatesTests(unittest.TestCase):
    def test_dedupes_signatures_and_caps(self):
        rows = [{"signature": "a"}, {"signature": "a"},
                {"signature": "b"}, {"signature": "c"}]
        chosen = worker.hot_graph_distinct_candidates(rows, 2)
        self.assertEqual(
            [row["signature"] for row in chosen], ["a", "b"])

    def test_empty_rows(self):
        self.assertEqual(worker.hot_graph_distinct_candidates([], 3), [])
        self.assertEqual(worker.hot_graph_distinct_candidates(None, 3), [])


class GraphCandidateSqlTests(unittest.TestCase):
    def test_candidate_query_is_parameterised_batch(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertIn("LIMIT $3", src)
        self.assertIn("de.relation IN ('bought','sold')", src)
        self.assertIn("hot_graph_distinct_candidates", src)

    def test_loop_reserves_batch_inside_same_total(self):
        src = inspect.getsource(worker.hot_activity_loop)
        self.assertIn("hot_graph_reserved_slots", src)
        self.assertIn("HOT_GRAPH_FINALIZATION_MAX_SLOTS", src)
        self.assertIn(
            "HOT_ACTIVITY_SIGNATURES_PER_CYCLE\n"
            "                                  - graph_reserved_count",
            src)


class RouterCoincidenceJumpTests(unittest.TestCase):
    def test_full_coincidence_jumps_without_maturity(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("OR unique_buyers_5m >= 20", sql)
        jump = sql.index("organic_buyers_30s >= 8")
        self.assertLess(jump, sql.index("unique_buyers_5m >= 20"))
        # The maturity path stays for organic-only jumps.
        self.assertIn("OR candles_1m_count >= 29", sql)


if __name__ == "__main__":
    unittest.main()
