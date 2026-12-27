"""Batch 53: hot-lease arm of the near-gate snapshot lane.

Production measurement (2026-12-27): hot mints are typically
``awaiting_evidence`` with queue score 10 and unique_buyers_5m=0,
so they qualified for neither the hot lane (awaiting_engine_input)
nor the near-gate lane (fresh unique>=12 or buys_m5>=120) and fell
to the general rotation, whose real revisit was ~238 s against the
120 s token_snapshot freshness budget: ~54 % of hot snapshot gaps
were stale by construction. Batch 53 adds the live hot lease
(hot_since_at within HOT_SNAPSHOT_LANE_LEASE_MINUTES) as a third
arm of the existing near-gate predicate in CLAIM_TOKENS_SQL, so a
hot mint rides the bounded 12-mint lane at the 15 s refresh. Same
30-mint DexScreener batch, same request rate, no new calls, no
threshold or gate changes; allocation only. Behavioural coverage
(lane membership, due windows, lane cap, batch limit) lives in
test_market_observer_claim_integration.py.
"""
import unittest

from collector import market_observer


def _near_gate_expression(sql: str) -> str:
    start = sql.index("bool_or(q.candidate_state='awaiting_evidence'")
    end = sql.index("AS near_gate", start)
    return sql[start:end]


class HotSnapshotLaneBatch53Tests(unittest.TestCase):
    def test_hot_lease_window_constant(self):
        # The router's lease is 8 minutes; the snapshot lane accepts
        # stamps up to 10 minutes old to absorb renewal jitter.
        self.assertEqual(market_observer.HOT_SNAPSHOT_LANE_LEASE_MINUTES, 10)

    def test_lane_shape_unchanged(self):
        # The hot arm rides the existing bounded lane: cap, refresh
        # and the generic rotation refresh/batch are untouched.
        self.assertEqual(market_observer.NEAR_GATE_SNAPSHOT_LANE_MAX, 12)
        self.assertEqual(market_observer.NEAR_GATE_SNAPSHOT_REFRESH_SECONDS, 15)
        self.assertEqual(market_observer.TOKEN_REFRESH_SECONDS, 30)
        self.assertEqual(market_observer.BATCH_SIZE, 30)

    def test_claim_sql_has_hot_lease_arm_inside_near_gate(self):
        expr = _near_gate_expression(market_observer.CLAIM_TOKENS_SQL)
        self.assertIn("q.hot_since_at IS NOT NULL", expr)
        self.assertIn("q.hot_since_at", expr)
        self.assertIn("now()-interval '10 minutes'", expr)

    def test_claim_sql_keeps_existing_near_gate_arms(self):
        expr = _near_gate_expression(market_observer.CLAIM_TOKENS_SQL)
        # Fresh unique>=12 arm (batch 32) and buys_m5>=120 activity
        # arm (batch 43) stay exactly as they were.
        self.assertIn("COALESCE(q.unique_buyers_5m,0)>=12", expr)
        self.assertIn("q.unique_buyers_as_of", expr)
        self.assertIn("interval '60 seconds'", expr)
        self.assertIn("ms.buys_m5", expr)
        self.assertIn(">=120", expr)

    def test_claim_sql_lane_and_due_wiring_unchanged(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        # near_gate still maps to lane 1 and to the $4 (15 s) due.
        self.assertIn("WHEN c.near_gate THEN 1", sql)
        self.assertIn("WHEN c.near_gate", sql)
        self.assertIn("THEN ($4::int * interval '1 second')", sql)
        # Lane cap and total batch limit still bound the claim.
        self.assertIn("lane_rank<=12", sql)
        self.assertIn("LIMIT $2", sql)


if __name__ == "__main__":
    unittest.main()
