"""Fast lane (2026-12-28): budget allocation for near-complete
general-queue candidates, census proposal P-2 in operational form.

Unit coverage: the Python promotion mirror in collector/fast_lane
(arm selection, tiers, recency/TTL bounds, fail-closed on missing
or malformed signals) and the claim-SQL wiring in market_observer
(new lane 3 at the 15 s lane refresh, bounded cap, rotation
anti-starvation floor, quota returning to rotation, pre-existing
lanes untouched). Behavioural coverage against PostgreSQL lives in
test_fast_lane_claim_integration.py.
"""
import unittest

from collector import fast_lane, market_observer


def _dispersion(pieces=3, snapshot_ms=300_000, spread_ms=300_000):
    return {
        "pieces_dated": pieces,
        "piece_ages_ms": {"market_snapshot": snapshot_ms},
        "spread_ms": spread_ms,
        "min_age_ms": 0,
        "max_age_ms": spread_ms,
    }


class FastLaneArmTests(unittest.TestCase):
    def _arm(self, **overrides):
        kwargs = dict(
            candidate_state="awaiting_evidence",
            missing_count=4,
            dispersion=None,
            recent_buys_m5=None,
            evaluated_recently=True,
            seen_recently=True,
        )
        kwargs.update(overrides)
        return fast_lane.fast_lane_arm(**kwargs)

    def test_only_awaiting_evidence_promotes(self):
        self.assertIsNone(self._arm(
            candidate_state="awaiting_engine_input", missing_count=0))
        self.assertIsNone(self._arm(
            candidate_state="blocked", missing_count=1))
        self.assertIsNone(self._arm(
            candidate_state=None, missing_count=1))

    def test_proximity_arm_at_distance_three(self):
        self.assertEqual(self._arm(missing_count=3), "proximity")
        self.assertEqual(self._arm(missing_count=1), "proximity")

    def test_complete_evidence_never_promotes(self):
        # Distance 0 is the router's handoff case, not a refresh
        # candidate -- in every arm, however strong the signals.
        self.assertIsNone(self._arm(missing_count=0))
        self.assertIsNone(self._arm(
            missing_count=0, dispersion=_dispersion(),
            recent_buys_m5=500))

    def test_proximity_beats_other_arms(self):
        self.assertEqual(
            self._arm(missing_count=2, dispersion=_dispersion(),
                      recent_buys_m5=500),
            "proximity")

    def test_distance_four_needs_a_signal(self):
        self.assertIsNone(self._arm(missing_count=4))

    def test_activity_arm(self):
        self.assertEqual(
            self._arm(missing_count=4, recent_buys_m5=60), "activity")
        self.assertIsNone(self._arm(missing_count=4, recent_buys_m5=59))
        self.assertIsNone(self._arm(missing_count=5, recent_buys_m5=500))

    def test_dispersion_arm(self):
        self.assertEqual(
            self._arm(missing_count=4, dispersion=_dispersion()),
            "dispersion")

    def test_dispersion_arm_bounds(self):
        # Snapshot piece too fresh: nothing to re-synchronize.
        self.assertIsNone(self._arm(
            missing_count=4, dispersion=_dispersion(snapshot_ms=119_999)))
        # Spread too small: pieces already aligned.
        self.assertIsNone(self._arm(
            missing_count=4, dispersion=_dispersion(spread_ms=119_999)))
        # Too few dated pieces: dispersion is not measurable.
        self.assertIsNone(self._arm(
            missing_count=4, dispersion=_dispersion(pieces=2)))
        # Snapshot piece undated: cannot claim it is the stale one.
        self.assertIsNone(self._arm(
            missing_count=4,
            dispersion={"pieces_dated": 3, "piece_ages_ms": {},
                        "spread_ms": 300_000}))
        self.assertIsNone(self._arm(missing_count=4, dispersion={}))
        self.assertIsNone(self._arm(missing_count=4, dispersion=None))

    def test_recency_bounds_are_the_ttl(self):
        self.assertIsNone(self._arm(
            missing_count=1, evaluated_recently=False))
        self.assertIsNone(self._arm(
            missing_count=1, seen_recently=False))

    def test_fail_closed_on_unknown_distance(self):
        self.assertIsNone(self._arm(missing_count=None))
        self.assertIsNone(self._arm(missing_count=-1))

    def test_tiers_serve_proximity_first(self):
        self.assertLess(fast_lane.ARM_TIER["proximity"],
                        fast_lane.ARM_TIER["activity"])
        self.assertLess(fast_lane.ARM_TIER["activity"],
                        fast_lane.ARM_TIER["dispersion"])


class FastLaneSqlMirrorTests(unittest.TestCase):
    def test_sql_uses_module_constants(self):
        sql = fast_lane.fast_lane_sql("q", "(SELECT 42)")
        self.assertIn(
            f"BETWEEN 1 AND {fast_lane.PROXIMITY_MAX_MISSING}", sql)
        self.assertIn(
            f"BETWEEN 1 AND {fast_lane.DISPERSION_MAX_MISSING}", sql)
        self.assertIn(
            f">={fast_lane.DISPERSION_MIN_PIECES_DATED}", sql)
        self.assertIn(
            f">={fast_lane.DISPERSION_MIN_SNAPSHOT_AGE_MS}", sql)
        self.assertIn(
            f">={fast_lane.DISPERSION_MIN_SPREAD_MS}", sql)
        self.assertIn(
            f">={fast_lane.ACTIVITY_MIN_BUYS_M5}", sql)
        self.assertIn(
            f"interval '{fast_lane.EVALUATION_RECENCY_MINUTES} minutes'",
            sql)
        self.assertIn(f"interval '{fast_lane.LAST_SEEN_HOURS} hours'", sql)
        # The caller's activity expression is embedded, not rebuilt.
        self.assertIn("(SELECT 42)", sql)
        # Only awaiting_evidence promotes, in every arm.
        self.assertEqual(sql.count("candidate_state='awaiting_evidence'"), 3)
        # Tier order in the CASE matches ARM_TIER.
        self.assertLess(sql.index("THEN 0"), sql.index("THEN 1"))
        self.assertLess(sql.index("THEN 1"), sql.index("THEN 2"))


class FastLaneClaimSqlTests(unittest.TestCase):
    def test_lane_constants(self):
        self.assertEqual(market_observer.FAST_LANE_SNAPSHOT_LANE_MAX, 6)
        self.assertEqual(market_observer.ROTATION_LANE_MIN_SLOTS, 6)
        # Pre-existing budget shape untouched: pure reallocation.
        self.assertEqual(market_observer.BATCH_SIZE, 30)
        self.assertEqual(market_observer.NEAR_GATE_SNAPSHOT_LANE_MAX, 12)
        self.assertEqual(market_observer.WATCHLIST_SNAPSHOT_LANE_MAX, 6)
        self.assertEqual(
            market_observer.NEAR_GATE_SNAPSHOT_REFRESH_SECONDS, 15)
        self.assertEqual(market_observer.TOKEN_REFRESH_SECONDS, 30)

    def test_fast_lane_wired_as_lane_3_at_lane_refresh(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        self.assertIn("WHEN c.fast_arm IS NOT NULL THEN 3", sql)
        self.assertIn("ELSE 4 END AS lane", sql)
        # Fast lane shares the $4 (15 s) lane-refresh due window.
        self.assertIn("OR c.fast_arm IS NOT NULL", sql)
        self.assertIn("THEN ($4::int * interval '1 second')", sql)
        # The promotion predicate comes from collector.fast_lane.
        self.assertIn("AS fast_arm", sql)
        self.assertIn("jsonb_array_length(q.missing_evidence)", sql)

    def test_rotation_floor_protects_general_queue(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        # The fast allowance subtracts the rotation floor, bounded
        # by how many rotation mints are actually due.
        self.assertIn("rotation_due", sql)
        self.assertIn(
            f"LEAST({market_observer.ROTATION_LANE_MIN_SLOTS},"
            "rotation_due)", sql)
        # Rotation keeps the remainder after the fast lane's
        # *actual* take, so unused fast quota returns in-cycle.
        self.assertIn("-watch_taken-fast_taken", sql)

    def test_preexisting_lanes_unchanged(self):
        sql = market_observer.CLAIM_TOKENS_SQL
        self.assertIn("WHEN c.priority=0 THEN 0", sql)
        self.assertIn("WHEN c.near_gate THEN 1", sql)
        self.assertIn("WHEN c.watchlist THEN 2", sql)
        self.assertIn("lane_rank<=12", sql)
        self.assertIn("lane_rank<=6", sql)
        self.assertIn("LIMIT $2", sql)


if __name__ == "__main__":
    unittest.main()
