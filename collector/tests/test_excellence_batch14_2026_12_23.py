# Batch 14: launch-repair activity jump for partials outside hot,
# proven-dead re-probe rotation (buys=0 dwell cap, weak latch gets
# no hourly reset, activity-ordered re-probe), coincidence.
import unittest

from collector import candidate_discovery as cd
from collector import worker


class LaunchRepairActivityJumpTests(unittest.TestCase):
    def test_high_activity_jumps_every_tier(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("buys_m5 >= 120", sql)
        # Jump key precedes repair tier and started paging.
        self.assertLess(sql.index("buys_m5 >= 120"),
                        sql.index("repair_tier ASC"))
        self.assertLess(sql.index("repair_tier ASC"),
                        sql.index("THEN buys_m5 END"))
        self.assertLess(sql.index("THEN buys_m5 END"),
                        sql.index("COALESCE(pages_scanned,0)>0"))

    def test_started_hysteresis_keeps_jump_at_40(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("COALESCE(pages_scanned,0) > 0", sql)
        self.assertIn("AND buys_m5 >= 40", sql)

    def test_unique_only_when_fresh(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn(
            "unique_buyers_as_of", sql)
        self.assertIn("interval '60 seconds'", sql)
        self.assertNotIn("q.unique_buyers_5m DESC", sql)

    def test_exclusions_and_budget_unchanged(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("exhausted", sql)
        self.assertIn("next_attempt_at", sql)
        self.assertIn("LIMIT 64", sql)
        self.assertEqual(worker.LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE, 4)
        # Columns consumed by _launch_repair_attempt survive.
        for col in ("mint", "candles_1m_count", "cursor_signature",
                    "oldest_signature", "anchor_signature",
                    "created_anchor_signature", "buys_m5"):
            self.assertIn(col, sql)


class ProvenDeadRotationTests(unittest.TestCase):
    def test_reprobe_dwell_capped_at_one_lease(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("AND NOT (proven_dead", sql)
        self.assertIn("buys_m5 >= 120", sql)
        self.assertLess(sql.index("AND NOT (proven_dead"),
                        sql.index("rn <= $1"))

    def test_weak_latch_gets_no_hourly_reset(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn(
            "hot_since_at >= now()-interval '60 minutes'", sql)
        self.assertIn("OR (buys_m5 IS NOT NULL AND buys_m5 < 40)",
                      sql)

    def test_reprobe_ordered_by_activity_then_latch(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertLess(
            sql.index("(CASE WHEN proven_dead THEN buys_m5 END)"),
            sql.index(
                "(CASE WHEN proven_dead THEN hot_since_at END)"))

    def test_demand_bars_unchanged(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("organic_buyers_30s >= 8", sql)
        self.assertIn("organic_buyers_30s >= 5", sql)
        self.assertIn("unique_buyers_5m >= 14", sql)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)


if __name__ == "__main__":
    unittest.main()
