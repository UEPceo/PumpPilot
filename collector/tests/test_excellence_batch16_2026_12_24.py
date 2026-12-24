# Batch 16: launch-repair expected-yield ordering (Pump/curve
# evidence first, ordering only, never exclusion) and realistic
# hot-decode latency admission (2.5 s/grant + 4 s margin).
import unittest

from collector import worker


class LaunchRepairYieldRankTests(unittest.TestCase):
    def test_yield_rank_definition(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertIn("created_anchor.signature", sql)
        self.assertIn("p.oldest_signature IS NULL", sql)
        self.assertIn(worker.PUMP_PROGRAM_ID, sql)
        self.assertIn("pumpfun_curve_quotes cq2", sql)
        self.assertIn("collector_decoded_events e2", sql)
        self.assertIn("pumpfun_pumpswap_quotes pq2", sql)
        self.assertIn("right(q.mint,4) = 'pump'", sql)
        self.assertLess(sql.index("THEN 0"), sql.index("THEN 1"))
        self.assertLess(sql.index("THEN 1"), sql.index("THEN 2"))
        self.assertLess(sql.index("THEN 2"),
                        sql.index("ELSE 3 END AS yield_rank"))

    def test_yield_rank_inside_activity_classes(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        self.assertLess(sql.index("buys_m5 >= 120"),
                        sql.index("repair_tier ASC"))
        self.assertLess(sql.index("repair_tier ASC"),
                        sql.index("yield_rank ASC"))
        self.assertLess(sql.index("yield_rank ASC"),
                        sql.index("THEN buys_m5 END"))
        self.assertLess(sql.index("THEN buys_m5 END"),
                        sql.index("COALESCE(pages_scanned,0)>0"))

    def test_ordering_only_never_exclusion(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        where = sql[sql.index("WHERE q.candidate_state"):
                    sql.index("SELECT mint, candles_1m_count")]
        self.assertNotIn("right(q.mint,4)", where)
        self.assertNotIn("yield_rank", where)
        for kept in ("candidate_state IN", "completeness<>'complete'",
                     "exhausted", "next_attempt_at"):
            self.assertIn(kept, sql)
        self.assertIn("LIMIT 64", sql)
        self.assertEqual(worker.LAUNCH_REPAIR_MAX_PAGES_PER_MINUTE, 4)

    def test_columns_and_thresholds_unchanged(self):
        sql = worker.LAUNCH_REPAIR_CANDIDATE_SQL
        for col in ("mint", "candles_1m_count", "cursor_signature",
                    "oldest_signature", "anchor_signature",
                    "created_anchor_signature", "buys_m5",
                    "yield_rank"):
            self.assertIn(col, sql)
        self.assertIn("buys_m5 >= 120", sql)
        self.assertIn("buys_m5 >= 40", sql)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)


class HotDeficitLatencyAdmissionTests(unittest.TestCase):
    def test_realistic_latency_model(self):
        self.assertEqual(
            worker.HOT_ACTIVITY_DECODE_SECONDS_PER_GRANT, 2.5)
        self.assertEqual(
            worker.HOT_ACTIVITY_DECODE_MARGIN_SECONDS, 4.0)

    def test_admission_boundaries(self):
        admits = worker.hot_deficit_admits
        # First grant: age + 2.5 + 4 < 30.
        self.assertTrue(admits(23.4, 0))
        self.assertFalse(admits(23.5, 0))
        self.assertFalse(admits(25.0, 0))
        # Seventh grant: age + 17.5 + 4 < 30.
        self.assertTrue(admits(8.4, 6))
        self.assertFalse(admits(8.5, 6))
        # Fresh buys still fill the cycle.
        self.assertTrue(admits(0.0, 6))

    def test_skipped_old_buy_frees_position_for_fresher(self):
        # EDF order oldest first: the 24 s buy is skipped without
        # consuming a position, so the 20 s buy behind it is
        # admitted as position 0.
        ages = [24.0, 20.0, 5.0]
        admitted = []
        for age in ages:
            if worker.hot_deficit_admits(age, len(admitted)):
                admitted.append(age)
        self.assertEqual(admitted, [20.0, 5.0])


if __name__ == "__main__":
    unittest.main()
