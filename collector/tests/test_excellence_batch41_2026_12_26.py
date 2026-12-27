"""Batch 41 (2026-12-26): StrategyInput construction coverage for
hot / near-gate candidates.

Production diagnosis (RELAXED-SHADOW first reading, PR #746, plus
live funnel/queue measurement 2026-12-26 ~09:50 UTC):
- 72 h of paper_strategy_observations are dominated by
  preselection WATCH records (reason
  rust_strategy_input_not_constructed): ~2.39 M rows against only
  21 observations that reached a complete Rust evaluate_entry.
  The blockers on those 21 were stale_market_feed,
  token_market_risk_screen_failed, organic_demand_not_confirmed
  and price structure -- not the graph gate.
- Envelope construction is governed by ONE trigger: the daemon's
  per-cycle candidate_queue(batch=20) fetch. The queue ordered
  hot first, then preselection_score DESC / last_seen_at DESC.
  preselection_score is an evidence-completeness score, not a
  gate-proximity measure, and the queue's own demand fields are
  refreshed by a slow rotation, so a near-gate mint (shared
  near_gate_sql: candles>=29 and fresh unique>=20 or proven
  buys_m5>=120) had NO guaranteed slot in the 20: measured queue
  top-20 filled with score-30 / unique-0 mints while the live
  near-gate population was 2-3 mints.
- Hot and near-gate component producers were already tiered
  (coverage claim finish-first + near-gate tier, batch 39;
  near-gate quote scheduling class, batch 40; OHLCV hot /
  fresh-unique tier), so the remaining gap in the class was the
  construction selection itself.

Fix (selection only; thresholds, quorum, gates, batch size and
quotas unchanged):
- near_gate_sql / activity_buys_m5_sql move to
  collector/funding_links_sql.py (the shared-SQL home of the
  demand CTEs since batch 37) and are re-exported from
  candidate_discovery, byte-identical, so the queue API uses the
  exact predicate the quote pollers and token-risk already use.
- internal_candidate_queue orders hot, then near-gate, then
  score/last_seen, computes the near_gate flag per candidate
  from the shared definition, returns it in the payload and
  counts the live near-gate population. Every hot/near-gate
  mint is therefore inside the daemon's per-cycle batch and its
  StrategyInput envelope is constructed and evaluated each cycle.
"""
import inspect
import re
import unittest

from collector import api
from collector import candidate_discovery as cd
from collector.funding_links_sql import activity_buys_m5_sql, near_gate_sql


def _norm(text: str) -> str:
    text = re.sub(r"--[^\n]*", " ", text)
    return re.sub(r"\s+", " ", text).strip()


class SharedNearGateDefinitionTest(unittest.TestCase):
    def test_definitions_live_in_funding_links_and_are_reexported(self):
        self.assertIs(cd.near_gate_sql, near_gate_sql)
        self.assertIs(cd.activity_buys_m5_sql, activity_buys_m5_sql)
        self.assertEqual(cd.ACTIVITY_BUYS_M5_SQL, activity_buys_m5_sql())

    def test_near_gate_predicate_is_the_original(self):
        sql = _norm(near_gate_sql("c"))
        self.assertIn("c.candidate_state='awaiting_evidence'", sql)
        self.assertIn("c.candles_1m_count>=29", sql)
        self.assertIn("COALESCE(c.unique_buyers_5m,0)>=20", sql)
        self.assertIn("c.unique_buyers_as_of >= now()-interval '60 seconds'", sql)
        self.assertIn("COALESCE((SELECT MAX(ms.buys_m5)", sql)
        self.assertIn(",0)>=120", sql)

    def test_alias_validation_still_fail_closed(self):
        with self.assertRaises(ValueError):
            near_gate_sql("c; DROP TABLE")
        with self.assertRaises(ValueError):
            activity_buys_m5_sql("not an alias")


class CandidateQueueOrderingTest(unittest.TestCase):
    def test_queue_orders_hot_then_near_gate_then_score(self):
        source = _norm(inspect.getsource(api.internal_candidate_queue))
        # Batch 57: hot and near-gate keep the head; the tail
        # rotates by md5(mint, 10 s bucket) so the runtime's page
        # walks the whole active queue instead of re-evaluating
        # the same score head every cycle (997k ticks/day over
        # 636 mints). Score no longer orders the tail.
        self.assertIn(
            "ORDER BY (c.candidate_state='awaiting_engine_input') DESC,"
            "near_gate DESC,", source)
        self.assertIn("md5(c.mint||':'||", source)
        self.assertIn("c.mint ASC LIMIT $1", source)

    def test_queue_computes_flag_from_shared_definition(self):
        source = inspect.getsource(api.internal_candidate_queue)
        self.assertIn('COALESCE((NEAR_GATE_SQL),FALSE) AS near_gate', source)
        # Both queries substitute the one shared definition.
        self.assertEqual(
            source.count('.replace("NEAR_GATE_SQL", near_gate_sql("c"))'), 2)

    def test_queue_payload_and_counts_expose_near_gate(self):
        source = inspect.getsource(api.internal_candidate_queue)
        self.assertIn('"near_gate": row["near_gate"]', source)
        self.assertIn("count(*) FILTER (WHERE NEAR_GATE_SQL) AS near_gate",
                      _norm(source))


if __name__ == "__main__":
    unittest.main()
