"""Batch 37 (2026-12-26): coincidence -> hot latency, canonical
organic_30s, near-gate sell-quote pre-warm.

Production diagnosis (first post-batch-36 coincidence trace,
mint 4CbZj9jL, 2026-12-26 03:37 UTC): the trace's 391 s
"promotion latency" was a lease-renewal stamp misread as a
promotion (the mint already had hot focus and shadow snapshots
before the coincidence), and the envelope organic count (4-7)
tracked the shadow count (7-8) within timing. The real,
measured defects of the same class were:

- The demand definition existed as two hand-copied SQL texts
  (candidate_discovery lateral vs api._sec_launch_flow) that
  claimed to mirror each other with nothing enforcing it.
- The router only probed exact demand on a snapshot surge for
  MATURE mints; a young surging mint waited for the queue
  refresh rotation (70 rows/cycle over ~2.4 k awaiting mints),
  longer than the 30 s organic window.
- Both quote pollers' near-gate pre-warm required the queue's
  unique count to be <=60 s old; that count is refreshed by
  the same slow rotation, so the pre-warm missed surging mints
  and their sell quote was stale at the coincidence.

Fixes (allocation/definition only; thresholds, quorum, caps
unchanged):
- funding_links_sql.demand_flow_ctes_sql is the single
  canonical CTE chain; both queries build on it.
- Router surge probe fires on buys_m5>=40 at any maturity.
- candidate_discovery.near_gate_sql is shared by both pollers
  and also fires on snapshot-proven activity buys_m5>=120.
"""
import re
import unittest

from collector import api, candidate_discovery as cd
from collector import pumpfun_curve_quotes as curve_quotes
from collector import pumpswap_quotes
from collector.funding_links_sql import demand_flow_ctes_sql


def _norm(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"\s+", " ", sql).strip()


def _cte_chain(sql: str) -> str:
    """The WITH chain up to (not including) the final SELECT."""
    chain = _norm(sql)
    marker = "FROM events e"
    assert marker in chain
    chain = chain[:chain.rindex(" SELECT ", 0, chain.rindex(marker))]
    return chain.lstrip("(")


class CanonicalDemandDefinitionTests(unittest.TestCase):
    def test_both_queries_share_the_canonical_cte_chain(self):
        lateral = cd.demand_flow_lateral_sql(
            "q.mint", "l.creator", "$3", "$4")
        envelope = api.launch_flow_sql()
        self.assertEqual(
            _cte_chain(lateral),
            _cte_chain(envelope).replace("$2::text", "$2").replace(
                "($3::text[])[1]", "$3").replace(
                "($3::text[])[2]", "$4").replace("$1", "q.mint").replace(
                "$2", "l.creator"))

    def test_generator_is_the_single_source(self):
        lateral = cd.demand_flow_lateral_sql(
            "q.mint", "l.creator", "$3", "$4")
        chain = demand_flow_ctes_sql("q.mint", "l.creator", "$3", "$4")
        self.assertIn(_norm(chain), _norm(lateral))
        envelope = api.launch_flow_sql()
        self.assertIn(
            _norm(demand_flow_ctes_sql(
                "$1", "$2::text", "($3::text[])[1]", "($3::text[])[2]")),
            _norm(envelope))

    def test_counts_keep_gate_exclusions_and_null_semantics(self):
        for sql in (cd.demand_flow_lateral_sql(
                        "q.mint", "l.creator", "$3", "$4"),
                    api.launch_flow_sql()):
            text = _norm(sql)
            self.assertIn("END AS organic_buyers_30s", text)
            self.assertIn("END AS unique_buyers_5m", text)
            self.assertIn("interval '30 seconds'", text)
            for excluded in ("related_actors", "wash", "quarantined",
                             "cross_wash"):
                self.assertIn(
                    f"(SELECT actor_wallet FROM {excluded})", text)

    def test_thresholds_not_in_sql(self):
        # The 8/20 bars live in the gate, never in the count SQL.
        for sql in (cd.demand_flow_lateral_sql(
                        "q.mint", "l.creator", "$3", "$4"),
                    api.launch_flow_sql()):
            self.assertNotIn(">= 8", _norm(sql))
            self.assertNotIn(">=8", _norm(sql))


class RouterSurgeProbeTests(unittest.TestCase):
    def test_surge_probe_no_longer_requires_maturity(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("OR buys_m5 >= 40", sql)
        self.assertNotIn("is_mature AND buys_m5 >= 40", sql)

    def test_age_reprobe_stays_mature_bounded(self):
        self.assertIn(
            "is_mature AND unique_buyers_as_of IS NOT NULL",
            cd.HOT_ROUTER_SQL)

    def test_full_coincidence_jump_kept_from_batch36(self):
        sql = cd.HOT_ROUTER_SQL
        self.assertIn("organic_buyers_30s >= 8", sql)
        self.assertIn("OR unique_buyers_5m >= 20", sql)


class NearGatePrewarmTests(unittest.TestCase):
    def test_shared_predicate_shape(self):
        pred = cd.near_gate_sql("c")
        self.assertIn("candidate_state='awaiting_evidence'", pred)
        self.assertIn("candles_1m_count>=29", pred)
        self.assertIn("unique_buyers_5m,0)>=20", pred)
        self.assertIn(">=120", pred)  # snapshot activity surge arm

    def test_both_pollers_use_the_shared_predicate(self):
        rendered = _norm(cd.near_gate_sql("c"))
        for sql in (curve_quotes.CURVE_QUOTE_CANDIDATE_SQL,
                    pumpswap_quotes.PUMPSWAP_QUOTE_CANDIDATE_SQL):
            text = _norm(sql)
            # The shared predicate is rendered verbatim, three
            # times per poller (is_near_gate, due override, tier).
            self.assertEqual(text.count(rendered), 3)

    def test_alias_guard(self):
        with self.assertRaises(ValueError):
            cd.near_gate_sql("c; DROP TABLE")


if __name__ == "__main__":
    unittest.main()
