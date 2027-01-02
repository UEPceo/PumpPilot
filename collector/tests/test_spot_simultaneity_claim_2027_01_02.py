"""Spot simultaneity scheduling (2027-01-02): the coverage-pair
claim batch counts signatures, not rows, and ranks by stored views.

Production measurement behind the change (2027-01-02, live DB):
of 2,102 distinct pair signatures of the gapped mints touched in
6 h, 225 already held BOTH providers' hydrated transactions
(raw_transaction stored -- an attempt needs no RPC fetch) and 571
held one view (one fetch), yet only ~13 % of pair rows had ever
been attempted and ~1 % were terminal. The old claim spent its
LIMIT on rows: both provider rows of one signature consumed two
batch slots while the per-signature decode lease lets only one
attempt run, and the ranking ignored the stored views the decode
path already reuses (load_prehydrated_provider_transactions).

The fix is claim order and batch accounting only: one row per
(signature, slot) per batch (the row whose own provider view is
missing first), and stored_views DESC inside the unchanged tiers
so zero-fetch signatures close before one-fetch ones. Batch size,
candidate pool, eligibility, backoff and every decode gate are
unchanged.
"""
import re
import unittest

from collector.worker import COVERAGE_PAIR_CLAIM_BATCH, COVERAGE_PAIR_CLAIM_SQL


def _norm(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"\s+", " ", sql).strip()


class CoverageClaimSignatureBatchTests(unittest.TestCase):
    def test_batch_size_unchanged(self):
        self.assertEqual(COVERAGE_PAIR_CLAIM_BATCH, 12)

    def test_one_row_per_signature_via_row_number(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("ROW_NUMBER() OVER", sql)
        self.assertIn("PARTITION BY r.signature, r.slot", sql)
        self.assertIn("pairs.signature_rank=1", sql)

    def test_stored_views_ranked_inside_tiers(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("AS stored_views", sql)
        self.assertIn("v.raw_transaction IS NOT NULL", sql)
        claim_order = sql[sql.rindex("ORDER BY pairs.near_gate_tier"):]
        # Finish-first (remaining) still leads; stored views next,
        # ahead of the attempt-age and mint ordering.
        self.assertLess(
            claim_order.index("pairs.pair_rows_remaining ASC"),
            claim_order.index("pairs.stored_views DESC"))
        self.assertLess(
            claim_order.index("pairs.stored_views DESC"),
            claim_order.index("pairs.mint ASC"))

    def test_missing_view_row_preferred_within_signature(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        # The per-signature preference claims the row whose own
        # provider has no stored transaction first.
        self.assertIn("v.provider_id=r.provider_id", sql)
        self.assertIn("THEN 1 ELSE 0 END ASC", sql)

    def test_gates_and_bounds_unchanged(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn(
            "r.decode_status IN ('pending','transaction_unavailable')", sql)
        self.assertIn("r.retry_exhausted=FALSE", sql)
        self.assertIn("r.decode_attempts < 20", sql)
        self.assertIn("FOR UPDATE OF r SKIP LOCKED", sql)
        self.assertIn("LIMIT 32", sql)
        self.assertIn("LIMIT 8", sql)
        # The proven-impossible exclusions are interpolated into the
        # rendered SQL; their source-level presence is asserted by
        # test_excellence_batch31_2026_12_25.py.


if __name__ == "__main__":
    unittest.main()
