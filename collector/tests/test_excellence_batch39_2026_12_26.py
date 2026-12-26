"""Batch 39 (2026-12-26): near-gate pre-arm so token-control
completes BEFORE the coincidence, and coverage-pair claim
finish-first.

Production diagnosis (traces of the first two post-batch-36
coincidences, 2026-12-26 03:37/03:56 UTC):
- Launch/token-control typed fields (creator_sold 60s/5m,
  related sold, wash, bundle, snipers, first-block) stay None
  while mint slot coverage of created_slot..+2 is incomplete,
  and the Rust daemon then names
  decision_quote_no_spend_coverage_cannot_unblock instead of
  spending/preparing the decision quote.
- Coverage stays incomplete because pair rows do not reach
  terminal-dual inside the mint's hot life: the coverage-pair
  claim batch (12/cycle) had no finish-first ordering, so it
  spread across the candidate pool while no mint finished.
- Holder sample + census only started at promotion (hot-only
  spend), so token-control evidence was born stale at the
  coincidence; vault identity is only as fresh as the quote
  polls that persist it.

Fixes (allocation only; thresholds, quorum, caps, batch sizes
unchanged):
- COVERAGE_PAIR_CLAIM_SQL ranks candidates and claimed rows
  by pair_rows_remaining ASC inside their tiers: the mint
  closest to complete coverage finishes first.
- Token-risk tier 1 is the shared near_gate_sql (same
  definition as both quote pollers, incl. buys>=120 arm), and
  holder/census due extends to tier 1; spend is re-proven
  against near_gate_sql at spend time in
  observe_token_risk_for_mint. Near-gate population measured
  at 0-2 mints in production.
"""
import re
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from collector import candidate_discovery as cd
from collector.worker import (
    COVERAGE_PAIR_CLAIM_BATCH, COVERAGE_PAIR_CLAIM_SQL,
    TOKEN_RISK_CANDIDATE_SQL, _holder_spend_allowed,
    observe_token_risk_for_mint,
)


def _norm(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"\s+", " ", sql).strip()


class CoveragePairClaimFinishFirstTests(unittest.TestCase):
    def test_remaining_count_computed_from_incomplete_pairs(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("AS pair_rows_remaining", sql)
        self.assertIn("collector_mint_slot_pairs", sql)
        self.assertIn("cv.complete=FALSE", sql)
        self.assertIn(
            "rn.decode_status IN ('pending','transaction_unavailable')",
            sql)

    def test_finish_first_ordering_in_pool_and_claim(self):
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        # Pool ranking: remaining ASC ahead of score.
        pool_order = sql[sql.index("FROM cand_pool pool"):]
        self.assertLess(pool_order.index("pool.pair_rows_remaining ASC"),
                        pool_order.index("pool.preselection_score"))
        # Final claim ranking: remaining ASC inside the tiers,
        # ahead of the decode-attempt age ordering.
        claim_order = sql[sql.rindex("ORDER BY pairs.near_gate_tier"):]
        self.assertLess(
            claim_order.index("pairs.pair_rows_remaining ASC"),
            claim_order.index("r.last_decode_attempt_at"))

    def test_batch_and_pool_bounds_unchanged(self):
        self.assertEqual(COVERAGE_PAIR_CLAIM_BATCH, 12)
        sql = _norm(COVERAGE_PAIR_CLAIM_SQL)
        self.assertIn("LIMIT 32", sql)
        self.assertIn("LIMIT 8", sql)
        self.assertIn("decode_attempts<20", sql.replace(" ", ""))


class NearGateTokenRiskTierTests(unittest.TestCase):
    def test_tier1_is_the_shared_near_gate_predicate(self):
        rendered = _norm(cd.near_gate_sql("q"))
        self.assertIn(rendered, _norm(TOKEN_RISK_CANDIDATE_SQL))
        self.assertIn("THEN 1 ELSE 2 END AS priority",
                      _norm(TOKEN_RISK_CANDIDATE_SQL))

    def test_holder_and_census_due_cover_tier1(self):
        sql = _norm(TOKEN_RISK_CANDIDATE_SQL)
        self.assertIn(
            "JOIN recent r ON r.mint=hs.mint AND r.priority<=1", sql)
        self.assertIn("OR (r.priority<=1 AND (", sql)
        self.assertIn("OR (r.priority<=1 AND COALESCE(c.provider_count,0)>=2",
                      sql)


def _pool_with_fetchval(value):
    conn = AsyncMock()
    conn.fetchval = AsyncMock(return_value=value)
    pool = MagicMock()
    pool.acquire.return_value.__aenter__ = AsyncMock(return_value=conn)
    pool.acquire.return_value.__aexit__ = AsyncMock(return_value=False)
    return pool


class HolderSpendAllowedTests(unittest.IsolatedAsyncioTestCase):
    async def test_hot_state_allows_without_near_gate(self):
        pool = _pool_with_fetchval("awaiting_engine_input")
        self.assertTrue(await _holder_spend_allowed(pool, "mint"))

    async def test_awaiting_state_blocks_without_near_gate(self):
        pool = _pool_with_fetchval("awaiting_evidence")
        self.assertFalse(await _holder_spend_allowed(pool, "mint"))

    async def test_near_gate_proof_allows(self):
        pool = _pool_with_fetchval(True)
        self.assertTrue(
            await _holder_spend_allowed(pool, "mint", near_gate=True))

    async def test_near_gate_proof_missing_blocks(self):
        pool = _pool_with_fetchval(False)
        self.assertFalse(
            await _holder_spend_allowed(pool, "mint", near_gate=True))

    async def test_missing_queue_row_blocks(self):
        pool = _pool_with_fetchval(None)
        self.assertFalse(
            await _holder_spend_allowed(pool, "mint", near_gate=True))


class NearGatePrearmSpendTests(unittest.IsolatedAsyncioTestCase):
    async def test_near_gate_mint_prearms_holders(self):
        # Queue row is awaiting_evidence; the near-gate proof
        # query (boolean) allows the spend.
        pool = _pool_with_fetchval(True)
        providers = ["alpha", "beta"]
        with patch("collector.worker.observe_mint_with_quorum",
                   new=AsyncMock(return_value={
                       "status": "available",
                       "owner_program": "token-program",
                       "supply_raw": "1000",
                   })), patch(
            "collector.worker.observe_holder_sample_external",
            new=AsyncMock(return_value={"status": "available"}),
        ) as holders:
            result = await observe_token_risk_for_mint(
                pool, object(), providers, "mint", near_gate=True)
        holders.assert_awaited_once()
        self.assertEqual(result["holder_status"], "available")

    async def test_stale_near_gate_mint_keeps_reservation(self):
        pool = _pool_with_fetchval(False)
        providers = ["alpha", "beta"]
        with patch("collector.worker.observe_mint_with_quorum",
                   new=AsyncMock(return_value={
                       "status": "available",
                       "owner_program": "token-program",
                       "supply_raw": "1000",
                   })), patch(
            "collector.worker.observe_holder_sample_external",
            new=AsyncMock(),
        ) as holders:
            result = await observe_token_risk_for_mint(
                pool, object(), providers, "mint", near_gate=True)
        holders.assert_not_awaited()
        self.assertEqual(result["holder_status"], "reserved_for_hot_set")


if __name__ == "__main__":
    unittest.main()
