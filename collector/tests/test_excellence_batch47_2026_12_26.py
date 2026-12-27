"""Batch 47: census dequeue revalidation aligned with the spend gate.

Production measurement (2026-12-26, post batch 46, window from the
batch-46 deploy, ~25 min of collector logs):

- The three remaining component reasons in hot envelopes were the
  census label on token_control (418/456 envelopes), the launch
  checkpoint label (456/456, by construction) and
  pumpswap_quote_simulation_and_landing_incomplete (169/456, the
  dry PAPER producer's label; typed completeness only needs the
  depth tuple, present in 226/240 envelopes of the only near-gate
  mint). Of those, the only producer failure with a loop behind it
  was the census.
- Census worker lines: 51 -- 20 available, 4 available_fresh_existing,
  4 failed slot_spread, and 18 skipped_not_hot
  (reason=census_mint_left_hot_set), every skip an
  awaiting_evidence mint (L9B9aPcf 9, 42Y2EQdo 6, others 3).
- Root cause: batch 39 extended holder/census SPEND to near-gate
  tier 1, re-proven at spend time against the shared near_gate_sql
  (worker._holder_spend_allowed), so those mints' dual samples were
  bought and their censuses enqueued; but the census worker's
  dequeue revalidation (_census_mint_still_hot) kept the pre-39
  bar -- candidate_state exactly 'awaiting_engine_input' at the
  dequeue instant. Only one mint holds that state at a time
  (paper_candidate_queue: 1 awaiting_engine_input vs 3104
  awaiting_evidence at measurement), so near-gate censuses were
  skipped in a loop while the census-due SQL kept re-buying the
  holder pair to re-enqueue them: holder budget spent, census
  never run, related bound stayed arithmetic.

Fix pinned here: the dequeue revalidation judges the SAME
predicate that authorized the spend -- hot state OR the shared
near_gate_sql on the live queue row (the exact expression
worker._holder_spend_allowed(near_gate=True) runs). A mint that
decayed out of both still skips, fail-closed; any DB doubt still
skips. No threshold, cap, deadline or agreement bar changes.
"""
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import collector.holder_samples as hs
from collector.funding_links_sql import near_gate_sql


class _Conn:
    def __init__(self, value=None, error=None):
        self._value = value
        self._error = error
        self.queries = []

    async def fetchval(self, query, *args):
        self.queries.append((query, args))
        if self._error is not None:
            raise self._error
        return self._value

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Pool:
    def __init__(self, conn):
        self._conn = conn

    def acquire(self):
        return self._conn


class CensusDequeueRevalidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_hot_state_row_is_eligible(self):
        conn = _Conn(value=True)
        self.assertTrue(
            await hs._census_mint_still_hot(_Pool(conn), "mint-hot"))
        query, args = conn.queries[0]
        self.assertIn("candidate_state='awaiting_engine_input'", query)
        self.assertEqual(args, ("mint-hot",))

    async def test_predicate_is_the_spend_gate_near_gate_sql(self):
        # The dequeue query must embed the shared near-gate
        # definition verbatim (alias c), not a hand copy: the spend
        # gate in worker._holder_spend_allowed(near_gate=True) runs
        # exactly this expression.
        conn = _Conn(value=True)
        await hs._census_mint_still_hot(_Pool(conn), "mint-ng")
        query, _ = conn.queries[0]
        self.assertIn(near_gate_sql("c"), query)
        self.assertIn("FROM paper_candidate_queue c", query)

    async def test_near_gate_true_is_eligible_without_hot_state(self):
        # The production failure: state awaiting_evidence, near-gate
        # arm true -> the combined predicate returns True and the
        # census runs instead of skipping in a loop.
        conn = _Conn(value=True)
        self.assertTrue(
            await hs._census_mint_still_hot(_Pool(conn), "mint-ng"))

    async def test_decayed_mint_still_skips(self):
        conn = _Conn(value=False)
        self.assertFalse(
            await hs._census_mint_still_hot(_Pool(conn), "mint-cold"))

    async def test_missing_queue_row_skips(self):
        conn = _Conn(value=None)
        self.assertFalse(
            await hs._census_mint_still_hot(_Pool(conn), "mint-gone"))

    async def test_db_error_fails_closed(self):
        conn = _Conn(error=RuntimeError("db down"))
        self.assertFalse(
            await hs._census_mint_still_hot(_Pool(conn), "mint-err"))

    async def test_worker_spends_when_revalidation_passes(self):
        # End-to-end at the queue seam: with the aligned predicate
        # returning True, the serial worker runs the census; with
        # False it spends nothing (pre-existing behaviour, kept).
        hs._reset_census_queue_for_tests()
        try:
            with patch.object(hs, "_observe_holder_census",
                              new=AsyncMock(
                                  return_value={"status": "available"})
                              ) as observe, \
                 patch.object(hs, "_census_mint_still_hot",
                              AsyncMock(return_value=True)):
                result = hs._enqueue_holder_census(
                    object(), object(), [], "mint-ng", "prog",
                    "1000000", [{"amount_raw": "100000"}])
                self.assertEqual(result["status"], "queued")
                await hs._CENSUS_QUEUE.join()
            observe.assert_awaited_once()
        finally:
            hs._reset_census_queue_for_tests()


if __name__ == "__main__":
    unittest.main()
