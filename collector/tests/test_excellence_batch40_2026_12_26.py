"""Batch 40 (2026-12-26): near-gate quote scheduling class, so
execution_readiness / sell quote are fresh BEFORE the coincidence.

Production diagnosis (post-batch-39 measurement, 2026-12-26
08:34-08:40 UTC):
- No new coincidence post-39 yet (shadow max organic 0 in the
  first window; market quiet), but the near-gate population by
  the buys>=120 arm was 3 graduated PumpSwap mints whose latest
  persisted quotes were 103-146 s old -- at/past the 120 s
  envelope component bound -- with one mint's next_attempt_at
  212 s out after a transient fee-account conflict.
- Both quote pollers already treated near-gate as hot-class for
  SELECTION (due override, tier-1 order) and FETCH (evidence
  priority), but recorded the result with the GENERIC scheduling
  class: success refreshed at 180 s (past the 120 s component
  bound) and failures backed off 120-900 s (PumpSwap) /
  120-1800 s (curve). Between sparse successes (fee-account
  provider conflicts, stale priority-fee samples) the quote the
  gate would judge aged out before any coincidence could use it.

Fix (scheduling class only; thresholds, quorum, batch sizes,
pacing and the decision-endpoint +90 s guard unchanged):
- PumpSwap poller records near-gate attempts with hot=True
  (refresh 60 s, retry 15/30/60 s) and tags the acceptance event
  with near_gate for before/after measurement.
- Curve poller records prewarm (near-gate) observes with
  hot=True (refresh 105 s, retry 15/30/60 s), on both the fetch
  and the observe-timeout paths, and the terminal-verdict
  cross-record to the PumpSwap owner uses the same class.
- Venue precedence needs no change: batch 21 already prefers a
  complete local curve/PumpSwap tuple over Jupiter and uses
  Jupiter only when it routes admissibly (pinned by
  test_execution_venue.py); nothing here invents a route/quote.
"""
import inspect
import re
import unittest
from unittest.mock import AsyncMock, MagicMock

from collector import pumpfun_curve_quotes as cq
from collector import pumpswap_quotes as pq


def _norm(text: str) -> str:
    text = re.sub(r"--[^\n]*", " ", text)
    return re.sub(r"\s+", " ", text).strip()


class _FakeTxn:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeConn:
    def __init__(self, previous_failures=0):
        self.previous_failures = previous_failures
        self.executed = []

    def transaction(self):
        return _FakeTxn()

    async def fetchval(self, sql, *args):
        return self.previous_failures

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "INSERT 0 1"


class _FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _FakeAcquire(self.conn)


class PumpSwapSchedulingClassTests(unittest.IsolatedAsyncioTestCase):
    async def test_near_gate_class_success_refreshes_inside_bound(self):
        conn = _FakeConn()
        await pq.record_pumpswap_quote_poll_result(
            _FakePool(conn), "mint", "ok", hot=True)
        delay = conn.executed[0][1][1]
        self.assertEqual(delay, pq.PUMPSWAP_HOT_QUOTE_REFRESH_SECONDS)
        self.assertLessEqual(delay, 120)

    async def test_generic_class_success_refresh_exceeds_bound(self):
        # Pins the pre-batch-40 defect being fixed: the generic
        # refresh (180 s) is longer than the 120 s component age
        # bound, so a generic-class near-gate quote went stale
        # between successes by construction.
        conn = _FakeConn()
        await pq.record_pumpswap_quote_poll_result(
            _FakePool(conn), "mint", "ok", hot=False)
        delay = conn.executed[0][1][1]
        self.assertEqual(delay, pq.PUMPSWAP_QUOTE_REFRESH_SECONDS)
        self.assertGreater(delay, 120)

    async def test_near_gate_class_failure_retries_fast(self):
        self.assertEqual(
            pq._pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict", 1, hot=True), 15)
        # Batch 43 supersedes the failures=3 -> 60 s expectation for
        # the transient slot-timing class: measured droughts of
        # 300-550 s on an active hot pool showed the exponent spaces
        # attempts past the 120 s bound, so this class now retries
        # flat at the base delay (see test_batch43).
        self.assertEqual(
            pq._pumpswap_quote_retry_delay(
                "fee_account_provider_state_conflict", 3, hot=True), 15)
        generic = pq._pumpswap_quote_retry_delay(
            "fee_account_provider_state_conflict", 1, hot=False)
        self.assertGreaterEqual(generic, 120)

    def test_poller_records_near_gate_with_hot_class(self):
        source = _norm(inspect.getsource(pq.pumpswap_quote_loop))
        self.assertIn(
            "hot=is_hot or is_near_gate", source)
        self.assertIn('"near_gate": is_near_gate', source)

    def test_generic_constants_unchanged(self):
        self.assertEqual(pq.PUMPSWAP_QUOTE_REFRESH_SECONDS, 180)
        self.assertEqual(pq.PUMPSWAP_QUOTE_BATCH, 2)
        self.assertEqual(pq.PUMPSWAP_HOT_QUOTE_DUE_OVERRIDE_SECONDS, 45)


class CurveSchedulingClassTests(unittest.IsolatedAsyncioTestCase):
    async def test_near_gate_class_success_refreshes_inside_bound(self):
        conn = _FakeConn()
        pool = _FakePool(conn)
        cq._QUOTE_CLAIM_CONTEXT.set((None, None))
        await cq.record_quote_poll_result(
            pool, "mint", "ok", hot=True)
        refresh = conn.executed[0][1][2]
        self.assertEqual(refresh, cq.HOT_QUOTE_REFRESH_SECONDS)
        self.assertLessEqual(refresh, 120)

    async def test_generic_class_success_refresh_exceeds_bound(self):
        conn = _FakeConn()
        pool = _FakePool(conn)
        cq._QUOTE_CLAIM_CONTEXT.set((None, None))
        await cq.record_quote_poll_result(
            pool, "mint", "ok", hot=False)
        refresh = conn.executed[0][1][2]
        self.assertEqual(refresh, cq.QUOTE_REFRESH_SECONDS)
        self.assertGreater(refresh, 120)

    def test_observe_quoted_records_prewarm_with_hot_class(self):
        source = _norm(inspect.getsource(cq._observe_quoted))
        self.assertIn(
            "record_quote_poll_result( pool, mint, outcome, "
            "hot=is_hot or prewarm)", source)
        # Fetch path and timeout path both record with the class.
        self.assertEqual(
            source.count("hot=is_hot or prewarm"), 2)
        timeout_tail = source[source.index('"observe_timeout"'):]
        self.assertIn("hot=is_hot or prewarm", timeout_tail)

    def test_terminal_cross_record_uses_hot_class(self):
        source = _norm(inspect.getsource(cq._observe_curve_mint_claimed))
        self.assertIn(
            "record_pumpswap_quote_poll_result( pool, mint, outcome, "
            "hot=hot or prewarm)", source)

    def test_generic_constants_and_decision_guard_unchanged(self):
        self.assertEqual(cq.QUOTE_REFRESH_SECONDS, 180)
        self.assertEqual(cq.BATCH_LIMIT, 2)
        self.assertEqual(cq.HOT_QUOTE_DUE_OVERRIDE_SECONDS, 100)
        source = _norm(inspect.getsource(cq.record_quote_poll_result))
        self.assertIn("DECISION_QUOTE_NEXT_ATTEMPT_SECONDS", source)
        self.assertIn("decision_endpoint", source)


if __name__ == "__main__":
    unittest.main()
