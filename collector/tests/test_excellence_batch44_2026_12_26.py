"""Batch 44 (2026-12-26): graph finalization repair deadline.

Production diagnosis (post-batch-43 funnel, 2026-12-26 12:45-13:16
UTC): 14k+ strategy observations, ALL Watch with stages_passed=0;
no candidate reached the strategy stages. Constructed hot/near-gate
envelopes died at the builder missing-evidence trio, co-occurring
~1:1 (graph 218, token-control 217, exit-quote 214). The dominant
hot mint's graph provider_agreement_coverage_pct was 98.71%, not
the exact 100 the builder requires: ~7 recent evidence groups were
single-provider, aged 7-29 minutes, and their missing-provider
getTransaction died on EVERY attempt with
rpc_slot_deadline_expired (710/710 getTransaction failures in the
window had that single reason; 59 decode_pending_incomplete_pair).
The finalization fetch inherited the 10 s hot-activity grant-wait
deadline -- a freshness budget for the 30 s organic window --
although its transactions are minutes old and their value is the
30-minute coverage window; and _hot_graph_finalize_registered
reported True ("completed") for attempts that never landed, so
the reserved slot's budget never returned to the other mint.

Fixes, scheduling/accounting only (thresholds, quorum, caps and
grant counts unchanged):
- Finalization fetches carry HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS
  (30 s): rank-0 EDF sorts them behind fresh hot buys (<=26 s)
  and ahead of background ranks, so they wait out a lull instead
  of being shed grant-free at 10 s.
- A finalization only reports completion when the exact event
  source for the missing provider actually landed; otherwise the
  caller returns the reserved slot's unused budget to the other
  mint in the same cycle.
"""
import inspect
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector import rpc_rate_limit, worker


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class _Pool:
    def __init__(self, conn):
        self.connection = conn

    def acquire(self):
        return _Acquire(self.connection)


class _Conn:
    """fetchval serves queued results in call order."""

    def __init__(self, results):
        self.results = list(results)
        self.calls = []

    async def fetchval(self, sql, *args):
        self.calls.append((sql, args))
        return self.results.pop(0)


def _candidate():
    return {
        "missing_provider_id": "provider-b",
        "present_provider_id": "provider-a",
        "signature": "sig", "slot": 7, "program_id": "prog",
        "mint": "mint1234", "event_index": 3,
    }


class RepairDeadlineTests(unittest.TestCase):
    def test_deadline_is_repair_class_not_freshness_class(self):
        deadline = worker.HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS
        # Above the 10 s hot-activity freshness default and the
        # 20 s background default it used to inherit by caller.
        self.assertGreater(deadline, 20.0)
        # Bounded: below the limiter's 120 s ticket ceiling and
        # the launch-repair class stays the longer precedent.
        self.assertLess(deadline, 120.0)
        self.assertEqual(deadline, 30.0)

    def test_caps_and_thresholds_unchanged(self):
        self.assertEqual(worker.HOT_GRAPH_FINALIZATION_MAX_SLOTS, 3)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)
        self.assertEqual(
            rpc_rate_limit.HOT_ACTIVITY_CAP_PER_MINUTE, 30)

    def test_finalize_passes_repair_deadline(self):
        src = inspect.getsource(worker._hot_graph_finalize_registered)
        self.assertIn(
            "deadline_seconds="
            "HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS", src)
        self.assertIn('caller="hot_activity_decode"', src)
        self.assertIn("only_provider_ids={missing_id}", src)

    def test_candidate_query_carries_event_index(self):
        src = inspect.getsource(worker._hot_graph_finalization_candidate)
        self.assertIn("de.event_index", src)


class FinalizeCompletionTests(unittest.IsolatedAsyncioTestCase):
    async def _run(self, conn, decode_result):
        provider_map = {
            "provider-b": SimpleNamespace(provider_id="provider-b")}
        with patch.object(
                worker, "decode_and_persist",
                new=AsyncMock(return_value=decode_result)) as decode:
            result = await worker._hot_graph_finalize_registered(
                _Pool(conn), object(), provider_map, {}, _candidate())
        return result, decode

    async def test_landed_source_reports_completion_and_deadline(self):
        conn = _Conn([42, True])
        result, decode = await self._run(conn, "attempted")
        self.assertTrue(result)
        kwargs = decode.await_args.kwargs
        self.assertEqual(
            kwargs["deadline_seconds"],
            worker.HOT_GRAPH_FINALIZATION_DEADLINE_SECONDS)
        self.assertEqual(kwargs["only_provider_ids"], {"provider-b"})
        self.assertEqual(kwargs["caller"], "hot_activity_decode")
        # The completion check judged the exact candidate event.
        exists_sql, exists_args = conn.calls[1]
        self.assertIn("collector_decoded_event_sources", exists_sql)
        self.assertEqual(
            exists_args, ("sig", 3, "prog", "provider-b"))

    async def test_shed_attempt_reports_incomplete(self):
        conn = _Conn([42, False])
        result, _decode = await self._run(conn, "attempted")
        self.assertFalse(result)

    async def test_lease_held_reports_incomplete_without_check(self):
        conn = _Conn([42])
        result, _decode = await self._run(conn, "lease_held")
        self.assertFalse(result)
        # Only the raw-row insert ran; no completion check needed.
        self.assertEqual(len(conn.calls), 1)


if __name__ == "__main__":
    unittest.main()
