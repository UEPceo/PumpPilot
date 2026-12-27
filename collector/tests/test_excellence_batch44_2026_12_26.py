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

Anticipation (standing direction, same batch): preparation must
start while demand is RISING, not at the crossing. The hot loop
now samples (organic, unique) per mint each cycle; a mint whose
demand accelerated between samples (organic +2 or unique +5 over
a 5-90 s gap) and is already >=0.375 of the way to the gate earns
the same full finalization reservation as a near-miss, so the
graph leg completes during the climb. This prioritizes
PREPARATION only: the gate, the exact-100 bar and every
authorization rule are unchanged, and no rising signal authorizes
an entry by itself.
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


class DemandRisingTests(unittest.TestCase):
    def test_organic_acceleration_is_rising(self):
        self.assertTrue(worker.hot_demand_rising((3, 20), (5, 20), 20.0))

    def test_unique_acceleration_is_rising(self):
        self.assertTrue(worker.hot_demand_rising((3, 10), (3, 15), 30.0))

    def test_small_delta_is_not_rising(self):
        self.assertFalse(worker.hot_demand_rising((3, 20), (4, 22), 20.0))

    def test_falling_demand_is_not_rising(self):
        self.assertFalse(worker.hot_demand_rising((6, 40), (2, 30), 20.0))

    def test_gap_too_tight_is_noise(self):
        self.assertFalse(worker.hot_demand_rising((1, 5), (6, 30), 2.0))

    def test_gap_too_wide_is_a_different_moment(self):
        self.assertFalse(worker.hot_demand_rising((1, 5), (6, 30), 300.0))

    def test_missing_previous_sample_is_not_rising(self):
        self.assertFalse(worker.hot_demand_rising(None, (6, 30), 20.0))

    def test_unknown_counts_never_claim_demand(self):
        self.assertFalse(
            worker.hot_demand_rising((None, None), (None, None), 20.0))
        self.assertFalse(
            worker.hot_demand_rising((True, 5), (True, 9), 20.0))


class RisingReservationTests(unittest.TestCase):
    def test_trigger_requires_proximity_floor(self):
        self.assertFalse(worker.hot_rising_reserve_trigger([0.2], [True]))
        self.assertTrue(worker.hot_rising_reserve_trigger(
            [worker.HOT_RISING_PROXIMITY], [True]))
        self.assertFalse(worker.hot_rising_reserve_trigger([0.9], [False]))

    def test_rising_reserves_full_batch_below_near_miss(self):
        # Proximity 0.4 < HOT_NEAR_MISS_PROXIMITY and the primary
        # candidate is stale: without rising this reserves 0.
        self.assertEqual(worker.hot_graph_reserved_slots(
            3, any_meets=False, max_proximity=0.4,
            primary_fresh=False), 0)
        self.assertEqual(worker.hot_graph_reserved_slots(
            3, any_meets=False, max_proximity=0.4,
            primary_fresh=False, any_rising=True),
            worker.HOT_GRAPH_FINALIZATION_MAX_SLOTS)

    def test_loop_wires_slope_into_reservation(self):
        src = inspect.getsource(worker.hot_activity_loop)
        self.assertIn("hot_demand_rising(", src)
        self.assertIn("any_rising=hot_rising_reserve_trigger(", src)


if __name__ == "__main__":
    unittest.main()
