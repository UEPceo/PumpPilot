# Batch 17: fresh tranche rank 0/1 + backfill cap 2 in organic
# deficit, age-derived EDF deadlines (local + global ticket),
# hot active-signature registry vs pending claim, and CPU cuts
# (single log scan per notification, eviction log rate limiting).
import asyncio
import inspect
import unittest

from collector import rpc_rate_limit, worker
from collector.rpc_rate_limit import (
    ProviderRateState, _SlotWaiter, _choose_waiter)


class HotDeficitTrancheTests(unittest.TestCase):
    def test_constants_and_gates_unchanged(self):
        self.assertEqual(
            worker.HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK, 1)
        self.assertEqual(worker.HOT_ACTIVITY_DEFICIT_BACKFILL_MAX, 2)
        self.assertEqual(worker.HOT_ACTIVITY_ORGANIC_MIN, 8)
        self.assertEqual(worker.HOT_ACTIVITY_UNIQUE_MIN, 20)
        self.assertEqual(
            rpc_rate_limit.HOT_ACTIVITY_CAP_PER_MINUTE, 30)

    def test_fresh_rank_filter_and_backfill_cap_in_cycle(self):
        source = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn(
            "hot_decode_yield_rank(known.get(sig))", source)
        self.assertIn(
            "<= HOT_ACTIVITY_DEFICIT_FRESH_MAX_YIELD_RANK", source)
        self.assertIn(
            "HOT_ACTIVITY_DEFICIT_BACKFILL_MAX",
            source)  # batch25: only when unique in deficit
        # Non-deficit branch keeps rank 2/3 eligible.
        self.assertIn("fresh_admitted = 0", source)

    def test_rank_mapping(self):
        rank = worker.hot_decode_yield_rank
        self.assertEqual(rank(("bought", True)), 0)
        self.assertEqual(rank(None), 1)
        self.assertEqual(rank(("bought", False)), 2)
        self.assertEqual(rank(("sold", True)), 3)


class HotDeadlineEdfTests(unittest.TestCase):
    def test_age_derived_deadline(self):
        deadline = worker.hot_decode_deadline_seconds
        # Batch 24: fresh deadline uncapped (block_time+26 s).
        self.assertEqual(deadline(0.0, True), 26.0)
        self.assertEqual(deadline(16.0, True), 10.0)
        self.assertEqual(deadline(20.0, True), 6.0)
        self.assertEqual(deadline(23.0, True), 3.0)
        self.assertEqual(deadline(25.0, True), 3.0)
        # Backfill stock waits behind fresh under EDF.
        self.assertEqual(deadline(60.0, True), 20.0)
        self.assertEqual(deadline(60.0, False), 10.0)

    def test_local_scheduler_edf_hot(self):
        async def run():
            state = ProviderRateState(asyncio.Lock())
            now = 1000.0
            fresh = _SlotWaiter(
                "decode", "hot_activity_decode", now,
                asyncio.get_running_loop().create_future(),
                deadline_at=now + 10.0)
            expiring = _SlotWaiter(
                "decode", "hot_activity_decode", now + 1.0,
                asyncio.get_running_loop().create_future(),
                deadline_at=now + 3.0)
            state.waiters.extend([fresh, expiring])
            self.assertIs(_choose_waiter(state, now), expiring)
        asyncio.run(run())

    def test_global_ticket_sql_edf_inside_rank0(self):
        sql = rpc_rate_limit._GLOBAL_CLAIM_SQL
        self.assertIn("MIN(deadline_at) AS deadline_at", sql)
        self.assertIn(
            "CASE WHEN priority_rank = 0 THEN deadline_at END", sql)
        self.assertIn("ASC NULLS LAST", sql)
        # Aging class floor from batch 15 intact.
        self.assertIn("priority_rank - 0.5", sql)

    def test_deadline_threaded_to_fetch(self):
        fetch = inspect.getsource(worker.fetch_transaction)
        self.assertIn("deadline_seconds", fetch)
        decode = inspect.getsource(worker.decode_and_persist)
        self.assertIn("deadline_seconds=deadline_seconds", decode)
        cycle = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("hot_decode_deadline_seconds(age, True)", cycle)


class HotRegistryTests(unittest.TestCase):
    def test_registry_checked_by_claim_and_enqueue(self):
        # Batch 18: refcounted _ACTIVE_DECODE_SIGNATURES replaces
        # the plain hot set; same producers, same claim/enqueue
        # checks, plus launch-repair registration.
        claim = inspect.getsource(worker._claim_pending_rows)
        self.assertIn("_ACTIVE_DECODE_SIGNATURES", claim)
        enqueue = inspect.getsource(
            worker.enqueue_persisted_notification)
        self.assertIn("_ACTIVE_DECODE_SIGNATURES", enqueue)
        cycle = inspect.getsource(worker._hot_activity_cycle)
        self.assertIn("_active_decode_signature(signature)", cycle)
        graph = inspect.getsource(worker._hot_graph_finalize_one)
        self.assertIn("_active_decode_signature", graph)
        repair = inspect.getsource(worker._launch_repair_attempt)
        self.assertIn("_active_decode_signature(signature)", repair)


class CpuScanTests(unittest.TestCase):
    def _notification(self, logs):
        return {"params": {"result": {"value": {
            "err": None, "logs": logs, "signature": "sig"}}}}

    def test_single_scan_verdicts_match_wrappers(self):
        program = worker.PUMP_PROGRAM_ID
        logs = [
            f"Program {program} invoke [1]",
            "Program log: Instruction: Buy",
            f"Program {program} success",
        ]
        notification = self._notification(logs)
        scanned = worker._scan_watched_instructions(
            notification, program)
        self.assertEqual(
            worker._admission_class_from_scan(scanned), "trade")
        self.assertEqual(
            worker.admission_class(notification, program), "trade")
        self.assertEqual(
            worker._classify_from_scan(
                notification, program, {}, scanned),
            worker.classify_notification_before_hydration(
                notification, program, {}))
        self.assertEqual(
            worker._trade_sample_shed_from_scans([scanned], "sig"),
            worker.generic_trade_sample_shed(
                notification, "sig", (program,)))

    def test_create_scan(self):
        program = worker.PUMP_PROGRAM_ID
        logs = [
            f"Program {program} invoke [1]",
            "Program log: Instruction: Create",
            f"Program {program} success",
        ]
        scanned = worker._scan_watched_instructions(
            self._notification(logs), program)
        self.assertEqual(
            worker._admission_class_from_scan(scanned), "create")
        self.assertFalse(
            worker._trade_sample_shed_from_scans([scanned], "sig"))

    def test_reception_single_scan(self):
        source = inspect.getsource(worker.consume_provider)
        self.assertIn("_scan_watched_instructions(", source)
        self.assertIn("_classify_from_scan(", source)
        self.assertIn("_trade_sample_shed_from_scans(", source)
        self.assertNotIn("generic_trade_sample_shed(", source)

    def test_eviction_logs_rate_limited(self):
        evict = inspect.getsource(
            worker._evict_stale_decode_queue_head)
        self.assertIn("evicted_total % 500", evict)
        enqueue = inspect.getsource(
            worker.enqueue_persisted_notification)
        self.assertIn("class_total % 500", enqueue)


if __name__ == "__main__":
    unittest.main()
