import asyncio
import unittest

from collector.acceptance import (
    record_acceptance_event, summarize_hot_cycles, summarize_quote_attempts,
)


class _FakeConn:
    def __init__(self):
        self.executed = []

    async def execute(self, sql, *args):
        self.executed.append(sql)
        return "INSERT 0 1"


class _FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class _Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *args):
                return False
        return _Acquire()


class AcceptanceRecordTests(unittest.TestCase):
    def test_record_never_prunes_inline(self):
        # Batch 5: pruning moved to derived_retention bounded
        # batches; the insert path must never run the former
        # probabilistic unbounded DELETE.
        conn = _FakeConn()
        for _ in range(200):
            self.assertTrue(asyncio.run(record_acceptance_event(
                _FakePool(conn), kind="quote_attempt", mint="m",
                outcome="served_fresh", age_ms=100)))
        self.assertEqual(len(conn.executed), 200)
        self.assertTrue(all(
            sql.lstrip().upper().startswith("INSERT")
            for sql in conn.executed))


class AcceptanceSummaryTests(unittest.TestCase):
    def test_quote_attempts_reuse_throttle_duplicate_and_pct_le_1500(self):
        rows = [
            {"venue": "pumpswap", "source": "decision_endpoint",
             "outcome": "served_reused", "age_ms": 900, "reused": True,
             "duplicate": False, "fetch_ms": None, "lock_wait_ms": 3},
            {"venue": "pumpswap", "source": "decision_endpoint",
             "outcome": "served_fresh", "age_ms": 2_400, "reused": False,
             "duplicate": True, "fetch_ms": 8_000, "lock_wait_ms": 10},
            {"venue": "curve_or_pumpswap", "source": "decision_endpoint",
             "outcome": "throttled", "age_ms": None, "reused": False,
             "duplicate": False, "fetch_ms": None, "lock_wait_ms": 1},
            {"venue": "pumpswap", "source": "poller",
             "outcome": "served_fresh", "age_ms": None, "reused": False,
             "duplicate": None, "fetch_ms": 20_000, "lock_wait_ms": None},
        ]
        summary = summarize_quote_attempts(rows)
        self.assertEqual(summary["served"], 3)
        self.assertEqual(summary["reused_persisted"], 1)
        self.assertEqual(summary["throttle_conflicts"], 1)
        self.assertEqual(summary["duplicate_poller_endpoint"], 1)
        # Only served rows with a measured age count toward the %.
        self.assertEqual(summary["pct_served_age_le_1500ms"], 50.0)
        self.assertEqual(summary["served_age_histogram_ms"]["<=1000"], 1)
        self.assertEqual(summary["fetch_ms"]["n"], 2)
        self.assertEqual(
            summary["attempts_by_venue_source"]["pumpswap|poller"], 1)

    def test_empty_rows_report_no_events_not_zeros(self):
        summary = summarize_quote_attempts([])
        self.assertEqual(summary["status"], "no_quote_attempt_events")
        self.assertIsNone(summary["pct_served_age_le_1500ms"])

    def test_hot_cycles_latencies(self):
        rows = [
            {"detail": {"cycle_ms": 5_000, "grant_wait_ms": 1_500,
                        "http_ms": 200, "decode_ms": 3_000,
                        "discovered": 12, "decoded_attempts": 12,
                        "failed": 0}},
            {"detail": {"cycle_ms": 9_000, "grant_wait_ms": 4_500,
                        "http_ms": 400, "decode_ms": 4_000,
                        "discovered": 10, "decoded_attempts": 10,
                        "failed": 1}},
        ]
        summary = summarize_hot_cycles(rows)
        self.assertEqual(summary["cycles"], 2)
        self.assertEqual(summary["decoded_attempts"], 22)
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(summary["latencies"]["grant_wait_ms"]["p50_ms"], 3_000)


if __name__ == "__main__":
    unittest.main()
