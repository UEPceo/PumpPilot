import json
import unittest
from datetime import datetime, timedelta, timezone

from collector.opportunity_age import (
    FRESHNESS_GATE_MS,
    aggregate_opportunity_age,
    percentile,
    sample_opportunity_age,
)

NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)


def evidence(max_age_ms, *, sell_quote=True, pieces=None, spread_ms=1000.0):
    return {
        "sell_quote_available": sell_quote,
        "evidence_dispersion": {
            "max_age_ms": max_age_ms,
            "spread_ms": spread_ms,
            "piece_ages_ms": pieces or {"market_snapshot": max_age_ms},
        },
    }


class PercentileTests(unittest.TestCase):
    def test_percentile_cont_semantics(self):
        self.assertIsNone(percentile([], 0.5))
        self.assertEqual(percentile([7.0], 0.9), 7.0)
        self.assertEqual(percentile([0.0, 10.0], 0.5), 5.0)
        self.assertAlmostEqual(percentile([0.0, 10.0, 20.0, 30.0], 0.9), 27.0)


class AggregateTests(unittest.TestCase):
    def test_fresh_simultaneous_candidate_counts_as_executable(self):
        rows = [(NOW - timedelta(seconds=10), evidence(5_000.0))]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(summary.candidates_total, 1)
        self.assertEqual(summary.candidates_with_evidence, 1)
        self.assertEqual(summary.simultaneous_executable_count, 1)
        self.assertEqual(summary.simultaneous_executable_fraction, 1.0)
        # Stored max 5 s + 10 s of row staleness = 15 s at snapshot.
        self.assertEqual(summary.max_age_snapshot_p50_ms, 15_000.0)
        self.assertEqual(summary.stale_fraction_snapshot, 0.0)

    def test_row_staleness_pushes_candidate_past_the_gate(self):
        rows = [(NOW - timedelta(seconds=300), evidence(5_000.0))]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(summary.max_age_snapshot_p50_ms, 305_000.0)
        self.assertEqual(summary.stale_fraction_snapshot, 1.0)
        # Simultaneity is judged at evaluation time: it WAS executable.
        self.assertEqual(summary.simultaneous_executable_count, 1)

    def test_old_pieces_at_evaluation_are_not_executable(self):
        rows = [(NOW, evidence(FRESHNESS_GATE_MS + 1.0))]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(summary.simultaneous_executable_count, 0)
        self.assertEqual(summary.simultaneous_executable_fraction, 0.0)

    def test_no_sell_quote_means_no_executable_simultaneity(self):
        rows = [(NOW, evidence(1_000.0, sell_quote=False))]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(summary.simultaneous_executable_count, 0)

    def test_evidence_as_json_string_and_missing_dispersion(self):
        rows = [
            (NOW, json.dumps(evidence(2_000.0))),
            (NOW, {"source": "no dispersion here"}),
            (NOW, None),
            (NOW, "not json"),
        ]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(summary.candidates_total, 4)
        self.assertEqual(summary.candidates_with_evidence, 1)
        self.assertEqual(
            summary.piece_age_quantiles["market_snapshot"]["n"], 1,
        )

    def test_piece_quantiles_group_by_piece_name(self):
        rows = [
            (NOW, evidence(3_000.0, pieces={
                "market_snapshot": 3_000.0, "wallet_graph_latest_event": 9_000.0,
            })),
            (NOW, evidence(5_000.0, pieces={
                "market_snapshot": 5_000.0, "wallet_graph_latest_event": 1_000.0,
            })),
        ]
        summary = aggregate_opportunity_age(rows, sampled_at=NOW)
        self.assertEqual(
            summary.piece_age_quantiles["market_snapshot"]["p50_ms"], 4_000.0,
        )
        self.assertEqual(
            summary.piece_age_quantiles["wallet_graph_latest_event"]["n"], 2,
        )

    def test_empty_input_yields_null_quantiles(self):
        summary = aggregate_opportunity_age([], sampled_at=NOW)
        self.assertEqual(summary.candidates_total, 0)
        self.assertIsNone(summary.max_age_eval_p50_ms)
        self.assertIsNone(summary.stale_fraction_snapshot)
        self.assertIsNone(summary.simultaneous_executable_fraction)


class FakeConnection:
    def __init__(self, rows, total, desync):
        self._rows = rows
        self._total = total
        self._desync = desync
        self.executed = []
        self.fetched = []

    async def fetch(self, sql, *args, timeout=None):
        self.fetched.append((sql, args))
        return list(self._rows)

    async def fetchval(self, sql, *args, timeout=None):
        if "provider_desync_episodes" in sql:
            return self._desync
        return self._total

    async def execute(self, sql, *args, timeout=None):
        self.executed.append((sql, args))
        return "INSERT 0 1"


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return FakeAcquire(self.conn)


class SampleWriterTests(unittest.IsolatedAsyncioTestCase):
    async def test_sample_persists_one_row_with_queue_total(self):
        rows = [{
            "updated_at": NOW - timedelta(seconds=5),
            "readiness_evidence": evidence(4_000.0),
        }]
        conn = FakeConnection(rows, total=7, desync=True)
        summary = await sample_opportunity_age(
            FakePool(conn), sampled_at=NOW,
        )
        # Queue total (7) wins over the evidence-bearing scan (1).
        self.assertEqual(summary.candidates_total, 7)
        self.assertEqual(summary.candidates_with_evidence, 1)
        self.assertEqual(len(conn.executed), 1)
        sql, args = conn.executed[0]
        self.assertIn("collector_opportunity_age_snapshots", sql)
        self.assertEqual(args[1], 7)          # candidates_total
        self.assertEqual(args[2], 1)          # candidates_with_evidence
        self.assertEqual(args[3], FRESHNESS_GATE_MS)
        self.assertTrue(args[12])             # desync_overlap
        # The insert never sets shadow_authorizes: the column default
        # and its CHECK pin it FALSE.
        self.assertNotIn("shadow_authorizes", sql)

    async def test_sample_scans_only_the_recent_window(self):
        # The queue retains rows for days; sampling the whole stock
        # would report the archive's ages, not the live set's.
        conn = FakeConnection([], total=0, desync=False)
        await sample_opportunity_age(FakePool(conn), sampled_at=NOW)
        self.assertEqual(len(conn.fetched), 1)
        sql, args = conn.fetched[0]
        self.assertIn("updated_at >= $2", sql)
        self.assertEqual(
            args[1], NOW - timedelta(seconds=1800),
        )


if __name__ == "__main__":
    unittest.main()
