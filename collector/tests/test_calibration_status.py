import asyncio
import unittest
from pathlib import Path

from collector.calibration_status import (
    DECODED_PROBE_SQL, GRAPH_PROBE_SQL, SIMPLE_COUNT_SQL,
    fetch_calibration_counts, unavailable_calibration,
)


class FakeProbeConnection:
    """Simulates the probe SQL over fixture rows, newest first.

    ``decoded`` / ``graph`` are lists of booleans (dual-provider or not)
    for every row in the calibration window, newest first. A probe with
    bound B scans min(B, len(rows)) rows and reports the capped dual count
    inside that slice, exactly like the MATERIALIZED recent CTE.
    """

    def __init__(self, decoded=(), graph=(), curve=0, market=0,
                 fail_with=None):
        self.decoded = list(decoded)
        self.graph = list(graph)
        self.curve = curve
        self.market = market
        self.fail_with = fail_with
        self.calls = []

    async def fetchrow(self, sql, *args, timeout=None):
        self.calls.append((sql, args, timeout))
        if self.fail_with is not None:
            raise self.fail_with
        if sql is SIMPLE_COUNT_SQL:
            return {"curve_quotes": min(self.curve, args[1]),
                    "market_snapshots": min(self.market, args[2])}
        rows = self.decoded if sql is DECODED_PROBE_SQL else self.graph
        cap, bound = args[2], args[3]
        scanned = min(bound, len(rows))
        return {"scanned": scanned,
                "dual_count": min(cap, sum(rows[:scanned]))}


def run_counts(conn, decoded_cap=11, graph_cap=6, curve_cap=4, market_cap=3):
    return asyncio.run(fetch_calibration_counts(
        conn, "2026-12-04T00:00:00+00:00", ["publicnode", "solana-public"],
        decoded_cap=decoded_cap, graph_cap=graph_cap,
        curve_cap=curve_cap, market_cap=market_cap,
    ))


class CalibrationStatusTests(unittest.TestCase):
    def test_missing_provider_pair_is_not_ready_and_does_not_invent_counts(self):
        payload = unavailable_calibration(
            "configured_provider_pair_missing", started=True, started_at="2026-12-08T00:00:00+00:00",
        )
        self.assertFalse(payload["ready"])
        self.assertEqual(payload["blocking_reasons"], ["configured_provider_pair_missing"])
        self.assertEqual(payload["counts"]["decoded_events"], 0)
        self.assertEqual(payload["healthy_solana_providers"], 0)

    def test_count_timeout_stays_fail_closed(self):
        payload = unavailable_calibration("calibration_counts_unavailable", started=True)
        self.assertFalse(payload["ready"])
        self.assertFalse(payload["calibration_complete"])
        self.assertEqual(payload["blocking_reasons"], ["calibration_counts_unavailable"])

    def test_unknown_reason_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "unknown_calibration_unavailable_reason"):
            unavailable_calibration("all_clear", started=False)

    def test_probe_sql_is_bounded_materialised_and_pair_filtered(self):
        # The unbounded newest-first form materialised ~124k dual matches
        # before LIMIT on the VPS (15.5 s vs 3 s budget, 2026-12-16). The
        # slice must be materialised with its own LIMIT so no plan can
        # scan past the bound.
        for sql in (DECODED_PROBE_SQL, GRAPH_PROBE_SQL):
            self.assertIn("AS MATERIALIZED", sql)
            self.assertTrue(
                "ORDER BY observed_at DESC\n  LIMIT $4" in sql
                or "ORDER BY MAX(observed_at) DESC\n  LIMIT $4" in sql)
            self.assertIn("LIMIT $3", sql)
            self.assertIn("observed_at >= $1", sql)
            self.assertNotIn("COUNT(DISTINCT", sql)
            self.assertEqual(sql.count("s.provider_id = ($2::text[])[1]"), 1)
            self.assertEqual(sql.count("s.provider_id = ($2::text[])[2]"), 1)
        # Graph probe groups by evidence key (migration 122).
        self.assertIn(
            "GROUP BY signature, event_index, program_id", GRAPH_PROBE_SQL)
        self.assertIn("provider_quorum IS TRUE", SIMPLE_COUNT_SQL)
        self.assertEqual(SIMPLE_COUNT_SQL.count("ORDER BY observed_at DESC"), 2)

    def test_dense_dual_coverage_reaches_cap_in_first_bound(self):
        conn = FakeProbeConnection(
            decoded=[True] * 5000, graph=[True] * 500, curve=99, market=99,
        )
        counts = run_counts(conn)
        self.assertEqual(counts, {"decoded_events": 11, "graph_edges": 6,
                                  "curve_quotes": 4, "market_snapshots": 3})
        probe_bounds = [args[3] for sql, args, _ in conn.calls
                        if sql is not SIMPLE_COUNT_SQL]
        self.assertEqual(probe_bounds, [88, 48])  # cap x8, no widening

    def test_exact_count_when_window_fits_in_first_bound(self):
        conn = FakeProbeConnection(
            decoded=[True, False, True, True], graph=[False, True],
            curve=2, market=1,
        )
        counts = run_counts(conn)
        self.assertEqual(counts, {"decoded_events": 3, "graph_edges": 1,
                                  "curve_quotes": 2, "market_snapshots": 1})

    def test_widening_recovers_exact_count_under_scarce_recent_dual(self):
        # Newest 88 rows have no dual coverage; the cap is only reached
        # deeper in the window. Widening must find the exact capped count,
        # identical to the unbounded count.
        decoded = [False] * 200 + [True] * 50
        conn = FakeProbeConnection(decoded=decoded, graph=[True] * 10)
        counts = run_counts(conn)
        self.assertEqual(counts["decoded_events"], 11)
        bounds = [args[3] for sql, args, _ in conn.calls
                  if sql is DECODED_PROBE_SQL]
        self.assertEqual(bounds, [88, 352])

    def test_widening_to_whole_window_gives_exact_under_cap_count(self):
        decoded = [False] * 200 + [True] * 5
        conn = FakeProbeConnection(decoded=decoded, graph=[True] * 10)
        counts = run_counts(conn)
        self.assertEqual(counts["decoded_events"], 5)

    def test_unprovable_count_fails_closed_instead_of_undercounting(self):
        # Window larger than the widest bound with the cap never reached:
        # returning the slice count would understate the window, so the
        # result must be None (caller serves ready=false).
        decoded = [False] * 6_000_000
        conn = FakeProbeConnection(decoded=decoded, graph=[True] * 10)
        self.assertIsNone(run_counts(conn))

    def test_timeout_propagates_for_fail_closed_mapping(self):
        conn = FakeProbeConnection(fail_with=TimeoutError("slow"))
        with self.assertRaises(TimeoutError):
            run_counts(conn)

    def test_calibration_indexes_are_registered_concurrent_migrations(self):
        collector = Path(__file__).resolve().parents[1]
        runner = collector.joinpath("migrate.py").read_text(encoding="utf-8")
        for name, index in (
            ("084_decoded_event_sources_dual_provider_index.sql",
             "idx_decoded_event_sources_dual_provider"),
            ("085_decoded_events_observed_covering_index.sql",
             "idx_decoded_events_observed_covering"),
            ("086_curve_quotes_quorum_observed_index.sql",
             "idx_curve_quotes_quorum_observed"),
            ("087_market_snapshots_observed_index.sql",
             "idx_market_snapshots_observed"),
        ):
            self.assertIn(f'"{name}": "{index}"', runner)
            sql = collector.joinpath("migrations", name).read_text(
                encoding="utf-8")
            self.assertIn("CREATE INDEX CONCURRENTLY", sql)
            self.assertIn(index, sql)

    def test_completed_calibration_skips_count_probes_and_logs_reasons(self):
        # Regression 2026-12-17: calibration completed 2026-12-05, but every
        # poll re-ran the 3 s count probes against live evidence traffic and
        # ready oscillated false under load. Completion is a proven fact;
        # only dual-feed health is re-evaluated per poll.
        api = Path(__file__).resolve().parents[1].joinpath(
            "api.py").read_text(encoding="utf-8")
        handler = api.split("async def _runtime_calibration_status", 1)[1]
        handler = handler.split("\nasync def ", 1)[0]
        self.assertIn('if config["completed_at"] is not None:', handler)
        self.assertLess(
            handler.index('if config["completed_at"] is not None:'),
            handler.index("fetch_calibration_counts("),
        )
        self.assertIn("calibration_counts_unavailable error=", handler)
        self.assertIn("learning_calibration_not_ready reasons=", handler)
        # Feed health stays a live check after the skip.
        self.assertIn("dual_feeds_healthy", handler)

    def test_healthy_feeds_reflect_slot_dispersion(self):
        # C2 (2026-12-19): two fresh heartbeats >32 slots apart are
        # not 2 healthy feeds; healthy_solana_providers must use
        # the dispersion-aware healthy_provider_ids definition and
        # the not-ready log carries dispersion/ages.
        import os
        from datetime import datetime, timedelta, timezone
        from unittest.mock import patch

        from collector import api

        now = datetime.now(timezone.utc)
        config = {
            "started_at": now - timedelta(days=2),
            "min_duration_seconds": 86400,
            "required_decoded_events": 5000,
            "required_graph_edges": 500,
            "required_curve_quotes": 500,
            "required_market_snapshots": 100,
            "completed_at": now - timedelta(days=1),
        }

        class Conn:
            def __init__(self, feeds):
                self.feeds = feeds

            async def fetchrow(self, sql, *args):
                return config

            async def fetch(self, sql, *args):
                return self.feeds

            async def execute(self, sql, *args):
                return "UPDATE 1"

        def feed(provider_id, slot):
            return {"provider_id": provider_id, "connected": True,
                    "integrity_blocked": False,
                    "last_heartbeat_at": now - timedelta(seconds=2),
                    "last_slot": slot}

        env = {"SOLANA_PROVIDER_A_ID": "publicnode",
               "SOLANA_PROVIDER_B_ID": "solana-public"}
        with patch.dict(os.environ, env):
            dispersed = asyncio.run(api._runtime_calibration_status(
                Conn([feed("publicnode", 1000),
                      feed("solana-public", 1100)])))
            coherent = asyncio.run(api._runtime_calibration_status(
                Conn([feed("publicnode", 1000),
                      feed("solana-public", 1010)])))
        self.assertEqual(dispersed["healthy_solana_providers"], 0)
        self.assertFalse(dispersed["checks"]["dual_feeds_healthy"])
        self.assertFalse(dispersed["ready"])
        self.assertEqual(coherent["healthy_solana_providers"], 2)
        self.assertTrue(coherent["checks"]["dual_feeds_healthy"])
        self.assertTrue(coherent["ready"])

    def test_degraded_micro_satisfies_observation_readiness_only(self):
        # Micro-regime degraded mode (2026-12-29): with the pair
        # dispersed, a fresh degraded_active episode row makes the
        # calibration status ready for observation, while the
        # strict dual_feeds_healthy check keeps reporting false.
        # A stale row (writer gone) fails closed.
        import os
        from datetime import datetime, timedelta, timezone
        from unittest.mock import patch

        from collector import api

        now = datetime.now(timezone.utc)
        config = {
            "started_at": now - timedelta(days=2),
            "min_duration_seconds": 86400,
            "required_decoded_events": 5000,
            "required_graph_edges": 500,
            "required_curve_quotes": 500,
            "required_market_snapshots": 100,
            "completed_at": now - timedelta(days=1),
        }

        def degraded_row(updated_at):
            return {"id": 7, "degraded_provider_id": "solana-public",
                    "degraded_entered_at": now - timedelta(seconds=120),
                    "updated_at": updated_at}

        class Conn:
            def __init__(self, feeds, degraded):
                self.feeds = feeds
                self.degraded = degraded

            async def fetchrow(self, sql, *args):
                if "provider_desync_episodes" in sql:
                    return self.degraded
                return config

            async def fetch(self, sql, *args):
                return self.feeds

            async def execute(self, sql, *args):
                return "UPDATE 1"

        def feed(provider_id, slot):
            return {"provider_id": provider_id, "connected": True,
                    "integrity_blocked": False,
                    "last_heartbeat_at": now - timedelta(seconds=2),
                    "last_slot": slot}

        dispersed = [feed("publicnode", 1000), feed("solana-public", 1050)]
        env = {"SOLANA_PROVIDER_A_ID": "publicnode",
               "SOLANA_PROVIDER_B_ID": "solana-public"}
        with patch.dict(os.environ, env):
            active = asyncio.run(api._runtime_calibration_status(
                Conn(dispersed, degraded_row(now))))
            stale = asyncio.run(api._runtime_calibration_status(
                Conn(dispersed, degraded_row(
                    now - timedelta(seconds=1000)))))
            absent = asyncio.run(api._runtime_calibration_status(
                Conn(dispersed, None)))
        self.assertTrue(active["ready"])
        self.assertFalse(active["checks"]["dual_feeds_healthy"])
        self.assertTrue(active["degraded_micro"]["active"])
        self.assertEqual(
            active["degraded_micro"]["provider_id"], "solana-public")
        self.assertNotIn("dual_feeds_healthy", active["blocking_reasons"])
        self.assertFalse(stale["ready"])
        self.assertFalse(stale["degraded_micro"]["active"])
        self.assertFalse(absent["ready"])
        self.assertFalse(absent["degraded_micro"]["active"])

    def test_api_service_receives_dual_rpc_pair_for_decision_quote(self):
        # The decision-boundary curve/PumpSwap quote endpoint runs in
        # the api service and reads venue state dual-RPC; without A/B
        # HTTP it always failed two_https_solana_rpc_providers_required
        # (2026-12-18). Holder provider C/D URLs/keys stay collector-only.
        compose = Path(__file__).resolve().parents[2].joinpath(
            "deployment", "docker-compose.yml",
        ).read_text(encoding="utf-8")
        api = compose.split("  api:\n", 1)[1].split("\n  collector:\n", 1)[0]
        self.assertIn("SOLANA_PROVIDER_A_ID:", api)
        self.assertIn("SOLANA_PROVIDER_B_ID:", api)
        self.assertIn("SOLANA_PROVIDER_A_HTTP:", api)
        self.assertIn("SOLANA_PROVIDER_B_HTTP:", api)
        self.assertNotIn("SOLANA_PROVIDER_C_HTTP", api)
        self.assertNotIn("SOLANA_PROVIDER_D_HTTP", api)


if __name__ == "__main__":
    unittest.main()
