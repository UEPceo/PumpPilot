import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import web

from collector import api


class _Connection:
    def __init__(self, rows, entry_intent_rows=(), exit_intent_rows=()):
        self.rows = rows
        self.entry_intent_rows = list(entry_intent_rows)
        self.exit_intent_rows = list(exit_intent_rows)
        self.query = None
        self.args = None
        self.queries = []

    async def fetch(self, query, *args):
        self.queries.append((query, args))
        if "paper_localnet_candidate_intents" in query:
            return self.entry_intent_rows
        if "paper_exit_intents" in query:
            return self.exit_intent_rows
        self.query, self.args = query, args
        return self.rows


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *_args):
        return False


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


class LatencyDiagnosticsApiTests(unittest.IsolatedAsyncioTestCase):
    async def test_returns_aggregate_only_with_bounded_account_window_query(self):
        now_ms = int(time.time() * 1000)
        account_id = "12345678-1234-5678-1234-567812345678"
        conn = _Connection([{
            "observation_id": "obs-1", "observed_at_ms": now_ms - 100,
            "latency_trace": {
                "trace_id": "trace-1", "collector_server_duration_ms": 12,
                "collector_generated_at_ms": now_ms - 100,
                "collector_event_trace": [{
                    "signature": "sig-a", "slot": 42,
                    "provider_observations": [{
                        "provider_id": "rpc-a",
                        "collector_received_at_ms": now_ms - 110,
                        "raw_notification_received_at_ms": now_ms - 130,
                    }],
                }],
                "rust_decode_us": 250,
                "event_receive_to_decision": [{
                    "clock_alignment_status": "same_boot_and_time_namespace",
                    "receive_to_decision_us": 900,
                }],
                "refresh_event_receive_to_decision": [{
                    "clock_alignment_status": "same_boot_and_time_namespace",
                    "receive_to_decision_us": 1200,
                }],
                "collector_server_timings_ms": {"market": 4},
                "refresh_server_timings_ms": {"auth": 2},
                "launch_slot_coverage": {"status": "unavailable_no_created_slot"},
            },
        }], entry_intent_rows=[
            {"decision_to_intent_ms": 40, "route_venue": "pumpswap",
             "strategy_action": "EnterPaper"},
            {"decision_to_intent_ms": 80, "route_venue": "pump",
             "strategy_action": "EnterPaperResearch"},
            {"decision_to_intent_ms": None, "route_venue": "pump",
             "strategy_action": "EnterPaper"},
        ], exit_intent_rows=[
            {"decision_to_intent_ms": 120, "reason": "take_profit"},
        ])
        request = SimpleNamespace(
            read=AsyncMock(return_value=b""),
            query={"account_id": account_id, "start_ms": str(now_ms - 1000),
                   "end_ms": str(now_ms), "limit": "10"},
            app={api.POOL_KEY: _Pool(conn)},
        )
        with patch.object(api, "authenticate_internal_paper", new=AsyncMock()):
            response = await api.internal_paper_latency_diagnostics(request)
        body = json.loads(response.text)
        self.assertEqual(body["trace_count"], 1)
        self.assertEqual(body["eligible_trace_count"], 1)
        self.assertEqual(body["excluded_trace_count"], 0)
        self.assertEqual(body["stages"]["rust_decode"]["p50"], 250)
        self.assertEqual(body["stages"]["event_receive_to_decision"]["p50"], 900)
        self.assertEqual(body["stages"]["refresh_event_receive_to_decision"]["p50"], 1200)
        self.assertEqual(body["stages"]["collector_server_timing_ms.market"]["p50"], 4)
        self.assertEqual(body["stages"]["refresh_server_timing_ms.auth"]["p50"], 2)
        provider = body["provider_freshness"]["providers"]["rpc-a"]
        self.assertEqual(provider["unique_event_count"], 1)
        self.assertEqual(provider["event_source_age_at_envelope_ms"]["p50"], 10)
        self.assertEqual(provider["raw_to_decoded_ingest_delay_ms"]["p50"], 20)
        self.assertNotIn("mint", body)
        self.assertNotIn("latency_trace", body)
        self.assertIn("ORDER BY observed_at_ms DESC,observation_id DESC", conn.query)
        self.assertIn("LIMIT $4", conn.query)
        self.assertEqual(conn.args[0], __import__("uuid").UUID(account_id))
        self.assertEqual(conn.args[-1], 11)
        self.assertFalse(body["partial"])
        # Persisted decision->intent latency, stratified (batch 4).
        decision = body["decision_to_intent"]
        self.assertEqual(decision["sample_count"], 3)
        self.assertEqual(decision["overall"]["p50"], 80)
        self.assertEqual(
            decision["strata"]["intent_kind"]["entry"]["sample_count"], 2)
        self.assertEqual(
            decision["strata"]["intent_kind"]["exit"]["p50"], 120)
        self.assertEqual(
            decision["strata"]["route_venue"]["pumpswap"]["p50"], 40)
        self.assertEqual(
            decision["strata"]["reason"]["take_profit"]["p50"], 120)
        self.assertEqual(
            decision["exclusions"]["decision_to_intent_missing"], 1)
        self.assertFalse(decision["has_more"])
        intent_queries = [q for q, _ in conn.queries
                          if "decision_to_intent_ms" in q]
        self.assertEqual(len(intent_queries), 2)

    async def test_rejects_unbounded_or_missing_window_before_database_read(self):
        request = SimpleNamespace(
            read=AsyncMock(return_value=b""),
            query={"account_id": "12345678-1234-5678-1234-567812345678",
                   "start_ms": "1", "end_ms": "9999999999999", "limit": "1001"},
            app={api.POOL_KEY: _Pool(_Connection([]))},
        )
        with patch.object(api, "authenticate_internal_paper", new=AsyncMock()):
            with self.assertRaises(web.HTTPBadRequest):
                await api.internal_paper_latency_diagnostics(request)

    async def test_empty_population_keeps_percentiles_null(self):
        now_ms = int(time.time() * 1000)
        request = SimpleNamespace(
            read=AsyncMock(return_value=b""),
            query={"account_id": "12345678-1234-5678-1234-567812345678",
                   "start_ms": str(now_ms - 1000), "end_ms": str(now_ms), "limit": "5"},
            app={api.POOL_KEY: _Pool(_Connection([]))},
        )
        with patch.object(api, "authenticate_internal_paper", new=AsyncMock()):
            response = await api.internal_paper_latency_diagnostics(request)
        body = json.loads(response.text)
        self.assertEqual(body["trace_count"], 0)
        self.assertEqual(body["eligible_trace_count"], 0)
        self.assertEqual(body["excluded_trace_count"], 0)
        self.assertIsNone(body["stages"]["rust_decode"]["p50"])


if __name__ == "__main__":
    unittest.main()
