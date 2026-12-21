import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import web

from collector import api


class _Connection:
    def __init__(self, rows):
        self.rows = rows
        self.query = None
        self.args = None

    async def fetch(self, query, *args):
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
        }])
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
        self.assertNotIn("mint", body)
        self.assertNotIn("latency_trace", body)
        self.assertIn("ORDER BY observed_at_ms DESC,observation_id DESC", conn.query)
        self.assertIn("LIMIT $4", conn.query)
        self.assertEqual(conn.args[0], __import__("uuid").UUID(account_id))
        self.assertEqual(conn.args[-1], 11)
        self.assertFalse(body["partial"])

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
