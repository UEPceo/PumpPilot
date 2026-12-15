import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

from collector.jito_tip_policy import (
    JitoTipPolicyError, fetch_jito_tip_floor, load_jito_tip_floor_probe_config,
    parse_jito_tip_floor_payload, persist_jito_tip_floor_snapshot, plan_jito_tip,
)

NOW = datetime(2026, 12, 12, 14, 0, tzinfo=timezone.utc)


def payload(**overrides):
    row = {
        "time": "2026-12-12T13:59:50Z",
        "landed_tips_25th_percentile": 0.00001,
        "landed_tips_50th_percentile": 0.00002,
        "landed_tips_75th_percentile": 0.00005,
        "landed_tips_95th_percentile": 0.0001,
        "landed_tips_99th_percentile": 0.0002,
        "ema_landed_tips_50th_percentile": 0.000018,
    }
    row.update(overrides)
    return [row]


class _FakeContent:
    def __init__(self, raw):
        self.raw = raw

    async def read(self, size):
        return self.raw[:size]


class _FakeResponse:
    def __init__(self, raw, status=200):
        self.content = _FakeContent(raw)
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeSession:
    def __init__(self, raw, status=200):
        self.raw = raw
        self.status = status
        self.url = None

    def get(self, url, timeout):
        self.url = url
        self.timeout = timeout
        return _FakeResponse(self.raw, self.status)


class _FakeConnection:
    def __init__(self):
        self.query = None
        self.args = None

    async def execute(self, query, *args):
        self.query = query
        self.args = args
        return "INSERT 0 1"


class _FakeAcquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self):
        self.connection = _FakeConnection()

    def acquire(self):
        return _FakeAcquire(self.connection)


class JitoTipPolicyConfigTests(unittest.TestCase):
    def test_tip_floor_probe_is_disabled_by_default(self):
        self.assertEqual(load_jito_tip_floor_probe_config({}), (False, 60.0, 3))

    def test_disabled_probe_ignores_unused_invalid_timing(self):
        self.assertEqual(
            load_jito_tip_floor_probe_config({
                "JITO_TIP_FLOOR_PROBE_ENABLED": "false",
                "JITO_TIP_FLOOR_PROBE_INTERVAL_SECONDS": "not-used",
                "JITO_TIP_FLOOR_PROBE_TIMEOUT_SECONDS": "not-used",
            }),
            (False, 60.0, 3),
        )

    def test_tip_floor_probe_requires_bounded_valid_settings(self):
        self.assertEqual(
            load_jito_tip_floor_probe_config({
                "JITO_TIP_FLOOR_PROBE_ENABLED": "true",
                "JITO_TIP_FLOOR_PROBE_INTERVAL_SECONDS": "90",
                "JITO_TIP_FLOOR_PROBE_TIMEOUT_SECONDS": "4",
            }),
            (True, 90.0, 4),
        )
        with self.assertRaisesRegex(RuntimeError, "interval_out_of_range"):
            load_jito_tip_floor_probe_config({
                "JITO_TIP_FLOOR_PROBE_ENABLED": "true",
                "JITO_TIP_FLOOR_PROBE_INTERVAL_SECONDS": "5",
            })
        with self.assertRaisesRegex(RuntimeError, "enabled_invalid"):
            load_jito_tip_floor_probe_config({"JITO_TIP_FLOOR_PROBE_ENABLED": "yes"})


class JitoTipFloorTests(unittest.TestCase):
    def test_persists_validated_tip_floor_snapshot_idempotently(self):
        import asyncio
        snapshot = parse_jito_tip_floor_payload(payload(), now=NOW)
        pool = _FakePool()
        asyncio.run(persist_jito_tip_floor_snapshot(pool, snapshot))
        self.assertIn("ON CONFLICT(observed_at) DO NOTHING", pool.connection.query)
        self.assertEqual(pool.connection.args[1:], (10_000, 20_000, 50_000, 100_000, 200_000, 18_000))

    def test_refuses_invalid_snapshot_before_database_write(self):
        import asyncio
        snapshot = parse_jito_tip_floor_payload(payload(), now=NOW)
        snapshot.percentile_lamports["p75"] = 1
        with self.assertRaisesRegex(JitoTipPolicyError, "snapshot_invalid"):
            asyncio.run(persist_jito_tip_floor_snapshot(_FakePool(), snapshot))

    def test_fetches_bounded_live_rest_payload(self):
        session = _FakeSession(json.dumps(payload()).encode())
        import asyncio
        snapshot = asyncio.run(fetch_jito_tip_floor(session, now=NOW))
        self.assertEqual(snapshot.percentile_lamports["p50"], 20_000)
        self.assertEqual(session.timeout, 3)
        self.assertEqual(session.url, "https://bundles.jito.wtf/api/v1/bundles/tip_floor")

    def test_fetch_rejects_http_errors_and_oversized_payloads(self):
        import asyncio
        with self.assertRaisesRegex(JitoTipPolicyError, "tip_floor_http_status_invalid"):
            asyncio.run(fetch_jito_tip_floor(_FakeSession(b"[]", status=503), now=NOW))
        with self.assertRaisesRegex(JitoTipPolicyError, "tip_floor_response_too_large"):
            asyncio.run(fetch_jito_tip_floor(_FakeSession(b"x" * 256_001), now=NOW))

    def test_parses_sol_percentiles_to_lamports_without_float_rounding(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        self.assertEqual(snap.percentile_lamports["p25"], 10_000)
        self.assertEqual(snap.percentile_lamports["p50"], 20_000)
        self.assertEqual(snap.percentile_lamports["p75"], 50_000)
        self.assertEqual(snap.ema_p50_lamports, 18_000)

    def test_selects_latest_row_and_rejects_stale_or_future_data(self):
        rows = payload()
        rows.append({**rows[0], "time": "2026-12-12T13:59:58Z"})
        snap = parse_jito_tip_floor_payload(rows, now=NOW)
        self.assertEqual(snap.observed_at, NOW - timedelta(seconds=2))
        with self.assertRaisesRegex(JitoTipPolicyError, "tip_floor_stale"):
            parse_jito_tip_floor_payload(payload(time="2026-12-12T13:58:00Z"), now=NOW)
        with self.assertRaisesRegex(JitoTipPolicyError, "tip_floor_timestamp_in_future"):
            parse_jito_tip_floor_payload(payload(time="2026-12-12T14:01:00Z"), now=NOW)

    def test_rejects_missing_invalid_or_non_monotonic_percentiles(self):
        row = payload()[0]
        bad = {**row, "landed_tips_75th_percentile": None}
        with self.assertRaisesRegex(JitoTipPolicyError, "landed_tips_75th_percentile_invalid"):
            parse_jito_tip_floor_payload([bad], now=NOW)
        bad = {**row, "landed_tips_95th_percentile": 0.000001}
        with self.assertRaisesRegex(JitoTipPolicyError, "tip_floor_percentiles_not_monotonic"):
            parse_jito_tip_floor_payload([bad], now=NOW)

    def test_chooses_highest_affordable_percentile_under_economic_cap(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        plan = plan_jito_tip(
            snap, now=NOW, route_mode="send_bundle", requested_percentile="p95",
            net_edge_lamports=1_000_000, p_landed_without_tip=Decimal("0.2"),
            p_landed_with_tip=Decimal("0.8"), max_tip_lamports=100_000,
        )
        self.assertEqual(plan.status, "quote_only")
        self.assertEqual(plan.selected_percentile, "p95")
        self.assertEqual(plan.tip_lamports, 100_000)
        self.assertGreater(plan.expected_incremental_value_lamports, 0)

    def test_disables_requested_percentile_when_its_floor_exceeds_cap(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        plan = plan_jito_tip(
            snap, now=NOW, route_mode="send_transaction", requested_percentile="p99",
            net_edge_lamports=100_000, p_landed_without_tip="0.5",
            p_landed_with_tip="0.6", max_tip_lamports=10_000,
        )
        self.assertEqual(plan.status, "disabled")
        self.assertEqual(plan.reason, "market_tip_floor_exceeds_net_edge_cap")
        self.assertEqual(plan.tip_lamports, 0)

    def test_disables_tip_without_empirical_landing_uplift_or_positive_edge(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        for edge, p0, p1 in ((1_000_000, 0.5, 0.5), (1_000_000, 0.7, 0.6), (0, 0.1, 0.9)):
            plan = plan_jito_tip(
                snap, now=NOW, route_mode="send_bundle", requested_percentile="p50",
                net_edge_lamports=edge, p_landed_without_tip=p0,
                p_landed_with_tip=p1, max_tip_lamports=1_000_000,
            )
            self.assertEqual(plan.status, "disabled")
            self.assertEqual(plan.tip_lamports, 0)

    def test_rejects_invalid_probability_and_route_mode(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        with self.assertRaisesRegex(JitoTipPolicyError, "landing_probability_out_of_range"):
            plan_jito_tip(
                snap, now=NOW, route_mode="send_bundle", requested_percentile="p50",
                net_edge_lamports=100_000, p_landed_without_tip=0.1,
                p_landed_with_tip=1.1, max_tip_lamports=100_000,
            )
        with self.assertRaisesRegex(JitoTipPolicyError, "jito_route_mode_invalid"):
            plan_jito_tip(
                snap, now=NOW, route_mode="unknown", requested_percentile="p50",
                net_edge_lamports=100_000, p_landed_without_tip=0.1,
                p_landed_with_tip=0.9, max_tip_lamports=100_000,
            )


if __name__ == "__main__":
    unittest.main()
