import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector.jito_tip_policy import (
    JitoTipPolicyError, parse_jito_tip_floor_payload, plan_jito_tip,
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


class JitoTipFloorTests(unittest.TestCase):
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

    def test_downgrades_urgency_when_requested_percentile_exceeds_cap(self):
        snap = parse_jito_tip_floor_payload(payload(), now=NOW)
        plan = plan_jito_tip(
            snap, now=NOW, route_mode="send_transaction", requested_percentile="p99",
            net_edge_lamports=100_000, p_landed_without_tip="0.5",
            p_landed_with_tip="0.6", max_tip_lamports=10_000,
        )
        self.assertEqual(plan.status, "quote_only")
        self.assertEqual(plan.selected_percentile, "p25")
        self.assertEqual(plan.tip_lamports, 10_000)
        self.assertGreater(plan.expected_incremental_value_lamports, 0)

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
