"""On-chain flow detection in shadow (pre-registered 2027-01-02).

Design and evaluation rules: docs/FLOW_DETECTION_SHADOW.md, written
before the producer emitted its first signal. Production facts the
thresholds rest on (measured 2027-01-02): the decoded stream
carries ~5,900 events/day with median decode lag 6 s and a median
mint seeing 1-3 swaps/day, so every threshold here is a strong
deviation; the reconciled dual-flow windows that feed
hot_demand_rising produced 0 rows in 24 h, which is why this
system reads decoded events instead; amounts exist only in
lamports in the priced sources (pump trade events, attributed
capital-flow events, curve quotes), so D3/D5 convert explicitly.

These tests pin the pure detector logic, the labeling math and
the shadow invariants (switch default off, shadow_authorizes pin
in the migration, dedupe key). No database is required.
"""
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from collector.flow_signals import (
    D3_MIN_SOL,
    LAMPORTS_PER_SOL,
    MintWindow,
    SwapEvent,
    aggregate_windows,
    compute_labels,
    evaluate_cluster_co_entry,
    evaluate_fresh_wallet_inflow,
    evaluate_graduation_approach,
    evaluate_net_flow_burst,
    flow_signals_enabled,
    largest_linked_component,
)

T0 = datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc)


def window(buys=0, sells=0, unique_buyers=0, at=T0):
    w = MintWindow()
    for i in range(buys):
        w.add(SwapEvent("M", f"buyer{i % max(unique_buyers,1)}", True, at))
    for i in range(sells):
        w.add(SwapEvent("M", f"seller{i}", False, at))
    return w


class NetFlowBurstTests(unittest.TestCase):
    def test_fires_on_accelerating_burst(self):
        cur = window(buys=10, sells=2, unique_buyers=6)
        prev = window(buys=3)
        draft = evaluate_net_flow_burst("M", cur, prev, T0, T0)
        self.assertIsNotNone(draft)
        self.assertEqual(draft.magnitude, (10 - 2) + 6)

    def test_no_fire_without_acceleration(self):
        cur = window(buys=10, sells=0, unique_buyers=6)
        prev = window(buys=9)
        self.assertIsNone(evaluate_net_flow_burst("M", cur, prev, T0, T0))

    def test_no_fire_when_sells_dominate(self):
        cur = window(buys=12, sells=6, unique_buyers=6)
        prev = window(buys=1)
        self.assertIsNone(evaluate_net_flow_burst("M", cur, prev, T0, T0))

    def test_no_fire_below_floors(self):
        cur = window(buys=5, sells=0, unique_buyers=7)
        prev = window(buys=3)
        self.assertIsNone(evaluate_net_flow_burst("M", cur, prev, T0, T0))

    def test_standing_start_needs_double_floor(self):
        cur = window(buys=11, sells=0, unique_buyers=6)
        prev = window(buys=0)
        self.assertIsNone(evaluate_net_flow_burst("M", cur, prev, T0, T0))
        cur = window(buys=12, sells=0, unique_buyers=6)
        self.assertIsNotNone(evaluate_net_flow_burst("M", cur, prev, T0, T0))


class FreshWalletInflowTests(unittest.TestCase):
    def _window_with_buyers(self, n_fresh, n_old):
        w = MintWindow()
        first_seen = {}
        for i in range(n_fresh):
            actor = f"fresh{i}"
            w.add(SwapEvent("M", actor, True, T0))
            first_seen[actor] = T0 - timedelta(minutes=30)
        for i in range(n_old):
            actor = f"old{i}"
            w.add(SwapEvent("M", actor, True, T0))
            first_seen[actor] = T0 - timedelta(days=3)
        return w, first_seen

    def test_fires_when_fresh_buyers_dominate(self):
        w, seen = self._window_with_buyers(5, 2)
        draft = evaluate_fresh_wallet_inflow("M", w, seen, T0, T0)
        self.assertIsNotNone(draft)
        self.assertEqual(draft.magnitude, 5.0)

    def test_no_fire_when_fresh_are_minority(self):
        w, seen = self._window_with_buyers(5, 8)
        self.assertIsNone(evaluate_fresh_wallet_inflow("M", w, seen, T0, T0))

    def test_wallet_seen_an_hour_ago_is_not_fresh(self):
        w, seen = self._window_with_buyers(0, 0)
        for i in range(6):
            actor = f"mid{i}"
            w.add(SwapEvent("M", actor, True, T0))
            seen[actor] = T0 - timedelta(minutes=90)
        self.assertIsNone(evaluate_fresh_wallet_inflow("M", w, seen, T0, T0))


class ClusterCoEntryTests(unittest.TestCase):
    def test_component_via_direct_edges(self):
        buyers = ["a", "b", "c", "d"]
        comp = largest_linked_component(buyers, [("a", "b"), ("b", "c")], {})
        self.assertEqual(comp, {"a", "b", "c"})

    def test_component_via_common_funder(self):
        buyers = ["a", "b", "c", "d"]
        comp = largest_linked_component(buyers, [], {"F": {"a", "b", "c"}})
        self.assertEqual(comp, {"a", "b", "c"})

    def test_no_fire_below_component_floor(self):
        w = window(buys=4, unique_buyers=4)
        draft = evaluate_cluster_co_entry("M", w, {"a", "b"}, T0, T0)
        self.assertIsNone(draft)

    def test_fires_at_component_floor(self):
        w = window(buys=4, unique_buyers=4)
        draft = evaluate_cluster_co_entry("M", w, {"a", "b", "c"}, T0, T0)
        self.assertIsNotNone(draft)
        self.assertEqual(draft.magnitude, 3.0)


class GraduationApproachTests(unittest.TestCase):
    def test_fires_on_reserves_and_rise(self):
        draft = evaluate_graduation_approach(
            "M", 70 * LAMPORTS_PER_SOL, False, 55 * LAMPORTS_PER_SOL, T0)
        self.assertIsNotNone(draft)
        self.assertEqual(draft.magnitude, 70.0)

    def test_no_fire_when_complete_or_no_baseline(self):
        self.assertIsNone(evaluate_graduation_approach(
            "M", 90 * LAMPORTS_PER_SOL, True, 10 * LAMPORTS_PER_SOL, T0))
        self.assertIsNone(evaluate_graduation_approach(
            "M", 90 * LAMPORTS_PER_SOL, False, None, T0))

    def test_no_fire_on_level_without_rise(self):
        self.assertIsNone(evaluate_graduation_approach(
            "M", 80 * LAMPORTS_PER_SOL, False, 76 * LAMPORTS_PER_SOL, T0))


class LabelMathTests(unittest.TestCase):
    def test_labels_from_single_series(self):
        points = [(T0, 100.0),
                  (T0 + timedelta(minutes=5), 110.0),
                  (T0 + timedelta(minutes=15), 90.0),
                  (T0 + timedelta(minutes=30), 160.0),
                  (T0 + timedelta(minutes=60), 120.0)]
        labels = compute_labels(points, T0)
        self.assertIsNotNone(labels)
        self.assertAlmostEqual(labels["ret_5m"], 0.10)
        self.assertAlmostEqual(labels["ret_15m"], -0.10)
        self.assertAlmostEqual(labels["ret_60m"], 0.20)
        self.assertAlmostEqual(labels["mfe_60m"], 0.60)
        self.assertAlmostEqual(labels["mae_60m"], -0.10)

    def test_no_price_at_t0_returns_none(self):
        points = [(T0 + timedelta(minutes=30), 100.0)]
        self.assertIsNone(compute_labels(points, T0))

    def test_partial_horizons_stay_none(self):
        points = [(T0, 100.0), (T0 + timedelta(minutes=5), 101.0)]
        labels = compute_labels(points, T0)
        self.assertIsNotNone(labels)
        self.assertIsNone(labels["ret_60m"])
        # MFE is over the points that exist so far; later labeling
        # passes overwrite it as the series grows.
        self.assertAlmostEqual(labels["mfe_60m"], 0.01)


class AggregationAndSwitchTests(unittest.TestCase):
    def test_aggregate_windows_splits_at_boundary(self):
        events = [
            SwapEvent("M", "a", True, T0 - timedelta(minutes=5)),
            SwapEvent("M", "b", True, T0 + timedelta(minutes=5)),
            SwapEvent("M", "c", False, T0 + timedelta(minutes=6)),
        ]
        prev, cur = aggregate_windows(events, T0)
        self.assertEqual(prev["M"].buys, 1)
        self.assertEqual(cur["M"].buys, 1)
        self.assertEqual(cur["M"].sells, 1)

    def test_switch_defaults_off(self):
        self.assertFalse(flow_signals_enabled({}))
        self.assertFalse(flow_signals_enabled(
            {"COLLECTOR_FLOW_SIGNALS_ENABLED": "false"}))
        self.assertTrue(flow_signals_enabled(
            {"COLLECTOR_FLOW_SIGNALS_ENABLED": "true"}))

    def test_whale_threshold_is_ten_sol(self):
        self.assertEqual(D3_MIN_SOL, 10.0)


class MigrationShapeTests(unittest.TestCase):
    def test_migration_pins_shadow_and_dedupe(self):
        sql = (Path(__file__).resolve().parents[1]
               / "migrations" / "178_flow_signals.sql").read_text()
        self.assertIn("collector_flow_signals", sql)
        self.assertIn("collector_flow_signal_state", sql)
        self.assertRegex(sql, re.compile(
            r"shadow_authorizes.*CHECK \(shadow_authorizes = FALSE\)",
            re.S))
        self.assertIn(
            "UNIQUE (detector, detector_version, mint, window_end)", sql)


if __name__ == "__main__":
    unittest.main()
