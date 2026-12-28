"""Graduated shadow outcome tracking (M3 follow-up) unit tests.

The label contract, pinned here without a database:

* the price-path discipline is the curve shadow's (entry within
  120 s, endpoint within the 120 s grace, >= 3 samples, max gap
  120 s, no leakage past the endpoint, the entry snapshot's pair
  is the label's pair);
* the hypothetical net is the gross minus the repo's flat cost
  model, and the constants cannot drift from build_bucket_prior;
* the shadow exit rules exit only at observed samples at the
  sample's own price: fixed target/stop (+30%/-20%), trailing
  stop (20% below the running maximum), time exit as the base;
* insert args/SQL always carry the inseparable shadow labels;
* env configuration is bounded and fails closed with the module's
  stable error names.
"""
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector import build_bucket_prior
from collector import graduated_shadow_outcomes as gso

T0 = datetime(2026, 12, 28, 8, 0, tzinfo=timezone.utc)
MINT = "GraduatedMint1111111111111111111111111111111"
PAIR = "PumpSwapPair11111111111111111111111111111111"
OTHER_PAIR = "OtherPair1111111111111111111111111111111111"


def _snap(snapshot_id, at_seconds, price, pair=PAIR):
    return {
        "snapshot_id": snapshot_id,
        "pair_address": pair,
        "price_usd": price,
        "observed_at": T0 + timedelta(seconds=at_seconds),
    }


def _observation(**overrides):
    observation = {"shadow_id": 42, "mint": MINT, "observed_at": T0}
    observation.update(overrides)
    return observation


def _dense_path(prices, start=30, step=60):
    """Snapshots every `step` seconds from `start`, prices as given."""
    return [
        _snap(1000 + i, start + i * step, str(price))
        for i, price in enumerate(prices)
    ]


class CostModelTests(unittest.TestCase):
    def test_haircut_constants_match_bucket_prior(self):
        self.assertEqual(
            gso.ROUND_TRIP_HAIRCUT,
            Decimal(str(build_bucket_prior.ROUND_TRIP_HAIRCUT)))
        self.assertEqual(
            gso.EXIT_SLIPPAGE_HAIRCUT,
            Decimal(str(build_bucket_prior.EXIT_SLIPPAGE_HAIRCUT)))
        self.assertEqual(
            gso.TOTAL_COST_HAIRCUT, Decimal("0.0256"))

    def test_net_is_gross_minus_flat_haircut(self):
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0] * 8), 300)
        self.assertIsNotNone(label)
        gross = Decimal(label["shadow_return_fraction"])
        net = Decimal(label["net_return_fraction"])
        self.assertEqual(gross, Decimal(0))
        self.assertEqual(net, gross - Decimal("0.0256"))
        self.assertEqual(
            Decimal(label["cost_haircut_fraction"]), Decimal("0.0256"))


class LabelDisciplineTests(unittest.TestCase):
    def test_happy_path_label(self):
        # Entry at +30 s (price 1.0), flat path, endpoint at +330 s.
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0, 1.1, 1.1, 1.2, 1.2, 1.2]), 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["pair_address"], PAIR)
        self.assertEqual(label["entry_price_usd"], "1.0")
        self.assertEqual(label["exit_price_usd"], "1.2")
        self.assertEqual(Decimal(label["shadow_return_fraction"]),
                         Decimal("0.2"))
        self.assertEqual(label["sample_count"], 6)
        self.assertEqual(label["max_gap_seconds"], 60)
        self.assertEqual(
            Decimal(label["max_favorable_excursion_fraction"]),
            Decimal("0.2"))
        self.assertEqual(
            Decimal(label["max_adverse_excursion_fraction"]),
            Decimal("0"))

    def test_no_entry_within_lookahead(self):
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0] * 8, start=300), 300)
        self.assertIsNone(label)

    def test_missing_endpoint_beyond_grace(self):
        # Path stops at +270 s: no snapshot in [330, 450].
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0] * 5), 300)
        self.assertIsNone(label)

    def test_gap_over_120_seconds_rejected(self):
        snaps = _dense_path([1.0, 1.0], start=30) + [
            _snap(2000, 30 + 60 + 300, "1.0"),
            _snap(2001, 30 + 60 + 360, "1.0"),
            _snap(2002, 30 + 60 + 420, "1.0"),
        ]
        label = gso.build_graduated_shadow_label(
            _observation(), snaps, 300)
        self.assertIsNone(label)

    def test_too_few_samples_rejected(self):
        snaps = [_snap(1, 30, "1.0"), _snap(2, 330, "1.1")]
        label = gso.build_graduated_shadow_label(
            _observation(), snaps, 300)
        self.assertIsNone(label)

    def test_no_leakage_past_endpoint(self):
        snaps = _dense_path([1.0, 1.1, 1.1, 1.2, 1.2, 1.2])
        snaps.append(_snap(9999, 30 + 6 * 60, "50.0"))
        label = gso.build_graduated_shadow_label(
            _observation(), snaps, 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["exit_price_usd"], "1.2")
        self.assertEqual(label["max_price_usd"], "1.2")

    def test_other_pair_ignored_after_entry(self):
        snaps = _dense_path([1.0, 1.1, 1.1, 1.2, 1.2, 1.2])
        snaps.insert(2, _snap(5555, 150, "99.0", pair=OTHER_PAIR))
        label = gso.build_graduated_shadow_label(
            _observation(), snaps, 300)
        self.assertIsNotNone(label)
        self.assertEqual(label["pair_address"], PAIR)
        self.assertEqual(label["max_price_usd"], "1.2")

    def test_unsupported_horizon_raises(self):
        with self.assertRaises(ValueError):
            gso.build_graduated_shadow_label(
                _observation(), _dense_path([1.0] * 8), 123)


class ExitRuleTests(unittest.TestCase):
    def test_target_exit_beats_time(self):
        # +40% at +150 s, then back to +10% by the endpoint.
        label = gso.build_graduated_shadow_label(
            _observation(),
            _dense_path([1.0, 1.1, 1.4, 1.2, 1.1, 1.1]), 300)
        rules = label["exit_rules"]
        self.assertEqual(rules["target_stop"]["exit_reason"], "target")
        self.assertEqual(rules["target_stop"]["exit_price_usd"], "1.4")
        self.assertEqual(rules["target_stop"]["exit_offset_seconds"], 120)
        self.assertEqual(rules["time"]["exit_reason"], "time")
        self.assertEqual(rules["time"]["exit_price_usd"], "1.1")
        self.assertGreater(
            Decimal(rules["target_stop"]["net_return_fraction"]),
            Decimal(rules["time"]["net_return_fraction"]))

    def test_stop_exit(self):
        # -25% at +150 s triggers the stop before any recovery.
        label = gso.build_graduated_shadow_label(
            _observation(),
            _dense_path([1.0, 0.95, 0.75, 0.9, 1.0, 1.0]), 300)
        rules = label["exit_rules"]
        self.assertEqual(rules["target_stop"]["exit_reason"], "stop")
        self.assertEqual(rules["target_stop"]["exit_price_usd"], "0.75")

    def test_trailing_exit(self):
        # Peak +60% at +210 s, then -25% from the peak at +270 s:
        # trailing exits there; time exits at +10%.
        label = gso.build_graduated_shadow_label(
            _observation(),
            _dense_path([1.0, 1.2, 1.4, 1.6, 1.2, 1.1]), 300)
        rules = label["exit_rules"]
        self.assertEqual(rules["trailing"]["exit_reason"], "trailing")
        self.assertEqual(rules["trailing"]["exit_price_usd"], "1.2")
        self.assertEqual(rules["trailing"]["exit_offset_seconds"], 240)
        self.assertEqual(rules["time"]["exit_price_usd"], "1.1")

    def test_no_trigger_all_rules_equal_time(self):
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0] * 8), 300)
        rules = label["exit_rules"]
        for name in ("time", "target_stop", "trailing"):
            self.assertEqual(rules[name]["exit_reason"], "time")
            self.assertEqual(
                rules[name]["net_return_fraction"],
                rules["time"]["net_return_fraction"])


class PersistenceShapeTests(unittest.TestCase):
    def test_insert_sql_pins_shadow_labels(self):
        self.assertIn("'graduated_shadow', FALSE", gso.INSERT_SQL)
        self.assertIn("ON CONFLICT (shadow_id, horizon_seconds)",
                      gso.INSERT_SQL)

    def test_insert_args_shape(self):
        label = gso.build_graduated_shadow_label(
            _observation(), _dense_path([1.0] * 8), 300)
        args = gso.label_insert_args(label)
        self.assertEqual(len(args), 20)
        self.assertEqual(args[0], 42)
        self.assertEqual(args[1], MINT)
        self.assertEqual(args[3], 300)


class EnvTests(unittest.TestCase):
    def test_enabled_default_and_explicit_false(self):
        self.assertTrue(gso.graduated_shadow_outcomes_enabled({}))
        self.assertTrue(gso.graduated_shadow_outcomes_enabled(
            {"COLLECTOR_GRADUATED_SHADOW_OUTCOMES_ENABLED": "true"}))
        for raw in ("false", "0", "no", "off"):
            self.assertFalse(gso.graduated_shadow_outcomes_enabled(
                {"COLLECTOR_GRADUATED_SHADOW_OUTCOMES_ENABLED": raw}))

    def test_interval_bounds(self):
        self.assertEqual(gso.cycle_interval_seconds({}), 300.0)
        with self.assertRaises(RuntimeError):
            gso.cycle_interval_seconds(
                {"COLLECTOR_GRADUATED_SHADOW_OUTCOMES_INTERVAL_SECONDS":
                 "10"})

    def test_limit_bounds(self):
        self.assertEqual(gso.cycle_limit({}), 25)
        with self.assertRaises(RuntimeError):
            gso.cycle_limit(
                {"COLLECTOR_GRADUATED_SHADOW_OUTCOMES_CYCLE_LIMIT": "0"})


if __name__ == "__main__":
    unittest.main()
