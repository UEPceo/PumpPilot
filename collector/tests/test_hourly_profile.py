"""Hourly intensity profile tests.

The profile's contract, pinned here without a database:

* the versioned CET table is a redistribution: 24 entries, every
  one inside [floor, cap] (no hour at zero coverage, no hour above
  the free-tier envelope) and mean 1.0 (daily totals unchanged);
* the CET hour comes from Europe/Madrid civil time, DST included;
* work quanta scale WITH the multiplier and due ages AGAINST it,
  always inside the caller's own validated bounds;
* mode=off is the exact pre-profile behaviour (multiplier 1.0);
* each consumer's effective value at a known instant matches the
  table (discovery limit, rotation refresh age, shadow limit and
  re-evaluation spacing).
"""
import os
import unittest
from datetime import datetime, timezone
from unittest import mock

from collector import hourly_profile as hp
from collector import candidate_discovery as cd
from collector import graduated_shadow as gs
from collector import market_observer as mo

# 2026-12-28 is CET (UTC+1): 08:30 UTC is 09:30 in Madrid (peak,
# table 1.44); 13:30 UTC is 14:30 in Madrid (trough, table 0.57).
PEAK = datetime(2026, 12, 28, 8, 30, tzinfo=timezone.utc)
TROUGH = datetime(2026, 12, 28, 13, 30, tzinfo=timezone.utc)
OFF = {"COLLECTOR_HOURLY_PROFILE_MODE": "off"}


class TableInvariantsTest(unittest.TestCase):
    def test_table_is_a_neutral_redistribution(self):
        self.assertEqual(len(hp.MULTIPLIERS_CET), 24)
        for value in hp.MULTIPLIERS_CET:
            self.assertGreaterEqual(value, hp.MULTIPLIER_FLOOR)
            self.assertLessEqual(value, hp.MULTIPLIER_CAP)
        mean = sum(hp.MULTIPLIERS_CET) / 24
        self.assertAlmostEqual(mean, 1.0, delta=0.02)

    def test_no_hour_is_starved(self):
        # The dead-window guarantee: the weakest hour still gets at
        # least half the base intensity, never zero.
        self.assertGreaterEqual(min(hp.MULTIPLIERS_CET), 0.5)

    def test_validation_rejects_broken_tables(self):
        with self.assertRaises(ValueError):
            hp._validate_table(tuple([1.0] * 23))
        with self.assertRaises(ValueError):
            hp._validate_table(tuple([1.0] * 23 + [0.1]))
        with self.assertRaises(ValueError):
            hp._validate_table(tuple([1.4] * 24))


class CetHourTest(unittest.TestCase):
    def test_winter_and_summer_offsets(self):
        self.assertEqual(hp.cet_hour(PEAK), 9)
        self.assertEqual(hp.cet_hour(TROUGH), 14)
        summer = datetime(2026, 7, 15, 7, 0, tzinfo=timezone.utc)
        self.assertEqual(hp.cet_hour(summer), 9)  # CEST = UTC+2

    def test_naive_datetime_rejected(self):
        with self.assertRaises(ValueError):
            hp.cet_hour(datetime(2026, 12, 28, 9, 30))

    def test_multiplier_lookup(self):
        self.assertEqual(hp.multiplier_for_hour(9), 1.44)
        self.assertEqual(hp.multiplier_for_hour(14), 0.57)
        with self.assertRaises(ValueError):
            hp.multiplier_for_hour(24)


class ScalingTest(unittest.TestCase):
    def test_current_multiplier_by_instant(self):
        self.assertEqual(hp.current_multiplier(now=PEAK), 1.44)
        self.assertEqual(hp.current_multiplier(now=TROUGH), 0.57)

    def test_mode_off_is_identity(self):
        self.assertEqual(
            hp.current_multiplier(now=PEAK, environ=OFF), 1.0)
        self.assertFalse(hp.profile_enabled(OFF))
        self.assertTrue(hp.profile_enabled({}))
        self.assertTrue(hp.profile_enabled(
            {"COLLECTOR_HOURLY_PROFILE_MODE": "on"}))

    def test_scaled_work_follows_and_bounds(self):
        self.assertEqual(hp.scaled_work(
            100, minimum=50, maximum=150, now=PEAK), 144)
        self.assertEqual(hp.scaled_work(
            100, minimum=50, maximum=150, now=TROUGH), 57)
        # Caller bounds win over the table in both directions.
        self.assertEqual(hp.scaled_work(
            100, minimum=90, maximum=110, now=PEAK), 110)
        self.assertEqual(hp.scaled_work(
            100, minimum=90, maximum=110, now=TROUGH), 90)

    def test_scaled_due_seconds_is_inverse(self):
        self.assertAlmostEqual(hp.scaled_due_seconds(
            30, minimum=20, maximum=60, now=PEAK), 30 / 1.44)
        self.assertAlmostEqual(hp.scaled_due_seconds(
            30, minimum=20, maximum=60, now=TROUGH), 30 / 0.57)
        self.assertEqual(hp.scaled_due_seconds(
            30, minimum=25, maximum=40, now=PEAK), 25.0)


class ConsumerWiringTest(unittest.TestCase):
    def test_discovery_cycle_limit(self):
        self.assertEqual(cd.discovery_cycle_limit(now=PEAK), 144)
        self.assertEqual(cd.discovery_cycle_limit(now=TROUGH), 57)
        with mock.patch.dict(
                os.environ, {"COLLECTOR_HOURLY_PROFILE_MODE": "off"}):
            self.assertEqual(
                cd.discovery_cycle_limit(now=PEAK),
                cd.DISCOVERY_BASE_LIMIT)

    def test_rotation_refresh_seconds(self):
        self.assertEqual(mo.rotation_refresh_seconds(now=PEAK), 21)
        self.assertEqual(mo.rotation_refresh_seconds(now=TROUGH), 53)
        # Evidence-critical lanes are not the rotation age.
        self.assertEqual(mo.TOKEN_REFRESH_SECONDS, 30)
        self.assertEqual(mo.NEAR_GATE_SNAPSHOT_REFRESH_SECONDS, 15)
        self.assertEqual(mo.HOT_DUE_SECONDS, 2)

    def test_graduated_shadow_effective_parameters(self):
        self.assertEqual(gs.effective_cycle_limit({}, now=PEAK), 58)
        self.assertEqual(gs.effective_cycle_limit({}, now=TROUGH), 23)
        self.assertEqual(
            gs.effective_reevaluation_minutes({}, now=PEAK), 31)
        self.assertEqual(
            gs.effective_reevaluation_minutes({}, now=TROUGH), 79)
        # Env-configured bases still validate and bound as before.
        self.assertEqual(gs.effective_cycle_limit(
            {"COLLECTOR_GRADUATED_SHADOW_CYCLE_LIMIT": "200"},
            now=PEAK), 200)
        with self.assertRaises(RuntimeError):
            gs.effective_cycle_limit(
                {"COLLECTOR_GRADUATED_SHADOW_CYCLE_LIMIT": "0"},
                now=PEAK)


if __name__ == "__main__":
    unittest.main()
