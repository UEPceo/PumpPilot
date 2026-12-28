"""Graduated watchlist (anticipation layer for M3) unit tests.

The watchlist's contract, pinned here without a database:

* joining is earned by sustained activity -- hours above the M3
  universe floor inside the window AND presence right now
  (fresh latest snapshot, volume and liquidity at/above floors);
* leaving needs a full absence stretch (hysteresis), never one
  quiet hour, and a mint with no above-floor snapshot left in
  the window always leaves;
* the open-episode cap is respected and freed by the same
  cycle's leaves; ranking is persistence first (hours above x
  median sustained volume), mint order as tiebreak;
* env configuration is bounded and fails closed with the
  module's stable error names; the master switch defaults on;
* the aggregate SQL reads only in-house snapshot rows and the
  module's own episode table -- no provider surface at all.
"""
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from collector import graduated_watchlist as gw

NOW = datetime(2026, 12, 28, 7, 0, tzinfo=timezone.utc)
FLOOR = Decimal("10000")


def _row(mint, **overrides):
    row = {
        "mint": mint,
        "hours_above": 5,
        "median_vol_above": "40000",
        "last_above_at": NOW - timedelta(minutes=20),
        "latest_pair_address": f"Pair{mint}",
        "latest_volume_h1_usd": "25000",
        "latest_liquidity_usd": "60000",
        "latest_observed_at": NOW - timedelta(minutes=5),
        "watching": False,
        "episode_id": None,
        "joined_at": None,
    }
    row.update(overrides)
    return row


def _plan(rows, **overrides):
    kwargs = {
        "now": NOW,
        "floor": FLOOR,
        "liquidity_floor": Decimal("10000"),
        "min_hours": 4,
        "leave_absent": timedelta(hours=3),
        "max_open": 48,
        "latest_max_age": timedelta(minutes=30),
    }
    kwargs.update(overrides)
    return gw.plan_watchlist_actions(rows, **kwargs)


class PlanJoinTests(unittest.TestCase):
    def test_sustained_and_present_mint_joins(self):
        joins, leaves = _plan([_row("MintA")])
        self.assertEqual([r["mint"] for r in joins], ["MintA"])
        self.assertEqual(leaves, [])

    def test_one_loud_hour_never_joins(self):
        joins, _ = _plan([_row("MintA", hours_above=1)])
        self.assertEqual(joins, [])

    def test_sustained_but_absent_now_does_not_join(self):
        joins, _ = _plan([_row(
            "MintA", latest_observed_at=NOW - timedelta(hours=2))])
        self.assertEqual(joins, [])

    def test_sustained_but_below_floor_now_does_not_join(self):
        joins, _ = _plan([_row("MintA", latest_volume_h1_usd="9000")])
        self.assertEqual(joins, [])

    def test_sustained_but_dust_liquidity_does_not_join(self):
        joins, _ = _plan([_row("MintA", latest_liquidity_usd="500")])
        self.assertEqual(joins, [])

    def test_ranking_is_persistence_then_size(self):
        rows = [
            _row("MintSmall", hours_above=6, median_vol_above="15000"),
            _row("MintBig", hours_above=4, median_vol_above="90000"),
            _row("MintMid", hours_above=5, median_vol_above="40000"),
        ]
        joins, _ = _plan(rows)
        # scores: Big 4*90k=360k, Mid 5*40k=200k, Small 6*15k=90k
        self.assertEqual(
            [r["mint"] for r in joins],
            ["MintBig", "MintMid", "MintSmall"])

    def test_cap_limits_joins(self):
        rows = [_row(f"Mint{i:02d}") for i in range(10)]
        joins, _ = _plan(rows, max_open=3)
        self.assertEqual(len(joins), 3)


class PlanLeaveTests(unittest.TestCase):
    def test_watching_mint_with_recent_activity_stays(self):
        row = _row("MintA", watching=True, episode_id=7,
                   joined_at=NOW - timedelta(days=1))
        joins, leaves = _plan([row])
        self.assertEqual(leaves, [])
        self.assertEqual(joins, [])

    def test_one_quiet_hour_does_not_rotate_out(self):
        row = _row("MintA", watching=True, episode_id=7,
                   last_above_at=NOW - timedelta(hours=1))
        _, leaves = _plan([row])
        self.assertEqual(leaves, [])

    def test_full_absence_stretch_rotates_out(self):
        row = _row("MintA", watching=True, episode_id=7,
                   last_above_at=NOW - timedelta(hours=3, minutes=1))
        _, leaves = _plan([row])
        self.assertEqual([r["mint"] for r in leaves], ["MintA"])

    def test_no_above_floor_snapshot_left_rotates_out(self):
        row = _row("MintA", watching=True, episode_id=7,
                   hours_above=0, median_vol_above=None,
                   last_above_at=None)
        _, leaves = _plan([row])
        self.assertEqual([r["mint"] for r in leaves], ["MintA"])

    def test_leaves_free_cap_slots_in_the_same_cycle(self):
        watching = _row("MintOld", watching=True, episode_id=3,
                        last_above_at=None, hours_above=0,
                        median_vol_above=None)
        fresh = _row("MintNew")
        joins, leaves = _plan([watching, fresh], max_open=1)
        self.assertEqual([r["mint"] for r in leaves], ["MintOld"])
        self.assertEqual([r["mint"] for r in joins], ["MintNew"])

    def test_watching_mint_never_rejoins(self):
        row = _row("MintA", watching=True, episode_id=7)
        joins, _ = _plan([row])
        self.assertEqual(joins, [])


class ConfigTests(unittest.TestCase):
    def test_master_switch_defaults_on(self):
        self.assertTrue(gw.graduated_watchlist_enabled({}))
        self.assertTrue(
            gw.graduated_watchlist_enabled(
                {"COLLECTOR_GRADUATED_WATCHLIST_ENABLED": "true"}))
        self.assertFalse(
            gw.graduated_watchlist_enabled(
                {"COLLECTOR_GRADUATED_WATCHLIST_ENABLED": "off"}))

    def test_bounds_fail_closed(self):
        with self.assertRaises(RuntimeError):
            gw.max_watching(
                {"COLLECTOR_GRADUATED_WATCHLIST_MAX_WATCHING": "0"})
        with self.assertRaises(RuntimeError):
            gw.window_hours(
                {"COLLECTOR_GRADUATED_WATCHLIST_WINDOW_HOURS": "2"})
        with self.assertRaises(RuntimeError):
            gw.liquidity_floor_usd(
                {"COLLECTOR_GRADUATED_WATCHLIST_LIQUIDITY_FLOOR_USD":
                 "-5"})
        with self.assertRaises(RuntimeError):
            gw.cycle_interval_seconds(
                {"COLLECTOR_GRADUATED_WATCHLIST_INTERVAL_SECONDS":
                 "30"})

    def test_defaults(self):
        self.assertEqual(gw.window_hours({}), 6)
        self.assertEqual(gw.min_hours_above({}), 4)
        self.assertEqual(gw.leave_absent_hours({}), 3)
        self.assertEqual(gw.max_watching({}), 48)
        self.assertEqual(gw.liquidity_floor_usd({}), Decimal("10000"))


class SqlShapeTests(unittest.TestCase):
    def test_aggregate_sql_reads_only_inhouse_rows(self):
        sql = gw.AGGREGATE_SQL.lower()
        self.assertIn("collector_market_snapshots", sql)
        self.assertIn("paper_graduated_watchlist", sql)
        self.assertIn("dex_id='pumpswap'", sql)
        # The episode table is the only write target of the cycle;
        # the aggregate itself is a pure read.
        self.assertNotIn("insert", sql)
        self.assertNotIn("update", sql)

    def test_qualification_payload_is_auditable(self):
        payload = gw.qualification_payload(_row("MintA"), floor=FLOOR)
        self.assertEqual(payload["hours_above"], 5)
        self.assertEqual(payload["volume_floor_usd"], "10000")
        self.assertEqual(payload["score"], "200000")


if __name__ == "__main__":
    unittest.main()
