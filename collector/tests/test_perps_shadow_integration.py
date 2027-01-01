"""Perps shadow runtime (migration 169) integration tests.

Against PostgreSQL with synthetic collected data (no network, no
venue): a sustained, cost-covering premium dislocation opens a
premium_reversion CONFIRMED position (adaptation 2027-01-01: the
strict/aggressive arms were retired by the completed
calibration) with the entry gates applied; the position carries
hourly funding from the collected history and seals a net
outcome when the premium normalizes; a stale market seals an
open position as data_gap instead of inventing an exit price;
the kill switch disables the mode row when realized loss
reaches the cap; the retired arms and the wrong asset stay
silent; entries_enabled=FALSE blocks every new entry while the
carry still runs; and the loop exits while the mode row is
disabled.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import asyncpg

from collector import migrate
from collector import perps_shadow as ps
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

T0 = datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc)


async def _insert_snapshot(conn, asset, when, premium, mid,
                           mark=None, oracle=None, max_leverage=40):
    await conn.execute(
        """INSERT INTO perps_asset_snapshots
             (venue, asset, observed_at, funding_rate, open_interest,
              open_interest_usd, mark_px, oracle_px, mid_px, premium,
              prev_day_px, day_ntl_vlm, max_leverage, sz_decimals)
           VALUES ('hyperliquid', $1, $2, 0.0001, 1000, 100000,
                   $3, $4, $5, $6, 99, 1000000, $7, 5)
           ON CONFLICT (venue, asset, observed_at) DO NOTHING""",
        asset, when, mark if mark is not None else mid,
        oracle if oracle is not None else mid, mid, premium,
        max_leverage)


async def _insert_funding(conn, asset, start, hours):
    # Rates cycle through four values so the latest print's
    # percentile lands mid-distribution (50 at `now`, 75 an hour
    # later): the funding-contrarian rule must stay silent here.
    pattern = [Decimal("0.00005"), Decimal("0.0001"),
               Decimal("0.00015"), Decimal("0.0002")]
    for i in range(hours):
        await conn.execute(
            """INSERT INTO perps_funding_history
                 (venue, asset, funding_time, funding_rate, premium)
               VALUES ('hyperliquid', $1, $2, $3, 0.0002)
               ON CONFLICT (venue, asset, funding_time) DO NOTHING""",
            asset, start + timedelta(hours=i), pattern[i % 4])


async def _seed_terrain(conn, asset="BTC", now=T0):
    """250 baseline premium prints + full funding + flat mids.

    Funding spans now-398h .. now+1h so exactly one hourly print
    falls due during a position opened at `now` and carried 2 h.
    """
    base = [Decimal("0.001"), Decimal("0.002")]
    for i in range(250):
        await _insert_snapshot(
            conn, asset, now - timedelta(minutes=5 * (250 - i)),
            base[i % 2], Decimal("100"))
    await _insert_funding(
        conn, asset, now - timedelta(hours=398), 400)


async def _seed_confirmed_shock(conn, asset="ONDO", now=T0):
    """Terrain + a dislocation the confirmed arm accepts.

    Three consecutive prints at +100 bps after the baseline:
    |z| >> 2, sustained across the last three collected points
    and above the 12 bps cost floor. Returns the cycle time at
    which the third print is the latest snapshot.
    """
    await _seed_terrain(conn, asset=asset, now=now)
    for k in (1, 2, 3):
        await _insert_snapshot(
            conn, asset, now + timedelta(minutes=5 * k),
            Decimal("0.01"), Decimal("100"))
    return now + timedelta(minutes=15)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class PerpsShadowIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5)
        async with self.pool.acquire() as conn:
            for table in ("perps_shadow_outcomes",
                          "perps_shadow_positions",
                          "perps_asset_snapshots",
                          "perps_l2_snapshots",
                          "perps_funding_history",
                          "perps_collection_health"):
                await conn.execute(f"DELETE FROM {table}")
            await conn.execute(
                "UPDATE perps_collection_mode SET enabled=TRUE, "
                "assets=ARRAY['BTC','ONDO'], "
                "started_at=now(), disabled_at=NULL, "
                "disabled_reason=NULL WHERE id=1")
            await conn.execute(
                "UPDATE perps_shadow_mode SET enabled=TRUE, "
                "entries_enabled=TRUE, "
                "started_at=now(), disabled_at=NULL, "
                "disabled_reason=NULL, paper_equity_usd=10000, "
                "margin_per_position_usd=250, leverage=1, "
                "max_open_positions=4, "
                "max_aggregate_notional_usd=3000, "
                "max_realized_loss_usd=250, "
                "aggressive_enabled=FALSE, aggressive_leverage=2, "
                "cohort_started_at=NULL, cohort_max_entries=NULL, "
                "cohort_first_position_id=NULL "
                "WHERE id=1")

    async def asyncTearDown(self):
        await self.pool.close()

    async def test_premium_shock_opens_and_normalization_seals(self):
        now = T0
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(conn, now=now)
        summary = await ps.run_shadow_cycle(self.pool, entry_time)
        entered = [e for e in summary["entered"]
                   if e["strategy"] == "premium_reversion"]
        self.assertEqual(len(entered), 1)
        self.assertEqual(entered[0]["side"], "short")
        self.assertEqual(entered[0]["variant"], "confirmed")
        async with self.pool.acquire() as conn:
            pos = await conn.fetchrow(
                "SELECT * FROM perps_shadow_positions "
                "WHERE strategy='premium_reversion'")
            self.assertIsNotNone(pos)
            self.assertEqual(pos["side"], "short")
            self.assertEqual(pos["variant"], "confirmed")
            self.assertFalse(pos["shadow_authorizes"])
            self.assertEqual(pos["leverage"], 1)

        # Two hours pass; the premium is back inside the band and
        # the price moved in the short's favour. The confirmed
        # arm's 30-minute minimum hold is long past.
        later = entry_time + timedelta(hours=2)
        async with self.pool.acquire() as conn:
            for i in range(24):
                await _insert_snapshot(
                    conn, "ONDO",
                    entry_time + timedelta(minutes=5 * (i + 1)),
                    Decimal("0.0015"), Decimal("99"))
        summary = await ps.run_shadow_cycle(self.pool, later)
        actions = [c["action"] for c in summary["carried"]
                   if c["strategy"] == "premium_reversion"]
        self.assertEqual(actions, ["sealed:signal_normalized"])
        async with self.pool.acquire() as conn:
            outcome = await conn.fetchrow(
                "SELECT * FROM perps_shadow_outcomes "
                "WHERE strategy='premium_reversion'")
            self.assertIsNotNone(outcome)
            self.assertEqual(outcome["exit_reason"], "signal_normalized")
            self.assertEqual(outcome["outcome_class"], "closed")
            self.assertEqual(outcome["variant"], "confirmed")
            self.assertFalse(outcome["shadow_authorizes"])
            # One hourly funding print fell due while held; the
            # short receives positive funding, so paid is negative.
            self.assertLess(outcome["funding_paid_usd"], 0)
            self.assertGreater(outcome["entry_fee_usd"], 0)
            remaining = await conn.fetchval(
                "SELECT count(*) FROM perps_shadow_positions "
                "WHERE strategy='premium_reversion'")
            self.assertEqual(remaining, 0)

    async def test_stale_market_seals_data_gap(self):
        now = T0
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(conn, now=now)
        await ps.run_shadow_cycle(self.pool, entry_time)
        stale = entry_time + timedelta(hours=3)
        summary = await ps.run_shadow_cycle(self.pool, stale)
        actions = [c["action"] for c in summary["carried"]
                   if c["strategy"] == "premium_reversion"]
        self.assertEqual(actions, ["sealed:data_gap"])
        async with self.pool.acquire() as conn:
            outcome = await conn.fetchrow(
                "SELECT * FROM perps_shadow_outcomes "
                "WHERE strategy='premium_reversion'")
            self.assertEqual(outcome["exit_reason"], "data_gap")
            # Closed at entry: net is exactly the entry fee plus
            # whatever funding was due -- no invented price move.
            self.assertEqual(outcome["exit_price"],
                             outcome["entry_price"])
            self.assertEqual(
                outcome["net_pnl_usd"],
                -outcome["entry_fee_usd"] - outcome["funding_paid_usd"])

    async def test_kill_switch_trips_on_realized_cap(self):
        now = T0
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(conn, now=now)
            # Tighten the loss cap to a hair so one losing seal trips it.
            await conn.execute(
                "UPDATE perps_shadow_mode "
                "SET max_realized_loss_usd = 0.05 WHERE id=1")
        await ps.run_shadow_cycle(self.pool, entry_time)
        # Price runs 5% against the short: the 3% stop seals a loss.
        later = entry_time + timedelta(minutes=30)
        async with self.pool.acquire() as conn:
            for i in range(6):
                await _insert_snapshot(
                    conn, "ONDO",
                    entry_time + timedelta(minutes=5 * (i + 1)),
                    Decimal("0.01"), Decimal("105"))
        summary = await ps.run_shadow_cycle(self.pool, later)
        self.assertEqual(summary["status"], "kill_switch_tripped")
        async with self.pool.acquire() as conn:
            mode = await conn.fetchrow(
                "SELECT enabled, disabled_reason FROM perps_shadow_mode "
                "WHERE id=1")
            self.assertFalse(mode["enabled"])
            self.assertIn("realized_loss_cap_reached",
                          mode["disabled_reason"])

    async def test_retired_arms_and_wrong_asset_stay_silent(self):
        # Adaptation 2027-01-01: the fixture that used to open
        # the F5 aggressive arm at 2x (single print, z ~= 1.7)
        # now opens NOTHING -- strict and aggressive are retired,
        # and the confirmed arm needs a sustained dislocation.
        now = T0
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE perps_shadow_mode "
                "SET aggressive_enabled=TRUE WHERE id=1")
            await _seed_terrain(conn, now=now)
            await _insert_snapshot(
                conn, "BTC", now, Decimal("0.00235"), Decimal("100"))
        summary = await ps.run_shadow_cycle(self.pool, now)
        entered = [e for e in summary["entered"]
                   if e["strategy"] == "premium_reversion"]
        self.assertEqual(entered, [])
        # Even a sustained +100 bps dislocation on BTC opens no
        # confirmed position: BTC is outside the confirmed asset
        # set (its collected distribution never reaches 12 bps).
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(
                conn, asset="BTC", now=now)
        summary = await ps.run_shadow_cycle(self.pool, entry_time)
        entered = [e for e in summary["entered"]
                   if e["strategy"] == "premium_reversion"]
        self.assertEqual(entered, [])
        self.assertEqual(
            summary["rejects"]["BTC:premium_reversion:confirmed"],
            "confirmed_asset_out_of_scope")
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_shadow_positions "
                "WHERE strategy='premium_reversion'")
            self.assertEqual(count, 0)

    async def test_entries_gate_blocks_new_entries(self):
        # The durable stop (operator order 2027-01-01): with
        # entries_enabled=FALSE a textbook confirmed dislocation
        # opens nothing, while the cycle itself still runs.
        now = T0
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE perps_shadow_mode "
                "SET entries_enabled=FALSE WHERE id=1")
            entry_time = await _seed_confirmed_shock(conn, now=now)
        summary = await ps.run_shadow_cycle(self.pool, entry_time)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["entered"], [])
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_shadow_positions")
            self.assertEqual(count, 0)

    async def test_cohort_kill_switch_reads_cohort_realized(self):
        # Migration 175: while a cohort is active the kill switch
        # reads the cohort's realized sum, not the domain's. A
        # pre-cohort loss beyond a tightened cap must NOT trip it;
        # an in-cohort loss beyond the same cap must.
        # (The adverse prints carry a BASELINE premium: the stop
        # is price-driven, and a still-dislocated premium would
        # re-open the confirmed arm in the sealing cycle. The
        # phase-2 cycle runs at +14 min because the funding
        # fixture's print at T0+1h sits at the distribution max,
        # where the F3 percentile saturates and would fire.)
        now = T0
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(conn, now=now)
        await ps.run_shadow_cycle(self.pool, entry_time)
        # Price runs 5% against the short: the 3% stop seals a
        # pre-cohort loss on the domain total (cap still 250).
        later = entry_time + timedelta(minutes=30)
        async with self.pool.acquire() as conn:
            for i in range(6):
                await _insert_snapshot(
                    conn, "ONDO",
                    entry_time + timedelta(minutes=5 * (i + 1)),
                    Decimal("0.0015"), Decimal("105"))
        summary = await ps.run_shadow_cycle(self.pool, later)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["entered"], [])
        self.assertLess(summary["realized_net_usd"], Decimal("-0.05"))
        # The cohort starts at `later`; its boundary is the next
        # position id (the sealed position sits below it, so it
        # is not the cohort's). Tighten the cap below the domain
        # loss: the cohort's realized is still zero, so the
        # switch must stay silent.
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE perps_shadow_mode SET cohort_started_at=$1, "
                "cohort_first_position_id = ("
                "  SELECT coalesce(max(position_id), 0) + 1 FROM ("
                "    SELECT position_id FROM perps_shadow_positions "
                "    UNION ALL "
                "    SELECT position_id FROM perps_shadow_outcomes) s"
                "), max_realized_loss_usd=0.05 WHERE id=1", later)
            for k in (1, 2):
                await _insert_snapshot(
                    conn, "ONDO", later + timedelta(minutes=5 * k),
                    Decimal("0.0015"), Decimal("100"))
        summary = await ps.run_shadow_cycle(
            self.pool, later + timedelta(minutes=14))
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["entered"], [])
        self.assertEqual(
            summary["cohort_realized_net_usd"], Decimal("0"))
        self.assertEqual(summary["cohort_sealed_outcomes"], 0)
        async with self.pool.acquire() as conn:
            enabled = await conn.fetchval(
                "SELECT enabled FROM perps_shadow_mode WHERE id=1")
        self.assertTrue(enabled)
        # An in-cohort loser seals: now the cohort sum crosses the
        # same cap and the switch trips.
        async with self.pool.acquire() as conn:
            entry2 = await _seed_confirmed_shock(
                conn, now=later + timedelta(hours=3))
        await ps.run_shadow_cycle(self.pool, entry2)
        async with self.pool.acquire() as conn:
            for i in range(6):
                await _insert_snapshot(
                    conn, "ONDO",
                    entry2 + timedelta(minutes=5 * (i + 1)),
                    Decimal("0.0015"), Decimal("105"))
        summary = await ps.run_shadow_cycle(
            self.pool, entry2 + timedelta(minutes=30))
        self.assertEqual(summary["status"], "kill_switch_tripped")
        self.assertLess(
            summary["cohort_realized_net_usd"], Decimal("-0.05"))
        self.assertEqual(summary["cohort_sealed_outcomes"], 1)
        self.assertEqual(summary["sealed_outcomes"], 2)
        async with self.pool.acquire() as conn:
            mode = await conn.fetchrow(
                "SELECT enabled, disabled_reason FROM perps_shadow_mode "
                "WHERE id=1")
            self.assertFalse(mode["enabled"])
            self.assertIn("realized_loss_cap_reached",
                          mode["disabled_reason"])

    async def test_cohort_entry_cap_stops_entries(self):
        # Migration 175: the cohort's entries stop at its
        # pre-registered cap; the cycle then carries/seals only.
        now = T0
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE perps_shadow_mode SET cohort_started_at=$1, "
                "cohort_first_position_id = ("
                "  SELECT coalesce(max(position_id), 0) + 1 FROM ("
                "    SELECT position_id FROM perps_shadow_positions "
                "    UNION ALL "
                "    SELECT position_id FROM perps_shadow_outcomes) s"
                "), cohort_max_entries=1 WHERE id=1",
                now - timedelta(hours=1))
            entry_time = await _seed_confirmed_shock(conn, now=now)
        summary = await ps.run_shadow_cycle(self.pool, entry_time)
        entered = [e for e in summary["entered"]
                   if e["strategy"] == "premium_reversion"]
        self.assertEqual(len(entered), 1)
        self.assertEqual(summary["cohort_entries"], 1)
        self.assertTrue(summary["cohort_complete"])
        # Seal it as data_gap so its (asset, strategy, variant)
        # key frees up; the entry still counts for the cohort.
        stale = entry_time + timedelta(hours=3)
        summary = await ps.run_shadow_cycle(self.pool, stale)
        actions = [c["action"] for c in summary["carried"]
                   if c["strategy"] == "premium_reversion"]
        self.assertEqual(actions, ["sealed:data_gap"])
        # A fresh textbook shock opens nothing: the cohort is
        # complete, however valid the signal.
        async with self.pool.acquire() as conn:
            entry2 = await _seed_confirmed_shock(
                conn, now=stale + timedelta(hours=1))
        summary = await ps.run_shadow_cycle(self.pool, entry2)
        self.assertEqual(summary["entered"], [])
        self.assertTrue(summary["cohort_complete"])
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_shadow_positions")
            self.assertEqual(count, 0)

    async def test_cohort_membership_by_position_id_not_entry_time(self):
        # Migration 176 regression: a position's entry_time is
        # its fill snapshot's observed_at, which lags the entry
        # decision by up to a collection cadence. A position
        # decided after activation whose entry_time falls BEFORE
        # cohort_started_at is still the cohort's, because
        # membership is by position id.
        now = T0
        async with self.pool.acquire() as conn:
            entry_time = await _seed_confirmed_shock(conn, now=now)
            await conn.execute(
                "UPDATE perps_shadow_mode SET cohort_started_at=$1, "
                "cohort_first_position_id = ("
                "  SELECT coalesce(max(position_id), 0) + 1 FROM ("
                "    SELECT position_id FROM perps_shadow_positions "
                "    UNION ALL "
                "    SELECT position_id FROM perps_shadow_outcomes) s"
                "), cohort_max_entries=100 WHERE id=1",
                entry_time + timedelta(hours=1))
        summary = await ps.run_shadow_cycle(self.pool, entry_time)
        entered = [e for e in summary["entered"]
                   if e["strategy"] == "premium_reversion"]
        self.assertEqual(len(entered), 1)
        self.assertEqual(summary["cohort_entries"], 1)

    async def test_loop_exits_while_mode_disabled(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE perps_shadow_mode SET enabled=FALSE WHERE id=1")
        await ps.perps_shadow_loop(self.pool, cycle_seconds=120.0)
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM perps_shadow_positions")
            self.assertEqual(count, 0)
