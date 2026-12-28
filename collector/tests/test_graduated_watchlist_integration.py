"""Graduated watchlist (migration 164) integration tests.

Against PostgreSQL: a graduated mint with sustained above-floor
activity across the lookback window earns an open episode in one
selection cycle; the episode puts the mint into the market
observer's snapshot claim (the preparation lane); when the
activity disappears from the window the next cycle closes the
episode with its reason; and a closed M3 measurement window makes
the cycle a no-op. The watchlist writes nothing but its own
episode table and authorizes nothing.
"""
import json
import os
import unittest

import asyncpg

from collector import graduated_watchlist as gw
from collector import market_observer
from collector import migrate
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

MINT = "GradWatchMint1111111111111111111111111111111"
PAIR = "GradWatchPair1111111111111111111111111111111"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class GraduatedWatchlistIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=4)
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_graduated_watchlist")
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
            await conn.execute(
                "DELETE FROM collector_market_poll_state "
                "WHERE token_mint=$1", MINT)
            # The M3 singleton is the watchlist's durable control:
            # reset it deterministically to an open window.
            await conn.execute(
                """UPDATE paper_graduated_shadow_mode
                   SET enabled=TRUE, window_started_at=now(), window_days=7,
                       disabled_at=NULL, disabled_reason=NULL
                   WHERE id=1""")

    async def asyncTearDown(self):
        await self.pool.close()

    async def _seed_sustained_activity(self):
        # Five distinct hourly buckets above the $10k floor inside
        # the 6-hour window, the freshest 10 minutes ago.
        async with self.pool.acquire() as conn:
            for minutes in (10, 70, 130, 190, 250):
                await conn.execute(
                    """INSERT INTO collector_market_snapshots
                         (token_mint,pair_address,dex_id,base_token_address,
                          quote_token_address,target_is_base,price_usd,
                          price_native,liquidity_usd,volume_h1_usd,
                          pair_created_at,observed_at,source,raw_payload)
                       VALUES ($1,$2,'pumpswap',$1,
                               'So11111111111111111111111111111111111111112',
                               TRUE,0.0042,0.000021,60000,25000,
                               now()-interval '2 days',
                               now()-($3 * interval '1 minute'),
                               'dexscreener','{}'::jsonb)""",
                    MINT, PAIR, minutes)

    async def test_sustained_mint_joins_and_rides_snapshot_lane(self):
        await self._seed_sustained_activity()
        watching = await gw.run_graduated_watchlist_cycle(
            self.pool, environ={})
        self.assertEqual(watching, 1)
        async with self.pool.acquire() as conn:
            episode = await conn.fetchrow(
                """SELECT mint, pair_address, left_at, qualification
                   FROM paper_graduated_watchlist WHERE mint=$1""", MINT)
        self.assertIsNotNone(episode)
        self.assertEqual(episode["pair_address"], PAIR)
        self.assertIsNone(episode["left_at"])
        qualification = episode["qualification"]
        if isinstance(qualification, str):
            qualification = json.loads(qualification)
        self.assertEqual(qualification["hours_above"], 5)
        # Preparation: the open episode alone puts the mint into
        # the observer's snapshot claim on a fresh claim cycle.
        claimed = await market_observer.claim_tokens(self.pool)
        self.assertIn(MINT, claimed)

    async def test_episode_closes_when_activity_disappears(self):
        await self._seed_sustained_activity()
        await gw.run_graduated_watchlist_cycle(self.pool, environ={})
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
        watching = await gw.run_graduated_watchlist_cycle(
            self.pool, environ={})
        self.assertEqual(watching, 0)
        async with self.pool.acquire() as conn:
            episode = await conn.fetchrow(
                """SELECT left_at, leave_reason
                   FROM paper_graduated_watchlist WHERE mint=$1""", MINT)
        self.assertIsNotNone(episode["left_at"])
        self.assertEqual(episode["leave_reason"], "activity_ceased")

    async def test_closed_m3_window_makes_cycle_a_noop(self):
        await self._seed_sustained_activity()
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_graduated_shadow_mode
                   SET enabled=FALSE, disabled_at=now(),
                       disabled_reason='operator'
                   WHERE id=1""")
        watching = await gw.run_graduated_watchlist_cycle(
            self.pool, environ={})
        self.assertEqual(watching, 0)
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM paper_graduated_watchlist")
        self.assertEqual(count, 0)


if __name__ == "__main__":
    unittest.main()
