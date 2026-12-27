"""Graduated-token shadow queue (M3, migration 161) integration tests.

Against PostgreSQL: a fresh PumpSwap snapshot above the flow floor
is judged by one shadow cycle and persisted with the inseparable
shadow labels; the reevaluation rotation suppresses an immediate
second verdict on the same mint; the real paper_candidate_queue is
never written; and an elapsed 7-day window makes the cycle a no-op
that latches the mode row disabled. Nothing here can authorize: the
observation is written with shadow_authorizes=false under a CHECK.
"""
import json
import os
import unittest

import asyncpg

from collector import graduated_shadow as gs
from collector import migrate
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()


def _as_json(value):
    return value if isinstance(value, (list, dict)) else json.loads(value)

MINT = "GradShadowMint111111111111111111111111111111"
PAIR = "GradShadowPair111111111111111111111111111111"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class GraduatedShadowIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_observations")
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
            # The migration seeds the singleton enabled with the
            # window starting at apply time; reset it deterministically.
            await conn.execute(
                """UPDATE paper_graduated_shadow_mode
                   SET enabled=TRUE, window_started_at=now(), window_days=7,
                       disabled_at=NULL, disabled_reason=NULL
                   WHERE id=1""")
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                     (token_mint,pair_address,dex_id,base_token_address,
                      quote_token_address,target_is_base,price_usd,
                      price_native,liquidity_usd,volume_h1_usd,
                      pair_created_at,observed_at,source,raw_payload)
                   VALUES ($1,$2,'pumpswap',$1,
                           'So11111111111111111111111111111111111111112',
                           TRUE,0.0042,0.000021,85000,25000,
                           now()-interval '2 days',now(),'dexscreener','{}'::jsonb)""",
                MINT, PAIR)
            self.queue_before = await conn.fetchval(
                "SELECT count(*) FROM paper_candidate_queue")

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM paper_graduated_shadow_observations")
            await conn.execute(
                "DELETE FROM collector_market_snapshots "
                "WHERE token_mint=$1", MINT)
        await self.pool.close()

    async def test_cycle_persists_labelled_shadow_verdict(self):
        evaluated = await gs.run_graduated_shadow_cycle(self.pool)
        self.assertEqual(evaluated, 1)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT cohort_source,shadow_authorizes,mint,
                          pair_address,market_venue,candidate_state,
                          engine_handoff,missing_evidence,evidence
                   FROM paper_graduated_shadow_observations""")
            queue_after = await conn.fetchval(
                "SELECT count(*) FROM paper_candidate_queue")
        self.assertEqual(row["cohort_source"], "graduated_shadow")
        self.assertIs(row["shadow_authorizes"], False)
        self.assertEqual(row["mint"], MINT)
        self.assertEqual(row["pair_address"], PAIR)
        self.assertEqual(row["market_venue"], "pumpswap")
        # A bare graduated mint has a fresh snapshot but no decoded
        # flow, candles, graph or launch record yet: the same pieces
        # the curve route would report missing, and no handoff.
        self.assertEqual(row["candidate_state"], "awaiting_evidence")
        self.assertIs(row["engine_handoff"], False)
        self.assertIn("dual_provider_reconciled_flow",
                      _as_json(row["missing_evidence"]))
        self.assertIn("one_minute_candle_history",
                      _as_json(row["missing_evidence"]))
        self.assertEqual(_as_json(row["evidence"])["cohort_source"],
                         "graduated_shadow")
        # The real queue is never written by the shadow.
        self.assertEqual(queue_after, self.queue_before)

    async def test_reevaluation_rotation_suppresses_second_verdict(self):
        self.assertEqual(await gs.run_graduated_shadow_cycle(self.pool), 1)
        self.assertEqual(await gs.run_graduated_shadow_cycle(self.pool), 0)
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM paper_graduated_shadow_observations")
        self.assertEqual(count, 1)

    async def test_elapsed_window_latches_mode_disabled(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_graduated_shadow_mode
                   SET window_started_at=now()-interval '8 days'
                   WHERE id=1""")
        self.assertEqual(await gs.run_graduated_shadow_cycle(self.pool), 0)
        async with self.pool.acquire() as conn:
            mode = await conn.fetchrow(
                "SELECT enabled,disabled_reason "
                "FROM paper_graduated_shadow_mode WHERE id=1")
            count = await conn.fetchval(
                "SELECT count(*) FROM paper_graduated_shadow_observations")
        self.assertIs(mode["enabled"], False)
        self.assertEqual(mode["disabled_reason"],
                         "measurement_window_elapsed")
        self.assertEqual(count, 0)


if __name__ == "__main__":
    unittest.main()
