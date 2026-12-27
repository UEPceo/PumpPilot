"""Batch 55 integration: curve observation derivation against PostgreSQL.

Seeds real queue / authority / trade-event rows and runs the real
derivation:

- the same trade event persisted by two providers is one trade:
  volumes and counts are never double-counted;
- the latest event wins: price and liquidity come from its
  post-trade reserves, windows are measured back from its timestamp;
- a mint outside the candidate queue gets no observation;
- a mint without an authority observation gets no observation
  (decimals unknown: no honest price);
- re-running with no newer event writes nothing.

Runs only with an explicit integration database (CI PostgreSQL
job); see collector.test_database_guard.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone

import asyncpg

from collector import migrate
from collector.curve_market_observations import (
    CURVE_LIQUIDITY_SEMANTICS, CURVE_MARKET_VENUE,
    CURVE_OBSERVATION_SOURCE, derive_bonding_curve_address,
    derive_curve_market_observations,
)
from collector.decoder import b58encode
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

PROVIDERS = ("batch55-a", "batch55-b")
TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def _mint(seed: int) -> str:
    return b58encode(bytes([seed]) * 32)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class CurveMarketObservationIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=4)
        self.mints: list[str] = []
        async with self.pool.acquire() as conn:
            for provider in PROVIDERS:
                await conn.execute(
                    """INSERT INTO collector_feeds(provider_id,endpoint_label)
                       VALUES($1,'batch55-test')
                       ON CONFLICT(provider_id) DO NOTHING""", provider)

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_curve_market_observations WHERE mint=ANY($1)",
                self.mints)
            await conn.execute(
                "DELETE FROM collector_pump_trade_events WHERE mint=ANY($1)",
                self.mints)
            await conn.execute(
                "DELETE FROM collector_mint_authority_observations WHERE mint=ANY($1)",
                self.mints)
            await conn.execute(
                "DELETE FROM paper_candidate_queue WHERE mint=ANY($1)",
                self.mints)
        await self.pool.close()

    async def _seed_queue(self, mint, state="awaiting_evidence"):
        self.mints.append(mint)
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,
                    missing_evidence,readiness_evidence)
                   VALUES($1,$2,$3,10,'[]'::jsonb,'{}'::jsonb)
                   ON CONFLICT(mint) DO UPDATE SET
                     candidate_state=EXCLUDED.candidate_state""",
                mint, now, state)

    async def _seed_authority(self, mint):
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_mint_authority_observations
                   (mint,provider_id,slot,observed_at,owner_program,
                    mint_authority,freeze_authority,supply_raw,decimals,
                    initialized,account_data_len)
                   VALUES($1,'batch55-a',100,$2,$3,NULL,NULL,
                          1000000000000000,6,TRUE,82)
                   ON CONFLICT(mint,provider_id) DO UPDATE SET
                     observed_at=EXCLUDED.observed_at""",
                mint, now, TOKEN_PROGRAM)

    async def _seed_event(self, mint, signature, event_index, *,
                          seconds_ago, is_buy, sol_amount,
                          virtual_sol, virtual_token, real_sol, real_token,
                          providers=PROVIDERS):
        ts = int((datetime.now(timezone.utc)
                  - timedelta(seconds=seconds_ago)).timestamp())
        async with self.pool.acquire() as conn:
            for provider in providers:
                await conn.execute(
                    """INSERT INTO collector_pump_trade_events
                       (signature,event_index,provider_id,slot,mint,
                        user_wallet,fee_recipient,is_buy,sol_amount,
                        token_amount,virtual_sol_reserves,
                        virtual_token_reserves,real_sol_reserves,
                        real_token_reserves,fee_basis_points,fee,creator,
                        creator_fee_basis_points,creator_fee,block0_fee,
                        quote_mint,ix_name,event_timestamp,observed_at,
                        received_at,decoder_version)
                       VALUES($1,$2,$3,500,$4,$5,$5,$6,$7,1000,$8,$9,$10,
                              $11,95,100,$5,30,100,NULL,NULL,'buy',$12,
                              now(),now(),'pump-trade-event-v1')
                       ON CONFLICT(signature,event_index,provider_id)
                       DO NOTHING""",
                    signature, event_index, provider, mint,
                    b58encode(bytes([3]) * 32), is_buy, sol_amount,
                    virtual_sol, virtual_token, real_sol, real_token, ts)

    async def _seed_traded_mint(self, seed):
        mint = _mint(seed)
        await self._seed_queue(mint)
        await self._seed_authority(mint)
        # Older buy (2 SOL), then a newer sell (1 SOL). Each event is
        # persisted by both providers: aggregates must count it once.
        await self._seed_event(
            mint, f"batch55-sig-old-{seed}", 0, seconds_ago=120,
            is_buy=True, sol_amount=2_000_000_000,
            virtual_sol=1_100_000_000_000,
            virtual_token=800_000_000_000_000,
            real_sol=2_000_000_000, real_token=700_000_000_000_000)
        await self._seed_event(
            mint, f"batch55-sig-new-{seed}", 0, seconds_ago=30,
            is_buy=False, sol_amount=1_000_000_000,
            virtual_sol=1_099_000_000_000,
            virtual_token=801_000_000_000_000,
            real_sol=1_000_000_000, real_token=701_000_000_000_000)
        return mint

    async def test_derivation_dedupes_providers_and_uses_latest_event(self):
        mint = await self._seed_traded_mint(11)
        written = await derive_curve_market_observations(self.pool)
        self.assertGreaterEqual(written, 1)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT * FROM collector_curve_market_observations
                   WHERE mint=$1""", mint)
        self.assertIsNotNone(row)
        self.assertEqual(row["source"], CURVE_OBSERVATION_SOURCE)
        self.assertEqual(row["market_venue"], CURVE_MARKET_VENUE)
        self.assertEqual(
            row["liquidity_semantics"], CURVE_LIQUIDITY_SEMANTICS)
        self.assertEqual(row["state_as_of"], "last_trade_event")
        self.assertEqual(
            row["curve_address"], derive_bonding_curve_address(mint))
        # Latest event (the sell): real reserves are 1 SOL.
        self.assertEqual(row["liquidity_sol"], 1)
        self.assertEqual(row["last_signature"], "batch55-sig-new-11")
        # Both events inside the 5m window of the latest, each once:
        # 2 + 1 = 3 SOL, one buy and one sell, two events in 1h.
        self.assertEqual(row["volume_5m_sol"], 3)
        self.assertEqual(row["volume_1h_sol"], 3)
        self.assertEqual(row["buys_5m"], 1)
        self.assertEqual(row["sells_5m"], 1)
        self.assertEqual(row["event_count_1h"], 2)
        # Spot from the latest virtual reserves.
        expected_price = (1_099_000_000_000 / 10**9) / (
            801_000_000_000_000 / 10**6)
        self.assertAlmostEqual(
            float(row["price_sol"]), expected_price, places=15)

    async def test_rerun_without_newer_event_writes_nothing(self):
        mint = await self._seed_traded_mint(12)
        await derive_curve_market_observations(self.pool)
        async with self.pool.acquire() as conn:
            before = await conn.fetchval(
                """SELECT derived_at FROM collector_curve_market_observations
                   WHERE mint=$1""", mint)
        written = await derive_curve_market_observations(self.pool)
        self.assertEqual(written, 0)
        async with self.pool.acquire() as conn:
            after = await conn.fetchval(
                """SELECT derived_at FROM collector_curve_market_observations
                   WHERE mint=$1""", mint)
        self.assertEqual(before, after)

    async def test_mint_outside_queue_gets_no_observation(self):
        mint = _mint(13)
        self.mints.append(mint)
        await self._seed_authority(mint)
        await self._seed_event(
            mint, "batch55-sig-outside-13", 0, seconds_ago=30,
            is_buy=True, sol_amount=1_000_000_000,
            virtual_sol=1_100_000_000_000,
            virtual_token=800_000_000_000_000,
            real_sol=2_000_000_000, real_token=700_000_000_000_000)
        await derive_curve_market_observations(self.pool)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT * FROM collector_curve_market_observations
                   WHERE mint=$1""", mint)
        self.assertIsNone(row)

    async def test_mint_without_authority_gets_no_observation(self):
        mint = _mint(14)
        await self._seed_queue(mint)
        await self._seed_event(
            mint, "batch55-sig-noauth-14", 0, seconds_ago=30,
            is_buy=True, sol_amount=1_000_000_000,
            virtual_sol=1_100_000_000_000,
            virtual_token=800_000_000_000_000,
            real_sol=2_000_000_000, real_token=700_000_000_000_000)
        await derive_curve_market_observations(self.pool)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT * FROM collector_curve_market_observations
                   WHERE mint=$1""", mint)
        self.assertIsNone(row)


if __name__ == "__main__":
    unittest.main()
