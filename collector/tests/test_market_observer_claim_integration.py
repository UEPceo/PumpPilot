"""Batch 53 integration: CLAIM_TOKENS_SQL lane behaviour.

Executes the real claim against PostgreSQL with seeded queue and
poll-state rows:

- a hot-lease ``awaiting_evidence`` mint with unique_buyers_5m=0
  rides the near-gate lane: due at the 15 s lane refresh, not the
  30 s rotation refresh;
- an expired hot lease (>10 min) falls back to rotation;
- the near-gate lane cap of 12 holds with 13+ simultaneous hot
  mints;
- the pre-existing arms (fresh unique>=12, buys_m5>=120,
  awaiting_engine_input lane 0, 30 s rotation) are unchanged;
- the total claim stays bounded by the 30-mint batch.

Runs only with an explicit integration database (CI PostgreSQL
job); see collector.test_database_guard.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone

import asyncpg

from collector import migrate
from collector.market_observer import claim_tokens
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()


def _mint(label: str) -> str:
    return (label + "x" * 44)[:44]


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class MarketObserverClaimIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Lane semantics are pinned at the base cadence: the
        # hourly intensity profile scales the rotation due age
        # by CET hour, so it is switched off for this class and
        # the 30 s rotation assertions hold at any wall hour.
        self._profile_mode = os.environ.get(
            "COLLECTOR_HOURLY_PROFILE_MODE")
        os.environ["COLLECTOR_HOURLY_PROFILE_MODE"] = "off"
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5)
        self.mints: list[str] = []

    async def asyncTearDown(self):
        if self._profile_mode is None:
            os.environ.pop("COLLECTOR_HOURLY_PROFILE_MODE", None)
        else:
            os.environ["COLLECTOR_HOURLY_PROFILE_MODE"] = (
                self._profile_mode)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM paper_candidate_queue WHERE mint=ANY($1)",
                self.mints)
            await conn.execute(
                "DELETE FROM collector_market_poll_state WHERE token_mint=ANY($1)",
                self.mints)
            await conn.execute(
                "DELETE FROM collector_market_snapshots WHERE token_mint=ANY($1)",
                self.mints)
        await self.pool.close()

    async def _seed_queue(self, label, *, state="awaiting_evidence",
                          score=10, unique=0, unique_as_of=None,
                          hot_since_at=None):
        mint = _mint(label)
        self.mints.append(mint)
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,
                    missing_evidence,readiness_evidence,unique_buyers_5m,
                    unique_buyers_as_of,hot_since_at)
                   VALUES($1,$2,$3,$4,'[]'::jsonb,'{}'::jsonb,$5,$6,$7)
                   ON CONFLICT(mint) DO UPDATE SET
                     candidate_state=EXCLUDED.candidate_state,
                     unique_buyers_5m=EXCLUDED.unique_buyers_5m,
                     unique_buyers_as_of=EXCLUDED.unique_buyers_as_of,
                     hot_since_at=EXCLUDED.hot_since_at""",
                mint, now, state, score, unique, unique_as_of, hot_since_at,
            )
        return mint

    async def _seed_poll(self, mint, *, seconds_ago):
        polled_at = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_market_poll_state
                   (token_mint,last_polled_at,last_status)
                   VALUES($1,$2,'ok')
                   ON CONFLICT(token_mint) DO UPDATE SET
                     last_polled_at=EXCLUDED.last_polled_at,
                     last_status='ok'""",
                mint, polled_at,
            )

    async def _seed_snapshot(self, mint, *, buys_m5, liquidity_usd=100):
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,liquidity_usd,
                    buys_m5,observed_at,raw_payload)
                   VALUES($1,$2,TRUE,$3,$4,$5,'{}'::jsonb)""",
                mint, _mint("pair" + mint[:8]), liquidity_usd, buys_m5, now,
            )

    async def test_hot_lease_mint_due_at_lane_refresh_not_rotation(self):
        now = datetime.now(timezone.utc)
        # Hot lease live, unique still 0, last polled 20 s ago: due
        # only if the mint rides the 15 s near-gate lane.
        hot_due = await self._seed_queue(
            "b53hotdue", unique=0, hot_since_at=now - timedelta(minutes=1))
        await self._seed_poll(hot_due, seconds_ago=20)
        # Same hot mint polled 10 s ago: not due at 15 s yet.
        hot_not_yet = await self._seed_queue(
            "b53hotwait", unique=0, hot_since_at=now - timedelta(minutes=1))
        await self._seed_poll(hot_not_yet, seconds_ago=10)
        # No lease, no demand arm, polled 20 s ago: rotation due is
        # 30 s, so it must not be claimed.
        rotation = await self._seed_queue("b53rotctl", unique=0)
        await self._seed_poll(rotation, seconds_ago=20)

        claimed = await claim_tokens(self.pool)
        self.assertIn(hot_due, claimed)
        self.assertNotIn(hot_not_yet, claimed)
        self.assertNotIn(rotation, claimed)

    async def test_expired_hot_lease_falls_back_to_rotation(self):
        now = datetime.now(timezone.utc)
        # Lease inside the 10-minute window, polled 20 s ago: lane due.
        inside = await self._seed_queue(
            "b53hotin", unique=0, hot_since_at=now - timedelta(minutes=9))
        await self._seed_poll(inside, seconds_ago=20)
        # Lease expired 11 minutes ago, polled 20 s ago: rotation
        # (30 s) has not made it due; a boundless hot arm would
        # wrongly claim it at the 15 s lane due.
        expired = await self._seed_queue(
            "b53hotout", unique=0, hot_since_at=now - timedelta(minutes=11))
        await self._seed_poll(expired, seconds_ago=20)

        claimed = await claim_tokens(self.pool)
        self.assertIn(inside, claimed)
        self.assertNotIn(expired, claimed)

    async def test_near_gate_lane_cap_twelve_with_thirteen_hot(self):
        now = datetime.now(timezone.utc)
        hot = []
        for i in range(13):
            hot.append(await self._seed_queue(
                f"b53cap{i:02d}", unique=0,
                hot_since_at=now - timedelta(minutes=1)))
        claimed = await claim_tokens(self.pool)
        claimed_hot = [m for m in claimed if m in hot]
        self.assertEqual(len(claimed_hot), 12)

    async def test_existing_arms_unchanged(self):
        now = datetime.now(timezone.utc)
        # Fresh unique>=12 arm (batch 32), polled 20 s ago: lane due.
        unique_arm = await self._seed_queue(
            "b53uqarm", unique=12, unique_as_of=now)
        await self._seed_poll(unique_arm, seconds_ago=20)
        # Stale unique count does not qualify, and 20 s is not
        # rotation-due either: not claimed.
        unique_stale = await self._seed_queue(
            "b53uqstale", unique=12,
            unique_as_of=now - timedelta(seconds=120))
        await self._seed_poll(unique_stale, seconds_ago=20)
        # buys_m5>=120 activity arm (batch 43), polled 20 s ago.
        buys_arm = await self._seed_queue("b53buyarm", unique=0)
        await self._seed_snapshot(buys_arm, buys_m5=130)
        await self._seed_poll(buys_arm, seconds_ago=20)
        # Lane 0: awaiting_engine_input is due after ~2 s.
        engine = await self._seed_queue(
            "b53engine", state="awaiting_engine_input", score=90)
        await self._seed_poll(engine, seconds_ago=3)
        # Rotation still works at its own 30 s cadence.
        rotation_due = await self._seed_queue("b53rotdue", unique=0)
        await self._seed_poll(rotation_due, seconds_ago=31)

        claimed = await claim_tokens(self.pool)
        self.assertIn(unique_arm, claimed)
        self.assertNotIn(unique_stale, claimed)
        self.assertIn(buys_arm, claimed)
        self.assertIn(engine, claimed)
        self.assertIn(rotation_due, claimed)

    async def test_batch_limit_thirty(self):
        for i in range(35):
            await self._seed_queue(f"b53bulk{i:02d}", unique=0)
        claimed = await claim_tokens(self.pool)
        self.assertEqual(len(claimed), 30)


if __name__ == "__main__":
    unittest.main()
