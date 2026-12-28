"""Fast lane integration: CLAIM_TOKENS_SQL lane behaviour.

Executes the real claim against PostgreSQL with seeded queue and
poll-state rows:

- a distance-3 ``awaiting_evidence`` mint (proximity arm) is due
  at the 15 s lane refresh, not the 30 s rotation refresh;
- the dispersion arm (distance 4, dated pieces, stale snapshot
  piece, wide spread) and the activity arm (distance 4,
  buys_m5>=60) also ride the lane; distance 4 with no signal and
  distance 5 do not;
- the evaluation-recency TTL ejects a promoted mint whose queue
  row stopped being refreshed;
- the fast lane cap (6) holds, and the anti-starvation floor
  holds: when the hot lane floods the batch, the fast lane yields
  so rotation keeps its guaranteed minimum;
- with no fast candidates, rotation still fills the whole batch
  (unused fast quota returns in the same claim).

Runs only with an explicit integration database (CI PostgreSQL
job); see collector.test_database_guard.
"""
import json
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


def _missing(count: int) -> str:
    pieces = [
        "fresh_market_snapshot", "dual_provider_reconciled_flow",
        "minimum_unique_buyers", "one_minute_candle_history",
        "complete_launch_metadata", "fresh_onchain_wallet_graph",
        "fresh_exit_quote_depth_and_impact",
    ]
    return json.dumps(pieces[:count])


def _dispersion(snapshot_ms=300_000, spread_ms=300_000, pieces=3) -> str:
    return json.dumps({
        "evidence_dispersion": {
            "pieces_dated": pieces,
            "piece_ages_ms": {"market_snapshot": snapshot_ms},
            "spread_ms": spread_ms,
            "min_age_ms": 0,
            "max_age_ms": spread_ms,
        },
    })


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class FastLaneClaimIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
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
                          missing=7, readiness="{}", updated_ago_seconds=0):
        mint = _mint(label)
        self.mints.append(mint)
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,
                    missing_evidence,readiness_evidence,unique_buyers_5m,
                    updated_at)
                   VALUES($1,$2,$3,10,$4::jsonb,$5::jsonb,0,$6)
                   ON CONFLICT(mint) DO UPDATE SET
                     candidate_state=EXCLUDED.candidate_state,
                     missing_evidence=EXCLUDED.missing_evidence,
                     readiness_evidence=EXCLUDED.readiness_evidence,
                     updated_at=EXCLUDED.updated_at""",
                mint, now, state, _missing(missing) if isinstance(missing, int) else missing,
                readiness, now - timedelta(seconds=updated_ago_seconds),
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

    async def test_proximity_arm_due_at_lane_refresh(self):
        # Distance 3, polled 20 s ago: due only via the 15 s lane.
        near = await self._seed_queue("flprox", missing=3)
        await self._seed_poll(near, seconds_ago=20)
        # Same distance, polled 10 s ago: not due at 15 s yet.
        waiting = await self._seed_queue("flwait", missing=3)
        await self._seed_poll(waiting, seconds_ago=10)
        # Distance 5 with no signal, polled 20 s ago: rotation due
        # is 30 s, so it must not be claimed.
        far = await self._seed_queue("flfar", missing=5)
        await self._seed_poll(far, seconds_ago=20)

        claimed = await claim_tokens(self.pool)
        self.assertIn(near, claimed)
        self.assertNotIn(waiting, claimed)
        self.assertNotIn(far, claimed)

    async def test_dispersion_and_activity_arms(self):
        disp = await self._seed_queue(
            "fldisp", missing=4, readiness=_dispersion())
        await self._seed_poll(disp, seconds_ago=20)
        # Aligned pieces (small spread): no promotion.
        aligned = await self._seed_queue(
            "flalign", missing=4,
            readiness=_dispersion(snapshot_ms=30_000, spread_ms=30_000))
        await self._seed_poll(aligned, seconds_ago=20)
        # Activity arm: distance 4, snapshot-proven buys_m5>=60.
        active = await self._seed_queue("flact", missing=4)
        await self._seed_snapshot(active, buys_m5=80)
        await self._seed_poll(active, seconds_ago=20)
        # Distance 4, no signal at all: stays on rotation.
        plain = await self._seed_queue("flplain", missing=4)
        await self._seed_poll(plain, seconds_ago=20)

        claimed = await claim_tokens(self.pool)
        self.assertIn(disp, claimed)
        self.assertNotIn(aligned, claimed)
        self.assertIn(active, claimed)
        self.assertNotIn(plain, claimed)

    async def test_recency_ttl_ejects_stale_promotion(self):
        # Distance 2 but the queue row stopped being refreshed
        # 20 minutes ago: the promotion expired with its signals.
        stale = await self._seed_queue(
            "flttl", missing=2, updated_ago_seconds=20 * 60)
        await self._seed_poll(stale, seconds_ago=20)
        claimed = await claim_tokens(self.pool)
        self.assertNotIn(stale, claimed)

    async def test_fast_lane_cap_six(self):
        fast = []
        for i in range(9):
            fast.append(await self._seed_queue(f"flcap{i}", missing=3))
        claimed = await claim_tokens(self.pool)
        self.assertEqual(len([m for m in claimed if m in fast]), 6)

    async def test_rotation_floor_under_hot_flood(self):
        # 20 lane-0 mints due (2 s) + 10 fast + 10 rotation due:
        # without the floor the fast lane would take 6 and leave
        # rotation 4; the floor caps fast at 4 so rotation keeps 6.
        hot = []
        for i in range(20):
            hot.append(await self._seed_queue(
                f"flhot{i:02d}", state="awaiting_engine_input", missing=0))
        fast = []
        for i in range(10):
            fast.append(await self._seed_queue(f"flfst{i:02d}", missing=3))
            await self._seed_poll(fast[-1], seconds_ago=20)
        rotation = []
        for i in range(10):
            rotation.append(await self._seed_queue(f"flrot{i:02d}", missing=7))
            await self._seed_poll(rotation[-1], seconds_ago=60)

        claimed = await claim_tokens(self.pool)
        self.assertEqual(len(claimed), 30)
        self.assertEqual(len([m for m in claimed if m in hot]), 20)
        self.assertEqual(len([m for m in claimed if m in fast]), 4)
        self.assertEqual(len([m for m in claimed if m in rotation]), 6)

    async def test_unused_fast_quota_returns_to_rotation(self):
        rotation = []
        for i in range(35):
            rotation.append(await self._seed_queue(f"flret{i:02d}", missing=7))
        claimed = await claim_tokens(self.pool)
        self.assertEqual(len(claimed), 30)
        self.assertTrue(all(m in rotation for m in claimed))


if __name__ == "__main__":
    unittest.main()
