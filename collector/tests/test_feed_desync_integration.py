"""Feed desync episode cycle integration tests (migration 170).

Against PostgreSQL with synthetic collector_feeds rows (no network):
a healthy pair writes nothing; a lagging subscription stream opens
an episode naming the laggard and the shadow leader; further cycles
update it in place; recovery closes it. shadow_authorizes stays
FALSE throughout -- the table is a record, never a decision input.
"""
import os
import unittest
from datetime import datetime, timedelta, timezone

import asyncpg

from collector import migrate
from collector.feed_desync import feed_desync_cycle
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()

A = "desync-test-a"
B = "desync-test-b"
PAIR = (A, B)
T0 = datetime(2026, 12, 28, 21, 0, 0, tzinfo=timezone.utc)


@unittest.skipUnless(DATABASE_URL, "integration database not configured")
class FeedDesyncIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1,
                                              max_size=2)
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM provider_desync_episodes")
            await conn.execute(
                "DELETE FROM collector_feeds WHERE provider_id = ANY($1)",
                list(PAIR))
            for provider_id in PAIR:
                await conn.execute(
                    """INSERT INTO collector_feeds
                         (provider_id, endpoint_label, enabled, connected,
                          integrity_blocked, last_heartbeat_at, last_slot)
                       VALUES ($1, 'test', TRUE, TRUE, FALSE, $2, $3)""",
                    provider_id, T0, 1_000)

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM provider_desync_episodes")
            await conn.execute(
                "DELETE FROM collector_feeds WHERE provider_id = ANY($1)",
                list(PAIR))
        await self.pool.close()

    async def _set_feed(self, conn, provider_id, slot, *, at):
        await conn.execute(
            """UPDATE collector_feeds
                  SET last_slot = $2, last_heartbeat_at = $3
                WHERE provider_id = $1""",
            provider_id, slot, at)

    async def test_episode_opens_updates_and_closes(self):
        async with self.pool.acquire() as conn:
            # Healthy pair: no writes, no episode.
            action = await feed_desync_cycle(conn, PAIR, now=T0)
            self.assertEqual(action, "none")
            count = await conn.fetchval(
                "SELECT count(*) FROM provider_desync_episodes")
            self.assertEqual(count, 0)

            # B's stream falls 5.000 slots behind with a fresh
            # heartbeat (the 2026-12-28 failure shape).
            t1 = T0 + timedelta(seconds=60)
            await self._set_feed(conn, A, 6_200, at=t1)
            await self._set_feed(conn, B, 1_200, at=t1)
            action = await feed_desync_cycle(conn, PAIR, now=t1)
            self.assertEqual(action, "open")
            row = await conn.fetchrow(
                "SELECT * FROM provider_desync_episodes")
            self.assertEqual(row["cause"], "slot_dispersion")
            self.assertEqual(row["lagging_provider_id"], B)
            self.assertEqual(row["shadow_provider_id"], A)
            self.assertFalse(row["shadow_authorizes"])
            self.assertEqual(row["samples"], 1)
            self.assertEqual(row["shadow_ready_samples"], 1)
            self.assertEqual(row["max_slot_dispersion"], 5_000)
            self.assertIsNone(row["ended_at"])

            # Still lagging a minute later: same episode, updated.
            t2 = t1 + timedelta(seconds=60)
            await self._set_feed(conn, A, 6_500, at=t2)
            await self._set_feed(conn, B, 1_300, at=t2)
            action = await feed_desync_cycle(conn, PAIR, now=t2)
            self.assertEqual(action, "update")
            row = await conn.fetchrow(
                "SELECT * FROM provider_desync_episodes")
            self.assertEqual(row["samples"], 2)
            self.assertEqual(row["max_slot_dispersion"], 5_200)

            # Recovery: the episode closes with its full duration.
            t3 = t2 + timedelta(seconds=60)
            await self._set_feed(conn, A, 6_800, at=t3)
            await self._set_feed(conn, B, 6_790, at=t3)
            action = await feed_desync_cycle(conn, PAIR, now=t3)
            self.assertEqual(action, "close")
            row = await conn.fetchrow(
                "SELECT * FROM provider_desync_episodes")
            self.assertEqual(row["ended_at"], t3)
            self.assertEqual(row["samples"], 2)
            count = await conn.fetchval(
                "SELECT count(*) FROM provider_desync_episodes")
            self.assertEqual(count, 1)


if __name__ == "__main__":
    unittest.main()
