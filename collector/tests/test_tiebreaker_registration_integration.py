import asyncio
import os
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.paper_account_unpause import _provider_quorum_healthy
from collector.provider_pair import provider_pair_healthy
from collector.worker import register_tiebreaker_provider


DATABASE_URL = integration_database_url()

PROVIDER_A = "tiebreak-test-a"
PROVIDER_B = "tiebreak-test-b"
TIEBREAKER = "tiebreak-test-c"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class TiebreakerRegistrationIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=2)
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            # Other integration tests leave their own enabled feeds behind,
            # so disable everything else first and bring up this test's own pair.
            await conn.execute("UPDATE collector_feeds SET enabled=FALSE")
            for provider_id in (PROVIDER_A, PROVIDER_B):
                await conn.execute(
                    """INSERT INTO collector_feeds
                         (provider_id,endpoint_label,enabled,connected,
                          integrity_blocked,last_heartbeat_at,last_slot)
                       VALUES($1,'tiebreaker-test',TRUE,TRUE,FALSE,$2,1000)
                       ON CONFLICT(provider_id) DO UPDATE SET
                         enabled=TRUE,connected=TRUE,integrity_blocked=FALSE,
                         last_heartbeat_at=EXCLUDED.last_heartbeat_at,
                         last_slot=EXCLUDED.last_slot""",
                    provider_id, now,
                )

    async def asyncTearDown(self):
        # Do not leave enabled rows behind: other integration tests in the
        # same database derive their own pair from the enabled feeds.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_feeds SET enabled=FALSE
                   WHERE provider_id=ANY($1::text[])""",
                [PROVIDER_A, PROVIDER_B, TIEBREAKER],
            )
        await self.pool.close()

    async def test_tiebreaker_row_does_not_break_the_pair_quorum(self):
        await register_tiebreaker_provider(self.pool, TIEBREAKER)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT provider_id,endpoint_label,enabled
                   FROM collector_feeds WHERE provider_id=$1""",
                TIEBREAKER,
            )
            self.assertEqual(row["endpoint_label"], "alchemy-tiebreaker")
            self.assertTrue(row["enabled"])
            # No checkpoint row: C has no live subscription and no heartbeat.
            checkpoint = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_provider_checkpoints
                   WHERE provider_id=$1""",
                TIEBREAKER,
            )
            self.assertEqual(checkpoint, 0)
            feeds = await conn.fetch(
                """SELECT provider_id,connected,integrity_blocked,last_heartbeat_at,last_slot
                   FROM collector_feeds
                   WHERE enabled=TRUE AND provider_id=ANY($1::text[])
                   ORDER BY provider_id""",
                [PROVIDER_A, PROVIDER_B],
            )
            self.assertEqual(len(feeds), 2)
            self.assertTrue(provider_pair_healthy(
                [dict(feed) for feed in feeds], (PROVIDER_A, PROVIDER_B),
                now=datetime.now(timezone.utc), max_age_seconds=30,
            ))

    async def test_unpause_preflight_ignores_the_tiebreaker_row(self):
        await register_tiebreaker_provider(self.pool, TIEBREAKER)
        async with self.pool.acquire() as conn:
            # Three enabled rows exist now (pair + tiebreaker); the
            # preflight must query only the explicitly configured A/B pair.
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": PROVIDER_A,
                "SOLANA_PROVIDER_B_ID": PROVIDER_B,
            }):
                self.assertTrue(await _provider_quorum_healthy(conn))

    async def test_register_tiebreaker_is_idempotent(self):
        await register_tiebreaker_provider(self.pool, TIEBREAKER)
        await register_tiebreaker_provider(self.pool, TIEBREAKER)
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_feeds WHERE provider_id=$1",
                TIEBREAKER,
            )
            self.assertEqual(count, 1)


if __name__ == "__main__":
    unittest.main()
