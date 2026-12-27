import os
import unittest
from uuid import uuid4

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.devnet_orca_journal import (
    DevnetOrcaJournalConflict,
    append_execution_event,
    load_execution,
    reserve_execution,
    transition_execution,
)


DATABASE_URL = integration_database_url()


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class DevnetOrcaJournalIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
        self.execution_id = uuid4()
        self.request = {
            "execution_id": str(self.execution_id),
            "idempotency_key": f"devnet-orca-journal-{uuid4()}",
            "cluster": "devnet",
            "wallet": "W" * 44,
            "pool": "P" * 44,
            "input_mint": "I" * 44,
            "output_mint": "O" * 44,
            "input_amount_raw": "1000000",
            "minimum_output_raw": "900000",
            "request_evidence": {"planner": "orca", "signature_verification": False},
        }

    async def asyncTearDown(self):
        await self.pool.close()

    async def test_reservation_is_idempotent_and_payload_bound(self):
        async with self.pool.acquire() as conn:
            first = await reserve_execution(conn, self.request)
            second = await reserve_execution(conn, self.request)
            self.assertEqual(first["status"], "planned")
            self.assertEqual(second["execution_id"], str(self.execution_id))
            conflicting = {**self.request, "execution_id": str(uuid4())}
            with self.assertRaises(DevnetOrcaJournalConflict):
                await reserve_execution(conn, conflicting)

    async def test_events_are_append_only_and_content_addressed(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            payload = {"status": "reserved", "plan_hash": "a" * 64}
            await append_execution_event(
                conn, self.execution_id, "plan_reserved", "local", payload,
            )
            await append_execution_event(
                conn, self.execution_id, "plan_reserved", "local", payload,
            )
            count = await conn.fetchval(
                """SELECT COUNT(*) FROM devnet_orca_execution_events
                   WHERE execution_id=$1 AND event_type='plan_reserved'""",
                self.execution_id,
            )
            self.assertEqual(count, 1)
            with self.assertRaises(asyncpg.PostgresError):
                await conn.execute(
                    "UPDATE devnet_orca_execution_events SET payload='{}'::jsonb WHERE execution_id=$1",
                    self.execution_id,
                )

    async def test_statuses_are_monotonic_and_survive_reload(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            signature = "devnet-signature-test"
            unsigned_hash = "a" * 64
            signed_hash = "b" * 64
            await transition_execution(
                conn, self.execution_id, "planned", "signed",
                signature=signature, unsigned_hash=unsigned_hash, signed_hash=signed_hash,
            )
            await transition_execution(conn, self.execution_id, "signed", "simulated")
            await transition_execution(conn, self.execution_id, "simulated", "broadcast")
            evidence = {"finalized_slot": 123, "network_fee_lamports": 5000}
            await transition_execution(
                conn, self.execution_id, "broadcast", "finalized",
                final_evidence=evidence,
            )
            await transition_execution(
                conn, self.execution_id, "finalized", "reconciled",
                final_evidence=evidence,
            )
            loaded = await load_execution(conn, self.execution_id)
            self.assertEqual(loaded["status"], "reconciled")
            self.assertEqual(loaded["signature"], signature)
            self.assertEqual(loaded["final_evidence"], evidence)
            with self.assertRaises(ValueError):
                await transition_execution(
                    conn, self.execution_id, "reconciled", "broadcast",
                )


if __name__ == "__main__":
    unittest.main()
