import json
import os
import unittest
from uuid import uuid4

import asyncpg

from collector import migrate
from collector.local_execution_journal import (
    LocalExecutionJournalConflict, abandon_prebroadcast_execution, append_event,
    load_recoverable_executions, reserve_execution, transition_execution,
)

DATABASE_URL = os.getenv("DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LocalExecutionJournalIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
        self.execution_id = uuid4()
        self.request = {
            "execution_id": str(self.execution_id),
            "idempotency_key": f"paper-local-{uuid4()}",
            "cluster": "localnet", "payer": "P" * 44, "mint": "M" * 44,
            "quote_mint": "Q" * 44, "leg": "buy",
            "input_amount_raw": "1000000", "minimum_output_raw": "900000",
            "unsigned_transaction_sha256": "a" * 64,
            "request_evidence": {"decision_digest": "b" * 64, "origin": "localnet"},
        }

    async def asyncTearDown(self):
        await self.pool.close()

    async def test_reservation_is_idempotent_and_intent_bound(self):
        async with self.pool.acquire() as conn:
            first = await reserve_execution(conn, self.request)
            second = await reserve_execution(conn, self.request)
            self.assertEqual(first["status"], "planned")
            self.assertEqual(second["execution_id"], str(self.execution_id))
            conflict = {**self.request, "minimum_output_raw": "800000"}
            with self.assertRaises(LocalExecutionJournalConflict):
                await reserve_execution(conn, conflict)

    async def test_events_are_deduplicated_and_append_only(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            payload = {"unsigned_transaction_sha256": "a" * 64}
            await append_event(conn, self.execution_id, "execution_reserved", "localnet", payload)
            await append_event(conn, self.execution_id, "execution_reserved", "localnet", payload)
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_local_execution_events WHERE execution_id=$1",
                self.execution_id,
            )
            self.assertEqual(count, 1)
            with self.assertRaises(asyncpg.PostgresError):
                await conn.execute(
                    "UPDATE paper_local_execution_events SET payload='{}'::jsonb WHERE execution_id=$1",
                    self.execution_id,
                )

    async def test_finalized_roundtrip_lifecycle_survives_reload_and_is_recoverable(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            await transition_execution(conn, self.execution_id, "planned", "signed",
                signature=f"local-signature-{self.execution_id}", signed_hash="c" * 64)
            await transition_execution(conn, self.execution_id, "signed", "simulated")
            await transition_execution(conn, self.execution_id, "simulated", "broadcast_attempted")
            await transition_execution(conn, self.execution_id, "broadcast_attempted", "broadcast")
            evidence = {"slot": 123, "input_amount_raw": 1000000, "output_amount_raw": 950000}
            await transition_execution(conn, self.execution_id, "broadcast", "finalized",
                final_evidence=evidence)
            await transition_execution(conn, self.execution_id, "finalized", "reconciled",
                final_evidence=evidence)
            rows = await conn.fetch(
                "SELECT status,signature,final_evidence FROM paper_local_executions WHERE execution_id=$1",
                self.execution_id,
            )
            self.assertEqual(rows[0]["status"], "reconciled")
            self.assertEqual(rows[0]["signature"], f"local-signature-{self.execution_id}")
            stored_evidence = rows[0]["final_evidence"]
            if isinstance(stored_evidence, str):
                stored_evidence = json.loads(stored_evidence)
            self.assertEqual(stored_evidence, evidence)
            recoverable = await load_recoverable_executions(conn)
            self.assertFalse(any(str(row["execution_id"]) == str(self.execution_id) for row in recoverable))

    async def test_ambiguous_broadcast_is_recoverable_but_never_rebroadcastable(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            await transition_execution(conn, self.execution_id, "planned", "signed",
                signature=f"local-signature-{self.execution_id}", signed_hash="c" * 64)
            await transition_execution(conn, self.execution_id, "signed", "simulated")
            await transition_execution(conn, self.execution_id, "simulated", "broadcast_attempted")
            rows = await load_recoverable_executions(conn)
            rows = [row for row in rows if str(row["execution_id"]) == str(self.execution_id)]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], "broadcast_attempted")
            with self.assertRaises(ValueError):
                await transition_execution(conn, self.execution_id, "broadcast_attempted", "broadcast_attempted")
            with self.assertRaises(ValueError):
                await transition_execution(conn, self.execution_id, "unknown", "broadcast")

    async def test_prebroadcast_state_is_recoverable_without_rpc(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            rows = await load_recoverable_executions(conn)
            rows = [row for row in rows if str(row["execution_id"]) == str(self.execution_id)]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], "planned")
            self.assertEqual(rows[0]["recovery_action"], "safe_to_abandon_without_rpc")

    async def test_prebroadcast_attempt_can_be_abandoned_but_broadcast_attempt_cannot(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            status = await abandon_prebroadcast_execution(conn, self.execution_id, "planned")
            self.assertEqual(status, "failed")
            with self.assertRaisesRegex(ValueError, "prebroadcast_state_required"):
                await abandon_prebroadcast_execution(conn, self.execution_id, "broadcast_attempted")


if __name__ == "__main__":
    unittest.main()
