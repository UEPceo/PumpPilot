import json
import os
import unittest
from uuid import uuid4

import asyncpg

from collector import migrate
from collector.localnet_paper_worker import _enqueue_latest_authorized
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

    async def test_localnet_worker_queues_only_latest_fresh_entry_decisions(self):
        async with self.pool.acquire() as conn:
            account_id = await conn.fetchval(
                """INSERT INTO paper_accounts(account_mode,label)
                   VALUES('research','localnet-worker-integration-test')
                   RETURNING account_id"""
            )

            async def add_decision(mint, action, research_mode, age_sql):
                observation_id = f"integration-{uuid4()}"
                await conn.execute(
                    f"""INSERT INTO paper_strategy_observations
                           (observation_id,account_id,mint,action,score,research_mode,
                            stages_passed,stages_total,reasons,evidence,engine_version,observed_at_ms,created_at)
                         VALUES($1,$2,$3,$4,80,$5,7,7,'[]'::jsonb,'{{}}'::jsonb,
                                'integration-test',
                                (extract(epoch from now()-{age_sql})*1000)::bigint,
                                now()-{age_sql})""",
                    observation_id, account_id, mint, action, research_mode,
                )
                evidence = {
                    "candidate_observation_id": observation_id,
                    "strategy_route": {"venue": "pumpswap", "verified": True},
                    "execution_route": {"venue": "pumpswap", "verified": True},
                }
                return await conn.fetchval(
                    f"""INSERT INTO paper_decisions
                           (account_id,mint,action,score,research_mode,stages_passed,
                            stages_total,reasons,evidence,engine_version,observed_at,created_at)
                         VALUES($1,$2,$3,80,$4,7,7,'[]'::jsonb,$5::jsonb,
                                'integration-test',now()-{age_sql},now()-{age_sql})
                         RETURNING decision_id""",
                    account_id, mint, action, research_mode, json.dumps(evidence),
                )

            revoked_mint = "LocalnetRevokedMint1111111111111111111111111"
            ready_mint = "LocalnetReadyMint111111111111111111111111111"
            await add_decision(revoked_mint, "EnterPaperResearch", True, "interval '10 seconds'")
            await add_decision(revoked_mint, "Watch", False, "interval '1 second'")
            ready_decision = await add_decision(
                ready_mint, "EnterPaperResearch", True, "interval '0 seconds'",
            )

        try:
            queued = await _enqueue_latest_authorized(self.pool, account_id)
            self.assertEqual(queued, 1)
            async with self.pool.acquire() as conn:
                jobs = await conn.fetch(
                    """SELECT decision_id,mint,status,round_trip_id
                       FROM paper_localnet_worker_jobs WHERE account_id=$1""",
                    account_id,
                )
            self.assertEqual(len(jobs), 1)
            self.assertEqual(jobs[0]["decision_id"], ready_decision)
            self.assertEqual(jobs[0]["mint"], ready_mint)
            self.assertEqual(jobs[0]["status"], "queued")
            self.assertTrue(jobs[0]["round_trip_id"].startswith("p0-"))
            self.assertEqual(await _enqueue_latest_authorized(self.pool, account_id), 0)
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM paper_localnet_worker_jobs WHERE account_id=$1", account_id,
                )
                # Account creation also provisions a control row through the
                # existing account trigger; remove dependents before the account.
                await conn.execute(
                    "DELETE FROM live_execution_controls WHERE account_id=$1", account_id,
                )
                await conn.execute("DELETE FROM paper_decisions WHERE account_id=$1", account_id)
                await conn.execute("DELETE FROM paper_strategy_observations WHERE account_id=$1", account_id)
                await conn.execute("DELETE FROM paper_accounts WHERE account_id=$1", account_id)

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
