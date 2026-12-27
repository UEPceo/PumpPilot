import hashlib
import json
import time
import os
import unittest
from uuid import uuid4

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.localnet_paper_worker import _claim_one, _expire_stale
from collector.local_execution_journal import (
    LocalExecutionJournalConflict, abandon_prebroadcast_execution, append_event,
    load_recoverable_executions, reserve_execution, transition_execution,
)

DATABASE_URL = integration_database_url()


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

    async def test_localnet_worker_claims_only_latest_fresh_intents_without_paper_decisions(self):
        async with self.pool.acquire() as conn:
            account_id = await conn.fetchval(
                """INSERT INTO paper_accounts(account_mode,label)
                   VALUES('research','localnet-intent-worker-integration-test')
                   RETURNING account_id"""
            )

            async def add_observation(mint, action, research_mode, age_seconds):
                observation_id = f"integration-{uuid4()}"
                observed_at_ms = int((time.time() - age_seconds) * 1000)
                pool_address = "P" * 44
                quote_input_raw = 100_000_000
                quote = {
                    "quote_input_raw": quote_input_raw,
                    "costs_complete": True,
                    "buy_base_gross_raw": 200_000_000,
                    "buy_transfer_fee_raw": 0,
                    "base_received_raw": 200_000_000,
                    "sell_transfer_fee_raw": 0,
                    "sell_quote_net_raw": 80_000_000,
                }
                evidence = {
                    "pumpfun_pumpswap_quote": {
                        "source": "pumpfun_pumpswap_dual_rpc",
                        "pool_address": pool_address,
                        "slot": 456,
                        "quote_input_raw": str(quote_input_raw),
                        "quote": quote,
                        "fee_provenance": {
                            "base_mint_owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                            "provider_a_slot": 456,
                            "provider_b_slot": 456,
                        },
                        "observed_at_ms": observed_at_ms,
                    }
                }
                await conn.execute(
                    """INSERT INTO paper_strategy_observations
                       (observation_id,account_id,mint,action,score,research_mode,
                        stages_passed,stages_total,reasons,evidence,engine_version,observed_at_ms,created_at)
                       VALUES($1,$2,$3,$4,80,$5,7,7,'[]'::jsonb,$6::jsonb,
                              'integration-test',$7,now()-($8::int * interval '1 second'))""",
                    observation_id, account_id, mint, action, research_mode,
                    json.dumps(evidence), observed_at_ms, age_seconds,
                )
                envelope = json.dumps({
                    "schema_version": 1, "mint": mint,
                    "generated_at_ms": observed_at_ms, "parts": {}, "provenance": [],
                }, separators=(",", ":"))
                digest = hashlib.sha256(envelope.encode()).hexdigest()
                route_fingerprint = hashlib.sha256(
                    f"{mint}|pumpswap|{pool_address}|456|{observed_at_ms}|{quote_input_raw}|200000000|200000000|80000000".encode()
                ).hexdigest()
                return {
                    "observation_id": observation_id, "mint": mint, "pool": pool_address,
                    "observed_at_ms": observed_at_ms, "quote_input_raw": quote_input_raw,
                    "envelope": envelope, "digest": digest,
                    "route_fingerprint": route_fingerprint,
                }

            revoked_mint = "LocalnetRevokedMint1111111111111111111111111"
            ready_mint = "LocalnetReadyMint111111111111111111111111111"
            revoked_entry = await add_observation(
                revoked_mint, "EnterPaperResearch", True, 10,
            )
            await add_observation(revoked_mint, "Watch", False, 1)
            ready = await add_observation(
                ready_mint, "EnterPaperResearch", True, 0,
            )

            for candidate in (revoked_entry, ready):
                await conn.execute(
                    """INSERT INTO paper_localnet_candidate_intents
                       (account_id,observation_id,mint,idempotency_key,strategy_action,
                        strategy_input_digest,strategy_input_envelope,route_venue,pool_address,
                        route_slot,route_observed_at_ms,quote_input_raw,buy_token_amount_raw,
                        minimum_buy_token_raw,minimum_sell_quote_raw,quote_age_ms,
                        route_fingerprint_sha256)
                       VALUES($1,$2,$3,$4,'EnterPaperResearch',$5,$6,'pumpswap',$7,456,
                              $8,$9,200000000,200000000,80000000,0,$10)""",
                    account_id, candidate["observation_id"], candidate["mint"],
                    f"intent-{uuid4()}", candidate["digest"], candidate["envelope"],
                    candidate["pool"], candidate["observed_at_ms"],
                    candidate["quote_input_raw"], candidate["route_fingerprint"],
                )

        try:
            expired = await _expire_stale(self.pool, account_id)
            self.assertEqual(expired, 1)
            claimed = await _claim_one(self.pool, account_id)
            self.assertIsNotNone(claimed)
            self.assertEqual(claimed["observation_id"], ready["observation_id"])
            self.assertEqual(claimed["mint"], ready_mint)
            self.assertEqual(claimed["pool_address"], ready["pool"])
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(
                    """SELECT mint,status,attempt_count FROM paper_localnet_candidate_intents
                       WHERE account_id=$1 ORDER BY mint""",
                    account_id,
                )
                decisions = await conn.fetchval(
                    "SELECT count(*) FROM paper_decisions WHERE account_id=$1", account_id,
                )
            by_mint = {row["mint"]: row for row in rows}
            self.assertEqual(by_mint[revoked_mint]["status"], "expired")
            self.assertEqual(by_mint[ready_mint]["status"], "claimed")
            self.assertEqual(by_mint[ready_mint]["attempt_count"], 1)
            self.assertEqual(decisions, 0)
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM paper_localnet_candidate_intents WHERE account_id=$1", account_id,
                )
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

    async def test_stateful_round_trip_event_is_durable_and_idempotent(self):
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, self.request)
            payload = {
                "stateful_execution": True,
                "stateful_execution_mode": "sequential_fork",
                "stateful_cluster": "localnet",
                "stateful_session_id": "c" * 64,
                "stateful_context_sha256": "d" * 64,
                "stateful_trace_sha256": "e" * 64,
                "state_transition_count": 2,
                "state_continuity_verified": True,
                "stateful_trace": {"transitions": [{"index": 0}, {"index": 1}]},
            }
            await append_event(
                conn, self.execution_id, "stateful_round_trip_reconciled",
                "localnet", payload, signature=f"local-signature-{self.execution_id}", slot=123,
            )
            await append_event(
                conn, self.execution_id, "stateful_round_trip_reconciled",
                "localnet", payload, signature=f"local-signature-{self.execution_id}", slot=123,
            )
            row = await conn.fetchrow(
                """SELECT event_type,payload FROM paper_local_execution_events
                   WHERE execution_id=$1 AND event_type='stateful_round_trip_reconciled'""",
                self.execution_id,
            )
            self.assertIsNotNone(row)
            self.assertEqual(row["event_type"], "stateful_round_trip_reconciled")
            stored = row["payload"]
            if isinstance(stored, str):
                stored = json.loads(stored)
            self.assertEqual(stored, payload)
            count = await conn.fetchval(
                """SELECT COUNT(*) FROM paper_local_execution_events
                   WHERE execution_id=$1 AND event_type='stateful_round_trip_reconciled'""",
                self.execution_id,
            )
            self.assertEqual(count, 1)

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
