import asyncio
import copy
import json
import os
import secrets
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import uuid
from datetime import datetime, timezone

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.api import create_app
from collector.auth import hash_secret, internal_request_signature
from collector.worker import persist_decoded_event
from collector.pumpswap_quotes import persist_pumpswap_quote, quote_pumpswap_round_trip
from collector.global_slot_coverage_store import (
    persist_finalized_range, persist_terminal_decode_outcomes,
    persist_unresolved_range, verify_and_advance_runtime_checkpoint,
    bootstrap_research_epoch, rebuild_research_epoch_mirror_snapshot,
)
from collector.global_slot_coverage import PROVIDER_OPERATOR_BY_ID
from collector.provider_pair import configured_provider_ids
from collector.pumpfun_net_quote import PumpFeeRates


DATABASE_URL = integration_database_url()
JWT_SECRET = "integration-test-secret-" + ("z" * 40)
WALLET = "11111111111111111111111111111111"
MINT = "22222222222222222222222222222222"
PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
SIGNATURE = "5" * 64


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class ApiIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        await self.seed_graph()
        self.internal_secret = "internal-paper-integration-secret-" + ("p" * 40)
        self.client = TestClient(TestServer(create_app(self.pool, JWT_SECRET, self.internal_secret)))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        await self.pool.close()

    async def test_trade_event_journal_persists_batch_and_cursor_atomically(self):
        runtime_id = "integration-runtime-journal"
        event = {
            "signature": "1" * 64, "event_index": 0, "slot": 12345,
            "transaction_index": 7, "mint": MINT, "user_wallet": WALLET,
            "fee_recipient": WALLET, "is_buy": True, "sol_amount": "100",
            "token_amount": "200", "virtual_sol_reserves": "1000",
            "virtual_token_reserves": "2000", "real_sol_reserves": "900",
            "real_token_reserves": "1900", "fee_basis_points": 95, "fee": "1",
            "creator": WALLET, "creator_fee_basis_points": 30, "creator_fee": "1",
            "block0_fee": "0", "quote_mint": None, "ix_name": "buy",
            "event_timestamp": 1765000000, "provider_count": 2,
        }
        post_path = "/internal/v1/runtime/trade-events/journal"

        async def post_batch(events, cursor):
            payload = json.dumps({
                "runtime_id": runtime_id, "events": events, "cursor": cursor,
            }, separators=(",", ":")).encode()
            timestamp = str(int(datetime.now(timezone.utc).timestamp()))
            nonce = uuid.uuid4().hex
            signature = internal_request_signature(
                self.internal_secret, timestamp, nonce, "POST", post_path, payload,
            )
            return await self.client.post(post_path, data=payload, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            })

        async def signed_get(path, query):
            timestamp = str(int(datetime.now(timezone.utc).timestamp()))
            nonce = uuid.uuid4().hex
            signature = internal_request_signature(
                self.internal_secret, timestamp, nonce, "GET", path, b"",
            )
            return await self.client.get(query, headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            })

        first_cursor = {"slot": 12345, "transaction_index": 7, "event_index": 0}
        response = await post_batch([event], first_cursor)
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["status"], "persisted")
        self.assertEqual(result["event_count"], 1)

        # Exact retry is idempotent.
        response = await post_batch([event], first_cursor)
        self.assertEqual(response.status, 200)

        # A later event for the same mint replaces only the compacted state row.
        latest = dict(event, signature="1" * 63 + "2", slot=12346, transaction_index=1,
                      sol_amount="300", token_amount="600")
        latest_cursor = {"slot": 12346, "transaction_index": 1, "event_index": 0}
        response = await post_batch([latest], latest_cursor)
        self.assertEqual(response.status, 200)

        # A previously committed exact page remains idempotent after the global
        # cursor has advanced beyond it.
        response = await post_batch([event], first_cursor)
        self.assertEqual(response.status, 200)

        journal_path = "/internal/v1/runtime/trade-events/journal"
        journal_query = f"{journal_path}?runtime_id={runtime_id}&limit=10"
        response = await signed_get(journal_path, journal_query)
        self.assertEqual(response.status, 200)
        journal = await response.json()
        self.assertEqual(len(journal["events"]), 2)
        self.assertEqual(journal["ingest_cursor"], latest_cursor)

        state_path = "/internal/v1/runtime/trade-events/mirror-state/read"
        state_payload = json.dumps({
            "runtime_id": runtime_id, "after_mint": None, "limit": 10,
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", state_path, state_payload,
        )
        response = await self.client.post(state_path, data=state_payload, headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 200)
        snapshot = await response.json()
        self.assertEqual(snapshot["state_count"], 1)
        self.assertEqual(len(snapshot["events"]), 1)
        self.assertEqual(snapshot["events"][0]["signature"], latest["signature"])
        self.assertEqual(snapshot["events"][0]["slot"], latest["slot"])
        self.assertEqual(snapshot["ingest_cursor"], latest_cursor)

        # A stale batch cannot introduce a new historical mint behind the cursor.
        stale = dict(event, signature="1" * 63 + "3", mint=WALLET, slot=12344,
                     transaction_index=8, event_index=0)
        response = await post_batch([stale, latest], latest_cursor)
        self.assertEqual(response.status, 409)
        async with self.pool.acquire() as conn:
            journal_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_journal WHERE runtime_id=$1",
                runtime_id,
            )
            state_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                runtime_id,
            )
        self.assertEqual(journal_count, 2)
        self.assertEqual(state_count, 1)

    async def test_trade_event_mirror_checkpoint_invalidation_is_atomic_and_versioned(self):
        runtime_id = "integration-runtime-checkpoint"
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors
                   (runtime_id,last_slot,last_transaction_index,last_event_index,mirror_state_count)
                   VALUES($1,12345,7,0,1) ON CONFLICT(runtime_id) DO NOTHING""",
                runtime_id,
            )
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_mirror_state
                   (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                   VALUES($1,$2,12345,7,0,$3::jsonb)
                   ON CONFLICT(runtime_id,mint) DO UPDATE SET
                     slot=EXCLUDED.slot,transaction_index=EXCLUDED.transaction_index,
                     event_index=EXCLUDED.event_index,event_payload=EXCLUDED.event_payload""",
                runtime_id, MINT, json.dumps({"mint": MINT}),
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET mirror_state_count=1,checkpoint_invalidated=FALSE,
                       safe_prefix_valid=TRUE,safe_prefix_slot=12345,
                       safe_prefix_transaction_index=7,safe_prefix_event_index=0
                   WHERE runtime_id=$1""", runtime_id,
            )
            before_generation = await conn.fetchval(
                "SELECT snapshot_generation FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1",
                runtime_id,
            )

        path = "/internal/v1/runtime/trade-events/mirror-state/invalidate"
        payload = json.dumps({
            "runtime_id": runtime_id, "rollback_slot": 12345, "reason": "fork_rollback",
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", path, payload,
        )
        response = await self.client.post(path, data=payload, headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["status"], "invalidated")
        self.assertEqual(result["removed_snapshot_mints"], 1)
        self.assertFalse(result["safe_prefix_valid"])
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT checkpoint_version,snapshot_generation,checkpoint_invalidated,
                          safe_prefix_valid,invalidation_reason,mirror_state_count
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            remaining = await conn.fetchval(
                "SELECT count(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                runtime_id,
            )
        self.assertEqual(row["checkpoint_version"], 1)
        self.assertGreater(row["snapshot_generation"], before_generation)
        self.assertTrue(row["checkpoint_invalidated"])
        self.assertFalse(row["safe_prefix_valid"])
        self.assertEqual(row["invalidation_reason"], "fork_rollback")
        self.assertEqual(row["mirror_state_count"], 0)
        self.assertEqual(remaining, 0)

    async def test_research_epoch_bootstrap_resets_snapshot_retains_journal_and_is_idempotent(self):
        runtime_id = "integration-runtime-research-epoch"
        anchor_slot = 930000000
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        hosts = ["rpc-a.integration.example", "rpc-b.integration.example"]
        anchor = {
            "status": "enumerated",
            "slot": anchor_slot,
            "blockhash": "research-epoch-anchor-blockhash",
            "previous_blockhash": "research-epoch-parent-blockhash",
            "parent_slot": anchor_slot - 1,
            "provider_ids": list(providers),
            "operator_ids": operators,
            "endpoint_hosts": hosts,
            "provider_finalized_slots": {item: anchor_slot + 10 for item in providers},
            "signature_count": 2,
            "signature_digest": "a" * 64,
            "pump_transactions": [{
                "signature": "5" * 64,
                "transaction_index": 1,
                "program_ids": [PROGRAM],
            }],
        }
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors
                   (runtime_id,last_slot,last_transaction_index,last_event_index,
                    mirror_state_count,checkpoint_invalidated,safe_prefix_valid)
                   VALUES($1,$2,4,0,1,TRUE,FALSE)""",
                runtime_id, anchor_slot - 10,
            )
            old_event = {"mint": MINT, "signature": "4" * 64, "slot": anchor_slot - 9}
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_journal
                   (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                   VALUES($1,$2,4,0,$3,$4::jsonb)""",
                runtime_id, anchor_slot - 9, "4" * 64, json.dumps(old_event),
            )
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_mirror_state
                   (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                   VALUES($1,$2,$3,4,0,$4::jsonb)""",
                runtime_id, MINT, anchor_slot - 9, json.dumps(old_event),
            )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            result = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
            repeated = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
        self.assertTrue(result["bootstrapped"])
        self.assertFalse(result["consumer_authorized"])
        self.assertEqual(result["mint_scope_start_slot"], anchor_slot + 1)
        self.assertEqual(repeated["status"], "research_epoch_already_bootstrapped")
        self.assertTrue(repeated["idempotent"])
        async with self.pool.acquire() as conn:
            cursor = await conn.fetchrow(
                """SELECT last_slot,last_transaction_index,last_event_index,
                          mirror_state_count,safe_prefix_valid,checkpoint_invalidated,
                          active_epoch_id,epoch_anchor_slot,epoch_mint_scope_policy,
                          epoch_consumer_authorized,epoch_status
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            journal_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_journal WHERE runtime_id=$1",
                runtime_id,
            )
            snapshot_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                runtime_id,
            )
            evidence_status = await conn.fetchval(
                """SELECT status FROM collector_global_finalized_slot_evidence
                   WHERE slot=$1 AND blockhash=$2""",
                anchor_slot, anchor["blockhash"],
            )
            epoch_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_epochs WHERE runtime_id=$1",
                runtime_id,
            )
        self.assertEqual(cursor["last_slot"], anchor_slot)
        self.assertEqual((cursor["last_transaction_index"], cursor["last_event_index"]), (0, 0))
        self.assertEqual(cursor["mirror_state_count"], 0)
        self.assertTrue(cursor["safe_prefix_valid"])
        self.assertFalse(cursor["checkpoint_invalidated"])
        self.assertEqual(cursor["epoch_anchor_slot"], anchor_slot)
        self.assertEqual(cursor["epoch_mint_scope_policy"], "post_anchor_verified_launches")
        self.assertFalse(cursor["epoch_consumer_authorized"])
        self.assertEqual(cursor["epoch_status"], "active_research")
        self.assertEqual(journal_count, 1, "append-only legacy journal must be retained")
        self.assertEqual(snapshot_count, 0, "legacy snapshot must be rebuilt as an empty epoch")
        self.assertEqual(evidence_status, "trusted_anchor")
        self.assertEqual(epoch_count, 1)

    async def test_research_epoch_bootstrap_serializes_concurrent_identical_requests(self):
        runtime_id = "integration-runtime-research-epoch-concurrent"
        anchor_slot = 930000050
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "concurrent-research-anchor-blockhash",
            "previous_blockhash": "concurrent-research-parent-blockhash",
            "parent_slot": anchor_slot - 1, "provider_ids": list(providers),
            "operator_ids": operators,
            "endpoint_hosts": ["rpc-a.concurrent.example", "rpc-b.concurrent.example"],
            "provider_finalized_slots": {item: anchor_slot + 5 for item in providers},
            "signature_count": 0, "signature_digest": "d" * 64,
            "pump_transactions": [],
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            first, second = await asyncio.gather(
                bootstrap_research_epoch(self.pool, runtime_id, anchor),
                bootstrap_research_epoch(self.pool, runtime_id, anchor),
                return_exceptions=True,
            )
        errors = [value for value in (first, second) if isinstance(value, BaseException)]
        self.assertEqual(errors, [], f"concurrent bootstrap raised: {errors!r}")
        results = (first, second)
        competing_anchor = dict(
            anchor,
            slot=anchor_slot + 1,
            blockhash="competing-research-anchor-blockhash",
            previous_blockhash=anchor["blockhash"],
            parent_slot=anchor_slot,
            signature_digest="e" * 64,
            provider_finalized_slots={item: anchor_slot + 6 for item in providers},
        )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            competing = await bootstrap_research_epoch(self.pool, runtime_id, competing_anchor)
        self.assertEqual(competing["status"], "active_research_epoch_already_exists")
        self.assertFalse(competing["bootstrapped"])
        self.assertEqual(sum(bool(value.get("bootstrapped")) for value in results), 2)
        self.assertEqual(
            sum(value.get("status") == "research_epoch_bootstrapped" for value in results), 1
        )
        self.assertEqual(
            sum(value.get("status") == "research_epoch_already_bootstrapped" for value in results), 1
        )
        async with self.pool.acquire() as conn:
            epochs = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_epochs WHERE runtime_id=$1",
                runtime_id,
            )
            cursor = await conn.fetchrow(
                """SELECT active_epoch_id,epoch_status,epoch_consumer_authorized,
                          last_slot,safe_prefix_slot
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
        self.assertEqual(epochs, 1)
        self.assertEqual(cursor["epoch_status"], "active_research")
        self.assertFalse(cursor["epoch_consumer_authorized"])
        self.assertEqual(cursor["last_slot"], anchor_slot)
        self.assertEqual(cursor["safe_prefix_slot"], anchor_slot)
        self.assertEqual(
            {value["epoch_id"] for value in results},
            {str(cursor["active_epoch_id"])},
        )

    async def test_research_epoch_rejects_pre_anchor_events_and_hides_unverified_mints(self):
        runtime_id = "integration-runtime-research-epoch-api"
        anchor_slot = 930000200
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "api-research-anchor-blockhash", "previous_blockhash": "api-research-parent",
            "parent_slot": anchor_slot - 1, "provider_ids": list(providers),
            "operator_ids": operators,
            "endpoint_hosts": ["rpc-a.integration.example", "rpc-b.integration.example"],
            "provider_finalized_slots": {item: anchor_slot + 2 for item in providers},
            "signature_count": 0, "signature_digest": "c" * 64, "pump_transactions": [],
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            await bootstrap_research_epoch(self.pool, runtime_id, anchor)

        path = "/internal/v1/runtime/trade-events/journal"
        async def post_event(slot, signature):
            event = {
                "signature": signature, "event_index": 0, "slot": slot,
                "transaction_index": 1, "mint": MINT, "user_wallet": WALLET,
                "fee_recipient": WALLET, "is_buy": True, "sol_amount": "10",
                "token_amount": "20", "virtual_sol_reserves": "100",
                "virtual_token_reserves": "200", "real_sol_reserves": "90",
                "real_token_reserves": "190", "fee_basis_points": 100, "fee": "1",
                "creator": WALLET, "creator_fee_basis_points": 20, "creator_fee": "1",
                "block0_fee": None, "quote_mint": None, "ix_name": "buy",
                "event_timestamp": 1765000000, "provider_count": 2,
            }
            body = json.dumps({
                "runtime_id": runtime_id, "events": [event],
                "cursor": {"slot": slot, "transaction_index": 1, "event_index": 0},
            }, separators=(",", ":")).encode()
            timestamp = str(int(datetime.now(timezone.utc).timestamp()))
            nonce = uuid.uuid4().hex
            signature_header = internal_request_signature(
                self.internal_secret, timestamp, nonce, "POST", path, body,
            )
            return await self.client.post(path, data=body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature_header,
            })

        with patch("collector.api.configured_provider_ids", return_value=providers):
            before = await post_event(anchor_slot, "6" * 64)
            self.assertEqual(before.status, 409)
        # Missing provider quorum must not fall back to the legacy materialized
        # snapshot, while the append-only journal still accepts the event.
        with patch("collector.api.configured_provider_ids", return_value=()):
            after = await post_event(anchor_slot + 3, "7" * 64)
        self.assertEqual(after.status, 200)
        async with self.pool.acquire() as conn:
            journal_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_journal WHERE runtime_id=$1",
                runtime_id,
            )
            state_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state WHERE runtime_id=$1",
                runtime_id,
            )
        self.assertEqual(journal_count, 1)
        self.assertEqual(state_count, 0, "pre-anchor or unverified launch mints never enter the epoch snapshot")

        read_path = "/internal/v1/runtime/trade-events/mirror-state/read"
        read_body = json.dumps({
            "runtime_id": runtime_id, "after_mint": None, "limit": 50,
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        read_signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
        )
        with patch("collector.api.configured_provider_ids", return_value=providers):
            response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        self.assertEqual(response.status, 200)
        snapshot = await response.json()
        self.assertEqual(snapshot["events"], [])
        self.assertEqual(snapshot["state_count"], 0)
        self.assertFalse(snapshot["checkpoint"]["consumer_authorized"])
        self.assertEqual(snapshot["checkpoint"]["epoch"]["status"], "active_research")
        self.assertEqual(snapshot["checkpoint"]["epoch"]["anchor_slot"], anchor_slot)

        # A mint becomes eligible only after its complete post-anchor launch
        # record is tied to a globally finalized block and dual terminal decode.
        create_slot = anchor_slot + 2
        create_signature = "8" * 64
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            for provider_id in providers:
                await conn.execute(
                    """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                       VALUES($1,'research-epoch-scope-test',TRUE)
                       ON CONFLICT(provider_id) DO NOTHING""",
                    provider_id,
                )
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,created_at,program_id,decoder_version,
                    completeness,first_seen_provider)
                   VALUES($1,$2,$3,$4,$5,'research-epoch-test','complete',$6)
                   ON CONFLICT(mint) DO UPDATE SET creator=EXCLUDED.creator,
                     created_slot=EXCLUDED.created_slot,created_at=EXCLUDED.created_at,
                     program_id=EXCLUDED.program_id,completeness='complete'""",
                MINT, WALLET, create_slot, now, PROGRAM, providers[0],
            )
            await conn.execute(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                   VALUES($1,$2,0,$3,'create','created',$4,$5,$6,$7,
                          'research-epoch-test','{}'::jsonb)
                   ON CONFLICT(signature,event_index,program_id) DO UPDATE SET
                     slot=EXCLUDED.slot,relation='created',mint=EXCLUDED.mint""",
                create_signature, create_slot, PROGRAM, WALLET, MINT, providers[0], now,
            )
            await conn.execute(
                """INSERT INTO collector_global_finalized_slot_evidence
                   (slot,blockhash,previous_blockhash,parent_slot,signature_count,
                    signature_digest,pump_transactions,block_provider_ids,block_operator_ids,
                    block_endpoint_hosts,provider_finalized_slots,decode_provider_ids,
                    terminal_outcomes,provider_event_sets,evidence_digest,status)
                   VALUES($1,$2,$3,$4,1,$5,$6::jsonb,$7::text[],$8::text[],$9::text[],
                          $10::jsonb,$7::text[],$11::jsonb,$12::jsonb,$13,'complete')
                   ON CONFLICT(slot,blockhash) DO UPDATE SET status='complete',
                     terminal_outcomes=EXCLUDED.terminal_outcomes,
                     provider_event_sets=EXCLUDED.provider_event_sets""",
                create_slot, "verified-create-blockhash", "verified-create-parent",
                create_slot - 1, "d" * 64,
                json.dumps([{"signature": create_signature, "transaction_index": 0,
                             "program_ids": [PROGRAM]}]),
                list(providers), operators,
                ["rpc-a.integration.example", "rpc-b.integration.example"],
                json.dumps({item: create_slot + 5 for item in providers}),
                json.dumps({create_signature: {item: "decoded" for item in providers}}),
                json.dumps({create_signature: {item: [] for item in providers}}),
                "e" * 64,
            )
        # The trade was journaled before the mint became verifiable. Once
        # launch + finalized dual-provider decode evidence is complete, the
        # read path must rehydrate that historical event from the journal.
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        read_signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
        )
        with patch("collector.api.configured_provider_ids", return_value=providers):
            hydrated_response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        self.assertEqual(hydrated_response.status, 200)
        hydrated_snapshot = await hydrated_response.json()
        self.assertEqual(hydrated_snapshot["state_count"], 1)
        self.assertEqual(len(hydrated_snapshot["events"]), 1)
        self.assertEqual(hydrated_snapshot["events"][0]["slot"], anchor_slot + 3)

        with patch("collector.api.configured_provider_ids", return_value=providers):
            eligible_trade = await post_event(anchor_slot + 4, "9" * 64)
        self.assertEqual(eligible_trade.status, 200)
        with patch("collector.api.configured_provider_ids", return_value=providers):
            timestamp = str(int(datetime.now(timezone.utc).timestamp()))
            nonce = uuid.uuid4().hex
            read_signature = internal_request_signature(
                self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
            )
            response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        self.assertEqual(response.status, 200)
        eligible_snapshot = await response.json()
        self.assertEqual(eligible_snapshot["state_count"], 1)
        self.assertEqual(len(eligible_snapshot["events"]), 1)
        self.assertEqual(eligible_snapshot["events"][0]["mint"], MINT)
        self.assertFalse(eligible_snapshot["checkpoint"]["consumer_authorized"])
        initial_generation = eligible_snapshot["checkpoint"]["snapshot_generation"]
        # The content generation is stable across independent page requests
        # while the eligible snapshot is unchanged.
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        read_signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
        )
        with patch("collector.api.configured_provider_ids", return_value=providers):
            stable_response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        stable_snapshot = await stable_response.json()
        self.assertEqual(stable_response.status, 200)
        self.assertEqual(stable_snapshot["checkpoint"]["snapshot_generation"],
                         initial_generation)

        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE token_launches SET created_slot=$2 WHERE mint=$1",
                MINT, anchor_slot,
            )
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        read_signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
        )
        with patch("collector.api.configured_provider_ids", return_value=providers):
            hidden_response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        hidden_snapshot = await hidden_response.json()
        self.assertEqual(hidden_response.status, 200)
        self.assertEqual(hidden_snapshot["events"], [])
        self.assertEqual(hidden_snapshot["state_count"], 0)
        self.assertNotEqual(hidden_snapshot["checkpoint"]["snapshot_generation"],
                            initial_generation)

        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE token_launches SET created_slot=$2 WHERE mint=$1",
                MINT, create_slot,
            )
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        read_signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", read_path, read_body,
        )
        with patch("collector.api.configured_provider_ids", return_value=providers):
            restored_response = await self.client.post(read_path, data=read_body, headers={
                "Content-Type": "application/json",
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": read_signature,
            })
        restored_snapshot = await restored_response.json()
        self.assertEqual(restored_response.status, 200)
        self.assertEqual(restored_snapshot["state_count"], 1)
        self.assertEqual(len(restored_snapshot["events"]), 1)

    async def test_research_epoch_snapshot_rebuild_recovers_late_journal_event(self):
        runtime_id = "integration-runtime-late-rebuild-" + uuid.uuid4().hex
        anchor_slot = 940000000
        create_slot = anchor_slot + 2
        trade_slot = anchor_slot + 3
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        hosts = ["rpc-a.late-rebuild.example", "rpc-b.late-rebuild.example"]
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "late-rebuild-anchor-" + uuid.uuid4().hex,
            "previous_blockhash": "late-rebuild-parent",
            "parent_slot": anchor_slot - 1, "provider_ids": list(providers),
            "operator_ids": operators, "endpoint_hosts": hosts,
            "provider_finalized_slots": {item: anchor_slot + 10 for item in providers},
            "signature_count": 0, "signature_digest": "a" * 64,
            "pump_transactions": [],
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            bootstrapped = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
        self.assertTrue(bootstrapped["bootstrapped"])
        create_signature = "b" * 64
        trade_signature = "c" * 64
        late_mint = "4" * 43
        event = {
            "signature": trade_signature, "event_index": 0, "slot": trade_slot,
            "transaction_index": 1, "mint": late_mint, "user_wallet": WALLET,
            "fee_recipient": WALLET, "is_buy": True, "sol_amount": "10",
            "token_amount": "20", "virtual_sol_reserves": "100",
            "virtual_token_reserves": "200", "real_sol_reserves": "90",
            "real_token_reserves": "190", "fee_basis_points": 100, "fee": "1",
            "creator": WALLET, "creator_fee_basis_points": 20, "creator_fee": "1",
            "block0_fee": None, "quote_mint": None, "ix_name": "buy",
            "event_timestamp": 1765000000, "provider_count": 2,
        }
        stale_mint = "33333333333333333333333333333333"
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                # This event predates the launch/finalized proof and therefore
                # was not materialized when it entered the append-only journal.
                await conn.execute(
                    """INSERT INTO collector_runtime_trade_event_journal
                       (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                       VALUES($1,$2,1,0,$3,$4::jsonb)""",
                    runtime_id, trade_slot, trade_signature, json.dumps(event),
                )
                await conn.execute(
                    """INSERT INTO token_launches
                       (mint,creator,created_slot,created_at,program_id,decoder_version,
                        completeness,first_seen_provider)
                       VALUES($1,$2,$3,now(),$4,'late-rebuild-test','complete',$5)
                       ON CONFLICT(mint) DO UPDATE SET creator=EXCLUDED.creator,
                         created_slot=EXCLUDED.created_slot,program_id=EXCLUDED.program_id,
                         completeness='complete'""",
                    late_mint, WALLET, create_slot, PROGRAM, providers[0],
                )
                await conn.execute(
                    """INSERT INTO collector_decoded_events
                       (signature,slot,event_index,program_id,instruction_name,relation,
                        actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                       VALUES($1,$2,0,$3,'create','created',$4,$5,$6,now(),
                              'late-rebuild-test','{}'::jsonb)
                       ON CONFLICT(signature,event_index,program_id) DO UPDATE SET
                         slot=EXCLUDED.slot,relation='created',mint=EXCLUDED.mint""",
                    create_signature, create_slot, PROGRAM, WALLET, late_mint, providers[0],
                )
                await conn.execute(
                    """INSERT INTO collector_global_finalized_slot_evidence
                       (slot,blockhash,previous_blockhash,parent_slot,signature_count,
                        signature_digest,pump_transactions,block_provider_ids,block_operator_ids,
                        block_endpoint_hosts,provider_finalized_slots,decode_provider_ids,
                        terminal_outcomes,provider_event_sets,evidence_digest,status)
                       VALUES($1,$2,$3,$4,1,$5,$6::jsonb,$7::text[],$8::text[],$9::text[],
                              $10::jsonb,$7::text[],$11::jsonb,$12::jsonb,$13,'complete')
                       ON CONFLICT(slot,blockhash) DO UPDATE SET
                         status='complete',terminal_outcomes=EXCLUDED.terminal_outcomes,
                         provider_event_sets=EXCLUDED.provider_event_sets""",
                    create_slot, "late-rebuild-create-block", "late-rebuild-parent",
                    create_slot - 1, "d" * 64,
                    json.dumps([{"signature": create_signature, "transaction_index": 0,
                                 "program_ids": [PROGRAM]}]),
                    list(providers), operators, hosts,
                    json.dumps({item: create_slot + 5 for item in providers}),
                    json.dumps({create_signature: {item: "decoded" for item in providers}}),
                    json.dumps({create_signature: {item: [] for item in providers}}),
                    "e" * 64,
                )
                await conn.execute(
                    """INSERT INTO collector_runtime_trade_event_mirror_state
                       (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                       VALUES($1,$2,$3,0,0,$4::jsonb)""",
                    runtime_id, stale_mint, trade_slot - 1,
                    json.dumps({"mint": stale_mint, "slot": trade_slot - 1}),
                )
                await conn.execute(
                    """UPDATE collector_runtime_trade_event_cursors
                       SET mirror_state_count=1 WHERE runtime_id=$1""",
                    runtime_id,
                )
                before_generation = await conn.fetchval(
                    """SELECT snapshot_generation FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                rebuilt = await rebuild_research_epoch_mirror_snapshot(
                    conn, runtime_id, anchor_slot, providers,
                )
                rows = await conn.fetch(
                    """SELECT mint,slot,event_payload
                       FROM collector_runtime_trade_event_mirror_state
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                cursor_count = await conn.fetchval(
                    """SELECT mirror_state_count FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
                after_generation = await conn.fetchval(
                    """SELECT snapshot_generation FROM collector_runtime_trade_event_cursors
                       WHERE runtime_id=$1""",
                    runtime_id,
                )
        self.assertEqual(rebuilt, 1)
        self.assertEqual(cursor_count, 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["mint"], late_mint)
        self.assertEqual(rows[0]["slot"], trade_slot)
        payload = rows[0]["event_payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        self.assertEqual(payload, event)
        self.assertGreater(after_generation, before_generation)

    async def test_research_epoch_bootstrap_rejects_anchor_not_newer_than_journal(self):
        runtime_id = "integration-runtime-research-epoch-old-anchor"
        anchor_slot = 930000100
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "old-anchor-blockhash", "previous_blockhash": "parent",
            "parent_slot": anchor_slot - 1, "provider_ids": list(providers),
            "operator_ids": operators,
            "endpoint_hosts": ["rpc-a.integration.example", "rpc-b.integration.example"],
            "provider_finalized_slots": {item: anchor_slot + 2 for item in providers},
            "signature_count": 0, "signature_digest": "b" * 64,
            "pump_transactions": [],
        }
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors(runtime_id,last_slot)
                   VALUES($1,$2)""",
                runtime_id, anchor_slot,
            )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            result = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
        self.assertEqual(result["status"], "anchor_not_newer_than_existing_history")
        self.assertFalse(result["bootstrapped"])
        async with self.pool.acquire() as conn:
            cursor = await conn.fetchrow(
                """SELECT safe_prefix_valid,checkpoint_invalidated,active_epoch_id
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
        self.assertFalse(cursor["safe_prefix_valid"])
        self.assertTrue(cursor["checkpoint_invalidated"])
        self.assertIsNone(cursor["active_epoch_id"])

    async def test_trade_event_mirror_snapshot_read_exposes_fail_closed_checkpoint(self):
        runtime_id = "integration-runtime-checkpoint-read"
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_cursors(runtime_id)
                   VALUES($1) ON CONFLICT(runtime_id) DO NOTHING""", runtime_id,
            )
        path = "/internal/v1/runtime/trade-events/mirror-state/read"
        payload = json.dumps({
            "runtime_id": runtime_id, "after_mint": None, "limit": 50,
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", path, payload,
        )
        response = await self.client.post(path, data=payload, headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["checkpoint"]["version"], 1)
        self.assertEqual(result["checkpoint"]["snapshot_generation"], 0)
        self.assertTrue(result["checkpoint"]["invalidated"])
        self.assertFalse(result["checkpoint"]["safe_prefix_valid"])
        self.assertEqual(result["checkpoint"]["invalidation_reason"],
                         "legacy_checkpoint_requires_verification")

    async def test_research_epoch_fork_invalidation_revokes_epoch_and_preserves_journal(self):
        runtime_id = "integration-runtime-epoch-invalidation-" + uuid.uuid4().hex
        anchor_slot = 945000000
        providers = ("publicnode", "solana-public")
        operators = sorted(PROVIDER_OPERATOR_BY_ID[item] for item in providers)
        hosts = ["rpc-a.epoch-invalidation.example", "rpc-b.epoch-invalidation.example"]
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "epoch-invalidation-anchor-" + uuid.uuid4().hex,
            "previous_blockhash": "epoch-invalidation-parent",
            "parent_slot": anchor_slot - 1, "provider_ids": list(providers),
            "operator_ids": operators, "endpoint_hosts": hosts,
            "provider_finalized_slots": {item: anchor_slot + 5 for item in providers},
            "signature_count": 0, "signature_digest": "f" * 64,
            "pump_transactions": [],
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            bootstrapped = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
        self.assertTrue(bootstrapped["bootstrapped"])
        mint = "5" * 43
        event_slot = anchor_slot + 2
        event_payload = {
            "mint": mint, "slot": event_slot, "signature": "9" * 64,
            "event_index": 0, "transaction_index": 1,
        }
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_journal
                   (runtime_id,slot,transaction_index,event_index,signature,event_payload)
                   VALUES($1,$2,1,0,$3,$4::jsonb)""",
                runtime_id, event_slot, event_payload["signature"], json.dumps(event_payload),
            )
            await conn.execute(
                """INSERT INTO collector_runtime_trade_event_mirror_state
                   (runtime_id,mint,slot,transaction_index,event_index,event_payload)
                   VALUES($1,$2,$3,1,0,$4::jsonb)""",
                runtime_id, mint, event_slot, json.dumps(event_payload),
            )
            await conn.execute(
                """UPDATE collector_runtime_trade_event_cursors
                   SET mirror_state_count=1 WHERE runtime_id=$1""",
                runtime_id,
            )

        path = "/internal/v1/runtime/trade-events/mirror-state/invalidate"
        payload = json.dumps({
            "runtime_id": runtime_id, "rollback_slot": event_slot,
            "reason": "fork_rollback",
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", path, payload,
        )
        response = await self.client.post(path, data=payload, headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["removed_snapshot_mints"], 1)
        self.assertFalse(result["safe_prefix_valid"])
        async with self.pool.acquire() as conn:
            cursor = await conn.fetchrow(
                """SELECT checkpoint_invalidated,safe_prefix_valid,mirror_state_count,
                          epoch_status,epoch_consumer_authorized
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
            epoch = await conn.fetchrow(
                """SELECT status,consumer_authorized,invalidation_reason
                   FROM collector_runtime_trade_event_epochs WHERE epoch_id=$1""",
                bootstrapped["epoch_id"],
            )
            journal_count = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_runtime_trade_event_journal
                   WHERE runtime_id=$1""",
                runtime_id,
            )
            snapshot_count = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_runtime_trade_event_mirror_state
                   WHERE runtime_id=$1""",
                runtime_id,
            )
        self.assertTrue(cursor["checkpoint_invalidated"])
        self.assertFalse(cursor["safe_prefix_valid"])
        self.assertEqual(cursor["mirror_state_count"], 0)
        self.assertEqual(cursor["epoch_status"], "invalidated")
        self.assertFalse(cursor["epoch_consumer_authorized"])
        self.assertEqual(epoch["status"], "invalidated")
        self.assertFalse(epoch["consumer_authorized"])
        self.assertEqual(epoch["invalidation_reason"], "fork_rollback")
        self.assertEqual(journal_count, 1)
        self.assertEqual(snapshot_count, 0)

    async def test_trade_event_mirror_invalidation_rejects_unknown_reason(self):
        path = "/internal/v1/runtime/trade-events/mirror-state/invalidate"
        payload = json.dumps({
            "runtime_id": "integration-runtime-invalid-reason",
            "rollback_slot": 10, "reason": "unrecognized_reason",
        }, separators=(",", ":")).encode()
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "POST", path, payload,
        )
        response = await self.client.post(path, data=payload, headers={
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 400)

    async def test_confirmed_trade_event_feed_requires_exact_dual_provider_agreement(self):
        now = datetime.now(timezone.utc)
        providers = ("trade-feed-provider-a", "trade-feed-provider-b")
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE collector_feeds SET connected=FALSE WHERE provider_id <> ALL($1::text[])",
                list(providers),
            )
            for provider in providers:
                await conn.execute(
                    """INSERT INTO collector_feeds
                       (provider_id,endpoint_label,enabled,connected,integrity_blocked,
                        last_heartbeat_at,last_slot)
                       VALUES($1,'integration-rpc',TRUE,TRUE,FALSE,$2,1234)
                       ON CONFLICT(provider_id) DO UPDATE SET enabled=TRUE,connected=TRUE,
                         integrity_blocked=FALSE,last_heartbeat_at=EXCLUDED.last_heartbeat_at,
                         last_slot=EXCLUDED.last_slot""",
                    provider, now,
                )
                await conn.execute(
                    """INSERT INTO collector_pump_trade_events
                       (signature,event_index,provider_id,slot,transaction_index,mint,user_wallet,fee_recipient,is_buy,
                        sol_amount,token_amount,virtual_sol_reserves,virtual_token_reserves,
                        real_sol_reserves,real_token_reserves,fee_basis_points,fee,creator,
                        creator_fee_basis_points,creator_fee,block0_fee,quote_mint,ix_name,
                        event_timestamp,observed_at,received_at,decoder_version)
                       VALUES($1,0,$2,1234,$6,$3,$4,$4,TRUE,100,200,1000,2000,900,1900,
                              95,1,$4,30,1,2,NULL,'buy',1765000000,$5,$5,'integration-test')
                       ON CONFLICT(signature,event_index,provider_id) DO NOTHING""",
                    "1" * 64, provider, MINT, WALLET, now,
                    17 if provider == providers[0] else None,
                )
            # Same signature/order but a conflicting payload must not be emitted.
            await conn.execute(
                """INSERT INTO collector_pump_trade_events
                   (signature,event_index,provider_id,slot,transaction_index,mint,user_wallet,fee_recipient,is_buy,
                    sol_amount,token_amount,virtual_sol_reserves,virtual_token_reserves,
                    real_sol_reserves,real_token_reserves,fee_basis_points,fee,creator,
                    creator_fee_basis_points,creator_fee,block0_fee,quote_mint,ix_name,
                    event_timestamp,observed_at,received_at,decoder_version)
                   VALUES($1,1,$2,1234,17,$3,$4,$4,TRUE,100,200,1000,2000,900,1900,
                          95,1,$4,30,1,2,NULL,'buy',1765000000,$5,$5,'integration-test')""",
                "1" * 63 + "2", providers[0], MINT, WALLET, now,
            )
            await conn.execute(
                """INSERT INTO collector_pump_trade_events
                   (signature,event_index,provider_id,slot,transaction_index,mint,user_wallet,fee_recipient,is_buy,
                    sol_amount,token_amount,virtual_sol_reserves,virtual_token_reserves,
                    real_sol_reserves,real_token_reserves,fee_basis_points,fee,creator,
                    creator_fee_basis_points,creator_fee,block0_fee,quote_mint,ix_name,
                    event_timestamp,observed_at,received_at,decoder_version)
                   VALUES($1,1,$2,1234,17,$3,$4,$4,TRUE,100,201,1000,2000,900,1900,
                          95,1,$4,30,1,2,NULL,'buy',1765000000,$5,$5,'integration-test')""",
                "1" * 63 + "2", providers[1], MINT, WALLET, now,
            )
        path = "/internal/v1/runtime/trade-events"
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            response = await self.client.get(path, headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            })
        self.assertEqual(response.status, 200)
        body = await response.json()
        self.assertEqual(body["schema_version"], 1)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["provider_ids"], list(providers))
        self.assertFalse(body["execution_authorized"])
        self.assertEqual(len(body["events"]), 1)
        event = body["events"][0]
        self.assertEqual((event["slot"], event["transaction_index"], event["event_index"]), (1234, 17, 0))
        self.assertEqual(event["provider_count"], 2)
        self.assertIsNone(event["slot_coverage_complete"])
        self.assertIsNone(event["slot_coverage_gap_reason"])
        self.assertEqual(body["blocking_gap"]["event_index"], 1)
        self.assertEqual(body["blocking_gap"]["reason"], "provider_payload_mismatch")

        # An authoritative incomplete block coverage row becomes an earlier
        # blocking boundary; the feed must not emit even a corroborated event
        # from that slot.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_slot_coverage
                   (slot,observed_by,complete,gap_reason)
                   VALUES(1234,$1,FALSE,'provider_block_disagreement')
                   ON CONFLICT(slot) DO UPDATE SET complete=FALSE,
                     gap_reason='provider_block_disagreement'""",
                list(providers),
            )
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            response = await self.client.get(path, headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            })
        self.assertEqual(response.status, 200)
        blocked = await response.json()
        self.assertEqual(blocked["status"], "degraded")
        self.assertEqual(blocked["events"], [])
        self.assertEqual(blocked["blocking_gap"]["reason"], "slot_coverage_incomplete")
        self.assertEqual(blocked["blocking_gap"]["event_index"], 0)

    async def test_candidate_queue_carries_fee_aware_pump_and_pumpswap_quotes(self):
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,created_at,program_id,decoder_version,completeness)
                   VALUES($1,$2,100,$3,$4,'integration-test','complete')
                   ON CONFLICT(mint) DO NOTHING""",
                MINT, WALLET, now, PROGRAM,
            )
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,missing_evidence,readiness_evidence)
                   VALUES($1,$2,'awaiting_evidence',70,'[]'::jsonb,'{}'::jsonb)
                   ON CONFLICT(mint) DO UPDATE SET last_seen_at=EXCLUDED.last_seen_at""",
                MINT, now,
            )
            await conn.execute(
                """INSERT INTO pumpfun_curve_quotes
                   (mint,curve_address,slot,virtual_token_reserves,virtual_quote_reserves,
                    real_token_reserves,real_quote_reserves,token_total_supply,curve_complete,
                    creator,quote_size_lamports,buy_tokens_raw_gross,sell_quote_lamports_gross,
                    buy_impact_pct_gross,sell_impact_pct_gross,round_trip_gross_return_pct,
                    provider_quorum,fee_schedule_complete,execution_ready,net_quote_payload)
                   VALUES($1,$2,101,1000000,1000000,1000000,1000000,10000000,FALSE,
                          $3,100000000,900000,95000000,0.5,0.6,-1.0,TRUE,TRUE,FALSE,
                          '{"net_pnl_lamports":"-5000000","costs_complete":false}'::jsonb)""",
                MINT, "33333333333333333333333333333333", WALLET,
            )
            await conn.execute(
                """INSERT INTO pumpfun_pumpswap_quotes
                   (mint,pool_address,slot,quote_input_raw,quote_payload,fee_provenance)
                   VALUES($1,$2,102,100000000,
                          '{"trading_net_pnl_raw":"-4000000","costs_complete":false}'::jsonb,
                          '{"source_slots":{"pool":{"provider_a":101,"provider_b":102}}}'::jsonb)""",
                MINT, "44444444444444444444444444444444",
            )
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,missing_evidence,readiness_evidence)
                   VALUES($1,$2,'blocked',100,'[\"quote_asset_not_candidate\"]'::jsonb,
                          '{\"source\":\"collector_candidate_discovery\",\"reason\":\"quote_asset_not_candidate\"}'::jsonb)
                   ON CONFLICT(mint) DO UPDATE SET candidate_state='blocked',
                     readiness_evidence=EXCLUDED.readiness_evidence""",
                "So11111111111111111111111111111111111111112", now,
            )
        path = "/internal/v1/candidates/queue"
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        response = await self.client.get(path, headers={
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        })
        self.assertEqual(response.status, 200)
        body = await response.json()
        candidate = next(item for item in body["candidates"] if item["mint"] == MINT)
        self.assertNotIn("So11111111111111111111111111111111111111112", {item["mint"] for item in body["candidates"]})
        self.assertEqual(candidate["pumpfun_curve_quote"]["net_quote"]["net_pnl_lamports"], "-5000000")
        self.assertEqual(candidate["pumpfun_pumpswap_quote"]["quote"]["trading_net_pnl_raw"], "-4000000")
        self.assertFalse(candidate["pumpfun_pumpswap_quote"]["execution_ready"])
        self.assertFalse(candidate["entry_authorized"])

    async def test_internal_strategy_input_evidence_requires_explicit_paper_account(self):
        path = f"/internal/v1/market/{MINT}/strategy-input-evidence"
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        headers = {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }
        missing = await self.client.get(path, headers=headers)
        self.assertEqual(missing.status, 400)

        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        headers["X-PumpPilot-Nonce"] = nonce
        headers["X-PumpPilot-Signature"] = signature
        absent = await self.client.get(
            path, params={"account_id": str(uuid.uuid4())}, headers=headers,
        )
        self.assertEqual(absent.status, 404)

    async def test_internal_local_execution_evidence_pages_pending_roundtrips_and_skips_filled_pairs(self):
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            account_id = await conn.fetchval(
                """INSERT INTO paper_accounts(account_mode,label)
                   VALUES('research','local evidence paging test') RETURNING account_id"""
            )
            round_trip_id = "p0-evidence-" + uuid.uuid4().hex
            envelope = "{}"
            digest = __import__("hashlib").sha256(envelope.encode()).hexdigest()
            for leg, signature in (("buy", "3" * 64), ("sell", "4" * 64)):
                await conn.execute(
                    """INSERT INTO paper_local_executions(
                         execution_id,idempotency_key,cluster,payer,mint,quote_mint,leg,
                         input_amount_raw,minimum_output_raw,status,unsigned_transaction_sha256,
                         signed_transaction_sha256,signature,request_evidence,final_evidence,
                         finalized_at,reconciled_at)
                       VALUES($1,$2,'localnet',$3,$4,$5,$6,1,1,'reconciled',$7,$8,$9,$10::jsonb,$11::jsonb,$12,$12)""",
                    uuid.uuid4(), f"{round_trip_id}:{leg}", WALLET, MINT,
                    "So11111111111111111111111111111111111111112", leg,
                    "a" * 64, "b" * 64, signature,
                    __import__("json").dumps({
                        "paper_account_id": str(account_id), "decision_digest": digest, "strategy_input_envelope": envelope,
                    }),
                    __import__("json").dumps({"transaction_signature": signature}), now,
                )

        path = "/internal/v1/paper/local-executions/reconciled"
        async def signed_get():
            timestamp = str(int(time.time()))
            nonce = secrets.token_urlsafe(24)
            signature = internal_request_signature(
                self.internal_secret, timestamp, nonce, "GET", path, b"",
            )
            return await self.client.get(
                path + f"?account_id={account_id}&limit=10",
                headers={
                    "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                },
            )

        pending = await signed_get()
        self.assertEqual(pending.status, 200)
        items = (await pending.json())["items"]
        self.assertEqual(len(items), 2)
        self.assertEqual({item["leg"] for item in items}, {"buy", "sell"})
        self.assertEqual({item["strategy_input_envelope"] for item in items}, {envelope})

        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_order_requests(
                     idempotency_key,account_id,side,request_fingerprint,request_payload,status)
                   VALUES($1,$2,'buy',$3,'{}'::jsonb,'filled')""",
                f"{round_trip_id}:buy", account_id, "c" * 64,
            )
        still_pending = await signed_get()
        self.assertEqual(len((await still_pending.json())["items"]), 2)

        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_order_requests(
                     idempotency_key,account_id,side,request_fingerprint,request_payload,status)
                   VALUES($1,$2,'sell',$3,'{}'::jsonb,'filled')""",
                f"{round_trip_id}:sell", account_id, "d" * 64,
            )
        completed = await signed_get()
        self.assertEqual(completed.status, 200)
        self.assertEqual((await completed.json())["items"], [])

    async def seed_graph(self):
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                   VALUES('integration-provider','integration-test',TRUE)
                   ON CONFLICT(provider_id) DO NOTHING"""
            )
            for entity_id, kind in ((WALLET, "wallet"), (MINT, "token")):
                await conn.execute(
                    """INSERT INTO wallet_graph_nodes
                       (entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                       VALUES($1,$2,$1,$3,$3,'integration-test')
                       ON CONFLICT(entity_id) DO NOTHING""",
                    entity_id, kind, now,
                )
            edge = await conn.fetchrow(
                """INSERT INTO wallet_graph_edges
                   (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,'bought',$3,$3,1,1.0)
                   ON CONFLICT(from_entity_id,to_entity_id,relation) DO UPDATE
                     SET last_seen_at=EXCLUDED.last_seen_at
                   RETURNING id""",
                WALLET, MINT, now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_evidence
                   (edge_id,provider_id,signature,slot,event_index,program_id,
                    observed_at,confidence,note)
                   VALUES($1,'integration-provider',$2,100,0,$4,$3,1.0,'integration test')
                   ON CONFLICT(signature,event_index,program_id,provider_id)
                     WHERE program_id IS NOT NULL DO NOTHING""",
                edge["id"], SIGNATURE, now, PROGRAM,
            )
            await conn.execute(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,received_at,decoder_version,account_map)
                   VALUES($1,100,0,$2,'buy','bought',$3,$4,'integration-provider',$5,$5,
                          'integration-test','{}'::jsonb)
                   ON CONFLICT(signature,event_index,program_id) DO NOTHING""",
                SIGNATURE, PROGRAM, WALLET, MINT, now,
            )
            await conn.execute(
                """INSERT INTO collector_decoded_event_sources
                   (signature,slot,event_index,program_id,provider_id,instruction_name,
                    relation,actor_wallet,mint,decoder_version,observed_at,account_map)
                   VALUES($1,100,0,$2,'integration-provider','buy','bought',$3,$4,
                          'integration-test',$5,'{}'::jsonb)
                   ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                SIGNATURE, PROGRAM, WALLET, MINT, now,
            )





    async def test_global_finalized_range_persists_terminal_decode_and_advances_trusted_checkpoint(self):
        runtime_id = "integration-global-slot-" + uuid.uuid4().hex
        anchor_slot = 910000000
        end_slot = anchor_slot + 2
        signature = "2" * 64
        providers = ("publicnode", "solana-public")
        async with self.pool.acquire() as conn:
            for provider_id in providers:
                await conn.execute(
                    """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                       VALUES($1,'global-slot-integration',TRUE)
                       ON CONFLICT(provider_id) DO NOTHING""",
                    provider_id,
                )
                raw_transaction = {
                    "slot": end_slot,
                    "transaction": {
                        "signatures": [signature],
                        "message": {"accountKeys": [PROGRAM], "instructions": []},
                    },
                    "meta": {"err": None, "innerInstructions": []},
                }
                await conn.execute(
                    """INSERT INTO collector_raw_notifications
                       (provider_id,signature,slot,program_id,decode_status,raw_payload,raw_transaction)
                       VALUES($1,$2,$3,$4,'decoded','{}'::jsonb,$5::jsonb)
                       ON CONFLICT(provider_id,signature,program_id) DO UPDATE
                         SET decode_status='decoded',raw_transaction=EXCLUDED.raw_transaction""",
                    provider_id, signature, end_slot, PROGRAM,
                    json.dumps(raw_transaction),
                )
        anchor = {
            "status": "enumerated", "slot": anchor_slot,
            "blockhash": "global-slot-hash-" + str(anchor_slot),
            "previous_blockhash": "global-slot-hash-anchor-prev",
            "parent_slot": anchor_slot - 1,
            "provider_ids": list(providers),
            "operator_ids": ["publicnode", "solana-foundation"],
            "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {
                "publicnode": anchor_slot + 10, "solana-public": anchor_slot + 10,
            },
            "signature_count": 0, "signature_digest": "b" * 64,
            "pump_transactions": [],
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            bootstrapped = await bootstrap_research_epoch(self.pool, runtime_id, anchor)
        self.assertTrue(bootstrapped["bootstrapped"])
        self.assertFalse(bootstrapped["consumer_authorized"])
        block = {
            "status": "enumerated", "complete": False, "slot": end_slot,
            "blockhash": "global-slot-hash-" + str(end_slot),
            "previous_blockhash": "global-slot-hash-" + str(anchor_slot),
            "parent_slot": anchor_slot,
            "provider_ids": list(providers),
            "operator_ids": ["publicnode", "solana-foundation"],
            "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {
                "publicnode": end_slot + 10, "solana-public": end_slot + 10,
            },
            "signature_count": 1, "signature_digest": "a" * 64,
            "pump_transactions": [{
                "signature": signature, "transaction_index": 0,
                "program_ids": [PROGRAM],
            }],
        }
        scan = {
            "status": "range_enumerated", "complete": False,
            "anchor_slot": anchor_slot,
            "anchor_blockhash": "global-slot-hash-" + str(anchor_slot),
            "start_slot": anchor_slot + 1, "end_slot": end_slot,
            "produced_slots": [end_slot],
            "block_witness_provider_ids": list(providers),
            "block_operator_ids": ["publicnode", "solana-foundation"],
            "block_endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {
                "publicnode": end_slot + 10, "solana-public": end_slot + 10,
            },
            "provider_slot_lists": {
                providers[0]: [end_slot], providers[1]: [end_slot],
            },
            "verified_blocks": [block],
            "skipped_ranges": [{
                "start_slot": anchor_slot + 1, "end_slot": end_slot - 1,
                "before_slot": anchor_slot, "after_slot": end_slot,
                "before_blockhash": "global-slot-hash-" + str(anchor_slot),
                "after_blockhash": "global-slot-hash-" + str(end_slot),
            }],
        }
        persisted = await persist_finalized_range(self.pool, scan)
        self.assertEqual(persisted["status"], "persisted")
        self.assertFalse(persisted["safe_prefix_promoted"])
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            terminal = await persist_terminal_decode_outcomes(
                self.pool, end_slot, block["blockhash"], providers,
            )
        self.assertTrue(terminal["complete"])
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            advanced = await verify_and_advance_runtime_checkpoint(
                self.pool, runtime_id, persisted["scan_id"],
            )
        self.assertEqual(advanced["status"], "safe_prefix_advanced")
        self.assertTrue(advanced["promoted"])
        async with self.pool.acquire() as conn:
            checkpoint = await conn.fetchrow(
                """SELECT safe_prefix_slot,safe_prefix_valid,checkpoint_invalidated,
                          invalidation_reason
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
        self.assertEqual(checkpoint["safe_prefix_slot"], end_slot)
        self.assertTrue(checkpoint["safe_prefix_valid"])
        self.assertFalse(checkpoint["checkpoint_invalidated"])
        self.assertEqual(checkpoint["invalidation_reason"],
                         "verified_global_finalized_prefix")

        # A second range with no Pump transactions must still extend the
        # prefix even though the last journal event cursor remains at anchor.
        next_slot = end_slot + 1
        next_block = {
            "status": "enumerated", "complete": False, "slot": next_slot,
            "blockhash": "global-slot-hash-" + str(next_slot),
            "previous_blockhash": "global-slot-hash-" + str(end_slot),
            "parent_slot": end_slot,
            "provider_ids": list(providers),
            "operator_ids": ["publicnode", "solana-foundation"],
            "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {
                "publicnode": next_slot + 10, "solana-public": next_slot + 10,
            },
            "signature_count": 0, "signature_digest": "f" * 64,
            "pump_transactions": [],
        }
        next_scan = {
            "status": "range_enumerated", "complete": False,
            "anchor_slot": end_slot,
            "anchor_blockhash": "global-slot-hash-" + str(end_slot),
            "start_slot": next_slot, "end_slot": next_slot,
            "produced_slots": [next_slot],
            "block_witness_provider_ids": list(providers),
            "block_operator_ids": ["publicnode", "solana-foundation"],
            "block_endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {
                "publicnode": next_slot + 10, "solana-public": next_slot + 10,
            },
            "provider_slot_lists": {
                providers[0]: [next_slot], providers[1]: [next_slot],
            },
            "verified_blocks": [next_block],
            "skipped_ranges": [],
        }
        next_persisted = await persist_finalized_range(self.pool, next_scan)
        self.assertEqual(next_persisted["status"], "persisted")
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            next_terminal = await persist_terminal_decode_outcomes(
                self.pool, next_slot, next_block["blockhash"], providers,
            )
            next_advanced = await verify_and_advance_runtime_checkpoint(
                self.pool, runtime_id, next_persisted["scan_id"],
            )
        self.assertTrue(next_terminal["complete"])
        self.assertEqual(next_advanced["status"], "safe_prefix_advanced")
        self.assertEqual(next_advanced["safe_prefix_slot"], next_slot)

        # A late terminal-classification revision must invalidate any prefix
        # that already covered this slot; it cannot silently rewrite history.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_raw_notifications SET decode_status='no_matching_instruction'
                   WHERE signature=$1 AND provider_id=ANY($2::text[])""",
                signature, list(providers),
            )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": providers[0],
            "SOLANA_PROVIDER_B_ID": providers[1],
        }):
            revised = await persist_terminal_decode_outcomes(
                self.pool, end_slot, block["blockhash"], providers,
            )
        self.assertEqual(revised["status"],
                         "terminal_outcome_revision_requires_reverification")
        async with self.pool.acquire() as conn:
            checkpoint = await conn.fetchrow(
                """SELECT safe_prefix_valid,checkpoint_invalidated,invalidation_reason
                   FROM collector_runtime_trade_event_cursors WHERE runtime_id=$1""",
                runtime_id,
            )
        self.assertFalse(checkpoint["safe_prefix_valid"])
        self.assertTrue(checkpoint["checkpoint_invalidated"])
        self.assertEqual(checkpoint["invalidation_reason"],
                         "late_hydration_or_decode_revision")

    async def test_unresolved_finalized_range_is_persisted_without_empty_slot_inference(self):
        anchor_slot = 920000000
        providers = ("publicnode", "solana-public")
        result = await persist_unresolved_range(
            self.pool,
            anchor_slot=anchor_slot,
            anchor_blockhash="unresolved-anchor-hash",
            start_slot=anchor_slot + 1,
            end_slot=anchor_slot + 4,
            block_provider_ids=providers,
            scan_result={
                "status": "provider_slot_list_disagreement",
                "provider_slots": {
                    "publicnode": [anchor_slot + 2, anchor_slot + 4],
                    "solana-public": [anchor_slot + 3, anchor_slot + 4],
                },
            },
        )
        self.assertEqual(result["status"], "unresolved_evidence_persisted")
        self.assertTrue(result["persisted"])
        self.assertFalse(result["safe_prefix_promoted"])
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT status,gap_reason,diagnostics
                   FROM collector_global_finalized_slot_scans WHERE scan_id=$1::uuid""",
                result["scan_id"],
            )
        self.assertEqual(row["status"], "unresolved")
        self.assertEqual(row["gap_reason"], "provider_slot_list_disagreement")
        diagnostics = row["diagnostics"]
        if isinstance(diagnostics, str):
            diagnostics = json.loads(diagnostics)
        self.assertEqual(
            diagnostics["provider_slots"]["publicnode"],
            [anchor_slot + 2, anchor_slot + 4],
        )

    async def test_wallet_balance_ledger_is_scoped_paginated_and_not_pnl(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            ids = []
            for index in range(2):
                row = await conn.fetchrow(
                    """INSERT INTO collector_event_balance_deltas
                       (signature,slot,event_index,program_id,provider_id,actor_wallet,mint,relation,
                        token_delta_raw,token_decimals,quote_mint,quote_delta_raw,quote_decimals,
                        quote_delta_attribution,wallet_lamport_delta_raw,transaction_fee_lamports,
                        actor_paid_fee_lamports,fee_payer_wallet,direction_consistent,
                        quote_direction_consistent,balance_status,details,observed_at)
                       VALUES($1,$2,0,$3,'integration-provider',$4,$5,'bought',
                              100,6,$6,-200,9,'owner_net_transaction_delta_not_instruction_amount',
                              -5000,5000,5000,$4,TRUE,TRUE,'complete','{}'::jsonb,$7)
                       RETURNING id""",
                    str(index + 1) * 64, 200 + index, PROGRAM, WALLET, MINT,
                    "So11111111111111111111111111111111111111112", now,
                )
                ids.append(int(row["id"]))
        first = await self.client.get(
            "/v1/wallet/balance-ledger",
            params={"wallet": WALLET, "mint": MINT, "limit": "1"},
            headers=headers,
        )
        self.assertEqual(first.status, 200)
        page = await first.json()
        self.assertEqual(len(page["entries"]), 1)
        self.assertTrue(page["has_more"])
        self.assertEqual(page["entries"][0]["token_delta_raw"], "100")
        self.assertIsInstance(page["entries"][0]["details"], dict)
        self.assertFalse(page["interpretation"]["is_realized_pnl"])
        self.assertNotIn("realized_pnl", page)
        second = await self.client.get(
            "/v1/wallet/balance-ledger",
            params={"wallet": WALLET, "mint": MINT, "limit": "1",
                    "before_id": str(page["next_before_id"])},
            headers=headers,
        )
        self.assertEqual(second.status, 200)
        self.assertEqual(len((await second.json())["entries"]), 1)
        invalid = await self.client.get(
            "/v1/wallet/balance-ledger", params={"wallet": "not-a-public-key"},
            headers=headers,
        )
        self.assertEqual(invalid.status, 400)
        unpaired = await self.client.get(
            "/v1/wallet/balance-ledger", params={"wallet": WALLET}
        )
        self.assertEqual(unpaired.status, 401)


    async def test_paper_control_requires_scope_and_audits_pause(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        account_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','mobile-paper-control-test') RETURNING account_id"""
        )
        payload = {
            "account_id": str(account_id),
            "action": "pause",
            "reason": "operator requested mobile pause",
        }
        response = await self.client.post("/v1/paper/control", json=payload, headers=headers)
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["status"], "paused")
        self.assertTrue(result["paused"])
        self.assertTrue(result["entries_frozen"])
        self.assertEqual(result["execution_mode"], "paper_only")
        self.assertFalse(result["live_enabled"])
        async with self.pool.acquire() as conn:
            event = await conn.fetchrow(
                """SELECT event_type,reason FROM paper_integrity_events
                   WHERE account_id=$1 ORDER BY occurred_at DESC LIMIT 1""",
                account_id,
            )
        self.assertEqual(event["event_type"], "operator_pause")
        self.assertEqual(event["reason"], payload["reason"])
        repeated = await self.client.post("/v1/paper/control", json=payload, headers=headers)
        self.assertEqual(repeated.status, 200)
        self.assertEqual((await repeated.json())["status"], "already_paused")

    async def test_strategy_telemetry_exposes_feed_freshness_and_provider_quorum(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        now = datetime.now(timezone.utc)
        signature = "C" * 64
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                   VALUES($1,101,0,$2,'buy','bought',$3,$4,'integration-provider',$5,
                          'test-decoder','{}'::jsonb)""",
                signature, PROGRAM, WALLET, MINT, now,
            )
            for provider_id in ("integration-provider", "integration-provider-b"):
                await conn.execute(
                    """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled,connected,
                       integrity_blocked,last_heartbeat_at,last_slot)
                       VALUES($1,$1,TRUE,TRUE,FALSE,$2,101)
                       ON CONFLICT(provider_id) DO UPDATE SET enabled=TRUE,connected=TRUE,
                         integrity_blocked=FALSE,last_heartbeat_at=EXCLUDED.last_heartbeat_at,
                         last_slot=EXCLUDED.last_slot""",
                    provider_id, now,
                )
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources
                       (signature,slot,event_index,program_id,provider_id,instruction_name,
                        relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map)
                       VALUES($1,101,0,$2,$3,'buy','bought',$4,$5,'test-decoder',$6,$6,'{}'::jsonb)
                       ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                    signature, PROGRAM, provider_id, WALLET, MINT, now,
                )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": "integration-provider",
            "SOLANA_PROVIDER_B_ID": "integration-provider-b",
        }):
            response = await self.client.get("/v1/strategy/telemetry", headers=headers)
        self.assertEqual(response.status, 200)
        result = await response.json()
        feed_by_id = {item["provider_id"]: item for item in result["feed_health"]}
        self.assertTrue(feed_by_id["integration-provider"]["connected"])
        self.assertEqual(feed_by_id["integration-provider"]["event_stream_status"], "fresh")
        self.assertGreaterEqual(feed_by_id["integration-provider"]["decoded_events_5m"], 1)
        self.assertGreaterEqual(result["provider_agreement"]["dual_provider_event_keys"], 1)
        self.assertIn(result["provider_agreement"]["status"], {"partial", "quorum"})
        observability = result["audit_observability"]
        self.assertEqual(observability["status"], "reported")
        self.assertIn("venues", observability["venue_coverage"])
        self.assertIn("event_to_quote", observability["stage_latency"]["segments"])
        self.assertEqual(observability["database_slo"]["status"], "reported")
        self.assertIsNotNone(observability["database_slo"]["temp_bytes"])

    async def test_strategy_telemetry_exposes_paper_account_snapshot(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        now = datetime.now(timezone.utc)
        account_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','telemetry-paper-account-test') RETURNING account_id"""
        )
        try:
            async with self.pool.acquire() as conn:
                decision_id = await conn.fetchval(
                    """INSERT INTO paper_decisions
                       (account_id,mint,action,score,research_mode,stages_passed,
                        stages_total,reasons,evidence,engine_version,observed_at)
                       VALUES($1,$2,'EnterPaperResearch',80,TRUE,5,5,'[]'::jsonb,
                              '{}'::jsonb,'test',$3) RETURNING decision_id""",
                    account_id, MINT, now,
                )
                for position_id, status, qty, cost_basis, realized, closed_at, side in (
                    ("pos-open-test", "open", 100, 1.0, 0.5, None, "buy"),
                    ("pos-closed-test", "closed", 0, 0, -0.2, now, "sell"),
                ):
                    await conn.execute(
                        """INSERT INTO paper_positions
                           (position_id,account_id,decision_id,mint,position_mode,status,
                            remaining_token_quantity,remaining_cost_basis_sol,
                            realized_net_pnl_sol,closed_at)
                           VALUES($1,$2,$3,$4,'research',$5,$6,$7,$8,$9)""",
                        position_id, account_id, decision_id, MINT, status,
                        qty, cost_basis, realized, closed_at,
                    )
                    await conn.execute(
                        """INSERT INTO paper_order_requests
                           (idempotency_key,account_id,position_id,side,
                            request_fingerprint,request_payload,status)
                           VALUES($1,$2,$3,$4,'test-fingerprint','{}'::jsonb,'accepted')""",
                        "order-" + position_id, account_id, position_id, side,
                    )
                    await conn.execute(
                        """INSERT INTO paper_fills
                           (idempotency_key,fill_index,position_id,side,filled_size_sol,
                            token_quantity,effective_price,fee_sol,slippage_fraction,
                            realized_net_pnl_sol,occurred_at)
                           VALUES($1,0,$2,$3,1.0,100,0.01,0.001,0.0,$4,$5)""",
                        "order-" + position_id, position_id, side, realized, now,
                    )
            response = await self.client.get("/v1/strategy/telemetry", headers=headers)
            self.assertEqual(response.status, 200)
            result = await response.json()
            paper = result["paper_account"]
            self.assertEqual(paper["account_id"], str(account_id))
            self.assertEqual(paper["account_mode"], "research")
            self.assertFalse(paper["paused"])
            self.assertFalse(paper["entries_frozen"])
            self.assertAlmostEqual(float(paper["starting_capital_sol"]), 10.0)
            self.assertAlmostEqual(float(paper["realized_net_pnl_total_sol"]), 0.3)
            self.assertAlmostEqual(float(paper["open_cost_basis_exposure_sol"]), 1.0)
            # equity 10.3, reserve 30% = 3.09, available = 10.3 - 1.0 - 3.09.
            self.assertAlmostEqual(float(paper["estimated_available_capital_sol"]), 6.21)
            self.assertAlmostEqual(float(paper["daily_realized_pnl_24h_sol"]), -0.2)
            self.assertEqual(paper["open_position_count"], 1)
            self.assertEqual(paper["closed_position_count"], 1)
            self.assertEqual(paper["fill_count"], 2)
            self.assertFalse(paper["mark_to_market_available"])
            self.assertEqual(paper["equity_basis"], "realized_only_no_mark_to_market")
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM paper_fills WHERE position_id IN ($1,$2)",
                    "pos-open-test", "pos-closed-test",
                )
                await conn.execute(
                    "DELETE FROM paper_order_requests WHERE account_id=$1", account_id
                )
                await conn.execute(
                    "DELETE FROM paper_positions WHERE account_id=$1", account_id
                )
                await conn.execute(
                    "DELETE FROM paper_decisions WHERE account_id=$1", account_id
                )
                # Migration 027's paper_account_live_controls_default trigger
                # creates one live_execution_controls row per account; it
                # must go before the account itself (same as
                # test_strategy_input_exposes_reconciled_account_risk...).
                await conn.execute(
                    "DELETE FROM live_execution_controls WHERE account_id=$1", account_id
                )
                await conn.execute(
                    "DELETE FROM paper_accounts WHERE account_id=$1", account_id
                )

    async def test_market_flow_endpoint_is_scoped_and_excludes_incomplete_amounts(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_feeds SET connected=TRUE,integrity_blocked=FALSE,
                   last_heartbeat_at=$1,last_slot=100
                   WHERE provider_id='integration-provider'""",
                now,
            )
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled,connected,
                   integrity_blocked,last_heartbeat_at,last_slot)
                   VALUES('integration-provider-b','integration-test-b',TRUE,FALSE,FALSE,$1,100)
                   ON CONFLICT(provider_id) DO UPDATE SET last_slot=EXCLUDED.last_slot""",
                now,
            )
            for signature, event_index, relation, quote_delta, status in (
                ("8" * 64, 0, "bought", -250_000_000, "complete"),
                ("8" * 64, 1, "bought", -250_000_000, "complete"),
                ("4" * 64, 0, "bought", -50_000_000, "complete"),
                ("9" * 64, 0, "sold", 100_000_000, "complete"),
                ("A" * 64, 0, "bought", -999_000_000, "quote_delta_ambiguous"),
            ):
                inserted = await conn.execute(
                    """INSERT INTO collector_event_balance_deltas
                       (signature,slot,event_index,program_id,provider_id,actor_wallet,mint,relation,
                        quote_mint,quote_delta_raw,quote_decimals,quote_delta_attribution,
                        quote_direction_consistent,balance_status,details,observed_at,received_at)
                       VALUES($1,300,$2,$3,'integration-provider',$4,$5,$6,$7,$8,9,
                              'owner_net_transaction_delta_not_instruction_amount',
                              $9,$10,'{}'::jsonb,$11,$11)
                       ON CONFLICT(signature,event_index,program_id) DO NOTHING""",
                    signature, event_index, PROGRAM, WALLET, MINT, relation,
                    "So11111111111111111111111111111111111111112",
                    quote_delta, status == "complete", status, now,
                )
                self.assertEqual(inserted, "INSERT 0 1",
                                 f"balance fixture insert failed for {signature}:{event_index}")
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources
                       (signature,slot,event_index,program_id,provider_id,instruction_name,
                        relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map)
                       VALUES($1,300,$2,$3,'integration-provider',$4,$5,$6,$7,'test-decoder',
                              $8,$8,'{}'::jsonb)
                       ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                    signature, event_index, PROGRAM, "buy" if relation == "bought" else "sell",
                    relation, WALLET, MINT, now,
                )
                if signature in {"4" * 64, "9" * 64}:
                    await conn.execute(
                        """INSERT INTO collector_decoded_event_sources
                           (signature,slot,event_index,program_id,provider_id,instruction_name,
                            relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map)
                           VALUES($1,300,$2,$3,'integration-provider-b',$4,$5,$6,$7,'test-decoder',
                                  $8,$8,'{}'::jsonb)
                           ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                        signature, event_index, PROGRAM, "buy" if relation == "bought" else "sell",
                        relation,
                        ("33333333333333333333333333333333" if signature == "9" * 64 else WALLET),
                        MINT, now,
                    )
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": "integration-provider",
            "SOLANA_PROVIDER_B_ID": "integration-provider-b",
        }):
            response = await self.client.get(
                "/v1/market/flow",
                params={"mint": MINT, "window_minutes": "5"},
                headers=headers,
            )
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertEqual(result["mint"], MINT)
        self.assertEqual(result["flows"][0]["buy_events"], 4, result["flows"])
        self.assertEqual(result["flows"][0]["sell_events"], 1)
        self.assertEqual(result["flows"][0]["unique_buyers"], 1)
        self.assertEqual(result["flows"][0]["unique_sellers"], 1)
        self.assertEqual(result["flows"][0]["buy_quote_raw"], "50000000")
        self.assertEqual(result["flows"][0]["sell_quote_raw"], "100000000")
        self.assertEqual(result["flows"][0]["net_quote_flow_raw"], "50000000")
        self.assertEqual(result["flows"][0]["complete_events"], 4)
        self.assertEqual(result["flows"][0]["incomplete_events"], 1)
        self.assertEqual(result["flows"][0]["excluded_multi_instruction_events"], 2)
        self.assertEqual(result["flows"][0]["observed_provider_count"], 2)
        self.assertEqual(result["flows"][0]["matching_provider_count"], 2)
        self.assertEqual(result["flows"][0]["mismatched_provider_count"], 1)
        self.assertEqual(result["flows"][0]["total_events"], 5)
        self.assertEqual(result["flows"][0]["events_matching_two_providers"], 1)
        self.assertEqual(result["flows"][0]["events_with_provider_mismatch"], 1)
        self.assertEqual(result["flows"][0]["provider_agreement_coverage_pct"], 20.0)
        self.assertFalse(result["limitations"]["price_available"])
        self.assertIn("not fork reconciliation", result["limitations"]["provider_consensus"])
        self.assertFalse(result["feed_health"]["healthy_for_two_provider_observation"])
        denied = await self.client.get("/v1/market/flow", params={"mint": MINT})
        self.assertEqual(denied.status, 401)
        invalid = await self.client.get(
            "/v1/market/flow", params={"mint": "bad"}, headers=headers
        )
        self.assertEqual(invalid.status, 400)
        invalid_window = await self.client.get(
            "/v1/market/flow", params={"mint": MINT, "window_minutes": "61"},
            headers=headers,
        )
        self.assertEqual(invalid_window.status, 400)


    async def test_lab_socket_revalidates_revoked_session_while_idle(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        created = await self.client.post(
            "/v1/lab/sessions",
            json={"mode": "synthetic", "build_version": "test", "consented_to_share": True},
            headers=headers,
        )
        self.assertEqual(created.status, 201)
        session_id = (await created.json())["session_id"]
        with patch("collector.api.LAB_AUTH_RECHECK_SECONDS", 0.05):
            ws = await self.client.ws_connect(
                "/v1/lab/sessions/" + session_id + "/ws", headers=headers
            )
            revoked = await self.client.post(
                "/v1/device/revoke", json={"refresh_token": paired["refresh_token"]}
            )
            self.assertEqual(revoked.status, 200)
            message = await ws.receive_json(timeout=2)
            self.assertEqual(message["type"], "error")
            self.assertEqual(message["error"], "session_auth_expired")
            await ws.close()
        ended_at = None
        for _ in range(20):
            async with self.pool.acquire() as conn:
                ended_at = await conn.fetchval(
                    "SELECT ended_at FROM lab_sessions WHERE session_id=$1",
                    uuid.UUID(session_id),
                )
            if ended_at is not None:
                break
            await asyncio.sleep(0.05)
        self.assertIsNotNone(ended_at)


    async def test_client_disconnect_ends_consented_lab_session(self):
        _, paired = await self.pair_device()
        headers = {"Authorization": "Bearer " + paired["access_token"]}
        created = await self.client.post(
            "/v1/lab/sessions",
            json={"mode": "synthetic", "build_version": "test", "consented_to_share": True},
            headers=headers,
        )
        self.assertEqual(created.status, 201)
        session_id = (await created.json())["session_id"]
        ws = await self.client.ws_connect(
            "/v1/lab/sessions/" + session_id + "/ws", headers=headers
        )
        await ws.close()
        ended_at = None
        for _ in range(60):
            async with self.pool.acquire() as conn:
                ended_at = await conn.fetchval(
                    "SELECT ended_at FROM lab_sessions WHERE session_id=$1",
                    uuid.UUID(session_id),
                )
            if ended_at is not None:
                break
            await asyncio.sleep(0.05)
        self.assertIsNotNone(ended_at)

    async def test_graph_cursor_cannot_skip_an_uncommitted_lower_sequence(self):
        signature = "7" * 64
        event = {
            "actor_wallet": WALLET, "mint": "22222222222222222222222222222222",
            "relation": "bought", "event_index": 0, "program_id": PROGRAM,
            "instruction_name": "buy", "decoder_version": "cursor-test",
            "account_map": {},
        }
        transaction = {
            "transaction": {"message": {"accountKeys": [WALLET, PROGRAM], "instructions": []}},
            "meta": {"err": None, "preTokenBalances": [], "postTokenBalances": [],
                     "preBalances": [100, 0], "postBalances": [95, 0], "fee": 5},
        }
        async with self.pool.acquire() as lock_conn:
            async with lock_conn.transaction():
                await lock_conn.execute("SELECT pg_advisory_xact_lock($1)", 731984206)
                before = await lock_conn.fetchval(
                    "SELECT COALESCE(MAX(id),0) FROM collector_decoded_events"
                )
                pending = asyncio.create_task(persist_decoded_event(
                    self.pool, "integration-provider", signature, 101,
                    datetime.now(timezone.utc), datetime.now(timezone.utc),
                    event, transaction,
                ))
                await asyncio.sleep(0.05)
                self.assertFalse(pending.done())
            self.assertTrue(await pending)
        async with self.pool.acquire() as conn:
            event_id = await conn.fetchval(
                "SELECT id FROM collector_decoded_events WHERE signature=$1", signature
            )
        self.assertGreater(event_id, before)

    async def test_duplicate_decoded_event_retains_second_provider_source(self):
        now = datetime.now(timezone.utc)
        signature = "6" * 64
        event = {
            "actor_wallet": WALLET, "mint": MINT, "relation": "bought",
            "event_index": 7, "program_id": PROGRAM, "instruction_name": "buy",
            "decoder_version": "integration-test", "account_map": {"user": WALLET},
        }
        transaction = {"transaction": {"message": {"accountKeys": [WALLET]}}, "meta": None}
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                   VALUES('integration-provider-b','integration-test-b',TRUE)
                   ON CONFLICT(provider_id) DO NOTHING"""
            )
        first = await persist_decoded_event(
            self.pool, "integration-provider", signature, 500, now, now, event, transaction
        )
        second = await persist_decoded_event(
            self.pool, "integration-provider-b", signature, 500, now, now, event, transaction
        )
        self.assertTrue(first)
        self.assertTrue(second)  # Existing canonical rows are refreshed idempotently on replay.
        async with self.pool.acquire() as conn:
            canonical_count = await conn.fetchval(
                "SELECT COUNT(*) FROM collector_decoded_events WHERE signature=$1", signature
            )
            source_rows = await conn.fetch(
                """SELECT provider_id FROM collector_decoded_event_sources
                   WHERE signature=$1 AND event_index=7 AND program_id=$2
                   ORDER BY provider_id""",
                signature, PROGRAM,
            )
        self.assertEqual(canonical_count, 1)
        self.assertEqual([row["provider_id"] for row in source_rows],
                         ["integration-provider", "integration-provider-b"])


    async def test_persists_balance_deltas_with_decoded_wallet_event(self):
        now = datetime.now(timezone.utc)
        event = {
            "actor_wallet": WALLET, "mint": MINT, "relation": "bought",
            "event_index": 1, "program_id": PROGRAM, "instruction_name": "buy",
            "decoder_version": "integration-test", "account_map": {},
        }
        transaction = {
            "transaction": {"message": {"accountKeys": [WALLET, PROGRAM], "instructions": []}},
            "meta": {
                "err": None,
                "preTokenBalances": [
                    {"owner": WALLET, "mint": MINT, "uiTokenAmount": {"amount": "0", "decimals": 6}},
                    {"owner": WALLET, "mint": "So11111111111111111111111111111111111111112",
                     "uiTokenAmount": {"amount": "1000000000", "decimals": 9}},
                ],
                "postTokenBalances": [
                    {"owner": WALLET, "mint": MINT, "uiTokenAmount": {"amount": "5000000", "decimals": 6}},
                    {"owner": WALLET, "mint": "So11111111111111111111111111111111111111112",
                     "uiTokenAmount": {"amount": "800000000", "decimals": 9}},
                ],
                "preBalances": [1_000_000_000, 0],
                "postBalances": [799_995_000, 0],
                "fee": 5_000,
            },
        }
        stored = await persist_decoded_event(
            self.pool, "integration-provider", "6" * 64, 101,
            now, now, event, transaction,
        )
        self.assertTrue(stored)
        # Batch 13: a single provider view never materializes the
        # canonical delta; exact A=B equality does.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                   VALUES('integration-provider-b','integration-test-b',TRUE)
                   ON CONFLICT(provider_id) DO NOTHING""")
            single = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_event_balance_deltas
                   WHERE signature=$1 AND event_index=1""", "6" * 64)
        self.assertEqual(single, 0)
        stored_b = await persist_decoded_event(
            self.pool, "integration-provider-b", "6" * 64, 101,
            now, now, event, transaction,
        )
        self.assertTrue(stored_b)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT token_delta_raw,quote_mint,quote_delta_raw,balance_status,
                          transaction_fee_lamports,actor_paid_fee_lamports
                   FROM collector_event_balance_deltas WHERE signature=$1 AND event_index=1""",
                "6" * 64,
            )
        self.assertIsNotNone(row)
        self.assertEqual(int(row["token_delta_raw"]), 5_000_000)
        self.assertEqual(row["quote_mint"], "So11111111111111111111111111111111111111112")
        self.assertEqual(int(row["quote_delta_raw"]), -200_000_000)
        self.assertEqual(row["balance_status"], "complete")
        self.assertEqual(row["transaction_fee_lamports"], 5_000)
        self.assertEqual(row["actor_paid_fee_lamports"], 5_000)
        # Dispute: provider B re-decodes with a different delta;
        # canonical + flow are revoked in the same transaction.
        disputed = {
            "transaction": transaction["transaction"],
            "meta": {**transaction["meta"],
                     "postBalances": [700_000_000, 0]},
        }
        await persist_decoded_event(
            self.pool, "integration-provider-b", "6" * 64, 101,
            now, now, event, disputed,
        )
        async with self.pool.acquire() as conn:
            revoked = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_event_balance_deltas
                   WHERE signature=$1 AND event_index=1""", "6" * 64)
            flow_revoked = await conn.fetchval(
                """SELECT COUNT(*) FROM collector_capital_flow_events
                   WHERE signature=$1 AND event_index=1""", "6" * 64)
        self.assertEqual(revoked, 0)
        self.assertEqual(flow_revoked, 0)

    async def pair_device(self):
        code = secrets.token_urlsafe(32)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_pairing_codes(id,code_hash,scopes,expires_at)
                   VALUES($1,$2,$3,now()+interval '10 minutes')""",
                uuid.uuid4(), hash_secret(code), ["graph:read", "lab:read", "lab:write", "wallet:read", "market:read", "strategy:read", "strategy:control"],
            )
        response = await self.client.post(
            "/v1/device/pair", json={"pairing_code": code, "device_id": "integration-device"}
        )
        self.assertEqual(response.status, 200)
        return code, await response.json()

    async def test_pair_graph_stream_lab_sequence_refresh_and_revoke(self):
        code, paired = await self.pair_device()
        access = paired["access_token"]
        refresh = paired["refresh_token"]
        headers = {"Authorization": "Bearer " + access}
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_decoded_event_sources WHERE signature=$1 AND provider_id=$2",
                SIGNATURE, "integration-provider-b",
            )

        # Pairing codes are single-use.
        replay = await self.client.post(
            "/v1/device/pair", json={"pairing_code": code, "device_id": "second-device"}
        )
        self.assertEqual(replay.status, 401)

        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": "integration-provider",
            "SOLANA_PROVIDER_B_ID": "integration-provider-b",
        }):
            cursor_response = await self.client.get("/v1/graph/cursor", headers=headers)
            self.assertEqual(cursor_response.status, 200)
            cursor = (await cursor_response.json())["stream_cursor"]
            self.assertGreaterEqual(cursor, 1)

            graph_response = await self.client.get(
                "/v1/graph/neighborhood?entity_id=" + WALLET, headers=headers
            )
            self.assertEqual(graph_response.status, 200)
            graph = await graph_response.json()
            self.assertEqual(graph["entity"], WALLET)
            self.assertEqual(graph["stream_cursor"], cursor)
            self.assertEqual(graph["edges"][0]["relation"], "bought")
            self.assertTrue(any(
                evidence["signature"] == SIGNATURE
                for edge in graph["edges"] for evidence in edge["evidence"]
            ))

            graph_ws = await self.client.ws_connect(
                "/v1/graph/stream?after_id=0", headers=headers
            )
            graph_event = None
            for _ in range(10):
                candidate = await graph_ws.receive_json(timeout=3)
                if candidate.get("signature") == SIGNATURE:
                    graph_event = candidate
                    break
            self.assertIsNotNone(graph_event)
            self.assertEqual(graph_event["type"], "wallet.graph.edge")
            self.assertEqual(graph_event["from"], WALLET)
            self.assertGreater(graph_event["event_id"], 0)
            self.assertEqual(graph_event["stream_cursor"], graph_event["event_id"])
            self.assertEqual(graph_event["provider_agreement_count"], 1)
            self.assertFalse(graph_event["provider_quorum"])
            self.assertEqual(graph_event["evidence_status"], "single_provider_observation")
            self.assertNotIn("confidence", graph_event)

            # A second provider observation must arrive as a new cursor item and
            # upgrade the same logical event to a two-provider quorum.
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                       VALUES('integration-provider-b','integration-test-b',TRUE)
                       ON CONFLICT(provider_id) DO NOTHING"""
                )
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources
                       (signature,slot,event_index,program_id,provider_id,instruction_name,
                        relation,actor_wallet,mint,decoder_version,observed_at,account_map)
                       VALUES($1,100,0,$2,'integration-provider-b','buy','bought',$3,$4,
                              'integration-test-b',now(),'{}'::jsonb)
                       ON CONFLICT(provider_id,signature,event_index,program_id) DO NOTHING""",
                    SIGNATURE, PROGRAM, WALLET, MINT,
                )
            quorum_event = None
            for _ in range(10):
                candidate = await graph_ws.receive_json(timeout=3)
                if candidate.get("signature") == SIGNATURE and candidate.get("provider_quorum"):
                    quorum_event = candidate
                    break
            self.assertIsNotNone(quorum_event)
            self.assertEqual(quorum_event["provider_agreement_count"], 2)
            self.assertEqual(quorum_event["evidence_status"], "dual_provider_confirmed")
            self.assertGreater(quorum_event["event_id"], graph_event["event_id"])
            await graph_ws.close()
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM collector_decoded_event_sources WHERE signature=$1 AND provider_id=$2",
                SIGNATURE, "integration-provider-b",
            )

        # Consent is mandatory before a lab session exists.
        denied = await self.client.post(
            "/v1/lab/sessions",
            json={"mode": "synthetic", "build_version": "test", "consented_to_share": False},
            headers=headers,
        )
        self.assertEqual(denied.status, 403)

        created = await self.client.post(
            "/v1/lab/sessions",
            json={"mode": "synthetic", "build_version": "test", "consented_to_share": True},
            headers=headers,
        )
        self.assertEqual(created.status, 201)
        session_id = (await created.json())["session_id"]
        lab_ws = await self.client.ws_connect(
            "/v1/lab/sessions/" + session_id + "/ws", headers=headers
        )
        now = datetime.now(timezone.utc).isoformat()
        await lab_ws.send_json({
            "sequence_no": 0, "event_type": "session_started",
            "occurred_at": now, "payload": {"mode": "synthetic"},
        })
        self.assertEqual((await lab_ws.receive_json(timeout=3))["status"], "stored")
        await lab_ws.send_json({
            "sequence_no": 0, "event_type": "session_started",
            "occurred_at": now, "payload": {"mode": "synthetic"},
        })
        self.assertEqual((await lab_ws.receive_json(timeout=3))["status"], "duplicate")
        await lab_ws.send_json({
            "sequence_no": 2, "event_type": "lab_scenario",
            "occurred_at": now, "scenario": "creator_dump", "payload": {"expected": "block"},
        })
        gap = await lab_ws.receive_json(timeout=3)
        self.assertEqual(gap["error"], "sequence_gap")
        self.assertEqual(gap["expected_sequence_no"], 1)
        await lab_ws.send_json({
            "sequence_no": 1, "event_type": "lab_scenario",
            "occurred_at": now, "scenario": "creator_dump", "payload": {"expected": "block"},
        })
        self.assertEqual((await lab_ws.receive_json(timeout=3))["status"], "stored")
        await lab_ws.send_json({
            "sequence_no": 2, "event_type": "session_ended",
            "occurred_at": now, "payload": {"reason": "test"},
        })
        self.assertEqual((await lab_ws.receive_json(timeout=3))["status"], "stored")
        await lab_ws.close()

        events_response = await self.client.get(
            "/v1/lab/sessions/" + session_id + "/events?after_sequence=-1",
            headers=headers,
        )
        self.assertEqual(events_response.status, 200)
        events = (await events_response.json())["events"]
        self.assertEqual([event["sequence_no"] for event in events], [0, 1, 2])

        second_session = await self.client.post(
            "/v1/lab/sessions",
            json={"mode": "synthetic", "build_version": "test", "consented_to_share": True},
            headers=headers,
        )
        second_id = (await second_session.json())["session_id"]
        ended = await self.client.post(
            "/v1/lab/sessions/" + second_id + "/end", headers=headers, json={}
        )
        self.assertTrue((await ended.json())["ended"])

        refreshed = await self.client.post("/v1/device/refresh", json={"refresh_token": refresh})
        self.assertEqual(refreshed.status, 200)
        rotated = await refreshed.json()
        replay_refresh = await self.client.post("/v1/device/refresh", json={"refresh_token": refresh})
        self.assertEqual(replay_refresh.status, 401)

        revoked = await self.client.post(
            "/v1/device/revoke", json={"refresh_token": rotated["refresh_token"]}
        )
        self.assertTrue((await revoked.json())["revoked"])
        after_revoke = await self.client.get("/v1/graph/cursor", headers={
            "Authorization": "Bearer " + rotated["access_token"]
        })
        self.assertEqual(after_revoke.status, 401)


    async def test_pumpswap_quote_persists_and_is_exposed_on_graph(self):
        pool_address = "33333333333333333333333333333333"
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,program_id,decoder_version,completeness)
                   VALUES($1,$2,100,$3,'pumpswap-integration-test','complete')
                   ON CONFLICT(mint) DO NOTHING""",
                MINT, WALLET, PROGRAM,
            )
        snapshot = SimpleNamespace(
            mint=MINT, pool_address=pool_address, slot=101,
            provider_a_slot=100, provider_b_slot=101,
            pool=SimpleNamespace(
                index=0, virtual_quote_reserves=0, protocol_fees=0, creator_fees=0,
                is_mayhem_mode=False, is_cashback_coin=False,
            ),
            base_vault=SimpleNamespace(amount_raw=1_000_000),
            quote_vault=SimpleNamespace(amount_raw=10_000_000),
            base_mint_owner="Tokenkeg",
            base_mint_supply_raw=1_000_000_000, base_mint_decimals=6,
            base_transfer_fee=None, fee_rates=PumpFeeRates(100, 50, 30),
            fee_config_digest="a"*64, global_config_digest="b"*64,
            pool_digest="c"*64, base_vault_digest="d"*64,
            quote_vault_digest="e"*64, mint_digest="f"*64,
            fee_epoch=20,
            source_slots={"pool": {"provider_a": 100, "provider_b": 101}},
        )
        quote = quote_pumpswap_round_trip(
            snapshot, 1_000_000,
            buy_network_fee_raw=0, sell_network_fee_raw=0,
            buy_priority_fee_raw=0, sell_priority_fee_raw=0,
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=0, sell_rent_raw=0,
        )
        async with self.pool.acquire() as conn:
            quote_id = await persist_pumpswap_quote(conn, snapshot, quote)
            stored = await conn.fetchrow(
                "SELECT quote_payload,fee_provenance FROM pumpfun_pumpswap_quotes WHERE quote_id=$1",
                quote_id,
            )
            self.assertIsNotNone(stored)
            self.assertIsNotNone(await conn.fetchrow(
                "SELECT id FROM wallet_graph_edges WHERE from_entity_id=$1 AND to_entity_id=$2 AND relation='trades_in'",
                MINT, pool_address,
            ))
        _, paired = await self.pair_device()
        response = await self.client.get(
            "/v1/graph/neighborhood?entity_id=" + MINT,
            headers={"Authorization": "Bearer " + paired["access_token"]},
        )
        self.assertEqual(response.status, 200)
        graph = await response.json()
        self.assertTrue(any(
            edge["pumpswap_quote"] is not None
            and edge["pumpswap_quote"]["pool_address"] == pool_address
            for edge in graph["edges"]
        ))

    async def test_learner_snapshot_round_trips_and_rejects_invalid_documents(self):
        account_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','learner-snapshot-test') RETURNING account_id"""
        )
        document = {
            "version": 1,
            "last_edge_outcome_id": 41,
            "net_edge": {
                "version": 1,
                "total_recorded": 2,
                "last_closed_at_ms": 2000,
                "seen_position_ids": ["p-1", "p-2"],
                "buckets": [{
                    "regime": 2, "setup": 17, "consecutive_losses": 0,
                    "last_closed_at_ms": 2000,
                    "outcomes": [[1000, 0.02], [2000, 0.01]],
                }],
            },
            "indicator": {
                "version": 1,
                "last_closed_at_ms": 2000,
                "buckets": [{
                    "regime": 2, "setup": 17,
                    "weights": [0.01] * 16 + [0.001],
                    "samples": 2, "residual_mse": 0.001,
                    "last_closed_at_ms": 2000,
                    "seen_position_ids": ["p-1", "p-2"],
                }],
            },
        }

        def headers(method, path, body=b""):
            timestamp = str(int(time.time()))
            nonce = secrets.token_urlsafe(24)
            return {
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": internal_request_signature(
                    self.internal_secret, timestamp, nonce, method, path, body,
                ),
            }

        get_path = f"/internal/v1/paper/accounts/{account_id}/learner-snapshot"
        post_path = "/internal/v1/paper/learner-snapshot"
        try:
            missing = await self.client.get(get_path, headers=headers("GET", get_path))
            self.assertEqual(missing.status, 404)
            body = json.dumps({
                "account_id": str(account_id),
                "snapshot_json": json.dumps(document),
            }).encode()
            saved = await self.client.post(
                post_path, data=body, headers=headers("POST", post_path, body),
            )
            self.assertEqual(saved.status, 200)
            saved_payload = await saved.json()
            self.assertTrue(saved_payload["persisted"])
            self.assertEqual(saved_payload["recorded_count"], 2)
            self.assertEqual(saved_payload["last_edge_outcome_id"], 41)
            fetched = await self.client.get(get_path, headers=headers("GET", get_path))
            self.assertEqual(fetched.status, 200)
            payload = await fetched.json()
            self.assertEqual(payload["version"], 1)
            self.assertEqual(json.loads(payload["snapshot_json"]), document)
            self.assertEqual(payload["recorded_count"], 2)
            self.assertEqual(payload["last_edge_outcome_id"], 41)
            # A document whose stored streak disagrees with its outcomes
            # is rejected and leaves the stored snapshot untouched.
            tampered = copy.deepcopy(document)
            tampered["net_edge"]["buckets"][0]["consecutive_losses"] = 1
            body = json.dumps({
                "account_id": str(account_id),
                "snapshot_json": json.dumps(tampered),
            }).encode()
            rejected = await self.client.post(
                post_path, data=body, headers=headers("POST", post_path, body),
            )
            self.assertEqual(rejected.status, 400)
            fetched = await self.client.get(get_path, headers=headers("GET", get_path))
            self.assertEqual((await fetched.json())["recorded_count"], 2)
            # A newer snapshot overwrites the row.
            document["last_edge_outcome_id"] = 42
            body = json.dumps({
                "account_id": str(account_id),
                "snapshot_json": json.dumps(document),
            }).encode()
            saved = await self.client.post(
                post_path, data=body, headers=headers("POST", post_path, body),
            )
            self.assertEqual(saved.status, 200)
            fetched = await self.client.get(get_path, headers=headers("GET", get_path))
            self.assertEqual((await fetched.json())["last_edge_outcome_id"], 42)
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM paper_learner_snapshots WHERE account_id=$1", account_id
                )
                await conn.execute("DELETE FROM live_execution_controls WHERE account_id=$1", account_id)
                await conn.execute("DELETE FROM paper_accounts WHERE account_id=$1", account_id)

    async def test_strategy_input_exposes_reconciled_account_risk_and_unproven_bootstrap_cohort(self):
        account_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','strategy-input-cohort-test') RETURNING account_id"""
        )
        path = f"/internal/v1/market/{MINT}/strategy-input-evidence"
        timestamp = str(int(time.time()))
        nonce = secrets.token_urlsafe(24)
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, "GET", path, b"",
        )
        try:
            response = await self.client.get(
                path, params={"account_id": str(account_id)},
                headers={
                    "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                },
            )
            self.assertEqual(response.status, 200)
            payload = await response.json()
            self.assertEqual(payload["contract_id"], "pumppilot.strategy-input.v1")
            self.assertEqual(len(payload["evidence_digest"]), 64)
            self.assertEqual(payload["evidence_digest"], __import__("hashlib").sha256(
                __import__("json").dumps(
                    payload["components"], sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                ).encode("utf-8")
            ).hexdigest())
            self.assertTrue(payload["missing_components"])
            self.assertIn("missing_rust_completeness_fields", payload)
            self.assertIsInstance(payload["missing_rust_completeness_fields"], list)
            self.assertIn(
                "token_control.permanent_delegate",
                payload["missing_rust_completeness_fields"],
            )
            components = payload["components"]
            account_risk = components["account_risk_snapshot"]
            self.assertEqual(account_risk["status"], "available")
            self.assertAlmostEqual(float(account_risk["data"]["risk_fraction"]), 0.005)
            self.assertAlmostEqual(float(account_risk["data"]["stop_distance_fraction"]), 0.15)
            self.assertGreater(float(account_risk["data"]["equity_sol"]), 0)
            cohort = components["strategy_cohort"]
            self.assertEqual(cohort["status"], "available")
            self.assertEqual(cohort["data"]["cohort"], "unproven")
            self.assertEqual(cohort["data"]["closed_trades"], 0)
            self.assertFalse(payload["entry_authorization_supported"])
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute("DELETE FROM live_execution_controls WHERE account_id=$1", account_id)
                await conn.execute("DELETE FROM paper_accounts WHERE account_id=$1", account_id)

if __name__ == "__main__":
    unittest.main()


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class MuseResearchBridgeIntegrationTests(unittest.IsolatedAsyncioTestCase):
    """The bridge uses its own HMAC secret and serves bounded read-only views."""

    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
        self.account_id = uuid.uuid4()
        self.paper_secret = "paper-bridge-test-secret-" + ("p" * 40)
        self.research_secret = "research-bridge-test-secret-" + ("r" * 40)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO paper_accounts(account_id,account_mode,label)
                   VALUES($1,'research','Muse bridge integration test')""",
                self.account_id,
            )
        app = create_app(
            self.pool, JWT_SECRET, self.paper_secret, "", "",
            self.research_secret, str(self.account_id),
        )
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        if hasattr(self, "client"):
            await self.client.close()
        if hasattr(self, "pool"):
            async with self.pool.acquire() as conn:
                # The account bootstrap trigger creates a LIVE control row;
                # remove this test-owned child before deleting the account.
                await conn.execute(
                    "DELETE FROM live_execution_controls WHERE account_id=$1",
                    self.account_id,
                )
                await conn.execute(
                    "DELETE FROM paper_accounts WHERE account_id=$1", self.account_id,
                )
            await self.pool.close()

    def _headers(self, signed_path, nonce=None):
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        nonce = nonce or uuid.uuid4().hex
        signature = internal_request_signature(
            self.research_secret, timestamp, nonce, "GET", signed_path, b"",
        )
        return {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }

    async def test_authenticated_research_endpoints_return_only_scoped_data(self):
        account = str(self.account_id)
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        query = f"account_id={account}&from_ms={now_ms - 60000}&to_ms={now_ms}"
        for endpoint in ("health", "capabilities"):
            response = await self.client.get(
                f"/research/v1/{endpoint}",
                headers=self._headers(f"/research/v1/{endpoint}"),
            )
            self.assertEqual(response.status, 200)
        for endpoint in ("metrics", "opportunities", "trades", "data-quality"):
            path = f"/research/v1/{endpoint}?{query}"
            response = await self.client.get(path, headers=self._headers(path))
            self.assertEqual(response.status, 200, await response.text())
            payload = await response.json()
            self.assertEqual(payload["chain_id"], "solana-mainnet")
            self.assertEqual(payload["account_id"], account)

    async def test_bridge_rejects_non_allow_listed_account(self):
        other = str(uuid.uuid4())
        path = f"/research/v1/metrics?account_id={other}"
        response = await self.client.get(path, headers=self._headers(path))
        self.assertEqual(response.status, 403)

    async def test_bridge_binds_query_string_to_hmac(self):
        allowed_path = f"/research/v1/metrics?account_id={self.account_id}"
        altered_path = f"/research/v1/metrics?account_id={uuid.uuid4()}"
        response = await self.client.get(
            altered_path, headers=self._headers(allowed_path),
        )
        self.assertEqual(response.status, 401)

    async def test_bridge_rejects_replayed_nonce(self):
        path = "/research/v1/health"
        headers = self._headers(path)
        first = await self.client.get(path, headers=headers)
        second = await self.client.get(path, headers=headers)
        self.assertEqual(first.status, 200)
        self.assertEqual(second.status, 401)

    async def test_bridge_is_disabled_without_a_separate_allow_listed_identity(self):
        disabled_app = create_app(self.pool, JWT_SECRET)
        disabled_client = TestClient(TestServer(disabled_app))
        await disabled_client.start_server()
        try:
            response = await disabled_client.get("/research/v1/health")
            self.assertEqual(response.status, 503)
        finally:
            await disabled_client.close()
