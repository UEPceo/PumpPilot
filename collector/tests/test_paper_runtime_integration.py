import asyncio
import json
import os
import time
import unittest
import uuid
from unittest.mock import patch
from datetime import datetime, timezone
from decimal import Decimal

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.api import create_app, _runtime_calibration_status
from collector.paper_ledger import create_paper_account
from collector.auth import internal_request_signature
from collector.decoder import b58encode
from collector.onchain_flows import MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL
from collector.gecko_ohlcv import MIN_REQUEST_INTERVAL_SECONDS, claim_next_pair, reserve_global_request_slot
from collector.pumpfun_curve_quotes import CurveState, persist_quote, PUMP_PROGRAM_ID

DATABASE_URL = integration_database_url()
JWT_SECRET = "runtime-integration-jwt-secret-" + ("j" * 40)
INTERNAL_SECRET = "runtime-integration-hmac-secret-" + ("h" * 40)


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class PaperRuntimeApiIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(
            self.pool, "validated", "internal runtime integration account"
        )
        self._old_provider_a = os.environ.get("SOLANA_PROVIDER_A_ID")
        self._old_provider_b = os.environ.get("SOLANA_PROVIDER_B_ID")
        self.provider_a = f"runtime-a-{self.account_id.hex}"
        self.provider_b = f"runtime-b-{self.account_id.hex}"
        os.environ["SOLANA_PROVIDER_A_ID"] = self.provider_a
        os.environ["SOLANA_PROVIDER_B_ID"] = self.provider_b
        async with self.pool.acquire() as conn:
            for provider_id in (self.provider_a, self.provider_b):
                await conn.execute(
                    """INSERT INTO collector_feeds(
                         provider_id,endpoint_label,enabled,connected,integrity_blocked,
                         last_heartbeat_at,last_slot
                       ) VALUES($1,$1,TRUE,TRUE,FALSE,now(),1000)
                       ON CONFLICT(provider_id) DO UPDATE SET enabled=TRUE,connected=TRUE,
                         integrity_blocked=FALSE,last_heartbeat_at=now(),
                         last_slot=EXCLUDED.last_slot""",
                    provider_id,
                )
            await conn.execute(
                """INSERT INTO runtime_learning_calibration
                   (id,started_at,min_duration_seconds,required_decoded_events,
                    required_graph_edges,required_curve_quotes,required_market_snapshots,completed_at)
                   VALUES(1,now()-interval '2 days',3600,1,1,1,1,now())
                   ON CONFLICT(id) DO UPDATE SET
                     started_at=EXCLUDED.started_at,min_duration_seconds=EXCLUDED.min_duration_seconds,
                     required_decoded_events=EXCLUDED.required_decoded_events,
                     required_graph_edges=EXCLUDED.required_graph_edges,
                     required_curve_quotes=EXCLUDED.required_curve_quotes,
                     required_market_snapshots=EXCLUDED.required_market_snapshots,
                     completed_at=EXCLUDED.completed_at"""
            )
        self.calibration_mint = b58encode(uuid.uuid4().bytes * 2)
        calibration_creator = b58encode(uuid.uuid4().bytes * 2)
        self.calibration_signature = uuid.uuid4().hex * 2
        self.calibration_wallet = b58encode(uuid.uuid4().bytes * 2)
        calibration_now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,program_id,decoder_version,completeness)
                   VALUES($1,$2,123,$3,'runtime-calibration-test','complete')
                   ON CONFLICT(mint) DO NOTHING""",
                self.calibration_mint, calibration_creator, PUMP_PROGRAM_ID,
            )
            await conn.execute(
                """INSERT INTO collector_decoded_events(
                     signature,slot,event_index,program_id,instruction_name,relation,
                     actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                   VALUES($1,123,0,$2,'buy','bought',$3,$4,$5,$6,'runtime-calibration-test','{}'::jsonb)""",
                self.calibration_signature, PUMP_PROGRAM_ID, self.calibration_wallet,
                self.calibration_mint, self.provider_a, calibration_now,
            )
            for provider_id in (self.provider_a, self.provider_b):
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources(
                         signature,slot,event_index,program_id,provider_id,instruction_name,
                         relation,actor_wallet,mint,decoder_version,observed_at,account_map)
                       VALUES($1,123,0,$2,$3,'buy','bought',$4,$5,'runtime-calibration-test',$6,'{}'::jsonb)""",
                    self.calibration_signature, PUMP_PROGRAM_ID, provider_id,
                    self.calibration_wallet, self.calibration_mint, calibration_now,
                )
            for entity_id, kind in ((self.calibration_wallet, "wallet"), (self.calibration_mint, "token")):
                await conn.execute(
                    """INSERT INTO wallet_graph_nodes(
                         entity_id,entity_kind,label,first_seen_at,last_seen_at,label_source)
                       VALUES($1,$2,$1,$3,$3,'runtime-calibration-test')
                       ON CONFLICT(entity_id) DO NOTHING""",
                    entity_id, kind, calibration_now,
                )
            edge_id = await conn.fetchval(
                """INSERT INTO wallet_graph_edges(
                     from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,'bought',$3,$3,1,0.9)
                   ON CONFLICT(from_entity_id,to_entity_id,relation)
                   DO UPDATE SET last_seen_at=EXCLUDED.last_seen_at
                   RETURNING id""",
                self.calibration_wallet, self.calibration_mint, calibration_now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_evidence(
                     edge_id,provider_id,signature,slot,event_index,program_id,
                     observed_at,confidence,note)
                   VALUES($1,$2,$3,123,0,$5,$4,0.9,'runtime calibration fixture')
                   ON CONFLICT(signature,event_index,program_id,provider_id)
                     WHERE program_id IS NOT NULL DO NOTHING""",
                edge_id, self.provider_a, self.calibration_signature, calibration_now,
                PUMP_PROGRAM_ID,
            )
            await conn.execute(
                """INSERT INTO collector_market_snapshots(
                     token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                     observed_at,source,raw_payload)
                   VALUES($1,'runtime-calibration-pair',TRUE,1.0,5000,$2,'dexscreener','{}'::jsonb)""",
                self.calibration_mint, calibration_now,
            )
        self.calibration_curve = b58encode(uuid.uuid4().bytes * 2)
        await persist_quote(
            self.pool,
            CurveState(
                mint=self.calibration_mint, address=self.calibration_curve, slot=123,
                virtual_token_reserves=1_000_000_000_000,
                virtual_quote_reserves=30_000_000_000,
                real_token_reserves=800_000_000_000,
                real_quote_reserves=1_000_000_000,
                token_total_supply=1_000_000_000_000_000,
                complete=False, creator=calibration_creator, quote_mint=None,
            ),
            Decimal("0.1"),
        )
        self.client = TestClient(TestServer(
            create_app(self.pool, JWT_SECRET, INTERNAL_SECRET)
        ))
        await self.client.start_server()
        self.key = f"runtime-paper-{self.account_id}"

    async def asyncTearDown(self):
        await self.client.close()
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_localnet_candidate_intents WHERE account_id=$1", self.account_id)
            await conn.execute("DELETE FROM paper_strategy_observations WHERE account_id=$1", self.account_id)
            await conn.execute("DELETE FROM wallet_graph_evidence WHERE signature=$1", self.calibration_signature)
            await conn.execute("DELETE FROM collector_decoded_event_sources WHERE signature=$1", self.calibration_signature)
            await conn.execute("DELETE FROM collector_decoded_events WHERE signature=$1", self.calibration_signature)
            await conn.execute(
                """DELETE FROM wallet_graph_edges
                   WHERE (from_entity_id=$1 AND to_entity_id=$2 AND relation='bought')
                      OR (from_entity_id=$2 AND to_entity_id=$3 AND relation='trades_in')""",
                self.calibration_wallet, self.calibration_mint, self.calibration_curve,
            )
            await conn.execute(
                "DELETE FROM wallet_graph_nodes WHERE entity_id=ANY($1::text[])",
                [self.calibration_wallet, self.calibration_mint, self.calibration_curve],
            )
            await conn.execute("DELETE FROM pumpfun_curve_quotes WHERE mint=$1", self.calibration_mint)
            await conn.execute("DELETE FROM collector_market_snapshots WHERE token_mint=$1", self.calibration_mint)
            await conn.execute("DELETE FROM token_launches WHERE mint=$1", self.calibration_mint)
            await conn.execute(
                "DELETE FROM collector_decoded_event_sources WHERE provider_id=ANY($1::text[])",
                [self.provider_a, self.provider_b],
            )
            await conn.execute(
                "DELETE FROM collector_feeds WHERE provider_id=ANY($1::text[])",
                [self.provider_a, self.provider_b],
            )
        await self.pool.close()
        if self._old_provider_a is None:
            os.environ.pop("SOLANA_PROVIDER_A_ID", None)
        else:
            os.environ["SOLANA_PROVIDER_A_ID"] = self._old_provider_a
        if self._old_provider_b is None:
            os.environ.pop("SOLANA_PROVIDER_B_ID", None)
        else:
            os.environ["SOLANA_PROVIDER_B_ID"] = self._old_provider_b

    def signed_headers(self, method, path, body=b"", nonce=None):
        timestamp = str(int(time.time()))
        nonce = nonce or f"runtime-nonce-{uuid.uuid4().hex}"
        signature = internal_request_signature(
            INTERNAL_SECRET, timestamp, nonce, method, path, body
        )
        return {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }

    def localnet_observation_payload(self, mint, observation_id, pool_address, route_slot, observed_at_ms, quote_input_raw,
                                     base_mint_owner="TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                                     buy_transfer_fee_raw=0, sell_transfer_fee_raw=0):
        gross = 200_000_000
        received = gross - buy_transfer_fee_raw
        return {
            "account_id": str(self.account_id),
            "observation_id": observation_id,
            "mint": mint,
            "decision": {
                "action": "EnterPaper", "score": 82, "research_mode": False,
                "stages_passed": 7, "stages_total": 7, "reasons": [],
            },
            "evidence": {
                "pumpfun_pumpswap_quote": {
                    "source": "pumpfun_pumpswap_dual_rpc",
                    "pool_address": pool_address,
                    "slot": route_slot,
                    "quote_input_raw": str(quote_input_raw),
                    "quote": {
                        "quote_input_raw": 100_000_000,
                        "costs_complete": True,
                        "buy_base_gross_raw": gross,
                        "buy_transfer_fee_raw": buy_transfer_fee_raw,
                        "base_received_raw": received,
                        "sell_transfer_fee_raw": sell_transfer_fee_raw,
                        "base_delivered_to_pool_raw": received - sell_transfer_fee_raw,
                        "sell_quote_net_raw": 80_000_000,
                    },
                    "fee_provenance": {
                        "base_mint_owner": base_mint_owner,
                        "provider_a_slot": route_slot,
                        "provider_b_slot": route_slot,
                    },
                    "observed_at_ms": observed_at_ms,
                },
                "model_only": True,
                "live_execution_authorized": False,
            },
            "engine_version": "localnet-intent-test",
            "observed_at_ms": observed_at_ms,
        }

    def localnet_intent_payload(self, mint, observation_id, pool_address, route_slot, observed_at_ms, quote_input_raw,
                                minimum_buy_token_raw=200_000_000):
        envelope = json.dumps({
            "schema_version": 1,
            "mint": mint,
            "generated_at_ms": observed_at_ms,
            "parts": {},
            "provenance": [],
        }, separators=(",", ":"))
        import hashlib
        return {
            "account_id": str(self.account_id),
            "observation_id": observation_id,
            "mint": mint,
            "idempotency_key": "localnet-intent-test-" + observation_id,
            "strategy_input_digest": hashlib.sha256(envelope.encode("utf-8")).hexdigest(),
            "strategy_input_envelope": envelope,
            "route_venue": "pumpswap",
            "pool_address": pool_address,
            "bonding_curve_address": None,
            "route_slot": route_slot,
            "route_observed_at_ms": observed_at_ms,
            "quote_input_raw": quote_input_raw,
            "pumpswap_assessment": {
                "venue": "pumpswap",
                "pool_address": pool_address,
                "slot": route_slot,
                "observed_at_ms": observed_at_ms,
                "quote_input_raw": quote_input_raw,
                "buy_token_amount_raw": 200_000_000,
                "minimum_buy_token_raw": minimum_buy_token_raw,
                "minimum_sell_quote_raw": 80_000_000,
                "quote_age_ms": 0,
                "costs_complete": True,
                "round_trip_cost_fraction": 0.12,
                "quote_model_eligible": True,
                "route_identity_verified": True,
            },
        }

    def entry_body(self):
        return {
            "account_id": str(self.account_id),
            "decision": {
                "action": "EnterPaper", "score": 86, "research_mode": False,
                "stages_passed": 7, "stages_total": 7, "reasons": [],
            },
            "evidence": {
                "provider_agreement_coverage_pct": 100.0,
                "provider_count": 2, "slot_gap_detected": False, "synthetic": True,
                "adaptive_edge": {"regime": 2, "setup": 17},
            },
            "request": {
                "idempotency_key": self.key, "mint": "synthetic-runtime-mint",
                "entry_quote_price": "1.25", "quote_age_ms": 100,
            },
            "fill": {
                "filled_size_sol": "0.05", "token_quantity": "0.0398",
                "effective_price": "1.255", "fee_sol": "0.00005",
                "slippage_fraction": "0.004", "partial": False,
            },
            "position": {
                "position_id": self.key, "remaining_token_quantity": "0.0398",
                "remaining_cost_basis_sol": "0.05005", "realized_net_pnl_sol": "0",
            },
            "engine_version": "runtime-integration-test",
        }

    async def post_signed_json(self, path, payload, nonce=None):
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers = self.signed_headers("POST", path, raw, nonce)
        headers["Content-Type"] = "application/json"
        return await self.client.post(path, data=raw, headers=headers), headers, raw

    async def test_localnet_intent_is_idempotent_and_creates_no_fill_or_position(self):
        mint = b58encode(uuid.uuid4().bytes * 2)
        pool_address = b58encode(uuid.uuid4().bytes * 2)
        observation_id = "localnet-observation-" + uuid.uuid4().hex
        route_slot = 456
        observed_at_ms = int(time.time() * 1000)
        observation = self.localnet_observation_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
        )
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", observation)
        self.assertEqual(response.status, 201, await response.text())

        diagnostics_path = "/internal/v1/paper/candidate-diagnostics"
        diagnostics_headers = self.signed_headers("GET", diagnostics_path, b"")
        diagnostics_response = await self.client.get(
            diagnostics_path + f"?account_id={self.account_id}&mint={mint}&limit=5",
            headers=diagnostics_headers,
        )
        self.assertEqual(diagnostics_response.status, 200, await diagnostics_response.text())
        before_intent = await diagnostics_response.json()
        self.assertEqual(before_intent["count"], 1)
        self.assertFalse(before_intent["items"][0]["localnet_intent"]["queued"])
        self.assertEqual(before_intent["items"][0]["localnet_intent"]["status"], "not_queued")
        self.assertFalse(before_intent["items"][0]["live_execution_authorized"])

        intent = self.localnet_intent_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
        )
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent,
        )
        self.assertEqual(response.status, 201, await response.text())
        created = await response.json()
        self.assertTrue(created["persisted"])
        self.assertFalse(created["idempotent_replay"])

        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent,
        )
        self.assertEqual(response.status, 200, await response.text())
        replay = await response.json()
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(replay["intent_id"], created["intent_id"])

        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT status,route_venue,pool_address,strategy_input_digest,
                          route_fingerprint_sha256
                   FROM paper_localnet_candidate_intents WHERE intent_id=$1""",
                uuid.UUID(created["intent_id"]),
            )
            fills = await conn.fetchval(
                """SELECT count(*) FROM paper_fills f
                   JOIN paper_positions p ON p.position_id=f.position_id
                   WHERE p.account_id=$1""", self.account_id,
            )
            positions = await conn.fetchval(
                "SELECT count(*) FROM paper_positions WHERE account_id=$1", self.account_id,
            )
            decisions = await conn.fetchval(
                "SELECT count(*) FROM paper_decisions WHERE account_id=$1", self.account_id,
            )
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["route_venue"], "pumpswap")
        self.assertEqual(row["pool_address"], pool_address)
        self.assertEqual(len(row["strategy_input_digest"].strip()), 64)
        self.assertEqual(len(row["route_fingerprint_sha256"].strip()), 64)
        self.assertEqual((fills, positions, decisions), (0, 0, 0))

        # The observation is immutable and predates intent creation. The
        # diagnostic read model must join the durable, later-changing intent row.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_localnet_candidate_intents
                   SET status='failed',last_error='fixture_worker_failure'
                   WHERE intent_id=$1""",
                uuid.UUID(created["intent_id"]),
            )
        diagnostics_path = "/internal/v1/paper/candidate-diagnostics"
        diagnostics_headers = self.signed_headers("GET", diagnostics_path, b"")
        diagnostics_response = await self.client.get(
            diagnostics_path + f"?account_id={self.account_id}&mint={mint}&limit=5",
            headers=diagnostics_headers,
        )
        self.assertEqual(diagnostics_response.status, 200, await diagnostics_response.text())
        diagnostics = await diagnostics_response.json()
        self.assertEqual(diagnostics["count"], 1)
        item = diagnostics["items"][0]
        self.assertEqual(item["observation_id"], observation_id)
        self.assertTrue(item["localnet_intent"]["queued"])
        self.assertEqual(item["localnet_intent"]["status"], "failed")
        self.assertTrue(item["localnet_intent"]["has_error"])
        self.assertFalse(item["localnet_intent"]["is_fill"])
        self.assertFalse(item["live_execution_authorized"])

    async def test_token2022_localnet_intent_with_transfer_fee_is_persisted(self):
        # Batch 51: a Token-2022 mint with a real transfer fee (1% buy,
        # 1% sell) and internally consistent quote arithmetic must be
        # admitted by the intent API; the same evidence with broken
        # arithmetic must still 409.
        mint = b58encode(uuid.uuid4().bytes * 2)
        pool_address = b58encode(uuid.uuid4().bytes * 2)
        observation_id = "localnet-observation-2022-" + uuid.uuid4().hex
        route_slot = 789
        observed_at_ms = int(time.time() * 1000)
        observation = self.localnet_observation_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
            base_mint_owner="TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
            buy_transfer_fee_raw=2_000_000, sell_transfer_fee_raw=1_980_000,
        )
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", observation)
        self.assertEqual(response.status, 201, await response.text())

        intent = self.localnet_intent_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
            minimum_buy_token_raw=198_000_000,
        )
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent,
        )
        self.assertEqual(response.status, 201, await response.text())
        created = await response.json()
        self.assertTrue(created["persisted"])
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT status,buy_token_amount_raw,minimum_buy_token_raw
                   FROM paper_localnet_candidate_intents WHERE intent_id=$1""",
                uuid.UUID(created["intent_id"]),
            )
        self.assertEqual(row["status"], "queued")
        self.assertEqual(int(row["buy_token_amount_raw"]), 200_000_000)
        self.assertEqual(int(row["minimum_buy_token_raw"]), 198_000_000)

        # Broken arithmetic: the buy fee is charged but base_received was
        # not reduced by it. The observation persists (evidence is
        # immutable), but the intent must be rejected.
        mint2 = b58encode(uuid.uuid4().bytes * 2)
        observation_id2 = "localnet-observation-2022-bad-" + uuid.uuid4().hex
        bad = self.localnet_observation_payload(
            mint2, observation_id2, pool_address, route_slot, observed_at_ms, 100_000_000,
            base_mint_owner="TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
            buy_transfer_fee_raw=2_000_000, sell_transfer_fee_raw=0,
        )
        bad["evidence"]["pumpfun_pumpswap_quote"]["quote"]["base_received_raw"] = 200_000_000
        bad["evidence"]["pumpfun_pumpswap_quote"]["quote"]["base_delivered_to_pool_raw"] = 200_000_000
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", bad)
        self.assertEqual(response.status, 201, await response.text())
        intent2 = self.localnet_intent_payload(
            mint2, observation_id2, pool_address, route_slot, observed_at_ms, 100_000_000,
        )
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent2,
        )
        self.assertEqual(response.status, 409, await response.text())

    async def test_pump_curve_localnet_intent_is_persisted_with_typed_route(self):
        mint = b58encode(uuid.uuid4().bytes * 2)
        curve_address = b58encode(uuid.uuid4().bytes * 2)
        observation_id = "pump-curve-observation-" + uuid.uuid4().hex
        route_slot = 987
        observed_at_ms = int(time.time() * 1000)
        quote_input = 100_000_000
        net_quote = {
            "venue": "pump_bonding_curve",
            "quote_input_lamports": quote_input,
            "buy_tokens_gross_raw": 200_000_000,
            "tokens_received_raw": 199_000_000,
            "tokens_delivered_to_curve_raw": 198_000_000,
            "sell_quote_net_lamports": 80_000_000,
            "execution_ready": False,
            "chain_costs": {"complete": False, "execution_costs_complete": False},
        }
        route = {
            "source": "pumpfun_bonding_curve_onchain_rpc",
            "curve_address": curve_address,
            "slot": route_slot,
            "quote_size_lamports": quote_input,
            "provider_quorum": True,
            "fee_schedule_complete": True,
            "execution_ready": False,
            "observed_at_ms": observed_at_ms,
            "net_quote": net_quote,
        }
        observation = {
            "account_id": str(self.account_id),
            "observation_id": observation_id,
            "mint": mint,
            "decision": {
                "action": "EnterPaperResearch", "score": 82, "research_mode": True,
                "stages_passed": 7, "stages_total": 7, "reasons": [],
            },
            "evidence": {"pumpfun_curve_quote": route, "live_execution_authorized": False},
            "engine_version": "pump-curve-localnet-test",
            "observed_at_ms": observed_at_ms,
        }
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", observation)
        self.assertEqual(response.status, 201, await response.text())

        envelope = json.dumps({
            "schema_version": 1, "mint": mint, "generated_at_ms": observed_at_ms,
            "parts": {}, "provenance": [],
        }, separators=(",", ":"))
        import hashlib
        assessment = {
            "venue": "pump_bonding_curve",
            "curve_address": curve_address,
            "slot": route_slot,
            "observed_at_ms": observed_at_ms,
            "quote_input_lamports": quote_input,
            "buy_tokens_gross_raw": 200_000_000,
            "tokens_received_raw": 199_000_000,
            "tokens_delivered_to_curve_raw": 198_000_000,
            "sell_quote_net_lamports": 80_000_000,
            "quote_age_ms": 0,
            "fee_schedule_complete": True,
            "provider_quorum": True,
            "execution_ready": False,
            "chain_costs": {"complete": False},
        }
        intent = {
            "account_id": str(self.account_id),
            "observation_id": observation_id,
            "mint": mint,
            "idempotency_key": "pump-curve-intent-" + observation_id,
            "strategy_input_digest": hashlib.sha256(envelope.encode("utf-8")).hexdigest(),
            "strategy_input_envelope": envelope,
            "route_venue": "pump",
            "pool_address": None,
            "bonding_curve_address": curve_address,
            "route_slot": route_slot,
            "route_observed_at_ms": observed_at_ms,
            "quote_input_raw": quote_input,
            "pump_curve_assessment": assessment,
        }
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent,
        )
        self.assertEqual(response.status, 201, await response.text())
        created = await response.json()
        self.assertTrue(created["persisted"])
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT route_venue,pool_address,bonding_curve_address,
                          buy_token_amount_raw,minimum_buy_token_raw,minimum_sell_quote_raw
                   FROM paper_localnet_candidate_intents WHERE intent_id=$1""",
                uuid.UUID(created["intent_id"]),
            )
        self.assertEqual(row["route_venue"], "pump")
        self.assertIsNone(row["pool_address"])
        self.assertEqual(row["bonding_curve_address"], curve_address)
        self.assertEqual(row["buy_token_amount_raw"], 200_000_000)
        self.assertEqual(row["minimum_buy_token_raw"], 199_000_000)
        self.assertEqual(row["minimum_sell_quote_raw"], 80_000_000)

    async def test_localnet_intent_rejects_superseded_watch_observation(self):
        mint = b58encode(uuid.uuid4().bytes * 2)
        pool_address = b58encode(uuid.uuid4().bytes * 2)
        observation_id = "localnet-observation-" + uuid.uuid4().hex
        route_slot = 789
        observed_at_ms = int(time.time() * 1000)
        observation = self.localnet_observation_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
        )
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", observation)
        self.assertEqual(response.status, 201, await response.text())
        newer = dict(observation)
        newer["observation_id"] = observation_id + "-newer"
        newer["decision"] = {
            "action": "Watch", "score": 20, "research_mode": False,
            "stages_passed": 1, "stages_total": 7, "reasons": ["newer_watch"],
        }
        await asyncio.sleep(0.01)
        newer["observed_at_ms"] = int(time.time() * 1000)
        response, _, _ = await self.post_signed_json("/internal/v1/paper/observation", newer)
        self.assertEqual(response.status, 201, await response.text())
        intent = self.localnet_intent_payload(
            mint, observation_id, pool_address, route_slot, observed_at_ms, 100_000_000,
        )
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/localnet-candidate-intent", intent,
        )
        self.assertEqual(response.status, 409)
        self.assertIn("strategy_observation_superseded", await response.text())

    async def test_pump_curve_quote_creates_pool_node_and_graph_edge(self):
        mint = b58encode(bytes([9] * 32))
        creator = b58encode(bytes([8] * 32))
        curve = b58encode(bytes([7] * 32))
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,program_id,decoder_version,completeness)
                   VALUES($1,$2,100,$3,'integration-test','complete')
                   ON CONFLICT(mint) DO NOTHING""",
                mint, creator, PUMP_PROGRAM_ID,
            )
        state = CurveState(
            mint=mint, address=curve, slot=123,
            virtual_token_reserves=1_000_000_000_000,
            virtual_quote_reserves=30_000_000_000,
            real_token_reserves=800_000_000_000,
            real_quote_reserves=1_000_000_000,
            token_total_supply=1_000_000_000_000_000,
            complete=False, creator=creator, quote_mint=None,
        )
        await persist_quote(self.pool, state, Decimal("0.1"), fee_evidence_error="provider_disagreement")
        async with self.pool.acquire() as conn:
            edge = await conn.fetchrow(
                """SELECT relation,event_count,confidence FROM wallet_graph_edges
                   WHERE from_entity_id=$1 AND to_entity_id=$2""", mint, curve
            )
            pool_kind = await conn.fetchval(
                "SELECT entity_kind FROM wallet_graph_nodes WHERE entity_id=$1", curve
            )
            quote_count = await conn.fetchval(
                "SELECT count(*) FROM pumpfun_curve_quotes WHERE mint=$1", mint
            )
            fee_error = await conn.fetchval(
                "SELECT fee_evidence_error FROM pumpfun_curve_quotes WHERE mint=$1 ORDER BY observed_at DESC LIMIT 1",
                mint,
            )
        self.assertIsNotNone(edge)
        self.assertEqual(edge["relation"], "trades_in")
        self.assertEqual(edge["event_count"], 0)
        self.assertGreaterEqual(edge["confidence"], 0.9)
        self.assertEqual(pool_kind, "pool")
        self.assertEqual(quote_count, 1)
        self.assertEqual(fee_error, "provider_disagreement")

    async def test_paper_entry_is_locked_until_first_open_calibration_is_complete(self):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM runtime_learning_calibration WHERE id=1")
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/entry", self.entry_body()
        )
        self.assertEqual(response.status, 409)
        payload = await response.json()
        self.assertEqual(payload["error"], "learning_calibration_locked")

    async def test_research_paper_entry_is_allowed_during_first_open_calibration(self):
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM runtime_learning_calibration WHERE id=1")
        research_account_id = await create_paper_account(
            self.pool, "research", "calibration research entry integration account"
        )
        payload = self.entry_body()
        payload["account_id"] = str(research_account_id)
        payload["decision"]["action"] = "EnterPaperResearch"
        payload["decision"]["research_mode"] = True
        payload["request"]["idempotency_key"] = f"research-runtime-{research_account_id}"
        payload["position"]["position_id"] = f"research-runtime-{research_account_id}"
        response, _, _ = await self.post_signed_json(
            "/internal/v1/paper/entry", payload
        )
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertFalse(result["replayed"])
        self.assertEqual(result["status"], "filled")
        async with self.pool.acquire() as conn:
            mode = await conn.fetchval(
                "SELECT account_mode FROM paper_accounts WHERE account_id=$1",
                research_account_id,
            )
            fills = await conn.fetchval(
                "SELECT count(*) FROM paper_fills WHERE position_id=$1",
                f"research-runtime-{research_account_id}",
            )
        self.assertEqual(mode, "research")
        self.assertEqual(fills, 1)

    async def test_gecko_global_request_slots_are_durable_and_spaced(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_provider_rate_limits
                   SET next_request_at=now() WHERE provider='geckoterminal'"""
            )
        first = await reserve_global_request_slot(self.pool)
        second = await reserve_global_request_slot(self.pool)
        spacing = (second-first).total_seconds()
        self.assertGreaterEqual(spacing, MIN_REQUEST_INTERVAL_SECONDS - 0.001)
        async with self.pool.acquire() as conn:
            stored = await conn.fetchval(
                """SELECT next_request_at FROM collector_provider_rate_limits
                   WHERE provider='geckoterminal'"""
            )
        self.assertGreaterEqual((stored-second).total_seconds(), MIN_REQUEST_INTERVAL_SECONDS - 0.001)

    async def test_gecko_claims_recent_launch_pool_before_any_paper_decision(self):
        mint = b58encode(bytes([3] * 32))
        pair = "FreshLaunchPool111"
        provider = "launch-queue-test-provider"
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_feeds(provider_id,endpoint_label,enabled)
                   VALUES($1,'integration-test',TRUE) ON CONFLICT(provider_id) DO NOTHING""",
                provider,
            )
            await conn.execute(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                   VALUES($1,100,0,'PumpProgram','create','created',$2,$3,$4,$5,'test', '{}'::jsonb)""",
                "launch-signature-" + mint, b58encode(bytes([4] * 32)), mint, provider, now,
            )
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                    observed_at,raw_payload)
                   VALUES($1,$2,TRUE,0.00001,25000,$3,'{}'::jsonb)""",
                mint, pair, now,
            )
        claimed = await claim_next_pair(self.pool)
        self.assertEqual(claimed, (mint, pair))

    async def test_gecko_refreshes_active_candidate_after_last_swap_ages_out(self):
        mint = b58encode(bytes([6] * 32))
        pair = "ActiveCandidatePool111"
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            # Mature launch (45 min): tier-2 OHLCV refresh only serves
            # awaiting candidates that can reach the 35-candle gate.
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,created_at,program_id,
                    decoder_version,completeness)
                   VALUES($1,'creator',124,$2,$3,'test','complete')
                   ON CONFLICT(mint) DO UPDATE SET created_at=EXCLUDED.created_at""",
                mint, now - __import__("datetime").timedelta(minutes=45),
                PUMP_PROGRAM_ID,
            )
            await conn.execute(
                """INSERT INTO paper_candidate_queue
                   (mint,last_seen_at,candidate_state,preselection_score,
                    missing_evidence,readiness_evidence,updated_at)
                   VALUES($1,$2,'awaiting_evidence',75,
                          '["ohlcv_history"]'::jsonb,'{}'::jsonb,$3)
                   ON CONFLICT(mint) DO UPDATE SET
                     last_seen_at=EXCLUDED.last_seen_at,
                     candidate_state=EXCLUDED.candidate_state,
                     updated_at=EXCLUDED.updated_at""",
                mint, now - __import__("datetime").timedelta(minutes=45), now,
            )
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                    observed_at,raw_payload)
                   VALUES($1,$2,TRUE,0.00002,18000,$3,'{}'::jsonb)""",
                mint, pair, now,
            )
        claimed = await claim_next_pair(self.pool)
        self.assertEqual(claimed, (mint, pair))

    async def test_internal_ohlcv_endpoint_requires_hmac_and_returns_only_closed_contiguous_candles(self):
        mint = b58encode(bytes([2] * 32))
        pair = "GeckoTerminalPair111"
        now = datetime.now(timezone.utc)
        minute = now.replace(second=0, microsecond=0)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                    observed_at,raw_payload)
                   VALUES($1,$2,TRUE,1,10000,$3,'{}'::jsonb)""",
                mint, pair, now,
            )
            candles = []
            for index in range(40):
                opened = minute - __import__("datetime").timedelta(minutes=40-index)
                candles.append((
                    pair, mint, 60, opened, "1.0", "1.2", "0.9",
                    "1.1", "100", "geckoterminal", now, "[]",
                ))
            await conn.executemany(
                """INSERT INTO collector_ohlcv_candles
                   (pair_address,token_mint,timeframe_seconds,candle_opened_at,
                    open_usd,high_usd,low_usd,close_usd,volume_usd,provider,
                    fetched_at,raw_payload)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)""",
                candles,
            )
        path = f"/internal/v1/market/{mint}/ohlcv?limit=120"
        denied = await self.client.get(path)
        self.assertEqual(denied.status, 401)
        response = await self.client.get(path, headers=self.signed_headers("GET", path.split("?")[0]))
        self.assertEqual(response.status, 200, await response.text())
        payload = await response.json()
        self.assertEqual(payload["source"], "collector_ohlcv_candles")
        self.assertEqual(payload["provider_ids"], ["geckoterminal"])
        self.assertTrue(payload["provider_consistent"])
        self.assertTrue(payload["fresh"])
        self.assertEqual(len(payload["candles"]), 40)
        self.assertEqual(payload["candles"][0]["open"], "1.000000000000000000")
        self.assertEqual(payload["candles"][0]["provider"], "geckoterminal")
        self.assertIsNotNone(payload["candles"][0]["fetched_at"])
        self.assertEqual(payload["max_gap_seconds"], 60)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_ohlcv_candles SET provider='unverified-second-provider'
                   WHERE pair_address=$1 AND candle_opened_at=$2""",
                pair, minute - __import__("datetime").timedelta(minutes=10),
            )
        mixed = await self.client.get(path, headers=self.signed_headers("GET", path.split("?")[0]))
        self.assertEqual(mixed.status, 200)
        mixed_payload = await mixed.json()
        self.assertFalse(mixed_payload["fresh"])
        self.assertFalse(mixed_payload["provider_consistent"])
        self.assertEqual(mixed_payload["reason"], "mixed_or_missing_candle_providers")
        self.assertEqual(mixed_payload["provider_ids"], ["geckoterminal", "unverified-second-provider"])
        async with self.pool.acquire() as conn:
            await conn.execute(
                """DELETE FROM collector_ohlcv_candles
                   WHERE pair_address=$1 AND candle_opened_at=$2""",
                pair, minute - __import__("datetime").timedelta(minutes=20),
            )
        gapped = await self.client.get(path, headers=self.signed_headers("GET", path.split("?")[0]))
        self.assertEqual(gapped.status, 200)
        gap_payload = await gapped.json()
        self.assertFalse(gap_payload["fresh"])
        self.assertEqual(gap_payload["reason"], "candle_gap")


    async def test_strategy_input_evidence_contract_is_versioned_partial_and_fail_closed(self):
        mint = b58encode(uuid.uuid4().bytes * 2)
        creator = b58encode(uuid.uuid4().bytes * 2)
        pair = b58encode(uuid.uuid4().bytes * 2)
        wallet = b58encode(uuid.uuid4().bytes * 2)
        provider_a = f"strategy-evidence-a-{uuid.uuid4().hex}"
        provider_b = f"strategy-evidence-b-{uuid.uuid4().hex}"
        signature = f"strategy-evidence-sig-{uuid.uuid4().hex}"
        program = "Pump111111111111111111111111111111111111"
        now = await self.pool.fetchval("SELECT now()")
        async with self.pool.acquire() as conn:
            for provider in (provider_a, provider_b):
                await conn.execute(
                    """INSERT INTO collector_feeds
                       (provider_id,endpoint_label,enabled,connected,integrity_blocked,
                        last_heartbeat_at,last_slot)
                       VALUES($1,$2,TRUE,TRUE,FALSE,now(),100)""",
                    provider, provider,
                )
            await conn.execute(
                """INSERT INTO token_launches
                   (mint,creator,created_slot,created_at,program_id,decoder_version,completeness)
                   VALUES($1,$2,100,$3,'test-program','integration-test','partial')""",
                mint, creator, now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_nodes
                   (entity_id,entity_kind,first_seen_at,last_seen_at)
                   VALUES($1,'token',$2,$2),($3,'wallet',$2,$2)""",
                mint, now, wallet,
            )
            edge_id = await conn.fetchval(
                """INSERT INTO wallet_graph_edges
                   (from_entity_id,to_entity_id,relation,first_seen_at,last_seen_at,event_count,confidence)
                   VALUES($1,$2,'bought',$3,$3,1,0.9) RETURNING id""",
                mint, wallet, now,
            )
            await conn.execute(
                """INSERT INTO collector_decoded_events
                   (signature,slot,event_index,program_id,instruction_name,relation,
                    actor_wallet,mint,provider_id,observed_at,decoder_version,account_map)
                   VALUES($1,100,0,$2,'buy','bought',$3,$4,$5,$6,'test-decoder','{}'::jsonb)""",
                signature, program, wallet, mint, provider_a, now,
            )
            await conn.execute(
                """INSERT INTO wallet_graph_evidence
                   (edge_id,provider_id,signature,slot,event_index,program_id,
                    observed_at,confidence)
                   VALUES($1,$2,$3,100,0,$5,$4,0.9)""",
                edge_id, provider_a, signature, now, program,
            )
            await conn.executemany(
                """INSERT INTO collector_decoded_event_sources
                   (signature,slot,event_index,program_id,provider_id,instruction_name,
                    relation,actor_wallet,mint,decoder_version,observed_at,account_map)
                   VALUES($1,100,0,$2,$3,'buy','bought',$4,$5,'test-decoder',$6,'{}'::jsonb)""",
                [(signature, program, provider_a, wallet, mint, now),
                 (signature, program, provider_b, wallet, mint, now)],
            )
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                    volume_m5_usd,volume_h1_usd,buys_m5,sells_m5,observed_at,source,raw_payload)
                   VALUES($1,$2,TRUE,1.25,10000,500,2000,12,4,$3,'dexscreener','{}'::jsonb)""",
                mint, pair, now,
            )
            candle_rows = []
            minute = now.replace(second=0, microsecond=0)
            for index in range(35):
                opened = minute - __import__("datetime").timedelta(minutes=35-index)
                candle_rows.append((
                    pair, mint, 60, opened, "1.0", "1.2", "0.9",
                    "1.1", "100", provider_a, now, "[]",
                ))
            await conn.executemany(
                """INSERT INTO collector_ohlcv_candles
                   (pair_address,token_mint,timeframe_seconds,candle_opened_at,
                    open_usd,high_usd,low_usd,close_usd,volume_usd,provider,
                    fetched_at,raw_payload)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)""",
                candle_rows,
            )
            # A second pool for the same mint must never be interleaved into the
            # active pool's indicator history. Make it the higher-liquidity pool
            # and give it a visibly different price series.
            selected_pair = b58encode(uuid.uuid4().bytes * 2)
            await conn.execute(
                """INSERT INTO collector_market_snapshots
                   (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                    observed_at,source,raw_payload)
                   VALUES($1,$2,TRUE,2.05,25000,$3,'dexscreener','{}'::jsonb)""",
                mint, selected_pair, now,
            )
            selected_candles = []
            for index in range(35):
                opened = minute - __import__("datetime").timedelta(minutes=35-index)
                selected_candles.append((
                    selected_pair, mint, 60, opened, "2.0", "2.2", "1.9",
                    "2.1", "200", provider_a, now, "[]",
                ))
            await conn.executemany(
                """INSERT INTO collector_ohlcv_candles
                   (pair_address,token_mint,timeframe_seconds,candle_opened_at,
                    open_usd,high_usd,low_usd,close_usd,volume_usd,provider,
                    fetched_at,raw_payload)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)""",
                selected_candles,
            )
            await conn.executemany(
                """INSERT INTO collector_mint_authority_observations
                   (mint,provider_id,slot,observed_at,owner_program,mint_authority,
                    freeze_authority,supply_raw,decimals,initialized,account_data_len,
                    token_2022_extensions_present)
                   VALUES($1,$2,$3,$4,'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA',
                          NULL,'FreezeAuthority111111111111111111111111111',1000000,6,TRUE,82,FALSE)""",
                [(mint, provider_a, 100, now), (mint, provider_b, 101, now)],
            )
            holder_accounts = [
                {"token_account": f"LargestTokenAccount{index:02d}1111111111111111111111",
                 "owner": "HolderWallet11111111111111111111111111111",
                 "amount_raw": "12500"}
                for index in range(20)
            ]
            await conn.executemany(
                """INSERT INTO collector_feeds(provider_id, endpoint_label, enabled)
                   VALUES($1,$2,TRUE) ON CONFLICT(provider_id) DO NOTHING""",
                [("alchemy", "alchemy-tiebreaker"), ("helius", "helius-holders")],
            )
            await conn.executemany(
                """INSERT INTO collector_holder_sample_observations
                   (mint,provider_id,slot,observed_at,owner_program,supply_raw,
                    account_count,top10_account_balance_pct,mapped_owner_count,
                    mapped_account_count,owner_mapping_coverage_pct,accounts)
                   VALUES($1,$2,$3,$4,'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA',
                          1000000,20,25.0,1,20,100.0,$5::jsonb)""",
                [(mint, "alchemy", 100, now, __import__("json").dumps(holder_accounts)),
                 (mint, "helius", 101, now, __import__("json").dumps(holder_accounts))],
            )

        path = f"/internal/v1/market/{mint}/strategy-input-evidence"
        request_path = f"{path}?account_id={self.account_id}"
        denied = await self.client.get(path)
        self.assertEqual(denied.status, 401)
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": provider_a,
            "SOLANA_PROVIDER_B_ID": provider_b,
            "SOLANA_PROVIDER_C_ID": "alchemy",
            "SOLANA_PROVIDER_D_ID": "helius",
        }):
            response = await self.client.get(request_path, headers=self.signed_headers("GET", path))
        self.assertEqual(response.status, 200)
        payload = await response.json()
        self.assertEqual(payload["schema_version"], 1)
        self.assertEqual(payload["mint"], mint)
        self.assertFalse(payload["entry_authorization_supported"])
        self.assertEqual(payload["components"]["token_snapshot"]["status"], "partial")
        launch_behaviour = payload["components"]["launch_behaviour"]
        self.assertEqual(launch_behaviour["status"], "partial")
        self.assertFalse(launch_behaviour["data"]["feed_gap_detected"])
        self.assertEqual(launch_behaviour["data"]["healthy_provider_count"], 2)
        self.assertEqual(launch_behaviour["data"]["organic_buyers_30s"], 0)
        self.assertEqual(launch_behaviour["data"]["unique_buyers_5m"], 0)
        self.assertIsNone(launch_behaviour["data"]["creator_sold_within_60s"])
        self.assertIsNone(launch_behaviour["data"]["creator_bundle_supply_pct"])
        self.assertIsNone(launch_behaviour["data"]["first_block_external_buyers"])
        self.assertIsNone(launch_behaviour["data"]["sniper_wallets_first_3_blocks"])
        self.assertIsNone(launch_behaviour["data"]["wash_trade_suspected"])
        self.assertIsNone(launch_behaviour["data"]["creator_prior_launches_60m"])
        snapshot = payload["components"]["token_snapshot"]["data"]
        self.assertFalse(snapshot["mint_authority_active"])
        self.assertTrue(snapshot["freeze_authority_active"])
        authority = payload["components"]["token_control_and_ownership_risk"]
        self.assertEqual(authority["status"], "partial")
        self.assertEqual(authority["data"]["provider_agreement_count"], 2)
        self.assertEqual(authority["data"]["freeze_authority"], "FreezeAuthority111111111111111111111111111")
        self.assertEqual(authority["data"]["top10_holder_pct"], 12.5)
        self.assertIs(authority["data"]["permanent_delegate"], False)
        self.assertIs(authority["data"]["transfer_hook_present"], False)
        self.assertIs(authority["data"]["default_frozen"], False)
        self.assertIs(authority["data"]["non_transferable"], False)
        self.assertEqual(authority["data"]["transfer_fee_pct"], 0.0)
        self.assertIs(authority["data"]["creator_funding_cluster_detected"], False)
        self.assertIsNone(snapshot["creator_rug_rate"])
        self.assertEqual(authority["data"]["top10_account_balance_pct"], "25.0000")
        self.assertEqual(authority["data"]["holder_sample"]["provider_agreement_count"], 2)
        self.assertEqual(authority["data"]["holder_sample"]["mapped_owner_count"], 1)
        self.assertEqual(
            authority["data"]["holder_sample"]["sample_scope"],
            "top_20_token_accounts_only_not_complete_holder_distribution",
        )
        self.assertEqual(snapshot["liquidity_semantics"], "displayed_market_liquidity_not_executable_depth")
        self.assertEqual(payload["components"]["onchain_graph"]["status"], "partial")
        graph = payload["components"]["onchain_graph"]["data"]
        self.assertEqual(graph["provider_confirmed_evidence_count"], 1)
        self.assertEqual(graph["provider_agreement_coverage_pct"], 100.0)
        ohlcv = payload["components"]["ohlcv_history"]
        self.assertEqual(ohlcv["status"], "available")
        self.assertEqual(ohlcv["data"]["provider_ids"], [provider_a])
        self.assertTrue(ohlcv["data"]["provider_consistent"])
        self.assertEqual(ohlcv["data"]["pair_address"], selected_pair)
        self.assertEqual(ohlcv["data"]["candles"][0]["open"], "2.000000000000000000")
        self.assertEqual(ohlcv["data"]["candles"][0]["provider"], provider_a)
        self.assertIsInstance(ohlcv["data"]["candles"][0]["fetched_at_ms"], int)
        self.assertEqual(
            ohlcv["observed_at_ms"],
            max(row["fetched_at_ms"] for row in ohlcv["data"]["candles"]),
            "component provenance must use newest source fetch time, not candle-open time",
        )

        # Stale candle provenance must downgrade OHLCV to partial rather than
        # make the whole StrategyInput evidence envelope undecodable in Rust.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE collector_ohlcv_candles
                   SET fetched_at=now()-interval '20 minutes'
                   WHERE token_mint=$1 AND timeframe_seconds=60""",
                mint,
            )
        stale_response = await self.client.get(request_path, headers=self.signed_headers("GET", path))
        self.assertEqual(stale_response.status, 200)
        stale_payload = await stale_response.json()
        self.assertEqual(stale_payload["components"]["ohlcv_history"]["status"], "partial")
        self.assertEqual(stale_payload["components"]["ohlcv_history"]["missing_reason"], "stale_candle_provider_provenance")
        self.assertEqual(payload["components"]["execution_readiness"]["status"], "missing")
        account_risk = payload["components"]["account_risk_snapshot"]
        self.assertEqual(account_risk["status"], "available")
        self.assertEqual(account_risk["data"]["reconciliation"], "passed")
        self.assertAlmostEqual(float(account_risk["data"]["risk_fraction"]), 0.005)
        self.assertAlmostEqual(float(account_risk["data"]["stop_distance_fraction"]), 0.15)
        self.assertGreater(float(account_risk["data"]["max_position_sol"]), 0)
        self.assertGreater(float(account_risk["data"]["max_exposure_sol"]), 0)
        self.assertEqual(account_risk["data"]["snapshot_scope"], "fictitious_paper_account_only")
        self.assertFalse(account_risk["data"]["mark_to_market_available"])
        self.assertEqual(account_risk["data"]["open_position_count"], 0)
        cohort = payload["components"]["strategy_cohort"]
        self.assertEqual(cohort["status"], "available")
        self.assertEqual(cohort["data"]["cohort"], "unproven")
        self.assertEqual(cohort["data"]["closed_trades"], 0)
        self.assertEqual(payload["decision"], "WATCH_ONLY_UNTIL_ALL_TYPED_COMPONENTS_AND_PROVENANCE_VALIDATE")

    async def test_authenticated_entry_snapshot_exit_and_idempotent_retry(self):
        entry_path = "/internal/v1/paper/entry"
        payload = self.entry_body()
        # Persist a stable learner segment on entry; the closed trade must be
        # materialized as a reconciled, net-of-cost outcome after the final fill.
        payload["evidence"]["adaptive_edge"] = {"regime": 2, "setup": 7}
        response, _, raw = await self.post_signed_json(entry_path, payload)
        self.assertEqual(response.status, 200)
        result = await response.json()
        self.assertFalse(result["replayed"])
        self.assertEqual(result["position_id"], self.key)
        self.assertEqual(result["fills"][0]["fee_sol"], "0.000050000000000000")

        # A fresh signed request with the same idempotency key must replay the
        # persisted fill rather than creating a second decision or position.
        replay, _, _ = await self.post_signed_json(entry_path, payload)
        self.assertEqual(replay.status, 200)
        self.assertTrue((await replay.json())["replayed"])

        snapshot_path = f"/internal/v1/paper/accounts/{self.account_id}/snapshot"
        snapshot = await self.client.get(
            snapshot_path, headers=self.signed_headers("GET", snapshot_path)
        )
        self.assertEqual(snapshot.status, 200)
        recovered = await snapshot.json()
        self.assertEqual(recovered["reconciliation"], "passed")
        self.assertEqual(recovered["open_position_count"], 1)
        self.assertEqual(recovered["fill_count"], 1)

        # ExitEngine state must be initialized from the persisted all-in BUY fill,
        # then updated with compare-and-swap and monotonic first-TP semantics.
        exit_state_path = f"/internal/v1/paper/accounts/{self.account_id}/positions/{self.key}/exit-engine-state"
        state_response = await self.client.get(
            exit_state_path, headers=self.signed_headers("GET", exit_state_path)
        )
        self.assertEqual(state_response.status, 200, await state_response.text())
        exit_state = await state_response.json()
        expected_entry_price = (Decimal("0.05") + Decimal("0.00005")) / Decimal("0.0398")
        self.assertAlmostEqual(Decimal(exit_state["entry_price"]), expected_entry_price)
        self.assertAlmostEqual(Decimal(exit_state["peak_price"]), expected_entry_price, places=12)
        self.assertFalse(exit_state["restored"])
        self.assertEqual(exit_state["version"], 0)

        state_update_path = "/internal/v1/paper/exit-engine-state"
        observed_at_ms = int(time.time() * 1000)
        state_update = {
            "account_id": str(self.account_id),
            "position_id": self.key,
            "entry_price": exit_state["entry_price"],
            "peak_price": str(expected_entry_price * Decimal("1.10")),
            "first_take_profit_taken": False,
            "observed_at_ms": observed_at_ms,
            "expected_version": 0,
        }
        persisted, _, _ = await self.post_signed_json(state_update_path, state_update)
        self.assertEqual(persisted.status, 200, await persisted.text())
        self.assertEqual((await persisted.json())["version"], 1)

        stale_update = dict(state_update, expected_version=0, observed_at_ms=observed_at_ms + 1)
        stale, _, _ = await self.post_signed_json(state_update_path, stale_update)
        self.assertEqual(stale.status, 409)

        state_update["first_take_profit_taken"] = True
        state_update["observed_at_ms"] = observed_at_ms + 2
        state_update["expected_version"] = 1
        persisted_tp, _, _ = await self.post_signed_json(state_update_path, state_update)
        self.assertEqual(persisted_tp.status, 200, await persisted_tp.text())
        self.assertEqual((await persisted_tp.json())["version"], 2)

        reset_tp = dict(state_update, first_take_profit_taken=False,
                        observed_at_ms=observed_at_ms + 3, expected_version=2)
        rejected_reset, _, _ = await self.post_signed_json(state_update_path, reset_tp)
        self.assertEqual(rejected_reset.status, 409)

        restored_state = await self.client.get(
            exit_state_path, headers=self.signed_headers("GET", exit_state_path)
        )
        self.assertEqual(restored_state.status, 200)
        restored_body = await restored_state.json()
        self.assertTrue(restored_body["restored"])
        self.assertTrue(restored_body["first_take_profit_taken"])
        self.assertEqual(restored_body["version"], 2)

        exit_path = "/internal/v1/paper/exit"
        exit_payload = {
            "account_id": str(self.account_id),
            "position_id": self.key,
            "request": {"idempotency_key": f"{self.key}:exit", "exit_quote_price": "1.40"},
            "fill": {
                "filled_size_sol": "0.055", "token_quantity": "0.0398",
                "effective_price": "1.397", "fee_sol": "0.000055",
                "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004",
            },
            "position": {
                "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": "0.004", "closed": True,
                "requested_reduction_bps": 0, "exit_review_required": False,
            },
        }
        closed, _, _ = await self.post_signed_json(exit_path, exit_payload)
        self.assertEqual(closed.status, 200)
        closed_body = await closed.json()
        self.assertEqual(closed_body["status"], "closed")
        self.assertIsNotNone(closed_body["trade_score"])
        self.assertGreater(closed_body["trade_score"]["profit_score"], 50)
        async with self.pool.acquire() as conn:
            score = await conn.fetchrow(
                """SELECT profit_score,grade,net_return_fraction,scoring_version
                   FROM paper_trade_scores WHERE position_id=$1""",
                self.key,
            )
        self.assertIsNotNone(score)
        self.assertGreater(score["profit_score"], 50)
        self.assertEqual(score["scoring_version"], "profit-score-v1")
        score_path = f"/internal/v1/paper/accounts/{self.account_id}/trade-scores"
        score_response = await self.client.get(
            score_path, headers=self.signed_headers("GET", score_path)
        )
        self.assertEqual(score_response.status, 200)
        score_history = await score_response.json()
        self.assertEqual(score_history["total"], 1)
        self.assertEqual(score_history["scores"][0]["position_id"], self.key)
        self.assertGreater(score_history["scores"][0]["profit_score"], 50)

        final_snapshot = await self.client.get(
            snapshot_path, headers=self.signed_headers("GET", snapshot_path)
        )
        self.assertEqual(final_snapshot.status, 200)
        final_state = await final_snapshot.json()
        self.assertEqual(final_state["open_position_count"], 0)
        self.assertEqual(final_state["closed_position_count"], 1)

        # The learner must consume the ledger-derived closed outcome, not a
        # client-supplied label or an open/partial position.
        history_path = f"/internal/v1/paper/accounts/{self.account_id}/edge-history?limit=10"
        history = await self.client.get(
            history_path, headers=self.signed_headers("GET", history_path.split("?")[0])
        )
        self.assertEqual(history.status, 200)
        learned = await history.json()
        self.assertEqual(len(learned["outcomes"]), 1)
        self.assertFalse(learned["has_more"])
        self.assertIsInstance(learned["next_cursor"], int)
        self.assertEqual(learned["outcomes"][0]["position_id"], self.key)
        self.assertEqual(learned["outcomes"][0]["regime"], 2)
        self.assertEqual(learned["outcomes"][0]["setup"], 7)
        self.assertTrue(Decimal(learned["outcomes"][0]["net_return_fraction"]).is_finite())

    async def test_invalid_signature_and_replayed_nonce_are_rejected(self):
        path = "/internal/v1/paper/entry"
        payload = self.entry_body()
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        headers = self.signed_headers("POST", path, raw)
        headers["X-PumpPilot-Signature"] = "0" * 64
        headers["Content-Type"] = "application/json"
        invalid = await self.client.post(path, data=raw, headers=headers)
        self.assertEqual(invalid.status, 401)

        valid_headers = self.signed_headers("POST", path, raw)
        valid_headers["Content-Type"] = "application/json"
        first = await self.client.post(path, data=raw, headers=valid_headers)
        self.assertEqual(first.status, 200)
        replayed_nonce = await self.client.post(path, data=raw, headers=valid_headers)
        self.assertEqual(replayed_nonce.status, 401)


    async def test_internal_market_context_exposes_provider_verified_onchain_signals(self):
        mint = b58encode(uuid.uuid4().bytes * 2)
        creator = b58encode(uuid.uuid4().bytes * 2)
        buyer = b58encode(uuid.uuid4().bytes * 2)
        provider_a = f"onchain-a-{uuid.uuid4().hex}"
        provider_b = f"onchain-b-{uuid.uuid4().hex}"
        stale_provider = f"onchain-stale-{uuid.uuid4().hex}"
        signature_buy = f"sig-buy-{uuid.uuid4().hex}"
        signature_sell = f"sig-sell-{uuid.uuid4().hex}"
        previous_signature = f"sig-previous-buy-{uuid.uuid4().hex}"
        curve_sell_signature = f"sig-curve-sell-{uuid.uuid4().hex}"
        ambiguous_signature = f"sig-ambiguous-{uuid.uuid4().hex}"
        curve_seller = b58encode(uuid.uuid4().bytes * 2)
        program = "Pump111111111111111111111111111111111111"
        now = await self.pool.fetchval("SELECT now()")
        try:
            async with self.pool.acquire() as conn:
                for provider in (provider_a, provider_b):
                    await conn.execute(
                        """INSERT INTO collector_feeds(
                             provider_id,endpoint_label,enabled,connected,integrity_blocked,
                             last_heartbeat_at,last_slot
                           ) VALUES($1,$2,TRUE,TRUE,FALSE,now(),100)""",
                        provider, provider,
                    )
                await conn.execute(
                    """INSERT INTO collector_feeds(
                         provider_id,endpoint_label,enabled,connected,integrity_blocked,
                         last_heartbeat_at,last_slot
                       ) VALUES($1,$2,TRUE,FALSE,FALSE,now(),100)""",
                    stale_provider, stale_provider,
                )
                await conn.execute(
                    """INSERT INTO token_launches(
                         mint,creator,created_slot,created_at,program_id,decoder_version,first_seen_provider
                       ) VALUES($1,$2,1,$3,$4,'test-decoder',$5)""",
                    mint, creator, now, program, provider_a,
                )
                for event_index, signature, relation, actor, instruction in (
                    (1, signature_buy, "bought", buyer, "buy"),
                    (2, signature_sell, "sold", creator, "sell"),
                ):
                    await conn.execute(
                        """INSERT INTO collector_decoded_events(
                             signature,slot,event_index,program_id,instruction_name,relation,
                             actor_wallet,mint,provider_id,observed_at,decoder_version,account_map
                           ) VALUES($1,1,$2,$3,$4,$5,$6,$7,$8,now(),'test-decoder','{}'::jsonb)""",
                        signature, event_index, program, instruction, relation, actor, mint, provider_a,
                    )
                    for provider in (provider_a, provider_b):
                        await conn.execute(
                            """INSERT INTO collector_decoded_event_sources(
                                 signature,slot,event_index,program_id,provider_id,instruction_name,
                                 relation,actor_wallet,mint,decoder_version,observed_at,account_map
                               ) VALUES($1,1,$2,$3,$4,$5,$6,$7,$8,'test-decoder',now(),'{}'::jsonb)""",
                            signature, event_index, program, provider, instruction, relation, actor, mint,
                        )
                previous_buyer = b58encode(uuid.uuid4().bytes * 2)
                await conn.execute(
                    """INSERT INTO collector_decoded_events(
                         signature,slot,event_index,program_id,instruction_name,relation,
                         actor_wallet,mint,provider_id,observed_at,decoder_version,account_map
                       ) VALUES($1,1,3,$2,'buy','bought',$3,$4,$5,now()-interval '45 seconds','test-decoder','{}'::jsonb)""",
                    previous_signature, program, previous_buyer, mint, provider_a,
                )
                for provider in (provider_a, provider_b):
                    await conn.execute(
                        """INSERT INTO collector_decoded_event_sources(
                             signature,slot,event_index,program_id,provider_id,instruction_name,
                             relation,actor_wallet,mint,decoder_version,observed_at,account_map
                           ) VALUES($1,1,3,$2,$3,'buy','bought',$4,$5,'test-decoder',now()-interval '45 seconds','{}'::jsonb)""",
                        previous_signature, program, provider, previous_buyer, mint,
                    )
                for event_index, signature, actor, direction, age_seconds in (
                    (1, signature_buy, buyer, "inflow_to_token", 0),
                    (2, signature_sell, creator, "outflow_from_token", 0),
                    (3, previous_signature, previous_buyer, "inflow_to_token", 45),
                ):
                    await conn.execute(
                        """INSERT INTO collector_capital_flow_events(
                             signature,slot,event_index,program_id,provider_id,actor_wallet,
                             token_mint,quote_mint,direction,quote_amount_raw,quote_decimals,
                             attribution_status,source_attribution,observed_at,decoder_version,details
                           ) VALUES($1,1,$2,$3,$4,$5,$6,
                             'So11111111111111111111111111111111111111112',$7,1000000000,9,
                             'single_swap_quote_reconciled',
                             'owner_net_transaction_delta_not_instruction_amount',
                             now()-($8::int*interval '1 second'),'test-decoder','{}'::jsonb)""",
                        signature, event_index, program, provider_a, actor, mint, direction, age_seconds,
                    )
            path = f"/internal/v1/market/{mint}/context"
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a,
                "SOLANA_PROVIDER_B_ID": provider_b,
            }):
                response = await self.client.get(path, headers=self.signed_headers("GET", path))
            self.assertEqual(response.status, 200)
            result = await response.json()
            self.assertTrue(result["feed_healthy"])
            self.assertTrue(result["onchain_evidence_fresh"])

            # A dual-provider native-SOL curve sell whose quote is
            # unattributable by construction must not poison coverage: it
            # leaves the denominator, stays counted/exposed, and never
            # inflates onchain_event_count_5m (valid events only).
            async with self.pool.acquire() as conn:
                for provider in (provider_a, provider_b):
                    await conn.execute(
                        """INSERT INTO collector_decoded_event_sources(
                             signature,slot,event_index,program_id,provider_id,instruction_name,
                             relation,actor_wallet,mint,decoder_version,observed_at,account_map
                           ) VALUES($1,1,4,$2,$3,'sell','sold',$4,$5,'test-decoder',now(),'{}'::jsonb)""",
                        curve_sell_signature, program, provider, curve_seller, mint,
                    )
                await conn.execute(
                    """INSERT INTO collector_capital_flow_events(
                         signature,slot,event_index,program_id,provider_id,actor_wallet,
                         token_mint,quote_mint,direction,quote_amount_raw,quote_decimals,
                         attribution_status,source_attribution,observed_at,decoder_version,details
                       ) VALUES($1,1,4,$2,$3,$4,$5,NULL,'outflow_from_token',NULL,NULL,
                         'missing_quote','none',now(),'test-decoder',$6::jsonb)""",
                    curve_sell_signature, program, provider_a, curve_seller, mint,
                    json.dumps({
                        "missing_quote_kind": MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL,
                        "coverage_denominator_excluded": True,
                    }),
                )
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a,
                "SOLANA_PROVIDER_B_ID": provider_b,
            }):
                response = await self.client.get(path, headers=self.signed_headers("GET", path))
            self.assertEqual(response.status, 200)
            with_curve_sell = await response.json()
            self.assertTrue(with_curve_sell["onchain_evidence_fresh"])
            self.assertEqual(with_curve_sell["onchain_provider_agreement_coverage_pct"], 100.0)
            self.assertEqual(with_curve_sell["onchain_event_count_5m"], 3)
            self.assertEqual(with_curve_sell["onchain_all_flow_events_5m"], 4)
            self.assertEqual(with_curve_sell["onchain_coverage_denominator_event_count_5m"], 3)
            self.assertEqual(with_curve_sell["onchain_unattributable_by_construction_event_count_5m"], 1)
            self.assertEqual(with_curve_sell["onchain_coverage_excluded_event_count_5m"], 1)

            # The same sell seen by a single provider stays in the
            # denominator and blocks (fail-closed, no lowered bar).
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """DELETE FROM collector_decoded_event_sources
                       WHERE signature=$1 AND provider_id=$2""",
                    curve_sell_signature, provider_b,
                )
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a,
                "SOLANA_PROVIDER_B_ID": provider_b,
            }):
                response = await self.client.get(path, headers=self.signed_headers("GET", path))
            self.assertEqual(response.status, 200)
            single_source = await response.json()
            self.assertFalse(single_source["onchain_evidence_fresh"])
            self.assertLess(single_source["onchain_provider_agreement_coverage_pct"], 100)
            self.assertEqual(single_source["onchain_coverage_denominator_event_count_5m"], 4)
            self.assertEqual(single_source["onchain_unattributable_by_construction_event_count_5m"], 1)
            self.assertEqual(single_source["onchain_coverage_excluded_event_count_5m"], 0)

            # Restore dual observation; an ambiguous dual-provider event
            # still blocks coverage.
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources(
                         signature,slot,event_index,program_id,provider_id,instruction_name,
                         relation,actor_wallet,mint,decoder_version,observed_at,account_map
                       ) VALUES($1,1,4,$2,$3,'sell','sold',$4,$5,'test-decoder',now(),'{}'::jsonb)""",
                    curve_sell_signature, program, provider_b, curve_seller, mint,
                )
                for provider in (provider_a, provider_b):
                    await conn.execute(
                        """INSERT INTO collector_decoded_event_sources(
                             signature,slot,event_index,program_id,provider_id,instruction_name,
                             relation,actor_wallet,mint,decoder_version,observed_at,account_map
                           ) VALUES($1,1,5,$2,$3,'buy','bought',$4,$5,'test-decoder',now(),'{}'::jsonb)""",
                        ambiguous_signature, program, provider, buyer, mint,
                    )
                await conn.execute(
                    """INSERT INTO collector_capital_flow_events(
                         signature,slot,event_index,program_id,provider_id,actor_wallet,
                         token_mint,quote_mint,direction,quote_amount_raw,quote_decimals,
                         attribution_status,source_attribution,observed_at,decoder_version,details
                       ) VALUES($1,1,5,$2,$3,$4,$5,NULL,'inflow_to_token',NULL,NULL,
                         'ambiguous_transaction_quote','none',now(),'test-decoder','{}'::jsonb)""",
                    ambiguous_signature, program, provider_a, buyer, mint,
                )
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a,
                "SOLANA_PROVIDER_B_ID": provider_b,
            }):
                response = await self.client.get(path, headers=self.signed_headers("GET", path))
            self.assertEqual(response.status, 200)
            ambiguous = await response.json()
            self.assertFalse(ambiguous["onchain_evidence_fresh"])
            self.assertLess(ambiguous["onchain_provider_agreement_coverage_pct"], 100)
            self.assertEqual(ambiguous["onchain_coverage_denominator_event_count_5m"], 4)
            self.assertEqual(ambiguous["onchain_coverage_excluded_event_count_5m"], 1)
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM collector_capital_flow_events WHERE signature=$1",
                    ambiguous_signature,
                )
                await conn.execute(
                    "DELETE FROM collector_decoded_event_sources WHERE signature=$1",
                    ambiguous_signature,
                )

            # A third, stale provider must not substitute for the configured pair.
            async with self.pool.acquire() as conn:
                await conn.execute(
                    """UPDATE collector_decoded_event_sources
                       SET actor_wallet='mismatched-wallet'
                       WHERE provider_id=$1 AND signature=ANY($2::text[])""",
                    provider_b, [signature_buy, signature_sell],
                )
                await conn.execute(
                    """INSERT INTO collector_decoded_event_sources(
                         signature,slot,event_index,program_id,provider_id,instruction_name,
                         relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map
                       )
                       SELECT signature,slot,event_index,program_id,$2,instruction_name,
                              relation,actor_wallet,mint,decoder_version,observed_at,received_at,account_map
                       FROM collector_decoded_event_sources
                       WHERE provider_id=$1 AND signature=ANY($3::text[])""",
                    provider_a, stale_provider, [signature_buy, signature_sell],
                )
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a,
                "SOLANA_PROVIDER_B_ID": provider_b,
            }):
                response = await self.client.get(path, headers=self.signed_headers("GET", path))
            self.assertEqual(response.status, 200)
            mismatched = await response.json()
            self.assertTrue(mismatched["feed_healthy"])
            self.assertFalse(mismatched["onchain_evidence_fresh"])
            self.assertLess(mismatched["onchain_provider_agreement_coverage_pct"], 100)
            self.assertEqual(result["onchain_event_count_5m"], 3)
            self.assertEqual(result["onchain_unique_buyers_30s"], 1)
            self.assertEqual(result["onchain_unique_sellers_30s"], 1)
            self.assertEqual(result["onchain_unique_buyers_previous_30s"], 1)
            self.assertEqual(result["onchain_buyer_change_pct"], 0.0)
            self.assertTrue(result["onchain_creator_sold_60s"])
            self.assertEqual(result["onchain_provider_agreement_coverage_pct"], 100.0)
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM collector_capital_flow_events WHERE signature=ANY($1::text[])",
                    [signature_buy, signature_sell, previous_signature,
                     curve_sell_signature, ambiguous_signature],
                )
                await conn.execute(
                    "DELETE FROM collector_decoded_event_sources WHERE signature=ANY($1::text[])",
                    [signature_buy, signature_sell, previous_signature,
                     curve_sell_signature, ambiguous_signature],
                )
                await conn.execute(
                    "DELETE FROM collector_decoded_events WHERE signature=ANY($1::text[])",
                    [signature_buy, signature_sell, previous_signature,
                     curve_sell_signature, ambiguous_signature],
                )
                await conn.execute("DELETE FROM token_launches WHERE mint=$1", mint)
                await conn.execute(
                    "DELETE FROM collector_feeds WHERE provider_id=ANY($1::text[])",
                    [provider_a, provider_b, stale_provider],
                )

    async def test_exit_reliability_counts_open_positions_without_intents_as_censored(self):
        entry_path = "/internal/v1/paper/entry"
        entry = self.entry_body()
        entry["evidence"]["adaptive_edge"] = {"regime": 2, "setup": 7}
        response, _, _ = await self.post_signed_json(entry_path, entry)
        self.assertEqual(response.status, 200)

        path = f"/internal/v1/paper/accounts/{self.account_id}/exit-reliability"
        result = await self.client.get(path, headers=self.signed_headers("GET", path))
        self.assertEqual(result.status, 200)
        payload = await result.json()
        row = next(item for item in payload["items"] if item["regime"] == 2 and item["setup"] == 7)
        self.assertEqual(row["successful_positions"], 0)
        self.assertEqual(row["failed_positions"], 0)
        self.assertEqual(row["censored_positions"], 1)
        self.assertEqual(row["exit_intent_count"], 0)

        cutoff_ms = int(time.time() * 1000) + 60_000
        cutoff_path = f"/internal/v1/paper/accounts/{self.account_id}/exit-reliability/before/{cutoff_ms}"
        cutoff_result = await self.client.get(
            cutoff_path, headers=self.signed_headers("GET", cutoff_path)
        )
        self.assertEqual(cutoff_result.status, 200)
        cutoff_payload = await cutoff_result.json()
        self.assertEqual(cutoff_payload["as_of_before_ms"], cutoff_ms)
        cutoff_row = next(
            item for item in cutoff_payload["items"]
            if item["regime"] == 2 and item["setup"] == 7
        )
        self.assertEqual(cutoff_row["censored_positions"], 1)

        past_cutoff_ms = int(time.time() * 1000) - 60_000
        past_path = f"/internal/v1/paper/accounts/{self.account_id}/exit-reliability/before/{past_cutoff_ms}"
        past_result = await self.client.get(
            past_path, headers=self.signed_headers("GET", past_path)
        )
        self.assertEqual(past_result.status, 200)
        past_payload = await past_result.json()
        self.assertEqual(past_payload["as_of_before_ms"], past_cutoff_ms)
        self.assertEqual(past_payload["items"], [])

    async def test_quant_research_endpoint_returns_bounded_empty_oos_without_inventing_edge(self):
        path = f"/internal/v1/paper/accounts/{self.account_id}/quant-research-evidence"
        denied = await self.client.get(path)
        self.assertEqual(denied.status, 401)

        response = await self.client.get(
            path, headers=self.signed_headers("GET", path)
        )
        self.assertEqual(response.status, 200)
        payload = await response.json()
        self.assertEqual(payload["source"], "postgresql_reconciled_paper_fill_ledger")
        self.assertEqual(
            payload["method"],
            "expanding_walk_forward_realized_closed_paper_ledger",
        )
        self.assertEqual(payload["status"], "insufficient_data")
        self.assertIsNone(payload["oos_start_at_ms"])
        self.assertFalse(payload["graduation_passed"])
        self.assertEqual(payload["selected_oos_series"], [])

    async def test_exit_reliability_endpoint_is_authenticated_and_keeps_empty_evidence_unknown(self):
        path = f"/internal/v1/paper/accounts/{self.account_id}/exit-reliability"
        denied = await self.client.get(path)
        self.assertEqual(denied.status, 401)

        response = await self.client.get(
            path, headers=self.signed_headers("GET", path)
        )
        self.assertEqual(response.status, 200)
        payload = await response.json()
        self.assertEqual(payload["source"], "postgresql_paper_exit_intents")
        self.assertEqual(payload["scope"], "position_level_terminal_intent_outcomes")
        self.assertEqual(
            payload["execution_semantics"],
            "paper_model_intent_not_onchain_fill_probability",
        )
        self.assertIsNone(payload["as_of_before_ms"])
        # No terminal exit intents exist in the freshly-created account:
        # the endpoint must not fabricate a 100% success estimate.
        self.assertEqual(payload["items"], [])

    async def test_runtime_heartbeat_is_authenticated_and_idempotent_per_cycle(self):
        path = "/internal/v1/paper/runtime-heartbeat"
        now_ms = int(time.time() * 1000)
        body = {
            "account_id": str(self.account_id),
            "instance_id": "paper-runtime-integration",
            "status": "healthy",
            "started_at_ms": now_ms - 1000,
            "heartbeat_at_ms": now_ms,
            "cycle": 1,
            "restored_positions": 0,
            "restored_closed_outcomes": 0,
            "learner_samples": 0,
            "candidate_observations": 2,
            "local_roundtrips_imported": 1,
            "new_closed_outcomes": 0,
            "directives_persisted": 0,
            "last_error": None,
        }
        first, _, _ = await self.post_signed_json(path, body)
        self.assertEqual(first.status, 200)
        replay, _, _ = await self.post_signed_json(path, body)
        self.assertEqual(replay.status, 200)
        body["cycle"] = 2
        body["heartbeat_at_ms"] = now_ms + 1000
        body["candidate_observations"] = 3
        body["local_roundtrips_imported"] = 0
        second, _, _ = await self.post_signed_json(path, body)
        self.assertEqual(second.status, 200)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT status,cycle,candidate_observations,local_roundtrips_imported
                   FROM paper_runtime_heartbeats
                   WHERE account_id=$1 AND instance_id=$2""",
                self.account_id, "paper-runtime-integration",
            )
        self.assertEqual(row["status"], "healthy")
        self.assertEqual(row["cycle"], 2)
        self.assertEqual(row["candidate_observations"], 5)
        self.assertEqual(row["local_roundtrips_imported"], 1)

    async def test_internal_endpoint_is_disabled_without_server_secret(self):
        disabled = TestClient(TestServer(create_app(self.pool, JWT_SECRET)))
        await disabled.start_server()
        try:
            path = f"/internal/v1/paper/accounts/{self.account_id}/snapshot"
            response = await disabled.get(
                path, headers=self.signed_headers("GET", path)
            )
            self.assertEqual(response.status, 503)
        finally:
            await disabled.close()


if __name__ == "__main__":
    unittest.main()
