import asyncio
import json
import os
import time
import uuid
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector.api import create_app
from collector.test_database_guard import integration_database_url
from collector.auth import internal_request_signature

from collector import migrate
from collector.paper_ledger import (
    IdempotencyConflict,
    PaperAccountUnavailable,
    create_paper_account,
    freeze_paper_account,
    record_entry,
    record_exit,
)
from collector.paper_recovery import PaperLedgerCorruption, recover_account_snapshot
from collector.all_in_cost_model import canonical_sha256

from collector.worker import (
    Provider, register_provider, mark_provider_connected,
    mark_provider_disconnected, update_heartbeat,
)

DATABASE_URL = integration_database_url()


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class PaperLedgerIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(self.pool, "validated", "integration paper account")

    async def asyncTearDown(self):
        await self.pool.close()

    def entry_payload(self, key=None):
        key = key or f"paper-entry-{self.account_id}"
        return {
            "decision": {
                "action": "EnterPaper", "score": 86, "research_mode": False,
                "stages_passed": 7, "stages_total": 7, "reasons": [],
            },
            "evidence": {
                "provider_agreement_coverage_pct": 100.0,
                "provider_count": 2, "slot_gap_detected": False,
                "synthetic": True, "fixture_id": "paper-ledger-integration",
                "adaptive_edge": {"regime": 2, "setup": 17},
            },
            "request": {
                "idempotency_key": key, "mint": "synthetic-mint-ledger",
                "entry_quote_price": "1.25", "quote_age_ms": 100,
            },
            "fill": {
                "filled_size_sol": "0.05", "token_quantity": "0.0398",
                "effective_price": "1.255", "fee_sol": "0.00005",
                "slippage_fraction": "0.004", "partial": False,
            },
            "position": {
                "position_id": key, "remaining_token_quantity": "0.0398",
                "remaining_cost_basis_sol": "0.05005", "realized_net_pnl_sol": "0",
            },
        }

    async def persist_entry(self, payload):
        return await record_entry(
            self.pool, account_id=self.account_id,
            decision=payload["decision"], evidence=payload["evidence"],
            request=payload["request"], fill=payload["fill"],
            position=payload["position"], engine_version="integration-test",
            observed_at=datetime.now(timezone.utc),
        )

    async def test_entry_rejects_missing_adaptive_cohort_before_mutation(self):
        payload = self.entry_payload("missing-adaptive-cohort")
        del payload["evidence"]["adaptive_edge"]
        with self.assertRaisesRegex(ValueError, "adaptive_edge_metadata_missing"):
            await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            positions = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_positions WHERE account_id=$1", self.account_id
            )
            decisions = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_decisions WHERE account_id=$1", self.account_id
            )
        self.assertEqual(positions, 0)
        self.assertEqual(decisions, 0)

    async def test_entry_rejects_invalid_adaptive_cohort_before_mutation(self):
        for invalid in (
            {"regime": True, "setup": 1},
            {"regime": 256, "setup": 1},
            {"regime": 1, "setup": -1},
            {"regime": 1, "setup": 65536},
            {"regime": "2", "setup": 1},
        ):
            payload = self.entry_payload(f"invalid-adaptive-{len(str(invalid))}-{invalid.get('regime')}")
            payload["evidence"]["adaptive_edge"] = invalid
            with self.assertRaisesRegex(ValueError, "adaptive_edge_metadata_invalid"):
                await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            self.assertEqual(
                await conn.fetchval("SELECT COUNT(*) FROM paper_positions WHERE account_id=$1", self.account_id),
                0,
            )

    async def test_entry_persists_entry_bucket_and_snapshot_recovers_it(self):
        payload = self.entry_payload("entry-bucket-persisted")
        await self.persist_entry(payload)
        recovered = await recover_account_snapshot(self.pool, self.account_id)
        self.assertEqual(len(recovered["positions"]), 1)
        position = recovered["positions"][0]
        self.assertEqual(position["entry_regime"], 2)
        self.assertEqual(position["entry_setup"], 17)

    async def test_entry_rejects_position_bucket_mismatching_evidence(self):
        payload = self.entry_payload("entry-bucket-mismatch")
        payload["position"]["entry_regime"] = 1
        payload["position"]["entry_setup"] = 17
        with self.assertRaisesRegex(ValueError, "position_entry_bucket_mismatch"):
            await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            self.assertEqual(
                await conn.fetchval("SELECT COUNT(*) FROM paper_positions WHERE account_id=$1", self.account_id),
                0,
            )

    async def test_concurrent_distinct_entries_cannot_exceed_open_position_limit(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE paper_accounts SET max_open_positions=1,max_positions_per_mint=2 WHERE account_id=$1",
                self.account_id,
            )
        payloads = [self.entry_payload(f"concurrent-cap-{index}") for index in range(2)]
        for index, payload in enumerate(payloads):
            payload["request"]["mint"] = f"synthetic-concurrent-mint-{index}"
        results = await asyncio.gather(
            *(self.persist_entry(payload) for payload in payloads),
            return_exceptions=True,
        )
        self.assertEqual(sum(isinstance(result, dict) for result in results), 1)
        self.assertEqual(sum(isinstance(result, PaperAccountUnavailable) for result in results), 1)
        async with self.pool.acquire() as conn:
            open_count = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_positions WHERE account_id=$1 AND status='open'",
                self.account_id,
            )
        self.assertEqual(open_count, 1)

    async def test_account_rejects_entries_after_open_position_limit(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE paper_accounts SET max_open_positions=2,max_positions_per_mint=3 WHERE account_id=$1",
                self.account_id,
            )
        for index in range(2):
            payload = self.entry_payload(f"position-cap-{index}")
            payload["request"]["mint"] = f"synthetic-mint-cap-{index}"
            await self.persist_entry(payload)
        payload = self.entry_payload("position-cap-overflow")
        payload["request"]["mint"] = "synthetic-mint-cap-overflow"
        with self.assertRaisesRegex(PaperAccountUnavailable, "portfolio_max_open_positions_reached"):
            await self.persist_entry(payload)

    async def test_account_aggregate_exposure_cap_preserves_capital_reserve(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_accounts
                   SET starting_capital_sol=0.1,max_open_positions=10,max_positions_per_mint=10,
                       max_single_position_fraction=0.10,max_aggregate_exposure_fraction=0.60,
                       reserve_fraction=0.30
                   WHERE account_id=$1""",
                self.account_id,
            )
        for index in range(7):
            payload = self.entry_payload(f"capital-cap-{index}")
            payload["request"]["mint"] = f"synthetic-mint-capital-{index}"
            payload["fill"].update({
                "filled_size_sol": "0.008", "fee_sol": "0.000008",
                "token_quantity": "0.00637",
            })
            payload["position"].update({
                "remaining_token_quantity": "0.00637",
                "remaining_cost_basis_sol": "0.008008",
            })
            await self.persist_entry(payload)
        payload = self.entry_payload("capital-cap-overflow")
        payload["request"]["mint"] = "synthetic-mint-capital-overflow"
        payload["fill"].update({
            "filled_size_sol": "0.008", "fee_sol": "0.000008",
            "token_quantity": "0.00637",
        })
        payload["position"].update({
            "remaining_token_quantity": "0.00637",
            "remaining_cost_basis_sol": "0.008008",
        })
        with self.assertRaisesRegex(PaperAccountUnavailable, "portfolio_aggregate_exposure_cap_exceeded"):
            await self.persist_entry(payload)

    async def test_concurrent_duplicate_entry_is_written_once(self):
        payload = self.entry_payload()
        first, second = await asyncio.gather(
            self.persist_entry(payload), self.persist_entry(payload)
        )
        self.assertEqual({first["replayed"], second["replayed"]}, {False, True})
        async with self.pool.acquire() as conn:
            decisions = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_decisions WHERE account_id=$1", self.account_id
            )
            positions = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_positions WHERE account_id=$1", self.account_id
            )
            fills = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_fills WHERE idempotency_key=$1",
                payload["request"]["idempotency_key"],
            )
        self.assertEqual(decisions, 1)
        self.assertEqual(positions, 1)
        self.assertEqual(fills, 1)

    async def test_reusing_entry_key_with_different_payload_is_rejected(self):
        payload = self.entry_payload()
        await self.persist_entry(payload)
        conflicting = self.entry_payload()
        conflicting["request"]["entry_quote_price"] = "9.99"
        with self.assertRaises(IdempotencyConflict):
            await self.persist_entry(conflicting)

    async def test_entry_exit_and_duplicate_exit_reconcile_position(self):
        payload = self.entry_payload("paper-roundtrip-002")
        await self.persist_entry(payload)
        exit_request = {
            "idempotency_key": "paper-roundtrip-002:exit",
            "exit_quote_price": "1.40", "quote_age_ms": 120,
            "exit_reason": "take_profit",
            "exit_context": {"source": "paper_supervisor", "rule_version": "exit-v1"},
        }
        exit_fill = {
            "filled_size_sol": "0.055", "token_quantity": "0.0398",
            "effective_price": "1.397", "fee_sol": "0.000055",
            "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004",
        }
        closed_position = {
            "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
            "realized_net_pnl_sol": "0.004", "closed": True,
            "requested_reduction_bps": 0, "exit_review_required": False,
        }
        kwargs = dict(
            account_id=self.account_id, position_id=payload["position"]["position_id"],
            request=exit_request, fill=exit_fill, position=closed_position,
        )
        first, second = await asyncio.gather(
            record_exit(self.pool, **kwargs), record_exit(self.pool, **kwargs)
        )
        self.assertEqual({first["replayed"], second["replayed"]}, {False, True})
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status,remaining_token_quantity,realized_net_pnl_sol,version "
                "FROM paper_positions WHERE position_id=$1",
                payload["position"]["position_id"],
            )
            fills = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_fills WHERE idempotency_key=$1",
                exit_request["idempotency_key"],
            )
        self.assertEqual(row["status"], "closed")
        self.assertEqual(Decimal(row["remaining_token_quantity"]), Decimal("0"))
        self.assertEqual(Decimal(row["realized_net_pnl_sol"]), Decimal("0.004"))
        self.assertEqual(row["version"], 2)
        async with self.pool.acquire() as conn:
            exit_row = await conn.fetchrow(
                "SELECT exit_reason,exit_context FROM paper_fills WHERE idempotency_key=$1",
                exit_request["idempotency_key"],
            )
        self.assertEqual(exit_row["exit_reason"], "take_profit")
        exit_context = exit_row["exit_context"]
        if isinstance(exit_context, str):
            exit_context = json.loads(exit_context)
        self.assertEqual(exit_context["source"], "paper_supervisor")
        self.assertEqual(fills, 1)

    async def test_closed_adaptive_trade_persists_net_edge_outcome_once(self):
        payload = self.entry_payload("paper-edge-history-001")
        payload["evidence"]["adaptive_edge"] = {"regime": 2, "setup": 17}
        await self.persist_entry(payload)
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request={"idempotency_key": "paper-edge-history-001:exit"},
            fill={"filled_size_sol": "0.055", "token_quantity": "0.0398",
                  "effective_price": "1.397", "fee_sol": "0.000055",
                  "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004"},
            position={"remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                      "realized_net_pnl_sol": "0.004", "closed": True},
        )
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT regime,setup,net_return_fraction,source FROM paper_edge_outcomes WHERE position_id=$1",
                payload["position"]["position_id"],
            )
            count = await conn.fetchval(
                "SELECT count(*) FROM paper_edge_outcomes WHERE position_id=$1",
                payload["position"]["position_id"],
            )
            manifest_row = await conn.fetchrow(
                """SELECT manifest_digest,manifest,attempt_count,gross_lamports,
                          success_cost_lamports,failed_cost_lamports,rent_loss_lamports,
                          net_lamports,entry_notional_lamports
                   FROM trade_cost_manifests WHERE trade_id=$1""",
                payload["position"]["position_id"],
            )
        self.assertEqual(row["regime"], 2)
        self.assertEqual(row["setup"], 17)
        self.assertAlmostEqual(float(row["net_return_fraction"]), 0.004 / 0.05005, places=10)
        self.assertEqual(row["source"], "reconciled_paper_fill_ledger")
        self.assertEqual(count, 1)
        self.assertIsNotNone(manifest_row)
        manifest = manifest_row["manifest"]
        if isinstance(manifest, str):
            manifest = json.loads(manifest)
        digest_payload = {key: value for key, value in manifest.items()
                          if key != "manifest_digest"}
        self.assertEqual(manifest["source"], "paper_model_fills")
        self.assertEqual(manifest["attempt_count"], 2)
        self.assertEqual(manifest_row["attempt_count"], 2)
        self.assertEqual(manifest_row["success_cost_lamports"], 105_000)
        self.assertEqual(manifest_row["failed_cost_lamports"], 0)
        self.assertEqual(manifest_row["rent_loss_lamports"], 0)
        self.assertEqual(manifest_row["net_lamports"], 4_000_000)
        self.assertEqual(manifest_row["gross_lamports"], 4_105_000)
        self.assertEqual(manifest_row["entry_notional_lamports"], 50_050_000)
        self.assertEqual(manifest_row["manifest_digest"], canonical_sha256(digest_payload))
        self.assertEqual(manifest["manifest_digest"], manifest_row["manifest_digest"])

    async def test_exit_engine_state_is_fill_derived_cas_protected_and_restorable(self):
        payload = self.entry_payload("paper-exit-engine-state-001")
        await self.persist_entry(payload)
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            position_id = payload["position"]["position_id"]
            get_path = f"/internal/v1/paper/accounts/{self.account_id}/positions/{position_id}/exit-engine-state"

            def signed_headers(method, path, body=b""):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, method, path, body)
                return {
                    "Content-Type": "application/json",
                    "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                }

            response = await client.get(get_path, headers=signed_headers("GET", get_path))
            self.assertEqual(response.status, 200)
            initial = await response.json()
            expected_entry = (Decimal("0.05") + Decimal("0.00005")) / Decimal("0.0398")
            self.assertAlmostEqual(float(initial["entry_price"]), float(expected_entry), places=12)
            self.assertEqual(initial["version"], 0)
            self.assertFalse(initial["first_take_profit_taken"])

            post_path = "/internal/v1/paper/exit-engine-state"
            update = {
                "account_id": str(self.account_id), "position_id": position_id,
                "entry_price": str(expected_entry), "peak_price": str(expected_entry * Decimal("1.4")),
                "first_take_profit_taken": True, "observed_at_ms": 1000, "expected_version": 0,
            }
            raw = json.dumps(update, separators=(",", ":")).encode()
            response = await client.post(post_path, data=raw, headers=signed_headers("POST", post_path, raw))
            self.assertEqual(response.status, 200)
            self.assertEqual((await response.json())["version"], 1)

            response = await client.get(get_path, headers=signed_headers("GET", get_path))
            self.assertEqual(response.status, 200)
            restored = await response.json()
            self.assertEqual(restored["version"], 1)
            self.assertTrue(restored["first_take_profit_taken"])
            self.assertAlmostEqual(float(restored["peak_price"]), float(expected_entry * Decimal("1.4")), places=12)

            stale = dict(update, peak_price=str(expected_entry * Decimal("1.5")))
            raw_stale = json.dumps(stale, separators=(",", ":")).encode()
            response = await client.post(post_path, data=raw_stale, headers=signed_headers("POST", post_path, raw_stale))
            self.assertEqual(response.status, 409)
        finally:
            await client.close()

    async def test_authenticated_edge_history_api_returns_reconciled_persisted_outcomes(self):
        payload = self.entry_payload("paper-edge-api-001")
        payload["evidence"]["adaptive_edge"] = {"regime": 2, "setup": 17}
        await self.persist_entry(payload)
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request={"idempotency_key": "paper-edge-api-001:exit"},
            fill={"filled_size_sol": "0.055", "token_quantity": "0.0398",
                  "effective_price": "1.397", "fee_sol": "0.000055",
                  "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004"},
            position={"remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                      "realized_net_pnl_sol": "0.004", "closed": True},
        )
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = f"/internal/v1/paper/accounts/{self.account_id}/edge-history"
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
            response = await client.get(
                path + "?limit=10",
                headers={
                    "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                },
            )
            self.assertEqual(response.status, 200)
            body = await response.json()
            self.assertEqual(body["reconciliation"], "passed")
            self.assertNotIn("total", body)
            self.assertNotIn("offset", body)
            self.assertFalse(body["has_more"])
            async with self.pool.acquire() as conn:
                outcome_id = await conn.fetchval(
                    "SELECT outcome_id FROM paper_edge_outcomes WHERE position_id=$1",
                    "paper-edge-api-001",
                )
            self.assertEqual(body["next_cursor"], outcome_id)
            self.assertEqual(body["outcomes"][0]["position_id"], "paper-edge-api-001")
            self.assertEqual(body["outcomes"][0]["regime"], 2)
            self.assertEqual(body["outcomes"][0]["setup"], 17)

            # A corrupted fill ledger must not be presented as reconciled to learners.
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "UPDATE paper_fills SET realized_net_pnl_sol='0.003' WHERE position_id=$1 AND side='sell'",
                    "paper-edge-api-001",
                )
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
            response = await client.get(path + "?limit=10", headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce,
                "X-PumpPilot-Signature": signature,
            })
            self.assertEqual(response.status, 200)
            corrupted = await response.json()
            self.assertEqual(corrupted["outcomes"], [])
        finally:
            await client.close()

    async def test_edge_history_keyset_pagination_survives_outcome_inserted_between_pages(self):
        async def close_position(key):
            payload = self.entry_payload(key)
            payload["evidence"]["adaptive_edge"] = {"regime": 2, "setup": 17}
            await self.persist_entry(payload)
            await record_exit(
                self.pool, account_id=self.account_id,
                position_id=payload["position"]["position_id"],
                request={"idempotency_key": f"{key}:exit"},
                fill={"filled_size_sol": "0.055", "token_quantity": "0.0398",
                      "effective_price": "1.397", "fee_sol": "0.000055",
                      "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004"},
                position={"remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                          "realized_net_pnl_sol": "0.004", "closed": True},
            )

        await close_position("paper-keyset-001")
        await close_position("paper-keyset-002")
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = f"/internal/v1/paper/accounts/{self.account_id}/edge-history"

            async def signed_get(query):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
                response = await client.get(
                    path + query,
                    headers={
                        "X-PumpPilot-Timestamp": timestamp,
                        "X-PumpPilot-Nonce": nonce,
                        "X-PumpPilot-Signature": signature,
                    },
                )
                self.assertEqual(response.status, 200)
                return await response.json()

            # Page 1 returns only the first outcome and a cursor to resume from.
            first = await signed_get("?limit=1")
            self.assertEqual(len(first["outcomes"]), 1)
            self.assertEqual(first["outcomes"][0]["position_id"], "paper-keyset-001")
            self.assertTrue(first["has_more"])
            self.assertIsInstance(first["next_cursor"], int)

            # A close commits between page 1 and page 2. With offset
            # pagination this changed `total` and aborted the whole
            # refresh; with the keyset cursor the next page simply picks
            # it up, with no duplicates and no error.
            await close_position("paper-keyset-003")

            second = await signed_get(f"?after_outcome_id={first['next_cursor']}&limit=1")
            self.assertEqual(len(second["outcomes"]), 1)
            self.assertEqual(second["outcomes"][0]["position_id"], "paper-keyset-002")
            self.assertTrue(second["has_more"])
            self.assertGreater(second["next_cursor"], first["next_cursor"])

            third = await signed_get(f"?after_outcome_id={second['next_cursor']}&limit=1")
            self.assertEqual(len(third["outcomes"]), 1)
            self.assertEqual(third["outcomes"][0]["position_id"], "paper-keyset-003")
            self.assertFalse(third["has_more"])
            self.assertGreater(third["next_cursor"], second["next_cursor"])
            self.assertNotIn("total", third)
            self.assertNotIn("offset", third)

            # Invalid cursors fail closed with the same pagination error.
            for bad_query in ("?after_outcome_id=-1&limit=1", "?after_outcome_id=abc&limit=1",
                              "?limit=0", "?limit=1001"):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
                response = await client.get(
                    path + bad_query,
                    headers={
                        "X-PumpPilot-Timestamp": timestamp,
                        "X-PumpPilot-Nonce": nonce,
                        "X-PumpPilot-Signature": signature,
                    },
                )
                self.assertEqual(response.status, 400, bad_query)
        finally:
            await client.close()

    async def test_provider_slot_heartbeat_advances_after_reconnect(self):
        provider = Provider(
            f"heartbeat-reconnect-{self.account_id.hex}",
            "wss://heartbeat.example/ws",
            "https://heartbeat.example/rpc",
        )
        await register_provider(self.pool, provider)
        await mark_provider_connected(self.pool, provider.provider_id)
        await update_heartbeat(self.pool, provider.provider_id, 1000)

        async with self.pool.acquire() as conn:
            first = await conn.fetchrow(
                """SELECT last_slot,last_heartbeat_at,connected
                   FROM collector_feeds WHERE provider_id=$1""",
                provider.provider_id,
            )
        self.assertIsNotNone(first)
        self.assertEqual(first["last_slot"], 1000)
        self.assertTrue(first["connected"])

        await mark_provider_disconnected(self.pool, provider.provider_id, "websocket_timeout")
        await register_provider(self.pool, provider)
        await mark_provider_connected(self.pool, provider.provider_id)
        await update_heartbeat(self.pool, provider.provider_id, 1007)

        async with self.pool.acquire() as conn:
            current = await conn.fetchrow(
                """SELECT f.last_slot,f.last_heartbeat_at,f.connected,
                          c.latest_seen_slot,c.last_observed_slot,c.last_notification_at
                   FROM collector_feeds f
                   JOIN collector_provider_checkpoints c USING(provider_id)
                   WHERE f.provider_id=$1""",
                provider.provider_id,
            )
        self.assertIsNotNone(current)
        self.assertTrue(current["connected"])
        self.assertEqual(current["last_slot"], 1007)
        self.assertEqual(current["latest_seen_slot"], 1007)
        self.assertEqual(current["last_observed_slot"], 1007)
        self.assertGreater(current["last_heartbeat_at"], first["last_heartbeat_at"])
        self.assertGreater(current["last_notification_at"], first["last_heartbeat_at"])

    async def test_authenticated_market_context_uses_fresh_pair_snapshots_and_rpc_health(self):
        mint = "TokenMint111111111111111111111111111111111"
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE collector_feeds SET enabled=FALSE")
        provider_a = Provider(f"rpc-a-{self.account_id.hex}", "wss://rpc-a.example", "https://rpc-a.example")
        provider_b = Provider(f"rpc-b-{self.account_id.hex}", "wss://rpc-b.example", "https://rpc-b.example")
        for provider in (provider_a, provider_b):
            await register_provider(self.pool, provider)
            await mark_provider_connected(self.pool, provider.provider_id)
            await update_heartbeat(self.pool, provider.provider_id, 1000)
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            for minutes_ago, price, liquidity in ((2, "1.0", "10000"), (1, "0.8", "5000")):
                await conn.execute(
                    "INSERT INTO collector_market_snapshots(token_mint,pair_address,target_is_base,price_usd,liquidity_usd,observed_at,raw_payload) VALUES($1,'pair-context-1',TRUE,$2,$3,$4,'{}'::jsonb)",
                    mint, price, liquidity, now - timedelta(minutes=minutes_ago),
                )
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = f"/internal/v1/market/{mint}/context"
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "GET", path, b"")
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": provider_a.provider_id,
                "SOLANA_PROVIDER_B_ID": provider_b.provider_id,
            }):
                response = await client.get(path, headers={
                    "X-PumpPilot-Timestamp": timestamp, "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                })
            self.assertEqual(response.status, 200)
            body = await response.json()
            self.assertTrue(body["feed_healthy"], body)
            self.assertTrue(body["market_data_fresh"])
            self.assertAlmostEqual(body["price_change_pct"], -20.0, places=6)
            self.assertAlmostEqual(body["liquidity_drop_pct"], 50.0, places=6)
            self.assertFalse(body["sell_quote_fresh"])
            self.assertFalse(body["limitations"]["automatic_exit_allowed"])
        finally:
            await client.close()

    async def test_strategy_observation_audits_rejects_and_is_idempotent(self):
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = "/internal/v1/paper/observation"
            body = {
                "account_id": str(self.account_id),
                "observation_id": "candidate-observation-reject-001",
                "mint": "TokenMint111111111111111111111111111111111",
                "decision": {
                    "action": "Reject", "score": 12, "research_mode": True,
                    "stages_passed": 2, "stages_total": 7,
                    "reasons": ["organic_demand_not_confirmed"],
                },
                "evidence": {
                    "indicator_intelligence": {"version": 1, "values": [0.1] * 16},
                    "provider_agreement_coverage_pct": 100.0,
                },
                "engine_version": "test-adaptive-indicators",
                "observed_at_ms": int(time.time() * 1000) - 2 * 3600 * 1000,
            }
            raw = json.dumps(body, separators=(",", ":")).encode()
            replay_body = dict(body, observed_at_ms=body["observed_at_ms"] + 5000)
            replay_raw = json.dumps(replay_body, separators=(",", ":")).encode()
            statuses = []
            for payload_raw in (raw, replay_raw):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, "POST", path, payload_raw)
                response = await client.post(path, data=payload_raw, headers={
                    "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
                })
                statuses.append(response.status)
                result = await response.json()
            self.assertEqual(statuses, [201, 200])
            self.assertTrue(result["idempotent_replay"])

            conflicting = dict(body)
            conflicting["decision"] = dict(body["decision"], score=13)
            raw_conflict = json.dumps(conflicting, separators=(",", ":")).encode()
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "POST", path, raw_conflict)
            response = await client.post(path, data=raw_conflict, headers={
                "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
            })
            self.assertEqual(response.status, 409)
            async with self.pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT action,score,research_mode FROM paper_strategy_observations WHERE account_id=$1 AND observation_id=$2",
                    self.account_id, body["observation_id"],
                )
            self.assertEqual(row["action"], "Reject")
            self.assertEqual(row["score"], 12)
            self.assertTrue(row["research_mode"])

            observed_at = datetime.fromtimestamp(body["observed_at_ms"] / 1000, tz=timezone.utc)
            prices = ["1.0", "1.1", "0.9", "1.2", "1.05", "1.1"]
            async with self.pool.acquire() as conn:
                for index, price in enumerate(prices):
                    await conn.execute(
                        """INSERT INTO collector_market_snapshots
                           (token_mint,pair_address,target_is_base,price_usd,liquidity_usd,
                            observed_at,raw_payload)
                           VALUES($1,'ShadowPair111',TRUE,$2,10000,$3,'{}'::jsonb)""",
                        body["mint"], Decimal(price), observed_at + timedelta(seconds=index * 60),
                    )
            from collector.shadow_outcomes import label_matured_observations
            labelled = await label_matured_observations(self.pool, limit=1000)
            self.assertEqual(labelled, 1)
            async with self.pool.acquire() as conn:
                shadow = await conn.fetchrow(
                    """SELECT horizon_seconds,sample_count,max_gap_seconds,
                              shadow_return_fraction,indicator_features,label_source
                       FROM paper_strategy_shadow_outcomes
                       WHERE account_id=$1 AND observation_id=$2""",
                    self.account_id, body["observation_id"],
                )
            self.assertEqual(shadow["horizon_seconds"], 300)
            self.assertEqual(shadow["sample_count"], 6)
            self.assertEqual(shadow["max_gap_seconds"], 60)
            self.assertEqual(shadow["label_source"], "dexscreener_same_pair_snapshot_path")
            features = shadow["indicator_features"]
            if isinstance(features, str):
                features = json.loads(features)
            self.assertEqual(features["version"], 1)
        finally:
            await client.close()

    async def test_strategy_observation_persists_calibration_mode_label(self):
        # PAPER calibration mode (D1): the optional calibration_mode flag
        # is accepted, stored, and part of the idempotency comparison;
        # a non-boolean value is rejected by the strict decision shape.
        # Reset the shared singleton row first: other calibration tests
        # mutate its caps, and this test asserts the seeded defaults.
        await self.set_calibration_mode(enabled=False)
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = "/internal/v1/paper/observation"

            async def post(body, method="POST"):
                raw = json.dumps(body, separators=(",", ":")).encode()
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, method, path, raw)
                return await client.post(path, data=raw, headers={
                    "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
                })

            body = {
                "account_id": str(self.account_id),
                "observation_id": "candidate-observation-calibration-001",
                "mint": "TokenMint111111111111111111111111111111111",
                "decision": {
                    "action": "EnterPaperResearch", "score": 86, "research_mode": True,
                    "calibration_mode": True,
                    "stages_passed": 7, "stages_total": 7,
                    "reasons": ["calibration_mode_edge_uncalibrated"],
                },
                "evidence": {
                    "indicator_intelligence": {"version": 1, "values": [0.1] * 16},
                    "provider_agreement_coverage_pct": 100.0,
                },
                "engine_version": "test-calibration-mode",
                "observed_at_ms": 1796198400000,
            }
            response = await post(body)
            self.assertEqual(response.status, 201)
            replay = await post(body)
            self.assertEqual(replay.status, 200)
            self.assertTrue((await replay.json())["idempotent_replay"])
            async with self.pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT action,research_mode,calibration_mode FROM paper_strategy_observations WHERE account_id=$1 AND observation_id=$2",
                    self.account_id, body["observation_id"],
                )
            self.assertEqual(row["action"], "EnterPaperResearch")
            self.assertTrue(row["research_mode"])
            self.assertTrue(row["calibration_mode"])
            # Same observation with the flag flipped conflicts.
            conflicting = dict(body)
            conflicting["decision"] = dict(body["decision"], calibration_mode=False)
            self.assertEqual((await post(conflicting)).status, 409)
            # A non-boolean flag is an invalid decision shape.
            invalid = dict(body)
            invalid["observation_id"] = "candidate-observation-calibration-002"
            invalid["decision"] = dict(body["decision"], calibration_mode="yes")
            self.assertEqual((await post(invalid)).status, 400)
            # The runtime calibration payload carries the mode object
            # (seeded disabled) for the daemon's pre-check.
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            calibration_path = "/internal/v1/runtime/calibration"
            signature = internal_request_signature(
                secret, timestamp, nonce, "GET", calibration_path, b"")
            response = await client.get(calibration_path, headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
            })
            self.assertEqual(response.status, 200)
            payload = await response.json()
            mode = payload["calibration_mode"]
            self.assertFalse(mode["enabled"])
            self.assertEqual(mode["max_trades"], 30)
            self.assertEqual(mode["max_notional_sol"], 1.0)
            self.assertEqual(mode["max_loss_sol"], 0.5)
            self.assertEqual(mode["trades_opened"], 0)
        finally:
            await client.close()

    async def test_authenticated_position_directive_persists_reduction_and_is_idempotent(self):
        payload = self.entry_payload("paper-directive-001")
        await self.persist_entry(payload)
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            path = "/internal/v1/paper/position-directive"
            body = {
                "directive_id": "directive-paper-directive-001",
                "account_id": str(self.account_id),
                "position_id": payload["position"]["position_id"],
                "action": "reduce_exposure", "basis_points": 2500,
                "reason": "persistent_liquidity_decline",
            }
            raw = json.dumps(body, separators=(",", ":")).encode()
            for replay in (False, True):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, "POST", path, raw)
                response = await client.post(path, data=raw, headers={
                    "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
                })
                self.assertEqual(response.status, 200)
                self.assertEqual((await response.json())["idempotent_replay"], replay)
            async with self.pool.acquire() as conn:
                position = await conn.fetchrow(
                    "SELECT requested_reduction_bps FROM paper_positions WHERE position_id=$1",
                    payload["position"]["position_id"],
                )
                count = await conn.fetchval(
                    "SELECT count(*) FROM paper_position_directives WHERE directive_id=$1",
                    body["directive_id"],
                )
            self.assertEqual(position["requested_reduction_bps"], 2500)
            self.assertEqual(count, 1)
        finally:
            await client.close()

    async def test_adaptive_controller_state_is_durable_monotonic_and_idempotent(self):
        payload = self.entry_payload("paper-controller-state-001")
        await self.persist_entry(payload)
        secret = "internal-paper-integration-secret-000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            position_id = payload["position"]["position_id"]
            post_path = "/internal/v1/paper/controller-state"
            body = {
                "account_id": str(self.account_id), "position_id": position_id,
                "adverse_observations": 2, "observed_at_ms": 1000, "expected_previous_observed_at_ms": 0,
            }
            raw = json.dumps(body, separators=(",", ":")).encode()
            for replay in (False, True):
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(secret, timestamp, nonce, "POST", post_path, raw)
                response = await client.post(post_path, data=raw, headers={
                    "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
                })
                self.assertEqual(response.status, 200)
                self.assertEqual((await response.json())["idempotent_replay"], replay)

            stale = dict(body, adverse_observations=1, observed_at_ms=1001, expected_previous_observed_at_ms=0)
            raw_stale = json.dumps(stale, separators=(",", ":")).encode()
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "POST", post_path, raw_stale)
            response = await client.post(post_path, data=raw_stale, headers={
                "Content-Type": "application/json", "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
            })
            self.assertEqual(response.status, 409)

            get_path = f"/internal/v1/paper/accounts/{self.account_id}/positions/{position_id}/controller-state"
            timestamp = str(int(time.time()))
            nonce = "nonce-" + uuid.uuid4().hex
            signature = internal_request_signature(secret, timestamp, nonce, "GET", get_path, b"")
            response = await client.get(get_path, headers={
                "X-PumpPilot-Timestamp": timestamp,
                "X-PumpPilot-Nonce": nonce, "X-PumpPilot-Signature": signature,
            })
            self.assertEqual(response.status, 200)
            state = await response.json()
            self.assertTrue(state["restored"])
            self.assertEqual(state["adverse_observations"], 2)
            self.assertEqual(state["observed_at_ms"], 1000)
        finally:
            await client.close()

    async def test_integrity_freeze_is_durable_and_audited(self):
        await freeze_paper_account(self.pool, self.account_id, "test_integrity_failure")
        async with self.pool.acquire() as conn:
            account = await conn.fetchrow(
                "SELECT paused,entries_frozen FROM paper_accounts WHERE account_id=$1",
                self.account_id,
            )
            event = await conn.fetchrow(
                "SELECT event_type,reason FROM paper_integrity_events WHERE account_id=$1 ORDER BY event_id DESC LIMIT 1",
                self.account_id,
            )
        self.assertTrue(account["paused"])
        self.assertTrue(account["entries_frozen"])
        self.assertEqual(event["event_type"], "supervisor_freeze")
        self.assertEqual(event["reason"], "test_integrity_failure")

    async def test_frozen_account_rejects_new_entry(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE paper_accounts SET entries_frozen=TRUE WHERE account_id=$1",
                self.account_id,
            )
        with self.assertRaises(PaperAccountUnavailable):
            await self.persist_entry(self.entry_payload("paper-frozen-003"))

    async def test_negative_realized_pnl_is_persisted_without_clamping(self):
        payload = self.entry_payload("paper-loss-roundtrip-004")
        await self.persist_entry(payload)
        exit_request = {"idempotency_key": "paper-loss-roundtrip-004:exit"}
        exit_fill = {
            "filled_size_sol": "0.02", "token_quantity": "0.0398",
            "effective_price": "0.50", "fee_sol": "0.00002",
            "slippage_fraction": "0.01", "realized_net_pnl_sol": "-0.030",
        }
        closed_position = {
            "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
            "realized_net_pnl_sol": "-0.030", "closed": True,
        }
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request=exit_request, fill=exit_fill, position=closed_position,
        )
        async with self.pool.acquire() as conn:
            pnl = await conn.fetchval(
                "SELECT realized_net_pnl_sol FROM paper_positions WHERE position_id=$1",
                payload["position"]["position_id"],
            )
        self.assertEqual(Decimal(pnl), Decimal("-0.030"))


    async def test_closed_trade_persists_indicator_vector_for_adaptive_learning(self):
        payload = self.entry_payload("paper-indicator-learning-009")
        payload["evidence"]["adaptive_edge"] = {"regime": 1, "setup": 7}
        payload["evidence"]["indicator_intelligence"] = {
            "version": 1, "regime": 1, "alignment": 0,
            "bullish_votes": 9, "bearish_votes": 1,
            "conflict_ratio": 0.1, "trend_strength": 0.4,
            "volatility_ratio": 1.1, "values": [0.25] * 16,
        }
        await self.persist_entry(payload)
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request={"idempotency_key": "paper-indicator-learning-009:exit"},
            fill={
                "filled_size_sol": "0.05", "token_quantity": "0.0398",
                "effective_price": "1.30", "fee_sol": "0.00005",
                "slippage_fraction": "0.004", "realized_net_pnl_sol": "0.001",
            },
            position={
                "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": "0.001", "closed": True,
            },
        )
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT regime,setup,indicator_features FROM paper_edge_outcomes WHERE position_id=$1",
                payload["position"]["position_id"],
            )
        self.assertEqual(row["regime"], 1)
        self.assertEqual(row["setup"], 7)
        features = row["indicator_features"]
        if isinstance(features, str):
            features = json.loads(features)
        self.assertEqual(features["version"], 1)
        self.assertEqual(len(features["values"]), 16)
        self.assertEqual(features["values"], [0.25] * 16)

    async def test_partial_position_recovers_after_pool_restart(self):
        payload = self.entry_payload("paper-restart-partial-005")
        await self.persist_entry(payload)
        first_exit = {
            "idempotency_key": "paper-restart-partial-005:exit-1",
            "exit_quote_price": "1.50", "quote_age_ms": 100,
        }
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request=first_exit,
            fill={
                "filled_size_sol": "0.03", "token_quantity": "0.0199",
                "effective_price": "1.50", "fee_sol": "0.00003",
                "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.002",
            },
            position={
                "remaining_token_quantity": "0.0199",
                "remaining_cost_basis_sol": "0.025025",
                "realized_net_pnl_sol": "0.002", "closed": False,
                "requested_reduction_bps": 0, "exit_review_required": False,
            },
        )

        # A fresh pool models a collector process restart: recovery reads only
        # committed PostgreSQL state, not the previous process's in-memory book.
        await self.pool.close()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        recovered = await recover_account_snapshot(self.pool, self.account_id)
        self.assertEqual(recovered["reconciliation"], "passed")
        self.assertEqual(recovered["open_position_count"], 1)
        self.assertEqual(recovered["risk"]["risk_snapshot_completeness"], "partial")
        self.assertEqual(Decimal(recovered["risk"]["realized_net_pnl_total_sol"]), Decimal("0.002"))
        self.assertEqual(Decimal(recovered["risk"]["open_cost_basis_exposure_sol"]), Decimal("0.025025"))
        self.assertEqual(Decimal(recovered["risk"]["daily_realized_pnl_24h_sol"]), Decimal("0.002"))
        self.assertFalse(recovered["risk"]["mark_to_market_available"])
        position = recovered["positions"][0]
        self.assertEqual(Decimal(position["remaining_token_quantity"]), Decimal("0.0199"))
        self.assertEqual(Decimal(position["remaining_cost_basis_sol"]), Decimal("0.025025"))
        self.assertEqual(Decimal(position["realized_net_pnl_sol"]), Decimal("0.002"))
        self.assertEqual(position["fill_count"], 2)
        self.assertEqual(set(recovered["seen_idempotency_keys"]),
                         {"paper-restart-partial-005", "paper-restart-partial-005:exit-1"})

        second_exit = {"idempotency_key": "paper-restart-partial-005:exit-2"}
        await record_exit(
            self.pool, account_id=self.account_id,
            position_id=payload["position"]["position_id"],
            request=second_exit,
            fill={
                "filled_size_sol": "0.03", "token_quantity": "0.0199",
                "effective_price": "1.51", "fee_sol": "0.00003",
                "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.003",
            },
            position={
                "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": "0.005", "closed": True,
                "requested_reduction_bps": 0, "exit_review_required": False,
            },
        )
        recovered_closed = await recover_account_snapshot(self.pool, self.account_id)
        self.assertEqual(recovered_closed["open_position_count"], 0)
        self.assertEqual(recovered_closed["closed_position_count"], 1)
        self.assertEqual(Decimal(recovered_closed["positions"][0]["realized_net_pnl_sol"]), Decimal("0.005"))
        self.assertEqual(recovered_closed["positions"][0]["fill_count"], 3)

    async def test_recovery_fails_closed_on_position_snapshot_drift(self):
        payload = self.entry_payload("paper-recovery-corruption-006")
        await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE paper_positions SET remaining_cost_basis_sol=0.99 WHERE position_id=$1",
                payload["position"]["position_id"],
            )
        with self.assertRaises(PaperLedgerCorruption):
            await recover_account_snapshot(self.pool, self.account_id)


    async def test_reusing_entry_key_with_different_fill_is_rejected(self):
        payload = self.entry_payload("paper-entry-fill-conflict-007")
        await self.persist_entry(payload)
        conflicting = self.entry_payload("paper-entry-fill-conflict-007")
        conflicting["fill"]["fee_sol"] = "0.00006"
        conflicting["position"]["remaining_cost_basis_sol"] = "0.05006"
        with self.assertRaises(IdempotencyConflict):
            await self.persist_entry(conflicting)

    async def test_exit_snapshot_mismatch_is_rejected_without_mutating_position(self):
        payload = self.entry_payload("paper-exit-snapshot-conflict-008")
        await self.persist_entry(payload)
        with self.assertRaises(ValueError):
            await record_exit(
                self.pool, account_id=self.account_id,
                position_id=payload["position"]["position_id"],
                request={"idempotency_key": "paper-exit-snapshot-conflict-008:exit"},
                fill={
                    "filled_size_sol": "0.02", "token_quantity": "0.0199",
                    "effective_price": "1.0", "fee_sol": "0.00002",
                    "slippage_fraction": "0.01", "realized_net_pnl_sol": "0.001",
                },
                position={
                    "remaining_token_quantity": "0.01",
                    "remaining_cost_basis_sol": "0.025025",
                    "realized_net_pnl_sol": "0.001", "closed": False,
                },
            )
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT remaining_token_quantity,remaining_cost_basis_sol,realized_net_pnl_sol,version "
                "FROM paper_positions WHERE position_id=$1",
                payload["position"]["position_id"],
            )
        self.assertEqual(Decimal(row["remaining_token_quantity"]), Decimal("0.0398"))
        self.assertEqual(Decimal(row["remaining_cost_basis_sol"]), Decimal("0.05005"))
        self.assertEqual(Decimal(row["realized_net_pnl_sol"]), Decimal("0"))
        self.assertEqual(row["version"], 1)


    async def test_invalid_exit_reason_is_rejected_before_ledger_mutation(self):
        payload = self.entry_payload("paper-exit-invalid-reason-010")
        await self.persist_entry(payload)
        with self.assertRaisesRegex(ValueError, "invalid_exit_reason"):
            await record_exit(
                self.pool, account_id=self.account_id,
                position_id=payload["position"]["position_id"],
                request={
                    "idempotency_key": "paper-exit-invalid-reason-010:exit",
                    "exit_reason": "profitable_because_ai_said_so",
                },
                fill={
                    "filled_size_sol": "0.055", "token_quantity": "0.0398",
                    "effective_price": "1.397", "fee_sol": "0.000055",
                    "slippage_fraction": "0.002", "realized_net_pnl_sol": "0.004",
                },
                position={
                    "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                    "realized_net_pnl_sol": "0.004", "closed": True,
                },
            )
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status,version FROM paper_positions WHERE position_id=$1",
                payload["position"]["position_id"],
            )
            count = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_fills WHERE position_id=$1 AND side='sell'",
                payload["position"]["position_id"],
            )
        self.assertEqual(row["status"], "open")
        self.assertEqual(row["version"], 1)
        self.assertEqual(count, 0)


    async def test_closed_trade_battery_partial_exit_replay_scoring_and_learning(self):
        """Ten deterministic PAPER cycles: entry -> partial -> final close -> learner."""
        position_ids = []
        for index in range(10):
            key = f"paper-e2e-battery-{self.account_id.hex}-{index:02d}"
            payload = self.entry_payload(key)
            payload["request"]["mint"] = f"synthetic-battery-mint-{index:02d}"
            payload["evidence"]["adaptive_edge"] = {"regime": index % 3, "setup": 20 + index}
            payload["fill"]["token_quantity"] = "0.04"
            payload["position"]["remaining_token_quantity"] = "0.04"
            await self.persist_entry(payload)
            position_id = payload["position"]["position_id"]
            position_ids.append(position_id)

            partial_pnl = "0.0004" if index % 2 == 0 else "-0.0004"
            final_pnl = "0.0006" if index % 2 == 0 else "-0.0006"
            total_pnl = "0.001" if index % 2 == 0 else "-0.001"
            partial_request = {
                "idempotency_key": key + ":partial-1",
                "exit_reason": "signal_reversal",
                "exit_context": {"battery_case": index, "phase": "partial"},
            }
            partial_fill = {
                "filled_size_sol": "0.013", "token_quantity": "0.01",
                "effective_price": "1.3", "fee_sol": "0.000013",
                "slippage_fraction": "0.002", "realized_net_pnl_sol": partial_pnl,
            }
            partial_position = {
                "remaining_token_quantity": "0.03",
                "remaining_cost_basis_sol": "0.0375375",
                "realized_net_pnl_sol": partial_pnl, "closed": False,
                "requested_reduction_bps": 0, "exit_review_required": False,
            }
            partial_kwargs = dict(
                account_id=self.account_id, position_id=position_id,
                request=partial_request, fill=partial_fill, position=partial_position,
            )
            first_partial, replay_partial = await asyncio.gather(
                record_exit(self.pool, **partial_kwargs),
                record_exit(self.pool, **partial_kwargs),
            )
            self.assertEqual({first_partial["replayed"], replay_partial["replayed"]}, {False, True})

            final_request = {
                "idempotency_key": key + ":final",
                "exit_reason": "take_profit",
                "exit_context": {"battery_case": index, "phase": "final"},
            }
            final_fill = {
                "filled_size_sol": "0.042", "token_quantity": "0.03",
                "effective_price": "1.4", "fee_sol": "0.000042",
                "slippage_fraction": "0.002", "realized_net_pnl_sol": final_pnl,
            }
            final_position = {
                "remaining_token_quantity": "0",
                "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": total_pnl, "closed": True,
                "requested_reduction_bps": 0, "exit_review_required": False,
            }
            final_kwargs = dict(
                account_id=self.account_id, position_id=position_id,
                request=final_request, fill=final_fill, position=final_position,
            )
            first_final = await record_exit(self.pool, **final_kwargs)
            replay_final = await record_exit(self.pool, **final_kwargs)
            self.assertFalse(first_final["replayed"])
            self.assertTrue(replay_final["replayed"])

        async with self.pool.acquire() as conn:
            positions = await conn.fetch(
                """SELECT position_id,status,remaining_token_quantity,
                          remaining_cost_basis_sol,realized_net_pnl_sol,version
                   FROM paper_positions WHERE position_id=ANY($1::text[])""",
                position_ids,
            )
            fill_counts = await conn.fetch(
                """SELECT position_id,side,count(*) AS fills
                   FROM paper_fills WHERE position_id=ANY($1::text[])
                   GROUP BY position_id,side""",
                position_ids,
            )
            score_count = await conn.fetchval(
                "SELECT count(*) FROM paper_trade_scores WHERE position_id=ANY($1::text[])",
                position_ids,
            )
            edge_count = await conn.fetchval(
                "SELECT count(*) FROM paper_edge_outcomes WHERE position_id=ANY($1::text[])",
                position_ids,
            )
            learner_rows = await conn.fetch(
                """SELECT position_id,regime,setup,net_return_fraction,source
                   FROM paper_edge_outcomes WHERE position_id=ANY($1::text[])
                   ORDER BY position_id""",
                position_ids,
            )
        self.assertEqual(len(positions), 10)
        self.assertTrue(all(row["status"] == "closed" for row in positions))
        self.assertTrue(all(Decimal(row["remaining_token_quantity"]) == 0 for row in positions))
        self.assertTrue(all(Decimal(row["remaining_cost_basis_sol"]) == 0 for row in positions))
        self.assertEqual(
            sorted(Decimal(row["realized_net_pnl_sol"]) for row in positions),
            [Decimal("-0.001")] * 5 + [Decimal("0.001")] * 5,
        )
        self.assertTrue(all(row["version"] == 3 for row in positions))
        self.assertEqual(sum(row["fills"] for row in fill_counts if row["side"] == "sell"), 20)
        self.assertEqual(score_count, 10)
        self.assertEqual(edge_count, 10)
        self.assertEqual(len(learner_rows), 10)
        self.assertTrue(all(row["source"] == "reconciled_paper_fill_ledger" for row in learner_rows))
        self.assertEqual(
            sum(Decimal(row["net_return_fraction"]) > 0 for row in learner_rows), 5
        )
        self.assertEqual(
            sum(Decimal(row["net_return_fraction"]) < 0 for row in learner_rows), 5
        )

    # PAPER calibration mode (D1): the singleton row is the authoritative
    # gate; the ledger enforces it in the same transaction as the entry.

    async def set_calibration_mode(self, *, enabled, max_trades=30,
                                   max_notional_sol="1.0", max_loss_sol="0.5",
                                   trades_opened=0, notional_opened_sol="0",
                                   realized_loss_sol="0", expires_in_days=3):
        # enabled_at is 2 days ago; the window lasts expires_in_days from
        # then, so the default (3) expires tomorrow and 1 expires yesterday.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_calibration_mode
                   SET enabled=$1, enabled_at=now() - interval '2 days',
                       enabled_by='integration-test',
                       enable_reason='integration test',
                       expires_at=now() - interval '2 days' + ($2 || ' days')::interval,
                       max_trades=$3, max_notional_sol=$4, max_loss_sol=$5,
                       trades_opened=$6, notional_opened_sol=$7,
                       realized_loss_sol=$8, disabled_at=NULL, disabled_reason=NULL,
                       updated_at=now()
                   WHERE id=1""",
                enabled, str(expires_in_days), max_trades,
                Decimal(max_notional_sol), Decimal(max_loss_sol),
                trades_opened, Decimal(notional_opened_sol),
                Decimal(realized_loss_sol),
            )

    async def calibration_mode_row(self):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow("SELECT * FROM paper_calibration_mode WHERE id=1")

    def calibration_entry_payload(self, key):
        payload = self.entry_payload(key)
        payload["decision"] = {
            "action": "EnterPaperResearch", "score": 86, "research_mode": True,
            "calibration_mode": True,
            "stages_passed": 7, "stages_total": 7,
            "reasons": ["calibration_mode_edge_uncalibrated"],
        }
        return payload

    async def persist_calibration_entry(self, payload, account_id, observed_at=None):
        return await record_entry(
            self.pool, account_id=account_id,
            decision=payload["decision"], evidence=payload["evidence"],
            request=payload["request"], fill=payload["fill"],
            position=payload["position"], engine_version="integration-test",
            observed_at=observed_at or datetime.now(timezone.utc),
        )

    async def test_calibration_entry_rejected_when_mode_disabled(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=False)
        payload = self.calibration_entry_payload("paper-calibration-disabled-001")
        with self.assertRaisesRegex(ValueError, "calibration_mode_disabled"):
            await self.persist_calibration_entry(payload, research_id)
        async with self.pool.acquire() as conn:
            self.assertEqual(
                await conn.fetchval("SELECT COUNT(*) FROM paper_positions WHERE account_id=$1", research_id), 0)
            self.assertEqual(
                await conn.fetchval("SELECT COUNT(*) FROM paper_decisions WHERE account_id=$1", research_id), 0)

    async def test_calibration_entry_rejected_when_expired(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        # enabled_at 2 days ago, window of 1 day: expires_at is yesterday.
        await self.set_calibration_mode(enabled=True, expires_in_days=1)
        payload = self.calibration_entry_payload("paper-calibration-expired-001")
        with self.assertRaisesRegex(ValueError, "calibration_mode_disabled"):
            await self.persist_calibration_entry(payload, research_id)

    async def test_calibration_entry_with_backdated_observed_at_still_rejected_when_expired(self):
        # The expiry gate judges server time, never the client-supplied
        # observed_at: a backdated observation must not outlive the window.
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True, expires_in_days=1)
        payload = self.calibration_entry_payload("paper-calibration-backdated-001")
        backdated = datetime.now(timezone.utc) - timedelta(days=3)
        with self.assertRaisesRegex(ValueError, "calibration_mode_disabled"):
            await self.persist_calibration_entry(payload, research_id, observed_at=backdated)

    async def test_calibration_flag_requires_research_entry(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True)
        payload = self.entry_payload("paper-calibration-nonresearch-001")
        payload["decision"]["calibration_mode"] = True
        with self.assertRaisesRegex(ValueError, "calibration_mode_research_account_only"):
            await self.persist_calibration_entry(payload, research_id)

    async def test_calibration_entry_counts_and_labels_when_enabled(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True)
        payload = self.calibration_entry_payload("paper-calibration-enabled-001")
        await self.persist_calibration_entry(payload, research_id)
        async with self.pool.acquire() as conn:
            decision = await conn.fetchrow(
                "SELECT action,research_mode,calibration_mode FROM paper_decisions WHERE account_id=$1",
                research_id)
            position = await conn.fetchrow(
                "SELECT calibration_mode FROM paper_positions WHERE account_id=$1",
                research_id)
        self.assertEqual(decision["action"], "EnterPaperResearch")
        self.assertTrue(decision["research_mode"])
        self.assertTrue(decision["calibration_mode"])
        self.assertTrue(position["calibration_mode"])
        mode = await self.calibration_mode_row()
        self.assertTrue(mode["enabled"])
        self.assertEqual(mode["trades_opened"], 1)
        self.assertEqual(Decimal(mode["notional_opened_sol"]), Decimal("0.05005"))

    async def test_calibration_entry_rejected_when_notional_budget_exhausted(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True, notional_opened_sol="0.99")
        payload = self.calibration_entry_payload("paper-calibration-notional-001")
        # 0.99 already counted + 0.05005 for this trade crosses the 1.0 cap.
        with self.assertRaisesRegex(ValueError, "calibration_budget_exhausted"):
            await self.persist_calibration_entry(payload, research_id)
        mode = await self.calibration_mode_row()
        self.assertTrue(mode["enabled"])
        self.assertEqual(Decimal(mode["notional_opened_sol"]), Decimal("0.99"))

    async def test_calibration_mode_latches_off_when_trade_budget_reached(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True, max_trades=1)
        payload = self.calibration_entry_payload("paper-calibration-trades-001")
        await self.persist_calibration_entry(payload, research_id)
        mode = await self.calibration_mode_row()
        self.assertFalse(mode["enabled"])
        self.assertEqual(mode["disabled_reason"], "budget_exhausted:max_trades")
        second = self.calibration_entry_payload("paper-calibration-trades-002")
        with self.assertRaisesRegex(ValueError, "calibration_mode_disabled"):
            await self.persist_calibration_entry(second, research_id)

    async def test_calibration_exits_fold_realized_losses_and_latch_at_max_loss(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=True, max_loss_sol="0.03")
        payload = self.calibration_entry_payload("paper-calibration-loss-001")
        await self.persist_calibration_entry(payload, research_id)
        # Partial exit losing 0.01: counted, mode stays enabled.
        await record_exit(
            self.pool, account_id=research_id,
            position_id=payload["position"]["position_id"],
            request={"idempotency_key": "paper-calibration-loss-001:exit-1"},
            fill={
                "filled_size_sol": "0.02", "token_quantity": "0.0199",
                "effective_price": "0.50", "fee_sol": "0.00002",
                "slippage_fraction": "0.01", "realized_net_pnl_sol": "-0.01",
            },
            position={
                "remaining_token_quantity": "0.0199", "remaining_cost_basis_sol": "0.025025",
                "realized_net_pnl_sol": "-0.01", "closed": False,
            },
        )
        mode = await self.calibration_mode_row()
        self.assertTrue(mode["enabled"])
        self.assertEqual(Decimal(mode["realized_loss_sol"]), Decimal("0.01"))
        # Final exit losing 0.02 more: cumulative 0.03 reaches the cap and latches off.
        await record_exit(
            self.pool, account_id=research_id,
            position_id=payload["position"]["position_id"],
            request={"idempotency_key": "paper-calibration-loss-001:exit-2"},
            fill={
                "filled_size_sol": "0.03", "token_quantity": "0.0199",
                "effective_price": "0.50", "fee_sol": "0.00003",
                "slippage_fraction": "0.01", "realized_net_pnl_sol": "-0.02",
            },
            position={
                "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": "-0.03", "closed": True,
            },
        )
        mode = await self.calibration_mode_row()
        self.assertFalse(mode["enabled"])
        self.assertEqual(Decimal(mode["realized_loss_sol"]), Decimal("0.03"))
        self.assertEqual(mode["disabled_reason"], "budget_exhausted:max_loss_sol")

    async def test_standard_research_entry_unaffected_when_mode_disabled(self):
        research_id = await create_paper_account(self.pool, "research", "integration calibration research")
        await self.set_calibration_mode(enabled=False)
        payload = self.entry_payload("paper-calibration-standard-001")
        payload["decision"] = {
            "action": "EnterPaperResearch", "score": 86, "research_mode": True,
            "stages_passed": 7, "stages_total": 7, "reasons": [],
        }
        await self.persist_calibration_entry(payload, research_id)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT research_mode,calibration_mode FROM paper_decisions WHERE account_id=$1",
                research_id)
        self.assertTrue(row["research_mode"])
        self.assertFalse(row["calibration_mode"])

if __name__ == "__main__":
    unittest.main()
