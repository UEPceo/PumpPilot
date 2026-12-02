import json
import os
import time
import unittest
import uuid

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.api import create_app
from collector.paper_ledger import create_paper_account
from collector.auth import internal_request_signature

DATABASE_URL = os.getenv("DATABASE_URL")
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
        self.client = TestClient(TestServer(
            create_app(self.pool, JWT_SECRET, INTERNAL_SECRET)
        ))
        await self.client.start_server()
        self.key = f"runtime-paper-{self.account_id}"

    async def asyncTearDown(self):
        await self.client.close()
        await self.pool.close()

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

    async def test_authenticated_entry_snapshot_exit_and_idempotent_retry(self):
        entry_path = "/internal/v1/paper/entry"
        payload = self.entry_body()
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
        self.assertEqual((await closed.json())["status"], "closed")

        final_snapshot = await self.client.get(
            snapshot_path, headers=self.signed_headers("GET", snapshot_path)
        )
        self.assertEqual(final_snapshot.status, 200)
        final_state = await final_snapshot.json()
        self.assertEqual(final_state["open_position_count"], 0)
        self.assertEqual(final_state["closed_position_count"], 1)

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
