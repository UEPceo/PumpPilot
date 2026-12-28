"""Accelerated learning recalibration (migration 163) integration tests.

Against PostgreSQL: the daemon-facing endpoints record the
event-driven recalibration log, serve the latest record back for
trigger restoration, and expose it on the runtime calibration read
surface. The log is a record of computations, never an input: the
final test asserts the learner ledger (paper_edge_outcomes) is
untouched by the whole flow.
"""
import json
import os
import time
import unittest
import uuid

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.api import create_app
from collector.auth import internal_request_signature
from collector.paper_ledger import create_paper_account
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()
SECRET = "integration-learning-recalibration-secret-0000"
NOW_MS = 1_767_000_000_000
DIGEST = "b" * 64


def _body(account_id, outcome_count=5, previous=0, digest=DIGEST):
    return {
        "account_id": str(account_id),
        "outcome_count": outcome_count,
        "trigger_interval": 5,
        "previous_outcome_count": previous,
        "inputs_digest": digest,
        "computed_at_ms": NOW_MS,
        "report": {
            "version": 1,
            "outcome_count": outcome_count,
            "bootstrap_outcome_count": 0,
            "last_closed_at_ms": NOW_MS - 1000,
            "computed_at_ms": NOW_MS,
            "buckets": [{
                "regime": 2, "setup": 17, "learner_edge": None,
                "action": "ReduceResearchOnly", "sample_count": 5,
                "mean_net_return": None, "lower_confidence_bound": None,
                "risk_multiplier": 0.1,
                "reason": "insufficient_closed_trade_sample",
            }],
            "regimes": [{
                "regime": 2,
                "action": "ReduceResearchOnly", "sample_count": 5,
                "mean_net_return": None, "lower_confidence_bound": None,
                "risk_multiplier": 0.1,
                "reason": "insufficient_regime_closed_trade_sample",
            }],
            "walk_forward": {
                "status": "insufficient_data",
                "graduation_passed": False,
                "graduation_failures": ["oos_sample_below_minimum"],
                "eligible_closed_trades": 5,
                "oos_selected_closed_trades": 0,
                "oos_start_at_ms": None,
            },
        },
    }


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LearningRecalibrationIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(
            self.pool, "research", "integration learning recalibration research")
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_learning_recalibrations")
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", SECRET)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_learning_recalibrations")
        await self.pool.close()

    async def signed(self, method, path, body=None):
        raw = json.dumps(body, separators=(",", ":")).encode() if body is not None else b""
        timestamp = str(int(time.time()))
        nonce = "nonce-" + uuid.uuid4().hex
        signature = internal_request_signature(SECRET, timestamp, nonce, method, path, raw)
        headers = {
            "Content-Type": "application/json",
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }
        if method == "POST":
            return await self.client.post(path, data=raw, headers=headers)
        return await self.client.get(path, headers=headers)

    def latest_path(self):
        return f"/internal/v1/paper/accounts/{self.account_id}/learning-recalibration"

    async def test_no_record_is_the_pre_feature_system(self):
        response = await self.signed("GET", self.latest_path())
        self.assertEqual(response.status, 200)
        payload = await response.json()
        self.assertEqual(payload["status"], "none")
        self.assertEqual(payload["outcome_count"], 0)
        status = await self.signed("GET", "/internal/v1/runtime/calibration")
        surface = (await status.json())["learning_recalibration"]
        self.assertEqual(surface["status"], "none")
        self.assertIsNone(surface["latest"])

    async def test_record_latest_and_surface(self):
        posted = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration",
            _body(self.account_id))
        self.assertEqual(posted.status, 201)
        self.assertTrue((await posted.json())["persisted"])

        latest = await self.signed("GET", self.latest_path())
        self.assertEqual(latest.status, 200)
        payload = await latest.json()
        self.assertEqual(payload["status"], "recorded")
        self.assertEqual(payload["outcome_count"], 5)
        self.assertEqual(payload["inputs_digest"], DIGEST)
        self.assertEqual(payload["report"]["buckets"][0]["setup"], 17)

        # A second interval lands and becomes the latest.
        posted = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration",
            _body(self.account_id, outcome_count=10, previous=5, digest="c" * 64))
        self.assertEqual(posted.status, 201)
        latest = await self.signed("GET", self.latest_path())
        self.assertEqual((await latest.json())["outcome_count"], 10)

        status = await self.signed("GET", "/internal/v1/runtime/calibration")
        surface = (await status.json())["learning_recalibration"]
        self.assertEqual(surface["status"], "recorded")
        self.assertEqual(surface["recalibrations_recorded"], 2)
        self.assertEqual(surface["latest"]["outcome_count"], 10)

    async def test_duplicate_record_is_idempotent_but_conflict_fails_loud(self):
        body = _body(self.account_id)
        first = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration", body)
        self.assertEqual(first.status, 201)
        duplicate = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration", body)
        self.assertEqual(duplicate.status, 200)
        self.assertTrue((await duplicate.json())["duplicate"])
        conflict = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration",
            _body(self.account_id, digest="d" * 64))
        self.assertEqual(conflict.status, 409)

    async def test_invalid_records_are_rejected_whole(self):
        bad = _body(self.account_id)
        bad["report"]["outcome_count"] = 999
        response = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration", bad)
        self.assertEqual(response.status, 400)
        bad = _body(self.account_id)
        bad["inputs_digest"] = "not-a-digest"
        response = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration", bad)
        self.assertEqual(response.status, 400)
        unknown = _body(uuid.uuid4())
        response = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration", unknown)
        self.assertEqual(response.status, 404)

    async def test_recalibration_never_touches_the_learner_ledger(self):
        posted = await self.signed(
            "POST", "/internal/v1/paper/learning-recalibration",
            _body(self.account_id))
        self.assertEqual(posted.status, 201)
        async with self.pool.acquire() as conn:
            outcomes = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_edge_outcomes WHERE account_id=$1",
                self.account_id)
        self.assertEqual(outcomes, 0)


if __name__ == "__main__":
    unittest.main()
