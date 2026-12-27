"""Educational prior (F1-F3, migration 160) integration tests.

Against PostgreSQL: the constructor inserts a versioned artifact
(superseding the previous active one), the daemon-facing endpoints
serve and persist shadow reports under signed HTTP, the runtime
calibration payload exposes the read surface, and a miscalibrated
report latches the artifact off (auto-retirement). Nothing here
touches the learner ledger: the final test asserts the edge-history
surface and paper_edge_outcomes are untouched by the whole flow.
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
from collector.build_bucket_prior import build_artifact, insert_artifact
from collector.paper_ledger import create_paper_account
from collector.test_database_guard import integration_database_url

DATABASE_URL = integration_database_url()
SECRET = "edge-prior-secret-000000000000000000000000"
NOW_MS = 1_767_000_000_000


def _shadow_rows():
    rows = []
    for i in range(80):
        rows.append({
            "account_id": "acc-fixture", "observation_id": f"prior-obs-{i}",
            "horizon_seconds": 900,
            "observed_at_ms": NOW_MS - 86_400_000 + i * 1000,
            "shadow_return_fraction": -0.10 + (i % 9) * 0.02,
        })
    return rows


def _assessment(scope, regime, setup, *, status="ok", n_real=25):
    block = {
        "action": "Block", "sample_count": n_real + 5,
        "mean_net_return": -0.031, "lower_confidence_bound": -0.05,
        "reason": "negative_or_zero_mean_net_edge",
    }
    real = {
        "action": "ReduceResearchOnly", "sample_count": n_real,
        "mean_net_return": None, "lower_confidence_bound": None,
        "reason": "insufficient_closed_trade_sample",
    }
    return {
        "scope": scope, "regime": regime, "setup": setup,
        "source": "synthetic_prior", "n_real": n_real,
        "kappa_eff": 5.0 if status == "ok" else 0.0,
        "prior_mean": -0.031, "prior_status": status,
        "signal_review": False, "combined": block, "real_only": real,
    }


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class EdgePriorIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(
            self.pool, "research", "integration edge prior research")
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_edge_prior_shadow")
            await conn.execute("DELETE FROM paper_edge_prior_artifacts")
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", SECRET)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_edge_prior_shadow")
            await conn.execute("DELETE FROM paper_edge_prior_artifacts")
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

    async def _insert_artifact(self):
        artifact, _ = build_artifact(_shadow_rows(), kappa=5, built_at_ms=NOW_MS)
        return await insert_artifact(DATABASE_URL, artifact)

    async def test_no_artifact_is_the_pre_prior_system(self):
        response = await self.signed("GET", "/internal/v1/paper/edge-prior")
        self.assertEqual(response.status, 200)
        self.assertEqual((await response.json())["status"], "none")
        status = await self.signed("GET", "/internal/v1/runtime/calibration")
        payload = await status.json()
        self.assertIsNone(payload["edge_prior"]["artifact"])
        self.assertEqual(payload["edge_prior"]["prior_status"], "none")
        self.assertEqual(payload["edge_prior"]["shadow"], [])

    async def test_artifact_lifecycle_and_shadow_surface(self):
        version = await self._insert_artifact()
        self.assertEqual(version, 1)
        response = await self.signed("GET", "/internal/v1/paper/edge-prior")
        self.assertEqual(response.status, 200)
        document = await response.json()
        self.assertEqual(document["status"], "active")
        self.assertEqual(document["artifact_version"], 1)
        self.assertEqual(document["kappa"], 5)
        self.assertEqual(len(document["pseudo_values"]), 5)
        self.assertEqual(document["source"], "synthetic_prior")

        report = {
            "account_id": str(self.account_id), "artifact_version": 1,
            "source": "synthetic_prior", "prior_status": "ok",
            "assessments": [
                _assessment("regime", 2, None),
                _assessment("bucket", 2, 17),
            ],
            "observed_at_ms": NOW_MS,
        }
        posted = await self.signed("POST", "/internal/v1/paper/edge-prior-shadow", report)
        self.assertEqual(posted.status, 201)
        self.assertEqual((await posted.json())["rows"], 2)

        status = await self.signed("GET", "/internal/v1/runtime/calibration")
        surface = (await status.json())["edge_prior"]
        self.assertEqual(surface["artifact"]["version"], 1)
        self.assertEqual(surface["prior_status"], "ok")
        self.assertEqual(len(surface["shadow"]), 2)
        regime_row = next(r for r in surface["shadow"] if r["scope"] == "regime")
        self.assertEqual(regime_row["source"], "synthetic_prior")
        self.assertEqual(regime_row["n_real"], 25)
        self.assertEqual(regime_row["combined_action"], "Block")
        self.assertEqual(regime_row["real_only_action"], "ReduceResearchOnly")
        self.assertEqual(surface["shadow_updated_at_ms"], NOW_MS)

        # A second insert supersedes the first; the GET serves v2.
        version2 = await self._insert_artifact()
        self.assertEqual(version2, 2)
        document = await (await self.signed("GET", "/internal/v1/paper/edge-prior")).json()
        self.assertEqual(document["artifact_version"], 2)
        async with self.pool.acquire() as conn:
            statuses = await conn.fetch(
                "SELECT version, status FROM paper_edge_prior_artifacts ORDER BY version")
        self.assertEqual([(r["version"], r["status"]) for r in statuses],
                         [(1, "superseded"), (2, "active")])

    async def test_miscalibrated_report_latches_the_artifact_off(self):
        await self._insert_artifact()
        report = {
            "account_id": str(self.account_id), "artifact_version": 1,
            "source": "synthetic_prior", "prior_status": "miscalibrated",
            "assessments": [_assessment("regime", 2, None, status="miscalibrated")],
            "observed_at_ms": NOW_MS,
        }
        posted = await self.signed("POST", "/internal/v1/paper/edge-prior-shadow", report)
        self.assertEqual(posted.status, 201)
        self.assertTrue((await posted.json())["artifact_latched_miscalibrated"])
        # No active artifact remains: the daemon falls back to no prior.
        document = await (await self.signed("GET", "/internal/v1/paper/edge-prior")).json()
        self.assertEqual(document["status"], "none")
        status = await self.signed("GET", "/internal/v1/runtime/calibration")
        self.assertEqual((await status.json())["edge_prior"]["prior_status"],
                         "miscalibrated")

    async def test_shadow_report_validation(self):
        await self._insert_artifact()
        base = {
            "account_id": str(self.account_id), "artifact_version": 1,
            "source": "synthetic_prior", "prior_status": "ok",
            "assessments": [_assessment("regime", 2, None)],
            "observed_at_ms": NOW_MS,
        }
        unknown_version = dict(base, artifact_version=99)
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", unknown_version)).status, 400)
        extra = dict(base, bogus=1)
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", extra)).status, 400)
        bad_scope = json.loads(json.dumps(base))
        bad_scope["assessments"][0]["setup"] = 17  # regime rows carry no setup
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", bad_scope)).status, 400)
        bad_action = json.loads(json.dumps(base))
        bad_action["assessments"][0]["combined"]["action"] = "AllowEverything"
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", bad_action)).status, 400)
        unknown_account = dict(base, account_id=str(uuid.uuid4()))
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", unknown_account)).status, 404)
        wrong_source = dict(base, source="real_cohort")
        self.assertEqual((await self.signed(
            "POST", "/internal/v1/paper/edge-prior-shadow", wrong_source)).status, 400)

    async def test_prior_flow_never_touches_the_learner_ledger(self):
        await self._insert_artifact()
        report = {
            "account_id": str(self.account_id), "artifact_version": 1,
            "source": "synthetic_prior", "prior_status": "ok",
            "assessments": [_assessment("regime", 2, None)],
            "observed_at_ms": NOW_MS,
        }
        await self.signed("POST", "/internal/v1/paper/edge-prior-shadow", report)
        async with self.pool.acquire() as conn:
            outcomes = await conn.fetchval(
                "SELECT COUNT(*) FROM paper_edge_outcomes WHERE account_id=$1",
                self.account_id)
        self.assertEqual(outcomes, 0)


if __name__ == "__main__":
    unittest.main()
