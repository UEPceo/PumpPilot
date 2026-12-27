"""Cohort bootstrap (P1-P3, migration 158) tests.

Unit tests pin the pure lane verdict (`bootstrap_mode_rejection`);
integration tests pin the transactional behaviour against PostgreSQL:
labels propagate decision -> position -> sealed outcome, bootstrap
entries count against BOTH the bootstrap counters and the shared
calibration budgets (gross notional, no recycling), the fixed size is
a hard cap, and the kill criteria latch the lane off in the exit
transaction. The P2 shadow endpoint is exercised over signed HTTP.
"""
import json
import os
import time
import unittest
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.api import create_app
from collector.auth import internal_request_signature
from collector.paper_ledger import (
    bootstrap_mode_rejection,
    create_paper_account,
    record_entry,
    record_exit,
)
from collector.test_database_guard import integration_database_url

DATABASE_URL = os.environ.get("PUMPPILOT_TEST_DATABASE_URL") or integration_database_url()


def _mode_row(**overrides):
    row = {
        "enabled": True,
        "realized_loss_sol": Decimal("0"),
        "kill_max_realized_loss_sol": Decimal("0.25"),
        "consecutive_losses": 0,
        "max_consecutive_losses": 5,
    }
    row.update(overrides)
    return row


class BootstrapModeRejectionUnitTests(unittest.TestCase):
    def test_missing_row_rejects(self):
        self.assertEqual(bootstrap_mode_rejection(None), "bootstrap_mode_disabled")

    def test_disabled_row_rejects(self):
        self.assertEqual(
            bootstrap_mode_rejection(_mode_row(enabled=False)),
            "bootstrap_mode_disabled",
        )

    def test_enabled_row_below_thresholds_admits(self):
        self.assertIsNone(bootstrap_mode_rejection(_mode_row()))
        self.assertIsNone(bootstrap_mode_rejection(_mode_row(
            realized_loss_sol=Decimal("0.249"), consecutive_losses=4)))

    def test_loss_threshold_reached_rejects(self):
        self.assertEqual(
            bootstrap_mode_rejection(_mode_row(realized_loss_sol=Decimal("0.25"))),
            "bootstrap_kill_criterion_reached",
        )
        self.assertEqual(
            bootstrap_mode_rejection(_mode_row(realized_loss_sol=Decimal("0.40"))),
            "bootstrap_kill_criterion_reached",
        )

    def test_streak_threshold_reached_rejects(self):
        self.assertEqual(
            bootstrap_mode_rejection(_mode_row(consecutive_losses=5)),
            "bootstrap_kill_criterion_reached",
        )


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class BootstrapCohortIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(
            self.pool, "research", "integration bootstrap research")
        # Idempotency keys are global in the ledger; suffixing them per
        # run keeps the tests re-runnable against a shared database.
        self.run_id = uuid.uuid4().hex[:8]
        await self.set_calibration_mode(enabled=True)
        await self.set_bootstrap_mode(enabled=False)

    async def asyncTearDown(self):
        await self.set_bootstrap_mode(enabled=False)
        await self.pool.close()

    async def set_calibration_mode(self, *, enabled, max_trades=30,
                                   max_notional_sol="1.0", max_loss_sol="0.5"):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_calibration_mode
                   SET enabled=$1, enabled_at=now() - interval '2 days',
                       enabled_by='integration-test',
                       enable_reason='integration test',
                       expires_at=now() + interval '1 day',
                       max_trades=$2, max_notional_sol=$3, max_loss_sol=$4,
                       trades_opened=0, notional_opened_sol=0,
                       realized_loss_sol=0, disabled_at=NULL,
                       disabled_reason=NULL, updated_at=now()
                   WHERE id=1""",
                enabled, max_trades, Decimal(max_notional_sol),
                Decimal(max_loss_sol),
            )

    async def set_bootstrap_mode(self, *, enabled, size_sol="0.25",
                                 kill_max_realized_loss_sol="0.25",
                                 max_consecutive_losses=5):
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_bootstrap_mode
                   SET enabled=$1,
                       enabled_at=CASE WHEN $1 THEN now() ELSE enabled_at END,
                       enabled_by='integration-test',
                       enable_reason='integration test',
                       size_sol=$2, kill_max_realized_loss_sol=$3,
                       max_consecutive_losses=$4,
                       trades_opened=0, notional_opened_sol=0,
                       realized_loss_sol=0, consecutive_losses=0,
                       disabled_at=NULL, disabled_reason=NULL,
                       updated_at=now()
                   WHERE id=1""",
                enabled, Decimal(size_sol),
                Decimal(kill_max_realized_loss_sol), max_consecutive_losses,
            )

    async def bootstrap_mode_row(self):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow("SELECT * FROM paper_bootstrap_mode WHERE id=1")

    def entry_payload(self, key, *, filled="0.05"):
        key = f"{key}-{self.run_id}"
        # Truncate (never round up) to the NUMERIC(38,18) storage
        # precision: the stored remaining quantity can then never be
        # below the quantity a later full exit sells.
        quantity = str((Decimal(filled) / Decimal("1.255")).quantize(
            Decimal("0.000000000000000001"), rounding="ROUND_DOWN"))
        fee = str(Decimal(filled) * Decimal("0.001"))
        return {
            "decision": {
                "action": "EnterPaperResearch", "score": 86, "research_mode": True,
                "calibration_mode": True,
                "cohort_source": "bootstrap",
                "edge_exception": "bootstrap_no_cohort",
                "stages_passed": 7, "stages_total": 7,
                "reasons": ["calibration_mode_edge_uncalibrated",
                            "strategy_edge_not_yet_proven_research_sample_only"],
            },
            "evidence": {
                "provider_agreement_coverage_pct": 100.0,
                "provider_count": 2, "slot_gap_detected": False,
                "synthetic": True, "fixture_id": "bootstrap-integration",
                "adaptive_edge": {"regime": 2, "setup": 17},
            },
            "request": {
                "idempotency_key": key, "mint": "synthetic-mint-bootstrap",
                "entry_quote_price": "1.25", "quote_age_ms": 100,
            },
            "fill": {
                "filled_size_sol": filled, "token_quantity": quantity,
                "effective_price": "1.255", "fee_sol": fee,
                "slippage_fraction": "0.004", "partial": False,
            },
            "position": {
                "position_id": key, "remaining_token_quantity": quantity,
                "remaining_cost_basis_sol": str(Decimal(filled) + Decimal(fee)),
                "realized_net_pnl_sol": "0",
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

    async def close_position(self, key, pnl, *, exit_key):
        payload = self.entry_payload(key)
        key = payload["position"]["position_id"]
        exit_key = f"{exit_key}-{self.run_id}"
        quantity = payload["position"]["remaining_token_quantity"]
        return await record_exit(
            self.pool, account_id=self.account_id, position_id=key,
            request={"idempotency_key": exit_key},
            fill={
                "filled_size_sol": "0.05", "token_quantity": quantity,
                "effective_price": "0.50", "fee_sol": "0.00002",
                "slippage_fraction": "0.01", "realized_net_pnl_sol": pnl,
            },
            position={
                "remaining_token_quantity": "0", "remaining_cost_basis_sol": "0",
                "realized_net_pnl_sol": pnl, "closed": True,
            },
        )

    async def test_bootstrap_entry_rejected_while_lane_disabled(self):
        payload = self.entry_payload("bootstrap-disabled-001")
        with self.assertRaisesRegex(ValueError, "bootstrap_mode_disabled"):
            await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            self.assertEqual(await conn.fetchval(
                "SELECT COUNT(*) FROM paper_positions WHERE account_id=$1",
                self.account_id), 0)
        mode = await self.bootstrap_mode_row()
        self.assertEqual(mode["trades_opened"], 0)

    async def test_bootstrap_labels_unpaired_or_unexpected_rejected(self):
        await self.set_bootstrap_mode(enabled=True)
        unpaired = self.entry_payload("bootstrap-unpaired-001")
        del unpaired["decision"]["edge_exception"]
        with self.assertRaisesRegex(ValueError, "bootstrap_labels_unpaired"):
            await self.persist_entry(unpaired)
        orphan = self.entry_payload("bootstrap-orphan-001")
        orphan["decision"]["cohort_source"] = "normal"
        with self.assertRaisesRegex(ValueError, "bootstrap_labels_unpaired"):
            await self.persist_entry(orphan)
        bad_value = self.entry_payload("bootstrap-badvalue-001")
        bad_value["decision"]["edge_exception"] = "some_other_exception"
        with self.assertRaisesRegex(ValueError, "invalid_edge_exception"):
            await self.persist_entry(bad_value)

    async def test_bootstrap_requires_calibration_mode(self):
        await self.set_bootstrap_mode(enabled=True)
        payload = self.entry_payload("bootstrap-nocal-001")
        payload["decision"]["calibration_mode"] = False
        with self.assertRaisesRegex(ValueError, "bootstrap_requires_calibration_mode"):
            await self.persist_entry(payload)

    async def test_bootstrap_entry_labels_counters_and_shared_budget(self):
        await self.set_bootstrap_mode(enabled=True)
        payload = self.entry_payload("bootstrap-enabled-001")
        await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            decision = await conn.fetchrow(
                "SELECT cohort_source,edge_exception FROM paper_decisions WHERE account_id=$1",
                self.account_id)
            position = await conn.fetchrow(
                "SELECT cohort_source,calibration_mode FROM paper_positions WHERE account_id=$1",
                self.account_id)
            calibration = await conn.fetchrow(
                "SELECT trades_opened,notional_opened_sol FROM paper_calibration_mode WHERE id=1")
        self.assertEqual(decision["cohort_source"], "bootstrap")
        self.assertEqual(decision["edge_exception"], "bootstrap_no_cohort")
        self.assertEqual(position["cohort_source"], "bootstrap")
        self.assertTrue(position["calibration_mode"])
        mode = await self.bootstrap_mode_row()
        self.assertEqual(mode["trades_opened"], 1)
        # Gross notional: filled + fee, the same committed cost the
        # calibration counters charge (0.05 + 0.00005).
        self.assertEqual(Decimal(mode["notional_opened_sol"]), Decimal("0.05005"))
        # Bootstrap trades count against the shared calibration budget.
        self.assertEqual(calibration["trades_opened"], 1)
        self.assertEqual(Decimal(calibration["notional_opened_sol"]), Decimal("0.05005"))

    async def test_bootstrap_entry_rejected_above_lane_size(self):
        await self.set_bootstrap_mode(enabled=True)
        payload = self.entry_payload("bootstrap-oversize-001", filled="0.30")
        with self.assertRaisesRegex(ValueError, "bootstrap_size_exceeded"):
            await self.persist_entry(payload)
        mode = await self.bootstrap_mode_row()
        self.assertEqual(mode["trades_opened"], 0)

    async def test_normal_calibration_entry_ignores_bootstrap_state(self):
        await self.set_bootstrap_mode(enabled=True)
        payload = self.entry_payload("bootstrap-normal-001")
        del payload["decision"]["cohort_source"]
        del payload["decision"]["edge_exception"]
        await self.persist_entry(payload)
        async with self.pool.acquire() as conn:
            decision = await conn.fetchrow(
                "SELECT cohort_source,edge_exception FROM paper_decisions WHERE account_id=$1",
                self.account_id)
        self.assertEqual(decision["cohort_source"], "normal")
        self.assertIsNone(decision["edge_exception"])
        mode = await self.bootstrap_mode_row()
        self.assertEqual(mode["trades_opened"], 0)

    async def test_bootstrap_loss_close_latches_lane_and_labels_outcome(self):
        await self.set_bootstrap_mode(enabled=True, kill_max_realized_loss_sol="0.02")
        payload = self.entry_payload("bootstrap-kill-loss-001")
        await self.persist_entry(payload)
        await self.close_position(
            "bootstrap-kill-loss-001", "-0.02",
            exit_key="bootstrap-kill-loss-001:exit-1")
        mode = await self.bootstrap_mode_row()
        self.assertFalse(mode["enabled"])
        self.assertEqual(mode["disabled_reason"], "bootstrap_kill:realized_loss_limit")
        self.assertEqual(Decimal(mode["realized_loss_sol"]), Decimal("0.02"))
        async with self.pool.acquire() as conn:
            outcome = await conn.fetchrow(
                "SELECT cohort_source FROM paper_edge_outcomes WHERE account_id=$1",
                self.account_id)
        self.assertEqual(outcome["cohort_source"], "bootstrap")

    async def test_bootstrap_consecutive_losses_latch_and_win_resets(self):
        await self.set_bootstrap_mode(enabled=True, max_consecutive_losses=2)
        first = self.entry_payload("bootstrap-streak-001")
        await self.persist_entry(first)
        await self.close_position(
            "bootstrap-streak-001", "-0.001", exit_key="bootstrap-streak-001:exit-1")
        mode = await self.bootstrap_mode_row()
        self.assertTrue(mode["enabled"])
        self.assertEqual(mode["consecutive_losses"], 1)
        # A winning close resets the streak.
        second = self.entry_payload("bootstrap-streak-002")
        await self.persist_entry(second)
        await self.close_position(
            "bootstrap-streak-002", "0.001", exit_key="bootstrap-streak-002:exit-1")
        mode = await self.bootstrap_mode_row()
        self.assertTrue(mode["enabled"])
        self.assertEqual(mode["consecutive_losses"], 0)
        # Two fresh consecutive losses latch the lane.
        for suffix in ("003", "004"):
            entry = self.entry_payload(f"bootstrap-streak-{suffix}")
            await self.persist_entry(entry)
            await self.close_position(
                f"bootstrap-streak-{suffix}", "-0.001",
                exit_key=f"bootstrap-streak-{suffix}:exit-1")
        mode = await self.bootstrap_mode_row()
        self.assertFalse(mode["enabled"])
        self.assertEqual(mode["disabled_reason"], "bootstrap_kill:consecutive_losses")
        self.assertEqual(mode["consecutive_losses"], 2)

    async def test_bootstrap_shadow_endpoint_and_status_views(self):
        secret = "bootstrap-shadow-secret-00000000000000000000"
        app = create_app(self.pool, "jwt-integration-secret-000000000000000000", secret)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            async def signed(method, path, body=None):
                raw = json.dumps(body, separators=(",", ":")).encode() if body is not None else b""
                timestamp = str(int(time.time()))
                nonce = "nonce-" + uuid.uuid4().hex
                signature = internal_request_signature(
                    secret, timestamp, nonce, method, path, raw)
                headers = {
                    "Content-Type": "application/json",
                    "X-PumpPilot-Timestamp": timestamp,
                    "X-PumpPilot-Nonce": nonce,
                    "X-PumpPilot-Signature": signature,
                }
                if method == "POST":
                    return await client.post(path, data=raw, headers=headers)
                return await client.get(path, headers=headers)

            path = "/internal/v1/paper/bootstrap-shadow"
            before = await signed("GET", "/internal/v1/runtime/calibration")
            self.assertEqual(before.status, 200)
            shadow_total_before = (await before.json())[
                "calibration_mode"]["bootstrap"]["shadow"]["eligible_total"]
            body = {
                "account_id": str(self.account_id),
                "observation_id": f"bootstrap-shadow-obs-001-{self.run_id}",
                "mint": "TokenMint111111111111111111111111111111111",
                "action": "EnterPaperResearch", "score": 86,
                "stages_passed": 7, "stages_total": 7,
                "veto_codes": ["calibration_mode_edge_uncalibrated",
                               "strategy_edge_not_yet_proven_research_sample_only"],
                "evidence": {"decision": {"action": "EnterPaperResearch"}},
                "observed_at_ms": 1796198400000,
            }
            response = await signed("POST", path, body)
            self.assertEqual(response.status, 201)
            replay = await signed("POST", path, body)
            self.assertEqual(replay.status, 200)
            self.assertTrue((await replay.json())["idempotent_replay"])
            conflicting = dict(body, veto_codes=["calibration_mode_edge_uncalibrated"])
            self.assertEqual((await signed("POST", path, conflicting)).status, 409)
            bad_veto = dict(body, observation_id=f"bootstrap-shadow-obs-002-{self.run_id}",
                            veto_codes=["organic_demand_not_confirmed"])
            self.assertEqual((await signed("POST", path, bad_veto)).status, 400)
            extra = dict(body, observation_id=f"bootstrap-shadow-obs-003-{self.run_id}", bogus=1)
            self.assertEqual((await signed("POST", path, extra)).status, 400)

            # The runtime calibration payload exposes the lane state,
            # the three views and the shadow counters to the daemon.
            # The shadow counters are global by design, so assert the
            # delta this test caused rather than an absolute total.
            status = await signed("GET", "/internal/v1/runtime/calibration")
            self.assertEqual(status.status, 200)
            payload = await status.json()
            bootstrap = payload["calibration_mode"]["bootstrap"]
            self.assertFalse(bootstrap["enabled"])
            self.assertFalse(bootstrap["lane_open"])
            self.assertEqual(
                bootstrap["shadow"]["eligible_total"], shadow_total_before + 1)
            self.assertEqual(
                bootstrap["shadow"]["last_eligible_at_ms"], 1796198400000)
            self.assertEqual(bootstrap["views"]["bootstrap"]["trades_opened"], 0)
            self.assertEqual(bootstrap["views"]["normal"]["trades_opened"], 0)
            self.assertEqual(bootstrap["views"]["combined"]["trades_opened"], 0)
            self.assertEqual(bootstrap["notional_basis"], "gross_no_recycling")
        finally:
            await client.close()


if __name__ == "__main__":
    unittest.main()
