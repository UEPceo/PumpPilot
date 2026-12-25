import json
import os
import time
import unittest
import uuid

import asyncpg
from aiohttp.test_utils import TestClient, TestServer

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.api import create_app
from collector.auth import internal_request_signature
from collector.live_gates import LiveGateError, require_live_gate
from collector.live_kill_switch import (
    engage_kill_switch,
    kill_switch_status,
    release_kill_switch,
)
from collector.paper_ledger import create_paper_account


DATABASE_URL = integration_database_url()
JWT_SECRET = "kill-switch-integration-jwt-secret"
OPERATOR = "kill-switch-integration"
REASON = "integration test halt"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LiveKillSwitchIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.internal_secret = "integration-internal-secret-32-chars!!"
        self.live_secret = "kill-switch-integration-live-secret-0123456789abcd"
        self.client = TestClient(
            TestServer(create_app(self.pool, JWT_SECRET, self.internal_secret, internal_live_secret=self.live_secret))
        )
        await self.client.start_server()
        self.research_id = await create_paper_account(
            self.pool, "research", "kill switch integration research",
        )
        async with self.pool.acquire() as conn:
            self.control_snapshot = await conn.fetch(
                "SELECT * FROM live_execution_controls",
            )
            # Engage disarms every armed control, so start from a clean
            # slate: earlier test modules may have left armed rows behind
            # in a reused database. The disarm write mirrors the one in
            # collector/live_kill_switch.py, so the migration 065 CHECKs
            # on disarmed rows hold.
            await conn.execute(
                """UPDATE live_execution_controls SET
                     mode='disabled',cluster=NULL,
                     max_trade_sol=0,max_daily_loss_sol=0,
                     max_open_positions=0,require_wallet_confirmation=TRUE,
                     armed_by_user=FALSE,armed_at=NULL,
                     armed_by=NULL,armed_reason=NULL,capital_sol=NULL,
                     updated_at=now()
                   WHERE mode='armed'""",
            )
            # Arm one control row so engage has a disarm to prove.
            # Migration 065 (audited arming) requires an explicitly chosen
            # cluster plus the arming operator, reason and capital on
            # armed rows; arming without them is rejected fail-closed.
            await conn.execute(
                """UPDATE live_execution_controls
                   SET mode='armed',cluster='devnet',armed_by_user=TRUE,
                       armed_at=now(),armed_by='integration-test',
                       armed_reason='live kill switch integration test arming',
                       capital_sol=100,
                       max_trade_sol=1,max_daily_loss_sol=1,max_open_positions=1
                   WHERE account_id=$1""",
                self.research_id,
            )
        await self._ensure_released()

    async def asyncTearDown(self):
        try:
            await self._reset_state()
        finally:
            await self.client.close()
            await self.pool.close()

    async def _ensure_released(self):
        status = await kill_switch_status(self.pool)
        if status["engaged"]:
            await release_kill_switch(
                self.pool, operator=OPERATOR, reason="integration cleanup",
            )

    async def _reset_state(self):
        await self._ensure_released()
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for row in self.control_snapshot:
                    await conn.execute(
                        """UPDATE live_execution_controls
                           SET mode=$2,cluster=$3,max_trade_sol=$4,
                               max_daily_loss_sol=$5,max_open_positions=$6,
                               require_wallet_confirmation=$7,armed_by_user=$8,
                               armed_at=$9,armed_by=$10,armed_reason=$11,
                               capital_sol=$12,updated_at=$13
                           WHERE account_id=$1""",
                        row["account_id"], row["mode"], row["cluster"],
                        row["max_trade_sol"], row["max_daily_loss_sol"],
                        row["max_open_positions"], row["require_wallet_confirmation"],
                        row["armed_by_user"], row["armed_at"], row["armed_by"],
                        row["armed_reason"], row["capital_sol"], row["updated_at"],
                    )

    async def _control_row(self, account_id):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(
                """SELECT mode,cluster,armed_by_user,armed_at,armed_by,
                          armed_reason,capital_sol
                   FROM live_execution_controls WHERE account_id=$1""",
                account_id,
            )

    async def _event_count(self, action):
        async with self.pool.acquire() as conn:
            return await conn.fetchval(
                "SELECT COUNT(*) FROM live_kill_switch_events WHERE action=$1",
                action,
            )

    def _signed_headers(self, method, path, body: bytes, secret=None):
        timestamp = str(int(time.time()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            secret or self.internal_secret, timestamp, nonce, method, path, body,
        )
        return {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }

    async def test_engage_disarms_live_controls(self):
        engaged_before = await self._event_count("engaged")
        result = await engage_kill_switch(
            self.pool, operator=OPERATOR, reason=REASON,
        )
        self.assertEqual(result["status"], "engaged")
        self.assertTrue(result["engaged"])
        self.assertEqual(result["engaged_by"], OPERATOR)
        self.assertEqual(result["reason"], REASON)
        self.assertEqual(result["disarmed_accounts"], [str(self.research_id)])

        # The disarm clears every arming field, so the migration 065
        # CHECK constraints hold (disarmed rows carry no arming state).
        control = await self._control_row(self.research_id)
        self.assertEqual(control["mode"], "disabled")
        self.assertIsNone(control["cluster"])
        self.assertFalse(control["armed_by_user"])
        self.assertIsNone(control["armed_at"])
        self.assertIsNone(control["armed_by"])
        self.assertIsNone(control["armed_reason"])
        self.assertIsNone(control["capital_sol"])

        self.assertEqual(await self._event_count("engaged") - engaged_before, 1)
        status = await kill_switch_status(self.pool)
        self.assertTrue(status["engaged"])
        self.assertEqual(status["reason"], REASON)

    async def test_engage_is_idempotent_and_gate_blocks_live_entries(self):
        await engage_kill_switch(self.pool, operator=OPERATOR, reason=REASON)
        events_before = await self._event_count("engaged")
        again = await engage_kill_switch(
            self.pool, operator="operator-2", reason="second halt attempt",
        )
        self.assertEqual(again["status"], "engaged")
        self.assertTrue(again["engaged"])
        self.assertEqual(await self._event_count("engaged"), events_before + 1)

        # The gate denies an account armed while the switch is engaged:
        # the kill-switch check fires once mode, cluster and limits pass,
        # so the probe arms with cluster='mainnet-beta' to reach it.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE live_execution_controls
                   SET mode='armed',cluster='mainnet-beta',armed_by_user=TRUE,
                       armed_at=now(),armed_by='integration-test',
                       armed_reason='gate denial probe',capital_sol=100,
                       max_trade_sol=1,max_daily_loss_sol=1,max_open_positions=1
                   WHERE account_id=$1""",
                self.research_id,
            )
        async with self.pool.acquire() as conn:
            with self.assertRaisesRegex(
                LiveGateError, "live_gate_kill_switch_engaged",
            ):
                await require_live_gate(conn, str(self.research_id))

    async def test_release_resumes_nothing(self):
        released_before = await self._event_count("released")
        await engage_kill_switch(self.pool, operator=OPERATOR, reason=REASON)
        status = await kill_switch_status(self.pool)
        self.assertTrue(status["engaged"])

        result = await release_kill_switch(
            self.pool, operator=OPERATOR, reason="reviewed and cleared",
        )
        self.assertEqual(result["status"], "released")
        self.assertFalse(result["engaged"])
        self.assertEqual(result["released_by"], OPERATOR)
        self.assertEqual(await self._event_count("released") - released_before, 1)

        # Releasing the latch alone resumes nothing: the live control
        # stays disabled until its own audited arming path runs.
        control = await self._control_row(self.research_id)
        self.assertEqual(control["mode"], "disabled")
        async with self.pool.acquire() as conn:
            with self.assertRaises(LiveGateError):
                await require_live_gate(conn, str(self.research_id))

        again = await release_kill_switch(
            self.pool, operator=OPERATOR, reason="repeat release",
        )
        self.assertEqual(again["status"], "already_released")
        self.assertEqual(await self._event_count("released") - released_before, 1)

    async def test_api_routes_are_hmac_authenticated(self):
        engage_path = "/internal/v1/live/kill-switch/engage"
        payload = json.dumps({"operator_id": OPERATOR, "reason": REASON}).encode()
        unsigned = await self.client.post(engage_path, data=payload)
        self.assertEqual(unsigned.status, 401)
        signed = await self.client.post(
            engage_path, data=payload,
            headers=self._signed_headers("POST", engage_path, payload),
        )
        self.assertEqual(signed.status, 200)
        body = await signed.json()
        self.assertEqual(body["status"], "engaged")
        self.assertTrue(body["engaged"])

        status_path = "/internal/v1/live/kill-switch/status"
        status = await self.client.get(
            status_path, headers=self._signed_headers("GET", status_path, b"", self.live_secret),
        )
        self.assertEqual(status.status, 200)
        status_body = await status.json()
        self.assertTrue(status_body["engaged"])
        self.assertEqual(status_body["engaged_by"], OPERATOR)

        release_path = "/internal/v1/live/kill-switch/release"
        short_reason = json.dumps(
            {"operator_id": OPERATOR, "reason": "short"},
        ).encode()
        invalid = await self.client.post(
            release_path, data=short_reason,
            headers=self._signed_headers("POST", release_path, short_reason, self.live_secret),
        )
        self.assertEqual(invalid.status, 400)

        confirmed = json.dumps(
            {"operator_id": OPERATOR, "reason": "reviewed and cleared"},
        ).encode()
        released = await self.client.post(
            release_path, data=confirmed,
            headers=self._signed_headers("POST", release_path, confirmed, self.live_secret),
        )
        self.assertEqual(released.status, 200)
        released_body = await released.json()
        self.assertEqual(released_body["status"], "released")
        self.assertFalse(released_body["engaged"])


if __name__ == "__main__":
    unittest.main()
