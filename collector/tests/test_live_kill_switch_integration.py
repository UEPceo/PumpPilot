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
from collector.live_kill_switch import (
    KillSwitchEngagedError,
    assert_live_entries_allowed,
    engage_kill_switch,
    get_kill_switch_status,
    is_kill_switch_engaged,
    release_kill_switch,
)
from collector.paper_ledger import create_paper_account


DATABASE_URL = os.environ.get("DATABASE_URL", "")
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
        self.client = TestClient(
            TestServer(create_app(self.pool, JWT_SECRET, self.internal_secret))
        )
        await self.client.start_server()
        self.research_id = await create_paper_account(
            self.pool, "research", "kill switch integration research",
        )
        self.validated_id = await create_paper_account(
            self.pool, "validated", "kill switch integration validated",
        )
        # One account carries a risk_limit latch: engaging the kill switch
        # must freeze it without relabelling its cause.
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE paper_accounts
                   SET entries_frozen=TRUE,entry_freeze_cause='risk_limit'
                   WHERE account_id=$1""",
                self.validated_id,
            )
            self.account_snapshot = await conn.fetch(
                """SELECT account_id,paused,entries_frozen,entry_freeze_cause
                   FROM paper_accounts""",
            )
            self.control_snapshot = await conn.fetch(
                "SELECT * FROM live_execution_controls",
            )
            # Arm one control row so engage has a disarm to prove.
            await conn.execute(
                """UPDATE live_execution_controls
                   SET mode='armed',armed_by_user=TRUE,armed_at=now(),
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
        status = await get_kill_switch_status(self.pool)
        if status["engaged"]:
            await release_kill_switch(
                self.pool, operator_id=OPERATOR, reason="integration cleanup",
                confirm=True,
            )

    async def _reset_state(self):
        await self._ensure_released()
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for row in self.account_snapshot:
                    await conn.execute(
                        """UPDATE paper_accounts
                           SET paused=$2,entries_frozen=$3,entry_freeze_cause=$4
                           WHERE account_id=$1""",
                        row["account_id"], row["paused"], row["entries_frozen"],
                        row["entry_freeze_cause"],
                    )
                for row in self.control_snapshot:
                    await conn.execute(
                        """UPDATE live_execution_controls
                           SET mode=$2,cluster=$3,max_trade_sol=$4,
                               max_daily_loss_sol=$5,max_open_positions=$6,
                               require_wallet_confirmation=$7,armed_by_user=$8,
                               armed_at=$9,updated_at=$10
                           WHERE account_id=$1""",
                        row["account_id"], row["mode"], row["cluster"],
                        row["max_trade_sol"], row["max_daily_loss_sol"],
                        row["max_open_positions"], row["require_wallet_confirmation"],
                        row["armed_by_user"], row["armed_at"], row["updated_at"],
                    )

    async def _account_row(self, account_id):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(
                """SELECT paused,entries_frozen,entry_freeze_cause
                   FROM paper_accounts WHERE account_id=$1""",
                account_id,
            )

    async def _control_row(self, account_id):
        async with self.pool.acquire() as conn:
            return await conn.fetchrow(
                """SELECT mode,armed_by_user,armed_at
                   FROM live_execution_controls WHERE account_id=$1""",
                account_id,
            )

    async def _event_count(self, event_type):
        async with self.pool.acquire() as conn:
            return await conn.fetchval(
                "SELECT COUNT(*) FROM live_kill_switch_events WHERE event_type=$1",
                event_type,
            )

    def _signed_headers(self, method, path, body: bytes):
        timestamp = str(int(time.time()))
        nonce = uuid.uuid4().hex
        signature = internal_request_signature(
            self.internal_secret, timestamp, nonce, method, path, body,
        )
        return {
            "X-PumpPilot-Timestamp": timestamp,
            "X-PumpPilot-Nonce": nonce,
            "X-PumpPilot-Signature": signature,
        }

    async def test_engage_disarms_live_and_freezes_every_paper_account(self):
        engaged_before = await self._event_count("engaged")
        result = await engage_kill_switch(
            self.pool, operator_id=OPERATOR, reason=REASON,
        )
        self.assertEqual(result["status"], "engaged")
        self.assertTrue(result["engaged"])
        self.assertEqual(result["engaged_by"], OPERATOR)
        self.assertEqual(result["reason"], REASON)
        self.assertEqual(result["live_controls_disarmed"], 1)
        self.assertGreaterEqual(result["paper_accounts_frozen"], 2)

        control = await self._control_row(self.research_id)
        self.assertEqual(control["mode"], "disabled")
        self.assertFalse(control["armed_by_user"])
        self.assertIsNone(control["armed_at"])

        research = await self._account_row(self.research_id)
        self.assertTrue(research["paused"])
        self.assertTrue(research["entries_frozen"])
        self.assertEqual(research["entry_freeze_cause"], "integrity")

        # A risk_limit latch is frozen, never relabelled.
        validated = await self._account_row(self.validated_id)
        self.assertTrue(validated["paused"])
        self.assertTrue(validated["entries_frozen"])
        self.assertEqual(validated["entry_freeze_cause"], "risk_limit")

        self.assertEqual(await self._event_count("engaged") - engaged_before, 1)
        status = await get_kill_switch_status(self.pool)
        self.assertTrue(status["engaged"])
        self.assertEqual(status["reason"], REASON)

    async def test_engage_is_idempotent_and_gate_blocks_live_entries(self):
        await engage_kill_switch(self.pool, operator_id=OPERATOR, reason=REASON)
        events_before = await self._event_count("engaged")
        again = await engage_kill_switch(
            self.pool, operator_id="operator-2", reason="second halt attempt",
        )
        self.assertEqual(again["status"], "already_engaged")
        self.assertTrue(again["engaged"])
        self.assertEqual(await self._event_count("engaged"), events_before)

        async with self.pool.acquire() as conn:
            self.assertTrue(await is_kill_switch_engaged(conn))
            with self.assertRaisesRegex(KillSwitchEngagedError, "live_kill_switch_engaged"):
                await assert_live_entries_allowed(conn)

    async def test_release_needs_confirmation_and_resumes_nothing(self):
        released_before = await self._event_count("released")
        await engage_kill_switch(self.pool, operator_id=OPERATOR, reason=REASON)
        with self.assertRaisesRegex(
            ValueError, "kill_switch_release_requires_explicit_confirmation",
        ):
            await release_kill_switch(
                self.pool, operator_id=OPERATOR,
                reason="reviewed and cleared", confirm=False,
            )
        status = await get_kill_switch_status(self.pool)
        self.assertTrue(status["engaged"])

        result = await release_kill_switch(
            self.pool, operator_id=OPERATOR, reason="reviewed and cleared",
            confirm=True,
        )
        self.assertEqual(result["status"], "released")
        self.assertFalse(result["engaged"])
        self.assertEqual(result["released_by"], OPERATOR)
        self.assertEqual(await self._event_count("released") - released_before, 1)

        # Re-arm of the latch alone resumes nothing: paper accounts stay
        # frozen and live controls stay disabled.
        research = await self._account_row(self.research_id)
        self.assertTrue(research["paused"])
        self.assertTrue(research["entries_frozen"])
        control = await self._control_row(self.research_id)
        self.assertEqual(control["mode"], "disabled")
        async with self.pool.acquire() as conn:
            self.assertFalse(await is_kill_switch_engaged(conn))
            await assert_live_entries_allowed(conn)

        again = await release_kill_switch(
            self.pool, operator_id=OPERATOR, reason="repeat release", confirm=True,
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
            status_path, headers=self._signed_headers("GET", status_path, b""),
        )
        self.assertEqual(status.status, 200)
        status_body = await status.json()
        self.assertTrue(status_body["engaged"])
        self.assertEqual(status_body["engaged_by"], OPERATOR)

        release_path = "/internal/v1/live/kill-switch/release"
        no_confirm = json.dumps(
            {"operator_id": OPERATOR, "reason": "reviewed", "confirm": False},
        ).encode()
        refused = await self.client.post(
            release_path, data=no_confirm,
            headers=self._signed_headers("POST", release_path, no_confirm),
        )
        self.assertEqual(refused.status, 400)
        self.assertEqual(
            await refused.text(), "kill_switch_release_requires_explicit_confirmation",
        )
        short_reason = json.dumps(
            {"operator_id": OPERATOR, "reason": "short", "confirm": True},
        ).encode()
        invalid = await self.client.post(
            release_path, data=short_reason,
            headers=self._signed_headers("POST", release_path, short_reason),
        )
        self.assertEqual(invalid.status, 400)

        confirmed = json.dumps(
            {"operator_id": OPERATOR, "reason": "reviewed and cleared",
             "confirm": True},
        ).encode()
        released = await self.client.post(
            release_path, data=confirmed,
            headers=self._signed_headers("POST", release_path, confirmed),
        )
        self.assertEqual(released.status, 200)
        released_body = await released.json()
        self.assertEqual(released_body["status"], "released")
        self.assertFalse(released_body["engaged"])


if __name__ == "__main__":
    unittest.main()
