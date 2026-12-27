import asyncio
import os
import unittest
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.live_arm import arm_account
from collector.live_risk import initialize_live_calibration_risk


DATABASE_URL = integration_database_url()

OPERATOR = "live-arm-integration"
REASON = "two month live calibration, approved 2026-12-09"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LiveArmIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.provider_env = patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_ID": "live-arm-a",
            "SOLANA_PROVIDER_B_ID": "live-arm-b",
        })
        self.provider_env.start()
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=2)
        self.account_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','live arming integration test') RETURNING account_id"""
        )
        # Arming requires an initialized USD calibration policy.
        await initialize_live_calibration_risk(
            self.pool, self.account_id, operator=OPERATOR,
            reason="initialize live calibration risk for arming test")
        # The quorum preflight requires exactly two enabled feeds. Other
        # integration tests leave their own enabled feeds behind, so
        # disable everything else first and bring up this test's own pair.
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE collector_feeds SET enabled=FALSE")
            for provider_id in ("live-arm-a", "live-arm-b"):
                await conn.execute(
                    """INSERT INTO collector_feeds
                         (provider_id,endpoint_label,enabled,connected,
                          integrity_blocked,last_heartbeat_at,last_slot)
                       VALUES($1,'live-arm-test',TRUE,TRUE,FALSE,$2,1000)
                       ON CONFLICT(provider_id) DO UPDATE SET
                         enabled=TRUE,connected=TRUE,integrity_blocked=FALSE,
                         last_heartbeat_at=EXCLUDED.last_heartbeat_at,
                         last_slot=EXCLUDED.last_slot""",
                    provider_id, now,
                )

    async def asyncTearDown(self):
        async with self.pool.acquire() as conn:
            # live_arming_events is append-only by design: the trigger
            # rejects DELETE, so cleanup disables it just for this
            # teardown and re-enables it immediately afterwards.
            await conn.execute(
                "ALTER TABLE live_arming_events DISABLE TRIGGER live_arming_events_append_only"
            )
            try:
                await conn.execute(
                    "DELETE FROM live_arming_events WHERE account_id=$1", self.account_id
                )
            finally:
                await conn.execute(
                    "ALTER TABLE live_arming_events ENABLE TRIGGER live_arming_events_append_only"
                )
            await conn.execute(
                "DELETE FROM live_execution_controls WHERE account_id=$1", self.account_id
            )
            for table in ("live_calibration_risk_events",
                          "live_calibration_positions",
                          "live_calibration_bucket_state",
                          "live_calibration_risk_state"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE account_id=$1", self.account_id)
            await conn.execute(
                "DELETE FROM paper_accounts WHERE account_id=$1", self.account_id
            )
            await conn.execute(
                "DELETE FROM collector_feeds WHERE provider_id IN ('live-arm-a','live-arm-b')"
            )
        await self.pool.close()
        self.provider_env.stop()

    async def _control_row(self):
        return await self.pool.fetchrow(
            """SELECT mode,cluster,capital_sol,max_trade_sol,max_daily_loss_sol,
                      max_open_positions,armed_by_user,armed_at,armed_by,armed_reason
               FROM live_execution_controls WHERE account_id=$1""",
            self.account_id,
        )

    async def _events(self):
        return await self.pool.fetch(
            """SELECT action,operator,reason,cluster,capital_sol,max_trade_sol,
                      max_daily_loss_sol,max_open_positions
               FROM live_arming_events WHERE account_id=$1 ORDER BY created_at""",
            self.account_id,
        )

    async def test_default_control_row_is_disabled_with_no_cluster_chosen(self):
        row = await self._control_row()
        self.assertIsNotNone(row)
        self.assertEqual(row["mode"], "disabled")
        self.assertIsNone(row["cluster"])
        self.assertEqual(row["max_trade_sol"], Decimal(0))
        self.assertEqual(row["max_daily_loss_sol"], Decimal(0))
        self.assertEqual(row["max_open_positions"], 0)

    async def test_arm_without_usd_policy_is_refused(self):
        other_id = await self.pool.fetchval(
            """INSERT INTO paper_accounts(account_mode,label)
               VALUES('research','live arming no-policy test')
               RETURNING account_id""")
        try:
            with self.assertRaisesRegex(ValueError, "live_arm_usd_policy_required"):
                await arm_account(
                    self.pool, other_id, action="armed", operator=OPERATOR,
                    reason=REASON, cluster="devnet", capital_sol=Decimal("100"),
                    max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("5"),
                    max_open_positions=1,
                )
        finally:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM live_execution_controls WHERE account_id=$1",
                    other_id)
                await conn.execute(
                    "DELETE FROM paper_accounts WHERE account_id=$1", other_id)

    async def test_arm_records_control_row_and_audit_event(self):
        result = await arm_account(
            self.pool, self.account_id, action="armed", operator=OPERATOR,
            reason=REASON, cluster="devnet", capital_sol=Decimal("100"),
            max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("5"),
            max_open_positions=1,
        )
        self.assertEqual(result["status"], "armed")
        self.assertEqual(result["cluster"], "devnet")
        self.assertTrue(result["signing_enabled"])
        row = await self._control_row()
        self.assertEqual(row["mode"], "armed")
        self.assertEqual(row["cluster"], "devnet")
        self.assertEqual(row["capital_sol"], Decimal("100"))
        self.assertEqual(row["armed_by"], OPERATOR)
        self.assertEqual(row["armed_reason"], REASON)
        self.assertTrue(row["armed_by_user"])
        self.assertIsNotNone(row["armed_at"])
        events = await self._events()
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event["action"], "armed")
        self.assertEqual(event["operator"], OPERATOR)
        self.assertEqual(event["reason"], REASON)
        self.assertEqual(event["cluster"], "devnet")
        self.assertEqual(event["capital_sol"], Decimal("100"))
        self.assertEqual(event["max_trade_sol"], Decimal("1"))
        self.assertEqual(event["max_daily_loss_sol"], Decimal("5"))
        self.assertEqual(event["max_open_positions"], 1)

    async def test_disarm_clears_arming_state_without_a_healthy_quorum(self):
        await arm_account(
            self.pool, self.account_id, action="armed", operator=OPERATOR,
            reason=REASON, cluster="devnet", capital_sol=Decimal("100"),
            max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("5"),
            max_open_positions=1,
        )
        # Break the quorum: disarm must still work, it is a safety action.
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE collector_feeds SET connected=FALSE WHERE provider_id='live-arm-a'"
            )
        result = await arm_account(
            self.pool, self.account_id, action="disabled", operator=OPERATOR,
            reason="ending live calibration early", cluster=None, capital_sol=None,
            max_trade_sol=None, max_daily_loss_sol=None, max_open_positions=None,
        )
        self.assertEqual(result["status"], "disabled")
        self.assertFalse(result["signing_enabled"])
        row = await self._control_row()
        self.assertEqual(row["mode"], "disabled")
        self.assertIsNone(row["cluster"])
        self.assertIsNone(row["capital_sol"])
        self.assertIsNone(row["armed_by"])
        self.assertIsNone(row["armed_reason"])
        self.assertIsNone(row["armed_at"])
        self.assertFalse(row["armed_by_user"])
        events = await self._events()
        self.assertEqual([event["action"] for event in events], ["armed", "disabled"])

    async def test_arming_events_are_append_only(self):
        await arm_account(
            self.pool, self.account_id, action="armed", operator=OPERATOR,
            reason=REASON, cluster="devnet", capital_sol=Decimal("100"),
            max_trade_sol=Decimal("1"), max_daily_loss_sol=Decimal("5"),
            max_open_positions=1,
        )
        async with self.pool.acquire() as conn:
            with self.assertRaises(asyncpg.PostgresError):
                await conn.execute(
                    "UPDATE live_arming_events SET reason='rewritten' WHERE account_id=$1",
                    self.account_id,
                )
            with self.assertRaises(asyncpg.PostgresError):
                await conn.execute(
                    "DELETE FROM live_arming_events WHERE account_id=$1", self.account_id
                )
        self.assertEqual(len(await self._events()), 1)


if __name__ == "__main__":
    unittest.main()
