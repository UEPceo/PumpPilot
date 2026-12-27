import asyncio
import os
import unittest
import uuid
from decimal import Decimal

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.live_risk import (
    LiveRiskBlocked,
    check_live_entry,
    initialize_live_calibration_risk,
    live_risk_status,
    rearm_live_risk,
    record_live_close,
    record_live_open,
    record_live_open_conn,
)
from collector.paper_ledger import create_paper_account

DATABASE_URL = integration_database_url()

BUCKET = "regime=2/setup=5"


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LiveRiskIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ["DATABASE_URL"] = DATABASE_URL
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
        self.account_id = await create_paper_account(
            self.pool, "research", "live risk integration account")

    async def asyncTearDown(self):
        await self.pool.close()

    async def arm_account(self):
        """Arm the account the way the (separate) arming decision would:
        mode='armed' with the stored controls the CHECK constraint requires.
        Migration 065 (audited arming, #384) requires an explicitly chosen
        cluster plus the arming operator, reason and capital on the row;
        arming without them is rejected fail-closed."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE live_execution_controls
                   SET mode='armed', armed_by_user=TRUE, armed_at=now(),
                       cluster='devnet',
                       armed_by='integration-test',
                       armed_reason='live risk integration test arming',
                       capital_sol=100,
                       max_trade_sol=1, max_daily_loss_sol=1, max_open_positions=1
                   WHERE account_id=$1""",
                self.account_id,
            )

    async def roll_to_next_utc_day(self):
        """Simulate a UTC-day rollover: the stored daily PnL belongs to
        yesterday, so the next entry sees a fresh daily budget."""
        async with self.pool.acquire() as conn:
            await conn.execute(
                """UPDATE live_calibration_risk_state
                   SET pnl_day=pnl_day - INTERVAL '1 day' WHERE account_id=$1""",
                self.account_id,
            )

    async def open_and_lose(self, day_index, bucket, amount="10", pnl="-10"):
        """Open a full-size position and close it at a loss. One call per
        UTC day: a $10 loss trips the daily limit, so the caller rolls the
        day between calls."""
        position_id = f"live-risk-pos-{day_index}-{uuid.uuid4().hex[:8]}"
        await record_live_open(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"open-{position_id}", notional_usd=amount, bucket=bucket)
        return await record_live_close(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"close-{position_id}", realized_net_pnl_usd=pnl)

    async def test_no_row_means_no_entries(self):
        with self.assertRaisesRegex(ValueError, "live_risk_not_initialized"):
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10", bucket=BUCKET)
        with self.assertRaisesRegex(ValueError, "live_risk_not_initialized"):
            await live_risk_status(self.pool, self.account_id)

    async def test_initialize_check_open_close_rearm_round_trip(self):
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        with self.assertRaisesRegex(ValueError, "live_risk_already_initialized"):
            await initialize_live_calibration_risk(
                self.pool, self.account_id,
                operator="integration-test", reason="initialize live calibration risk")

        status = await live_risk_status(self.pool, self.account_id)
        self.assertEqual(status["status"], "active")
        self.assertEqual(status["remaining_daily_loss_budget_usd"], "10.00")
        self.assertEqual(status["remaining_total_loss_budget_usd"], "50.00")

        # Disarmed: the controls row is still 'disabled', so entries refuse.
        with self.assertRaises(LiveRiskBlocked) as caught:
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10", bucket=BUCKET)
        self.assertEqual(caught.exception.reason, "live_risk_not_armed")
        with self.assertRaises(LiveRiskBlocked):
            await record_live_open(
                self.pool, self.account_id, position_id="live-risk-pos-armed-check",
                idempotency_key="live-risk-key-armed-check",
                notional_usd="10", bucket=BUCKET)

        await self.arm_account()

        # Oversize notional refuses; a full-size trade passes the preflight.
        with self.assertRaises(LiveRiskBlocked) as caught:
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10.01", bucket=BUCKET)
        self.assertEqual(caught.exception.reason, "live_risk_trade_notional_exceeds_cap")
        allowed = await check_live_entry(
            self.pool, self.account_id, notional_usd="10", bucket=BUCKET)
        self.assertEqual(allowed["status"], "allow")

        # One open position: a second open refuses while the first is open.
        position_id = f"live-risk-pos-first-{uuid.uuid4().hex[:8]}"
        opened = await record_live_open(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"open-{position_id}", notional_usd="10", bucket=BUCKET)
        self.assertEqual(opened["status"], "opened")
        with self.assertRaises(LiveRiskBlocked) as caught:
            await record_live_open(
                self.pool, self.account_id, position_id="live-risk-pos-second",
                idempotency_key="live-risk-key-second",
                notional_usd="5", bucket="regime=1/setup=1")
        self.assertEqual(caught.exception.reason, "live_risk_max_open_positions")

        # Replaying the open with the same key returns the stored position.
        replayed = await record_live_open(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"open-{position_id}", notional_usd="10", bucket=BUCKET)
        self.assertEqual(replayed["status"], "replayed")

        # One $10 rug trips the daily limit; the same-day re-entry refuses.
        closed = await record_live_close(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"close-{position_id}", realized_net_pnl_usd="-10")
        self.assertEqual(closed["status"], "closed")
        self.assertIn("daily_loss_limit_hit", closed["events"])
        self.assertFalse(closed["halted"])
        with self.assertRaises(LiveRiskBlocked) as caught:
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10", bucket=BUCKET)
        self.assertEqual(caught.exception.reason, "live_risk_daily_loss_limit")

        # Replaying the close does not double-count the loss.
        replayed_close = await record_live_close(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"close-{position_id}", realized_net_pnl_usd="-10")
        self.assertEqual(replayed_close["status"], "replayed")
        status = await live_risk_status(self.pool, self.account_id)
        self.assertEqual(status["realized_net_pnl_usd"], "-10.00")
        self.assertEqual(status["closed_trades"], 1)

        # Re-arm while not halted is a no-op, not an error.
        already = await rearm_live_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="no halt to clear here")
        self.assertEqual(already["status"], "already_clear")

    async def test_total_loss_halt_latches_and_rearm_rebaselines(self):
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        await self.arm_account()
        # Five $10 rugs on five UTC days, each in its own bucket so the
        # $20 per-bucket cap does not bind before the $50 total cap.
        for day_index in range(5):
            if day_index:
                await self.roll_to_next_utc_day()
            closed = await self.open_and_lose(day_index, f"regime=2/setup={day_index}")
            if day_index < 4:
                self.assertNotIn("total_loss_halt", closed["events"])
            else:
                self.assertIn("total_loss_halt", closed["events"])
                self.assertTrue(closed["halted"])
        status = await live_risk_status(self.pool, self.account_id)
        self.assertTrue(status["halted"])
        self.assertEqual(status["halt_reason"], "total_loss_limit")
        self.assertEqual(status["realized_net_pnl_usd"], "-50.00")
        self.assertEqual(status["remaining_total_loss_budget_usd"], "0.00")

        # The latch blocks entries even on a fresh UTC day.
        await self.roll_to_next_utc_day()
        with self.assertRaises(LiveRiskBlocked) as caught:
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10", bucket="regime=9/setup=9")
        self.assertEqual(caught.exception.reason, "live_risk_total_loss_halted")

        # Re-arm needs a real reason; a short one fails and keeps the latch.
        with self.assertRaisesRegex(ValueError, "live_risk_rearm_reason_required"):
            await rearm_live_risk(
                self.pool, self.account_id, operator="integration-test", reason="short")
        status = await live_risk_status(self.pool, self.account_id)
        self.assertTrue(status["halted"])

        rearmed = await rearm_live_risk(
            self.pool, self.account_id,
            operator="integration-test",
            reason="reviewed: five rugs tripped the halt, resume calibration")
        self.assertEqual(rearmed["status"], "rearmed")
        self.assertEqual(rearmed["realized_net_pnl_usd_at_rearm"], "-50.00")
        self.assertEqual(rearmed["new_loss_baseline_usd"], "-50.00")
        status = await live_risk_status(self.pool, self.account_id)
        self.assertFalse(status["halted"])
        self.assertEqual(status["realized_net_pnl_usd"], "-50.00")
        self.assertEqual(status["remaining_total_loss_budget_usd"], "50.00")
        allowed = await check_live_entry(
            self.pool, self.account_id, notional_usd="10", bucket="regime=9/setup=9")
        self.assertEqual(allowed["status"], "allow")

    async def test_bucket_loss_block_is_scoped_to_that_bucket(self):
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        await self.arm_account()
        await self.open_and_lose(0, BUCKET)
        await self.roll_to_next_utc_day()
        await self.open_and_lose(1, BUCKET)
        await self.roll_to_next_utc_day()
        with self.assertRaises(LiveRiskBlocked) as caught:
            await check_live_entry(
                self.pool, self.account_id, notional_usd="10", bucket=BUCKET)
        self.assertEqual(caught.exception.reason, "live_risk_bucket_realized_loss")
        allowed = await check_live_entry(
            self.pool, self.account_id, notional_usd="10", bucket="regime=1/setup=1")
        self.assertEqual(allowed["status"], "allow")

    async def test_initialize_rejects_capital_outside_the_approved_range(self):
        with self.assertRaisesRegex(
                ValueError, "live_risk_capital_outside_calibration_range"):
            await initialize_live_calibration_risk(
                self.pool, self.account_id,
                operator="integration-test", reason="capital too large for calibration",
                capital_usd=Decimal("101"))

    async def test_concurrent_opens_only_one_wins_the_single_position(self):
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        await self.arm_account()

        async def open_one(index):
            return await record_live_open(
                self.pool, self.account_id,
                position_id=f"live-risk-race-{index}-{uuid.uuid4().hex[:8]}",
                idempotency_key=f"live-risk-race-key-{index}-{uuid.uuid4().hex[:8]}",
                notional_usd="10", bucket=BUCKET)

        results = await asyncio.gather(
            open_one(0), open_one(1), return_exceptions=True)
        opened = [r for r in results if isinstance(r, dict)]
        blocked = [r for r in results if isinstance(r, LiveRiskBlocked)]
        self.assertEqual(len(opened), 1)
        self.assertEqual(len(blocked), 1)
        self.assertEqual(blocked[0].reason, "live_risk_max_open_positions")
        status = await live_risk_status(self.pool, self.account_id)
        self.assertEqual(status["open_positions"], 1)

    async def test_open_conn_rolls_back_with_the_caller_transaction(self):
        # The executor reserves journal + risk in one transaction: a
        # rollback must leave no risk position behind.
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        await self.arm_account()
        position_id = f"live-risk-tx-{uuid.uuid4().hex[:8]}"
        async with self.pool.acquire() as conn:
            with self.assertRaisesRegex(RuntimeError, "simulated journal failure"):
                async with conn.transaction():
                    await record_live_open_conn(
                        conn, self.account_id, position_id=position_id,
                        idempotency_key=f"open-{position_id}",
                        notional_usd="10", bucket=BUCKET)
                    raise RuntimeError("simulated journal failure")
        status = await live_risk_status(self.pool, self.account_id)
        self.assertEqual(status["open_positions"], 0)
        opened = await record_live_open(
            self.pool, self.account_id, position_id=position_id,
            idempotency_key=f"open-{position_id}",
            notional_usd="10", bucket=BUCKET)
        self.assertEqual(opened["status"], "opened")

    async def test_close_of_unknown_position_is_rejected(self):
        await initialize_live_calibration_risk(
            self.pool, self.account_id,
            operator="integration-test", reason="initialize live calibration risk")
        with self.assertRaisesRegex(ValueError, "live_risk_position_not_open"):
            await record_live_close(
                self.pool, self.account_id, position_id="live-risk-pos-missing",
                idempotency_key="live-risk-key-missing", realized_net_pnl_usd="-1")


if __name__ == "__main__":
    unittest.main()
