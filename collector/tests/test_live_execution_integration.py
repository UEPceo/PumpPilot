import json
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import asyncpg

from collector import migrate
from collector.test_database_guard import integration_database_url
from collector.live_arm import arm_account
from collector.live_execution_journal import (
    LiveExecutionJournalConflict,
    append_execution_event,
    count_live_open_positions,
    is_buy_closed,
    live_daily_realized_pnl_lamports,
    load_execution,
    reserve_execution,
    reserve_execution_with_event,
    transition_execution,
    transition_execution_with_event,
    verify_execution_event_chain,
)
from collector.live_gates import evaluate_live_gate, load_live_gate_state
from collector.live_risk import initialize_live_calibration_risk
from collector.live_kill_switch import engage_kill_switch, release_kill_switch

DATABASE_URL = integration_database_url()
SOL = "So11111111111111111111111111111111111111112"
MINT = "M" * 44
JUPITER_POOL = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4"


def _request(account_id, wallet, **overrides):
    request = {
        "execution_id": str(uuid4()),
        "idempotency_key": f"live-int-{uuid4()}",
        "account_id": str(account_id),
        "cluster": "mainnet-beta",
        "wallet": wallet,
        "venue": "jupiter",
        "leg": "buy",
        "pool": JUPITER_POOL,
        "input_mint": SOL,
        "output_mint": MINT,
        "input_amount_raw": "1000000",
        "minimum_output_raw": "900000",
        "request_evidence": {"decision_digest": "a" * 64},
    }
    request.update(overrides)
    return request


@unittest.skipUnless(DATABASE_URL, "requires PostgreSQL integration service")
class LiveExecutionIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await migrate.main()
        self.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=3)
        self.wallet = "W" * 44
        async with self.pool.acquire() as conn:
            self.account_id = await conn.fetchval(
                """INSERT INTO paper_accounts(account_mode,label)
                   VALUES('research','live-execution-integration-test')
                   RETURNING account_id"""
            )

    async def asyncTearDown(self):
        await self.pool.close()

    async def test_journal_reserve_transition_and_replay(self):
        request = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            reservation = await reserve_execution(conn, request)
            self.assertEqual(reservation["status"], "planned")
            self.assertFalse(reservation["idempotent_replay"])
            replay = await reserve_execution(conn, request)
            self.assertTrue(replay["idempotent_replay"])
            self.assertEqual(replay["status"], "planned")
            with self.assertRaisesRegex(Exception, "idempotency_conflict"):
                await reserve_execution(
                    conn, _request(self.account_id, self.wallet,
                                   idempotency_key=request["idempotency_key"],
                                   input_amount_raw="2000000"),
                )
            eid = reservation["execution_id"]
            await transition_execution(conn, eid, "planned", "signed", signature="1" * 64)
            await append_execution_event(conn, eid, "turnkey_signed", "turnkey",
                                         {"cluster": "mainnet-beta"})
            stored = await load_execution(conn, eid)
            self.assertEqual(stored["status"], "signed")
            self.assertEqual(stored["signature"], "1" * 64)
            self.assertEqual(stored["account_id"], str(self.account_id))
            with self.assertRaisesRegex(ValueError, "transition_not_allowed"):
                await transition_execution(conn, eid, "signed", "reconciled")

    async def test_arm_flow_opens_the_gate_and_kill_closes_it(self):
        # The arming preflight requires exactly two enabled feeds.
        now = datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE collector_feeds SET enabled=FALSE")
            for provider_id in ("live-exec-a", "live-exec-b"):
                await conn.execute(
                    """INSERT INTO collector_feeds
                         (provider_id,endpoint_label,enabled,connected,
                          integrity_blocked,last_heartbeat_at,last_slot)
                       VALUES($1,'live-exec-test',TRUE,TRUE,FALSE,$2,1000)
                       ON CONFLICT(provider_id) DO UPDATE SET
                         enabled=TRUE,connected=TRUE,integrity_blocked=FALSE,
                         last_heartbeat_at=EXCLUDED.last_heartbeat_at,
                         last_slot=EXCLUDED.last_slot""",
                    provider_id, now,
                )
        async with self.pool.acquire() as conn:
            state = await load_live_gate_state(conn, str(self.account_id))
            self.assertIsNotNone(state)
            self.assertEqual(
                evaluate_live_gate(state)["reason"], "live_gate_mode_not_armed",
            )
            await initialize_live_calibration_risk(
                self.pool, self.account_id, operator="int-test",
                reason="initialize live calibration risk for arm test")
            # Arming does not consult the kill switch (the gate is the
            # enforcement point), so it succeeds while the switch is engaged.
            with patch.dict(os.environ, {
                "SOLANA_PROVIDER_A_ID": "live-exec-a",
                "SOLANA_PROVIDER_B_ID": "live-exec-b",
            }):
                result = await arm_account(
                    self.pool, self.account_id, action="armed",
                    operator="int-test", reason="integration arm, approved test",
                    cluster="mainnet-beta", capital_sol=Decimal("100"),
                    max_trade_sol=Decimal("0.5"), max_daily_loss_sol=Decimal("1"),
                    max_open_positions=1,
                )
            self.assertEqual(result["status"], "armed")
            state = await load_live_gate_state(conn, str(self.account_id))
            self.assertEqual(
                evaluate_live_gate(state)["reason"], "live_gate_kill_switch_engaged",
            )
            await release_kill_switch(
                self.pool, operator="int-test", reason="integration release",
            )
            state = await load_live_gate_state(conn, str(self.account_id))
            self.assertTrue(evaluate_live_gate(state)["allowed"])
            # Engaging the kill switch disarms the account in the same
            # transaction, so the gate denies on the mode again.
            await engage_kill_switch(
                self.pool, operator="int-test", reason="integration kill switch",
            )
            state = await load_live_gate_state(conn, str(self.account_id))
            self.assertEqual(
                evaluate_live_gate(state)["reason"], "live_gate_mode_not_armed",
            )
            arming_audit = await conn.fetchval(
                "SELECT COUNT(*) FROM live_arming_events WHERE account_id=$1",
                self.account_id,
            )
            self.assertGreaterEqual(arming_audit, 2)
            kill_audit = await conn.fetchval(
                "SELECT COUNT(*) FROM live_kill_switch_events",
            )
            self.assertGreaterEqual(kill_audit, 2)

    async def test_open_positions_and_daily_pnl_from_reconciled_round_trips(self):
        buy = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, buy)
            buy_id = buy["execution_id"]
            await conn.execute(
                """UPDATE live_executions SET status='reconciled', reconciled_at=now(),
                     created_at=now()-interval '1 day',
                     signature=$2, final_evidence=$3::jsonb WHERE execution_id=$1""",
                buy_id, "buy-success-signature",
                json.dumps({
                    "input_amount_raw": "1000000", "actual_output_amount_raw": "950000",
                    "network_fee_lamports": 5000, "priority_fee_lamports": 1000,
                    "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
                    "rent_refund_lamports": 0, "all_in_cost_complete": True,
                }),
            )
            self.assertEqual(await count_live_open_positions(conn, str(self.account_id)), 1)
            self.assertFalse(await is_buy_closed(conn, buy_id))
            sell = _request(
                self.account_id, self.wallet, leg="sell", input_mint=MINT,
                output_mint=SOL, input_amount_raw="950000",
                minimum_output_raw="900000", closes_execution_id=buy_id,
            )
            await reserve_execution(conn, sell)
            await conn.execute(
                """UPDATE live_executions SET status='reconciled', reconciled_at=now(),
                     signature=$2, final_evidence=$3::jsonb WHERE execution_id=$1""",
                sell["execution_id"], "sell-success-signature",
                json.dumps({
                    "input_amount_raw": "950000", "actual_output_amount_raw": "900000",
                    "network_fee_lamports": 5000, "priority_fee_lamports": 1000,
                    "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
                    "rent_refund_lamports": 0, "all_in_cost_complete": True,
                }),
            )
            self.assertEqual(await count_live_open_positions(conn, str(self.account_id)), 0)
            self.assertTrue(await is_buy_closed(conn, buy_id))
            # A finalized failed BUY attempt still costs its network fee.
            failed = _request(self.account_id, self.wallet)
            await reserve_execution(conn, failed)
            await conn.execute(
                """UPDATE live_executions SET status='failed', signature=$2,
                     failure_code='live_onchain_transaction_failed', final_evidence=$3::jsonb
                   WHERE execution_id=$1""",
                failed["execution_id"], "failed-signature",
                json.dumps({
                    "attempt_status": "confirmed_failure",
                    "network_fee_lamports": 3000, "priority_fee_lamports": 500,
                    "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
                    "rent_refund_lamports": 0, "all_in_cost_complete": True,
                }),
            )
            # A signed-but-never-broadcast failure is not a landed attempt
            # and must not be charged as a transaction fee.
            prebroadcast = _request(self.account_id, self.wallet)
            await reserve_execution(conn, prebroadcast)
            await conn.execute(
                """UPDATE live_executions SET status='failed', signature=$2,
                     failure_code='live_explicit_confirmation_required'
                   WHERE execution_id=$1""",
                prebroadcast["execution_id"], "prebroadcast-signature",
            )
            day_start = datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0)
            pnl = await live_daily_realized_pnl_lamports(
                conn, str(self.account_id), day_start=day_start)
            # Gross -100000 less 13000 total fees, including the failed attempt.
            self.assertEqual(pnl, -113000)

    async def test_daily_pnl_fails_closed_for_unresolved_signed_attempt(self):
        attempt = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, attempt)
            await conn.execute(
                """UPDATE live_executions SET status='unknown', signature=$2
                   WHERE execution_id=$1""",
                attempt["execution_id"], "unresolved-signature",
            )
            day_start = datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0)
            with self.assertRaisesRegex(
                LiveExecutionJournalConflict, "live_attempt_outcome_unresolved"
            ):
                await live_daily_realized_pnl_lamports(
                    conn, str(self.account_id), day_start=day_start,
                )

    async def test_daily_pnl_fails_closed_when_attempt_costs_are_incomplete(self):
        buy = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, buy)
            await conn.execute(
                """UPDATE live_executions SET status='reconciled', signature=$2,
                     reconciled_at=now(), final_evidence=$3::jsonb WHERE execution_id=$1""",
                buy["execution_id"], "incomplete-cost-signature",
                json.dumps({"network_fee_lamports": 5000}),
            )
            day_start = datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0)
            with self.assertRaisesRegex(
                LiveExecutionJournalConflict, "live_attempt_costs_incomplete"
            ):
                await live_daily_realized_pnl_lamports(
                    conn, str(self.account_id), day_start=day_start,
                )


    async def test_journal_chain_and_atomic_transition_event(self):
        # Batch 4: reserve+plan_reserved and transition+event commit
        # together, chained by prev_hash (migration 146).
        request = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                reservation = await reserve_execution_with_event(conn, request)
            eid = reservation["execution_id"]
            await transition_execution_with_event(
                conn, eid, "planned", "signed", signature="2" * 64,
                event_type="turnkey_signed", provider="turnkey",
                payload={"cluster": "mainnet-beta"},
                event_signature="2" * 64)
            chain = await verify_execution_event_chain(conn, eid)
            self.assertTrue(chain["valid"], chain)
            self.assertEqual(chain["chained_count"], 2)
            self.assertEqual(chain["legacy_count"], 0)
            rows = await conn.fetch(
                """SELECT event_type,prev_hash,chain_hash
                   FROM live_execution_events WHERE execution_id=$1
                   ORDER BY event_id""", eid)
            self.assertEqual([r["event_type"] for r in rows],
                             ["plan_reserved", "turnkey_signed"])
            self.assertEqual(rows[1]["prev_hash"], rows[0]["chain_hash"])
            # Unsigned-simulation event type is accepted end to end.
            await append_execution_event(
                conn, eid, "unsigned_dual_simulation_passed", "dual_rpc",
                {"signature_verified": False})
            chain = await verify_execution_event_chain(conn, eid)
            self.assertTrue(chain["valid"], chain)
            self.assertEqual(chain["chained_count"], 3)

    async def test_daily_pnl_open_buy_costs_deferred_until_close(self):
        # Batch 4 single attribution: a reconciled BUY still open
        # contributes no attempt costs today; they are realized once
        # with the round trip on the close day (see round-trip test).
        buy = _request(self.account_id, self.wallet)
        async with self.pool.acquire() as conn:
            await reserve_execution(conn, buy)
            await conn.execute(
                """UPDATE live_executions SET status='reconciled', reconciled_at=now(),
                     signature=$2, final_evidence=$3::jsonb WHERE execution_id=$1""",
                buy["execution_id"], "open-buy-signature",
                json.dumps({
                    "input_amount_raw": "1000000",
                    "actual_output_amount_raw": "950000",
                    "network_fee_lamports": 5000, "priority_fee_lamports": 1000,
                    "jito_tip_paid_lamports": 0, "rent_deposit_lamports": 0,
                    "rent_refund_lamports": 0, "all_in_cost_complete": True,
                }),
            )
            day_start = datetime.now(timezone.utc).replace(
                hour=0, minute=0, second=0, microsecond=0)
            pnl = await live_daily_realized_pnl_lamports(
                conn, str(self.account_id), day_start=day_start)
            self.assertEqual(pnl, 0)

if __name__ == "__main__":
    unittest.main()
