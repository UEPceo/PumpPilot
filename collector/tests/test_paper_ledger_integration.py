import asyncio
import os
import unittest
from decimal import Decimal
from datetime import datetime, timezone

import asyncpg

from collector import migrate
from collector.paper_ledger import (
    IdempotencyConflict,
    PaperAccountUnavailable,
    create_paper_account,
    record_entry,
    record_exit,
)

DATABASE_URL = os.getenv("DATABASE_URL")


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
        self.assertEqual(fills, 1)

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


if __name__ == "__main__":
    unittest.main()
