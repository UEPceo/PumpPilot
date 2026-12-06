import os
import unittest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from solders.pubkey import Pubkey

from collector.live_order_preflight import LiveOrderPreflightError
from collector.live_sell_preflight import run_live_sell_preflight


MINT = str(Pubkey.new_unique())
TAKER = str(Pubkey.new_unique())


class ExactQuantitySellPreflightTests(unittest.IsolatedAsyncioTestCase):
    def order(self, amount):
        return {
            "in_amount": amount,
            "out_amount": 8_500_000,
            "min_out_amount": 8_400_000,
            "router": "metis",
            "route_labels": ["PumpSwap"],
            "price_impact": "0.75",
            "fee_bps": 50.0,
            "fee_mint": "So11111111111111111111111111111111111111112",
            "network_fees": {
                "signatureFeeLamports": 5000,
                "prioritizationFeeLamports": 10000,
                "rentFeeLamports": 0,
            },
            "missing_network_fees": [],
            "request_id": "sell-request-1",
            "observed_at": datetime.now(timezone.utc),
            "transaction": "unsigned-base64-transaction",
            "transaction_integrity": {"unsigned": True, "signing_permitted": False},
            "last_valid_block_height": 123456,
        }

    async def test_builds_and_simulates_sell_for_exact_raw_token_quantity(self):
        amount = 123456789012
        with patch("collector.live_sell_preflight.asyncio.sleep", new=AsyncMock()) as sleep, \
             patch("collector.live_sell_preflight.fetch_execution_order", new=AsyncMock(return_value=self.order(amount))) as fetch, \
             patch("collector.live_sell_preflight.simulate_dual_rpc", new=AsyncMock(return_value={"passed": True, "slot_delta": 1})) as simulate, \
             patch("collector.live_sell_preflight.check_dual_rpc_blockhash_expiry", new=AsyncMock(return_value={"checked": True, "signing_permitted": False})) as expiry:
            result = await run_live_sell_preflight(object(), mint=MINT, token_amount_raw=amount, taker=TAKER)

        sleep.assert_awaited_once()
        fetch.assert_awaited_once()
        self.assertEqual(fetch.await_args.kwargs["input_mint"], MINT)
        self.assertEqual(fetch.await_args.kwargs["output_mint"], "So11111111111111111111111111111111111111112")
        self.assertEqual(fetch.await_args.kwargs["amount"], amount)
        self.assertEqual(fetch.await_args.kwargs["taker"], TAKER)
        simulate.assert_awaited_once_with(unittest.mock.ANY, "unsigned-base64-transaction")
        expiry.assert_awaited_once()
        self.assertEqual(result["side"], "SELL")
        self.assertEqual(result["input_token_amount_raw"], amount)
        self.assertEqual(result["minimum_output_lamports"], 8_400_000)
        self.assertEqual(result["network_fee_total_lamports"], 15_000)
        self.assertTrue(result["transaction_simulated"])
        self.assertFalse(result["signature_created"])
        self.assertFalse(result["network_broadcast"])
        self.assertFalse(result["execution_ready"])
        self.assertIn("dual_rpc_owner_token_balance_reconciliation", result["missing"])

    async def test_rejects_non_positive_or_non_integer_raw_amount(self):
        for amount in (0, -1, True, 1.5, "100", 2**64):
            with self.subTest(amount=amount):
                with self.assertRaisesRegex(LiveOrderPreflightError, "sell_token_amount_raw_invalid"):
                    await run_live_sell_preflight(object(), mint=MINT, token_amount_raw=amount, taker=TAKER)

    async def test_rejects_invalid_mint_and_taker(self):
        with self.assertRaisesRegex(LiveOrderPreflightError, "sell_mint_invalid"):
            await run_live_sell_preflight(object(), mint="not-a-pubkey", token_amount_raw=1, taker=TAKER)
        with self.assertRaisesRegex(LiveOrderPreflightError, "sell_taker_invalid"):
            await run_live_sell_preflight(object(), mint=MINT, token_amount_raw=1, taker="not-a-pubkey")


if __name__ == "__main__":
    unittest.main()
