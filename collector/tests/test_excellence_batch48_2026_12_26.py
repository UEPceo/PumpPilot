# Batch 48: execution_readiness typed completeness on near-gate
# mints was blocked by missing valid quotes, not by the depth
# tuple (PumpSwap depth present 188/188 when a quote was selected)
# and not by launch-checkpoint inheritance (post batch 47 the
# near-gate checkpoint gaps are exactly the execution ones:
# sell_quote_* 48/107 envelopes, depth 11/107).
#
# Measured cause (production, 30 min, near-gate mint 3oUZobaF):
# PumpSwap poll attempts 28 -> served_fresh 10, fee-account state
# conflicts 13, slot gaps 2, priority-fee stale 3. Failed fetches
# averaged ~20 s and the sequential alignment chase in
# fetch_dual_rpc_account_batch landed each re-read ~10-30 slots
# past the side it chased (final pairs 9-31 slots apart with
# different bytes), so byte identity of the volatile pool/vault
# accounts almost never converged inside cap 2 on an actively
# trading pool.
#
# Fix: the final alignment round re-reads BOTH providers
# concurrently pinned at minContextSlot=max(slots). Byte identity,
# the slot-gap bar, the round caps and same-slot fail-closed
# behaviour are unchanged; only the last round's shape changes.
import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence,
    fetch_dual_rpc_account_batch,
)


def _rows(slot, data):
    return [RpcAccountEvidence("pooladdr", "owner", data, slot),
            RpcAccountEvidence("mintaddr", "owner", b"mint", slot)]


async def _call(mock, priority="evidence"):
    with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
               new=mock):
        return await fetch_dual_rpc_account_batch(
            object(), addresses=["pooladdr", "mintaddr"],
            rpc_a="https://a.example", rpc_b="https://b.example",
            max_slot_gap=32, priority=priority,
            account_classes=("pool", "mint"))


class DualPinAlignmentTests(unittest.IsolatedAsyncioTestCase):
    async def test_final_round_dual_pin_converges(self):
        # Chase overshoots (a lands at 106 with new bytes); the
        # dual pin then reads both sides at minContextSlot=106 and
        # they land on the same state.
        sequence = [_rows(100, b"v1"), _rows(103, b"v2"),
                    _rows(106, b"v3"),
                    _rows(107, b"v4"), _rows(107, b"v4")]
        mock = AsyncMock(side_effect=sequence)
        result = await _call(mock)
        self.assertEqual(mock.await_count, 5)
        self.assertEqual(result["pooladdr"][0].data, b"v4")
        # Calls 4 and 5 are the dual pin: one per provider, both
        # pinned at the leading slot seen before the round (106).
        dual_calls = mock.call_args_list[3:5]
        urls = sorted(c.args[1] for c in dual_calls)
        self.assertEqual(urls, ["https://a.example", "https://b.example"])
        for c in dual_calls:
            self.assertEqual(c.args[4], 106)

    async def test_dual_pin_still_fails_closed_on_churn(self):
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(102, b"v3"),
                    _rows(103, b"v4"), _rows(104, b"v5")]
        mock = AsyncMock(side_effect=sequence)
        with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
                   new=mock):
            with self.assertRaises(PumpFeeEvidenceError) as ctx:
                await fetch_dual_rpc_account_batch(
                    object(), addresses=["pooladdr", "mintaddr"],
                    rpc_a="https://a.example", rpc_b="https://b.example",
                    max_slot_gap=32, priority="evidence",
                    account_classes=("pool", "mint"))
        self.assertEqual(mock.await_count, 5)
        self.assertIn("fee_account_provider_state_conflict_pool",
                      str(ctx.exception))
        self.assertIn("rereads=3", str(ctx.exception))

    async def test_identical_bytes_gap_only_never_dual_pins(self):
        # Bytes already identical, only the slot gap is too wide:
        # a single chase of the lagging side aligns the slots; the
        # dual pin is reserved for differing bytes.
        sequence = [_rows(100, b"v1"), _rows(140, b"v1"),
                    _rows(141, b"v1")]
        mock = AsyncMock(side_effect=sequence)
        result = await _call(mock)
        self.assertEqual(mock.await_count, 3)
        self.assertEqual(result["pooladdr"][0].data, b"v1")
        # The only re-read went to provider A (the lagging side).
        self.assertEqual(mock.call_args_list[2].args[1],
                         "https://a.example")

    async def test_background_final_round_dual_pin_converges(self):
        # Background keeps 4 rounds: three sequential chases that
        # keep overshooting, then the dual pin on the final round.
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(102, b"v3"), _rows(103, b"v4"),
                    _rows(104, b"v5"),
                    _rows(105, b"v6"), _rows(105, b"v6")]
        mock = AsyncMock(side_effect=sequence)
        result = await _call(mock, priority="background")
        self.assertEqual(mock.await_count, 7)
        self.assertEqual(result["pooladdr"][0].data, b"v6")
        dual_calls = mock.call_args_list[5:7]
        self.assertEqual(
            sorted(c.args[1] for c in dual_calls),
            ["https://a.example", "https://b.example"])
        for c in dual_calls:
            self.assertEqual(c.args[4], 104)

    async def test_dual_pin_only_on_final_round(self):
        # First divergence is resolved by the cheap chase; no dual
        # pin is spent when the chase already converges.
        sequence = [_rows(100, b"v1"), _rows(101, b"v2"),
                    _rows(101, b"v2")]
        mock = AsyncMock(side_effect=sequence)
        result = await _call(mock)
        self.assertEqual(mock.await_count, 3)
        self.assertEqual(result["pooladdr"][0].data, b"v2")


if __name__ == "__main__":
    unittest.main()
