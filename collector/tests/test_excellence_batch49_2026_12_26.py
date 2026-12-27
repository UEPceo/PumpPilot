# Batch 49: PumpSwap poll attempts burned on pools that do not
# exist at the canonical derived address.
#
# Measured cause (production, 60 min post batch 48): 239
# PumpSwap quote attempts, of which rpc_account_missing was
# 30/239 (12.6 %) -- every one from a single mint (44WPEZ4bbn...)
# whose derived pool account does not exist (its DexScreener pair
# lives at a non-canonical address), retried on the generic
# failure cadence forever. The old _rpc_multiple_accounts raised
# rpc_account_missing inside ONE provider's read, so the failure
# carried neither the account nor the other provider's view:
# a single lagging provider and a dual-proven nonexistence were
# indistinguishable, and no honest park was possible.
#
# Fix: existence is judged on the pair inside
# fetch_dual_rpc_account_batch. Both providers missing a
# required account in the same batch is the only confirmed
# nonexistence (rpc_account_confirmed_missing:<class>); one side
# missing is an existence disagreement judged as a state
# conflict. The PumpSwap poller parks a confirmed-missing mint
# (hot 300 s / generic 3600 s), the hot due override no longer
# defeats the park, and a quote landing after the verdict voids
# the park at once (return path). Byte identity, slot-gap bar,
# allow_missing candidate-vault semantics and pacing unchanged.
import unittest
from unittest.mock import AsyncMock, patch

from collector.pump_fee_evidence import (
    PumpFeeEvidenceError, RpcAccountEvidence,
    fetch_dual_rpc_account_batch,
)
from collector.pumpswap_quotes import (
    PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS,
    PUMPSWAP_POOL_MISSING_PARK_SECONDS,
    PUMPSWAP_QUOTE_CANDIDATE_SQL,
    _pumpswap_quote_retry_delay,
)


def _rows(slot, data, missing=()):
    rows = []
    for i, addr in enumerate(("pooladdr", "mintaddr")):
        if i in missing:
            rows.append(None)
        else:
            rows.append(RpcAccountEvidence(
                addr, "owner", data if i == 0 else b"mint", slot))
    return rows


async def _call(mock, priority="evidence"):
    with patch("collector.pump_fee_evidence._rpc_multiple_accounts",
               new=mock):
        return await fetch_dual_rpc_account_batch(
            object(), addresses=["pooladdr", "mintaddr"],
            rpc_a="https://a.example", rpc_b="https://b.example",
            max_slot_gap=32, priority=priority,
            account_classes=("pool", "mint"))


class ConfirmedMissingTests(unittest.IsolatedAsyncioTestCase):
    async def test_both_providers_missing_pool_is_confirmed(self):
        mock = AsyncMock(side_effect=[
            _rows(100, b"v1", missing=(0,)),
            _rows(100, b"v1", missing=(0,))])
        with self.assertRaises(PumpFeeEvidenceError) as ctx:
            await _call(mock)
        self.assertIn("rpc_account_confirmed_missing:pool",
                      str(ctx.exception))
        # No alignment chase is spent on a nonexistent account.
        self.assertEqual(mock.await_count, 2)

    async def test_both_missing_nonprimary_account_is_confirmed(self):
        mock = AsyncMock(side_effect=[
            _rows(100, b"v1", missing=(1,)),
            _rows(100, b"v1", missing=(1,))])
        with self.assertRaises(PumpFeeEvidenceError) as ctx:
            await _call(mock)
        self.assertIn("rpc_account_confirmed_missing:mint",
                      str(ctx.exception))
        self.assertEqual(mock.await_count, 2)

    async def test_one_side_missing_pool_is_disagreement_not_proof(self):
        mock = AsyncMock(side_effect=[
            _rows(100, b"v1", missing=(0,)),
            _rows(100, b"v1")])
        with self.assertRaises(PumpFeeEvidenceError) as ctx:
            await _call(mock)
        self.assertNotIn("confirmed_missing", str(ctx.exception))
        self.assertIn("fee_account_provider_state_conflict_pool",
                      str(ctx.exception))
        self.assertEqual(mock.await_count, 2)

    async def test_one_side_missing_vault_class_account_conflicts(self):
        # One-sided missing on a non-primary account goes through
        # the normal conflict judging, not the confirmed path.
        mock = AsyncMock(side_effect=[
            _rows(100, b"v1", missing=(1,)),
            _rows(100, b"v1")])
        with self.assertRaises(PumpFeeEvidenceError) as ctx:
            await _call(mock)
        self.assertNotIn("confirmed_missing", str(ctx.exception))
        self.assertIn("fee_account_provider_state_conflict_mint",
                      str(ctx.exception))

    async def test_present_accounts_still_converge(self):
        mock = AsyncMock(side_effect=[
            _rows(100, b"v1"), _rows(100, b"v1")])
        result = await _call(mock)
        self.assertEqual(result["pooladdr"][0].data, b"v1")
        self.assertEqual(mock.await_count, 2)


class PoolMissingParkTests(unittest.TestCase):
    def test_confirmed_missing_parks_generic(self):
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "rpc_account_confirmed_missing", 1, hot=False),
            PUMPSWAP_POOL_MISSING_PARK_SECONDS)
        self.assertGreaterEqual(PUMPSWAP_POOL_MISSING_PARK_SECONDS, 600)

    def test_confirmed_missing_parks_hot_shorter(self):
        self.assertEqual(
            _pumpswap_quote_retry_delay(
                "rpc_account_confirmed_missing", 8, hot=True),
            PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS)
        self.assertLess(PUMPSWAP_HOT_POOL_MISSING_PARK_SECONDS,
                        PUMPSWAP_POOL_MISSING_PARK_SECONDS)

    def test_other_failures_keep_their_schedule(self):
        # The park is keyed to the exact verdict token only.
        self.assertNotEqual(
            _pumpswap_quote_retry_delay("rpc_account_missing", 1),
            PUMPSWAP_POOL_MISSING_PARK_SECONDS)
        self.assertEqual(
            _pumpswap_quote_retry_delay("ok", 0, hot=False), 180)

    def test_candidate_sql_guards_park_and_return_path(self):
        self.assertIn("rpc_account_confirmed_missing",
                      PUMPSWAP_QUOTE_CANDIDATE_SQL)
        # Return path: a quote newer than the verdict voids it.
        self.assertIn("pq3.observed_at>p.last_attempt_at",
                      PUMPSWAP_QUOTE_CANDIDATE_SQL)


if __name__ == "__main__":
    unittest.main()
