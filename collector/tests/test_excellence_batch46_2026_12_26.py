"""Batch 46: holder mapping leg alignment + charged mismatch retry.

Production measurement (2026-12-26, post batch 45): the only
near-gate mint's dual holder sample kept failing on ONE provider
with holder_mapping_slot_mismatch -- 16 of 27 token-risk refreshes
partial, every failure that reason (direct or via the mint backoff
it triggered). A live probe through the collector's own limiter
showed the structural cause: the mapping leg queued as a fresh
evidence call behind unrelated callers and landed 21-26 slots
after the largest snapshot (tolerance 32), so any single
interposed call broke the pair; the whole dual sample was
discarded, the mint entered backoff, and holder evidence aged
past the 120 s bound -- cascading to token_snapshot,
token_control and the launch checkpoint of the same envelope.

Fixes pinned here:
- the mapping leg is born aged (aligned re-read), like every
  other slot-matched re-read in the codebase; tolerance and
  pacing ceilings unchanged;
- the quorum re-reads a provider whose ONLY failure is a mapping
  slot mismatch once, charged like the slot-spread retry, and
  judges the completed pair by the unchanged agreement bar.
"""
import base64
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.holder_samples import (
    HolderSampleError,
    _fetch_holder_sample_locked,
    observe_holder_sample_with_quorum,
)
from collector.mint_authorities import TOKEN_PROGRAM


def _sample(provider_id, slot):
    return {
        "provider_id": provider_id, "slot": slot,
        "observed_at": datetime.now(timezone.utc),
        "owner_program": TOKEN_PROGRAM, "supply_raw": "1000000",
        "account_count": 20, "mapped_owner_count": 20,
        "mapped_account_count": 20,
        "owner_mapping_coverage_pct": "100.0000",
        "top10_account_balance_pct": "79.0000",
        "accounts": [
            {"token_account": f"acct-{i}", "owner": "o",
             "amount_raw": "1000"} for i in range(20)],
    }


def _providers():
    return [SimpleNamespace(provider_id="alchemy"),
            SimpleNamespace(provider_id="orbitflare")]


class MappingLegAlignmentTests(unittest.IsolatedAsyncioTestCase):
    def _payloads(self, mapped_slot):
        from collector.holder_samples import _b58encode
        mint_raw = bytes([7]) + bytes(31)
        mint = _b58encode(mint_raw)
        raw = bytearray(165)
        raw[0:32] = mint_raw
        raw[32:64] = bytes([9]) + bytes(31)
        raw[64:72] = (1000).to_bytes(8, "little")
        raw[108] = 1
        account = {"owner": TOKEN_PROGRAM,
                   "data": [base64.b64encode(raw).decode(), "base64"]}
        responses = [
            {"context": {"slot": 100},
             "value": [{"address": "acct", "amount": "1000"}]},
            {"context": {"slot": mapped_slot}, "value": [account]},
        ]
        return mint, responses

    async def test_mapping_leg_is_born_aged(self):
        mint, responses = self._payloads(mapped_slot=104)
        provider = SimpleNamespace(
            provider_id="alchemy", http_url="https://x", bearer_token="")
        rpc = AsyncMock(side_effect=responses)
        with patch("collector.holder_samples._rpc", new=rpc):
            sample = await _fetch_holder_sample_locked(
                object(), provider, mint, TOKEN_PROGRAM, "10000")
        self.assertEqual(sample["mapping_slot"], 104)
        self.assertEqual(rpc.await_count, 2)
        largest_kwargs = rpc.call_args_list[0].kwargs
        mapping_kwargs = rpc.call_args_list[1].kwargs
        self.assertFalse(largest_kwargs.get("aged"))
        self.assertTrue(mapping_kwargs.get("aged"))

    async def test_mapping_mismatch_tolerance_unchanged(self):
        mint, responses = self._payloads(mapped_slot=200)
        provider = SimpleNamespace(
            provider_id="alchemy", http_url="https://x", bearer_token="")
        with patch("collector.holder_samples._rpc",
                   new=AsyncMock(side_effect=responses)):
            with self.assertRaisesRegex(
                    HolderSampleError, "holder_mapping_slot_mismatch"):
                await _fetch_holder_sample_locked(
                    object(), provider, mint, TOKEN_PROGRAM, "10000")


class MappingMismatchRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_mapping_mismatch_retries_failed_provider_once_charged(self):
        providers = _providers()
        fetch = AsyncMock(side_effect=[
            HolderSampleError("holder_mapping_slot_mismatch"),
            _sample("orbitflare", 100),
            _sample("alchemy", 102),
        ])
        charge = AsyncMock(return_value=True)
        with patch("collector.holder_samples.fetch_holder_sample",
                   new=fetch), \
             patch("collector.holder_samples.persist_holder_sample_pair",
                   new=AsyncMock()) as persist_pair:
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000", charge_retry=charge)
        self.assertEqual(result["status"], "available")
        self.assertEqual(result["failure_reasons"], [])
        self.assertEqual(fetch.await_count, 3)
        charge.assert_awaited_once_with(providers[0])
        persist_pair.assert_awaited_once()

    async def test_mapping_retry_failure_stays_partial(self):
        providers = _providers()
        fetch = AsyncMock(side_effect=[
            HolderSampleError("holder_mapping_slot_mismatch"),
            _sample("orbitflare", 100),
            HolderSampleError("holder_mapping_slot_mismatch"),
        ])
        charge = AsyncMock(return_value=True)
        with patch("collector.holder_samples.fetch_holder_sample",
                   new=fetch), \
             patch("collector.holder_samples.persist_holder_sample_pair",
                   new=AsyncMock()) as persist:
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000", charge_retry=charge)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["provider_count"], 1)
        persist.assert_not_awaited()

    async def test_other_failures_are_not_retried(self):
        providers = _providers()
        fetch = AsyncMock(side_effect=[
            TimeoutError(), _sample("orbitflare", 100)])
        charge = AsyncMock(return_value=True)
        with patch("collector.holder_samples.fetch_holder_sample",
                   new=fetch), \
             patch("collector.holder_samples.persist_holder_sample_pair",
                   new=AsyncMock()):
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000", charge_retry=charge)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(fetch.await_count, 2)
        charge.assert_not_awaited()

    async def test_mapping_mismatch_without_charge_hook_is_not_retried(self):
        providers = _providers()
        fetch = AsyncMock(side_effect=[
            HolderSampleError("holder_mapping_slot_mismatch"),
            _sample("orbitflare", 100)])
        with patch("collector.holder_samples.fetch_holder_sample",
                   new=fetch), \
             patch("collector.holder_samples.persist_holder_sample_pair",
                   new=AsyncMock()):
            result = await observe_holder_sample_with_quorum(
                object(), object(), providers, "mint", TOKEN_PROGRAM,
                "1000000")
        self.assertEqual(result["status"], "partial")
        self.assertEqual(fetch.await_count, 2)


if __name__ == "__main__":
    unittest.main()
