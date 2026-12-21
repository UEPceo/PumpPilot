import unittest
from unittest.mock import AsyncMock, patch

from collector.finalized_slot_scanner import (
    FinalizedRpcProvider,
    scan_finalized_slot,
)


PROGRAM = "PumpProgram1111111111111111111111111111111111"


def finalized_block():
    return {
        "blockhash": "hash-101",
        "previousBlockhash": "hash-100",
        "parentSlot": 100,
        "transactions": [{
            "transaction": {
                "signatures": ["sig-pump"],
                "message": {"accountKeys": [PROGRAM, "wallet"]},
            },
            "meta": {},
        }],
    }


class FinalizedSlotScannerTests(unittest.IsolatedAsyncioTestCase):
    def providers(self):
        return (
            FinalizedRpcProvider("publicnode", "https://rpc.publicnode.example"),
            FinalizedRpcProvider("solana-public", "https://api.mainnet-beta.solana.com"),
        )

    async def test_one_slot_uses_finalized_watermark_and_finalized_full_blocks(self):
        calls = []

        async def rpc(_session, provider, method, params, max_response_bytes):
            calls.append((provider.provider_id, method, params, max_response_bytes))
            if method == "getSlot":
                return 110, None, 12, 1.0
            return finalized_block(), None, 256, 2.0

        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock(side_effect=rpc)):
            result = await scan_finalized_slot(101, self.providers(), {PROGRAM})

        self.assertEqual(result["status"], "enumerated")
        self.assertFalse(result["complete"])
        self.assertTrue(result["persistence_required"])
        self.assertEqual(len(calls), 4)
        for _provider_id, method, params, cap in calls:
            self.assertEqual(cap, 8 * 1024 * 1024)
            if method == "getSlot":
                self.assertEqual(params, [{"commitment": "finalized"}])
            else:
                self.assertEqual(params[1]["commitment"], "finalized")
                self.assertEqual(params[1]["transactionDetails"], "full")
                self.assertFalse(params[1]["rewards"])

    async def test_one_missing_provider_never_becomes_empty_block(self):
        async def rpc(_session, provider, method, params, max_response_bytes):
            if provider.provider_id == "publicnode" and method == "getBlock":
                return None, "timeout", 0, 8000.0
            if method == "getSlot":
                return 110, None, 12, 1.0
            return finalized_block(), None, 256, 2.0

        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock(side_effect=rpc)):
            result = await scan_finalized_slot(101, self.providers(), {PROGRAM})

        self.assertEqual(result["status"], "provider_witness_gap")
        self.assertFalse(result["complete"])
        self.assertEqual(
            next(row for row in result["providers"] if row["provider_id"] == "publicnode")["reason"],
            "timeout",
        )

    async def test_invalid_provider_pair_is_rejected_before_network(self):
        providers = (
            FinalizedRpcProvider("publicnode", "https://rpc.publicnode.example"),
            FinalizedRpcProvider("custom-alias", "https://rpc.custom.example"),
        )
        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock()) as rpc:
            result = await scan_finalized_slot(101, providers, {PROGRAM})
        self.assertEqual(result["status"], "invalid_scan_request")
        rpc.assert_not_awaited()

    async def test_same_endpoint_host_is_rejected_before_network(self):
        providers = (
            FinalizedRpcProvider("publicnode", "https://rpc.shared.example/a"),
            FinalizedRpcProvider("solana-public", "https://rpc.shared.example/b"),
        )
        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock()) as rpc:
            result = await scan_finalized_slot(101, providers, {PROGRAM})
        self.assertEqual(result["status"], "invalid_scan_request")
        rpc.assert_not_awaited()

    async def test_duplicate_provider_ids_are_rejected(self):
        provider = FinalizedRpcProvider("publicnode", "https://rpc.publicnode.example")
        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock()) as rpc:
            result = await scan_finalized_slot(101, (provider, provider), {PROGRAM})
        self.assertEqual(result["status"], "invalid_scan_request")
        rpc.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
