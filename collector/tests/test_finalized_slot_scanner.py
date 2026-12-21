import unittest
from unittest.mock import AsyncMock, patch

from collector.finalized_slot_scanner import (
    FinalizedRpcProvider,
    scan_finalized_range,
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

    async def test_range_requires_dual_getblocks_and_parent_linkage(self):
        async def rpc(_session, provider, method, params, max_response_bytes):
            if method == "getSlot":
                return 120, None, 12, 1.0
            return [102, 104], None, 64, 2.0

        blocks = {
            102: {
                "status": "enumerated", "complete": False, "slot": 102,
                "parent_slot": 100, "previous_blockhash": "hash-100",
                "blockhash": "hash-102",
                "operator_ids": ["publicnode", "solana-foundation"],
                "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
                "provider_finalized_slots": {"publicnode": 120, "solana-public": 120},
            },
            104: {
                "status": "enumerated", "complete": False, "slot": 104,
                "parent_slot": 102, "previous_blockhash": "hash-102",
                "blockhash": "hash-104",
                "operator_ids": ["publicnode", "solana-foundation"],
                "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
                "provider_finalized_slots": {"publicnode": 120, "solana-public": 120},
            },
        }
        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock(side_effect=rpc)):
            with patch("collector.finalized_slot_scanner.scan_finalized_slot",
                       new=AsyncMock(side_effect=lambda slot, *_args, **_kwargs: blocks[slot])):
                result = await scan_finalized_range(
                    101, 104, 100, "hash-100", self.providers(), {PROGRAM},
                )
        self.assertEqual(result["status"], "range_enumerated")
        self.assertFalse(result["complete"])
        self.assertEqual(result["produced_slots"], [102, 104])
        self.assertEqual(result["block_operator_ids"],
                         ["publicnode", "solana-foundation"])
        self.assertEqual(result["provider_finalized_slots"],
                         {"publicnode": 120, "solana-public": 120})
        self.assertEqual(result["skipped_ranges"], [{
            "start_slot": 101, "end_slot": 101, "before_slot": 100,
            "after_slot": 102, "before_blockhash": "hash-100",
            "after_blockhash": "hash-102",
        }, {
            "start_slot": 103, "end_slot": 103, "before_slot": 102,
            "after_slot": 104, "before_blockhash": "hash-102",
            "after_blockhash": "hash-104",
        }])

    async def test_range_slot_list_disagreement_fails_closed(self):
        async def rpc(_session, provider, method, params, max_response_bytes):
            if method == "getSlot":
                return 120, None, 12, 1.0
            return ([102, 104] if provider.provider_id == "publicnode"
                    else [102, 103, 104]), None, 64, 2.0

        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock(side_effect=rpc)):
            with patch("collector.finalized_slot_scanner.scan_finalized_slot",
                       new=AsyncMock()) as scan:
                result = await scan_finalized_range(
                    101, 104, 100, "hash-100", self.providers(), {PROGRAM},
                )
        self.assertEqual(result["status"], "provider_slot_list_disagreement")
        scan.assert_not_awaited()

    async def test_range_parent_gap_never_certifies_skipped_slots(self):
        async def rpc(_session, provider, method, params, max_response_bytes):
            if method == "getSlot":
                return 120, None, 12, 1.0
            return [102], None, 64, 2.0

        bad = {
            "status": "enumerated", "complete": False, "slot": 102,
            "parent_slot": 99, "previous_blockhash": "hash-99",
            "blockhash": "hash-102",
        }
        with patch("collector.finalized_slot_scanner._rpc_call", new=AsyncMock(side_effect=rpc)):
            with patch("collector.finalized_slot_scanner.scan_finalized_slot",
                       new=AsyncMock(return_value=bad)):
                result = await scan_finalized_range(
                    101, 102, 100, "hash-100", self.providers(), {PROGRAM},
                )
        self.assertEqual(result["status"], "block_lineage_gap")
        self.assertFalse(result["complete"])
        self.assertEqual(result["skipped_ranges"], [])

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
