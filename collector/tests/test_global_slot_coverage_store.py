import unittest

from collector.global_slot_coverage_store import _decode_pair, _validate_range


class GlobalSlotCoverageStoreValidationTests(unittest.TestCase):
    def valid_range(self):
        block = {
            "status": "enumerated",
            "slot": 102,
            "blockhash": "hash-102",
            "previous_blockhash": "hash-100",
            "parent_slot": 100,
            "provider_ids": ["publicnode", "solana-public"],
            "signature_count": 0,
            "signature_digest": "a" * 64,
            "pump_transactions": [],
        }
        return {
            "status": "range_enumerated",
            "start_slot": 101,
            "end_slot": 102,
            "anchor_slot": 100,
            "anchor_blockhash": "hash-100",
            "produced_slots": [102],
            "block_witness_provider_ids": ["publicnode", "solana-public"],
            "provider_slot_lists": {
                "publicnode": [102],
                "solana-public": [102],
            },
            "verified_blocks": [block],
            "skipped_ranges": [{
                "start_slot": 101,
                "end_slot": 101,
                "before_slot": 100,
                "after_slot": 102,
                "before_blockhash": "hash-100",
                "after_blockhash": "hash-102",
            }],
        }

    def test_accepts_only_parent_linked_range_with_matching_provider_lists(self):
        scan = self.valid_range()
        result = _validate_range(scan)
        self.assertIsNotNone(result)
        self.assertEqual(len(result[0]), 1)
        self.assertEqual(len(result[1]), 1)

    def test_rejects_trailing_slots_without_following_produced_block(self):
        scan = self.valid_range()
        scan["end_slot"] = 103
        self.assertIsNone(_validate_range(scan))

    def test_rejects_provider_slot_list_disagreement(self):
        scan = self.valid_range()
        scan["provider_slot_lists"]["solana-public"] = [101, 102]
        self.assertIsNone(_validate_range(scan))

    def test_rejects_unproven_skipped_slot_interval(self):
        scan = self.valid_range()
        scan["skipped_ranges"] = []
        self.assertIsNone(_validate_range(scan))

    def test_decode_quorum_requires_two_distinct_reviewed_operators(self):
        self.assertEqual(_decode_pair(("publicnode", "solana-public")),
                         ("publicnode", "solana-public"))
        self.assertIsNone(_decode_pair(("publicnode", "publicnode")))
        self.assertIsNone(_decode_pair(("publicnode", "unknown-alias")))
        self.assertIsNone(_decode_pair(("publicnode", "alchemy", "helius")))


if __name__ == "__main__":
    unittest.main()
