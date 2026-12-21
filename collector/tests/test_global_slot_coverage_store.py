import unittest

from collector.global_slot_coverage_store import (
    _decode_pair, _normalized_trade_event, _raw_transaction_matches,
    _valid_trade_event_payload, _validate_range,
)


class GlobalSlotCoverageStoreValidationTests(unittest.TestCase):
    def valid_range(self):
        block = {
            "status": "enumerated",
            "slot": 102,
            "blockhash": "hash-102",
            "previous_blockhash": "hash-100",
            "parent_slot": 100,
            "provider_ids": ["publicnode", "solana-public"],
            "operator_ids": ["publicnode", "solana-foundation"],
            "endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {"publicnode": 110, "solana-public": 110},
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
            "block_operator_ids": ["publicnode", "solana-foundation"],
            "block_endpoint_hosts": ["api.mainnet-beta.solana.com", "rpc.publicnode.example"],
            "provider_finalized_slots": {"publicnode": 110, "solana-public": 110},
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

    def test_retained_transaction_must_match_signature_and_slot(self):
        raw = {
            "slot": 100,
            "transaction": {"signatures": ["sig-1"], "message": {}},
            "meta": {"innerInstructions": []},
        }
        self.assertTrue(_raw_transaction_matches(raw, "sig-1", 100))
        self.assertFalse(_raw_transaction_matches(raw, "sig-2", 100))
        self.assertFalse(_raw_transaction_matches(raw, "sig-1", 101))
        self.assertFalse(_raw_transaction_matches({"_pruned": True}, "sig-1", 100))

    def test_normalized_trade_event_matches_journal_contract(self):
        decoded = {
            "event_index": 0, "mint": "mint", "user": "wallet",
            "fee_recipient": "recipient", "is_buy": True,
            "sol_amount": 10, "token_amount": 20,
            "virtual_sol_reserves": 30, "virtual_token_reserves": 40,
            "real_sol_reserves": 50, "real_token_reserves": 60,
            "fee_basis_points": 100, "fee": 1, "creator": "creator",
            "creator_fee_basis_points": 20, "creator_fee": 2,
            "block0_fee": None, "quote_mint": None, "ix_name": None,
            "timestamp": 123,
        }
        payload = _normalized_trade_event(decoded, "sig-1", 100, 4)
        self.assertTrue(_valid_trade_event_payload(payload, "sig-1", 100, 4))
        payload["transaction_index"] = 5
        self.assertFalse(_valid_trade_event_payload(payload, "sig-1", 100, 4))

    def test_decode_quorum_requires_two_distinct_reviewed_operators(self):
        self.assertEqual(_decode_pair(("publicnode", "solana-public")),
                         ("publicnode", "solana-public"))
        self.assertIsNone(_decode_pair(("publicnode", "publicnode")))
        self.assertIsNone(_decode_pair(("publicnode", "unknown-alias")))
        self.assertIsNone(_decode_pair(("publicnode", "alchemy", "helius")))


if __name__ == "__main__":
    unittest.main()
