import unittest

from collector.slot_coverage import block_evidence, prioritize_slots


PROGRAM = "PumpProgram1111111111111111111111111111111111"


def transaction(signature, account_keys, *, loaded=None, meta=True):
    tx_meta = {}
    if loaded is not None:
        tx_meta["loadedAddresses"] = loaded
    return {
        "transaction": {
            "signatures": [signature],
            "message": {"accountKeys": account_keys},
        },
        "meta": tx_meta if meta else None,
    }


class SlotCoverageEvidenceTests(unittest.TestCase):
    def test_uncovered_slots_are_prioritized_and_completed_slots_rotate(self):
        from datetime import datetime, timezone, timedelta
        now = datetime.now(timezone.utc)
        slots = [100, 101, 102, 103]
        rows = [
            {"slot": 100, "complete": True, "last_seen_at": now},
            {"slot": 101, "complete": False, "last_seen_at": now},
            {"slot": 102, "complete": True, "last_seen_at": now - timedelta(minutes=5)},
        ]
        self.assertEqual(prioritize_slots(slots, rows), [103, 101, 102, 100])

    def test_extracts_watched_program_pairs_from_static_keys(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", [PROGRAM, "wallet"])],
        }
        evidence = block_evidence(block, {PROGRAM})
        self.assertIsNotNone(evidence)
        self.assertEqual(evidence["blockhash"], "hash-a")
        self.assertEqual(evidence["parent_slot"], 99)
        self.assertEqual(evidence["signatures"], frozenset({"sig-a"}))
        self.assertEqual(evidence["watched_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_includes_loaded_addresses_for_versioned_transactions(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction(
                "sig-a", ["wallet"],
                loaded={"writable": [PROGRAM], "readonly": []},
            )],
        }
        evidence = block_evidence(block, {PROGRAM})
        self.assertEqual(evidence["watched_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_missing_transaction_metadata_fails_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", [PROGRAM], meta=False)],
        }
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_versioned_transaction_without_loaded_addresses_fails_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [transaction("sig-a", ["wallet"])],
        }
        block["transactions"][0]["transaction"]["message"]["addressTableLookups"] = [
            {"accountKey": "lookup-table"}
        ]
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_duplicate_signatures_fail_closed(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [
                transaction("sig-a", [PROGRAM]),
                transaction("sig-a", ["wallet"]),
            ],
        }
        self.assertIsNone(block_evidence(block, {PROGRAM}))

    def test_mint_pairs_only_include_transactions_touching_the_mint(self):
        block = {
            "blockhash": "hash-a",
            "parentSlot": 99,
            "transactions": [
                transaction("sig-a", [PROGRAM, "MintA"]),
                transaction("sig-b", [PROGRAM, "MintB"]),
                transaction("sig-c", ["MintA", "wallet"]),
            ],
        }
        evidence = block_evidence(block, {PROGRAM}, mint="MintA")
        self.assertEqual(
            evidence["watched_pairs"],
            frozenset({("sig-a", PROGRAM), ("sig-b", PROGRAM)}),
        )
        self.assertEqual(
            evidence["mint_pairs"], frozenset({("sig-a", PROGRAM)}))

    def test_empty_valid_block_has_empty_watched_set(self):
        block = {"blockhash": "hash-a", "parentSlot": 99, "transactions": []}
        evidence = block_evidence(block, {PROGRAM})
        self.assertIsNotNone(evidence)
        self.assertEqual(evidence["watched_pairs"], frozenset())


if __name__ == "__main__":
    unittest.main()
