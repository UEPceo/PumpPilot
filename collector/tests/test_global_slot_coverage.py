import unittest

from collector.global_slot_coverage import (
    advance_finalized_block_lineage,
    attach_terminal_decode_outcomes,
    build_finalized_provider_witness,
    reconcile_finalized_provider_witnesses,
)


PROGRAM = "PumpProgram1111111111111111111111111111111111"


def tx(signature, keys):
    return {
        "transaction": {
            "signatures": [signature],
            "message": {"accountKeys": keys},
        },
        "meta": {},
    }


def block(slot=101, parent_slot=100, blockhash="hash-101",
          previous_blockhash="hash-100", transactions=None):
    return {
        "blockhash": blockhash,
        "previousBlockhash": previous_blockhash,
        "parentSlot": parent_slot,
        "transactions": list(transactions or []),
    }


def witnesses(value=None, finalized_slot=110):
    value = value or block(transactions=[
        tx("sig-pump", [PROGRAM, "mint"]),
        tx("sig-other", ["wallet"]),
    ])
    return [
        build_finalized_provider_witness(
            101, "publicnode", "https://rpc.publicnode.example", finalized_slot, value, {PROGRAM}),
        build_finalized_provider_witness(
            101, "solana-public", "https://api.mainnet-beta.solana.com", finalized_slot, value, {PROGRAM}),
    ]


class GlobalFinalizedSlotWitnessTests(unittest.TestCase):
    def test_requires_finalized_watermark_from_both_providers(self):
        items = witnesses(finalized_slot=100)
        self.assertEqual(items, [None, None])
        self.assertFalse(reconcile_finalized_provider_witnesses(items)["complete"])

    def test_requires_previous_blockhash_and_full_block_shape(self):
        value = block(transactions=[])
        del value["previousBlockhash"]
        self.assertIsNone(build_finalized_provider_witness(
            101, "publicnode", "https://rpc.publicnode.example", 110, value, {PROGRAM}))

    def test_reconciles_complete_signature_enumeration_and_pump_transactions(self):
        result = reconcile_finalized_provider_witnesses(witnesses())
        self.assertEqual(result["status"], "enumerated")
        self.assertFalse(result["complete"])
        self.assertEqual(result["signature_count"], 2)
        self.assertEqual(result["pump_transaction_count"], 1)
        self.assertEqual(result["pump_transactions"][0]["transaction_index"], 0)

    def test_versioned_pump_program_in_loaded_address_table_is_enumerated(self):
        value = block(transactions=[
            tx("sig-v0", ["wallet"]),
        ])
        message = value["transactions"][0]["transaction"]["message"]
        message["addressTableLookups"] = [{"accountKey": "lookup-table"}]
        value["transactions"][0]["meta"]["loadedAddresses"] = {
            "writable": [PROGRAM],
            "readonly": [],
        }
        result = reconcile_finalized_provider_witnesses(witnesses(value))
        self.assertEqual(result["status"], "enumerated")
        self.assertEqual(result["pump_transaction_count"], 1)
        self.assertEqual(result["pump_transactions"][0]["signature"], "sig-v0")

    def test_reconciled_witnesses_preserve_each_finalized_watermark(self):
        result = reconcile_finalized_provider_witnesses(witnesses())
        self.assertEqual(result["status"], "enumerated")
        self.assertEqual(result["provider_finalized_slots"], {
            "publicnode": 110,
            "solana-public": 110,
        })
        self.assertEqual(set(result["operator_ids"]), {
            "publicnode", "solana-foundation",
        })
        self.assertEqual(len(result["endpoint_hosts"]), 2)

    def test_provider_signature_order_disagreement_fails_closed(self):
        left = block(transactions=[
            tx("sig-pump", [PROGRAM]), tx("sig-other", ["wallet"]),
        ])
        right = block(transactions=[
            tx("sig-other", ["wallet"]), tx("sig-pump", [PROGRAM]),
        ])
        result = reconcile_finalized_provider_witnesses(
            [build_finalized_provider_witness(101, "publicnode", "https://rpc.publicnode.example", 110, left, {PROGRAM}),
             build_finalized_provider_witness(101, "solana-public", "https://api.mainnet-beta.solana.com", 110, right, {PROGRAM})])
        self.assertEqual(result["status"], "provider_disagreement")
        self.assertFalse(result["complete"])

    def test_two_aliases_of_same_provider_are_not_independent(self):
        items = witnesses()
        items[1]["provider_id"] = items[0]["provider_id"]
        self.assertEqual(
            reconcile_finalized_provider_witnesses(items)["status"],
            "invalid_provider_identity")

    def test_forged_operator_identity_fails_closed(self):
        items = witnesses()
        items[1]["provider_id"] = "helius"
        items[1]["operator_id"] = "publicnode"
        self.assertEqual(
            reconcile_finalized_provider_witnesses(items)["status"],
            "invalid_provider_identity")

    def test_same_endpoint_aliases_are_not_independent(self):
        items = witnesses()
        items[1]["endpoint_host"] = items[0]["endpoint_host"]
        self.assertEqual(
            reconcile_finalized_provider_witnesses(items)["status"],
            "non_independent_provider_witnesses")

    def test_unknown_provider_identity_fails_closed(self):
        value = block(transactions=[])
        self.assertIsNone(build_finalized_provider_witness(
            101, "custom-alias", "https://rpc.example", 110, value, {PROGRAM}))

    def test_non_https_provider_endpoint_fails_closed(self):
        value = block(transactions=[])
        self.assertIsNone(build_finalized_provider_witness(
            101, "publicnode", "http://rpc.publicnode.example", 110, value, {PROGRAM}))

    def test_empty_pump_block_requires_dual_full_finalized_witnesses(self):
        result = reconcile_finalized_provider_witnesses(witnesses(
            block(transactions=[tx("sig-other", ["wallet"])])))
        self.assertEqual(result["status"], "enumerated")
        self.assertEqual(result["pump_transaction_count"], 0)
        self.assertTrue(attach_terminal_decode_outcomes(result, {}, decode_provider_ids=("publicnode", "solana-public"))["complete"])

    def test_missing_terminal_outcome_blocks_completion(self):
        result = reconcile_finalized_provider_witnesses(witnesses())
        terminal = attach_terminal_decode_outcomes(result, {}, decode_provider_ids=("publicnode", "solana-public"))
        self.assertEqual(terminal["status"], "terminal_decode_gap")
        self.assertEqual(terminal["decode_gap_signatures"], ["sig-pump"])
        self.assertFalse(terminal["complete"])

    def test_each_pump_transaction_requires_a_terminal_outcome(self):
        result = reconcile_finalized_provider_witnesses(witnesses())
        terminal = attach_terminal_decode_outcomes(
            result, {"sig-pump": {"publicnode": "decoded", "solana-public": "decoded"}},
            decode_provider_ids=("publicnode", "solana-public"))
        self.assertTrue(terminal["complete"])
        self.assertEqual(terminal["terminal_transaction_count"], 1)
        self.assertEqual(set(terminal["terminal_outcomes"]["sig-pump"]),
                         {"publicnode", "solana-public"})

    def test_non_terminal_and_unexpected_outcomes_fail_closed(self):
        result = reconcile_finalized_provider_witnesses(witnesses())
        self.assertFalse(attach_terminal_decode_outcomes(
            result, {"sig-pump": {"publicnode": "decoded"}},
            decode_provider_ids=("publicnode", "solana-public"))["complete"])
        self.assertFalse(attach_terminal_decode_outcomes(
            result, {"sig-pump": {"publicnode": "decoded",
                                  "solana-public": "pending"}},
            decode_provider_ids=("publicnode", "solana-public"))["complete"])
        self.assertEqual(attach_terminal_decode_outcomes(
            result, {"other": {"publicnode": "decoded",
                               "solana-public": "decoded"}},
            decode_provider_ids=("publicnode", "solana-public"))["status"],
            "unexpected_terminal_outcome")

    def test_decode_quorum_is_independent_from_block_witness_pair(self):
        value = block(transactions=[tx("sig-pump", [PROGRAM])])
        block_witnesses = [
            build_finalized_provider_witness(
                101, "publicnode", "https://rpc.publicnode.example", 110, value, {PROGRAM}),
            build_finalized_provider_witness(
                101, "alchemy", "https://rpc.alchemy.example", 110, value, {PROGRAM}),
        ]
        enumerated = reconcile_finalized_provider_witnesses(block_witnesses)
        self.assertEqual(enumerated["status"], "enumerated")
        completed = attach_terminal_decode_outcomes(
            enumerated,
            {"sig-pump": {"publicnode": "decoded", "solana-public": "decoded"}},
            decode_provider_ids=("publicnode", "solana-public"),
        )
        self.assertTrue(completed["complete"])

    def test_invalid_decode_quorum_fails_closed(self):
        enumerated = reconcile_finalized_provider_witnesses(witnesses())
        result = attach_terminal_decode_outcomes(
            enumerated, {},
            decode_provider_ids=("publicnode", "publicnode"),
        )
        self.assertEqual(result["status"], "invalid_decode_quorum")
        self.assertFalse(result["complete"])

    def test_missing_decode_quorum_fails_closed(self):
        enumerated = reconcile_finalized_provider_witnesses(witnesses())
        result = attach_terminal_decode_outcomes(enumerated, {}, decode_provider_ids=None)
        self.assertEqual(result["status"], "invalid_decode_quorum")
        self.assertFalse(result["complete"])

    def test_lineage_requires_parent_slot_and_previous_blockhash(self):
        current = reconcile_finalized_provider_witnesses(witnesses())
        result = advance_finalized_block_lineage(100, "hash-100", current)
        self.assertEqual(result["status"], "lineage_verified")
        self.assertEqual(result["skipped_slot_count"], 0)
        self.assertIsNone(result["skipped_slot_start"])
        self.assertIsNone(result["skipped_slot_end"])

        current["previous_blockhash"] = "wrong-parent"
        self.assertEqual(
            advance_finalized_block_lineage(100, "hash-100", current)["status"],
            "block_lineage_discontinuity")

    def test_parent_linkage_explicitly_classifies_skipped_slot_numbers(self):
        value = block(slot=105, parent_slot=100, blockhash="hash-105",
                      previous_blockhash="hash-100", transactions=[])
        pair = [
            build_finalized_provider_witness(105, "publicnode", "https://rpc.publicnode.example", 110, value, {PROGRAM}),
            build_finalized_provider_witness(105, "solana-public", "https://api.mainnet-beta.solana.com", 110, value, {PROGRAM}),
        ]
        current = reconcile_finalized_provider_witnesses(pair)
        result = advance_finalized_block_lineage(100, "hash-100", current)
        self.assertEqual(result["status"], "lineage_verified")
        self.assertEqual(result["skipped_slot_start"], 101)
        self.assertEqual(result["skipped_slot_end"], 104)
        self.assertEqual(result["skipped_slot_count"], 4)
        self.assertNotIn("skipped_slots", result)

    def test_parent_gap_without_matching_parent_identity_is_not_accepted(self):
        current = reconcile_finalized_provider_witnesses(witnesses())
        self.assertEqual(
            advance_finalized_block_lineage(99, "wrong", current)["status"],
            "block_lineage_discontinuity")


if __name__ == "__main__":
    unittest.main()
