import unittest

from collector.probe_block_hydration import summarize_block_result


PROGRAM = "PumpProgram1111111111111111111111111111111111"
SIGNATURE = "signature-candidate"


class BlockHydrationProbeTests(unittest.TestCase):
    def make_block(self):
        return {
            "blockhash": "block-hash",
            "blockTime": 123,
            "transactions": [
                {
                    "transaction": {
                        "signatures": [SIGNATURE],
                        "message": {"accountKeys": [PROGRAM, "wallet"]},
                    },
                    "meta": {
                        "fee": 5000,
                        "err": None,
                        "preBalances": [1, 2],
                        "postBalances": [2, 1],
                        "innerInstructions": [],
                        "logMessages": [],
                        "preTokenBalances": [],
                        "postTokenBalances": [],
                    },
                },
                {
                    "transaction": {
                        "signatures": ["other-signature"],
                        "message": {"accountKeys": ["wallet", "other"]},
                    },
                    "meta": {"fee": 5000},
                },
            ],
        }

    def test_summarizes_candidate_and_watched_transactions_without_leaking_signature(self):
        result = summarize_block_result(
            self.make_block(), slot=123, candidate_signature=SIGNATURE,
            program_ids=[PROGRAM], response_bytes=2048, latency_ms=50.25,
        )
        self.assertTrue(result["block_returned"])
        self.assertTrue(result["blockhash_present"])
        self.assertEqual(result["transaction_entries"], 2)
        self.assertEqual(result["watched_program_transactions_with_meta"], 1)
        self.assertTrue(result["candidate_signature_found"])
        self.assertTrue(result["candidate_meta_complete"])
        self.assertEqual(result["response_bytes"], 2048)
        self.assertNotIn(SIGNATURE, repr(result))

    def test_missing_candidate_metadata_is_reported(self):
        block = self.make_block()
        block["transactions"][0]["meta"].pop("logMessages")
        result = summarize_block_result(
            block, slot=123, candidate_signature=SIGNATURE,
            program_ids=[PROGRAM], response_bytes=1024, latency_ms=20,
        )
        self.assertFalse(result["candidate_meta_complete"])
        self.assertEqual(result["candidate_meta_missing_fields"], ["logMessages"])

    def test_versioned_candidate_requires_loaded_address_metadata(self):
        block = self.make_block()
        block["transactions"][0]["transaction"]["message"]["addressTableLookups"] = [{"accountKey": "lookup"}]
        result = summarize_block_result(
            block, slot=123, candidate_signature=SIGNATURE,
            program_ids=[PROGRAM], response_bytes=1024, latency_ms=20,
        )
        self.assertFalse(result["candidate_meta_complete"])
        self.assertEqual(result["candidate_meta_missing_fields"], ["loadedAddresses"])

    def test_null_block_is_not_treated_as_empty_success(self):
        result = summarize_block_result(
            None, slot=123, candidate_signature=SIGNATURE,
            program_ids=[PROGRAM], response_bytes=12, latency_ms=10,
        )
        self.assertFalse(result["block_returned"])
        self.assertEqual(result["response_bytes"], 12)


if __name__ == "__main__":
    unittest.main()
