import unittest

from collector.provider_b_block_hydration import extract_transaction_from_block


def transaction(signature="sig-1", *, lookups=None):
    message = {"accountKeys": ["payer"], "instructions": []}
    if lookups is not None:
        message["addressTableLookups"] = lookups
    return {
        "signatures": [signature],
        "message": message,
    }


def metadata(**overrides):
    value = {
        "fee": 5000,
        "err": None,
        "preBalances": [10],
        "postBalances": [5],
        "innerInstructions": [],
        "logMessages": [],
        "preTokenBalances": [],
        "postTokenBalances": [],
    }
    value.update(overrides)
    return value


class ProviderBBlockHydrationTests(unittest.TestCase):
    def setUp(self):
        self.block = {
            "blockTime": 1_800_000_000,
            "transactions": [{
                "transaction": transaction(),
                "meta": metadata(),
                "version": "legacy",
            }],
        }

    def test_extracts_exact_signature_as_get_transaction_shape(self):
        result = extract_transaction_from_block(self.block, slot=123, signature="sig-1")
        self.assertIsNotNone(result)
        self.assertEqual(result["slot"], 123)
        self.assertEqual(result["blockTime"], self.block["blockTime"])
        self.assertEqual(result["transaction"]["signatures"][0], "sig-1")
        self.assertEqual(result["meta"]["fee"], 5000)

    def test_wrong_signature_is_rejected(self):
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="not-this-signature",
        ))

    def test_duplicate_signature_is_rejected_as_ambiguous(self):
        self.block["transactions"].append(self.block["transactions"][0])
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_missing_metadata_is_rejected(self):
        self.block["transactions"][0]["meta"].pop("preTokenBalances")
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_lookup_transaction_requires_loaded_addresses(self):
        self.block["transactions"][0]["transaction"] = transaction(
            lookups=[{"accountKey": "lookup-table", "writableIndexes": [0], "readonlyIndexes": []}],
        )
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_lookup_transaction_accepts_loaded_addresses(self):
        self.block["transactions"][0]["transaction"] = transaction(
            lookups=[{"accountKey": "lookup-table", "writableIndexes": [0], "readonlyIndexes": []}],
        )
        self.block["transactions"][0]["meta"]["loadedAddresses"] = {
            "writable": ["loaded-account"], "readonly": [],
        }
        self.assertIsNotNone(extract_transaction_from_block(
            self.block, slot=123, signature="sig-1",
        ))

    def test_boolean_slot_is_rejected(self):\n        self.assertIsNone(extract_transaction_from_block(\n            self.block, slot=True, signature="sig-1",\n        ))\n\n    def test_invalid_slot_is_rejected(self):
        self.assertIsNone(extract_transaction_from_block(
            self.block, slot=0, signature="sig-1",
        ))


if __name__ == "__main__":
    unittest.main()
