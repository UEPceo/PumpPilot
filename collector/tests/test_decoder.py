import unittest
from pathlib import Path

from collector.decoder import b58decode, b58encode, decode_transaction, load_registry


class DecoderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = load_registry(Path(__file__).parents[1] / "idl")

    def test_base58_leading_zeroes(self):
        self.assertEqual(b58decode("112"), b"\x00\x00\x01")

    def test_decodes_legacy_pump_buy_using_idl_account_names(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}, "slot": 100}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["relation"], "bought")
        self.assertEqual(events[0]["actor_wallet"], keys[6])
        self.assertEqual(events[0]["mint"], keys[2])


    def test_decodes_compiled_account_indexes(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))] + [program]
        ix = {"programIdIndex": len(keys) - 1,
              "accounts": list(range(len(definition["accounts"]))),
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["actor_wallet"], keys[6])
        self.assertEqual(events[0]["mint"], keys[2])

    def test_create_uses_creator_argument_not_fee_payer(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        creator_bytes = bytes(range(1, 33))
        args = b"".join(len(value).to_bytes(4, "little") + value
                        for value in (b"Example", b"EX", b"https://metadata.invalid"))
        instruction_data = bytes(definition["discriminator"]) + args + creator_bytes
        ix = {"programId": program, "accounts": keys, "data": b58encode(instruction_data)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["relation"], "created")
        self.assertEqual(events[0]["actor_wallet"], b58encode(creator_bytes))
        self.assertNotEqual(events[0]["actor_wallet"], keys[7])


    def test_decodes_pump_v2_account_roles(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy_v2")
        keys = [f"pump-{i}" for i in range(len(definition["accounts"]))]
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["actor_wallet"], keys[13])
        self.assertEqual(event["mint"], keys[1])

    def test_decodes_pumpswap_v2_sell_account_roles(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "sell_v2")
        keys = [f"amm-{i}" for i in range(len(definition["accounts"]))]
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["relation"], "sold")
        self.assertEqual(event["actor_wallet"], keys[1])
        self.assertEqual(event["mint"], keys[3])

    def test_inner_instruction_order_is_interleaved_with_outer(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        from collector.decoder import _instructions
        tx = {"result": {"transaction": {"message": {"instructions": [ix, ix]}},
                         "meta": {"innerInstructions": [{"index": 0, "instructions": [ix]}]}}}
        self.assertEqual([i for i, _ in _instructions(tx)], [0, 1, 2])

    def test_failed_transaction_never_becomes_trade(self):
        tx = {"result": {"transaction": {"message": {"accountKeys": [], "instructions": []}},
                         "meta": {"err": {"InstructionError": [0, "Custom"]}}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])

    def test_unknown_program_or_discriminator_is_ignored(self):
        tx = {"result": {"transaction": {"message": {"accountKeys": ["wallet"], "instructions": [
            {"programId": "unknown", "accounts": [0], "data": "111111111111"}
        ]}}, "meta": {"err": None}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])

    def test_incomplete_instruction_account_list_is_ignored(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        ix = {"programId": program, "accounts": ["only-one"],
              "data": b58encode(bytes([102, 6, 61, 18, 1, 218, 235, 234]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": ["only-one"], "instructions": [ix]}},
                         "meta": {"err": None}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])


if __name__ == "__main__":
    unittest.main()
