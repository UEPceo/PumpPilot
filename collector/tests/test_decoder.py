import json
import unittest
from pathlib import Path

from decoder import b58decode, decode_transaction, load_registry


class DecoderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.registry = load_registry(Path(__file__).parents[1] / "idl")

    def test_base58_leading_zeroes(self):
        self.assertEqual(b58decode("1112"), b"\\x00\\x00\\x01")

    def test_decodes_legacy_pump_buy_using_idl_account_names(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        # Pump buy discriminator 102,6,61,18,1,218,235,234 => base58 below.
        from decoder import b58decode as _decode
        def b58encode(raw):
            alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
            zeros = len(raw) - len(raw.lstrip(b"\\x00"))
            number = int.from_bytes(raw, "big")
            out = ""
            while number:
                number, rem = divmod(number, 58)
                out = alphabet[rem] + out
            return "1" * zeros + (out or ("" if zeros else "1"))
        discriminator = bytes([102, 6, 61, 18, 1, 218, 235, 234])
        account_names = next(v["accounts"] for v in self.registry.values()
                             if v["program_id"] == program and v["name"] == "buy")
        keys = [f"key-{i}" for i in range(len(account_names))]
        ix = {"programId": program, "accounts": keys, "data": b58encode(discriminator)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}, "slot": 100}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["relation"], "bought")
        self.assertEqual(events[0]["actor_wallet"], keys[6])
        self.assertEqual(events[0]["mint"], keys[2])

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
        def b58encode(raw):
            alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
            number = int.from_bytes(raw, "big")
            out = ""
            while number:
                number, rem = divmod(number, 58)
                out = alphabet[rem] + out
            return out
        ix = {"programId": program, "accounts": ["only-one"],
              "data": b58encode(bytes([102, 6, 61, 18, 1, 218, 235, 234]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": ["only-one"], "instructions": [ix]}},
                         "meta": {"err": None}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])


if __name__ == "__main__":
    unittest.main()
