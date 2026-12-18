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
        self.assertEqual(events[0]["outer_instruction_index"], 0)
        self.assertIsNone(events[0]["inner_instruction_index"])
        self.assertEqual(events[0]["instruction_data_hex"], bytes(definition["discriminator"]).hex())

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

    def test_pumpswap_create_pool_uses_coin_creator_argument(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create_pool")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        keys[2] = "pool-creator"
        keys[3] = "TokenMintpump"
        keys[4] = "So11111111111111111111111111111111111111112"
        coin_creator_bytes = bytes(range(1, 33))
        args = (
            (7).to_bytes(2, "little")
            + (1000).to_bytes(8, "little")
            + (2000).to_bytes(8, "little")
            + coin_creator_bytes
            + b"\x00"
        )
        instruction_data = bytes(definition["discriminator"]) + args
        ix = {"programId": program, "accounts": keys, "data": b58encode(instruction_data)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}, "slot": 123}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["instruction_name"], "create_pool")
        self.assertEqual(events[0]["relation"], "created")
        self.assertEqual(events[0]["actor_wallet"], "pool-creator")
        self.assertEqual(events[0]["mint"], "TokenMintpump")
        self.assertEqual(events[0]["quote_mint"], keys[4])
        self.assertEqual(events[0]["account_map"]["coin_creator_argument"], b58encode(coin_creator_bytes))

    def test_pumpswap_create_pool_rejects_truncated_coin_creator(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create_pool")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        keys[3] = "TokenMintpump"
        keys[4] = "So11111111111111111111111111111111111111112"
        truncated = (
            bytes(definition["discriminator"]) + (1).to_bytes(2, "little")
            + bytes(8) + bytes(8) + bytes(31) + b"\x00"
        )
        ix = {"programId": program, "accounts": keys, "data": b58encode(truncated)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])

    def test_create_v2_uses_creator_argument_and_decodes_current_instruction(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create_v2")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        creator_bytes = bytes(range(1, 33))
        args = b"".join(len(value).to_bytes(4, "little") + value
                        for value in (b"Example V2", b"EX2", b"https://metadata.invalid/v2"))
        trailing = b"\x00" + b"\x00" + (0).to_bytes(8, "little") + b"\x00"
        instruction_data = bytes(definition["discriminator"]) + args + creator_bytes + trailing
        ix = {"programId": program, "accounts": keys, "data": b58encode(instruction_data)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["instruction_name"], "create_v2")
        self.assertEqual(events[0]["relation"], "created")
        self.assertEqual(events[0]["mint"], keys[0])
        self.assertEqual(events[0]["actor_wallet"], b58encode(creator_bytes))
        self.assertNotEqual(events[0]["actor_wallet"], keys[5])

    def test_create_v2_accepts_eof_tolerant_optional_tail(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create_v2")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        creator_bytes = bytes(range(1, 33))
        args = b"".join(len(value).to_bytes(4, "little") + value
                        for value in (b"Example", b"EX", b"https://metadata.invalid"))
        instruction_data = bytes(definition["discriminator"]) + args + creator_bytes + b"\x00"
        ix = {"programId": program, "accounts": keys, "data": b58encode(instruction_data)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        self.assertEqual(decode_transaction(tx, self.registry)[0]["actor_wallet"],
                         b58encode(creator_bytes))

    def test_create_v2_rejects_truncated_optional_fields(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "create_v2")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        creator_bytes = bytes(range(1, 33))
        args = b"".join(len(value).to_bytes(4, "little") + value
                        for value in (b"Example", b"EX", b"https://metadata.invalid"))
        instruction_data = bytes(definition["discriminator"]) + args + creator_bytes + b"\x00\x00\x01"
        ix = {"programId": program, "accounts": keys, "data": b58encode(instruction_data)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None, "innerInstructions": []}}}
        self.assertEqual(decode_transaction(tx, self.registry), [])

    def test_decodes_pump_v2_account_roles(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy_v2")
        keys = [f"pump-{i}" for i in range(len(definition["accounts"]))]
        keys[1] = "BaseTokenMint11111111111111111111111111111"
        keys[2] = "So11111111111111111111111111111111111111112"
        keys[13] = "UserWallet111111111111111111111111111111"
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["actor_wallet"], keys[13])
        self.assertEqual(event["mint"], keys[1])
        self.assertEqual(event["quote_mint"], keys[2])

    def test_decodes_pumpswap_v2_sell_account_roles(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "sell_v2")
        keys = [f"amm-{i}" for i in range(len(definition["accounts"]))]
        keys[1] = "UserWallet111111111111111111111111111111"
        keys[3] = "So11111111111111111111111111111111111111112"
        keys[4] = "TradeTokenMint1111111111111111111111111111"
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["relation"], "bought")
        self.assertEqual(event["actor_wallet"], keys[1])
        self.assertEqual(event["mint"], keys[4])
        self.assertEqual(event["quote_mint"], keys[3])

    def test_decodes_pumpswap_v2_buy_as_sell_when_launch_token_is_quote_side(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy_v2")
        keys = [f"amm-{i}" for i in range(len(definition["accounts"]))]
        keys[1] = "UserWallet111111111111111111111111111111"
        keys[3] = "So11111111111111111111111111111111111111112"
        keys[4] = "TradeTokenMint1111111111111111111111111111"
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"]))}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["instruction_name"], "buy_v2")
        self.assertEqual(event["relation"], "sold")
        self.assertEqual(event["mint"], keys[4])
        self.assertEqual(event["quote_mint"], keys[3])

    def test_instruction_provenance_preserves_outer_inner_and_stack_context(self):
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy")
        keys = [f"key-{i}" for i in range(len(definition["accounts"]))]
        ix = {"programId": program, "accounts": keys,
              "data": b58encode(bytes(definition["discriminator"])), "stackHeight": 1}
        inner = {"programId": program, "accounts": keys,
                 "data": b58encode(bytes(definition["discriminator"])), "stackHeight": 2}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix, ix]}},
                         "meta": {"err": None, "innerInstructions": [
                             {"index": 0, "instructions": [inner]}
                         ]}}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual([e["event_index"] for e in events], [0, 1, 2])
        self.assertEqual(
            [(e["outer_instruction_index"], e["inner_instruction_index"], e["stack_height"])
             for e in events],
            [(0, None, 1), (0, 0, 2), (1, None, 1)],
        )
        self.assertTrue(all(e["instruction_data_hex"] for e in events))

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


    def test_malformed_exact_quote_in_instruction_skips_only_that_instruction(self):
        # A buy_exact_quote_in_v2 with truncated data raises inside the
        # helper; decode_transaction must skip that instruction instead of
        # aborting the whole transaction decode.
        from collector.decoder import _exact_quote_in_argument
        amm = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        exact = next(v for v in self.registry.values()
                     if v["program_id"] == amm and v["name"] == "buy_exact_quote_in_v2")
        with self.assertRaises(ValueError):
            _exact_quote_in_argument(bytes(exact["discriminator"]), exact)
        amm_keys = [f"amm-{i}" for i in range(len(exact["accounts"]))]
        amm_keys[1] = "UserWallet111111111111111111111111111111"
        amm_keys[3] = "TradeTokenMint1111111111111111111111111111"
        amm_keys[4] = "So11111111111111111111111111111111111111112"
        bad_ix = {"programId": amm, "accounts": amm_keys,
                  "data": b58encode(bytes(exact["discriminator"]))}
        program = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
        buy = next(v for v in self.registry.values()
                   if v["program_id"] == program and v["name"] == "buy")
        buy_keys = [f"key-{i}" for i in range(len(buy["accounts"]))]
        good_ix = {"programId": program, "accounts": buy_keys,
                   "data": b58encode(bytes(buy["discriminator"]))}
        tx = {"result": {"transaction": {"message": {
            "accountKeys": amm_keys + buy_keys,
            "instructions": [bad_ix, good_ix]}},
            "meta": {"err": None, "innerInstructions": []}, "slot": 100}}
        events = decode_transaction(tx, self.registry)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["instruction_name"], "buy")
        self.assertEqual(events[0]["relation"], "bought")

    def test_exact_quote_in_argument_reads_only_exact_quote_in_instruction(self):
        from collector.decoder import _exact_quote_in_argument
        definition = {
            "name": "buy_exact_quote_in_v2",
            "args": [{"name": "spendable_quote_in", "type": "u64"},
                     {"name": "min_base_amount_out", "type": "u64"}],
        }
        amount = 125_000_000
        raw = bytes([0] * 8) + amount.to_bytes(8, "little") + (500).to_bytes(8, "little")
        self.assertEqual(_exact_quote_in_argument(raw, definition), amount)
        max_cost = {
            "name": "buy_v2",
            "args": [{"name": "amount", "type": "u64"},
                     {"name": "max_sol_cost", "type": "u64"}],
        }
        self.assertIsNone(_exact_quote_in_argument(raw, max_cost))


    def test_pumpswap_exact_quote_in_is_only_quote_notional_for_base_side_token(self):
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program and v["name"] == "buy_exact_quote_in_v2")
        amount = 125_000_000
        raw = (bytes(definition["discriminator"]) + amount.to_bytes(8, "little")
               + (500).to_bytes(8, "little"))
        keys = [f"amm-{i}" for i in range(len(definition["accounts"]))]
        keys[1] = "UserWallet111111111111111111111111111111"
        keys[3] = "TradeTokenMint1111111111111111111111111111"
        keys[4] = "So11111111111111111111111111111111111111112"
        ix = {"programId": program, "accounts": keys, "data": b58encode(raw)}
        tx = {"result": {"transaction": {"message": {"accountKeys": keys, "instructions": [ix]}},
                         "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["relation"], "bought")
        self.assertEqual(event["instruction_quote_amount_raw"], str(amount))
        self.assertEqual(event["instruction_quote_decimals"], 9)
        self.assertEqual(event["instruction_quote_source"], "pumpswap_idl_buy_exact_quote_in_v2")

        # If the launch token is the pool quote mint, the same argument is
        # token input for a wallet-facing sell, not quote notional.
        keys[3] = "So11111111111111111111111111111111111111112"
        keys[4] = "TradeTokenMint1111111111111111111111111111"
        ix = {"programId": program, "accounts": keys, "data": b58encode(raw)}
        tx["result"]["transaction"]["message"]["instructions"] = [ix]
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["relation"], "sold")
        self.assertIsNone(event["instruction_quote_amount_raw"])
        self.assertIsNone(event["instruction_quote_source"])

    def test_pumpswap_buy_exact_quote_in_non_v2_decodes_as_bought(self):
        # Audit v2 root cause: buy_exact_quote_in (no _v2) was absent
        # from the pinned IDL, so hot-mint buys were skipped and
        # unique_buyers_5m stayed 0 while dual_flow>0.
        program = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
        definition = next(v for v in self.registry.values()
                          if v["program_id"] == program
                          and v["name"] == "buy_exact_quote_in")
        amount = 12_589_891
        raw = (bytes(definition["discriminator"])
               + amount.to_bytes(8, "little")
               + (690_494_840).to_bytes(8, "little"))
        # On-chain txs carry trailing accounts beyond the pinned prefix.
        keys = [f"amm-{i}" for i in range(len(definition["accounts"]) + 3)]
        keys[1] = "UserWallet111111111111111111111111111111"
        keys[3] = "TradeTokenMint1111111111111111111111111111"
        keys[4] = "So11111111111111111111111111111111111111112"
        ix = {"programId": program, "accounts": keys, "data": b58encode(raw)}
        tx = {"result": {"transaction": {"message": {
            "accountKeys": keys, "instructions": [ix]}},
            "meta": {"err": None}}}
        event = decode_transaction(tx, self.registry)[0]
        self.assertEqual(event["instruction_name"], "buy_exact_quote_in")
        self.assertEqual(event["relation"], "bought")
        self.assertEqual(event["actor_wallet"], keys[1])
        self.assertEqual(event["instruction_quote_amount_raw"], str(amount))
        self.assertEqual(event["instruction_quote_source"],
                         "pumpswap_idl_buy_exact_quote_in")

    def test_pumpswap_reverse_mint_order_is_normalized_and_ambiguous_pools_are_ignored(self):
        from collector.decoder import _resolve_trade_and_quote_mints
        token = "TradeTokenMint1111111111111111111111111111"
        wsol = "So11111111111111111111111111111111111111112"
        self.assertEqual(
            _resolve_trade_and_quote_mints({"base_mint": wsol, "quote_mint": token}, "buy"),
            (token, wsol),
        )
        self.assertEqual(
            _resolve_trade_and_quote_mints({"base_mint": token, "quote_mint": wsol}, "buy"),
            (token, wsol),
        )
        self.assertEqual(
            _resolve_trade_and_quote_mints({"base_mint": "unknown-a", "quote_mint": "unknown-b"}, "buy"),
            (None, None),
        )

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
