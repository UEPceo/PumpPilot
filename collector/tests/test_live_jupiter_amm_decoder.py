import json
import unittest
from pathlib import Path

from solders.pubkey import Pubkey

from collector.live_jupiter_amm_decoder import (
    AmmInstructionDecodeError, FEE_PROGRAM_ID, PUMP_PROGRAM_ID, PUMPSWAP_PROGRAM_ID,
    SYSTEM_PROGRAM_ID, TOKEN_PROGRAM_ID, validate_jupiter_amm_cpi_semantics,
)

TAKER = str(Pubkey.new_unique())
WSOL = "So11111111111111111111111111111111111111112"


class JupiterAmmSemanticDecoderTests(unittest.TestCase):
    def setUp(self):
        idl = json.loads(
            (Path(__file__).parents[1] / "idl" / "pump_amm.instructions.json").read_text()
        )
        self.definition = next(
            item for item in idl["instructions"]
            if item["name"] == "buy_exact_quote_in_v2"
        )
        self.program = PUMPSWAP_PROGRAM_ID
        self.pool = str(Pubkey.new_unique())
        self.base_mint = str(Pubkey.new_unique())
        self.quote_mint = WSOL
        ata_program = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
        def ata(owner, mint):
            address, _ = Pubkey.find_program_address(
                [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(TOKEN_PROGRAM_ID)),
                 bytes(Pubkey.from_string(mint))], ata_program,
            )
            return str(address)
        self.pool_base_vault = ata(self.pool, self.base_mint)
        self.pool_quote_vault = ata(self.pool, self.quote_mint)
        self.user_base_account = ata(TAKER, self.base_mint)
        self.user_quote_account = ata(TAKER, self.quote_mint)
        event_authority, _ = Pubkey.find_program_address(
            [b"__event_authority"], Pubkey.from_string(self.program),
        )
        self.account_map = {
            "pool": self.pool,
            "user": TAKER,
            "global_config": str(Pubkey.find_program_address(
                [b"global_config"], Pubkey.from_string(self.program),
            )[0]),
            "base_mint": self.base_mint,
            "quote_mint": self.quote_mint,
            "user_base_token_account": self.user_base_account,
            "user_quote_token_account": self.user_quote_account,
            "pool_base_token_account": self.pool_base_vault,
            "pool_quote_token_account": self.pool_quote_vault,
            "base_token_program": TOKEN_PROGRAM_ID,
            "quote_token_program": TOKEN_PROGRAM_ID,
            "system_program": SYSTEM_PROGRAM_ID,
            "user_volume_accumulator": str(Pubkey.new_unique()),
            "fee_config": str(Pubkey.find_program_address(
                [b"fee_config", bytes(Pubkey.from_string(self.program))],
                Pubkey.from_string(FEE_PROGRAM_ID),
            )[0]),
            "buyback_fee_recipient": str(Pubkey.new_unique()),
            "event_authority": str(event_authority),
            "program": self.program,
        }
        self.snapshots = {
            self.pool: self._snapshot({"owner": self.program, "executable": False}),
            self.account_map["global_config"]: self._snapshot({"owner": self.program, "executable": False}),
            self.account_map["fee_config"]: self._snapshot({"owner": FEE_PROGRAM_ID, "executable": False}),
            self.base_mint: self._snapshot({"owner": TOKEN_PROGRAM_ID, "executable": False}),
            self.quote_mint: self._snapshot({"owner": TOKEN_PROGRAM_ID, "executable": False}),
            self.pool_base_vault: self._snapshot({
                "owner": TOKEN_PROGRAM_ID, "executable": False,
                "token_mint": self.base_mint, "token_owner": self.pool,
            }),
            self.pool_quote_vault: self._snapshot({
                "owner": TOKEN_PROGRAM_ID, "executable": False,
                "token_mint": self.quote_mint, "token_owner": self.pool,
            }),
            self.user_base_account: self._snapshot({
                "owner": TOKEN_PROGRAM_ID, "executable": False,
                "token_mint": self.base_mint, "token_owner": TAKER,
            }),
            self.user_quote_account: self._snapshot({
                "owner": TOKEN_PROGRAM_ID, "executable": False,
                "token_mint": self.quote_mint, "token_owner": TAKER,
            }),
        }
        discriminator = bytes(self.definition["discriminator"])
        self.instruction = {
            "outer_instruction_index": 0,
            "program_id": self.program,
            "account_addresses": [self.account_map[name] for name in self.definition["accounts"]],
            "data_hex": (discriminator + (10).to_bytes(8, "little") + (1).to_bytes(8, "little")).hex(),
        }
        self.route_hop = {
            "amm_key": self.pool, "input_mint": self.quote_mint,
            "output_mint": self.base_mint,
        }

    @staticmethod
    def _snapshot(state):
        return {"pre": dict(state), "post": dict(state)}

    def _validate(self, **overrides):
        args = {
            "inner_instruction_evidence": [self.instruction],
            "route_hops": [self.route_hop],
            "taker": TAKER,
            "account_snapshots": {"accounts": [
                {"address": address, **states}
                for address, states in self.snapshots.items()
            ]},
        }
        args.update(overrides)
        return validate_jupiter_amm_cpi_semantics(**args)

    def test_decodes_pumpswap_buy_against_pinned_idl_and_account_roles(self):
        evidence = self._validate()
        self.assertEqual(len(evidence), 1)
        self.assertEqual(evidence[0]["pool"], self.pool)
        self.assertEqual(evidence[0]["instruction_name"], "buy_exact_quote_in_v2")
        self.assertEqual(evidence[0]["base_mint"], self.base_mint)
        self.assertEqual(evidence[0]["quote_mint"], self.quote_mint)
        self.assertIn("e244b35", evidence[0]["account_layout"])

    def test_decodes_pump_curve_sell_v2_with_exact_pda_and_token_roles(self):
        idl = json.loads(
            (Path(__file__).parents[1] / "idl" / "pump.instructions.json").read_text()
        )
        definition = next(
            item for item in idl["instructions"] if item["name"] == "sell_v2"
        )
        program = idl["address"]
        base = str(Pubkey.new_unique())
        curve = str(Pubkey.find_program_address(
            [b"bonding-curve", bytes(Pubkey.from_string(base))],
            Pubkey.from_string(program),
        )[0])
        quote = WSOL
        ata_program = Pubkey.from_string("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")
        def ata(owner, mint):
            address, _ = Pubkey.find_program_address(
                [bytes(Pubkey.from_string(owner)), bytes(Pubkey.from_string(TOKEN_PROGRAM_ID)),
                 bytes(Pubkey.from_string(mint))], ata_program,
            )
            return str(address)
        event, _ = Pubkey.find_program_address([b"__event_authority"], Pubkey.from_string(program))
        fee_recipient = str(Pubkey.new_unique())
        buyback_recipient = str(Pubkey.new_unique())
        creator_vault = str(Pubkey.new_unique())
        accounts = {
            "global": str(Pubkey.find_program_address([b"global"], Pubkey.from_string(program))[0]),
            "base_mint": base, "quote_mint": quote,
            "base_token_program": TOKEN_PROGRAM_ID, "quote_token_program": TOKEN_PROGRAM_ID,
            "associated_token_program": str(ata_program), "fee_recipient": fee_recipient,
            "associated_quote_fee_recipient": ata(fee_recipient, quote),
            "buyback_fee_recipient": buyback_recipient,
            "associated_quote_buyback_fee_recipient": ata(buyback_recipient, quote),
            "bonding_curve": curve, "associated_base_bonding_curve": ata(curve, base),
            "associated_quote_bonding_curve": ata(curve, quote), "user": TAKER,
            "associated_base_user": ata(TAKER, base), "associated_quote_user": ata(TAKER, quote),
            "creator_vault": creator_vault, "associated_creator_vault": ata(creator_vault, quote),
            "sharing_config": str(Pubkey.new_unique()),
            "user_volume_accumulator": str(Pubkey.new_unique()),
            "associated_user_volume_accumulator": str(Pubkey.new_unique()),
            "fee_config": str(Pubkey.find_program_address(
                [b"fee_config", bytes(Pubkey.from_string(program))],
                Pubkey.from_string(FEE_PROGRAM_ID),
            )[0]),
            "fee_program": FEE_PROGRAM_ID,
            "system_program": SYSTEM_PROGRAM_ID, "event_authority": str(event),
            "program": program,
        }
        snapshots = {}
        def state(owner, **extra):
            return {"pre": {"owner": owner, "executable": False, **extra},
                    "post": {"owner": owner, "executable": False, **extra}}
        snapshots[curve] = state(program)
        snapshots[accounts["global"]] = state(program)
        snapshots[accounts["fee_config"]] = state(FEE_PROGRAM_ID)
        snapshots[base] = state(TOKEN_PROGRAM_ID)
        snapshots[quote] = state(TOKEN_PROGRAM_ID)
        for field, mint, owner in (
            ("associated_base_bonding_curve", base, curve),
            ("associated_quote_bonding_curve", quote, curve),
            ("associated_base_user", base, TAKER),
            ("associated_quote_user", quote, TAKER),
            ("associated_quote_fee_recipient", quote, fee_recipient),
            ("associated_quote_buyback_fee_recipient", quote, buyback_recipient),
            ("associated_creator_vault", quote, creator_vault),
        ):
            address = accounts[field]
            snapshots[address] = state(
                TOKEN_PROGRAM_ID, token_mint=mint, token_owner=owner,
            )
        instruction = {
            "program_id": program, "account_addresses": [accounts[name] for name in definition["accounts"]],
            "data_hex": (bytes(definition["discriminator"]) + (100).to_bytes(8, "little")
                         + (1).to_bytes(8, "little")).hex(),
        }
        evidence = validate_jupiter_amm_cpi_semantics(
            inner_instruction_evidence=[instruction],
            route_hops=[{"amm_key": curve, "input_mint": base, "output_mint": quote}],
            taker=TAKER,
            account_snapshots={"accounts": [
                {"address": address, **value} for address, value in snapshots.items()
            ]},
        )
        self.assertEqual(evidence[0]["pool"], curve)
        self.assertEqual(evidence[0]["instruction_name"], "sell_v2")
        self.assertEqual(evidence[0]["pool_role"], "bonding_curve")

    def test_rejects_swap_argument_trailing_bytes(self):
        bad = {**self.instruction, "data_hex": self.instruction["data_hex"] + "00"}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_cpi_instruction_args_trailing_bytes"):
            self._validate(inner_instruction_evidence=[bad])

    def test_rejects_wrong_pool_vault_authority(self):
        bad = dict(self.snapshots[self.pool_base_vault])
        bad["pre"] = {**bad["pre"], "token_owner": str(Pubkey.new_unique())}
        self.snapshots[self.pool_base_vault] = bad
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_pool_base_vault_token_identity_mismatch"):
            self._validate()

    def test_rejects_wrong_user_authority(self):
        bad = dict(self.snapshots[self.user_quote_account])
        bad["post"] = {**bad["post"], "token_owner": str(Pubkey.new_unique())}
        self.snapshots[self.user_quote_account] = bad
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_user_quote_account_token_identity_mismatch"):
            self._validate()

    def test_rejects_noncanonical_user_ata_even_when_token_authority_matches(self):
        bad_address = str(Pubkey.new_unique())
        bad_state = dict(self.snapshots[self.user_base_account])
        self.snapshots[bad_address] = bad_state
        self.instruction = {
            **self.instruction,
            "account_addresses": [
                bad_address if address == self.user_base_account else address
                for address in self.instruction["account_addresses"]
            ],
        }
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_user_base_account_ata_derivation_mismatch"):
            self._validate()

    def test_rejects_wrong_event_authority_pda(self):
        bad = list(self.instruction["account_addresses"])
        event_index = self.definition["accounts"].index("event_authority")
        bad[event_index] = str(Pubkey.new_unique())
        self.instruction = {**self.instruction, "account_addresses": bad}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_event_authority_pda_mismatch"):
            self._validate()

    def test_rejects_mint_pair_not_matching_route_hop(self):
        bad_hop = {**self.route_hop, "input_mint": str(Pubkey.new_unique())}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_cpi_route_hop_mint_pair_mismatch"):
            self._validate(route_hops=[bad_hop])

    def test_rejects_unknown_discriminator_for_route_pool(self):
        bad = {**self.instruction, "data_hex": (b"\xff" * 8).hex()}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_cpi_discriminator_not_in_pinned_idl"):
            self._validate(inner_instruction_evidence=[bad])

    def test_rejects_account_count_not_matching_idl(self):
        bad = {**self.instruction, "account_addresses": self.instruction["account_addresses"][:-1]}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_cpi_account_count_does_not_match_idl"):
            self._validate(inner_instruction_evidence=[bad])

    def test_rejects_unpinned_amm_owner_even_when_it_references_pool(self):
        bad = {**self.instruction, "program_id": str(Pubkey.new_unique())}
        with self.assertRaisesRegex(AmmInstructionDecodeError, "amm_program_has_no_pinned_semantic_decoder"):
            self._validate(inner_instruction_evidence=[bad])


if __name__ == "__main__":
    unittest.main()
