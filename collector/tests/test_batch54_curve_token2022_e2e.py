"""Batch 54 E2E (lab): a Token-2022 Pump bonding-curve candidate travels
the localnet chain — mint policy on real-shaped bytes, auto-manifest
account binding, fixture derivation, instruction build + signer guard,
and lamport-mode delta accounting — for the measured benign production
profile (inert metadata extensions, zero-fee TransferFeeConfig).

Every gate is the real production function, exercised with synthetic
validator states, mirroring the batch-51 PumpSwap chain test. The live
validator sample over real production mints is recorded in the batch 54
record; a charging transfer fee was additionally validated by a
fabricated-mint synthetic round trip against the real token program
(fee measured and reconciled on both legs), so the manifest admits it.
"""
import json
import tempfile
import unittest
from pathlib import Path

from solders.pubkey import Pubkey

from collector.devnet_pump_signer_guard import validate_pump_devnet_transaction
from collector.local_validator_paper import validate_simulated_lamport_quote_deltas
from collector.localnet_pump_fixture import _load_manifest
from collector.pump_instruction_builder import (
    ASSOCIATED_TOKEN_PROGRAM_ID,
    BUYBACK_FEE_RECIPIENT_WALLETS,
    PUMP_PROGRAM_ID,
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    WSOL_MINT,
    build_unsigned_swap_transaction,
)
from collector.token2022_localnet_policy import evaluate_mint_localnet_policy
from collector.tests.test_token2022_localnet_policy import (
    fee_config_payload,
    token2022_mint,
)

ZERO32 = bytes(32)


def _ata(owner, mint, program):
    return str(Pubkey.find_program_address(
        [bytes(owner), bytes(program), bytes(mint)],
        ASSOCIATED_TOKEN_PROGRAM_ID,
    )[0])


def _token_account(program, mint, owner, amount, withheld=0):
    info = {"mint": mint, "owner": owner,
            "tokenAmount": {"amount": str(amount), "decimals": 6}}
    if program == str(TOKEN_2022_PROGRAM_ID):
        info["extensions"] = [
            {"extension": "immutableOwner", "state": {}},
            {"extension": "transferFeeAmount", "state": {"withheldAmount": str(withheld)}},
        ]
    return {"owner": program, "data": {"parsed": {"info": info}}}


def _system_account(lamports):
    return {"owner": "11111111111111111111111111111111", "lamports": lamports,
            "data": {"parsed": {"info": {}}}}


# One representative synthetic per allowlist class of the batch-51
# policy, as (extension_type, payload, expected_supported).
EXTENSION_CLASSES = (
    (3, bytes(32), True),                       # MintCloseAuthority (inert)
    (18, bytes(32) + bytes(32), True),          # MetadataPointer (inert)
    (19, bytes(32), True),                      # TokenMetadata (inert)
    (20, bytes(32) + bytes(32), True),          # GroupPointer (inert)
    (21, bytes(48), True),                      # TokenGroup (inert)
    (22, bytes(32) + bytes(32), True),          # GroupMemberPointer (inert)
    (23, bytes(32) + bytes(32), True),          # TokenGroupMember (inert)
    (1, fee_config_payload(), True),            # TransferFeeConfig, zero fee
    (6, bytes([1]), True),                      # DefaultAccountState Initialized
    (6, bytes([2]), False),                     # DefaultAccountState Frozen
    (12, ZERO32, True),                         # PermanentDelegate unset
    (12, bytes([7]) * 32, False),               # PermanentDelegate set
    (14, ZERO32 + ZERO32, True),                # TransferHook unset
    (14, ZERO32 + bytes([9]) * 32, False),      # TransferHook set
    (9, b"", False),                            # NonTransferable
    (10, bytes(32) + bytes(8) + bytes(2), False),  # InterestBearingConfig
    (4, bytes(32) + bytes(1), False),           # ConfidentialTransferMint
    (16, bytes(32) + bytes(32), False),         # ConfidentialTransferFeeConfig
    (99, bytes(4), False),                      # unknown type
)


class Batch54CurveToken2022PolicyClassesTests(unittest.TestCase):
    def test_each_extension_class_judged_by_shared_policy(self):
        for extension_type, payload, expected in EXTENSION_CLASSES:
            raw = token2022_mint([(extension_type, payload)])
            policy = evaluate_mint_localnet_policy(str(TOKEN_2022_PROGRAM_ID), raw)
            self.assertEqual(policy.supported, expected, (extension_type, policy.reason))


class Batch54CurveToken2022ChainTests(unittest.TestCase):
    def _manifest(self, mint):
        payload = {
            "venue": "pump",
            "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
            "accounts": {
                "base_mint": mint,
                "quote_mint": str(WSOL_MINT),
                "base_token_program": str(TOKEN_2022_PROGRAM_ID),
                "quote_token_program": str(TOKEN_PROGRAM_ID),
            },
        }
        handle = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
        with handle:
            json.dump(payload, handle)
        self.addCleanup(Path(handle.name).unlink, missing_ok=True)
        return Path(handle.name)

    def test_benign_token2022_curve_full_chain(self):
        mint_key = Pubkey.new_unique()
        mint = str(mint_key)
        # The measured production profile: metadata extensions present,
        # TransferFeeConfig present but charging 0 bps.
        mint_bytes = token2022_mint([
            (1, fee_config_payload()),
            (18, bytes(32) + bytes(32)),
            (19, bytes(32)),
        ])
        policy = evaluate_mint_localnet_policy(str(TOKEN_2022_PROGRAM_ID), mint_bytes)
        self.assertTrue(policy.supported, policy.reason)
        self.assertIsNotNone(policy.transfer_fee_config)
        schedule = policy.fee_for_epoch(0)
        self.assertEqual(schedule.basis_points, 0)

        venue, accounts, _clones = _load_manifest(self._manifest(mint))
        self.assertEqual(venue, "pump")
        curve = accounts["bonding_curve"]
        self.assertEqual(
            accounts["associated_base_bonding_curve"],
            _ata(Pubkey.from_string(curve), mint_key, TOKEN_2022_PROGRAM_ID))
        self.assertEqual(accounts["base_token_program"], str(TOKEN_2022_PROGRAM_ID))

        payer_key = Pubkey.new_unique()
        payer = str(payer_key)
        bound = dict(accounts)
        bound["user"] = payer
        bound["associated_base_user"] = _ata(payer_key, mint_key, TOKEN_2022_PROGRAM_ID)
        bound["associated_quote_user"] = _ata(payer_key, Pubkey.from_string(str(WSOL_MINT)),
                                              TOKEN_PROGRAM_ID)
        bound["user_volume_accumulator"] = str(Pubkey.find_program_address(
            [b"user_volume_accumulator", bytes(payer_key)], PUMP_PROGRAM_ID)[0])

        blockhash = "11111111111111111111111111111111"
        buy_tx = build_unsigned_swap_transaction(
            venue="pump", leg="buy", accounts=bound,
            amount_raw=2_000_000_000, limit_amount_raw=30_000_000,
            recent_blockhash=blockhash)
        validate_pump_devnet_transaction(
            buy_tx, expected_wallet=payer, expected_mint=mint,
            expected_quote_mint=str(WSOL_MINT), expected_curve_or_pool=curve,
            expected_amount=2_000_000_000, expected_limit_amount=30_000_000,
            venue="pump", leg="buy",
            expected_base_token_program=str(TOKEN_2022_PROGRAM_ID),
            expected_quote_token_program=str(TOKEN_PROGRAM_ID))
        sell_tx = build_unsigned_swap_transaction(
            venue="pump", leg="sell", accounts=bound,
            amount_raw=2_000_000_000, limit_amount_raw=25_000_000,
            recent_blockhash=blockhash)
        validate_pump_devnet_transaction(
            sell_tx, expected_wallet=payer, expected_mint=mint,
            expected_quote_mint=str(WSOL_MINT), expected_curve_or_pool=curve,
            expected_amount=2_000_000_000, expected_limit_amount=25_000_000,
            venue="pump", leg="sell",
            expected_base_token_program=str(TOKEN_2022_PROGRAM_ID),
            expected_quote_token_program=str(TOKEN_PROGRAM_ID))

        # Lamport-mode delta accounting (curve quote mode): the payer
        # pays lamports directly; the token leg is measured net of
        # withheld (zero for the benign profile).
        network_fee = 5_000
        user_before = _token_account(str(TOKEN_2022_PROGRAM_ID), mint, payer, 0, 0)
        user_after_buy = _token_account(
            str(TOKEN_2022_PROGRAM_ID), mint, payer, 2_000_000_000, 0)
        buy = validate_simulated_lamport_quote_deltas(
            before={"context": {"slot": 10},
                    "value": [user_before, _system_account(100_000_000)]},
            simulated={"context": {"slot": 11},
                       "value": [user_after_buy, _system_account(100_000_000 - 29_000_000 - network_fee)]},
            mint=mint, owner=payer, leg="buy",
            expected_input_raw=30_000_000, minimum_output_raw=1_900_000_000,
            network_fee_lamports=network_fee)
        self.assertEqual(buy["output_amount_raw"], 2_000_000_000)
        self.assertEqual(buy["transfer_fee_raw"], 0)

        user_after_sell = _token_account(str(TOKEN_2022_PROGRAM_ID), mint, payer, 0, 0)
        sell = validate_simulated_lamport_quote_deltas(
            before={"context": {"slot": 11},
                    "value": [user_after_buy, _system_account(71_000_000 - network_fee)]},
            simulated={"context": {"slot": 12},
                       "value": [user_after_sell, _system_account(71_000_000 - network_fee + 27_000_000 - network_fee)]},
            mint=mint, owner=payer, leg="sell",
            expected_input_raw=buy["output_amount_raw"],
            minimum_output_raw=25_000_000,
            network_fee_lamports=network_fee)
        self.assertEqual(sell["input_amount_raw"], buy["output_amount_raw"])
        self.assertEqual(sell["transfer_fee_raw"], 0)


class Batch54SetupConfirmationTests(unittest.TestCase):
    def test_setup_confirmation_waits_for_real_finalization_latency(self):
        # Measured on the local test-validator (Agave 4.4.2): an airdrop
        # finalizes after ~21 s, beyond the old 40 x 0.25 s window, so
        # fixture setup always timed out. _confirm must keep polling
        # well past 40 attempts.
        import asyncio
        from unittest.mock import patch
        from collector import local_pump_roundtrip

        calls = {"count": 0}

        async def fake_rpc(session, url, method, params):
            calls["count"] += 1
            state = "finalized" if calls["count"] > 100 else "confirmed"
            return {"value": [{"confirmationStatus": state, "err": None}]}

        async def no_sleep(_seconds):
            return None

        with patch.object(local_pump_roundtrip, "_rpc", side_effect=fake_rpc), \
                patch("asyncio.sleep", side_effect=no_sleep):
            asyncio.run(local_pump_roundtrip._confirm(None, "http://validator", "sig"))
        self.assertGreater(calls["count"], 100)


class Batch54SimulationFeeTests(unittest.TestCase):
    def test_simulation_fee_reads_agave_top_level_fee(self):
        from collector.local_validator_paper import LocalValidatorError, _simulation_fee
        # Measured Agave 4.4.2 simulateTransaction shape: fee is a
        # top-level sibling of accounts/err, with no meta object.
        self.assertEqual(_simulation_fee({"fee": 5000, "accounts": [], "err": None}), 5000)
        self.assertEqual(_simulation_fee({"meta": {"fee": 7000}}), 7000)
        for bad in ({}, {"fee": None}, {"fee": True}, {"fee": -1}, {"fee": "5000"}):
            with self.assertRaises(LocalValidatorError):
                _simulation_fee(bad)


if __name__ == "__main__":
    unittest.main()
