"""Batch 51 E2E (lab): a Token-2022 PumpSwap candidate travels the whole
localnet chain — mint policy, manifest, quote arithmetic, net-of-withheld
delta accounting and stateful provenance — with and without a transfer fee.

This mirrors the batch-50 final-leg chain test: every gate is the real
production function, exercised with synthetic validator states, because
a live validator round trip requires a real queued intent (production).
"""
import unittest

from solders.pubkey import Pubkey

from collector.local_pump_roundtrip import _stateful_roundtrip_provenance
from collector.local_validator_paper import (
    _counterparty_withheld,
    validate_simulated_token_deltas,
)
from collector.localnet_pump_fixture import _load_manifest
from collector.pump_account_decoders import calculate_transfer_fee
from collector.pump_instruction_builder import (
    BUYBACK_FEE_RECIPIENT_WALLETS,
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    WSOL_MINT,
)
from collector.token2022_localnet_policy import evaluate_mint_localnet_policy
from collector.tests.test_token2022_localnet_policy import fee_config_payload, token2022_mint
import tempfile, json
from pathlib import Path


def _account(program, mint, owner, amount, withheld=0, decimals=6):
    info = {"mint": mint, "owner": owner,
            "tokenAmount": {"amount": str(amount), "decimals": decimals}}
    if program == str(TOKEN_2022_PROGRAM_ID):
        info["extensions"] = [
            {"extension": "immutableOwner", "state": {}},
            {"extension": "transferFeeAmount", "state": {"withheldAmount": str(withheld)}},
        ]
    return {"owner": program, "data": {"parsed": {"info": info}}}


class Batch51Token2022LocalnetE2ETests(unittest.TestCase):
    def _manifest(self, base_program):
        pool, mint = Pubkey.new_unique(), Pubkey.new_unique()
        payload = {
            "venue": "pumpswap",
            "buyback_fee_recipient_wallet": str(BUYBACK_FEE_RECIPIENT_WALLETS[0]),
            "accounts": {
                "pool": str(pool), "base_mint": str(mint),
                "quote_mint": str(WSOL_MINT),
                "base_token_program": base_program,
                "quote_token_program": str(TOKEN_PROGRAM_ID),
            },
        }
        handle = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False)
        with handle:
            json.dump(payload, handle)
        self.addCleanup(Path(handle.name).unlink, missing_ok=True)
        return Path(handle.name), str(pool), str(mint)

    def _run_chain(self, *, with_fee: bool):
        mint_bytes = token2022_mint(
            [(1, fee_config_payload(older_bps=100, older_max=10**12,
                                     newer_bps=100, newer_max=10**12))]
            if with_fee else [])
        policy = evaluate_mint_localnet_policy(str(TOKEN_2022_PROGRAM_ID), mint_bytes)
        self.assertTrue(policy.supported, policy.reason)
        schedule = policy.fee_for_epoch(0)  # local fork epoch
        if with_fee:
            self.assertIsNotNone(schedule)
        else:
            self.assertIsNone(schedule)

        _path, pool, mint = self._manifest(str(TOKEN_2022_PROGRAM_ID))
        venue, accounts, _clones = _load_manifest(_path)
        self.assertEqual(venue, "pumpswap")
        self.assertEqual(accounts["base_token_program"], str(TOKEN_2022_PROGRAM_ID))

        payer = str(Pubkey.new_unique())
        gross = 10_000_000
        fee_buy = calculate_transfer_fee(gross, schedule) if schedule else 0
        net = gross - fee_buy
        user_before = _account(str(TOKEN_2022_PROGRAM_ID), mint, payer, 0, 0)
        # Real Token-2022 state (batch-54 live measurement): the parsed
        # amount excludes the withheld fee — a gross credit of `gross`
        # lands as amount `net` plus withheld `fee_buy`, disjoint.
        user_after_buy = _account(str(TOKEN_2022_PROGRAM_ID), mint, payer, net, fee_buy)
        quote_before = _account(str(TOKEN_PROGRAM_ID), str(WSOL_MINT), payer, 5_000_000, 0, 9)
        quote_after_buy = _account(str(TOKEN_PROGRAM_ID), str(WSOL_MINT), payer, 4_900_000, 0, 9)
        buy = validate_simulated_token_deltas(
            before={"context": {"slot": 10}, "value": [user_before, quote_before]},
            simulated={"context": {"slot": 11}, "value": [user_after_buy, quote_after_buy]},
            mint=mint, quote_mint=str(WSOL_MINT), owner=payer, leg="buy",
            expected_input_raw=100_000, minimum_output_raw=net)
        self.assertEqual(buy["output_amount_raw"], net)
        self.assertEqual(buy["transfer_fee_raw"], fee_buy)

        fee_sell = calculate_transfer_fee(net, schedule) if schedule else 0
        vault_before = _account(str(TOKEN_2022_PROGRAM_ID), mint, pool, 50_000_000, 0)
        vault_after = _account(str(TOKEN_2022_PROGRAM_ID), mint, pool,
                               50_000_000 + net - fee_sell, fee_sell)
        _owner_b, withheld_before = _counterparty_withheld(vault_before, mint=mint)
        _owner_a, withheld_after = _counterparty_withheld(vault_after, mint=mint)
        self.assertEqual(withheld_after - withheld_before, fee_sell)

        user_after_sell = _account(
            str(TOKEN_2022_PROGRAM_ID), mint, payer, 0, fee_buy)
        quote_after_sell = _account(
            str(TOKEN_PROGRAM_ID), str(WSOL_MINT), payer, 4_980_000, 0, 9)
        sell = validate_simulated_token_deltas(
            before={"context": {"slot": 11}, "value": [user_after_buy, quote_after_buy]},
            simulated={"context": {"slot": 12}, "value": [user_after_sell, quote_after_sell]},
            mint=mint, quote_mint=str(WSOL_MINT), owner=payer, leg="sell",
            expected_input_raw=net, minimum_output_raw=80_000)
        self.assertEqual(sell["input_amount_raw"], buy["output_amount_raw"])

        def leg(name, row, index):
            return {
                "origin": "local_validator_confirmed_execution", "cluster": "localnet",
                "genesis_hash": "genesis", "state_account_count": 4,
                "state_account_addresses_sha256": "9" * 64, "payer": payer,
                "pre_state_digest": ("a" if name == "buy" else "b") * 64,
                "post_state_digest": ("b" if name == "buy" else "c") * 64,
                "output_amount_raw": row["output_amount_raw"],
                "input_amount_raw": row["input_amount_raw"],
                "slot": 20 + index, "simulation_slot": 19 + index,
                "transaction_signature": f"{name}-sig",
                "transaction_digest": ("d" if name == "buy" else "e") * 64,
                "network_fees_lamports": 5_000,
            }
        provenance = _stateful_roundtrip_provenance(
            round_trip_id="batch51-token2022-e2e", venue="pumpswap",
            mint=mint, quote_mint=str(WSOL_MINT),
            token_account="user-ata", quote_account="quote-ata",
            buy=leg("buy", buy, 0), sell=leg("sell", sell, 1))
        self.assertTrue(provenance["state_continuity_verified"])

    def test_token2022_with_transfer_fee_full_chain(self):
        self._run_chain(with_fee=True)

    def test_token2022_without_transfer_fee_full_chain(self):
        self._run_chain(with_fee=False)


if __name__ == "__main__":
    unittest.main()
