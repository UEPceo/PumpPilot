from __future__ import annotations

import unittest
from types import SimpleNamespace

from collector.pump_account_decoders import (
    PUMP_PROGRAM_ID, PUMP_FEES_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
    PumpGlobalFees, PumpFeeConfig, DecodedFees, DecodedFeeTier,
    Token2022TransferFeeConfig, TransferFee,
)
from collector.pump_fee_evidence import DualRpcFeeEvidence
from collector.pump_fee_quote_integration import (
    PumpFeeIntegrationError, build_bonding_curve_fee_schedule_for_state,
    token_2022_transfer_fee_raw, calculate_pump_net_round_trip,
)
from collector.pumpfun_net_quote import TokenProgram, RoundTripAmounts

SPL_TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def ev(kind, owner, decoded, slot=100, digest="a" * 64):
    return DualRpcFeeEvidence(kind, "address-" + kind, slot, slot, slot, digest, decoded)


class PumpFeeQuoteIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.global_ev = ev("pump_global", PUMP_PROGRAM_ID,
                            PumpGlobalFees(100, 50, 25, True, 1))
        self.config_ev = ev("pump_fee_config", PUMP_FEES_PROGRAM_ID,
                            PumpFeeConfig(1, "admin", DecodedFees(100, 50, 25),
                                (DecodedFeeTier(0, DecodedFees(100, 50, 25)),),
                                (), DecodedFees(100, 50, 25)))
        self.mint_ev = ev("spl_token_mint", SPL_TOKEN,
                          {"supply_raw": 1_000_000, "decimals": 6, "initialized": True})
        self.curve = SimpleNamespace(token_total_supply=1_000_000,
            virtual_quote_reserves=1_000, virtual_token_reserves=1_000, slot=101)

    def test_legacy_spl_schedule_is_complete_zero_transfer_tax(self):
        schedule, rates, provenance = build_bonding_curve_fee_schedule_for_state(
            curve_state=self.curve, global_evidence=self.global_ev,
            fee_config_evidence=self.config_ev, mint_owner=SPL_TOKEN,
            token_2022_evidence=self.mint_ev,
        )
        self.assertEqual(schedule.token_program, TokenProgram.LEGACY)
        self.assertTrue(schedule.token_transfer_fee_complete)
        self.assertEqual(rates.protocol_fee_bps, 50)
        self.assertEqual(schedule.block0_fee_bps, 25)
        self.assertEqual(provenance["source_slots"]["conservative"], 100)

    def test_token_2022_requires_epoch_and_verified_account(self):
        token_config = Token2022TransferFeeConfig(
            TransferFee(0, 100, 100), TransferFee(10, 200, 200)
        )
        token_ev = ev("token_2022_mint", TOKEN_2022_PROGRAM_ID, token_config, 101, "b" * 64)
        with self.assertRaisesRegex(PumpFeeIntegrationError, "epoch_required"):
            build_bonding_curve_fee_schedule_for_state(
                curve_state=self.curve, global_evidence=self.global_ev,
                fee_config_evidence=self.config_ev, mint_owner=TOKEN_2022_PROGRAM_ID,
                token_2022_evidence=token_ev,
            )
        schedule, _, _ = build_bonding_curve_fee_schedule_for_state(
            curve_state=self.curve, global_evidence=self.global_ev,
            fee_config_evidence=self.config_ev, mint_owner=TOKEN_2022_PROGRAM_ID,
            token_2022_evidence=token_ev, epoch=10,
        )
        self.assertEqual(schedule.fee_epoch, 10)
        self.assertEqual(token_2022_transfer_fee_raw(token_ev, amount_raw=1000, epoch=10), 20)

    def test_token2022_without_transfer_fee_extension_is_zero_tax(self):
        token_ev = ev("token_2022_mint", TOKEN_2022_PROGRAM_ID, None, 101, "c" * 64)
        schedule, _, provenance = build_bonding_curve_fee_schedule_for_state(
            curve_state=self.curve, global_evidence=self.global_ev,
            fee_config_evidence=self.config_ev, mint_owner=TOKEN_2022_PROGRAM_ID,
            token_2022_evidence=token_ev, epoch=10,
        )
        self.assertTrue(schedule.token_transfer_fee_complete)
        self.assertIsNone(provenance["token_transfer_fee_config"])
        self.assertEqual(token_2022_transfer_fee_raw(token_ev, amount_raw=1000, epoch=10), 0)
        with self.assertRaisesRegex(PumpFeeIntegrationError, "transfer_amount_invalid"):
            token_2022_transfer_fee_raw(token_ev, amount_raw=-1, epoch=10)

    def test_verified_schedule_flows_into_shared_net_cost_calculator(self):
        amounts = RoundTripAmounts(
            buy_input_lamports=1_000_000_000,
            gross_buy_tokens_raw=10_000,
            buy_transfer_fee_tokens_raw=0,
            gross_sell_output_lamports=1_050_000_000,
            sell_transfer_fee_tokens_raw=0,
            sell_token_input_raw=10_000,
            buy_protocol_fee_lamports=1_000_000,
            buy_creator_fee_lamports=500_000,
            buy_lp_fee_lamports=250_000,
            buy_block0_fee_lamports=0,
            sell_protocol_fee_lamports=1_000_000,
            sell_creator_fee_lamports=500_000,
            sell_lp_fee_lamports=250_000,
            sell_block0_fee_lamports=0,
            buy_network_fee_lamports=5_000,
            sell_network_fee_lamports=5_000,
        )
        result, rates, provenance = calculate_pump_net_round_trip(
            curve_state=self.curve, global_evidence=self.global_ev,
            fee_config_evidence=self.config_ev, mint_owner=SPL_TOKEN,
            token_2022_evidence=self.mint_ev, amounts=amounts,
        )
        self.assertGreater(result.net_pnl_lamports, 0)
        self.assertEqual(result.received_tokens_raw, 10_000)
        self.assertEqual(rates.protocol_fee_bps, 50)
        self.assertEqual(provenance["venue"], "pump_bonding_curve")

    def test_unknown_token_program_fails_closed(self):
        with self.assertRaisesRegex(PumpFeeIntegrationError, "token_program_unknown"):
            build_bonding_curve_fee_schedule_for_state(
                curve_state=self.curve, global_evidence=self.global_ev,
                fee_config_evidence=self.config_ev, mint_owner="unknown",
            )

    def test_stale_fee_accounts_fail_closed(self):
        old = ev("pump_fee_config", PUMP_FEES_PROGRAM_ID,
                 self.config_ev.decoded, slot=90)
        with self.assertRaisesRegex(PumpFeeIntegrationError, "stale"):
            build_bonding_curve_fee_schedule_for_state(
                curve_state=self.curve, global_evidence=self.global_ev,
                fee_config_evidence=old, mint_owner=SPL_TOKEN,
                token_2022_evidence=self.mint_ev,
            )

    def test_empty_tier_schedule_fails_closed(self):
        empty = ev("pump_fee_config", PUMP_FEES_PROGRAM_ID,
                   PumpFeeConfig(1, "admin", DecodedFees(0, 0, 0), (), (), DecodedFees(0,0,0)))
        with self.assertRaises(PumpFeeIntegrationError):
            build_bonding_curve_fee_schedule_for_state(
                curve_state=self.curve, global_evidence=self.global_ev,
                fee_config_evidence=empty, mint_owner=SPL_TOKEN,
            )


if __name__ == "__main__":
    unittest.main()
