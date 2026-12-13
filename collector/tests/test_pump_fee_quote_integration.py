from __future__ import annotations

import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from collector.pump_account_decoders import (
    PUMP_PROGRAM_ID, PUMP_FEES_PROGRAM_ID, TOKEN_2022_PROGRAM_ID,
    PumpGlobalFees, PumpFeeConfig, DecodedFees, DecodedFeeTier,
    Token2022TransferFeeConfig, TransferFee,
)
from collector.pump_fee_evidence import DualRpcFeeEvidence, RpcAccountEvidence
from collector.pump_fee_quote_integration import (
    PumpFeeIntegrationError, build_bonding_curve_fee_schedule_for_state, fetch_bonding_curve_fee_schedule,
    token_2022_transfer_fee_raw, calculate_pump_net_round_trip,
)
from collector.pumpfun_net_quote import TokenProgram, RoundTripAmounts

SPL_TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def ev(kind, owner, decoded, slot=100, digest="a" * 64):
    return DualRpcFeeEvidence(kind, "address-" + kind, slot, slot, slot, digest, decoded)


class PumpFeeQuoteIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.global_ev = ev("pump_global", PUMP_PROGRAM_ID,
                            PumpGlobalFees(100, 50, 25, True, 1))
        self.config_ev = ev("pump_fee_config", PUMP_FEES_PROGRAM_ID,
                            PumpFeeConfig(1, "admin", DecodedFees(100, 50, 25),
                                (DecodedFeeTier(0, DecodedFees(100, 50, 25)),),
                                (), DecodedFees(100, 50, 25)))
        self.mint_ev = ev("spl_token_mint", SPL_TOKEN,
                          {"supply_raw": 1_000_000, "decimals": 6, "initialized": True})
        self.curve = SimpleNamespace(mint="mint", token_total_supply=1_000_000,
            virtual_quote_reserves=1_000, virtual_token_reserves=1_000, slot=101)

    async def test_fetch_schedule_batches_fee_and_spl_mint_accounts_without_epoch_call(self):
        addresses = {"global": "global", "fee_config": "fee-config", "mint": "mint"}
        mint_raw = bytearray(82)
        mint_raw[36:44] = (1_000_000).to_bytes(8, "little")
        mint_raw[44] = 6
        mint_raw[45] = 1
        pairs = {
            "global": (
                RpcAccountEvidence("global", PUMP_PROGRAM_ID, b"global", 101),
                RpcAccountEvidence("global", PUMP_PROGRAM_ID, b"global", 102),
            ),
            "fee-config": (
                RpcAccountEvidence("fee-config", PUMP_FEES_PROGRAM_ID, b"fee", 101),
                RpcAccountEvidence("fee-config", PUMP_FEES_PROGRAM_ID, b"fee", 102),
            ),
            "mint": (
                RpcAccountEvidence("mint", SPL_TOKEN, bytes(mint_raw), 101),
                RpcAccountEvidence("mint", SPL_TOKEN, bytes(mint_raw), 102),
            ),
        }
        with patch.dict(os.environ, {
            "SOLANA_PROVIDER_A_HTTP": "https://a.example",
            "SOLANA_PROVIDER_B_HTTP": "https://b.example",
        }), patch("collector.pump_fee_quote_integration.derive_pump_fee_account_addresses",
                  return_value=addresses), \
             patch("collector.pump_fee_quote_integration.fetch_dual_rpc_account_batch",
                   new=AsyncMock(return_value=pairs)) as batch, \
             patch("collector.pump_fee_quote_integration.decode_pump_global_fees",
                   return_value=self.global_ev.decoded), \
             patch("collector.pump_fee_quote_integration.decode_pump_fee_config",
                   return_value=self.config_ev.decoded), \
             patch("collector.pump_fee_quote_integration.fetch_dual_rpc_epoch",
                   new=AsyncMock(side_effect=AssertionError("legacy SPL mint must not request epoch"))):
            schedule, rates, provenance = await fetch_bonding_curve_fee_schedule(
                object(), curve_state=self.curve,
            )
        batch.assert_awaited_once()
        self.assertEqual(batch.await_args.kwargs["addresses"], ["global", "fee-config", "mint"])
        self.assertEqual(batch.await_args.kwargs["min_context_slot"], self.curve.slot)
        self.assertEqual(batch.await_args.kwargs["max_slot_gap"], 32)
        self.assertTrue(schedule.token_transfer_fee_complete)
        self.assertEqual(rates.protocol_fee_bps, 50)
        self.assertEqual(provenance["source_slots"]["conservative"], 101)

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
            buy_priority_fee_lamports=0,
            sell_priority_fee_lamports=0,
            buy_rent_lamports=0,
            sell_rent_lamports=0,
            buy_jito_tip_lamports=0,
            sell_jito_tip_lamports=0,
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

    def test_fee_evidence_accepts_provider_slot_spread_within_32_slot_quorum(self):
        def paired(value, kind):
            return DualRpcFeeEvidence(
                kind, "address-" + kind, 100, 116, 100,
                "d" * 64, value,
            )
        global_ev = paired(self.global_ev.decoded, "pump_global")
        config_ev = paired(self.config_ev.decoded, "pump_fee_config")
        mint_ev = paired(self.mint_ev.decoded, "spl_token_mint")
        curve = SimpleNamespace(
            mint="mint", token_total_supply=1_000_000,
            virtual_quote_reserves=1_000, virtual_token_reserves=1_000, slot=116,
        )
        schedule, _, _ = build_bonding_curve_fee_schedule_for_state(
            curve_state=curve, global_evidence=global_ev,
            fee_config_evidence=config_ev, mint_owner=SPL_TOKEN,
            token_2022_evidence=mint_ev,
        )
        self.assertEqual(schedule.source_slot, 100)
        self.assertEqual(schedule.observed_slot, 116)
        self.assertEqual(schedule.max_slot_age, 32)

    def test_stale_fee_accounts_fail_closed(self):
        old = ev("pump_fee_config", PUMP_FEES_PROGRAM_ID,
                 self.config_ev.decoded, slot=60)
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
