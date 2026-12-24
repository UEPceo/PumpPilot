from __future__ import annotations

import unittest
from types import SimpleNamespace

from collector.pumpfun_curve_quotes import CurveState, quote_curve_net_round_trip
from collector.pumpfun_net_quote import FeeScheduleEvidence, PumpFeeRates, TokenProgram


class PumpCurveNetQuoteTests(unittest.TestCase):
    def setUp(self):
        self.state = CurveState(
            mint="mint", address="curve", slot=100,
            virtual_token_reserves=1_000_000_000,
            virtual_quote_reserves=10_000_000_000,
            real_token_reserves=900_000_000,
            real_quote_reserves=9_000_000_000,
            token_total_supply=1_000_000_000,
            complete=False, creator="creator", quote_mint=None,
        )

    def test_fee_aware_curve_quote_reduces_output_and_sell_proceeds(self):
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=0, token_program=TokenProgram.LEGACY,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=99, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(100, 50, 20)
        payload = quote_curve_net_round_trip(
            self.state, 100_000_000, (schedule, rates, {}),
        )
        self.assertGreater(payload["buy_fees_lamports"]["protocol"], 0)
        self.assertLess(payload["buy_tokens_gross_raw"], self.state.virtual_token_reserves)
        self.assertEqual(payload["tokens_received_raw"], payload["buy_tokens_gross_raw"])
        self.assertEqual(payload["tokens_delivered_to_curve_raw"], payload["tokens_received_raw"])
        self.assertFalse(payload["chain_costs"]["complete"])
        self.assertFalse(payload["chain_costs"]["execution_costs_complete"])
        self.assertIsNone(payload["chain_costs"]["all_in_net_pnl_lamports"])
        self.assertFalse(payload["execution_ready"])

    def test_all_in_curve_pnl_includes_base_priority_and_explicit_non_jito_costs(self):
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=0, token_program=TokenProgram.LEGACY,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=99, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(100, 50, 20)
        payload = quote_curve_net_round_trip(
            self.state, 100_000_000, (schedule, rates, {}),
            buy_network_fee_lamports=5_000, sell_network_fee_lamports=5_000,
            buy_priority_fee_lamports=2_000, sell_priority_fee_lamports=2_000,
            buy_jito_tip_lamports=0, sell_jito_tip_lamports=0,
            buy_ata_rent_reserve_lamports=2_100_000,
            sell_ata_rent_reserve_lamports=0,
            priority_fee_provenance={"source": "dual_rpc_p90", "common_samples": 10},
        )
        chain = payload["chain_costs"]
        self.assertTrue(chain["execution_costs_complete"])
        self.assertEqual(chain["buy_priority_fee_lamports"], 2_000)
        self.assertEqual(chain["sell_jito_tip_lamports"], 0)
        self.assertEqual(
            chain["all_in_net_pnl_lamports"],
            payload["trading_net_pnl_lamports"] - 14_000,
        )
        # This test supplies explicit rent evidence. Production quote
        # observations must not infer a fixed rent amount or assume an ATA
        # already exists merely because the round-trip model reuses it.
        self.assertTrue(chain["cash_requirements_complete"])
        self.assertTrue(chain["rent_reserve_complete"])
        self.assertEqual(chain["buy_ata_rent_reserve_lamports"], 2_100_000)
        self.assertEqual(chain["sell_ata_rent_reserve_lamports"], 0)
        self.assertEqual(
            chain["cash_required_total_lamports"],
            100_000_000 + 14_000 + 2_100_000,
        )
        self.assertIsNone(chain["buy_ata_rent_deposit_lamports"])
        self.assertIsNone(chain["rent_recoverable_if_closed_lamports"])
        self.assertFalse(chain["rent_actual_deposit_known"])
        self.assertFalse(chain["complete"])
        self.assertFalse(payload["execution_ready"])

    def test_unknown_ata_rent_is_not_assumed_and_blocks_cash_completeness(self):
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=0, token_program=TokenProgram.LEGACY,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=99, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(100, 50, 20)
        payload = quote_curve_net_round_trip(
            self.state, 100_000_000, (schedule, rates, {}),
            buy_network_fee_lamports=5_000, sell_network_fee_lamports=5_000,
            buy_priority_fee_lamports=2_000, sell_priority_fee_lamports=2_000,
            buy_jito_tip_lamports=0, sell_jito_tip_lamports=0,
            priority_fee_provenance={"source": "dual_rpc_p90", "common_samples": 10},
        )
        chain = payload["chain_costs"]
        self.assertTrue(chain["execution_costs_complete"])
        self.assertFalse(chain["rent_reserve_complete"])
        self.assertFalse(chain["cash_requirements_complete"])
        self.assertIsNone(chain["buy_ata_rent_deposit_lamports"])
        self.assertIsNone(chain["sell_ata_rent_deposit_lamports"])
        self.assertIsNone(chain["rent_recoverable_if_closed_lamports"])
        self.assertFalse(payload["execution_ready"])

    def test_unobserved_network_and_tip_costs_are_never_assumed(self):
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=0, token_program=TokenProgram.LEGACY,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=99, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(100, 50, 20)
        payload = quote_curve_net_round_trip(
            self.state, 100_000_000, (schedule, rates, {}),
            buy_priority_fee_lamports=2_000, sell_priority_fee_lamports=2_000,
        )
        chain = payload["chain_costs"]
        self.assertIsNone(chain["buy_network_fee_lamports"])
        self.assertIsNone(chain["sell_network_fee_lamports"])
        self.assertIsNone(chain["buy_jito_tip_lamports"])
        self.assertIsNone(chain["sell_jito_tip_lamports"])
        self.assertFalse(chain["execution_costs_complete"])
        self.assertIsNone(chain["all_in_net_pnl_lamports"])
        self.assertEqual(chain["network_fee_assumption"], "not_observed_transaction_not_built")

    def test_block0_tax_only_applies_in_creation_slot(self):
        from dataclasses import replace
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=100, creator_fee_bps=50, lp_fee_bps=20,
            block0_fee_bps=250, token_program=TokenProgram.LEGACY,
            token_transfer_fee_complete=True, fee_epoch=None,
            source_slot=100, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(100, 50, 20)
        created = replace(self.state, created_at_slot=100, tax_exempt_creator="creator")
        same_slot = quote_curve_net_round_trip(created, 100_000_000, (schedule, rates, {}))
        self.assertGreater(same_slot["buy_fees_lamports"]["block0"], 0)
        creator_quote = quote_curve_net_round_trip(
            created, 100_000_000, (schedule, rates, {}), trader_pubkey="creator",
        )
        self.assertEqual(creator_quote["buy_fees_lamports"]["block0"], 0)
        later = replace(created, slot=101)
        next_slot = quote_curve_net_round_trip(later, 100_000_000, (schedule, rates, {}))
        self.assertEqual(next_slot["buy_fees_lamports"]["block0"], 0)

    def test_token2022_fee_applies_at_both_transfers(self):
        schedule = FeeScheduleEvidence(
            protocol_fee_bps=50, creator_fee_bps=25, lp_fee_bps=20,
            block0_fee_bps=0, token_program=TokenProgram.TOKEN_2022,
            token_transfer_fee_complete=True, fee_epoch=20,
            source_slot=99, observed_slot=100, max_slot_age=2,
        )
        rates = PumpFeeRates(50, 25, 20)
        provenance = {"token_transfer_fee_config": {
            "older": {"epoch": 0, "maximum_fee": 100000, "basis_points": 100},
            "newer": {"epoch": 15, "maximum_fee": 100000, "basis_points": 200},
        }}
        payload = quote_curve_net_round_trip(
            self.state, 100_000_000, (schedule, rates, provenance),
        )
        self.assertGreater(payload["buy_transfer_fee_tokens_raw"], 0)
        self.assertGreater(payload["sell_transfer_fee_tokens_raw"], 0)
        self.assertLess(payload["tokens_delivered_to_curve_raw"], payload["tokens_received_raw"])


if __name__ == "__main__":
    unittest.main()
