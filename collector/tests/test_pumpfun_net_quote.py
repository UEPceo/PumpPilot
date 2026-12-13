import unittest

from collector.pumpfun_net_quote import (
    FeeScheduleEvidence, FeeTier, NetQuoteError, PumpFeeRates,
    RoundTripAmounts, TokenProgram, bonding_curve_fee_rates,
    bonding_curve_market_cap_lamports, calculate_net_round_trip,
    pump_swap_fee_rates, pump_swap_pool_market_cap_quote_raw,
    select_dynamic_fee_tier,
)


def fee_evidence(*, token_program=TokenProgram.LEGACY, complete=True, epoch=None, source=100, observed=101):
    return FeeScheduleEvidence(100, 50, 0, 0, token_program, complete, epoch, source, observed)


def amounts(**overrides):
    values = dict(
        buy_input_lamports=100_000_000, gross_buy_tokens_raw=1_000_000,
        buy_transfer_fee_tokens_raw=10_000, gross_sell_output_lamports=120_000_000,
        sell_transfer_fee_tokens_raw=9_900, sell_token_input_raw=990_000,
        buy_protocol_fee_lamports=1_000_000, buy_creator_fee_lamports=500_000,
        buy_lp_fee_lamports=0, buy_block0_fee_lamports=0,
        sell_protocol_fee_lamports=1_200_000, sell_creator_fee_lamports=600_000,
        sell_lp_fee_lamports=0, sell_block0_fee_lamports=0,
        buy_network_fee_lamports=5_000, sell_network_fee_lamports=5_000,
        buy_priority_fee_lamports=10_000, sell_priority_fee_lamports=10_000,
        buy_rent_lamports=2_039_280, sell_rent_lamports=0,
        buy_jito_tip_lamports=0, sell_jito_tip_lamports=0,
    )
    values.update(overrides)
    return RoundTripAmounts(**values)


class PumpNetQuoteTests(unittest.TestCase):
    def test_net_round_trip_accounts_for_each_cost_separately(self):
        result = calculate_net_round_trip(fee_evidence(), amounts())
        self.assertEqual(result.received_tokens_raw, 990_000)
        self.assertEqual(result.sellable_tokens_raw, 980_100)
        self.assertEqual(result.total_entry_cost_lamports, 101_515_000)
        self.assertEqual(result.total_cash_requirement_lamports, 103_569_280)
        self.assertEqual(result.buy_rent_locked_lamports, 2_039_280)
        self.assertEqual(result.sell_rent_locked_lamports, 0)
        self.assertEqual(result.total_rent_locked_lamports, 2_039_280)
        self.assertEqual(result.net_exit_proceeds_lamports, 118_185_000)
        self.assertEqual(result.net_pnl_lamports, 16_670_000)
        self.assertEqual(result.net_return_bps, 1609)

    def test_rent_on_both_legs_changes_cash_requirement_not_realized_pnl(self):
        result = calculate_net_round_trip(
            fee_evidence(),
            amounts(buy_rent_lamports=1_000, sell_rent_lamports=2_000),
        )
        self.assertEqual(result.buy_rent_locked_lamports, 1_000)
        self.assertEqual(result.sell_rent_locked_lamports, 2_000)
        self.assertEqual(result.total_rent_locked_lamports, 3_000)
        self.assertEqual(result.total_cash_requirement_lamports, 101_533_000)
        self.assertEqual(result.net_pnl_lamports, 16_670_000)
        self.assertEqual(result.net_return_bps, 1641)

    def test_priority_rent_and_jito_costs_must_be_explicit_not_defaulted_to_zero(self):
        for field in (
            "buy_priority_fee_lamports", "sell_priority_fee_lamports",
            "buy_rent_lamports", "sell_rent_lamports",
            "buy_jito_tip_lamports", "sell_jito_tip_lamports",
        ):
            with self.subTest(field=field):
                with self.assertRaisesRegex(NetQuoteError, field + "_missing"):
                    calculate_net_round_trip(fee_evidence(), amounts(**{field: None}))

    def test_unknown_or_incomplete_fee_schedule_fails_closed(self):
        for evidence in (
            FeeScheduleEvidence(None, 50, 0, 0, TokenProgram.LEGACY, True, None, 100, 100),
            FeeScheduleEvidence(100, 50, None, 0, TokenProgram.LEGACY, True, None, 100, 100),
        ):
            with self.assertRaisesRegex(NetQuoteError, "fee_schedule_incomplete"):
                calculate_net_round_trip(evidence, amounts())

    def test_token_2022_requires_epoch_bound_transfer_fee_evidence(self):
        with self.assertRaisesRegex(NetQuoteError, "token_2022_transfer_fee_incomplete"):
            calculate_net_round_trip(
                fee_evidence(token_program=TokenProgram.TOKEN_2022, complete=False),
                amounts(),
            )
        result = calculate_net_round_trip(
            fee_evidence(token_program=TokenProgram.TOKEN_2022, complete=True, epoch=42),
            amounts(),
        )
        self.assertEqual(result.received_tokens_raw, 990_000)

    def test_stale_fee_schedule_is_rejected(self):
        with self.assertRaisesRegex(NetQuoteError, "fee_evidence_stale"):
            calculate_net_round_trip(fee_evidence(source=90, observed=100), amounts())

    def test_fee_evidence_types_and_explicit_completeness_are_strict(self):
        bad = (
            (FeeScheduleEvidence(100, 50, 0, 0, TokenProgram.LEGACY, "yes", None, 100, 100), "token_transfer_fee_incomplete"),
            (FeeScheduleEvidence(100, 50, 0, 0, TokenProgram.LEGACY, True, None, True, 100), "fee_evidence_slot_invalid"),
            (FeeScheduleEvidence(100, 50, 0, 0, TokenProgram.LEGACY, True, None, 100, 100, 1.5), "fee_evidence_slot_invalid"),
        )
        for evidence, reason in bad:
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(NetQuoteError, reason):
                    calculate_net_round_trip(evidence, amounts())
        with self.assertRaisesRegex(NetQuoteError, "max_fee_bps_invalid"):
            calculate_net_round_trip(fee_evidence(), amounts(), max_fee_bps=True)

    def test_sell_must_use_exact_net_buy_amount(self):
        with self.assertRaisesRegex(NetQuoteError, "sell_input_must_equal_net_buy_output"):
            calculate_net_round_trip(fee_evidence(), amounts(sell_token_input_raw=1_000_000))

    def test_transfer_fee_cannot_consume_entire_buy_or_sell_amount(self):
        with self.assertRaisesRegex(NetQuoteError, "buy_transfer_fee_exceeds_output"):
            calculate_net_round_trip(fee_evidence(), amounts(buy_transfer_fee_tokens_raw=1_000_000))
        with self.assertRaisesRegex(NetQuoteError, "sell_transfer_fee_exceeds_input"):
            calculate_net_round_trip(fee_evidence(), amounts(sell_transfer_fee_tokens_raw=990_000))

    def test_invalid_fee_values_and_negative_costs_are_rejected(self):
        bad = FeeScheduleEvidence(10_001, 50, 0, 0, TokenProgram.LEGACY, True, None, 100, 100)
        with self.assertRaisesRegex(NetQuoteError, "protocol_fee_bps_invalid"):
            calculate_net_round_trip(bad, amounts())
        with self.assertRaisesRegex(NetQuoteError, "sell_network_fee_lamports_invalid"):
            calculate_net_round_trip(fee_evidence(), amounts(sell_network_fee_lamports=-1))

    def test_price_impact_is_not_added_as_a_fee(self):
        result = calculate_net_round_trip(fee_evidence(), amounts())
        self.assertEqual(result.net_exit_proceeds_lamports, 118_185_000)

    def test_dynamic_fee_tier_selection_uses_decoded_thresholds(self):
        tiers = (
            FeeTier(0, 95, 30, 0),
            FeeTier(420_000_000_000, 5, 95, 20),
            FeeTier(1_470_000_000_000, 5, 90, 20),
        )
        self.assertEqual(select_dynamic_fee_tier(tiers, 419_999_999_999), tiers[0])
        self.assertEqual(select_dynamic_fee_tier(tiers, 420_000_000_000), tiers[1])
        self.assertEqual(select_dynamic_fee_tier(tiers, 2_000_000_000_000), tiers[2])

    def test_dynamic_fee_tier_rejects_bad_or_missing_account_schedule(self):
        with self.assertRaisesRegex(NetQuoteError, "fee_tier_input_invalid"):
            select_dynamic_fee_tier((), 100)
        self.assertEqual(select_dynamic_fee_tier((FeeTier(1, 1, 1, 1),), 0), FeeTier(1, 1, 1, 1))
        with self.assertRaisesRegex(NetQuoteError, "fee_tiers_not_strictly_increasing"):
            select_dynamic_fee_tier((FeeTier(0, 1, 1, 1), FeeTier(0, 2, 2, 2)), 100)
        with self.assertRaisesRegex(NetQuoteError, "fee_tier_rate_invalid"):
            select_dynamic_fee_tier((FeeTier(0, 10_001, 0, 0),), 100)

    def test_pump_market_cap_formulas_use_integer_raw_units(self):
        self.assertEqual(
            bonding_curve_market_cap_lamports(1_000_000_000, 20_000_000_000, 500_000_000),
            40_000_000_000,
        )
        self.assertEqual(
            pump_swap_pool_market_cap_quote_raw(1_000_000_000, 30_000_000, 750_000_000),
            40_000_000,
        )
        with self.assertRaisesRegex(NetQuoteError, "curve_virtual_token_reserves_zero"):
            bonding_curve_market_cap_lamports(1, 1, 0)
        with self.assertRaisesRegex(NetQuoteError, "pool_base_reserves_zero"):
            pump_swap_pool_market_cap_quote_raw(1, 1, 0)

    def test_bonding_curve_fee_rates_require_dynamic_config(self):
        tiers = (FeeTier(0, 95, 30, 0), FeeTier(100, 5, 95, 20))
        self.assertEqual(bonding_curve_fee_rates(100, 50, tiers, 100), PumpFeeRates(5, 95, 20))
        with self.assertRaisesRegex(NetQuoteError, "pump_fee_config_tiers_missing"):
            bonding_curve_fee_rates(100, 50, None, 100)

    def test_pumpswap_canonical_uses_tiers_and_noncanonical_uses_flat_schedule(self):
        tiers = (FeeTier(0, 5, 30, 20), FeeTier(100, 5, 95, 20))
        flat = PumpFeeRates(50, 10, 200)
        self.assertEqual(pump_swap_fee_rates(5, 30, 20, tiers, flat, True, 100), PumpFeeRates(5, 95, 20))
        self.assertEqual(pump_swap_fee_rates(5, 30, 20, tiers, flat, False, 100), flat)
        with self.assertRaisesRegex(NetQuoteError, "noncanonical_pool_flat_fees_missing"):
            pump_swap_fee_rates(5, 30, 20, tiers, None, False, 100)
        with self.assertRaisesRegex(NetQuoteError, "pumpswap_canonical_fee_tiers_missing"):
            pump_swap_fee_rates(5, 30, 20, None, flat, True, 100)
        with self.assertRaisesRegex(NetQuoteError, "noncanonical_pool_flat_fees_missing"):
            pump_swap_fee_rates(5, 30, 20, None, None, False, 100)


if __name__ == "__main__":
    unittest.main()
