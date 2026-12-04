from __future__ import annotations

import pytest

from collector.pumpfun_net_quote import (
    FeeScheduleEvidence,
    FeeTier,
    PumpFeeRates,
    NetQuoteError,
    RoundTripAmounts,
    TokenProgram,
    calculate_net_round_trip,
    bonding_curve_fee_rates,
    bonding_curve_market_cap_lamports,
    pump_swap_fee_rates,
    pump_swap_pool_market_cap_quote_raw,
    select_dynamic_fee_tier,
)


def fee_evidence(*, token_program=TokenProgram.LEGACY, complete=True, epoch=None, source=100, observed=101):
    return FeeScheduleEvidence(
        protocol_fee_bps=100,
        creator_fee_bps=50,
        lp_fee_bps=0,
        block0_fee_bps=0,
        token_program=token_program,
        token_transfer_fee_complete=complete,
        fee_epoch=epoch,
        source_slot=source,
        observed_slot=observed,
    )


def amounts(**overrides):
    values = dict(
        buy_input_lamports=100_000_000,
        gross_buy_tokens_raw=1_000_000,
        buy_transfer_fee_tokens_raw=10_000,
        gross_sell_output_lamports=120_000_000,
        sell_transfer_fee_tokens_raw=9_900,
        sell_token_input_raw=990_000,
        buy_protocol_fee_lamports=1_000_000,
        buy_creator_fee_lamports=500_000,
        buy_lp_fee_lamports=0,
        buy_block0_fee_lamports=0,
        sell_protocol_fee_lamports=1_200_000,
        sell_creator_fee_lamports=600_000,
        sell_lp_fee_lamports=0,
        sell_block0_fee_lamports=0,
        buy_network_fee_lamports=5_000,
        sell_network_fee_lamports=5_000,
        buy_priority_fee_lamports=10_000,
        sell_priority_fee_lamports=10_000,
        buy_rent_lamports=2_039_280,
        sell_rent_lamports=0,
        buy_jito_tip_lamports=0,
        sell_jito_tip_lamports=0,
    )
    values.update(overrides)
    return RoundTripAmounts(**values)


def test_net_round_trip_accounts_for_each_cost_separately():
    result = calculate_net_round_trip(fee_evidence(), amounts())
    assert result.received_tokens_raw == 990_000
    assert result.sellable_tokens_raw == 980_100
    assert result.total_entry_cost_lamports == 103_554_280
    assert result.net_exit_proceeds_lamports == 118_185_000
    assert result.net_pnl_lamports == 14_630_720
    assert result.net_return_bps == 1412


def test_unknown_fee_schedule_fails_closed():
    evidence = FeeScheduleEvidence(None, 50, 0, 0, TokenProgram.LEGACY, True, None, 100, 100)
    with pytest.raises(NetQuoteError, match="fee_schedule_incomplete"):
        calculate_net_round_trip(evidence, amounts())
    missing_lp = FeeScheduleEvidence(100, 50, None, 0, TokenProgram.LEGACY, True, None, 100, 100)
    with pytest.raises(NetQuoteError, match="fee_schedule_incomplete"):
        calculate_net_round_trip(missing_lp, amounts())


def test_token_2022_requires_epoch_bound_transfer_fee_evidence():
    with pytest.raises(NetQuoteError, match="token_2022_transfer_fee_incomplete"):
        calculate_net_round_trip(
            fee_evidence(token_program=TokenProgram.TOKEN_2022, complete=False, epoch=None),
            amounts(),
        )
    result = calculate_net_round_trip(
        fee_evidence(token_program=TokenProgram.TOKEN_2022, complete=True, epoch=42),
        amounts(),
    )
    assert result.received_tokens_raw == 990_000


def test_stale_fee_schedule_is_rejected():
    with pytest.raises(NetQuoteError, match="fee_evidence_stale"):
        calculate_net_round_trip(fee_evidence(source=90, observed=100), amounts())


def test_sell_must_use_exact_net_buy_amount():
    with pytest.raises(NetQuoteError, match="sell_input_must_equal_net_buy_output"):
        calculate_net_round_trip(fee_evidence(), amounts(sell_token_input_raw=1_000_000))


def test_transfer_fee_cannot_consume_entire_buy_or_sell_amount():
    with pytest.raises(NetQuoteError, match="buy_transfer_fee_exceeds_output"):
        calculate_net_round_trip(fee_evidence(), amounts(buy_transfer_fee_tokens_raw=1_000_000))
    with pytest.raises(NetQuoteError, match="sell_transfer_fee_exceeds_input"):
        calculate_net_round_trip(fee_evidence(), amounts(sell_transfer_fee_tokens_raw=990_000))


def test_invalid_fee_values_and_negative_costs_are_rejected():
    bad = FeeScheduleEvidence(10_001, 50, 0, 0, TokenProgram.LEGACY, True, None, 100, 100)
    with pytest.raises(NetQuoteError, match="protocol_fee_bps_invalid"):
        calculate_net_round_trip(bad, amounts())
    with pytest.raises(NetQuoteError, match="sell_network_fee_lamports_invalid"):
        calculate_net_round_trip(fee_evidence(), amounts(sell_network_fee_lamports=-1))


def test_price_impact_is_not_added_as_a_fee():
    result = calculate_net_round_trip(fee_evidence(), amounts())
    # No extra cost is charged for price impact here: the gross output must already
    # reflect the route's reserve-based price impact and min-out bound.
    assert result.net_exit_proceeds_lamports == 118_185_000


def test_dynamic_fee_tier_selection_uses_decoded_thresholds():
    tiers = (
        FeeTier(0, 95, 30, 0),
        FeeTier(420_000_000_000, 5, 95, 20),
        FeeTier(1_470_000_000_000, 5, 90, 20),
    )
    assert select_dynamic_fee_tier(tiers, 419_999_999_999) == tiers[0]
    assert select_dynamic_fee_tier(tiers, 420_000_000_000) == tiers[1]
    assert select_dynamic_fee_tier(tiers, 2_000_000_000_000) == tiers[2]


def test_dynamic_fee_tier_rejects_bad_or_missing_account_schedule():
    with pytest.raises(NetQuoteError, match="fee_tier_input_invalid"):
        select_dynamic_fee_tier((), 100)
    with pytest.raises(NetQuoteError, match="fee_tier_zero_threshold_missing"):
        select_dynamic_fee_tier((FeeTier(1, 1, 1, 1),), 100)
    with pytest.raises(NetQuoteError, match="fee_tiers_not_strictly_increasing"):
        select_dynamic_fee_tier((FeeTier(10, 1, 1, 1), FeeTier(10, 2, 2, 2)), 100)
    with pytest.raises(NetQuoteError, match="fee_tier_rate_invalid"):
        select_dynamic_fee_tier((FeeTier(0, 10_001, 0, 0),), 100)


def test_pump_market_cap_formulas_use_integer_raw_units():
    assert bonding_curve_market_cap_lamports(1_000_000_000, 20_000_000_000, 500_000_000) == 40_000_000_000
    assert pump_swap_pool_market_cap_quote_raw(1_000_000_000, 30_000_000, 750_000_000) == 40_000_000
    with pytest.raises(NetQuoteError, match="curve_virtual_token_reserves_zero"):
        bonding_curve_market_cap_lamports(1, 1, 0)
    with pytest.raises(NetQuoteError, match="pool_base_reserves_zero"):
        pump_swap_pool_market_cap_quote_raw(1, 1, 0)


def test_bonding_curve_fee_rates_use_dynamic_config_or_global_fallback():
    tiers = (FeeTier(0, 95, 30, 0), FeeTier(100, 5, 95, 20))
    assert bonding_curve_fee_rates(100, 50, tiers, 100) == PumpFeeRates(5, 95, 20)
    assert bonding_curve_fee_rates(100, 50, None, 100) == PumpFeeRates(100, 50, 0)


def test_pumpswap_canonical_uses_tiers_and_noncanonical_uses_flat_schedule():
    tiers = (FeeTier(0, 5, 30, 20), FeeTier(100, 5, 95, 20))
    flat = PumpFeeRates(50, 10, 200)
    assert pump_swap_fee_rates(5, 30, 20, tiers, flat, True, 100) == PumpFeeRates(5, 95, 20)
    assert pump_swap_fee_rates(5, 30, 20, tiers, flat, False, 100) == flat
    with pytest.raises(NetQuoteError, match="noncanonical_pool_flat_fees_missing"):
        pump_swap_fee_rates(5, 30, 20, tiers, None, False, 100)
    assert pump_swap_fee_rates(5, 30, 20, None, None, False, 100) == PumpFeeRates(5, 30, 20)
