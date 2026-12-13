"""Fail-closed net round-trip accounting for Pump bonding-curve quotes.

This module deliberately does not decode on-chain fee accounts or claim a quote is
executable. Callers must supply fee values decoded from fresh, verified account
state. Unknown fee schedules and incomplete Token-2022 evidence are rejected.
Slippage/price impact are execution constraints, never fee line items.
Refundable rent-exempt deposits are reported as locked capital and cash
requirements, not deducted from realized economic PnL.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class NetQuoteError(ValueError):
    pass


@dataclass(frozen=True)
class FeeTier:
    market_cap_threshold: int
    protocol_fee_bps: int
    creator_fee_bps: int
    lp_fee_bps: int


def select_dynamic_fee_tier(tiers: tuple[FeeTier, ...], market_cap: int) -> FeeTier:
    """Select the active tier from decoded on-chain fee-config evidence.

    The caller must decode the correct Global/FeeConfig account for the venue,
    quote asset and pool type. This helper never supplies default protocol rates.
    """
    if not tiers or isinstance(market_cap, bool) or not isinstance(market_cap, int) or market_cap < 0:
        raise NetQuoteError("fee_tier_input_invalid")
    previous = -1
    for tier in tiers:
        values = (tier.market_cap_threshold, tier.protocol_fee_bps,
                  tier.creator_fee_bps, tier.lp_fee_bps)
        if any(isinstance(v, bool) or not isinstance(v, int) for v in values):
            raise NetQuoteError("fee_tier_value_invalid")
        if tier.market_cap_threshold < 0 or tier.market_cap_threshold <= previous:
            raise NetQuoteError("fee_tiers_not_strictly_increasing")
        if any(v < 0 or v > 10_000 for v in values[1:]):
            raise NetQuoteError("fee_tier_rate_invalid")
        previous = tier.market_cap_threshold
    eligible = [tier for tier in tiers if tier.market_cap_threshold <= market_cap]
    if not eligible:
        return tiers[0]
    return eligible[-1]


@dataclass(frozen=True)
class PumpFeeRates:
    protocol_fee_bps: int
    creator_fee_bps: int
    lp_fee_bps: int


def _validate_fee_rates(rates: PumpFeeRates) -> PumpFeeRates:
    values = (rates.protocol_fee_bps, rates.creator_fee_bps, rates.lp_fee_bps)
    if any(isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= 10_000 for v in values):
        raise NetQuoteError("fee_rate_invalid")
    return rates


def bonding_curve_market_cap_lamports(
    mint_supply_raw: int, virtual_sol_reserves_lamports: int, virtual_token_reserves_raw: int
) -> int:
    """Pump's bonding-curve market cap formula, using integer raw units."""
    values = (mint_supply_raw, virtual_sol_reserves_lamports, virtual_token_reserves_raw)
    if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in values):
        raise NetQuoteError("curve_market_cap_input_invalid")
    if virtual_token_reserves_raw == 0:
        raise NetQuoteError("curve_virtual_token_reserves_zero")
    return virtual_sol_reserves_lamports * mint_supply_raw // virtual_token_reserves_raw


def pump_swap_pool_market_cap_quote_raw(
    base_mint_supply_raw: int, quote_reserves_raw: int, base_reserves_raw: int
) -> int:
    """PumpSwap pool market cap formula; result is in the quote asset's raw units."""
    values = (base_mint_supply_raw, quote_reserves_raw, base_reserves_raw)
    if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in values):
        raise NetQuoteError("pool_market_cap_input_invalid")
    if base_reserves_raw == 0:
        raise NetQuoteError("pool_base_reserves_zero")
    return quote_reserves_raw * base_mint_supply_raw // base_reserves_raw


def bonding_curve_fee_rates(
    global_protocol_fee_bps: int,
    global_creator_fee_bps: int,
    fee_tiers: tuple[FeeTier, ...] | None,
    market_cap_lamports: int,
) -> PumpFeeRates:
    """Use the live Pump Fees tier schedule; deprecated Global bps are never fallback."""
    if fee_tiers is None:
        raise NetQuoteError("pump_fee_config_tiers_missing")
    tier = select_dynamic_fee_tier(fee_tiers, market_cap_lamports)
    return _validate_fee_rates(PumpFeeRates(
        tier.protocol_fee_bps, tier.creator_fee_bps, tier.lp_fee_bps
    ))


def pump_swap_fee_rates(
    global_protocol_fee_bps: int,
    global_creator_fee_bps: int,
    global_lp_fee_bps: int,
    fee_tiers: tuple[FeeTier, ...] | None,
    flat_fees: PumpFeeRates | None,
    is_pump_canonical_pool: bool,
    market_cap_quote_raw: int,
) -> PumpFeeRates:
    """Use dynamic tiers for canonical pools and explicit flat fees otherwise."""
    if is_pump_canonical_pool:
        if fee_tiers is None:
            raise NetQuoteError("pumpswap_canonical_fee_tiers_missing")
        tier = select_dynamic_fee_tier(fee_tiers, market_cap_quote_raw)
        return _validate_fee_rates(PumpFeeRates(
            tier.protocol_fee_bps, tier.creator_fee_bps, tier.lp_fee_bps
        ))
    if flat_fees is None:
        raise NetQuoteError("noncanonical_pool_flat_fees_missing")
    return _validate_fee_rates(flat_fees)


class TokenProgram(str, Enum):
    LEGACY = "spl_token"
    TOKEN_2022 = "token_2022"


@dataclass(frozen=True)
class FeeScheduleEvidence:
    protocol_fee_bps: int | None
    creator_fee_bps: int | None
    lp_fee_bps: int | None
    block0_fee_bps: int | None
    token_program: TokenProgram
    token_transfer_fee_complete: bool
    fee_epoch: int | None
    source_slot: int
    observed_slot: int
    max_slot_age: int = 2


@dataclass(frozen=True)
class RoundTripAmounts:
    buy_input_lamports: int
    gross_buy_tokens_raw: int
    buy_transfer_fee_tokens_raw: int
    gross_sell_output_lamports: int
    sell_transfer_fee_tokens_raw: int
    sell_token_input_raw: int
    buy_protocol_fee_lamports: int
    buy_creator_fee_lamports: int
    buy_lp_fee_lamports: int
    buy_block0_fee_lamports: int
    sell_protocol_fee_lamports: int
    sell_creator_fee_lamports: int
    sell_lp_fee_lamports: int
    sell_block0_fee_lamports: int
    buy_network_fee_lamports: int
    sell_network_fee_lamports: int
    buy_priority_fee_lamports: int | None = None
    sell_priority_fee_lamports: int | None = None
    buy_rent_lamports: int | None = None
    sell_rent_lamports: int | None = None
    buy_jito_tip_lamports: int | None = None
    sell_jito_tip_lamports: int | None = None


@dataclass(frozen=True)
class NetRoundTrip:
    received_tokens_raw: int
    sellable_tokens_raw: int
    # Economic entry cost excludes refundable rent-exempt deposits.
    total_entry_cost_lamports: int
    # Cash required includes entry, both-leg rent and sell-side network/priority/tip reserve.
    total_cash_requirement_lamports: int
    buy_rent_locked_lamports: int
    sell_rent_locked_lamports: int
    total_rent_locked_lamports: int
    net_exit_proceeds_lamports: int
    net_pnl_lamports: int
    # Return is measured against total cash requirement, including locked rent.
    net_return_bps: int


def _nonnegative(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise NetQuoteError(f"{name}_invalid")
    return value


def calculate_net_round_trip(
    fees: FeeScheduleEvidence,
    amounts: RoundTripAmounts,
    *,
    max_fee_bps: int = 10_000,
) -> NetRoundTrip:
    """Calculate net PnL only when all fee evidence is explicit and fresh.

    Protocol/creator fees are supplied as independently decoded lamport amounts.
    Token transfer fees are supplied as exact raw token deltas from the fee config.
    Network, priority, rent and Jito costs remain separate accounting components.
    """
    if isinstance(max_fee_bps, bool) or not isinstance(max_fee_bps, int) or not 0 <= max_fee_bps <= 10_000:
        raise NetQuoteError("max_fee_bps_invalid")
    if any(value is None for value in (fees.protocol_fee_bps, fees.creator_fee_bps,
                                        fees.lp_fee_bps, fees.block0_fee_bps)):
        raise NetQuoteError("fee_schedule_incomplete")
    for name, value in (("protocol_fee_bps", fees.protocol_fee_bps),
                        ("creator_fee_bps", fees.creator_fee_bps),
                        ("lp_fee_bps", fees.lp_fee_bps),
                        ("block0_fee_bps", fees.block0_fee_bps)):
        if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= max_fee_bps:
            raise NetQuoteError(f"{name}_invalid")
    if (isinstance(fees.source_slot, bool) or not isinstance(fees.source_slot, int)
            or isinstance(fees.observed_slot, bool) or not isinstance(fees.observed_slot, int)
            or isinstance(fees.max_slot_age, bool) or not isinstance(fees.max_slot_age, int)
            or fees.source_slot <= 0 or fees.observed_slot < fees.source_slot
            or fees.max_slot_age <= 0):
        raise NetQuoteError("fee_evidence_slot_invalid")
    if fees.observed_slot - fees.source_slot > fees.max_slot_age:
        raise NetQuoteError("fee_evidence_stale")
    if not isinstance(fees.token_program, TokenProgram):
        raise NetQuoteError("token_program_unknown")
    if fees.token_program == TokenProgram.TOKEN_2022:
        if (fees.token_transfer_fee_complete is not True
                or isinstance(fees.fee_epoch, bool) or not isinstance(fees.fee_epoch, int)
                or fees.fee_epoch < 0):
            raise NetQuoteError("token_2022_transfer_fee_incomplete")
    elif fees.token_program == TokenProgram.LEGACY:
        if fees.token_transfer_fee_complete is not True:
            raise NetQuoteError("token_transfer_fee_incomplete")
        if fees.fee_epoch is not None:
            raise NetQuoteError("legacy_token_fee_epoch_unexpected")
    else:
        raise NetQuoteError("token_program_unknown")

    required_execution_costs = (
        "buy_priority_fee_lamports", "sell_priority_fee_lamports",
        "buy_rent_lamports", "sell_rent_lamports",
        "buy_jito_tip_lamports", "sell_jito_tip_lamports",
    )
    for name in required_execution_costs:
        if getattr(amounts, name) is None:
            raise NetQuoteError(f"{name}_missing")
    for name, value in amounts.__dict__.items():
        _nonnegative(name, value)
    if amounts.buy_input_lamports <= 0 or amounts.gross_buy_tokens_raw <= 0:
        raise NetQuoteError("buy_amount_zero")
    if amounts.gross_sell_output_lamports <= 0 or amounts.sell_token_input_raw <= 0:
        raise NetQuoteError("sell_amount_zero")
    if amounts.buy_transfer_fee_tokens_raw >= amounts.gross_buy_tokens_raw:
        raise NetQuoteError("buy_transfer_fee_exceeds_output")
    received = amounts.gross_buy_tokens_raw - amounts.buy_transfer_fee_tokens_raw
    if amounts.sell_token_input_raw != received:
        raise NetQuoteError("sell_input_must_equal_net_buy_output")
    if amounts.sell_transfer_fee_tokens_raw >= amounts.sell_token_input_raw:
        raise NetQuoteError("sell_transfer_fee_exceeds_input")

    buy_fees = sum((
        amounts.buy_protocol_fee_lamports, amounts.buy_creator_fee_lamports,
        amounts.buy_lp_fee_lamports, amounts.buy_block0_fee_lamports,
        amounts.buy_network_fee_lamports, amounts.buy_priority_fee_lamports,
        amounts.buy_jito_tip_lamports,
    ))
    sell_fees = sum((
        amounts.sell_protocol_fee_lamports, amounts.sell_creator_fee_lamports,
        amounts.sell_lp_fee_lamports, amounts.sell_block0_fee_lamports,
        amounts.sell_network_fee_lamports, amounts.sell_priority_fee_lamports,
        amounts.sell_jito_tip_lamports,
    ))
    entry = amounts.buy_input_lamports + buy_fees
    rent_locked = amounts.buy_rent_lamports + amounts.sell_rent_lamports
    sell_execution_reserve = (
        amounts.sell_network_fee_lamports
        + amounts.sell_priority_fee_lamports
        + amounts.sell_jito_tip_lamports
    )
    cash_requirement = entry + rent_locked + sell_execution_reserve
    if amounts.gross_sell_output_lamports <= sell_fees:
        raise NetQuoteError("sell_costs_exceed_gross_proceeds")
    exit_net = amounts.gross_sell_output_lamports - sell_fees
    pnl = exit_net - entry
    return NetRoundTrip(
        received_tokens_raw=received,
        sellable_tokens_raw=amounts.sell_token_input_raw - amounts.sell_transfer_fee_tokens_raw,
        total_entry_cost_lamports=entry,
        total_cash_requirement_lamports=cash_requirement,
        buy_rent_locked_lamports=amounts.buy_rent_lamports,
        sell_rent_locked_lamports=amounts.sell_rent_lamports,
        total_rent_locked_lamports=rent_locked,
        net_exit_proceeds_lamports=exit_net,
        net_pnl_lamports=pnl,
        net_return_bps=(pnl * 10_000) // cash_requirement,
    )
