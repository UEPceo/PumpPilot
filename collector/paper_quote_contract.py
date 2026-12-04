"""Fail-closed contract for converting Jupiter route observations into PAPER evidence.

A route quote is an indicative estimate, never a guaranteed fill. This module
validates both legs and computes a conservative net-edge bound. It deliberately
does not create ledger fills: the Rust PAPER supervisor must consume the
validated contract and persist modelled fills separately from quote evidence.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any


class PaperQuoteContractError(ValueError):
    pass


@dataclass(frozen=True)
class PaperQuoteAssessment:
    mint: str
    observed_at: datetime
    buy_input_lamports: int
    buy_output_raw: int
    sell_input_raw: int
    sell_output_lamports: int
    token_decimals: int
    buy_price_sol_per_token: Decimal
    sell_price_sol_per_token: Decimal
    route_return_pct: Decimal
    stressed_net_return_pct: Decimal
    indicative_only: bool
    entry_eligible: bool
    reasons: tuple[str, ...]


def _integer(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise PaperQuoteContractError(f"{name}_invalid")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise PaperQuoteContractError(f"{name}_invalid") from None
    if not number.is_finite() or number <= 0 or number != number.to_integral_value():
        raise PaperQuoteContractError(f"{name}_invalid")
    return int(number)


def _decimal(value: Any, name: str, *, allow_negative: bool = False) -> Decimal:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise PaperQuoteContractError(f"{name}_invalid") from None
    if not number.is_finite() or (number < 0 and not allow_negative):
        raise PaperQuoteContractError(f"{name}_invalid")
    return number


def _nonnegative_integer(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise PaperQuoteContractError(f"{name}_invalid")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise PaperQuoteContractError(f"{name}_invalid") from None
    if not number.is_finite() or number < 0 or number != number.to_integral_value():
        raise PaperQuoteContractError(f"{name}_invalid")
    return int(number)


def assess_round_trip(
    observation: dict,
    *,
    expected_size_lamports: int,
    token_decimals: int | None,
    token_decimals_verified: bool,
    transfer_fee_complete: bool,
    now: datetime | None = None,
    max_age_seconds: int = 20,
    max_leg_impact_pct: Decimal = Decimal("2.0"),
    stress_slippage_pct_per_leg: Decimal = Decimal("0.50"),
) -> PaperQuoteAssessment:
    """Validate an exact-notional buy/sell quote pair; never labels it a fill."""
    if not isinstance(observation, dict):
        raise PaperQuoteContractError("observation_invalid")
    if observation.get("quote_provider") != "jupiter_swap_v2_order":
        raise PaperQuoteContractError("quote_provider_unsupported")
    mint = observation.get("mint")
    if not isinstance(mint, str) or not mint.strip():
        raise PaperQuoteContractError("mint_invalid")
    if token_decimals is None or not token_decimals_verified or not 0 <= token_decimals <= 18:
        raise PaperQuoteContractError("token_decimals_unverified")
    observed_at = observation.get("observed_at")
    if isinstance(observed_at, str):
        try:
            observed_at = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
        except ValueError:
            raise PaperQuoteContractError("quote_timestamp_invalid") from None
    if not isinstance(observed_at, datetime) or observed_at.tzinfo is None:
        raise PaperQuoteContractError("quote_timestamp_invalid")
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        raise PaperQuoteContractError("current_time_must_be_timezone_aware")
    age = (current - observed_at).total_seconds()
    if age < -2 or age > max_age_seconds:
        raise PaperQuoteContractError("quote_stale_or_future")
    if observation.get("quote_only") is not True:
        raise PaperQuoteContractError("quote_only_contract_required")
    if observation.get("transaction_built") is not False or observation.get("simulated") is not False:
        raise PaperQuoteContractError("unexpected_transaction_or_simulation_state")

    buy, sell = observation.get("buy"), observation.get("sell")
    if not isinstance(buy, dict) or not isinstance(sell, dict):
        raise PaperQuoteContractError("round_trip_legs_missing")
    buy_in = _integer(buy.get("in_amount"), "buy_input")
    buy_out = _integer(buy.get("out_amount"), "buy_output")
    sell_in = _integer(sell.get("in_amount"), "sell_input")
    sell_out = _integer(sell.get("out_amount"), "sell_output")
    if buy_in != _integer(expected_size_lamports, "expected_size"):
        raise PaperQuoteContractError("buy_notional_mismatch")
    if sell_in != buy_out:
        raise PaperQuoteContractError("sell_quantity_mismatch")
    if not buy.get("router") or not sell.get("router"):
        raise PaperQuoteContractError("route_missing")
    buy_impact = _decimal(buy.get("price_impact_pct"), "buy_price_impact", allow_negative=True)
    sell_impact = _decimal(sell.get("price_impact_pct"), "sell_price_impact", allow_negative=True)
    if abs(buy_impact) > Decimal(100) or abs(sell_impact) > Decimal(100):
        raise PaperQuoteContractError("price_impact_out_of_range")
    reasons: list[str] = []
    if abs(buy_impact) > max_leg_impact_pct or abs(sell_impact) > max_leg_impact_pct:
        reasons.append("route_impact_exceeds_limit")

    fee_fields = (
        "signature_fee_lamports", "priority_fee_lamports", "rent_fee_lamports"
    )
    fees_complete = all(
        buy.get(field) is not None and sell.get(field) is not None
        for field in fee_fields
    )
    if not fees_complete:
        reasons.append("network_fees_incomplete")
    if not transfer_fee_complete:
        reasons.append("token_transfer_fees_unverified")
    if observation.get("network_fees_complete") is not True:
        reasons.append("network_fee_completeness_not_attested")

    token_scale = Decimal(10) ** token_decimals
    buy_tokens = Decimal(buy_out) / token_scale
    sell_tokens = Decimal(sell_in) / token_scale
    if buy_tokens <= 0 or sell_tokens <= 0:
        raise PaperQuoteContractError("token_quantity_invalid")
    buy_price = (Decimal(buy_in) / Decimal(1_000_000_000)) / buy_tokens
    sell_price = (Decimal(sell_out) / Decimal(1_000_000_000)) / sell_tokens
    route_return = (
        Decimal(sell_out) / Decimal(buy_in) - Decimal(1)
    ) * Decimal(100)

    network_fee_lamports = 0
    if fees_complete:
        network_fee_lamports = sum(
            _nonnegative_integer(buy[field], field) + _nonnegative_integer(sell[field], field)
            for field in fee_fields
        )
    fee_drag_pct = (
        Decimal(network_fee_lamports) / Decimal(buy_in) * Decimal(100)
        if fees_complete else Decimal(0)
    )
    stressed_return = (
        route_return - fee_drag_pct
        - Decimal(2) * stress_slippage_pct_per_leg
        - abs(buy_impact) - abs(sell_impact)
    )
    if stressed_return <= 0:
        reasons.append("stressed_net_edge_non_positive")
    if observation.get("transfer_fee_complete") is not True or not transfer_fee_complete:
        reasons.append("transfer_fee_gate_closed")

    # A quote-only response may inform research, but this flag is intentionally
    # never true until a separate execution-depth/simulation contract exists.
    entry_eligible = not reasons and observation.get("execution_ready") is True
    if not entry_eligible:
        reasons.append("execution_readiness_not_proven")
    return PaperQuoteAssessment(
        mint=mint,
        observed_at=observed_at,
        buy_input_lamports=buy_in,
        buy_output_raw=buy_out,
        sell_input_raw=sell_in,
        sell_output_lamports=sell_out,
        token_decimals=token_decimals,
        buy_price_sol_per_token=buy_price,
        sell_price_sol_per_token=sell_price,
        route_return_pct=route_return,
        stressed_net_return_pct=stressed_return,
        indicative_only=True,
        entry_eligible=entry_eligible,
        reasons=tuple(dict.fromkeys(reasons)),
    )
