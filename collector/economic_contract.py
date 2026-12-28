"""Canonical economic contract for quote-only round trips (batch 26).

The audit's true deficiency was not missing fee arithmetic; it was
that quote-estimated costs could be read as observed execution
costs, and a fixed legacy ATA rent was asserted for Token-2022
mints whose account size (and therefore rent) depends on mint
extensions. This module is the single place that states:

- every cost here is a quote estimate, never an observed landed
  cost (``observed_complete`` is always False until a built,
  simulated and reconciled transaction exists);
- legacy SPL ATA rent is exact; Token-2022 rent is exact only when
  dynamic dual-RPC rent evidence is attached (``collector/
  pump_ata_rent.py``, recovered PR #690: exact account size from the
  mint's TLV extensions + ``getMinimumBalanceForRentExemption``
  agreed by both providers). Without that evidence cash planning
  reserves a conservative 4,000,000 lamports (covers an ATA up to
  ~447 bytes at the current rent rate) and labels it a reserve,
  never a measured deposit;
- cash requirements are complete only when execution costs are
  complete *and* rent is exact or conservatively reserved;
- the sell leg is simulated on post-buy state, with the state
  transition stated explicitly so a reader can verify continuity
  instead of trusting a round-trip number.
"""
from __future__ import annotations

from typing import Any

LEGACY_ATA_RENT_LAMPORTS = 2_039_280
TOKEN_2022_ATA_RENT_RESERVE_LAMPORTS = 4_000_000
TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"

_CHAIN_COMPONENTS = (
    "buy_network_fee_lamports", "sell_network_fee_lamports",
    "buy_priority_fee_lamports", "sell_priority_fee_lamports",
    "buy_jito_tip_lamports", "sell_jito_tip_lamports",
)


def _is_token_2022(token_program: Any) -> bool | None:
    """True/False when known, None when the program is unstated."""
    if token_program is None:
        return None
    value = str(getattr(token_program, "value", token_program)).strip()
    if value in {"token_2022", TOKEN_2022_PROGRAM_ID}:
        return True
    if value in {"spl_token", "legacy", TOKEN_PROGRAM_ID}:
        return False
    return None


def rent_assessment(
    token_program: Any, *,
    measured_reserve_lamports: Any = None,
    measured_account_data_len: Any = None,
) -> dict[str, Any]:
    """Rent deposit knowledge for one ATA under ``token_program``.

    Legacy: exact. Token-2022 or unknown program: exact deposit
    unknown; the deposit field carries the conservative reserve so
    every existing cash consumer reserves enough, while
    ``rent_exact``/``rent_complete`` stay False and recoverable rent
    is not asserted.

    When dual-RPC measured evidence is attached (exact account size
    sized from the mint itself + both providers agreeing on the
    rent-exempt minimum for that size), the reserve is that measured
    value and the assessment is exact for either program: the amount
    is the rent that creating the ATA would lock and closing it
    would return. It remains a *reserve* (capital requirement), not
    an observed deposit: the quote is wallet-agnostic and cannot
    prove a specific payer's ATA is missing.
    """
    if measured_reserve_lamports is not None:
        if (isinstance(measured_reserve_lamports, bool)
                or not isinstance(measured_reserve_lamports, int)
                or measured_reserve_lamports <= 0
                or isinstance(measured_account_data_len, bool)
                or not isinstance(measured_account_data_len, int)
                or measured_account_data_len <= 0):
            raise ValueError("rent_measured_evidence_invalid")
        token_2022 = _is_token_2022(token_program)
        return {
            "token_program": (
                "token_2022" if token_2022 else "spl_token"),
            "ata_rent_deposit_lamports": measured_reserve_lamports,
            "ata_rent_lower_bound_lamports": measured_reserve_lamports,
            "rent_recoverable_if_closed_lamports": measured_reserve_lamports,
            "rent_recovered_actual_lamports": None,
            "rent_exact": True,
            "rent_complete": True,
            "cash_reserve_complete": True,
            "rent_basis": "dual_rpc_measured_exact_account_size",
            "rent_account_data_len": measured_account_data_len,
        }
    token_2022 = _is_token_2022(token_program)
    if token_2022 is False:
        return {
            "token_program": "spl_token",
            "ata_rent_deposit_lamports": LEGACY_ATA_RENT_LAMPORTS,
            "ata_rent_lower_bound_lamports": LEGACY_ATA_RENT_LAMPORTS,
            "rent_recoverable_if_closed_lamports": LEGACY_ATA_RENT_LAMPORTS,
            "rent_recovered_actual_lamports": None,
            "rent_exact": True,
            "rent_complete": True,
            "cash_reserve_complete": True,
            "rent_basis": "legacy_ata_fixed_size",
        }
    return {
        "token_program": "token_2022" if token_2022 else "unknown",
        "ata_rent_deposit_lamports": TOKEN_2022_ATA_RENT_RESERVE_LAMPORTS,
        "ata_rent_lower_bound_lamports": LEGACY_ATA_RENT_LAMPORTS,
        "rent_recoverable_if_closed_lamports": None,
        "rent_recovered_actual_lamports": None,
        "rent_exact": False,
        "rent_complete": False,
        "cash_reserve_complete": True,
        "rent_basis": (
            "token_2022_conservative_reserve_not_exact"
            if token_2022 else "token_program_unknown_conservative_reserve"),
    }


def economic_contract(
    chain_costs: dict[str, Any], *, token_program: Any,
    measured_reserve_lamports: Any = None,
    measured_account_data_len: Any = None,
) -> dict[str, Any]:
    """State what a quote's chain costs do and do not prove."""
    rent = rent_assessment(
        token_program,
        measured_reserve_lamports=measured_reserve_lamports,
        measured_account_data_len=measured_account_data_len,
    )
    missing = [
        name for name in _CHAIN_COMPONENTS
        if chain_costs.get(name) is None
    ]
    execution_complete = not missing
    return {
        "cost_basis": "quote_estimate_not_observed",
        "observed_complete": False,
        "transaction_built": False,
        "simulated_on_chain": False,
        "execution_costs_complete": execution_complete,
        "missing_chain_components": missing,
        "rent_complete": rent["rent_complete"],
        "rent_exact": rent["rent_exact"],
        "rent_basis": rent["rent_basis"],
        "cash_requirements_complete": bool(
            execution_complete and rent["cash_reserve_complete"]),
        "execution_ready": False,
    }


def post_buy_sell_proof(
    *,
    pre_buy_quote_reserve: int,
    pre_buy_token_reserve: int,
    post_buy_quote_reserve: int,
    post_buy_token_reserve: int,
    tokens_received_raw: int,
    sell_token_input_raw: int,
    sell_quote_gross_lamports: int,
    real_quote_reserve_after_buy: int | None = None,
) -> dict[str, Any]:
    """Explicit BUY->SELL state transition for a simulated round trip.

    The sell is priced on post-buy reserves, never pre-buy reserves.
    Continuity is checked, not asserted: reserves move the right
    way, the sell input cannot exceed what the buy delivered, and
    the gross sell payout cannot exceed real quote reserves after
    the buy when those are known.
    """
    values = (
        pre_buy_quote_reserve, pre_buy_token_reserve,
        post_buy_quote_reserve, post_buy_token_reserve,
        tokens_received_raw, sell_token_input_raw,
        sell_quote_gross_lamports,
    )
    if any(isinstance(v, bool) or not isinstance(v, int) or v < 0
           for v in values):
        raise ValueError("post_buy_sell_proof_value_invalid")
    if real_quote_reserve_after_buy is not None and (
            isinstance(real_quote_reserve_after_buy, bool)
            or not isinstance(real_quote_reserve_after_buy, int)
            or real_quote_reserve_after_buy < 0):
        raise ValueError("post_buy_sell_proof_value_invalid")
    continuity = bool(
        post_buy_quote_reserve > pre_buy_quote_reserve
        and post_buy_token_reserve < pre_buy_token_reserve
        and 0 < sell_token_input_raw <= tokens_received_raw
        and sell_quote_gross_lamports > 0
        and (real_quote_reserve_after_buy is None
             or sell_quote_gross_lamports
             <= real_quote_reserve_after_buy)
    )
    return {
        "sell_priced_on": "post_buy_state",
        "pre_buy_quote_reserve": pre_buy_quote_reserve,
        "pre_buy_token_reserve": pre_buy_token_reserve,
        "post_buy_quote_reserve": post_buy_quote_reserve,
        "post_buy_token_reserve": post_buy_token_reserve,
        "tokens_received_raw": tokens_received_raw,
        "sell_token_input_raw": sell_token_input_raw,
        "sell_quote_gross_lamports": sell_quote_gross_lamports,
        "real_quote_reserve_after_buy": real_quote_reserve_after_buy,
        "state_continuity_verified": continuity,
        "execution_ready": False,
    }
