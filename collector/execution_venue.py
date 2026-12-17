"""Venue semantics for the StrategyInput ``execution_readiness`` component.

Production 2026-12-17: both hot mints blocked on ``execution_readiness``
with ``jupiter_no_route_or_quote_error``. The candidates were Pump.fun
bonding-curve mints, which Jupiter does not route until graduation, and
the envelope's only execution producer was the Jupiter route quote -- so
the component was ``missing`` by construction for the exact venue the
candidate queue selects, while a dual-RPC bonding-curve producer
(``collector/pumpfun_curve_quotes.py``) already persisted size-specific
net round-trip quotes that nothing wired into the envelope.

What proves executability, per venue (same thresholds everywhere; only
the producer differs):

- ``jupiter`` (graduated / PumpSwap-routed mints): fresh size-specific
  Jupiter buy+sell route quote (<=120 s component age, <=3 s sell-quote
  freshness at the decision boundary), Jupiter sell-depth ladder at
  1x/2x/3x/5x, network+transfer fees complete. Unchanged.
- ``pump_bonding_curve``: dual-RPC quorum curve state (byte-identical
  reserves from both providers, slot gap <=32) that is not complete /
  graduated, a fee-schedule-complete net round trip at the exact quote
  size (protocol/creator/lp/block0 + Token-2022 transfer fees from the
  dual-RPC fee evidence, priority fee from dual-RPC samples, explicit
  Jito policy-zero), sell depth recomputed deterministically from the
  same quorum reserves at 1x/2x/3x/5x under the same 2 pp impact cap as
  the Jupiter ladder, and a fresh decision-boundary curve quote for the
  same <=3 s sell-quote freshness gate. ``execution_ready`` stays
  ``False``: no transaction is built or simulated, exactly as with the
  Jupiter quote-only producer.
- ``pumpswap`` (internal dual-RPC pool quote): NOT an envelope producer.
  Its persisted payload carries no price-impact or reserve fields, so
  entry/exit impact and sell depth cannot be proven from it without
  inventing numbers. It remains the independent economics/route-identity
  gate for the localnet intent; the typed execution component for a
  graduated mint comes from Jupiter routing to that pool. If Jupiter
  cannot route a graduated mint, the component stays missing
  (fail-closed) rather than being synthesised from the PumpSwap quote.

Nothing here lowers a threshold: component age <=120 s, sell-quote
freshness <=3 s, depth ratio >=2, impact caps 3/5 pp, cost ceiling and
the provider-quorum fields are the existing Rust gates, fed with
curve-venue measurements instead of Jupiter ones. A curve row that is
stale, graduated, non-SOL-quoted, quorum-less, fee-incomplete or
arithmetically inconsistent yields ``None`` (component missing), never a
partial guess.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from .pumpfun_curve_quotes import CurveState, quote_curve_round_trip
from .sell_depth import DEPTH_MULTIPLES, MAX_ROUTE_IMPACT_PCT, MIN_SUCCESSFUL_SIZES

VENUE_JUPITER = "jupiter"
VENUE_PUMP_BONDING_CURVE = "pump_bonding_curve"
CURVE_QUOTE_SOURCE = "pumpfun_bonding_curve_onchain_rpc"
# Same component-age bound the Rust adapter enforces
# (MAX_COMPONENT_AGE_MS) and the Jupiter producer uses for quote_is_fresh.
CURVE_QUOTE_MAX_AGE_MS = 120_000
# 2 legs x 50 bps, mirroring strategy_evidence.EXECUTION_SLIPPAGE_RESERVE_FRACTION
# and Rust PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG. Duplicated as a literal
# to keep this module importable without the strategy-evidence graph; the
# tests pin the two values together.
SLIPPAGE_RESERVE_FRACTION = 0.01


def _record(row) -> dict:
    if row is None:
        return {}
    if isinstance(row, dict):
        return row
    return dict(row)


def _whole(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        if isinstance(value, str) and not value.strip():
            return None
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _finite(value) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(Decimal(str(value)))
    except (InvalidOperation, ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _json_object(value) -> dict | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    return value if isinstance(value, dict) else None


def curve_quote_age_ms(row, *, now: datetime) -> int | None:
    observed = _record(row).get("observed_at")
    if not isinstance(observed, datetime):
        return None
    if observed.tzinfo is None:
        observed = observed.replace(tzinfo=timezone.utc)
    age = int((now - observed).total_seconds() * 1000)
    return age if age >= 0 else None


def _validated_net_quote(record: dict) -> dict | None:
    """The persisted net round trip, only if every fee leg is proven.

    ``net_quote_payload`` is only written when the dual-RPC fee schedule
    (including Token-2022 transfer-fee config) was complete, so its
    presence plus ``fee_schedule_complete`` is the transfer-fee proof.
    Chain costs must additionally be complete: signature + dual-RPC
    priority + explicit Jito policy-zero on both legs, with priority
    provenance present and no priority error. Rent deposits must be
    known (cash requirement); they are recoverable and therefore not
    part of the round-trip cost, matching the PumpSwap assessment.
    """
    net = _json_object(record.get("net_quote_payload"))
    if net is None:
        return None
    if net.get("venue") != VENUE_PUMP_BONDING_CURVE:
        return None
    # Producer invariant: a quote is never execution_ready. A payload
    # claiming otherwise is not from this producer; fail closed.
    if net.get("execution_ready") is not False:
        return None
    quote_input = _whole(net.get("quote_input_lamports"))
    row_size = _whole(record.get("quote_size_lamports"))
    if quote_input is None or quote_input <= 0 or quote_input != row_size:
        return None
    buy_gross = _whole(net.get("buy_tokens_gross_raw"))
    buy_transfer = _whole(net.get("buy_transfer_fee_tokens_raw"))
    received = _whole(net.get("tokens_received_raw"))
    sell_transfer = _whole(net.get("sell_transfer_fee_tokens_raw"))
    delivered = _whole(net.get("tokens_delivered_to_curve_raw"))
    sell_gross = _whole(net.get("sell_quote_gross_lamports"))
    sell_net = _whole(net.get("sell_quote_net_lamports"))
    if None in (buy_gross, buy_transfer, received, sell_transfer,
                delivered, sell_gross, sell_net):
        return None
    if (buy_gross <= 0 or received <= 0 or delivered <= 0
            or sell_gross <= 0 or sell_net <= 0
            or buy_gross - buy_transfer != received
            or received - sell_transfer != delivered
            or sell_net > sell_gross):
        return None
    for fees_key in ("buy_fees_lamports", "sell_fees_lamports"):
        fees = net.get(fees_key)
        if not isinstance(fees, dict) or not fees:
            return None
        if any(_whole(v) is None or _whole(v) < 0 for v in fees.values()):
            return None
    sell_fee_total = sum(_whole(v) for v in net["sell_fees_lamports"].values())
    if sell_gross - sell_fee_total != sell_net:
        return None
    chain = net.get("chain_costs")
    if not isinstance(chain, dict):
        return None
    if chain.get("execution_costs_complete") is not True:
        return None
    if chain.get("cash_requirements_complete") is not True:
        return None
    if chain.get("jito_tip_policy") != "not_routed_in_paper":
        return None
    if chain.get("priority_fee_error") is not None:
        return None
    if not isinstance(chain.get("priority_fee_provenance"), dict):
        return None
    for key in (
        "buy_network_fee_lamports", "sell_network_fee_lamports",
        "buy_priority_fee_lamports", "sell_priority_fee_lamports",
        "buy_jito_tip_lamports", "sell_jito_tip_lamports",
        "buy_ata_rent_deposit_lamports", "sell_ata_rent_deposit_lamports",
    ):
        value = _whole(chain.get(key))
        if value is None or value < 0:
            return None
    return net


def curve_round_trip_cost_fraction(net: dict) -> float | None:
    """All-in measured cost, same formula as the Jupiter producer.

    Route loss is measured on the net sell proceeds (already net of
    protocol/creator/lp/block0 and transfer fees); chain fees, the
    ex-ante landed-failure expectation per leg and the 2x50 bps
    slippage reserve are added exactly as
    ``strategy_evidence.jupiter_round_trip_cost_fraction`` does. Rent
    deposits are recoverable cash, not cost (PumpSwap semantics).
    """
    quote_input = _whole(net.get("quote_input_lamports"))
    sell_net = _whole(net.get("sell_quote_net_lamports"))
    chain = net.get("chain_costs") if isinstance(net.get("chain_costs"), dict) else {}
    if quote_input is None or quote_input <= 0 or sell_net is None or sell_net <= 0:
        return None
    legs = []
    for side in ("buy", "sell"):
        signature = _whole(chain.get(f"{side}_network_fee_lamports"))
        priority = _whole(chain.get(f"{side}_priority_fee_lamports"))
        jito = _whole(chain.get(f"{side}_jito_tip_lamports"))
        if None in (signature, priority, jito) or min(signature, priority, jito) < 0:
            return None
        legs.append((signature, priority, jito))
    from .all_in_cost_model import (
        DECLARED_FAILURE_PRIOR, AttemptCostError, ex_ante_failure_cost_lamports,
    )
    failure_lamports = 0
    for signature, priority, _jito in legs:
        try:
            failure_lamports += ex_ante_failure_cost_lamports(
                signature_fee_lamports=signature,
                priority_fee_lamports=priority,
                prior=DECLARED_FAILURE_PRIOR)
        except AttemptCostError:
            return None
    chain_total = sum(sum(leg) for leg in legs)
    route_loss = max(0.0, 1.0 - sell_net / quote_input)
    cost = (route_loss + chain_total / quote_input
            + failure_lamports / quote_input + SLIPPAGE_RESERVE_FRACTION)
    return cost if math.isfinite(cost) and cost >= 0 else None


def curve_execution_data(row, *, now: datetime, quorum_fields: dict) -> dict | None:
    """Typed execution component data from a persisted curve quote row.

    ``quorum_fields`` is the existing ``execution_quorum_and_costs``
    output (provider quorum, gross edge None, buffer); only its
    ``round_trip_cost_fraction`` is replaced with the curve-measured
    cost. Returns ``None`` when the row does not prove executability.
    """
    record = _record(row)
    if not record:
        return None
    if record.get("provider_quorum") is not True:
        return None
    if record.get("fee_schedule_complete") is not True:
        return None
    # Graduated curves are PumpSwap/Jupiter venue, never curve venue.
    if record.get("curve_complete") is not False:
        return None
    if record.get("quote_mint") is not None:
        return None
    if record.get("execution_ready") not in (False, None):
        return None
    curve_address = record.get("curve_address")
    if not isinstance(curve_address, str) or not curve_address:
        return None
    slot = _whole(record.get("slot"))
    if slot is None or slot <= 0:
        return None
    age_ms = curve_quote_age_ms(record, now=now)
    if age_ms is None or age_ms > CURVE_QUOTE_MAX_AGE_MS:
        return None
    net = _validated_net_quote(record)
    if net is None:
        return None
    buy_impact = _finite(record.get("buy_impact_pct_gross"))
    sell_impact = _finite(record.get("sell_impact_pct_gross"))
    if buy_impact is None or sell_impact is None:
        return None
    if not (0.0 <= buy_impact <= 100.0 and 0.0 <= sell_impact <= 100.0):
        return None
    cost = curve_round_trip_cost_fraction(net)
    if cost is None:
        return None
    chain = net["chain_costs"]
    quote_input = _whole(net["quote_input_lamports"])
    sell_net = _whole(net["sell_quote_net_lamports"])
    data = dict(quorum_fields)
    data["round_trip_cost_fraction"] = cost
    data.update({
        "venue": VENUE_PUMP_BONDING_CURVE,
        "quote_provider": CURVE_QUOTE_SOURCE,
        "quote_age_ms": age_ms,
        "quote_size_sol": str(Decimal(quote_input) / Decimal(1_000_000_000)),
        "quote_size_lamports": quote_input,
        "curve_address": curve_address,
        "curve_slot": slot,
        "buy_out_amount_raw": str(_whole(net["tokens_received_raw"])),
        "buy_router": VENUE_PUMP_BONDING_CURVE,
        "buy_route_labels": ["Pump.fun bonding curve"],
        "buy_price_impact_pct": str(buy_impact),
        "sell_out_amount_lamports": str(sell_net),
        "sell_router": VENUE_PUMP_BONDING_CURVE,
        "sell_route_labels": ["Pump.fun bonding curve"],
        "sell_price_impact_pct": str(sell_impact),
        "round_trip_route_return_pct": str(
            (Decimal(sell_net) / Decimal(quote_input) - 1) * Decimal(100)),
        "quote_only": True,
        "transaction_built": False,
        "simulated": False,
        "signature_fee_lamports": (
            _whole(chain["buy_network_fee_lamports"])
            + _whole(chain["sell_network_fee_lamports"])),
        "priority_fee_estimate_lamports": (
            _whole(chain["buy_priority_fee_lamports"])
            + _whole(chain["sell_priority_fee_lamports"])),
        "rent_and_ata_cost_lamports": (
            _whole(chain["buy_ata_rent_deposit_lamports"])
            + _whole(chain["sell_ata_rent_deposit_lamports"])),
        "network_fee_total_lamports": sum(
            _whole(chain[f"{side}_{kind}_fee_lamports"])
            for side in ("buy", "sell")
            for kind in ("network", "priority")
        ) + _whole(chain["buy_jito_tip_lamports"])
        + _whole(chain["sell_jito_tip_lamports"]),
        "network_fees_complete": True,
        "buy_network_fees": {
            "signature_fee_lamports": _whole(chain["buy_network_fee_lamports"]),
            "priority_fee_lamports": _whole(chain["buy_priority_fee_lamports"]),
            "rent_fee_lamports": _whole(chain["buy_ata_rent_deposit_lamports"]),
            "jito_tip_lamports": _whole(chain["buy_jito_tip_lamports"]),
            "jito_policy": "not_routed_in_paper",
        },
        "sell_network_fees": {
            "signature_fee_lamports": _whole(chain["sell_network_fee_lamports"]),
            "priority_fee_lamports": _whole(chain["sell_priority_fee_lamports"]),
            "rent_fee_lamports": _whole(chain["sell_ata_rent_deposit_lamports"]),
            "jito_tip_lamports": _whole(chain["sell_jito_tip_lamports"]),
            "jito_policy": "not_routed_in_paper",
        },
        "transfer_fee_complete": True,
        "execution_ready": False,
        "missing": ["transaction_simulation", "landing_confirmation"],
        "scope": "pump_bonding_curve_net_quote_not_simulated_or_fill_guarantee",
    })
    return data


def curve_sell_depth_ratio(row, position_lamports: int) -> float | None:
    """Executable sell depth from the quorum curve reserves.

    Same definition as the Jupiter ladder (``collector/sell_depth.py``):
    the largest of 1x/2x/3x/5x the intended position whose sell impact
    stays inside the 2 pp route-impact cap, at least two sizes must be
    quotable, and the result is never larger than a size actually
    quoted. The curve is deterministic constant-product math over the
    dual-RPC quorum reserves -- this is the venue's own quote function
    (``quote_curve_round_trip``), not displayed-liquidity inference.
    Gross impact is used, matching the ladder's route-impact semantics;
    venue/transfer fees are already charged in the round-trip cost.
    """
    record = _record(row)
    if not record or record.get("provider_quorum") is not True:
        return None
    if record.get("curve_complete") is not False or record.get("quote_mint") is not None:
        return None
    if (isinstance(position_lamports, bool)
            or not isinstance(position_lamports, int) or position_lamports <= 0):
        return None
    reserves = {
        key: _whole(record.get(key)) for key in (
            "virtual_token_reserves", "virtual_quote_reserves",
            "real_token_reserves", "real_quote_reserves",
            "token_total_supply", "slot",
        )
    }
    if any(value is None or value <= 0 for value in reserves.values()):
        return None
    state = CurveState(
        mint=str(record.get("mint") or ""),
        address=str(record.get("curve_address") or ""),
        slot=reserves["slot"],
        virtual_token_reserves=reserves["virtual_token_reserves"],
        virtual_quote_reserves=reserves["virtual_quote_reserves"],
        real_token_reserves=reserves["real_token_reserves"],
        real_quote_reserves=reserves["real_quote_reserves"],
        token_total_supply=reserves["token_total_supply"],
        complete=False,
        creator=str(record.get("creator") or ""),
        quote_mint=None,
    )
    quotable = []
    passed = []
    for multiple in DEPTH_MULTIPLES:
        try:
            quote = quote_curve_round_trip(state, position_lamports * multiple)
        except ValueError:
            continue
        quotable.append(multiple)
        impact = _finite(quote.get("sell_impact_pct_gross"))
        if impact is not None and Decimal(str(impact)) <= MAX_ROUTE_IMPACT_PCT:
            passed.append(multiple)
    if len(quotable) < MIN_SUCCESSFUL_SIZES:
        return None
    if not passed:
        return 0.0
    return float(max(passed))


def select_valid_curve_quote(rows, *, now: datetime, quorum_fields: dict):
    """First (newest) curve row that passes full validation, or (None, None).

    Selection must match validation: the newest persisted row can be
    priority-incomplete (fee schedule complete, chain costs not) and
    would otherwise mask an earlier fully valid row inside the 120 s
    freshness window (production 2026-12-17, execution missing 1/2 hot).
    """
    for row in rows or []:
        data = curve_execution_data(row, now=now, quorum_fields=quorum_fields)
        if data is not None:
            return row, data
    return None, None
