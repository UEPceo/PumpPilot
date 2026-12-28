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
- ``pumpswap`` (graduated mints, boost pools included, 2026-12-18):
  dual-RPC quorum pool state (byte-identical pool/vaults/mint/fee
  accounts, slot gap <=32), priced on effective quote reserves
  (vault + signed virtual_quote_reserves) with the sell payout checked
  against real reserves (vault - protocol/creator fee buckets), a
  fee-schedule-complete net round trip at the exact 0.03 SOL size,
  sell depth recomputed from the same persisted reserves at
  1x/2x/3x/5x under the same 2 pp cap, and the decision-boundary
  fresh quote for the <=3 s sell-quote freshness gate. The payload
  must recompute exactly from its persisted reserves; ``execution_ready``
  stays ``False`` (no transaction built or simulated). Jupiter keeps
  precedence when it routes; PumpSwap proves the graduated mints
  Jupiter cannot route (boost pools).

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


def _contract_proof_ok(payload: dict) -> bool:
    """Batch 26: when present, the economic contract must state
    quote-estimate (never observed) costs and the post-buy sell
    proof must verify state continuity. Legacy payloads without
    the fields keep previous behaviour."""
    contract = payload.get("economic_contract")
    if contract is not None:
        if not isinstance(contract, dict):
            return False
        if contract.get("cost_basis") != "quote_estimate_not_observed":
            return False
        if contract.get("observed_complete") is not False:
            return False
        if contract.get("execution_ready") is not False:
            return False
    proof = payload.get("post_buy_sell_proof")
    if proof is not None:
        if not isinstance(proof, dict):
            return False
        if proof.get("sell_priced_on") != "post_buy_state":
            return False
        if proof.get("state_continuity_verified") is not True:
            return False
        if proof.get("execution_ready") is not False:
            return False
    return True


def _rent_provenance_core_ok(provenance) -> int | None:
    """Validate dual-RPC measured ATA rent provenance (recovered #690).

    Returns the proven reserve lamports, or None when the provenance
    does not re-derive: dual-RPC agreement markers, distinct provider
    hosts, and an account data length whose implied extension set
    (inverted from the sizing rules) matches the claimed one exactly.
    """
    if not isinstance(provenance, dict):
        return None
    if (provenance.get("status") != "verified_dual_rpc"
            or provenance.get("provider_values_match") is not True
            or provenance.get("ata_existence") != "unknown_assume_missing"
            or provenance.get("reserve_semantics")
            != "maximum_required_if_ata_missing"
            or provenance.get("rent_method")
            != "getMinimumBalanceForRentExemption"
            or provenance.get("commitment") != "confirmed"):
        return None
    host_a = provenance.get("provider_a_host")
    host_b = provenance.get("provider_b_host")
    if not isinstance(host_a, str) or not host_a \
            or not isinstance(host_b, str) or not host_b or host_a == host_b:
        return None
    data_len = provenance.get("account_data_len")
    if isinstance(data_len, bool) or not isinstance(data_len, int) \
            or data_len <= 0:
        return None
    extensions = provenance.get("account_extensions")
    if (not isinstance(extensions, list)
            or any(isinstance(v, bool) or not isinstance(v, int) or v < 0
                   for v in extensions)
            or extensions != sorted(set(extensions))):
        return None
    try:
        from .pump_ata_rent import account_extensions_for_data_len
        expected = account_extensions_for_data_len(
            provenance.get("token_program"), data_len)
    except Exception:
        return None
    if list(expected) != extensions:
        return None
    reserve = _whole(provenance.get("rent_reserve_lamports"))
    if reserve is None or reserve <= 0:
        return None
    return reserve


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
    if not _contract_proof_ok(net):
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
    # Measured rent (recovered #690): a payload claiming the measured
    # basis must carry provenance that re-derives, and its reserve /
    # cash totals must recompute. Payloads without provenance keep
    # the batch-26 labelled paths (legacy exact, or Token-2022
    # conservative reserve with rent_exact False).
    provenance = chain.get("rent_reserve_provenance")
    if provenance is None:
        if chain.get("rent_basis") == "dual_rpc_measured_exact_account_size":
            return None
    else:
        if chain.get("rent_basis") != "dual_rpc_measured_exact_account_size" \
                or chain.get("rent_exact") is not True \
                or chain.get("rent_actual_deposit_known") is not False:
            return None
        reserve = _rent_provenance_core_ok(provenance)
        buy_deposit = _whole(chain.get("buy_ata_rent_deposit_lamports"))
        sell_deposit = _whole(chain.get("sell_ata_rent_deposit_lamports"))
        if reserve is None or buy_deposit != reserve or sell_deposit != 0:
            return None
        if _whole(chain.get("rent_reserve_total_lamports")) \
                != buy_deposit + sell_deposit:
            return None
        execution_total = sum(_whole(chain.get(key)) for key in (
            "buy_network_fee_lamports", "sell_network_fee_lamports",
            "buy_priority_fee_lamports", "sell_priority_fee_lamports",
            "buy_jito_tip_lamports", "sell_jito_tip_lamports",
        ))
        quote_input = _whole(net.get("quote_input_lamports"))
        if quote_input is None or _whole(
                chain.get("cash_required_total_lamports")) != (
                quote_input + execution_total + buy_deposit + sell_deposit):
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
    # Rent is reserved capital, not a cost (recovered #690): expose
    # the reserve and the total cash a fill must have available, and
    # leave the legacy cost field null for this venue. Rows persisted
    # before the reserve fields existed fall back to the deposit sum.
    rent_reserve_total = _whole(chain.get("rent_reserve_total_lamports"))
    if rent_reserve_total is None:
        rent_reserve_total = (
            _whole(chain["buy_ata_rent_deposit_lamports"])
            + _whole(chain["sell_ata_rent_deposit_lamports"]))
    cash_required_total = _whole(chain.get("cash_required_total_lamports"))
    if cash_required_total is None:
        cash_required_total = (
            quote_input
            + sum(
                _whole(chain[f"{side}_{kind}_fee_lamports"])
                for side in ("buy", "sell")
                for kind in ("network", "priority"))
            + _whole(chain["buy_jito_tip_lamports"])
            + _whole(chain["sell_jito_tip_lamports"])
            + rent_reserve_total)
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
        "rent_and_ata_cost_lamports": None,
        "rent_and_ata_reserve_lamports": rent_reserve_total,
        "cash_required_total_lamports": cash_required_total,
        "rent_exact": chain.get("rent_exact"),
        "rent_reserve_provenance": chain.get("rent_reserve_provenance"),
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


# ---------------------------------------------------------------------------
# PumpSwap venue (graduated mints, boost pools included; 2026-12-18).
#
# The dual-RPC PumpSwap producer now persists the quorum reserve state
# (base vault, quote vault, signed virtual_quote_reserves, protocol/
# creator fee buckets, effective/real reserves, boost sigma) and gross
# impacts in the quote payload, so the envelope can recompute the exact
# round trip and sell depth from the same reserves instead of trusting
# amounts alone. Pricing uses effective reserves (vault + virtual);
# sell payout must fit real reserves (vault - fee buckets, post-buy).
# Same thresholds as every venue: component age <=120 s, exact 0.03 SOL
# size, depth ratio >=2 under the 2 pp cap, impacts 3/5 pp, complete
# fee schedule (venue + Token-2022 transfer + signature + dual-RPC
# priority + explicit Jito policy-zero + ATA rent cash). The component
# stays partial and execution_ready False: no transaction is built or
# simulated. Anything stale, arithmetically inconsistent, negative-
# sigma, special-fee or priority-incomplete yields None (missing).
VENUE_PUMPSWAP = "pumpswap"
PUMPSWAP_QUOTE_SOURCE = "pumpfun_pumpswap_dual_rpc"
PUMPSWAP_QUOTE_SIZE_LAMPORTS = 30_000_000


def _pumpswap_payload(record: dict) -> dict | None:
    payload = _json_object(record.get("quote_payload"))
    return payload


def _pumpswap_snapshot_stub(payload: dict):
    """Rebuild the minimal snapshot the quote math reads, or None."""
    from types import SimpleNamespace

    from .pump_account_decoders import TransferFee, Token2022TransferFeeConfig
    from .pumpfun_net_quote import PumpFeeRates

    reserves = {
        key: _whole(payload.get(key)) for key in (
            "base_reserve_raw", "quote_vault_raw",
            "virtual_quote_reserves_raw", "protocol_fees_raw",
            "creator_fees_raw", "effective_quote_reserves_raw",
            "real_quote_reserves_raw", "boost_sigma_raw",
        )
    }
    if any(value is None for value in reserves.values()):
        return None
    if (reserves["base_reserve_raw"] <= 0
            or reserves["quote_vault_raw"] < 0
            or reserves["protocol_fees_raw"] < 0
            or reserves["creator_fees_raw"] < 0
            or reserves["boost_sigma_raw"] < 0
            or reserves["real_quote_reserves_raw"] < 0
            or reserves["effective_quote_reserves_raw"] <= 0):
        return None
    if (reserves["effective_quote_reserves_raw"]
            != reserves["quote_vault_raw"]
            + reserves["virtual_quote_reserves_raw"]
            or reserves["real_quote_reserves_raw"]
            != reserves["quote_vault_raw"]
            - reserves["protocol_fees_raw"]
            - reserves["creator_fees_raw"]
            or reserves["boost_sigma_raw"]
            != reserves["virtual_quote_reserves_raw"]
            + reserves["protocol_fees_raw"]
            + reserves["creator_fees_raw"]
            or reserves["effective_quote_reserves_raw"]
            != reserves["real_quote_reserves_raw"]
            + reserves["boost_sigma_raw"]):
        return None
    rates = payload.get("fee_rates")
    if not isinstance(rates, dict):
        return None
    protocol = _whole(rates.get("protocol_fee_bps"))
    creator = _whole(rates.get("creator_fee_bps"))
    lp = _whole(rates.get("lp_fee_bps"))
    if None in (protocol, creator, lp) or min(protocol, creator, lp) < 0 \
            or max(protocol, creator, lp) > 10_000:
        return None
    transfer_bps = payload.get("transfer_fee_bps")
    transfer_max = payload.get("transfer_fee_maximum_raw")
    transfer_cfg = None
    if transfer_bps is not None or transfer_max is not None:
        bps = _whole(transfer_bps)
        maximum = _whole(transfer_max)
        if bps is None or maximum is None or not 0 <= bps <= 10_000 \
                or maximum < 0:
            return None
        fee = TransferFee(epoch=0, maximum_fee=maximum, basis_points=bps)
        transfer_cfg = Token2022TransferFeeConfig(older=fee, newer=fee)
    return SimpleNamespace(
        pool=SimpleNamespace(
            virtual_quote_reserves=reserves["virtual_quote_reserves_raw"],
            protocol_fees=reserves["protocol_fees_raw"],
            creator_fees=reserves["creator_fees_raw"],
            is_mayhem_mode=False, is_cashback_coin=False,
        ),
        base_vault=SimpleNamespace(amount_raw=reserves["base_reserve_raw"]),
        quote_vault=SimpleNamespace(amount_raw=reserves["quote_vault_raw"]),
        fee_rates=PumpFeeRates(
            protocol_fee_bps=protocol, creator_fee_bps=creator,
            lp_fee_bps=lp),
        base_transfer_fee=transfer_cfg,
        fee_epoch=0,
    )


def _validated_pumpswap_quote(record: dict) -> dict | None:
    """Persisted PumpSwap quote, only if it recomputes exactly.

    The payload is accepted only when the full round trip (venue fees,
    transfer fees, impacts, reserve identities, sell payout within real
    reserves) recomputes from the persisted quorum reserves at the
    exact 0.03 SOL size, and chain costs are complete: signature +
    dual-RPC priority (common-sample quorum, no error) + explicit Jito
    policy-zero on both legs, ATA rent cash known.
    """
    payload = _pumpswap_payload(record)
    if payload is None:
        return None
    if payload.get("execution_ready") is not False:
        return None
    if not _contract_proof_ok(payload):
        return None
    if payload.get("costs_complete") is not True:
        return None
    if payload.get("cash_requirements_complete") is not True:
        return None
    if payload.get("jito_tip_policy") != "not_routed_in_paper":
        return None
    if payload.get("priority_fee_error") is not None:
        return None
    common = _whole(payload.get("priority_fee_common_samples"))
    if common is None or common < 8:
        return None
    if _whole(payload.get("priority_fee_cu_price_micro_lamports")) is None:
        return None
    quote_input = _whole(payload.get("quote_input_raw"))
    row_size = _whole(record.get("quote_input_raw"))
    if quote_input != PUMPSWAP_QUOTE_SIZE_LAMPORTS or row_size != quote_input:
        return None
    for key in (
        "buy_network_fee_raw", "sell_network_fee_raw",
        "buy_priority_fee_raw", "sell_priority_fee_raw",
        "buy_jito_tip_raw", "sell_jito_tip_raw",
        "buy_rent_deposit_raw", "sell_rent_deposit_raw",
    ):
        value = _whole(payload.get(key))
        if value is None or value < 0:
            return None
    if _whole(payload.get("buy_jito_tip_raw")) != 0 \
            or _whole(payload.get("sell_jito_tip_raw")) != 0:
        return None
    # Measured rent (recovered #690): same rule as the curve venue.
    # PumpSwap keeps its own rent accounting fields; only the
    # measurement provenance is shared.
    provenance = payload.get("rent_reserve_provenance")
    if provenance is None:
        if payload.get("rent_basis") == "dual_rpc_measured_exact_account_size":
            return None
    else:
        if payload.get("rent_basis") != "dual_rpc_measured_exact_account_size" \
                or payload.get("rent_exact") is not True:
            return None
        reserve = _rent_provenance_core_ok(provenance)
        buy_rent = _whole(payload.get("buy_rent_deposit_raw"))
        sell_rent = _whole(payload.get("sell_rent_deposit_raw"))
        if reserve is None or buy_rent != reserve or sell_rent != 0:
            return None
        if _whole(payload.get("rent_deposit_raw")) != buy_rent + sell_rent:
            return None
        execution_total = sum(_whole(payload.get(key)) for key in (
            "buy_network_fee_raw", "sell_network_fee_raw",
            "buy_priority_fee_raw", "sell_priority_fee_raw",
            "buy_jito_tip_raw", "sell_jito_tip_raw",
        ))
        if _whole(payload.get("cash_required_extra_raw")) != (
                execution_total + buy_rent + sell_rent):
            return None
    stub = _pumpswap_snapshot_stub(payload)
    if stub is None:
        return None
    from .pumpswap_quotes import PumpSwapQuoteError, quote_pumpswap_round_trip
    try:
        recomputed = quote_pumpswap_round_trip(
            stub, quote_input,
            buy_network_fee_raw=_whole(payload["buy_network_fee_raw"]),
            sell_network_fee_raw=_whole(payload["sell_network_fee_raw"]),
            buy_priority_fee_raw=_whole(payload["buy_priority_fee_raw"]),
            sell_priority_fee_raw=_whole(payload["sell_priority_fee_raw"]),
            buy_jito_tip_raw=0, sell_jito_tip_raw=0,
            buy_rent_raw=_whole(payload["buy_rent_deposit_raw"]),
            sell_rent_raw=_whole(payload["sell_rent_deposit_raw"]),
        )
    except (PumpSwapQuoteError, ValueError, AttributeError):
        return None
    for key in (
        "buy_base_gross_raw", "buy_transfer_fee_raw", "base_received_raw",
        "sell_transfer_fee_raw", "base_delivered_to_pool_raw",
        "sell_quote_gross_raw", "buy_protocol_fee_raw", "buy_lp_fee_raw",
        "buy_creator_fee_raw", "sell_protocol_fee_raw", "sell_lp_fee_raw",
        "sell_creator_fee_raw", "sell_quote_net_raw",
        "trading_net_pnl_raw", "trading_net_return_bps",
    ):
        if _whole(payload.get(key)) != getattr(recomputed, key):
            return None
    if payload.get("buy_impact_pct_gross") != recomputed.buy_impact_pct_gross \
            or payload.get("sell_impact_pct_gross") \
            != recomputed.sell_impact_pct_gross:
        return None
    if _whole(payload.get("sell_quote_net_raw")) <= 0:
        return None
    return payload


def pumpswap_round_trip_cost_fraction(payload: dict) -> float | None:
    """All-in measured cost, same formula as curve/Jupiter producers."""
    quote_input = _whole(payload.get("quote_input_raw"))
    sell_net = _whole(payload.get("sell_quote_net_raw"))
    if quote_input is None or quote_input <= 0 or sell_net is None \
            or sell_net <= 0:
        return None
    legs = []
    for side in ("buy", "sell"):
        signature = _whole(payload.get(f"{side}_network_fee_raw"))
        priority = _whole(payload.get(f"{side}_priority_fee_raw"))
        jito = _whole(payload.get(f"{side}_jito_tip_raw"))
        if None in (signature, priority, jito) \
                or min(signature, priority, jito) < 0:
            return None
        legs.append((signature, priority, jito))
    from .all_in_cost_model import (
        DECLARED_FAILURE_PRIOR, AttemptCostError,
        ex_ante_failure_cost_lamports,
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


def pumpswap_execution_data(row, *, now: datetime, quorum_fields: dict) -> dict | None:
    """Typed execution component data from a persisted PumpSwap quote row."""
    record = _record(row)
    if not record:
        return None
    pool_address = record.get("pool_address")
    if not isinstance(pool_address, str) or not pool_address:
        return None
    slot = _whole(record.get("slot"))
    if slot is None or slot <= 0:
        return None
    age_ms = curve_quote_age_ms(record, now=now)
    if age_ms is None or age_ms > CURVE_QUOTE_MAX_AGE_MS:
        return None
    payload = _validated_pumpswap_quote(record)
    if payload is None:
        return None
    buy_impact = _finite(payload.get("buy_impact_pct_gross"))
    sell_impact = _finite(payload.get("sell_impact_pct_gross"))
    if buy_impact is None or sell_impact is None:
        return None
    if not (0.0 <= buy_impact <= 100.0 and 0.0 <= sell_impact <= 100.0):
        return None
    cost = pumpswap_round_trip_cost_fraction(payload)
    if cost is None:
        return None
    quote_input = _whole(payload["quote_input_raw"])
    sell_net = _whole(payload["sell_quote_net_raw"])
    # Rent is reserved capital, not a cost (recovered #690): same
    # explicit-reserve surfacing as the curve venue, over PumpSwap's
    # own accounting fields.
    rent_reserve_total = (
        _whole(payload["buy_rent_deposit_raw"])
        + _whole(payload["sell_rent_deposit_raw"]))
    cash_required_total = (
        quote_input + _whole(payload["cash_required_extra_raw"]))
    data = dict(quorum_fields)
    data["round_trip_cost_fraction"] = cost
    data.update({
        "venue": VENUE_PUMPSWAP,
        "quote_provider": PUMPSWAP_QUOTE_SOURCE,
        "quote_age_ms": age_ms,
        "quote_size_sol": str(Decimal(quote_input) / Decimal(1_000_000_000)),
        "quote_size_lamports": quote_input,
        "pool_address": pool_address,
        "pool_slot": slot,
        "base_reserve_raw": str(_whole(payload["base_reserve_raw"])),
        "quote_vault_raw": str(_whole(payload["quote_vault_raw"])),
        "virtual_quote_reserves_raw": str(
            _whole(payload["virtual_quote_reserves_raw"])),
        "protocol_fees_raw": str(_whole(payload["protocol_fees_raw"])),
        "creator_fees_raw": str(_whole(payload["creator_fees_raw"])),
        "effective_quote_reserves_raw": str(
            _whole(payload["effective_quote_reserves_raw"])),
        "real_quote_reserves_raw": str(
            _whole(payload["real_quote_reserves_raw"])),
        "boost_sigma_raw": str(_whole(payload["boost_sigma_raw"])),
        "buy_out_amount_raw": str(_whole(payload["base_received_raw"])),
        "buy_router": VENUE_PUMPSWAP,
        "buy_route_labels": ["PumpSwap"],
        "buy_price_impact_pct": str(buy_impact),
        "sell_out_amount_lamports": str(sell_net),
        "sell_router": VENUE_PUMPSWAP,
        "sell_route_labels": ["PumpSwap"],
        "sell_price_impact_pct": str(sell_impact),
        "round_trip_route_return_pct": str(
            (Decimal(sell_net) / Decimal(quote_input) - 1) * Decimal(100)),
        "quote_only": True,
        "transaction_built": False,
        "simulated": False,
        "signature_fee_lamports": (
            _whole(payload["buy_network_fee_raw"])
            + _whole(payload["sell_network_fee_raw"])),
        "priority_fee_estimate_lamports": (
            _whole(payload["buy_priority_fee_raw"])
            + _whole(payload["sell_priority_fee_raw"])),
        "rent_and_ata_cost_lamports": None,
        "rent_and_ata_reserve_lamports": rent_reserve_total,
        "cash_required_total_lamports": cash_required_total,
        "rent_exact": payload.get("rent_exact"),
        "rent_reserve_provenance": payload.get("rent_reserve_provenance"),
        "network_fee_total_lamports": sum(
            _whole(payload[f"{side}_{kind}_fee_raw"])
            for side in ("buy", "sell")
            for kind in ("network", "priority")
        ) + _whole(payload["buy_jito_tip_raw"])
        + _whole(payload["sell_jito_tip_raw"]),
        "network_fees_complete": True,
        "buy_network_fees": {
            "signature_fee_lamports": _whole(payload["buy_network_fee_raw"]),
            "priority_fee_lamports": _whole(payload["buy_priority_fee_raw"]),
            "rent_fee_lamports": _whole(payload["buy_rent_deposit_raw"]),
            "jito_tip_lamports": _whole(payload["buy_jito_tip_raw"]),
            "jito_policy": "not_routed_in_paper",
        },
        "sell_network_fees": {
            "signature_fee_lamports": _whole(payload["sell_network_fee_raw"]),
            "priority_fee_lamports": _whole(payload["sell_priority_fee_raw"]),
            "rent_fee_lamports": _whole(payload["sell_rent_deposit_raw"]),
            "jito_tip_lamports": _whole(payload["sell_jito_tip_raw"]),
            "jito_policy": "not_routed_in_paper",
        },
        "transfer_fee_complete": True,
        "execution_ready": False,
        "missing": ["transaction_simulation", "landing_confirmation"],
        "scope": "pumpswap_dual_rpc_net_quote_not_simulated_or_fill_guarantee",
    })
    return data


def pumpswap_sell_depth_ratio(row, position_lamports: int) -> float | None:
    """Executable sell depth from the quorum pool reserves.

    Same definition as the Jupiter ladder and curve depth: largest of
    1x/2x/3x/5x whose sell gross impact stays inside the 2 pp cap, at
    least two sizes quotable, never larger than a size actually
    quoted. Each size is the venue's own round-trip math over the
    persisted reserves, including the real-reserve payout check: a
    size whose sell cannot be paid from real reserves is not quotable,
    so boost sigma never inflates depth.
    """
    record = _record(row)
    if not record:
        return None
    if (isinstance(position_lamports, bool)
            or not isinstance(position_lamports, int)
            or position_lamports <= 0):
        return None
    payload = _validated_pumpswap_quote(record)
    if payload is None:
        return None
    stub = _pumpswap_snapshot_stub(payload)
    if stub is None:
        return None
    from .pumpswap_quotes import PumpSwapQuoteError, quote_pumpswap_round_trip
    quotable = []
    passed = []
    for multiple in DEPTH_MULTIPLES:
        try:
            quote = quote_pumpswap_round_trip(
                stub, position_lamports * multiple)
        except (PumpSwapQuoteError, ValueError, AttributeError):
            continue
        quotable.append(multiple)
        impact = _finite(quote.sell_impact_pct_gross)
        if impact is not None and Decimal(str(impact)) <= MAX_ROUTE_IMPACT_PCT:
            passed.append(multiple)
    if len(quotable) < MIN_SUCCESSFUL_SIZES:
        return None
    if not passed:
        return 0.0
    return float(max(passed))


def select_valid_pumpswap_quote(rows, *, now: datetime, quorum_fields: dict):
    """First (newest) PumpSwap row passing full validation, or (None, None)."""
    for row in rows or []:
        data = pumpswap_execution_data(
            row, now=now, quorum_fields=quorum_fields)
        if data is not None:
            return row, data
    return None, None
