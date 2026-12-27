"""Conservative on-chain capital-flow analytics.

This module never equates wallet transfers with beneficial ownership. It only
aggregates quote notional when a transaction contains exactly one decoded swap
for the same actor/token and the owner-level quote delta has a single, consistent
quote asset. Ambiguous events remain visible as exclusions. A native-SOL
legacy curve sell has no quote-token delta by construction; it is tagged in
``details`` (see MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL) so coverage
denominators can exclude it without hiding it, while every other missing,
ambiguous or single-source event keeps blocking.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

SUPPORTED_QUOTE_MINTS = {
    "So11111111111111111111111111111111111111112": "SOL",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": "USDC",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB": "USDT",
}
SUPPORTED_QUOTE_DECIMALS = {
    "So11111111111111111111111111111111111111112": 9,
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v": 6,
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB": 6,
}

# A legacy Pump bonding-curve ``sell`` settles in native SOL: its IDL account
# list has a ``mint`` but no ``quote_mint``/quote token account, so the decoder
# leaves the event quote mint unset and no owner-level quote-token delta can
# exist by construction. The wallet lamport delta is not swap notional (it
# mixes fees/rent/other transfers), so such an event can never be
# quote-attributed no matter how healthy the providers are. It stays
# ``attribution_status='missing_quote'`` (the persisted status vocabulary is
# fixed by the DB CHECK constraint) and is distinguished only in ``details``
# via this kind, so coverage consumers can exclude it from their denominator
# while still counting/exposing it. Every other ``missing_quote`` is
# unattributed and must keep blocking (fail-closed).
MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL = (
    "native_sol_curve_sell_unattributable_by_construction"
)
MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY = (
    "native_sol_curve_buy_unattributable_by_construction"
)
MISSING_QUOTE_KIND_UNATTRIBUTED = "unattributed_missing_quote"


def _positive_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number > 0 else None


def _is_native_sol_curve_missing_quote(
    relation: str,
    balance_delta: dict[str, Any] | None,
    same_actor_token_swap_count: int,
    instruction_quote: dict[str, Any] | None,
) -> bool:
    """True only for a native-SOL curve swap unattributable by construction.

    Batch 28: the buy side is symmetric to the sell (legacy curve
    ``buy``/``buy_v2`` settles in native SOL with no quote-token
    delta); excluding only sells meant every dual-decoded regular
    buy lowered the flow coverage that later blocked Enter.

    All of the following must hold; anything else is a real attribution
    failure and stays in the coverage denominator:

    - single same-actor/token swap (multi-swap stays ambiguous/blocking);
    - the decoder resolved no quote mint for the instruction
      (``instruction_quote`` present with ``quote_mint``/amount/source all
      unset). PumpSwap and ``*_v2`` instructions always resolve a quote
      mint, so their missing quote is indistinguishable from a real failure
      at this layer and is never excluded;
    - balance extraction ran on present meta and reconciled the token leg
      (``quote_delta_missing`` with a direction-consistent token
      delta: negative for a sell, positive for a buy), found zero
      nonzero quote candidates among the considered
      quote mints, and did not treat native SOL as quote. ``meta_missing``,
      ``invalid_balances``, ``token_delta_missing``, direction mismatches
      and ``quote_delta_ambiguous`` therefore never qualify.
    """
    if relation not in {"bought", "sold"} or same_actor_token_swap_count != 1:
        return False
    if not isinstance(instruction_quote, dict):
        return False
    # Batch 30: *_v2/PumpSwap resolve quote_mint=wSOL even when
    # settlement is native SOL and no wSOL token delta exists.
    # That is by-construction only with the full proof below
    # (zero nonzero quote candidates etc.); USDC/USDT or any
    # exact instruction amount/source still blocks.
    if (
        "quote_mint" not in instruction_quote
        or instruction_quote.get("quote_mint") not in (
            None, "So11111111111111111111111111111111111111112")
        or instruction_quote.get("quote_amount_raw") is not None
        or instruction_quote.get("source")
    ):
        return False
    if not isinstance(balance_delta, dict):
        return False
    token_delta = balance_delta.get("token_delta_raw")
    details = balance_delta.get("details")
    return (
        balance_delta.get("balance_status") == "quote_delta_missing"
        and balance_delta.get("direction_consistent") is True
        and balance_delta.get("quote_direction_consistent") is None
        and balance_delta.get("quote_mint") is None
        and balance_delta.get("quote_delta_raw") is None
        and isinstance(token_delta, int)
        and not isinstance(token_delta, bool)
        and (token_delta < 0 if relation == "sold" else token_delta > 0)
        and isinstance(details, dict)
        and details.get("quote_candidates_with_nonzero_delta") == 0
        and not isinstance(details.get("quote_candidates_with_nonzero_delta"), bool)
        and details.get("native_sol_is_not_quote") is True
    )


def classify_capital_flow_event(
    relation: str, balance_delta: dict[str, Any] | None, same_actor_token_swap_count: int,
    instruction_quote: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Map one decoded swap to an auditable flow row without inventing notional."""
    if relation not in {"bought", "sold"}:
        raise ValueError("unsupported_flow_relation")
    if same_actor_token_swap_count < 1:
        raise ValueError("invalid_same_actor_token_swap_count")
    status = "unreconciled_token_delta"
    quote_mint = None
    amount_raw = None
    decimals = None
    source = "none"
    details = {"same_actor_token_swap_count": same_actor_token_swap_count}
    if (relation == "bought" and same_actor_token_swap_count == 1
            and isinstance(instruction_quote, dict)):
        quote_mint = instruction_quote.get("quote_mint")
        amount_raw = _positive_int(instruction_quote.get("quote_amount_raw"))
        decimals = instruction_quote.get("quote_decimals")
        source = instruction_quote.get("source") or ""
        if (quote_mint in SUPPORTED_QUOTE_MINTS and amount_raw is not None
                and decimals == SUPPORTED_QUOTE_DECIMALS.get(quote_mint)
                and source in {
                    "pump_idl_buy_exact_quote_in_v2",
                    "pumpswap_idl_buy_exact_quote_in_v2",
                    # Batch 28: decoder emits the non-v2 PumpSwap
                    # exact-quote-in source too; rejecting it made
                    # those buys missing_quote coverage blockers.
                    "pumpswap_idl_buy_exact_quote_in",
                }):
            return {
                "attribution_status": "single_swap_instruction_quote_exact",
                "quote_mint": quote_mint,
                "quote_amount_raw": amount_raw,
                "quote_decimals": decimals,
                "source_attribution": source,
                "direction": "inflow_to_token",
                "details": {
                    **details,
                    "instruction_quote_amount_raw": str(amount_raw),
                    "instruction_quote_source": source,
                    "quote_semantics": "exact_quote_in_instruction_argument_not_wallet_lamport_delta",
                },
            }
    if same_actor_token_swap_count > 1:
        status = "ambiguous_transaction_quote"
    elif balance_delta is None:
        status = "missing_quote"
    elif balance_delta.get("balance_status") != "complete":
        status = (
            "ambiguous_transaction_quote"
            if balance_delta.get("balance_status") == "quote_delta_ambiguous"
            else "missing_quote"
        )
    else:
        quote_mint = balance_delta.get("quote_mint")
        raw = balance_delta.get("quote_delta_raw")
        if isinstance(raw, bool):
            raw = None
        try:
            amount_raw = abs(int(raw)) if raw is not None else None
        except (TypeError, ValueError, OverflowError):
            amount_raw = None
        decimals = balance_delta.get("quote_decimals")
        source = balance_delta.get("quote_delta_attribution") or "unknown"
        if amount_raw is None or amount_raw <= 0 or not isinstance(decimals, int) or isinstance(decimals, bool) or not 0 <= decimals <= 18:
            status = "missing_quote"
            quote_mint = None
            amount_raw = None
            decimals = None
        elif quote_mint not in SUPPORTED_QUOTE_MINTS:
            status = "unsupported_quote_asset"
        elif balance_delta.get("direction_consistent") is not True or balance_delta.get("quote_direction_consistent") is not True:
            status = "unreconciled_token_delta"
            quote_mint = None
            amount_raw = None
            decimals = None
        elif source != "owner_net_transaction_delta_not_instruction_amount":
            status = "missing_quote"
            quote_mint = None
            amount_raw = None
            decimals = None
        else:
            status = "single_swap_quote_reconciled"
    if status == "missing_quote":
        # Distinguish the by-construction native-SOL curve sell from a real
        # attribution failure in details only: the status vocabulary is fixed
        # by the DB CHECK constraint. Consumers may drop the former from a
        # coverage denominator (still counting/exposing it); the latter, and
        # ambiguous/single-source events, keep blocking.
        by_construction = _is_native_sol_curve_missing_quote(
            relation, balance_delta, same_actor_token_swap_count, instruction_quote,
        )
        details = {
            **details,
            "missing_quote_kind": (
                (MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_SELL
                 if relation == "sold"
                 else MISSING_QUOTE_KIND_NATIVE_SOL_CURVE_BUY)
                if by_construction else MISSING_QUOTE_KIND_UNATTRIBUTED
            ),
            "coverage_denominator_excluded": by_construction,
            "balance_status": (
                balance_delta.get("balance_status")
                if isinstance(balance_delta, dict) else None
            ),
        }
        if by_construction:
            details["coverage_exclusion_reason"] = (
                "legacy_curve_swap_settles_in_native_sol_without_quote_token_"
                "account_delta;wallet_lamport_delta_is_not_swap_notional"
            )
    return {
        "attribution_status": status,
        "quote_mint": quote_mint,
        "quote_amount_raw": amount_raw,
        "quote_decimals": decimals,
        "source_attribution": source,
        "direction": "inflow_to_token" if relation == "bought" else "outflow_from_token",
        "details": details,
    }


def aggregate_token_flows(events: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize one token/quote pair without imputing ambiguous quote amounts.

    Required event fields: actor_wallet, relation, quote_mint, quote_delta_raw,
    quote_decimals, balance_status, quote_delta_attribution, observed_at,
    signature, event_index, program_id. Caller must supply the complete decoded
    same-transaction event set for the analysis window.
    """
    # Deduplicate the raw event set before counting swaps per actor/transaction.
    # Retransmitted provider copies of one instruction must not create false ambiguity.
    deduplicated: list[dict[str, Any]] = []
    seen: set[tuple[str, int, str]] = set()
    for event in events:
        if event.get("relation") not in {"bought", "sold"}:
            continue
        try:
            event_index = int(event.get("event_index", -1))
        except (TypeError, ValueError, OverflowError):
            continue
        identity = (str(event.get("signature")), event_index, str(event.get("program_id")))
        if identity in seen:
            continue
        seen.add(identity)
        deduplicated.append(event)

    transaction_counts: dict[tuple[str, str], int] = defaultdict(int)
    for event in deduplicated:
        transaction_counts[(str(event.get("signature")), str(event.get("actor_wallet")))] += 1

    grouped: dict[tuple[str, int], dict[str, Any]] = {}
    excluded: dict[str, int] = defaultdict(int)
    for event in deduplicated:
        relation = event.get("relation")

        status = event.get("balance_status")
        quote_mint = event.get("quote_mint")
        amount_raw = _positive_int(abs(event.get("quote_delta_raw") or 0))
        decimals = event.get("quote_decimals")
        if transaction_counts[(str(event.get("signature")), str(event.get("actor_wallet")))] != 1:
            excluded["multiple_same_actor_swaps_in_transaction"] += 1
            continue
        if status != "complete" or event.get("direction_consistent") is not True or event.get("quote_direction_consistent") is not True:
            excluded[str(status or "unknown_balance_status")] += 1
            continue
        if event.get("quote_delta_attribution") != "owner_net_transaction_delta_not_instruction_amount":
            excluded["unsupported_quote_attribution"] += 1
            continue
        if quote_mint not in SUPPORTED_QUOTE_MINTS:
            excluded["unsupported_quote_asset"] += 1
            continue
        if amount_raw is None or isinstance(decimals, bool) or not isinstance(decimals, int) or not 0 <= decimals <= 18:
            excluded["invalid_quote_amount_or_decimals"] += 1
            continue

        key = (quote_mint, decimals)
        bucket = grouped.setdefault(key, {
            "quote_mint": quote_mint,
            "quote_symbol": SUPPORTED_QUOTE_MINTS[quote_mint],
            "quote_decimals": decimals,
            "buy_quote_raw": 0,
            "sell_quote_raw": 0,
            "buyers": set(),
            "sellers": set(),
            "event_count": 0,
            "wallet_buy_raw": defaultdict(int),
            "wallet_sell_raw": defaultdict(int),
        })
        if relation == "bought":
            bucket["buy_quote_raw"] += amount_raw
            bucket["buyers"].add(str(event["actor_wallet"]))
            bucket["wallet_buy_raw"][str(event["actor_wallet"])] += amount_raw
        else:
            bucket["sell_quote_raw"] += amount_raw
            bucket["sellers"].add(str(event["actor_wallet"]))
            bucket["wallet_sell_raw"][str(event["actor_wallet"])] += amount_raw
        bucket["event_count"] += 1

    pairs = []
    for bucket in grouped.values():
        buys = bucket["buy_quote_raw"]
        sells = bucket["sell_quote_raw"]
        total = buys + sells
        wallet_volumes = [
            buy + bucket["wallet_sell_raw"].get(wallet, 0)
            for wallet, buy in bucket["wallet_buy_raw"].items()
        ]
        for wallet, sell in bucket["wallet_sell_raw"].items():
            if wallet not in bucket["wallet_buy_raw"]:
                wallet_volumes.append(sell)
        shares = [Decimal(value) / Decimal(total) for value in wallet_volumes] if total else []
        hhi = sum((share * share for share in shares), Decimal(0))
        pairs.append({
            "quote_mint": bucket["quote_mint"],
            "quote_symbol": bucket["quote_symbol"],
            "quote_decimals": bucket["quote_decimals"],
            "buy_quote_raw": str(buys),
            "sell_quote_raw": str(sells),
            "net_quote_raw": str(buys - sells),
            "gross_quote_raw": str(total),
            "unique_buyers": len(bucket["buyers"]),
            "unique_sellers": len(bucket["sellers"]),
            "reconciled_event_count": bucket["event_count"],
            "wallet_volume_hhi": str(hhi),
            "top_wallet_volume_share": str(max(shares)) if shares else None,
            "notional_unit": "raw_quote_units",
        })
    pairs.sort(key=lambda row: row["gross_quote_raw"], reverse=True)
    return {
        "pairs": pairs,
        "excluded_event_count": sum(excluded.values()),
        "exclusion_reasons": dict(sorted(excluded.items())),
        "capital_flow_semantics": "reconciled_owner_net_transaction_quote_delta_single_swap_only",
        "ownership_semantics": "wallet_addresses_are_not_beneficial_owner_identity",
        "native_sol_lamport_deltas_used_as_swap_notional": False,
    }


def classify_flow_regime(
    current_net_quote_raw: int,
    previous_net_quote_raw: int | None,
    current_unique_buyers: int,
    current_unique_sellers: int,
    top_wallet_share: Decimal | None,
) -> str:
    """Conservative descriptive labels; never a trade signal on their own."""
    if current_net_quote_raw > 0 and current_unique_buyers > current_unique_sellers:
        if top_wallet_share is not None and top_wallet_share >= Decimal("0.50"):
            return "positive_net_flow_concentrated"
        if previous_net_quote_raw is not None and current_net_quote_raw > previous_net_quote_raw:
            return "positive_net_flow_accelerating"
        return "positive_net_flow"
    if current_net_quote_raw < 0 and current_unique_sellers > current_unique_buyers:
        return "negative_net_flow_distribution"
    if current_net_quote_raw == 0:
        return "balanced_or_no_reconciled_flow"
    return "mixed_flow"


def trace_funding_paths(
    transfers: list[dict[str, Any]], start_wallet: str, max_hops: int = 3,
    max_age_seconds: int = 3600, direction: str = "outgoing",
) -> dict[str, Any]:
    """Return bounded direct-transfer paths; cycles and stale links are excluded.

    outgoing follows funds sent by the start wallet; incoming walks backward to
    observed funders. Neither direction establishes beneficial ownership.
    """
    if not 1 <= max_hops <= 5 or not 1 <= max_age_seconds <= 86400:
        raise ValueError("invalid_trace_bounds")
    if direction not in {"outgoing", "incoming"}:
        raise ValueError("invalid_trace_direction")
    adjacency: dict[str, list[dict[str, Any]]] = defaultdict(list)
    now = datetime.now(timezone.utc)
    for row in transfers:
        if row.get("evidence_status") != "direct_transfer":
            continue
        observed = row.get("observed_at")
        try:
            observed_at = datetime.fromisoformat(str(observed).replace("Z", "+00:00"))
            if observed_at.tzinfo is None:
                continue
            age = (now - observed_at.astimezone(timezone.utc)).total_seconds()
        except (TypeError, ValueError):
            continue
        if age < -30 or age > max_age_seconds:
            continue
        if row.get("source_wallet") and row.get("destination_wallet"):
            origin = str(row["source_wallet"] if direction == "outgoing" else row["destination_wallet"])
            adjacency[origin].append(row)

    paths: list[dict[str, Any]] = []
    stack = [(start_wallet, [start_wallet], [], 0)]
    while stack:
        wallet, nodes, edges, hops = stack.pop()
        if hops >= max_hops:
            continue
        for edge in adjacency.get(wallet, []):
            destination = str(edge["destination_wallet"] if direction == "outgoing" else edge["source_wallet"])
            if destination in nodes:
                continue
            next_nodes = nodes + [destination]
            next_edges = edges + [edge]
            paths.append({
                "wallet_path": next_nodes,
                "transfer_evidence": next_edges,
                "hops": hops + 1,
                "trace_semantics": "observed_direct_transfers_not_proven_common_ownership",
            })
            stack.append((destination, next_nodes, next_edges, hops + 1))
    return {"start_wallet": start_wallet, "max_hops": max_hops,
            "direction": direction, "paths": paths}


