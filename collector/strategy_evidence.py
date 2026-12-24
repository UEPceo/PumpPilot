"""Live strategy-input fields the Rust engine requires and the API used to omit.

Values come from collector observations and RPC payloads the collector already
stores. None means the observation is missing, inconsistent, or stale. A boolean
false or a numeric zero is emitted only when the queried evidence positively
shows absence. This module does not write launch_checkpoints rows; that producer
is separate and deliberately leaves holder, distribution, and executable-sell
columns null.
"""
from __future__ import annotations

import asyncio
import json
import math
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from .funding_links_sql import creator_funding_links_sql
from .provider_pair import healthy_provider_ids
from .sell_depth import executable_sell_depth_ratio
from .token2022_extensions import TOKEN_2022_PROGRAM, TOKEN_PROGRAM

LARGEST_ACCOUNT_CAP = 20
PRIOR_DETAIL_LIMIT = 40
EVENT_ROW_LIMIT = 2_000
# Creator graph edges fetched for the related set; one extra row is
# probed so truncation is flagged instead of silently dropping
# related wallets (mirrors holder_samples._load_related_set).
GRAPH_EDGE_LIMIT = 500
# Wash funding walk seeds round-trippers only, never every actor.
WASH_SEED_LIMIT = 256
LOOKBACK_60M_MS = 60 * 60 * 1000
WINDOW_60S_MS = 60_000
WINDOW_5M_MS = 300_000
MARKET_FRESH_MS = 120_000
QUOTE_FRESH_MS = 120_000
LIQUIDITY_THEN_MIN_MS = 45_000
LIQUIDITY_THEN_MAX_MS = 90_000
RECONCILED_FLOW_STATUSES = {
    "single_swap_quote_reconciled",
    "single_swap_instruction_quote_exact",
}
CREATOR_DUMP_60S_PCT = Decimal("10")
CREATOR_DUMP_5M_PCT = Decimal("20")

# Execution readiness the Rust decoder requires (Fix #1, 2026-12-09).
# api.py never emitted the provider quorum or the measured all-in round-trip
# cost in execution_data, so the decoder's fail-closed fallbacks made every
# candidate fail with incomplete_execution_provider_quorum_and_slot_continuity
# and incomplete_execution_exit_depth_and_all_in_costs. These helpers emit
# only what the collector already observed; nothing here is a guess.
EXECUTION_AUTHORITY_FIELDS = (
    "owner_program", "mint_authority", "freeze_authority",
    "supply_raw", "decimals", "initialized",
)
EXECUTION_AUTHORITY_SLOT_SPREAD_MAX = 32
EXECUTION_AUTHORITY_FRESH_SECONDS = 120
EXECUTION_FEED_HEARTBEAT_MAX_SECONDS = 30
# 2 legs x 50 bps, mirroring Rust PAPER_QUOTE_SLIPPAGE_RESERVE_BPS_PER_LEG.
EXECUTION_SLIPPAGE_RESERVE_FRACTION = 0.01
# PAPER strategy-policy buffer, not a measurement: the minimum net edge the
# engine requires above the measured cost. Conservative, matching the Rust
# builder test fixture (0.01); strategy_lab uses 0.005. Changing it is a
# strategy decision, not a collector fix. Rust still range-checks it (0-0.10).
MINIMUM_NET_EDGE_FRACTION = 0.01
# No calibrated strategy cohort exists (0 closed trades), so no gross edge
# estimate can be produced honestly. A heuristic score or raw buy/sell ratio
# is not an edge estimate (docs/STRATEGY_DECISION_PIPELINE.md).
EDGE_ESTIMATE_STATUS_UNCALIBRATED = "uncalibrated_no_closed_cohort"

# Rust reads these from launch_behaviour.data.checkpoint, not from the sibling fields.
CHECKPOINT_OVERLAY_KEYS = (
    "unique_buyers",
    "top1_holder_pct",
    "top5_holder_pct",
    "top10_holder_pct",
    "liquidity_quote",
    "sell_quote_available",
    "sell_quote_age_ms",
    "sell_price_impact_pct",
    "sell_depth_to_position_ratio",
)



def _finite(value) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _whole(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        if isinstance(value, str) and not value.strip():
            return None
        number = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number


def _ms(value) -> int | None:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1000)
    return _whole(value)


def _pct(part: int, whole: int) -> float | None:
    if whole <= 0 or part < 0 or part > whole:
        return None
    try:
        value = (Decimal(part) * Decimal(100) / Decimal(whole)).quantize(Decimal("0.0001"))
    except (InvalidOperation, ValueError):
        return None
    number = float(value)
    if not math.isfinite(number) or number < 0 or number > 100:
        return None
    return number


def _pct_bound(part: int, whole: int) -> float | None:
    """Conservative pct bound: churn can exceed supply; cap at 100.

    Overstating a sold/bundle share only raises assessed risk (#586).
    """
    if whole <= 0 or part < 0:
        return None
    return _pct(min(part, whole), whole)


def _u32(value: int | None) -> int | None:
    if value is None or value < 0 or value > 2**32 - 1:
        return None
    return value


def holder_concentration(accounts, supply_raw,
                         exclude_token_account: str | None = None) -> dict | None:
    """Supply share of the largest token accounts returned by getTokenLargestAccounts.

    Fewer than 20 accounts are the full set only when they sum to supply.
    Twenty accounts still identify the exact ten largest even when smaller
    accounts exist. Any other shape is unknown.

    ``exclude_token_account`` removes one proven venue vault account
    (collector/vault_identity.py) from top1/5/10 and from the owner
    list, so it cannot count as a holder or a related wallet. The
    vault amount stays in ``accounted_raw``: it is accounted supply
    proven not to be a holder, so the top-20 accounted share and the
    related residual bound do not re-add it as unseen supply. With 20
    sampled accounts the non-vault top-10 stays exact: 19 known
    non-vault accounts remain and any unseen account is at most the
    20th sampled amount, below the 10th non-vault amount.
    """
    supply = _whole(supply_raw)
    if not isinstance(accounts, list) or not accounts or supply is None or supply <= 0:
        return None
    if len(accounts) > LARGEST_ACCOUNT_CAP:
        return None
    amounts = []
    owners = []
    excluded_amount = 0
    excluded_seen = 0
    for account in accounts:
        if not isinstance(account, dict):
            return None
        amount = _whole(account.get("amount_raw"))
        owner = account.get("owner")
        if amount is None or amount < 0 or not isinstance(owner, str) or not owner:
            return None
        if (exclude_token_account is not None
                and account.get("token_account") == exclude_token_account):
            excluded_seen += 1
            excluded_amount += amount
            continue
        amounts.append(amount)
        owners.append(owner)
    if exclude_token_account is not None and excluded_seen != 1:
        return None
    total = sum(amounts) + excluded_amount
    if total > supply:
        return None
    complete = total == supply
    ordered = sorted(amounts, reverse=True)
    # Fewer than the cap returned without summing to supply: the unseen
    # residual is bounded conservatively by adding it whole to each
    # top-N share (overstates concentration, never understates it).
    # The residual is computed on the full sample (vault included), so
    # excluding the vault never inflates it.
    residual = 0 if complete or len(accounts) >= LARGEST_ACCOUNT_CAP else supply - total

    def take(count: int) -> float | None:
        return _pct_bound(sum(ordered[:count]) + residual, supply)

    top1, top5, top10 = take(1), take(5), take(10)
    if top1 is None or top5 is None or top10 is None:
        return None
    return {
        "top1_holder_pct": top1,
        "top5_holder_pct": top5,
        "top10_holder_pct": top10,
        "supply_accounted": complete,
        "owners": owners,
        "amounts": amounts,
        "accounted_raw": total,
        "excluded_vault_amount_raw": excluded_amount,
    }


def holder_concentration_from_rpc(body: dict, supply_raw) -> dict | None:
    """Map a getTokenLargestAccounts response. Amounts are account balances, not estimates."""
    try:
        if body.get("error"):
            return None
        values = body["result"]["value"]
    except (AttributeError, KeyError, TypeError):
        return None
    if not isinstance(values, list) or len(values) > LARGEST_ACCOUNT_CAP:
        return None
    accounts = []
    for item in values:
        if not isinstance(item, dict):
            return None
        address = item.get("address")
        amount = item.get("amount")
        if not isinstance(address, str) or not address:
            return None
        accounts.append({"owner": address, "amount_raw": amount})
    return holder_concentration(accounts, supply_raw)


def mint_controls_from_authority_rows(rows) -> dict | None:
    """Agree two fresh mint observations. Legacy rows without a parse status are SPL-only."""
    if not isinstance(rows, (list, tuple)) or len(rows) != 2:
        return None
    first, second = rows
    statuses = [first.get("extensions_parse_status"), second.get("extensions_parse_status")]
    if all(status in (None, "") for status in statuses):
        return _legacy_mint_controls(first, second)
    if statuses[0] != statuses[1] or statuses[0] in (None, "", "unparsed"):
        return None
    keys = (
        "permanent_delegate", "transfer_hook_present", "default_frozen",
        "non_transferable", "transfer_fee_bps",
    )
    if any(first.get(key) != second.get(key) for key in keys):
        return None
    if any(not isinstance(first.get(key), bool) for key in keys[:4]):
        return None
    fee_bps = first.get("transfer_fee_bps")
    if fee_bps is None:
        fee_pct = None
    else:
        parsed = _whole(fee_bps)
        if parsed is None or parsed < 0 or parsed > 10_000:
            return None
        fee_pct = float(Decimal(parsed) / Decimal(100))
    return {
        "permanent_delegate": first["permanent_delegate"],
        "transfer_hook_present": first["transfer_hook_present"],
        "default_frozen": first["default_frozen"],
        "non_transferable": first["non_transferable"],
        "transfer_fee_pct": fee_pct,
    }


def _legacy_mint_controls(first: dict, second: dict) -> dict | None:
    if first.get("token_2022_extensions_present") or second.get("token_2022_extensions_present"):
        return None
    owners = {first.get("owner_program"), second.get("owner_program")}
    if len(owners) != 1:
        return None
    owner = next(iter(owners))
    lengths = [first.get("account_data_len"), second.get("account_data_len")]
    if any(length not in (None, 82) for length in lengths):
        return None
    if owner == TOKEN_PROGRAM or (owner == TOKEN_2022_PROGRAM and not first.get("token_2022_extensions_present")):
        return {
            "permanent_delegate": False,
            "transfer_hook_present": False,
            "default_frozen": False,
            "non_transferable": False,
            "transfer_fee_pct": 0.0,
        }
    return None


def _slot_covered(evidence: dict, slot: int | None) -> bool:
    if slot is None:
        return False
    covered = evidence.get("slot_covered") or {}
    return covered.get(slot) is True or covered.get(str(slot)) is True


def _launch_index_trusted(evidence: dict) -> bool:
    return (
        evidence.get("launch_completeness") == "complete"
        and isinstance(evidence.get("creator"), str)
        and evidence.get("creator")
        and evidence.get("created_at_ms") is not None
        and evidence.get("prior_count") is not None
    )


def _creator_prior_launches_60m(evidence: dict) -> int | None:
    if not _launch_index_trusted(evidence):
        return None
    complete = evidence.get("prior_60m_complete")
    other = evidence.get("prior_60m_other")
    if not isinstance(complete, int) or not isinstance(other, int) or other < 0 or complete < 0:
        return None
    # Conservative bound: count every observed prior (complete or not).
    # Overstating prior launches only raises assessed risk.
    return _u32(complete + other)


def _delta_amount(row: dict, relation: str) -> int | None:
    if row.get("delta_complete") is not True or row.get("relation") != relation:
        return None
    amount = _whole(row.get("token_delta"))
    if amount is None:
        return None
    if relation == "sold":
        if amount > 0:
            return None
        return abs(amount)
    if amount <= 0:
        return None
    return amount


def _in_window(row: dict, start: int, end: int) -> bool:
    observed = row.get("observed_at_ms")
    return isinstance(observed, int) and start <= observed <= end


def _related_known(evidence: dict) -> bool:
    """Related set is exact only when neither source was truncated.

    A truncated funding fetch (funding_query_ok False) or a truncated
    creator graph-edge fetch means related wallets may be missing:
    absence claims and exact related sums are then unknown, and only
    conservative bounds (all first-slot buys, total sold) may be used.
    """
    return (
        evidence.get("funding_query_ok") is True
        and not evidence.get("graph_edges_truncated")
    )


def _launch_aggregate(evidence: dict, section: str) -> dict | None:
    """Exact SQL aggregate section computed when row fetches truncated.

    Present only when fetch_strategy_evidence_rows ran the aggregate
    queries for a >EVENT_ROW_LIMIT launch window; values are exact
    over the same tables/filters as the row fetches, so they replace
    the truncated rows without weakening any gate.
    """
    aggregates = evidence.get("launch_aggregates")
    if not isinstance(aggregates, dict):
        return None
    value = aggregates.get(section)
    return value if isinstance(value, dict) else None


def _agg_int(section: dict, key: str) -> int | None:
    value = _whole(section.get(key))
    return value if value is not None and value >= 0 else None


def _round_trippers_from_rows(rows) -> dict | None:
    """Wallets that sold >=80% of what they bought, inventory-matched.

    Rows are normalized window deltas already restricted to the
    window. Returns None when any bought/sold row is incomplete or
    malformed (unknown), else {actor: {buy_at, sell_at, bought,
    sold}} with sell_at the first inventory-matched sell.
    """
    by_actor: dict[str, dict[str, list[tuple[int, int]]]] = {}
    for row in rows or []:
        actor = row.get("actor")
        relation = row.get("relation")
        if relation not in ("bought", "sold"):
            continue
        signature = row.get("signature")
        observed = row.get("observed_at_ms")
        amount = _delta_amount(row, relation)
        if (
            not isinstance(actor, str) or not actor
            or not isinstance(signature, str) or not signature
            or not isinstance(observed, int) or amount is None
        ):
            return None
        entry = by_actor.setdefault(actor, {"bought": [], "sold": []})
        entry[relation].append((observed, amount))
    round_trippers = {}
    for actor, events in by_actor.items():
        buys, sells = sorted(events["bought"]), sorted(events["sold"])
        if not buys or not sells:
            continue
        bought = sum(amount for _, amount in buys)
        inventory = 0
        sold_after_buy = 0
        first_sell_after_buy = None
        timeline = sorted(
            [(at, "buy", amount) for at, amount in buys]
            + [(at, "sell", amount) for at, amount in sells],
            key=lambda item: (item[0], 0 if item[1] == "buy" else 1),
        )
        for observed_at, side, amount in timeline:
            if side == "buy":
                inventory += amount
            elif inventory > 0:
                matched = min(inventory, amount)
                inventory -= matched
                sold_after_buy += matched
                if first_sell_after_buy is None:
                    first_sell_after_buy = observed_at
        if bought > 0 and sold_after_buy * 100 >= bought * 80 and first_sell_after_buy is not None:
            round_trippers[actor] = {
                "buy_at": min(at for at, _ in buys),
                "sell_at": first_sell_after_buy,
                "bought": bought,
                "sold": sold_after_buy,
            }
    return round_trippers


def _creator_sold_aggregate(evidence, aggregate, window_ms, created, end,
                            now_ms, supply):
    """_creator_sold over exact aggregates when rows truncated >2000."""
    suffix = "60s" if window_ms == WINDOW_60S_MS else "5m"
    if window_ms not in (WINDOW_60S_MS, WINDOW_5M_MS):
        return None, None
    sold_raw = _agg_int(aggregate, f"creator_sold_{suffix}_raw")
    complete_count = _agg_int(aggregate, f"creator_sold_{suffix}_complete_count")
    flag_incomplete = _agg_int(
        aggregate, f"creator_sold_{suffix}_flag_incomplete_count")
    invalid_count = _agg_int(aggregate, f"creator_sold_{suffix}_invalid_count")
    reconciled = _agg_int(aggregate, f"creator_flow_{suffix}_reconciled_count")
    unreconciled = _agg_int(
        aggregate, f"creator_flow_{suffix}_unreconciled_count")
    if None in (sold_raw, complete_count, flag_incomplete, invalid_count,
                reconciled, unreconciled):
        return None, None
    covered = (
        now_ms >= end
        and evidence.get("launch_completeness") == "complete"
        and _slot_covered(evidence, evidence.get("created_slot"))
    )
    if reconciled or complete_count:
        sold = True
    elif unreconciled or flag_incomplete:
        return None, None
    elif covered:
        sold = False
    else:
        return None, None
    if supply is None or supply <= 0 or not covered:
        return sold, None
    if unreconciled or flag_incomplete or invalid_count:
        return sold, None
    if reconciled and complete_count < reconciled:
        return sold, None
    return sold, _pct_bound(sold_raw, supply)


def _creator_sold(evidence: dict, window_ms: int) -> tuple[bool | None, float | None]:
    created = evidence.get("created_at_ms")
    creator = evidence.get("creator")
    supply = _whole(evidence.get("supply_raw"))
    now_ms = evidence.get("now_ms")
    if not isinstance(created, int) or not isinstance(creator, str) or not creator:
        return None, None
    if not isinstance(now_ms, int):
        return None, None
    end = created + window_ms
    if evidence.get("window_deltas_truncated") or evidence.get("flows_truncated"):
        aggregate = _launch_aggregate(evidence, "window")
        if aggregate is not None:
            return _creator_sold_aggregate(
                evidence, aggregate, window_ms, created, end, now_ms, supply)
    deltas = [
        row for row in evidence.get("window_deltas") or []
        if row.get("actor") == creator and row.get("relation") == "sold" and _in_window(row, created, end)
    ]
    flows = [
        row for row in evidence.get("flows") or []
        if row.get("actor") == creator and row.get("direction") == "outflow_from_token"
        and _in_window(row, created, end)
    ]
    window_closed = now_ms >= end
    covered = (
        window_closed
        and evidence.get("launch_completeness") == "complete"
        and not evidence.get("window_deltas_truncated")
        and not evidence.get("flows_truncated")
        and _slot_covered(evidence, evidence.get("created_slot"))
    )
    unreconciled = [row for row in flows if row.get("reconciled") is not True]
    reconciled = [row for row in flows if row.get("reconciled") is True]
    complete_amounts = [_delta_amount(row, "sold") for row in deltas]
    if reconciled or any(amount is not None for amount in complete_amounts):
        sold = True
    elif unreconciled or any(row.get("delta_complete") is not True for row in deltas):
        return None, None
    elif covered:
        sold = False
    else:
        return None, None
    if supply is None or supply <= 0 or not covered:
        return sold, None
    if unreconciled or any(amount is None for amount in complete_amounts):
        return sold, None
    if reconciled and len([amount for amount in complete_amounts if amount is not None]) < len(reconciled):
        return sold, None
    sold_raw = sum(amount or 0 for amount in complete_amounts)
    return sold, _pct_bound(sold_raw, supply)


def _bundle_and_snipers_aggregate(evidence, aggregate, created_slot,
                                  supply, unknown):
    """Bundle/snipers over exact aggregates when rows truncated >2000.

    The aggregate bundle sum already encodes the related semantics:
    creator+related first-slot buys when the related set was exact,
    every first-slot buy (conservative bound) when it was unknown.
    """
    provider_incomplete = _agg_int(
        aggregate, "bought_provider_incomplete_count")
    if provider_incomplete is None or provider_incomplete > 0:
        return unknown
    result = dict(unknown)
    if _slot_covered(evidence, created_slot):
        result["first_block_external_buyers"] = _u32(_agg_int(
            aggregate, "first_block_external_buyers"))
    if all(_slot_covered(evidence, created_slot + offset)
           for offset in (0, 1, 2)):
        result["sniper_wallets_first_3_blocks"] = _u32(_agg_int(
            aggregate, "sniper_wallets_first_3_blocks"))
    if result["first_block_external_buyers"] is None:
        return result
    if supply is None or supply <= 0:
        return result
    bundle_raw = _agg_int(aggregate, "bundle_raw")
    bundle_incomplete = _agg_int(aggregate, "bundle_incomplete_count")
    if bundle_raw is None or bundle_incomplete is None or bundle_incomplete:
        return result
    result["creator_bundle_supply_pct"] = _pct_bound(bundle_raw, supply)
    return result


def _bundle_and_snipers(evidence: dict) -> dict:
    unknown = {
        "creator_bundle_supply_pct": None,
        "first_block_external_buyers": None,
        "sniper_wallets_first_3_blocks": None,
    }
    created_slot = evidence.get("created_slot")
    creator = evidence.get("creator")
    supply = _whole(evidence.get("supply_raw"))
    if not isinstance(created_slot, int) or not isinstance(creator, str) or not creator:
        return unknown
    if evidence.get("first_block_truncated"):
        aggregate = _launch_aggregate(evidence, "first_block")
        if aggregate is None:
            return unknown
        return _bundle_and_snipers_aggregate(
            evidence, aggregate, created_slot, supply, unknown)
    watched = {created_slot, created_slot + 1, created_slot + 2}
    events = [
        row for row in evidence.get("first_block_events") or []
        if row.get("slot") in watched
    ]
    if any(row.get("provider_count") != 2 for row in events
           if row.get("relation") == "bought"):
        return unknown

    def buyers(slots: set[int]) -> list[dict] | None:
        if any(not _slot_covered(evidence, slot) for slot in slots):
            return None
        return [
            row for row in events
            if row.get("slot") in slots and row.get("relation") == "bought"
        ]

    first_slot = {created_slot}
    first_buys = buyers(first_slot)
    sniper_buys = buyers({created_slot, created_slot + 1, created_slot + 2})
    result = dict(unknown)
    if first_buys is not None:
        result["first_block_external_buyers"] = _u32(len({
            row.get("actor") for row in first_buys if row.get("actor") not in (None, "", creator)
        }))
    if sniper_buys is not None:
        result["sniper_wallets_first_3_blocks"] = _u32(len({
            row.get("actor") for row in sniper_buys if row.get("actor") not in (None, "", creator)
        }))
    if first_buys is None or supply is None or supply <= 0:
        return result
    if not _related_known(evidence):
        # Related unknown (funding or graph truncated): bound the
        # bundle by every first-slot buy.
        # Overstates creator bundle share; thresholds protect at least
        # as much as the exact related-wallet figure would.
        bundle_wallets = {row.get("actor") for row in first_buys}
    else:
        bundle_wallets = {creator} | _related_wallets(evidence, {
            row.get("actor") for row in first_buys if isinstance(row.get("actor"), str)
        })
    amounts = []
    for row in first_buys:
        if row.get("actor") not in bundle_wallets:
            continue
        amount = _delta_amount(row, "bought")
        if amount is None:
            return result
        amounts.append(amount)
    result["creator_bundle_supply_pct"] = _pct_bound(sum(amounts), supply)
    return result


def _related_set(evidence: dict) -> set[str]:
    """All wallets related to the creator by funding/graph evidence."""
    creator = evidence.get("creator")
    links = [
        row for row in evidence.get("funding_links") or []
        if _whole(row.get("agreement")) is not None and _whole(row.get("agreement")) >= 2
        and isinstance(row.get("source"), str) and isinstance(row.get("destination"), str)
        and row.get("source") != row.get("destination")
    ]
    excluded = {w for w in evidence.get("excluded_wallets") or [] if isinstance(w, str)}
    links = [row for row in links if row["source"] not in excluded and row["destination"] not in excluded]
    sources = {row["source"] for row in links if row["destination"] == creator}
    related = {row["destination"] for row in links if row["source"] == creator}
    related |= {row["destination"] for row in links if row["source"] in sources}
    for edge in evidence.get("graph_edges") or []:
        if edge.get("provider_confirmed") is not True:
            continue
        if edge.get("relation") not in ("funded_by", "cluster_candidate"):
            continue
        ends = {edge.get("a"), edge.get("b")}
        if creator in ends:
            related |= {wallet for wallet in ends if isinstance(wallet, str)}
    related.discard(creator)
    return {wallet for wallet in related if isinstance(wallet, str) and wallet != creator}


def _related_wallets(evidence: dict, candidates: set[str]) -> set[str]:
    return _related_set(evidence) & candidates


def related_set_digest(creator, related: set[str]) -> str:
    import hashlib
    payload = json.dumps(
        {"creator": creator, "related": sorted(related)},
        sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _funding_cluster(evidence: dict, concentration: dict | None):
    """(detected, bound_pct, observed_pct, top20_accounted_pct).

    Observed is the related share actually seen in the top-20 sample;
    bound adds the whole unaccounted residual (semantics unchanged,
    operator decision pending). Both are emitted so logs can separate
    a value gate on observed concentration from one on the residual.
    """
    if not concentration:
        return None, None, None, None
    owners = set(concentration["owners"])
    related = _related_wallets(evidence, owners)
    positive = bool(related)
    creator = evidence.get("creator")
    creator_funding_known = evidence.get("funding_query_ok") is True and any(
        (_whole(row.get("agreement")) or 0) >= 2 and (
            row.get("destination") == creator or row.get("source") == creator
        )
        for row in evidence.get("funding_links") or []
    )
    supply = _whole(evidence.get("supply_raw")) or _whole(evidence.get("holder_supply_raw"))
    held = sum(amount for owner, amount in zip(concentration["owners"], concentration["amounts"]) if owner in related)
    # Accounted includes a proven-excluded venue vault: that supply is
    # observed and proven not a holder/related wallet, so it must not
    # re-enter the residual bound as unseen supply.
    accounted = concentration.get("accounted_raw")
    if not isinstance(accounted, int) or accounted < sum(concentration["amounts"]):
        accounted = sum(concentration["amounts"])
    if supply is None or supply <= 0 or accounted > supply:
        return (True if positive else None), None, None, None
    # Residual bound: related supply retained outside the observed top
    # holders cannot exceed the unaccounted residual. Emitting
    # observed+residual overstates related supply, so risk thresholds
    # protect at least as much as the exact value would.
    bound = _pct(held + (supply - accounted), supply)
    observed = _pct(held, supply)
    accounted_pct = _pct(accounted, supply)
    # Owner-aware census (2026-12-22): accounted supply alone must
    # never lower the bound -- related wallets outside the top-20
    # are inside the census total. Only a census that summed the
    # related set itself (digest-matched to the current set) may
    # replace held+residual with related_census+unenumerated.
    census_accounted = _whole(evidence.get("holder_census_accounted_raw"))
    census_related = _whole(evidence.get("holder_census_related_raw"))
    census_digest = evidence.get("holder_census_related_digest")
    if (census_accounted is not None and census_related is not None
            and isinstance(census_digest, str)
            and _related_known(evidence)
            and census_digest == related_set_digest(
                creator, _related_set(evidence))
            and 0 < census_accounted <= supply
            and 0 <= census_related <= census_accounted):
        census_bound = _pct(
            census_related + (supply - census_accounted), supply)
        census_observed = _pct(census_related, supply)
        census_accounted_pct = _pct(census_accounted, supply)
        if census_related > 0 or positive:
            return True, census_bound, census_observed, census_accounted_pct
        return False, census_bound, census_observed, census_accounted_pct
    if positive:
        if evidence.get("graph_edges_truncated"):
            # Observed related holders are real, but a truncated
            # graph may hide more related holders inside the
            # accounted top-20, so held+residual could understate
            # the bound. Detected stays true; the bound is unknown.
            return True, None, observed, accounted_pct
        return True, bound, observed, accounted_pct
    if not _related_known(evidence):
        # Truncated/unknown funding or graph fetch: absence of
        # observed related wallets is not proof of absence.
        return None, None, observed, accounted_pct
    if creator_funding_known or bound is not None:
        # No related wallet observed; the residual bound is the honest
        # worst case. Detected=false is only claimed when the bound
        # itself is the emitted supply figure judged by thresholds.
        return False, bound, observed, accounted_pct
    return None, None, observed, accounted_pct


def _related_sold_pct(evidence: dict, related: set[str] | None, detected: bool | None) -> float | None:
    created = evidence.get("created_at_ms")
    now_ms = evidence.get("now_ms")
    supply = _whole(evidence.get("supply_raw"))
    if not isinstance(created, int) or not isinstance(now_ms, int) or supply is None or supply <= 0:
        return None
    if now_ms < created + WINDOW_5M_MS:
        return None
    if evidence.get("launch_completeness") != "complete" or not _slot_covered(evidence, evidence.get("created_slot")):
        return None
    # Exact related sum only when the related set itself is exact
    # (funding and graph untruncated) and a cluster was detected.
    # Otherwise bound by total sold in the window: related sold
    # cannot exceed everything sold. Churn prevents a residual
    # bound, not this one.
    exact_related = detected is True and bool(related) and _related_known(evidence)
    if evidence.get("window_deltas_truncated"):
        aggregate = _launch_aggregate(evidence, "window")
        if aggregate is None:
            return None
        prefix = "related_sold_5m" if exact_related else "total_sold_5m"
        sold_raw = _agg_int(aggregate, f"{prefix}_raw")
        incomplete = _agg_int(aggregate, f"{prefix}_incomplete_count")
        if sold_raw is None or incomplete is None or incomplete:
            return None
        return _pct_bound(sold_raw, supply)
    end = created + WINDOW_5M_MS
    total = 0
    for row in evidence.get("window_deltas") or []:
        if row.get("relation") != "sold" or not _in_window(row, created, end):
            continue
        if exact_related and row.get("actor") not in related:
            continue
        amount = _delta_amount(row, "sold")
        if amount is None:
            return None
        total += amount
    return _pct_bound(total, supply)


def _wash_trade(evidence: dict) -> bool | None:
    """High-precision coordinated wash signal; a single round-trip is not proof."""
    created = evidence.get("created_at_ms")
    now_ms = evidence.get("now_ms")
    if not isinstance(created, int) or not isinstance(now_ms, int):
        return None
    end = created + WINDOW_5M_MS
    covered = (
        now_ms >= end
        and evidence.get("launch_completeness") == "complete"
        and _slot_covered(evidence, evidence.get("created_slot"))
    )
    if not covered:
        return None

    # Round-tripping is measured in token units: exact token balance
    # deltas (pre/post) are sufficient and do not need a reconciled
    # quote leg, which native-SOL bonding-curve trades never produce.
    # Any incomplete token delta in the window makes it unknown.
    # When the row fetch truncated (>2000), the exact SQL aggregate
    # round-tripper list replaces the rows; without it, unknown.
    if evidence.get("window_deltas_truncated") or evidence.get("flows_truncated"):
        aggregate = _launch_aggregate(evidence, "wash")
        if aggregate is None or aggregate.get("round_trippers_truncated"):
            return None
        incomplete = _agg_int(aggregate, "incomplete_count")
        rows = aggregate.get("round_trippers")
        if incomplete is None or incomplete or not isinstance(rows, list):
            return None
        round_trippers = {}
        for row in rows:
            if not isinstance(row, dict):
                return None
            actor = row.get("actor")
            buy_at = _whole(row.get("buy_at_ms"))
            sell_at = _whole(row.get("sell_at_ms"))
            if not isinstance(actor, str) or not actor or buy_at is None or sell_at is None:
                return None
            round_trippers[actor] = {"buy_at": buy_at, "sell_at": sell_at}
    else:
        round_trippers = _round_trippers_from_rows([
            row for row in evidence.get("window_deltas") or []
            if _in_window(row, created, end)
        ])
        if round_trippers is None:
            return None

    # Require at least three independent round-tripping wallets, tightly
    # synchronized entry/exit activity, and a provider-confirmed common funder.
    if len(round_trippers) < 3:
        return False
    buy_times = [item["buy_at"] for item in round_trippers.values()]
    sell_times = [item["sell_at"] for item in round_trippers.values()]
    if max(buy_times) - min(buy_times) > 15_000 or max(sell_times) - min(sell_times) > 30_000:
        return False

    funding_links = evidence.get("wash_funding_links") or []
    if evidence.get("wash_funding_query_ok") is not True:
        return None
    shared_funders: dict[str, set[str]] = {}
    for link in funding_links:
        if (_whole(link.get("agreement")) or 0) < 2:
            continue
        source, destination = link.get("source"), link.get("destination")
        if isinstance(source, str) and destination in round_trippers:
            shared_funders.setdefault(source, set()).add(destination)
    return any(len(wallets) >= 2 for wallets in shared_funders.values())


def _rug_rate(evidence: dict) -> float | None:
    if not _launch_index_trusted(evidence):
        return None
    prior_count = evidence.get("prior_count")
    if not isinstance(prior_count, int) or prior_count < 0:
        return None
    if prior_count == 0:
        return 0.0
    priors = evidence.get("priors") or []
    if len(priors) > prior_count:
        return None
    # Conservative upper bound: every unexamined/unknown prior counts as
    # rugged. Overstating rug rate only raises assessed risk.
    rugged = prior_count - len(priors)
    for prior in priors:
        verdict = _prior_rugged(prior)
        if verdict is None:
            rugged += 1
        elif verdict:
            rugged += 1
    try:
        rate = (Decimal(rugged) / Decimal(prior_count)).quantize(Decimal("0.0001"))
    except (InvalidOperation, ValueError):
        return None
    number = float(rate)
    if not math.isfinite(number) or number < 0 or number > 1:
        return None
    return number


def _prior_rugged(prior: dict) -> bool | None:
    if prior.get("completeness") != "complete" or prior.get("created_slot_covered") is not True:
        return None
    supply = _whole(prior.get("supply_raw"))
    created = prior.get("created_at_ms")
    if supply is None or supply <= 0 or not isinstance(created, int):
        return None
    sells = prior.get("sells") or []
    windows = ((WINDOW_60S_MS, CREATOR_DUMP_60S_PCT), (WINDOW_5M_MS, CREATOR_DUMP_5M_PCT))
    rugged = False
    for window_ms, threshold in windows:
        amounts = []
        for row in sells:
            if not _in_window(row, created, created + window_ms):
                continue
            amount = _delta_amount(row, "sold")
            if amount is None:
                return None
            amounts.append(amount)
        pct = _pct_bound(sum(amounts), supply)
        if pct is None:
            return None
        if Decimal(str(pct)) >= threshold:
            rugged = True
    return rugged


def _market_numbers(evidence: dict) -> dict:
    age = evidence.get("market_age_ms")
    fresh = isinstance(age, int) and 0 <= age <= MARKET_FRESH_MS
    liquidity_now = _finite(evidence.get("liquidity_now_quote")) if fresh else None
    if liquidity_now is not None and liquidity_now < 0:
        liquidity_now = None
    then_age = evidence.get("liquidity_then_age_ms")
    then_ok = (
        fresh and isinstance(then_age, int)
        and LIQUIDITY_THEN_MIN_MS <= then_age <= LIQUIDITY_THEN_MAX_MS
        and evidence.get("liquidity_then_same_market") is True
    )
    liquidity_then = _finite(evidence.get("liquidity_then_quote")) if then_ok else None
    if liquidity_then is not None and liquidity_then < 0:
        liquidity_then = None
    price_now = _finite(evidence.get("price_now")) if then_ok else None
    price_then = _finite(evidence.get("price_then")) if then_ok else None
    drawdown = None
    if price_now is not None and price_then is not None and price_then > 0 and price_now >= 0:
        raw = (price_then - price_now) / price_then * 100
        if math.isfinite(raw) and 0 <= raw <= 100:
            drawdown = float(Decimal(str(raw)).quantize(Decimal("0.0001"))) if raw else 0.0
        elif math.isfinite(raw) and raw < 0:
            drawdown = 0.0
    return {
        "liquidity_quote": liquidity_now,
        "liquidity_60s_ago_quote": liquidity_then,
        "price_drawdown_60s_pct": drawdown,
    }


def _sell_quote(evidence: dict) -> dict:
    observed = evidence.get("sell_quote_observed_at_ms")
    now_ms = evidence.get("now_ms")
    out_amount = _whole(evidence.get("sell_quote_out_raw"))
    if not isinstance(observed, int) or not isinstance(now_ms, int) or out_amount is None or out_amount <= 0:
        return {"sell_quote_available": None, "sell_quote_age_ms": None, "sell_price_impact_pct": None}
    age = now_ms - observed
    if age < 0 or age > QUOTE_FRESH_MS:
        return {"sell_quote_available": None, "sell_quote_age_ms": None, "sell_price_impact_pct": None}
    impact = _finite(evidence.get("sell_quote_impact_pct"))
    if impact is None or impact < 0 or impact > 100:
        impact = None
    return {
        "sell_quote_available": True,
        "sell_quote_age_ms": age,
        "sell_price_impact_pct": impact,
    }


def compute_strategy_evidence(evidence: dict) -> dict:
    """Return engine fields. Missing inputs stay None and never become 0 or false."""
    evidence = evidence or {}
    supply = _whole(evidence.get("supply_raw"))
    holder_supply = _whole(evidence.get("holder_supply_raw"))
    # Venue vault exclusion (operator decision 2026-12-18): only with
    # dual-RPC proven identity (quorum venue state + PDA/ATA
    # derivation + presence in both agreed holder samples). Not proven
    # keeps counting the vault exactly as before, fail-closed.
    from .vault_identity import proven_vault_exclusion
    vault_provenance, vault_reason = proven_vault_exclusion(
        mint=evidence.get("mint"),
        owner_program=evidence.get("holder_owner_program"),
        account_sets=evidence.get("holder_accounts_by_provider"),
        identity=evidence.get("vault_identity"),
        now_ms=evidence.get("now_ms"),
        creator=evidence.get("creator"),
    )
    vault_exclusion = vault_provenance or {
        "status": "not_proven_counted_as_holder", "reason": vault_reason,
    }
    exclude_vault = (
        vault_provenance["vault_token_account"] if vault_provenance else None)
    if vault_provenance:
        excluded = [
            wallet for wallet in evidence.get("excluded_wallets") or []
            if isinstance(wallet, str)
        ]
        if vault_provenance["authority"] not in excluded:
            excluded.append(vault_provenance["authority"])
        evidence = {**evidence, "excluded_wallets": excluded}
    if supply is not None and holder_supply is not None and supply != holder_supply:
        concentration = None
    else:
        effective_supply = supply if supply is not None else holder_supply
        # Dual-provider samples: top1/5/10 are the maximum across both
        # providers (conservative), not the first provider's snapshot.
        # The related/residual computation keeps the sample with the
        # smaller accounted total, i.e. the larger residual bound.
        account_sets = evidence.get("holder_accounts_by_provider")
        concentrations = []
        if isinstance(account_sets, list) and len(account_sets) >= 2:
            concentrations = [
                holder_concentration(accounts, effective_supply,
                                     exclude_token_account=exclude_vault)
                for accounts in account_sets[:2]
            ]
            if any(item is None for item in concentrations):
                concentrations = []
                if exclude_vault is not None:
                    # Exclusion must never destroy otherwise-valid
                    # concentration evidence: fall back to counting
                    # the vault (fail-closed) and say so.
                    vault_exclusion = {
                        "status": "not_proven_counted_as_holder",
                        "reason": "vault_exclusion_concentration_invalid",
                    }
                    exclude_vault = None
                    concentrations = [
                        holder_concentration(accounts, effective_supply)
                        for accounts in account_sets[:2]
                    ]
                    if any(item is None for item in concentrations):
                        concentrations = []
        if concentrations:
            base = min(concentrations,
                       key=lambda item: item.get("accounted_raw")
                       if isinstance(item.get("accounted_raw"), int)
                       else sum(item["amounts"]))
            concentration = {
                **base,
                "top1_holder_pct": max(
                    item["top1_holder_pct"] for item in concentrations),
                "top5_holder_pct": max(
                    item["top5_holder_pct"] for item in concentrations),
                "top10_holder_pct": max(
                    item["top10_holder_pct"] for item in concentrations),
            }
            if exclude_vault is not None and effective_supply:
                # Provenance: what the same samples said with the
                # vault counted, so snapshot/gaps can show the delta.
                incl = [
                    holder_concentration(accounts, effective_supply)
                    for accounts in account_sets[:2]
                ]
                if all(item is not None for item in incl):
                    vault_exclusion = {
                        **vault_exclusion,
                        "top10_incl_vault_pct": max(
                            item["top10_holder_pct"] for item in incl),
                        "vault_supply_pct": _pct(
                            max(item.get("excluded_vault_amount_raw", 0)
                                for item in concentrations),
                            effective_supply),
                    }
        else:
            concentration = holder_concentration(
                evidence.get("holder_accounts"), effective_supply,
            )
        if supply is None and holder_supply is not None and concentration:
            evidence = {**evidence, "supply_raw": holder_supply}
            supply = holder_supply
    # Owner-aware dual census is applied inside _funding_cluster:
    # accounted supply alone never replaces the top-20 residual
    # bound (related outside top-20 hides inside the census total).
    controls = evidence.get("mint_controls") if isinstance(evidence.get("mint_controls"), dict) else None
    sold_60, pct_60 = _creator_sold(evidence, WINDOW_60S_MS)
    _sold_5, pct_5 = _creator_sold(evidence, WINDOW_5M_MS)
    launch_counts = _bundle_and_snipers(evidence)
    (detected, related_supply, related_observed,
     holder_top20_accounted) = _funding_cluster(evidence, concentration)
    related_wallets = None
    if detected is True:
        # Related-sold is a historical window fact: a related wallet
        # that dumped and left the top-20 must still count. Candidates
        # are window/first-block actors plus current owners.
        candidates = set(concentration["owners"]) if concentration else set()
        for row in (evidence.get("window_deltas") or []) + \
                (evidence.get("first_block_events") or []):
            if isinstance(row.get("actor"), str):
                candidates.add(row["actor"])
        related_wallets = _related_wallets(evidence, candidates)
    related_sold = _related_sold_pct(evidence, related_wallets, detected)
    market = _market_numbers(evidence)
    quote = _sell_quote(evidence)
    # Ladder present but unusable (ratio None) must not mask a venue
    # reserve ratio computed from the same position size.
    _ladder_depth = (
        executable_sell_depth_ratio(evidence.get("sell_depth_quotes"))
        if evidence.get("sell_depth_quotes") else None)
    _venue_depth = _finite(evidence.get("sell_depth_ratio"))
    if _venue_depth is not None and _venue_depth < 0:
        _venue_depth = None
    _depth_ratio = _ladder_depth if _ladder_depth is not None else _venue_depth
    _depth_source = (
        "jupiter_sell_quotes_at_1x_2x_3x_5x_position"
        if _ladder_depth is not None else
        evidence.get("sell_depth_source")
        or "pump_bonding_curve_quorum_reserves_at_1x_2x_3x_5x_position"
        if _venue_depth is not None else "sell_depth_quotes_unavailable")
    organic = evidence.get("organic_buyers_30s")
    unique = evidence.get("unique_buyers_5m")
    organic = organic if isinstance(organic, int) and not isinstance(organic, bool) and organic >= 0 else None
    unique = unique if isinstance(unique, int) and not isinstance(unique, bool) and unique >= 0 else None
    fields = {
        "top1_holder_pct": None if concentration is None else concentration["top1_holder_pct"],
        "top5_holder_pct": None if concentration is None else concentration["top5_holder_pct"],
        "top10_holder_pct": None if concentration is None else concentration["top10_holder_pct"],
        "creator_rug_rate": _rug_rate(evidence),
        "creator_prior_count": (
            evidence.get("prior_count")
            if isinstance(evidence.get("prior_count"), int) else None),
        "creator_prior_detail_examined": (
            len(evidence["priors"])
            if isinstance(evidence.get("priors"), list) else None),
        "creator_prior_launches_60m": _creator_prior_launches_60m(evidence),
        "creator_sold_within_60s": sold_60,
        "creator_sold_supply_pct_60s": pct_60,
        "creator_sold_supply_pct_5m": pct_5,
        "creator_funding_cluster_detected": detected,
        "related_wallet_supply_pct": related_supply,
        "related_wallet_observed_supply_pct": related_observed,
        "related_wallet_residual_bound_pct": related_supply,
        "holder_top20_accounted_pct": holder_top20_accounted,
        "holder_vault_exclusion": vault_exclusion,
        "related_wallet_sold_supply_pct_5m": related_sold,
        "wash_trade_suspected": _wash_trade(evidence),
        "unique_buyers": unique,
        "organic_buyers_30s": organic,
        "permanent_delegate": None if controls is None else controls.get("permanent_delegate"),
        "transfer_hook_present": None if controls is None else controls.get("transfer_hook_present"),
        "default_frozen": None if controls is None else controls.get("default_frozen"),
        "non_transferable": None if controls is None else controls.get("non_transferable"),
        "transfer_fee_pct": None if controls is None else controls.get("transfer_fee_pct"),
        **launch_counts,
        **market,
        **quote,
        # Venue depth: Jupiter ladder quotes when present, else the
        # bonding-curve ratio recomputed from quorum reserves by
        # execution_venue (same multiples, same impact cap). An invalid
        # override is missing evidence, never a default.
        "sell_depth_to_position_ratio": _depth_ratio,
        "sources": {
            "top10_holder_pct": (
                None if concentration is None
                else "getTokenLargestAccounts_supply_share_excl_proven_dual_rpc_vault"
                if vault_exclusion.get("status") == "excluded_proven_dual_rpc"
                else "getTokenLargestAccounts_supply_share"),
            "creator_rug_rate": "collector_token_launches_creator_dump_rate",
            "creator_prior_launches_60m": "collector_token_launches",
            "creator_sold_within_60s": "dual_provider_capital_flow_and_balance_deltas",
            "creator_bundle_supply_pct": "creation_slot_buys_and_funding_links",
            "first_block_external_buyers": "dual_provider_decoded_creation_slot",
            "sniper_wallets_first_3_blocks": "dual_provider_decoded_first_three_slots",
            "wash_trade_suspected": "dual_provider_reconciled_round_trips",
            "creator_funding_cluster_detected": "wallet_funding_links_and_wallet_graph",
            "mint_controls": None if controls is None else "mint_account_extensions",
            "sell_depth_to_position_ratio": _depth_source,
        },
    }
    return fields


def apply_strategy_evidence(components: dict, fields: dict) -> None:
    """Place computed fields on the paths collector_strategy_input.rs already reads."""
    if not isinstance(components, dict) or not isinstance(fields, dict):
        return
    snapshot = _data(components, "token_snapshot")
    if snapshot is not None:
        # Never overwrite a dual-agreement top10 already on the
        # snapshot with a missing computed field.
        if fields.get("top10_holder_pct") is not None:
            snapshot["top10_holder_pct"] = fields.get("top10_holder_pct")
        snapshot["creator_rug_rate"] = fields.get("creator_rug_rate")
        # Vault-exclusion provenance travels with the snapshot whose
        # top10 it changed (or explicitly did not).
        snapshot["holder_vault_exclusion"] = fields.get("holder_vault_exclusion")
    launch = _data(components, "launch_behaviour")
    if launch is not None:
        for key in (
            "creator_sold_within_60s", "creator_bundle_supply_pct",
            "first_block_external_buyers", "sniper_wallets_first_3_blocks",
            "wash_trade_suspected", "creator_prior_launches_60m",
        ):
            launch[key] = fields.get(key)
        launch["evidence_field_sources"] = fields.get("sources")
        # Every overlay key is written explicitly, including None:
        # a historical checkpoint value must never suplant missing
        # current evidence (stale sell-quote age/top10 passing as
        # fresh, 2026-12-22 audit).
        overlay = {key: fields.get(key) for key in CHECKPOINT_OVERLAY_KEYS}
        checkpoint = launch.get("checkpoint")
        if not isinstance(checkpoint, dict):
            checkpoint = {}
        checkpoint.update(overlay)
        launch["checkpoint"] = checkpoint
    risk = _data(components, "token_control_and_ownership_risk")
    if risk is not None:
        for key in (
            "permanent_delegate", "transfer_hook_present", "default_frozen",
            "non_transferable", "transfer_fee_pct", "creator_sold_supply_pct_60s",
            "creator_sold_supply_pct_5m", "related_wallet_supply_pct",
            "related_wallet_sold_supply_pct_5m", "creator_funding_cluster_detected",
            "liquidity_60s_ago_quote", "price_drawdown_60s_pct", "organic_buyers_30s",
            "wash_trade_suspected", "top10_holder_pct",
        ):
            if key == "top10_holder_pct" and fields.get(key) is None:
                continue
            risk[key] = fields.get(key)
        risk["holder_vault_exclusion"] = fields.get("holder_vault_exclusion")
        risk["holder_top20_accounted_pct"] = fields.get(
            "holder_top20_accounted_pct")
    execution = _data(components, "execution_readiness")
    if execution is not None and fields.get("sell_depth_to_position_ratio") is not None:
        execution["sell_depth_to_position_ratio"] = fields["sell_depth_to_position_ratio"]


def _data(components: dict, name: str) -> dict | None:
    component = components.get(name)
    if not isinstance(component, dict):
        return None
    data = component.get("data")
    return data if isinstance(data, dict) else None


def missing_rust_completeness_fields(components: dict) -> list[str]:
    """Field paths that would still fail Rust is_some() completeness checks.

    Paths match collector_strategy_input.rs. liquidity_60s_ago_quote and
    price_drawdown_60s_pct must be JSON numbers because that decoder uses as_f64().
    Counts must be JSON integers because that decoder uses as_u64().
    """
    snapshot = _data(components, "token_snapshot") or {}
    launch = _data(components, "launch_behaviour") or {}
    checkpoint = launch.get("checkpoint") if isinstance(launch.get("checkpoint"), dict) else {}
    risk = _data(components, "token_control_and_ownership_risk") or {}
    checks = {
        "token_snapshot.top10_holder_pct": _is_pct(snapshot.get("top10_holder_pct")),
        "token_snapshot.creator_rug_rate": _is_rate(snapshot.get("creator_rug_rate")),
        "launch_behaviour.feed_gap_detected": isinstance(launch.get("feed_gap_detected"), bool),
        "launch_behaviour.creator_sold_within_60s": isinstance(launch.get("creator_sold_within_60s"), bool),
        "launch_behaviour.creator_bundle_supply_pct": _is_pct(launch.get("creator_bundle_supply_pct")),
        "launch_behaviour.first_block_external_buyers": _is_u32(launch.get("first_block_external_buyers")),
        "launch_behaviour.organic_buyers_30s": _is_u32(launch.get("organic_buyers_30s")),
        "launch_behaviour.checkpoint.unique_buyers": _is_u32(checkpoint.get("unique_buyers")),
        "launch_behaviour.checkpoint.top10_holder_pct": _is_pct(checkpoint.get("top10_holder_pct")),
        "launch_behaviour.checkpoint.sell_depth_to_position_ratio": _is_nonnegative(checkpoint.get("sell_depth_to_position_ratio")),
        "launch_behaviour.wash_trade_suspected": isinstance(launch.get("wash_trade_suspected"), bool),
        "launch_behaviour.creator_prior_launches_60m": _is_u32(launch.get("creator_prior_launches_60m")),
        "launch_behaviour.sniper_wallets_first_3_blocks": _is_u32(launch.get("sniper_wallets_first_3_blocks")),
        "token_control.feed_gap_detected": isinstance(risk.get("feed_gap_detected"), bool),
        "token_control.mint_authority_active": isinstance(risk.get("mint_authority_active"), bool),
        "token_control.freeze_authority_active": isinstance(risk.get("freeze_authority_active"), bool),
        "token_control.permanent_delegate": isinstance(risk.get("permanent_delegate"), bool),
        "token_control.transfer_hook_present": isinstance(risk.get("transfer_hook_present"), bool),
        "token_control.default_frozen": isinstance(risk.get("default_frozen"), bool),
        "token_control.non_transferable": isinstance(risk.get("non_transferable"), bool),
        "token_control.transfer_fee_pct": _is_pct(risk.get("transfer_fee_pct")),
        "token_control.creator_sold_supply_pct_60s": _is_pct(risk.get("creator_sold_supply_pct_60s")),
        "token_control.creator_sold_supply_pct_5m": _is_pct(risk.get("creator_sold_supply_pct_5m")),
        "token_control.related_wallet_supply_pct": _is_pct(risk.get("related_wallet_supply_pct")),
        "token_control.related_wallet_sold_supply_pct_5m": _is_pct(risk.get("related_wallet_sold_supply_pct_5m")),
        "launch_behaviour.checkpoint.top1_holder_pct": _is_pct(checkpoint.get("top1_holder_pct")),
        "launch_behaviour.checkpoint.top5_holder_pct": _is_pct(checkpoint.get("top5_holder_pct")),
        "token_control.creator_funding_cluster_detected": isinstance(risk.get("creator_funding_cluster_detected"), bool),
        "launch_behaviour.checkpoint.liquidity_quote": _is_nonnegative(checkpoint.get("liquidity_quote")),
        "token_control.liquidity_60s_ago_quote": _is_json_number(risk.get("liquidity_60s_ago_quote")) and _is_nonnegative(risk.get("liquidity_60s_ago_quote")),
        "token_control.price_drawdown_60s_pct": _is_json_number(risk.get("price_drawdown_60s_pct")) and _is_pct(risk.get("price_drawdown_60s_pct")),
        "token_control.organic_buyers_30s": _is_u32(risk.get("organic_buyers_30s")),
        "token_control.wash_trade_suspected": isinstance(risk.get("wash_trade_suspected"), bool),
        "launch_behaviour.checkpoint.sell_quote_available": isinstance(checkpoint.get("sell_quote_available"), bool),
        "launch_behaviour.checkpoint.sell_quote_age_ms": _is_u32(checkpoint.get("sell_quote_age_ms")),
        "launch_behaviour.checkpoint.sell_price_impact_pct": _is_pct(checkpoint.get("sell_price_impact_pct")),
        "launch_behaviour.checkpoint.sell_depth_to_position_ratio_for_rugpull": _is_nonnegative(checkpoint.get("sell_depth_to_position_ratio")),
    }
    return [name for name, present in checks.items() if not present]


def _authority_rows_by_provider(rows) -> dict:
    by_provider = {}
    for row in rows or []:
        record = _record(row)
        provider_id = record.get("provider_id")
        if isinstance(provider_id, str) and provider_id and provider_id not in by_provider:
            by_provider[provider_id] = record
    return by_provider


def _authority_observation_fresh(record: dict, now: datetime) -> bool:
    observed_at = record.get("observed_at")
    if not isinstance(observed_at, datetime):
        return False
    if observed_at.tzinfo is None:
        observed_at = observed_at.replace(tzinfo=timezone.utc)
    return 0 <= (now - observed_at).total_seconds() <= EXECUTION_AUTHORITY_FRESH_SECONDS


def _authority_slot_spread(by_provider: dict) -> int | None:
    if len(by_provider) != 2:
        return None
    slots = [_whole(record.get("slot")) for record in by_provider.values()]
    if any(slot is None for slot in slots):
        return None
    return abs(slots[0] - slots[1])


def execution_provider_quorum(
    feed_rows,
    provider_ids,
    authority_rows,
    graph_coverage_pct=None,
    *,
    now: datetime | None = None,
) -> dict:
    """Provider quorum for execution_data, fail-closed, from already-fetched rows.

    provider_count counts only configured providers with a fresh healthy feed.
    matching_provider_count is 2 only when the feed pair is healthy and the
    two providers agree on mint authority, fresh, with slot spread <= 32.
    mismatched_provider_count counts providers with a fresh authority
    observation when no such agreement holds (0 when the fields agree); it is
    a disagreement proxy, and the quorum still blocks either way.
    slot_gap_detected is true unless both authority observations are fresh
    with slot spread <= 32 and the feed pair is healthy.
    Coverage is the share of EXECUTION_AUTHORITY_FIELDS the two providers
    agree on (100 only on full agreement, None without two observations).
    It is deliberately NOT the wallet-graph coverage: graph coverage is
    event-decode agreement, structurally below 100 under sampled admission,
    and using it here made the execution quorum unreachable even when both
    providers agreed on every authority field (2026-12-22). The graph
    value stays in its own onchain_graph component. graph_coverage_pct is
    accepted for call-site compatibility and ignored.
    """
    current = now or datetime.now(timezone.utc)
    provider_ids = tuple(provider_ids or ())
    healthy = healthy_provider_ids(
        feed_rows or [], provider_ids, now=current,
        max_age_seconds=EXECUTION_FEED_HEARTBEAT_MAX_SECONDS,
    )
    feed_pair_healthy = (
        len(provider_ids) == 2
        and provider_ids[0] != provider_ids[1]
        and set(healthy) == set(provider_ids)
    )
    by_provider = _authority_rows_by_provider(authority_rows)
    rows = list(by_provider.values())
    fields_agree = (
        len(rows) == 2
        and rows[0].get("provider_id") != rows[1].get("provider_id")
        and all(rows[0].get(field) == rows[1].get(field) for field in EXECUTION_AUTHORITY_FIELDS)
    )
    fresh = [_authority_observation_fresh(record, current) for record in rows]
    slot_spread = _authority_slot_spread(by_provider)
    authority_quorum = bool(
        fields_agree and slot_spread is not None
        and slot_spread <= EXECUTION_AUTHORITY_SLOT_SPREAD_MAX
        and len(fresh) == 2 and all(fresh)
    )
    if len(rows) == 2 and rows[0].get("provider_id") != rows[1].get("provider_id"):
        agreed = sum(
            1 for field in EXECUTION_AUTHORITY_FIELDS
            if rows[0].get(field) == rows[1].get(field)
        )
        coverage = agreed * 100.0 / len(EXECUTION_AUTHORITY_FIELDS)
    else:
        coverage = None
    return {
        "provider_count": len(healthy),
        "matching_provider_count": 2 if feed_pair_healthy and authority_quorum else 0,
        "mismatched_provider_count": (
            0 if fields_agree else sum(1 for is_fresh in fresh if is_fresh)
        ),
        "provider_agreement_coverage_pct": coverage,
        "slot_gap_detected": not (
            feed_pair_healthy and len(fresh) == 2 and all(fresh)
            and slot_spread is not None
            and slot_spread <= EXECUTION_AUTHORITY_SLOT_SPREAD_MAX
        ),
    }


def jupiter_round_trip_cost_fraction(route_quote) -> float | None:
    """Measured all-in round-trip cost as a fraction of the quoted notional.

    Port of Rust jupiter_round_trip_cost_fraction
    (engine/src/paper_snapshot.rs): route loss max(0, 1 - sell_out/buy_in)
    plus total network fees over the notional plus a 2x50 bps slippage
    reserve. Returns None unless the quote's network fees AND transfer fee
    are both complete: otherwise the all-in cost would be understated.
    """
    if route_quote is None:
        return None
    quote = _record(route_quote)
    if quote.get("network_fees_complete") is not True:
        return None
    if quote.get("transfer_fee_complete") is not True:
        return None
    buy_in = _whole(quote.get("quote_size_lamports"))
    sell_out = _whole(quote.get("sell_out_amount_raw"))
    fees = _whole(quote.get("network_fee_total_lamports"))
    if buy_in is None or buy_in <= 0:
        return None
    if sell_out is None or sell_out <= 0:
        return None
    if fees is None or fees < 0:
        return None
    # Ex-ante landed-failure cost per leg: q/(1-q)*(signature+priority)
    # with the declared prior. Success signature+priority is already in
    # network_fee_total, so this adds only expected failures. Missing
    # per-leg fees -> unknown cost (None), never q=0 silently.
    from .all_in_cost_model import (
        DECLARED_FAILURE_PRIOR, AttemptCostError, ex_ante_failure_cost_lamports,
    )
    failure_lamports = 0
    for leg_key in ("buy_network_fees", "sell_network_fees"):
        leg = quote.get(leg_key)
        if isinstance(leg, str):
            try:
                leg = json.loads(leg)
            except ValueError:
                return None
        if not isinstance(leg, dict):
            return None
        try:
            failure_lamports += ex_ante_failure_cost_lamports(
                signature_fee_lamports=leg.get("signature_fee_lamports"),
                priority_fee_lamports=leg.get("priority_fee_lamports"),
                prior=DECLARED_FAILURE_PRIOR)
        except AttemptCostError:
            return None
    route_loss = max(0.0, 1.0 - sell_out / buy_in)
    cost = (route_loss + fees / buy_in + failure_lamports / buy_in
            + EXECUTION_SLIPPAGE_RESERVE_FRACTION)
    if not math.isfinite(cost) or cost < 0:
        return None
    return cost


def execution_quorum_and_costs(
    *,
    feed_rows,
    provider_ids,
    authority_rows,
    graph_coverage_pct=None,
    route_quote=None,
    quote_fresh: bool,
    now: datetime | None = None,
) -> dict:
    """Single entry point for the execution_data quorum/cost fields.

    expected_gross_edge_fraction is None by design: no calibrated strategy
    cohort exists (0 closed trades), so no honest gross edge estimate can be
    produced. minimum_net_edge_fraction is the documented PAPER policy
    buffer. Until a calibrated edge exists, the engine's stage-5 edge gate
    still cannot pass; this fix removes only the quorum and measured-cost
    blockers, fail-closed.
    """
    fields = execution_provider_quorum(
        feed_rows, provider_ids, authority_rows, graph_coverage_pct, now=now,
    )
    fields["round_trip_cost_fraction"] = (
        jupiter_round_trip_cost_fraction(route_quote) if quote_fresh else None
    )
    fields["expected_gross_edge_fraction"] = None
    fields["minimum_net_edge_fraction"] = MINIMUM_NET_EDGE_FRACTION
    fields["edge_estimate_status"] = EDGE_ESTIMATE_STATUS_UNCALIBRATED
    fields["edge_estimate_source"] = None
    return fields


def missing_execution_completeness_fields(execution_data) -> list[str]:
    """Execution fields that would still fail the Rust decoder/builder gates.

    Mirrors engine/src/collector_strategy_input.rs adapt_collector_strategy_input
    (quorum and exit-depth/cost gates) and strategy_input_builder.rs
    execution_evidence_is_valid (cost/gross/buffer/impact ranges). The
    sell-quote freshness check uses quote_age_ms, which the decoder turns
    into sell_quote_fresh (<= 3_000 ms).
    """
    data = execution_data if isinstance(execution_data, dict) else {}
    quote_age_ms = _whole(data.get("quote_age_ms"))
    provider_count = data.get("provider_count")
    matching = data.get("matching_provider_count")
    mismatched = data.get("mismatched_provider_count")
    coverage = _finite(data.get("provider_agreement_coverage_pct"))
    cost = _finite(data.get("round_trip_cost_fraction"))
    gross = _finite(data.get("expected_gross_edge_fraction"))
    buffer = _finite(data.get("minimum_net_edge_fraction"))
    depth = _finite(data.get("sell_depth_to_position_ratio"))
    entry_impact = _finite(data.get("buy_price_impact_pct"))
    exit_impact = _finite(data.get("sell_price_impact_pct"))
    checks = {
        "execution_readiness.provider_count": _is_u32(provider_count) and provider_count >= 2,
        "execution_readiness.matching_provider_count": _is_u32(matching) and matching >= 2,
        "execution_readiness.mismatched_provider_count": _is_u32(mismatched) and mismatched == 0,
        "execution_readiness.provider_agreement_coverage_pct": coverage is not None and coverage == 100.0,
        "execution_readiness.slot_gap_detected": data.get("slot_gap_detected") is False,
        "execution_readiness.sell_quote_fresh": quote_age_ms is not None and quote_age_ms <= 3_000,
        "execution_readiness.sell_depth_to_position_ratio": depth is not None and depth >= 2.0,
        "execution_readiness.round_trip_cost_fraction": cost is not None and 0.0 <= cost <= 0.20,
        "execution_readiness.expected_gross_edge_fraction": gross is not None and 0.0 < gross <= 1.0,
        "execution_readiness.minimum_net_edge_fraction": buffer is not None and 0.0 <= buffer <= 0.10,
        "execution_readiness.estimated_entry_impact_pct": entry_impact is not None and 0.0 <= entry_impact <= 3.0,
        "execution_readiness.estimated_exit_impact_pct": exit_impact is not None and 0.0 <= exit_impact <= 5.0,
    }
    return [name for name, present in checks.items() if not present]


def _is_json_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_u32(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 2**32 - 1


def _is_pct(value) -> bool:
    return _is_json_number(value) and math.isfinite(float(value)) and 0 <= float(value) <= 100


def _is_rate(value) -> bool:
    return _is_json_number(value) and math.isfinite(float(value)) and 0 <= float(value) <= 1


def _is_nonnegative(value) -> bool:
    return _is_json_number(value) and math.isfinite(float(value)) and float(value) >= 0


def _record(row) -> dict:
    if isinstance(row, dict):
        return row
    return dict(row)


def _delta_row(row: dict, actor_key: str = "actor_wallet") -> dict:
    relation = row.get("relation")
    amount = _whole(row.get("token_delta_raw") if "token_delta_raw" in row else row.get("token_delta"))
    status = row.get("balance_status")
    consistent = row.get("direction_consistent")
    # Token-delta completeness is independent of the quote leg: native
    # SOL bonding-curve trades have an exact token delta but no quote
    # token delta, and must not be discarded as incomplete.
    complete = (
        status in ("complete", "quote_delta_missing", "quote_delta_ambiguous",
                   "quote_direction_mismatch")
        and consistent is True and amount is not None
        and ((relation == "sold" and amount <= 0) or (relation == "bought" and amount > 0))
    )
    return {
        "actor": row.get(actor_key) or row.get("actor"),
        "relation": relation,
        "observed_at_ms": _ms(row.get("observed_at")),
        "slot": _whole(row.get("slot")),
        "token_delta": amount,
        "delta_complete": complete,
        "provider_count": _whole(row.get("provider_count")),
        "signature": row.get("signature"),
    }


def _flow_reconciled(row: dict) -> bool:
    providers = _whole(row.get("provider_count"))
    return row.get("attribution_status") in RECONCILED_FLOW_STATUSES and providers == 2


async def fetch_strategy_evidence_rows(
    conn=None, *, mint: str, creator: str | None, created_at: datetime | None,
    created_slot: int | None, provider_ids: list[str], holder_owners: list[str],
    pair_address: str | None, quote_mint: str | None, now: datetime,
    pool=None, db_slots: asyncio.Semaphore | None = None,
    timings: dict | None = None,
) -> dict:
    """Load the observations compute_strategy_evidence needs.

    Independent read groups run concurrently. When ``pool`` is given each
    query takes its own pooled connection bounded by ``db_slots`` (the
    caller's global evidence budget, shared across mints so calibration and
    ledger traffic keep pool headroom); with only ``conn`` the reads stay on
    that connection but still interleave at await points. Dependencies are
    preserved: priors before prior detail/supplies/sells/slot coverage,
    window deltas before the wash-funding walk. Query failure propagates
    (fail-closed) except the wash walk, exactly as before.
    """
    async def _q(name, method, sql, *args):
        started = time.monotonic()
        try:
            if pool is not None:
                if db_slots is not None:
                    async with db_slots:
                        async with pool.acquire() as pooled:
                            return await getattr(pooled, method)(sql, *args)
                async with pool.acquire() as pooled:
                    return await getattr(pooled, method)(sql, *args)
            return await getattr(conn, method)(sql, *args)
        finally:
            if timings is not None:
                timings[name] = round((time.monotonic() - started) * 1000)
    fetched = {
        "prior_count": None,
        "prior_60m_complete": None,
        "prior_60m_other": None,
        "priors": [],
        "slot_rows": [],
        "first_block_events": [],
        "first_block_truncated": False,
        "window_deltas": [],
        "window_deltas_truncated": False,
        "flows": [],
        "flows_truncated": False,
        "wash_funding_links": [],
        "wash_funding_query_ok": False,
        "funding_links": [],
        "funding_query_ok": False,
        "graph_edges": [],
        "graph_edges_truncated": False,
        "launch_aggregates": None,
        "liquidity_then": None,
    }
    async def _wash_funding_walk(seed_wallets):
        """Shared-funder walk seeded by round-trippers only.

        _wash_trade only ever asks whether round-trippers share a
        funder, so seeding every window actor wasted the walk and
        truncated it (>256 actors) exactly on busy launches where
        wash matters. Failure stays fail-closed (query_ok False).
        """
        seed = sorted(seed_wallets)
        if not seed:
            fetched["wash_funding_links"] = []
            fetched["wash_funding_query_ok"] = True
            return
        if len(seed) > WASH_SEED_LIMIT:
            fetched["wash_funding_truncated"] = True
            fetched["wash_funding_query_ok"] = False
            return
        try:
            wash_links = [dict(row) for row in await _q("wash_funding", "fetch",
                """WITH RECURSIVE funding_walk AS (
                     SELECT wallet AS target_wallet, wallet AS current_wallet,
                            ARRAY[wallet]::text[] AS path, 0::int AS hops
                     FROM unnest($1::text[]) AS seed(wallet)
                     UNION ALL
                     SELECT walk.target_wallet, link.source_wallet,
                            walk.path || link.source_wallet, walk.hops + 1
                     FROM funding_walk walk
                     JOIN LATERAL (
                       SELECT source_wallet
                       FROM collector_wallet_funding_links
                       WHERE destination_wallet=walk.current_wallet
                         AND provider_agreement_count=2
                         AND evidence_status='direct_transfer'
                         AND transfer_kind IN ('system_sol','wrapped_sol')
                         AND observed_at >= now()-interval '7 days'
                         AND observed_at <= now()
                       ORDER BY observed_at DESC
                       LIMIT 20
                     ) link ON TRUE
                     WHERE walk.hops < 2
                       AND link.source_wallet <> ALL(walk.path)
                   )
                   SELECT current_wallet AS source_wallet,
                          target_wallet AS destination_wallet,
                          2 AS provider_agreement_count, MIN(hops) AS hops
                   FROM funding_walk
                   WHERE hops > 0
                   GROUP BY current_wallet,target_wallet
                   LIMIT $2""",
                seed, EVENT_ROW_LIMIT + 1,
            )]
            fetched["wash_funding_truncated"] = len(wash_links) > EVENT_ROW_LIMIT
            fetched["wash_funding_links"] = wash_links[:EVENT_ROW_LIMIT]
            fetched["wash_funding_query_ok"] = not fetched["wash_funding_truncated"]
        except Exception:
            fetched["wash_funding_query_ok"] = False
    async def _priors_group():
        if isinstance(creator, str) and creator and isinstance(created_at, datetime):
            # Priors are launches BEFORE this mint (2026-12-18): the
            # unbounded count included the creator's later launches,
            # so a prolific creator permanently pushed every older
            # mint's rug rate to the unexamined bound. No created_at =
            # prior_count stays None and the rate stays missing
            # (fail-closed), never a guessed zero.
            prior = await _q("prior_count", "fetchrow",
                """SELECT COUNT(*) AS prior_count
                   FROM token_launches
                   WHERE creator=$1 AND mint<>$2
                     AND created_at IS NOT NULL AND created_at < $3""",
                creator, mint, created_at,
            )
            fetched["prior_count"] = int(prior["prior_count"]) if prior and prior["prior_count"] is not None else None
            if isinstance(created_at, datetime):
                window_start = created_at - timedelta(minutes=60)
                counts = await _q("prior_60m", "fetchrow",
                    """SELECT COUNT(*) FILTER (WHERE completeness='complete') AS complete_count,
                              COUNT(*) FILTER (WHERE completeness<>'complete') AS other_count
                       FROM token_launches
                       WHERE creator=$1 AND mint<>$2 AND created_at IS NOT NULL
                         AND created_at >= $3 AND created_at < $4""",
                    creator, mint, window_start, created_at,
                )
                if counts:
                    fetched["prior_60m_complete"] = int(counts["complete_count"])
                    fetched["prior_60m_other"] = int(counts["other_count"])
            if fetched["prior_count"]:
                # Detail for the newest PRIOR_DETAIL_LIMIT priors even
                # when the count exceeds it (2026-12-18): skipping
                # detail entirely made rug_rate a permanent 1.0 bound
                # for any creator with >40 priors. Unexamined priors
                # still count as rugged in _rug_rate (conservative
                # upper bound), so the rate only drops below 1 by
                # examined-clean evidence, never by assumption.
                fetched["priors"] = [dict(row) for row in await _q("priors", "fetch",
                    """SELECT mint, created_at, created_slot, completeness
                       FROM token_launches
                       WHERE creator=$1 AND mint<>$2
                         AND created_at IS NOT NULL AND created_at < $3
                       ORDER BY created_at DESC LIMIT $4""",
                    creator, mint, created_at, PRIOR_DETAIL_LIMIT,
                )]
        prior_mints = [row["mint"] for row in fetched["priors"]]
        prior_slots = [int(row["created_slot"]) for row in fetched["priors"] if row.get("created_slot") is not None]
        slots = []
        if isinstance(created_slot, int):
            slots.extend([created_slot, created_slot + 1, created_slot + 2])
        slots.extend(prior_slots)
        if slots:
            fetched["slot_rows"] = [dict(row) for row in await _q("slot_rows", "fetch",
                """SELECT slot, complete, observed_by, gap_reason,
                          'global'::text AS coverage_scope
                   FROM collector_slot_coverage
                   WHERE slot = ANY($1::bigint[])
                   UNION ALL
                   SELECT slot, complete, observed_by, gap_reason,
                          'mint'::text AS coverage_scope
                   FROM collector_mint_slot_coverage
                   WHERE mint = $2 AND slot = ANY($1::bigint[])""",
                slots, mint,
            )]
        if prior_mints:
            supplies = [dict(row) for row in await _q("prior_supplies", "fetch",
                """SELECT DISTINCT mint, provider_id, supply_raw::text AS supply_raw
                   FROM collector_mint_authority_observations WHERE mint = ANY($1::text[])""",
                prior_mints,
            )]
            sells = [dict(row) for row in await _q("prior_sells", "fetch",
                """SELECT mint, observed_at, token_delta_raw::text AS token_delta_raw,
                          balance_status, direction_consistent, relation
                   FROM collector_event_balance_deltas
                   WHERE actor_wallet=$1 AND mint = ANY($2::text[]) AND relation='sold'""",
                creator, prior_mints,
            )]
            fetched["prior_supplies"] = supplies
            fetched["prior_sells"] = sells
    async def _first_block_group():
        if isinstance(created_slot, int):
            rows = [dict(row) for row in await _q("first_block", "fetch",
                """SELECT e.slot, e.relation, e.actor_wallet, e.signature, e.event_index,
                          d.token_delta_raw::text AS token_delta_raw, d.balance_status,
                          d.direction_consistent,
                          (EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=e.signature AND s.event_index=e.event_index
                              AND s.program_id=e.program_id AND s.slot=e.slot
                              AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
                              AND s.relation=e.relation AND s.provider_id=($4::text[])[1]
                          ))::int
                          + (EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=e.signature AND s.event_index=e.event_index
                              AND s.program_id=e.program_id AND s.slot=e.slot
                              AND s.mint=e.mint AND s.actor_wallet=e.actor_wallet
                              AND s.relation=e.relation AND s.provider_id=($4::text[])[2]
                          ))::int AS provider_count
                   FROM collector_decoded_events e
                   LEFT JOIN collector_event_balance_deltas d
                     ON d.signature=e.signature AND d.event_index=e.event_index
                    AND d.program_id=e.program_id
                   WHERE e.mint=$1 AND e.slot BETWEEN $2 AND $3
                   ORDER BY e.slot, e.event_index
                   LIMIT $5""",
                mint, created_slot, created_slot + 2, list(provider_ids), EVENT_ROW_LIMIT + 1,
            )]
            fetched["first_block_truncated"] = len(rows) > EVENT_ROW_LIMIT
            fetched["first_block_events"] = rows[:EVENT_ROW_LIMIT]
    async def _window_group():
        if isinstance(created_at, datetime):
            window_end = created_at + timedelta(minutes=5)
            deltas = [dict(row) for row in await _q("window_deltas", "fetch",
                """SELECT actor_wallet, relation, observed_at, signature,
                          token_delta_raw::text AS token_delta_raw,
                          balance_status, direction_consistent
                   FROM collector_event_balance_deltas
                   WHERE mint=$1 AND observed_at >= $2 AND observed_at <= $3
                   ORDER BY observed_at LIMIT $4""",
                mint, created_at, window_end, EVENT_ROW_LIMIT + 1,
            )]
            fetched["window_deltas_truncated"] = len(deltas) > EVENT_ROW_LIMIT
            fetched["window_deltas"] = deltas[:EVENT_ROW_LIMIT]
            if not fetched["window_deltas_truncated"]:
                # Seed the shared-funder walk with round-trippers
                # only; incomplete rows make wash unknown anyway.
                round_trippers = _round_trippers_from_rows(
                    [_delta_row(row) for row in fetched["window_deltas"]])
                if round_trippers is not None:
                    await _wash_funding_walk(round_trippers.keys())
            # Truncated window: exact round-trippers come from the
            # aggregate phase below, which seeds the walk then.
    async def _flows_group():
        if isinstance(created_at, datetime):
            window_end = created_at + timedelta(minutes=5)
            flows = [dict(row) for row in await _q("flows", "fetch",
                """SELECT f.actor_wallet, f.direction, f.attribution_status, f.observed_at, f.signature,
                          (EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=f.signature AND s.event_index=f.event_index
                              AND s.program_id=f.program_id AND s.provider_id=($4::text[])[1]
                              AND s.slot=f.slot AND s.mint=f.token_mint
                              AND s.actor_wallet=f.actor_wallet
                              AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END
                          ))::int
                          + (EXISTS (SELECT 1 FROM collector_decoded_event_sources s
                            WHERE s.signature=f.signature AND s.event_index=f.event_index
                              AND s.program_id=f.program_id AND s.provider_id=($4::text[])[2]
                              AND s.slot=f.slot AND s.mint=f.token_mint
                              AND s.actor_wallet=f.actor_wallet
                              AND s.relation=CASE WHEN f.direction='inflow_to_token' THEN 'bought' ELSE 'sold' END
                          ))::int AS provider_count
                   FROM collector_capital_flow_events f
                   WHERE f.token_mint=$1 AND f.observed_at >= $2 AND f.observed_at <= $3
                   ORDER BY f.observed_at LIMIT $5""",
                mint, created_at, window_end, list(provider_ids), EVENT_ROW_LIMIT + 1,
            )]
            fetched["flows_truncated"] = len(flows) > EVENT_ROW_LIMIT
            fetched["flows"] = flows[:EVENT_ROW_LIMIT]
    async def _funding_group():
        if isinstance(creator, str) and creator:
            # Shared index-driven UNION spelling (batch 7), branch-
            # capped (batch 8); the OR spelling seq-scanned the
            # whole funding table and was the dominant evidence
            # cost (5-8 s/mint in production). No holder-owner
            # branches: _related_set never read owner-touching
            # links, but a hyperactive holder truncated the fetch
            # and poisoned funding_query_ok for a normal creator.
            links = [dict(row) for row in await _q("funding_links", "fetch",
                creator_funding_links_sql(
                    "$1::text",
                    columns=("source_wallet, destination_wallet, "
                             "provider_agreement_count"),
                    branch_limit=EVENT_ROW_LIMIT + 1)
                + "\n                   LIMIT $2",
                creator, EVENT_ROW_LIMIT + 1,
            )]
            fetched["funding_query_ok"] = len(links) <= EVENT_ROW_LIMIT
            fetched["funding_links"] = links[:EVENT_ROW_LIMIT]
            edges = [dict(row) for row in await _q("graph_edges", "fetch",
                """SELECT from_entity_id, to_entity_id, relation,
                          (SELECT COUNT(DISTINCT provider_id) FROM wallet_graph_evidence ev
                            WHERE ev.edge_id=e.id) AS provider_count
                   FROM wallet_graph_edges e
                   WHERE relation IN ('funded_by','cluster_candidate')
                     AND (from_entity_id=$1 OR to_entity_id=$1)
                   LIMIT $2""",
                creator, GRAPH_EDGE_LIMIT + 1,
            )]
            fetched["graph_edges_truncated"] = len(edges) > GRAPH_EDGE_LIMIT
            fetched["graph_edges"] = edges[:GRAPH_EDGE_LIMIT]
    async def _launch_aggregates_group():
        """Exact aggregates when a launch row fetch truncated >2000.

        Row caps keep the envelope bounded, but a busy launch then
        lost creator/related/bundle/wash fields entirely (None).
        These aggregates run only on truncation, over the same
        tables/filters as the row fetches, and are exact: creator
        sold, related/total sold, bundle/snipers, and the wash
        round-tripper list that seeds the shared-funder walk.
        Related semantics mirror compute: exact creator+related
        when funding+graph were untruncated, conservative bounds
        (all first-slot buys / total sold) when unknown. Venue
        wallets are not excluded here, so related may overstate
        (conservative), never understate. Any failure leaves
        launch_aggregates None and the fields fail-closed.
        """
        if not (isinstance(creator, str) and creator
                and isinstance(created_at, datetime)):
            return
        if not (fetched["first_block_truncated"]
                or fetched["window_deltas_truncated"]
                or fetched["flows_truncated"]):
            return
        related_known = bool(
            fetched.get("funding_query_ok")
            and not fetched.get("graph_edges_truncated"))
        related = []
        if related_known:
            related = sorted(_related_set({
                "creator": creator,
                "funding_links": [{
                    "source": row.get("source_wallet"),
                    "destination": row.get("destination_wallet"),
                    "agreement": row.get("provider_agreement_count"),
                } for row in fetched.get("funding_links") or []],
                "graph_edges": [{
                    "a": row.get("from_entity_id"),
                    "b": row.get("to_entity_id"),
                    "relation": row.get("relation"),
                    "provider_confirmed": (
                        _whole(row.get("provider_count")) or 0) >= 2,
                } for row in fetched.get("graph_edges") or []],
            }))
        window_end = created_at + timedelta(minutes=5)
        created_60 = created_at + timedelta(seconds=60)
        aggregates: dict = {}
        try:
            if fetched["window_deltas_truncated"] or fetched["flows_truncated"]:
                window_row = await _q("launch_aggregate_window", "fetchrow",
                    """WITH rows AS (
                         SELECT actor_wallet AS actor, relation, observed_at,
                                token_delta_raw AS delta,
                                (balance_status IN ('complete','quote_delta_missing',
                                    'quote_delta_ambiguous','quote_direction_mismatch')
                                 AND direction_consistent IS TRUE
                                 AND token_delta_raw IS NOT NULL) AS flag_complete,
                                (balance_status IN ('complete','quote_delta_missing',
                                    'quote_delta_ambiguous','quote_direction_mismatch')
                                 AND direction_consistent IS TRUE
                                 AND ((relation='sold' AND token_delta_raw<=0)
                                      OR (relation='bought' AND token_delta_raw>0)))
                                  AS complete
                         FROM collector_event_balance_deltas
                         WHERE mint=$1 AND observed_at >= $3 AND observed_at <= $4
                       )
                       SELECT
                         COALESCE(SUM(ABS(delta)) FILTER (WHERE actor=$2 AND relation='sold'
                           AND observed_at <= $6 AND complete),0)::text
                           AS creator_sold_60s_raw,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold'
                           AND observed_at <= $6 AND complete)
                           AS creator_sold_60s_complete_count,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold'
                           AND observed_at <= $6 AND NOT flag_complete)
                           AS creator_sold_60s_flag_incomplete_count,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold'
                           AND observed_at <= $6 AND flag_complete AND NOT complete)
                           AS creator_sold_60s_invalid_count,
                         COALESCE(SUM(ABS(delta)) FILTER (WHERE actor=$2 AND relation='sold'
                           AND complete),0)::text AS creator_sold_5m_raw,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold' AND complete)
                           AS creator_sold_5m_complete_count,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold'
                           AND NOT flag_complete)
                           AS creator_sold_5m_flag_incomplete_count,
                         COUNT(*) FILTER (WHERE actor=$2 AND relation='sold'
                           AND flag_complete AND NOT complete)
                           AS creator_sold_5m_invalid_count,
                         COALESCE(SUM(ABS(delta)) FILTER (WHERE relation='sold'
                           AND actor=ANY($5::text[]) AND complete),0)::text
                           AS related_sold_5m_raw,
                         COUNT(*) FILTER (WHERE relation='sold'
                           AND actor=ANY($5::text[]) AND NOT complete)
                           AS related_sold_5m_incomplete_count,
                         COALESCE(SUM(ABS(delta)) FILTER (WHERE relation='sold'
                           AND complete),0)::text AS total_sold_5m_raw,
                         COUNT(*) FILTER (WHERE relation='sold' AND NOT complete)
                           AS total_sold_5m_incomplete_count,
                         COUNT(*) FILTER (WHERE relation IN ('bought','sold')
                           AND NOT complete) AS wash_incomplete_count
                       FROM rows""",
                    mint, creator, created_at, window_end, related, created_60,
                )
                flows_row = await _q("launch_aggregate_flows", "fetchrow",
                    """WITH creator_flows AS (
                         SELECT f.observed_at,
                                (f.attribution_status IN (
                                   'single_swap_quote_reconciled',
                                   'single_swap_instruction_quote_exact')
                                 AND EXISTS (SELECT 1
                                   FROM collector_decoded_event_sources s
                                   WHERE s.signature=f.signature
                                     AND s.event_index=f.event_index
                                     AND s.program_id=f.program_id
                                     AND s.provider_id=($5::text[])[1]
                                     AND s.slot=f.slot AND s.mint=f.token_mint
                                     AND s.actor_wallet=f.actor_wallet
                                     AND s.relation='sold')
                                 AND EXISTS (SELECT 1
                                   FROM collector_decoded_event_sources s
                                   WHERE s.signature=f.signature
                                     AND s.event_index=f.event_index
                                     AND s.program_id=f.program_id
                                     AND s.provider_id=($5::text[])[2]
                                     AND s.slot=f.slot AND s.mint=f.token_mint
                                     AND s.actor_wallet=f.actor_wallet
                                     AND s.relation='sold')) AS reconciled
                         FROM collector_capital_flow_events f
                         WHERE f.token_mint=$1 AND f.actor_wallet=$2
                           AND f.direction='outflow_from_token'
                           AND f.observed_at >= $3 AND f.observed_at <= $4
                       )
                       SELECT
                         COUNT(*) FILTER (WHERE observed_at <= $6 AND reconciled)
                           AS creator_flow_60s_reconciled_count,
                         COUNT(*) FILTER (WHERE observed_at <= $6 AND NOT reconciled)
                           AS creator_flow_60s_unreconciled_count,
                         COUNT(*) FILTER (WHERE reconciled)
                           AS creator_flow_5m_reconciled_count,
                         COUNT(*) FILTER (WHERE NOT reconciled)
                           AS creator_flow_5m_unreconciled_count
                       FROM creator_flows""",
                    mint, creator, created_at, window_end,
                    list(provider_ids), created_60,
                )
                if window_row is None or flows_row is None:
                    return
                aggregates["window"] = {**dict(window_row), **dict(flows_row)}
                wash_incomplete = _agg_int(
                    aggregates["window"], "wash_incomplete_count")
                if fetched["window_deltas_truncated"]:
                    tripper_rows = [dict(row) for row in await _q(
                        "launch_aggregate_wash", "fetch",
                        """WITH rows AS (
                             SELECT actor_wallet AS actor, relation,
                                    observed_at, signature,
                                    token_delta_raw AS delta
                             FROM collector_event_balance_deltas
                             WHERE mint=$1 AND observed_at >= $2
                               AND observed_at <= $3
                               AND balance_status IN ('complete',
                                 'quote_delta_missing','quote_delta_ambiguous',
                                 'quote_direction_mismatch')
                               AND direction_consistent IS TRUE
                               AND ((relation='sold' AND token_delta_raw<=0)
                                    OR (relation='bought' AND token_delta_raw>0))
                           ), ordered AS (
                             SELECT actor, relation, observed_at, delta,
                                    SUM(delta) OVER (
                                      PARTITION BY actor
                                      ORDER BY observed_at,
                                        CASE WHEN relation='bought'
                                             THEN 0 ELSE 1 END,
                                        signature
                                      ROWS UNBOUNDED PRECEDING) AS prefix
                             FROM rows
                           ), per_actor AS (
                             SELECT actor,
                                    COALESCE(SUM(delta) FILTER (
                                      WHERE relation='bought'),0) AS bought,
                                    COALESCE(-SUM(delta) FILTER (
                                      WHERE relation='sold'),0)
                                      + LEAST(MIN(prefix),0) AS matched_sold,
                                    MIN(observed_at) FILTER (
                                      WHERE relation='bought') AS buy_at
                             FROM ordered GROUP BY actor
                           )
                           SELECT p.actor, p.buy_at,
                                  (SELECT MIN(r.observed_at) FROM rows r
                                    WHERE r.actor=p.actor
                                      AND r.relation='sold'
                                      AND r.observed_at >= p.buy_at)
                                    AS sell_at
                           FROM per_actor p
                           WHERE p.bought > 0
                             AND p.matched_sold * 100 >= p.bought * 80
                           LIMIT $4""",
                        mint, created_at, window_end, 1001,
                    )]
                    aggregates["wash"] = {
                        "incomplete_count": wash_incomplete,
                        "round_trippers_truncated": len(tripper_rows) > 1000,
                        "round_trippers": [{
                            "actor": row.get("actor"),
                            "buy_at_ms": _ms(row.get("buy_at")),
                            "sell_at_ms": _ms(row.get("sell_at")),
                        } for row in tripper_rows[:1000]],
                    }
                    if wash_incomplete == 0 and len(tripper_rows) <= 1000:
                        await _wash_funding_walk(
                            [row.get("actor") for row in tripper_rows
                             if isinstance(row.get("actor"), str)])
                else:
                    # Flows truncated only: window rows are exact, so
                    # round-trippers come from them (walk already seeded).
                    round_trippers = _round_trippers_from_rows(
                        [_delta_row(row)
                         for row in fetched["window_deltas"]]) or {}
                    aggregates["wash"] = {
                        "incomplete_count": wash_incomplete,
                        "round_trippers_truncated": False,
                        "round_trippers": [{
                            "actor": actor,
                            "buy_at_ms": item["buy_at"],
                            "sell_at_ms": item["sell_at"],
                        } for actor, item in round_trippers.items()],
                    }
            if fetched["first_block_truncated"] and isinstance(created_slot, int):
                first_row = await _q("launch_aggregate_first_block", "fetchrow",
                    """WITH events AS (
                         SELECT e.slot, e.relation, e.actor_wallet AS actor,
                                d.token_delta_raw AS delta,
                                (d.balance_status IN ('complete',
                                   'quote_delta_missing','quote_delta_ambiguous',
                                   'quote_direction_mismatch')
                                 AND d.direction_consistent IS TRUE
                                 AND d.token_delta_raw > 0) AS complete,
                                (EXISTS (SELECT 1
                                   FROM collector_decoded_event_sources s
                                   WHERE s.signature=e.signature
                                     AND s.event_index=e.event_index
                                     AND s.program_id=e.program_id
                                     AND s.provider_id=($6::text[])[1]
                                     AND s.slot=e.slot AND s.mint=e.mint
                                     AND s.actor_wallet=e.actor_wallet
                                     AND s.relation=e.relation))::int
                                + (EXISTS (SELECT 1
                                   FROM collector_decoded_event_sources s
                                   WHERE s.signature=e.signature
                                     AND s.event_index=e.event_index
                                     AND s.program_id=e.program_id
                                     AND s.provider_id=($6::text[])[2]
                                     AND s.slot=e.slot AND s.mint=e.mint
                                     AND s.actor_wallet=e.actor_wallet
                                     AND s.relation=e.relation))::int
                                  AS provider_count
                         FROM collector_decoded_events e
                         LEFT JOIN collector_event_balance_deltas d
                           ON d.signature=e.signature
                          AND d.event_index=e.event_index
                          AND d.program_id=e.program_id
                         WHERE e.mint=$1 AND e.slot BETWEEN $3 AND $3 + 2
                       )
                       SELECT
                         COUNT(*) FILTER (WHERE relation='bought'
                           AND provider_count <> 2)
                           AS bought_provider_incomplete_count,
                         COUNT(DISTINCT actor) FILTER (WHERE slot=$3
                           AND relation='bought' AND actor <> $2)
                           AS first_block_external_buyers,
                         COUNT(DISTINCT actor) FILTER (WHERE relation='bought'
                           AND actor <> $2)
                           AS sniper_wallets_first_3_blocks,
                         COALESCE(SUM(delta) FILTER (WHERE slot=$3
                           AND relation='bought' AND complete
                           AND (NOT $5 OR actor=$2
                                OR actor=ANY($4::text[]))),0)::text
                           AS bundle_raw,
                         COUNT(*) FILTER (WHERE slot=$3 AND relation='bought'
                           AND NOT complete
                           AND (NOT $5 OR actor=$2
                                OR actor=ANY($4::text[])))
                           AS bundle_incomplete_count
                       FROM events""",
                    mint, creator, created_slot, related, related_known,
                    list(provider_ids),
                )
                if first_row is None:
                    return
                aggregates["first_block"] = dict(first_row)
        except Exception:
            fetched["launch_aggregates"] = None
            return
        fetched["launch_aggregates"] = aggregates or None
    async def _liquidity_group():
        if isinstance(pair_address, str) and pair_address and isinstance(quote_mint, str):
            target = now - timedelta(seconds=60)
            fetched["liquidity_then"] = await _q("liquidity_then", "fetchrow",
                """SELECT liquidity_quote::text AS liquidity_quote, price_native::text AS price_native,
                          quote_token_address, pair_address, observed_at
                   FROM collector_market_snapshots
                   WHERE token_mint=$1 AND pair_address=$2 AND target_is_base=TRUE
                     AND quote_token_address=$3
                     AND observed_at BETWEEN $4 AND $5
                   ORDER BY ABS(EXTRACT(EPOCH FROM (observed_at - $6)))
                   LIMIT 1""",
                mint, pair_address, quote_mint, now - timedelta(seconds=90), now - timedelta(seconds=45), target,
            )
    await asyncio.gather(
        _priors_group(), _first_block_group(), _window_group(), _flows_group(),
        _funding_group(), _liquidity_group(),
    )
    # Exact aggregates only when a launch fetch truncated; depends on
    # funding/graph for the related set, so it runs after the gather.
    await _launch_aggregates_group()
    return fetched


def build_evidence_input(
    *, now: datetime, launch, feed_healthy: bool, provider_ids: list[str],
    authority_rows, authority_quorum: bool, holder_data, market, route_quote,
    launch_flow, fetched: dict, sell_depth_quotes=None,
    curve_quote=None, sell_depth_ratio=None, mint=None, vault_identity=None,
    pumpswap_quote=None, sell_depth_source=None, preferred_venue=None,
) -> dict:
    """Normalize DB rows into the dict compute_strategy_evidence accepts."""
    launch = _record(launch) if launch is not None else {}
    market = _record(market) if market is not None else {}
    created_at = launch.get("created_at")
    created_ms = _ms(created_at)
    now_ms = _ms(now)
    slot_covered = {}
    for row in fetched.get("slot_rows") or []:
        observed = row.get("observed_by") or []
        if isinstance(observed, str):
            observed = [item.strip() for item in observed.strip("{}").split(",") if item.strip()]
        slot = int(row["slot"])
        # A complete row already required dual block agreement plus
        # A/B terminal decode proof when it was written; the block
        # witnesses may be survivor+fallback (e.g. B+OrbitFlare when
        # A is archival-dead on the launch slot), so requiring the
        # A/B pair in observed_by rejected exactly the coverage the
        # fallback proved. Two distinct witnesses remain mandatory:
        # one witness, or the same witness twice, never covers.
        witnesses = {str(item) for item in observed if item}
        slot_covered[slot] = slot_covered.get(slot, False) or (
            bool(row.get("complete")) and len(witnesses) >= 2
        )
    holder_accounts = None
    holder_accounts_by_provider = None
    holder_supply = None
    holder_census_accounted = None
    holder_census_related = None
    holder_census_digest = None
    if isinstance(holder_data, dict):
        def _accounts_list(value):
            if isinstance(value, str):
                import json
                try:
                    value = json.loads(value)
                except ValueError:
                    return None
            return value if isinstance(value, list) else None
        holder_accounts = _accounts_list(holder_data.get("accounts"))
        raw_by_provider = holder_data.get("accounts_by_provider")
        if isinstance(raw_by_provider, list) and len(raw_by_provider) >= 2:
            parsed = [_accounts_list(item) for item in raw_by_provider[:2]]
            if all(item is not None for item in parsed):
                holder_accounts_by_provider = parsed
        holder_supply = holder_data.get("supply_raw")
        holder_census_accounted = holder_data.get("census_accounted_raw")
        holder_census_related = holder_data.get("census_related_raw")
        holder_census_digest = holder_data.get("census_related_digest")
    supply = None
    controls = None
    if authority_quorum and authority_rows:
        agreed = authority_rows[0]
        supply = agreed.get("supply_raw")
        controls = mint_controls_from_authority_rows(authority_rows)
    priors = []
    supplies: dict[str, set] = {}
    for row in fetched.get("prior_supplies") or []:
        supplies.setdefault(row["mint"], set()).add(str(row["supply_raw"]))
    sells_by_mint: dict[str, list] = {}
    for row in fetched.get("prior_sells") or []:
        parsed = _delta_row(row)
        parsed["relation"] = "sold"
        sells_by_mint.setdefault(row["mint"], []).append(parsed)
    for row in fetched.get("priors") or []:
        values = supplies.get(row["mint"], set())
        priors.append({
            "mint": row["mint"],
            "created_at_ms": _ms(row.get("created_at")),
            "created_slot": _whole(row.get("created_slot")),
            "completeness": row.get("completeness"),
            "created_slot_covered": slot_covered.get(int(row["created_slot"])) is True if row.get("created_slot") is not None else False,
            "supply_raw": next(iter(values)) if len(values) == 1 else None,
            "sells": sells_by_mint.get(row["mint"], []),
        })
    then = fetched.get("liquidity_then")
    then = _record(then) if then is not None else None
    then_age = None
    if then and isinstance(then.get("observed_at"), datetime) and isinstance(now, datetime):
        then_age = int((now - then["observed_at"]).total_seconds() * 1000)
    market_age = None
    if isinstance(market.get("observed_at"), datetime) and isinstance(now, datetime):
        market_age = int((now - market["observed_at"]).total_seconds() * 1000)
    quote = _record(route_quote) if route_quote is not None else None
    organic = None
    unique = None
    if feed_healthy and launch_flow is not None:
        flow = _record(launch_flow)
        # No live count stays None (missing evidence), never a
        # manufactured 0: the checkpoint overlay below writes the
        # None explicitly so a stale checkpoint value cannot pass
        # the unique-buyers gate on old activity.
        organic = _whole(flow.get("organic_buyers_30s"))
        unique = _whole(flow.get("unique_buyers_5m"))
    # Batch 21: same pair, not just same quote mint. market_final
    # can substitute a different pair at assembly; comparing its
    # liquidity against the phase-1 pair's history mixes markets.
    same_market = bool(
        then and market
        and then.get("quote_token_address") == market.get("quote_token_address")
        and market.get("quote_token_address")
        and then.get("pair_address")
        and then.get("pair_address") == market.get("pair_address")
    )
    return {
        "now_ms": now_ms,
        "mint": mint or launch.get("mint"),
        "holder_owner_program": (
            holder_data.get("owner_program")
            if isinstance(holder_data, dict) else None),
        "vault_identity": (
            dict(vault_identity) if isinstance(vault_identity, dict)
            else _record(vault_identity) if vault_identity is not None
            else None),
        "creator": launch.get("creator"),
        "created_at_ms": created_ms,
        "created_slot": _whole(launch.get("created_slot")),
        "launch_completeness": launch.get("completeness"),
        "feed_healthy": bool(feed_healthy),
        "provider_ids": list(provider_ids),
        "supply_raw": supply,
        "holder_supply_raw": holder_supply,
        "holder_accounts": holder_accounts,
        "holder_accounts_by_provider": holder_accounts_by_provider,
        "holder_census_accounted_raw": holder_census_accounted,
        "holder_census_related_raw": holder_census_related,
        "holder_census_related_digest": holder_census_digest,
        "mint_controls": controls,
        "prior_count": fetched.get("prior_count"),
        "prior_60m_complete": fetched.get("prior_60m_complete"),
        "prior_60m_other": fetched.get("prior_60m_other"),
        "priors": priors,
        "slot_covered": slot_covered,
        "first_block_events": [_delta_row(row) for row in fetched.get("first_block_events") or []],
        "first_block_truncated": bool(fetched.get("first_block_truncated")),
        "window_deltas": [_delta_row(row) for row in fetched.get("window_deltas") or []],
        "window_deltas_truncated": bool(fetched.get("window_deltas_truncated")),
        "flows": [{
            "actor": row.get("actor_wallet"),
            "direction": row.get("direction"),
            "signature": row.get("signature"),
            "observed_at_ms": _ms(row.get("observed_at")),
            "reconciled": _flow_reconciled(row),
        } for row in fetched.get("flows") or []],
        "flows_truncated": bool(fetched.get("flows_truncated")),
        "wash_funding_links": [{
            "source": row.get("source_wallet"),
            "destination": row.get("destination_wallet"),
            "agreement": row.get("provider_agreement_count"),
        } for row in fetched.get("wash_funding_links") or []],
        "wash_funding_query_ok": bool(fetched.get("wash_funding_query_ok"))
            and not bool(fetched.get("wash_funding_truncated")),
        "funding_links": [{
            "source": row.get("source_wallet"),
            "destination": row.get("destination_wallet"),
            "agreement": row.get("provider_agreement_count"),
        } for row in fetched.get("funding_links") or []],
        "funding_query_ok": bool(fetched.get("funding_query_ok")),
        "excluded_wallets": [
            address for address in (
                curve_quote.get("curve_address")
                if isinstance(curve_quote, dict) else None,
                pumpswap_quote.get("pool_address")
                if isinstance(pumpswap_quote, dict) else None,
            ) if address
        ],
        "graph_edges": [{
            "a": row.get("from_entity_id"),
            "b": row.get("to_entity_id"),
            "relation": row.get("relation"),
            "provider_confirmed": (_whole(row.get("provider_count")) or 0) >= 2,
        } for row in fetched.get("graph_edges") or []],
        "graph_edges_truncated": bool(fetched.get("graph_edges_truncated")),
        "launch_aggregates": (
            fetched.get("launch_aggregates")
            if isinstance(fetched.get("launch_aggregates"), dict) else None),
        "market_age_ms": market_age,
        "liquidity_now_quote": market.get("liquidity_quote"),
        "liquidity_then_quote": None if then is None else then.get("liquidity_quote"),
        "liquidity_then_age_ms": then_age,
        "liquidity_then_same_market": same_market,
        "price_now": market.get("price_native"),
        "price_then": None if then is None else then.get("price_native"),
        **_venue_sell_quote(quote, curve_quote, now_ms, pumpswap_quote,
                            preferred_venue=preferred_venue),
        "organic_buyers_30s": organic,
        "unique_buyers_5m": unique,
        "sell_depth_quotes": sell_depth_quotes,
        "sell_depth_ratio": sell_depth_ratio,
        "sell_depth_source": sell_depth_source,
    }


def _venue_sell_quote(route_quote, curve_quote, now_ms, pumpswap_quote=None,
                      preferred_venue=None) -> dict:
    """Checkpoint sell quote from the venue that proves executability.

    Batch 22: when the envelope already chose an execution venue,
    the trio comes from that same tuple. Before, Jupiter always
    won precedence here even when execution/depth were a fresh
    local tuple, so rugpull judged a 60 s Jupiter age while a 2 s
    curve tuple sat in the same envelope, and the daemon's
    poller-due age described a different venue than the claim.
    Without a preferred venue the legacy precedence applies:
    fresh Jupiter, then bonding curve, then PumpSwap. Anything
    stale or incomplete stays missing (fail-closed in
    ``_sell_quote``); a preferred venue that cannot prove its
    trio does not fall back to another venue's quote.
    """
    missing = {
        "sell_quote_out_raw": None,
        "sell_quote_impact_pct": None,
        "sell_quote_observed_at_ms": None,
    }
    if preferred_venue == "pumpswap":
        return _pumpswap_sell_quote(pumpswap_quote, now_ms, missing)
    if preferred_venue == "pump_bonding_curve":
        route_quote = None
    def _fallback():
        if preferred_venue is not None:
            return missing
        return _pumpswap_sell_quote(pumpswap_quote, now_ms, missing)
    if route_quote is not None:
        observed_ms = _ms(route_quote.get("observed_at"))
        sell_out = _whole(route_quote.get("sell_out_amount_raw"))
        impact = _finite(route_quote.get("sell_price_impact_pct"))
        if (isinstance(now_ms, int) and isinstance(observed_ms, int)
                and 0 <= now_ms - observed_ms <= QUOTE_FRESH_MS
                and sell_out is not None and sell_out > 0
                and impact is not None and 0.0 <= impact <= 5.0
                and route_quote.get("network_fees_complete") is True
                and route_quote.get("transfer_fee_complete") is True):
            return {
                "sell_quote_out_raw": route_quote.get("sell_out_amount_raw"),
                "sell_quote_impact_pct": route_quote.get("sell_price_impact_pct"),
                "sell_quote_observed_at_ms": observed_ms,
            }
    curve = _record(curve_quote) if curve_quote is not None else None
    if not curve:
        return _fallback()
    if (curve.get("provider_quorum") is not True
            or curve.get("fee_schedule_complete") is not True
            or curve.get("curve_complete") is not False
            or curve.get("quote_mint") is not None):
        return _fallback()
    net = curve.get("net_quote_payload")
    if isinstance(net, str):
        try:
            net = json.loads(net)
        except ValueError:
            return missing
    if not isinstance(net, dict) or net.get("venue") != "pump_bonding_curve":
        return _fallback()
    sell_net = _whole(net.get("sell_quote_net_lamports"))
    if sell_net is None or sell_net <= 0:
        return _fallback()
    curve_observed_ms = _ms(curve.get("observed_at"))
    if (not isinstance(now_ms, int)
            or not isinstance(curve_observed_ms, int)
            or not 0 <= now_ms - curve_observed_ms <= QUOTE_FRESH_MS):
        # Stale curve must not mask a fresh PumpSwap quote.
        return _fallback()
    return {
        "sell_quote_out_raw": sell_net,
        "sell_quote_impact_pct": curve.get("sell_impact_pct_gross"),
        "sell_quote_observed_at_ms": curve_observed_ms,
    }


def _pumpswap_sell_quote(pumpswap_quote, now_ms, missing) -> dict:
    """Checkpoint sell quote from the dual-RPC PumpSwap producer.

    Graduated (boost) mints Jupiter cannot route: the exact-size net
    sell quote from quorum pool reserves is the size-specific sell
    quote, judged by the same freshness bound in ``_sell_quote``.
    Incomplete/stale payloads stay missing (fail-closed).
    """
    record = _record(pumpswap_quote) if pumpswap_quote is not None else None
    if not record:
        return missing
    payload = record.get("quote_payload")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            return missing
    if not isinstance(payload, dict):
        return missing
    if (payload.get("execution_ready") is not False
            or payload.get("costs_complete") is not True
            or payload.get("cash_requirements_complete") is not True
            or _whole(payload.get("quote_input_raw")) != 30_000_000):
        return missing
    sell_net = _whole(payload.get("sell_quote_net_raw"))
    if sell_net is None or sell_net <= 0:
        return missing
    return {
        "sell_quote_out_raw": sell_net,
        "sell_quote_impact_pct": payload.get("sell_impact_pct_gross"),
        "sell_quote_observed_at_ms": _ms(record.get("observed_at")),
    }


def build_launch_slot_coverage(
    created_slot: int | None, slot_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Return explicit launch-adjacent slot coverage without treating absence as complete.

    Mint-scoped coverage takes precedence over global coverage for the same
    slot. Missing rows remain missing; provider observations are passed through
    as evidence and are not converted into a completeness claim.
    """
    if created_slot is None or created_slot <= 0:
        return {
            "status": "unavailable_no_created_slot",
            "created_slot": None,
            "expected_offsets": [0, 1, 2],
            "complete_count": None,
            "incomplete_count": None,
            "missing_count": None,
            "slots": [],
        }

    selected: dict[int, dict[str, Any]] = {}
    priority = {"unknown": 0, "global": 1, "mint": 2}
    for row in slot_rows:
        try:
            slot = int(row["slot"])
        except (KeyError, TypeError, ValueError):
            continue
        scope = row.get("coverage_scope")
        scope = scope if scope in priority else "unknown"
        current = selected.get(slot)
        current_scope = current.get("coverage_scope", "unknown") if current else None
        replace = current is None or priority[scope] > priority[current_scope]
        if current is not None and priority[scope] == priority[current_scope]:
            replace = bool(row.get("complete")) or (
                bool(row.get("gap_reason")) and not bool(current.get("gap_reason"))
            )
        if replace:
            selected[slot] = {**row, "coverage_scope": scope}

    slots = []
    for offset in (0, 1, 2):
        slot = created_slot + offset
        row = selected.get(slot)
        if row is None:
            slots.append({
                "offset": offset, "slot": slot, "status": "missing_row",
                "coverage_scope": None, "observed_by": [], "gap_reason": "no_coverage_row",
            })
            continue
        complete = row.get("complete") is True
        observed_by = row.get("observed_by") or []
        if not isinstance(observed_by, (list, tuple)):
            observed_by = []
        slots.append({
            "offset": offset,
            "slot": slot,
            "status": "complete" if complete else "incomplete",
            "coverage_scope": row["coverage_scope"],
            "observed_by": [str(provider) for provider in observed_by],
            "gap_reason": None if complete else (
                str(row.get("gap_reason")) if row.get("gap_reason") else "incomplete"
            ),
        })
    complete_count = sum(item["status"] == "complete" for item in slots)
    missing_count = sum(item["status"] == "missing_row" for item in slots)
    incomplete_count = 3 - complete_count - missing_count
    return {
        "status": "complete" if complete_count == 3 else "incomplete",
        "created_slot": created_slot,
        "expected_offsets": [0, 1, 2],
        "complete_count": complete_count,
        "incomplete_count": incomplete_count,
        "missing_count": missing_count,
        "slots": slots,
    }
