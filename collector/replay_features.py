"""Evidence-backed rolling features for historical market replay.

Counts use decoded Pump/PumpSwap instruction events. Quote flow is deliberately
not inferred from owner-level transaction balance deltas, which are not
instruction-level swap amounts. Missing evidence is represented as UNKNOWN,
never as a negative observation or a fabricated positive value.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Iterable

from collector.provider_pair import configured_provider_ids
from collector.tristate_verdict import from_optional_bool, verdict

# Gates the decoded-event stream cannot demonstrate. Each stays UNKNOWN
# until a real producer exists, and its reason names the missing piece
# (transaction-index / launch-slot provenance, account state or route
# data not present in the decoded-event query).
_UNDEMONSTRABLE_GATES = {
    "first_block_external_buyers":
        "requires_launch_slot_and_transaction_index_provenance_absent_from_decoded_event_stream",
    "sniper_wallets_first_3_blocks":
        "requires_launch_slot_block_index_provenance_absent_from_decoded_event_stream",
    "wash_trade_detection":
        "requires_versioned_wash_methodology_over_complete_swap_and_funding_history_absent_from_replay_features",
    "holder_distribution":
        "requires_holder_snapshot_from_account_state_absent_from_decoded_event_stream",
    "size_specific_sell_quote":
        "requires_size_specific_route_sell_quote_absent_from_decoded_event_stream",
    "executable_pool_depth":
        "requires_executable_depth_measurement_absent_from_decoded_event_stream",
    "all_in_round_trip_cost":
        "requires_onchain_cost_provenance_and_size_specific_quotes_absent_from_replay",
    "expected_net_edge":
        "requires_measured_edge_against_all_in_cost_absent_from_replay_events",
}


def _rust_evidence_diagnostics(feature: dict) -> dict[str, dict[str, str]]:
    """Three-state verdict per Rust entry gate, with explicit reasons.

    Diagnostic only: these verdicts describe what the replay evidence
    can and cannot demonstrate. They never authorize an entry; the
    companion ``rust_entry_eligible`` stays False for snapshot replay.
    """
    coverage = feature["provider_agreement_coverage_pct"]
    creator_sold = feature["creator_sold_60s"]
    buyers_30s = feature["unique_buyers_30s"] >= 8
    buyers_5m = feature["unique_buyers_5m"] >= 20
    diagnostics = {
        "provider_quorum": from_optional_bool(
            None if coverage is None else coverage >= 100.0,
            pass_reason="provider_agreement_coverage_100pct_observed",
            fail_reason="provider_agreement_coverage_below_100pct_observed",
            unknown_reason="provider_agreement_coverage_not_observable_no_events_in_window",
        ),
        "organic_buyers_30s": verdict(
            "PASS" if buyers_30s else "FAIL",
            "unique_buyers_30s_at_or_above_8_observed" if buyers_30s
            else "unique_buyers_30s_below_8_observed",
        ),
        "unique_buyers_5m": verdict(
            "PASS" if buyers_5m else "FAIL",
            "unique_buyers_5m_at_or_above_20_observed" if buyers_5m
            else "unique_buyers_5m_below_20_observed",
        ),
        "creator_not_selling": from_optional_bool(
            None if creator_sold is None else not creator_sold,
            pass_reason="no_creator_sale_observed_within_60s",
            fail_reason="creator_sale_observed_within_60s",
            unknown_reason="creator_identity_or_sales_not_observable_in_window",
        ),
    }
    for gate, reason in _UNDEMONSTRABLE_GATES.items():
        diagnostics[gate] = verdict("UNKNOWN", reason)
    return diagnostics


def _attach_rust_evidence(feature: dict) -> None:
    diagnostics = _rust_evidence_diagnostics(feature)
    feature["rust_gate_diagnostics"] = diagnostics
    feature["rust_gate_status"] = {
        gate: item["state"] for gate, item in diagnostics.items()
    }


def build_replay_features(events: Iterable[dict], as_of: datetime) -> dict[str, dict]:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    as_of = as_of.astimezone(timezone.utc)
    grouped: dict[str, list[dict]] = defaultdict(list)
    for event in events:
        mint = event.get("mint")
        observed_at = event.get("observed_at")
        if not isinstance(mint, str) or not mint or not isinstance(observed_at, datetime):
            continue
        if observed_at.tzinfo is None or observed_at.utcoffset() is None:
            continue
        observed_at = observed_at.astimezone(timezone.utc)
        if observed_at > as_of or observed_at < as_of - timedelta(minutes=5):
            continue
        relation = event.get("relation")
        if relation not in {"created", "bought", "sold"}:
            continue
        grouped[mint].append({**event, "observed_at": observed_at})

    result = {}
    for mint, rows in grouped.items():
        recent_30s = [row for row in rows if row["observed_at"] >= as_of - timedelta(seconds=30)]
        recent_5m = [row for row in rows if row["observed_at"] >= as_of - timedelta(minutes=5)]
        buyers_30s = {row["actor_wallet"] for row in recent_30s
                      if row["relation"] == "bought" and row.get("actor_wallet")}
        buyers_5m = {row["actor_wallet"] for row in recent_5m
                     if row["relation"] == "bought" and row.get("actor_wallet")}
        sellers_30s = {row["actor_wallet"] for row in recent_30s
                       if row["relation"] == "sold" and row.get("actor_wallet")}
        sellers_5m = {row["actor_wallet"] for row in recent_5m
                      if row["relation"] == "sold" and row.get("actor_wallet")}
        event_keys = {
            (row.get("signature"), row.get("event_index"), row.get("program_id"))
            for row in recent_5m
        }
        by_event: dict[tuple, set[str]] = defaultdict(set)
        provider_counts: dict[tuple, int] = {}
        for row in recent_5m:
            key = (row.get("signature"), row.get("event_index"), row.get("program_id"))
            provider = row.get("provider_id")
            if provider:
                by_event[key].add(provider)
            count = row.get("_provider_count")
            if isinstance(count, int) and not isinstance(count, bool):
                provider_counts[key] = max(provider_counts.get(key, 0), count)
        matched = sum(
            1 for event_key in event_keys
            if len(by_event[event_key]) >= 2 or provider_counts.get(event_key, 0) >= 2
        )
        total_events = len(event_keys)
        coverage = (matched * 100.0 / total_events) if total_events else None
        creators = {row.get("creator") for row in recent_5m if row.get("creator")}
        creator_sales = None
        if len(creators) == 1:
            creator = next(iter(creators))
            creator_sales = any(row["relation"] == "sold" and row.get("actor_wallet") == creator
                                and row["observed_at"] >= as_of - timedelta(seconds=60)
                                for row in recent_5m)
        feature = {
            "mint": mint,
            "as_of": as_of.isoformat(),
            "unique_buyers_30s": len(buyers_30s),
            "unique_buyers_5m": len(buyers_5m),
            "unique_sellers_30s": len(sellers_30s),
            "unique_sellers_5m": len(sellers_5m),
            "buy_events_30s": sum(1 for row in recent_30s if row["relation"] == "bought"),
            "sell_events_30s": sum(1 for row in recent_30s if row["relation"] == "sold"),
            "buy_events_5m": sum(1 for row in recent_5m if row["relation"] == "bought"),
            "sell_events_5m": sum(1 for row in recent_5m if row["relation"] == "sold"),
            "creator_sold_60s": creator_sales,
            "provider_agreement_coverage_pct": coverage,
            "provider_event_count_5m": total_events,
            "provider_matched_event_count_5m": matched,
            "quote_volume_usd": None,
            "quote_volume_status": "unavailable_instruction_level_attribution",
            "holder_distribution_available": False,
            "size_specific_sell_quote_available": False,
            "executable_pool_depth_available": False,
        }
        _attach_rust_evidence(feature)
        feature["rust_entry_eligible"] = False
        feature["rust_entry_eligibility_reason"] = (
            "snapshot_replay_lacks_first_block_wash_holder_execution_quote_and_net_edge_evidence"
        )
        result[mint] = feature
    return result


async def fetch_replay_features(conn, mints: list[str], as_of: datetime) -> dict[str, dict]:
    if not mints:
        return {}
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    provider_ids = configured_provider_ids()
    rows = await conn.fetch(
        """SELECT e.mint,e.signature,e.event_index,e.program_id,e.actor_wallet,e.relation,
                  e.provider_id,e.observed_at,tl.creator,
                  COALESCE(src.provider_count,0) AS provider_count
           FROM collector_decoded_events e
           LEFT JOIN token_launches tl ON tl.mint=e.mint
           LEFT JOIN LATERAL (
             SELECT COUNT(DISTINCT s.provider_id) AS provider_count
             FROM collector_decoded_event_sources s
             WHERE s.signature=e.signature AND s.event_index=e.event_index
               AND s.program_id=e.program_id AND s.slot=e.slot AND s.mint=e.mint
               AND s.actor_wallet=e.actor_wallet AND s.relation=e.relation
               AND s.instruction_name=e.instruction_name
               AND s.provider_id=ANY($3::text[])
           ) src ON TRUE
           WHERE e.mint=ANY($1::text[]) AND e.observed_at <= $2
             AND e.observed_at >= $2 - interval '5 minutes'
           ORDER BY e.observed_at ASC,e.slot ASC,e.event_index ASC""",
        mints, as_of.astimezone(timezone.utc), list(provider_ids),
    )
    expanded = []
    for row in rows:
        event = dict(row)
        event["_provider_count"] = int(event.pop("provider_count", 0))
        expanded.append(event)
    features = build_replay_features(expanded, as_of)
    for mint, feature in features.items():
        mint_rows = [row for row in expanded if row["mint"] == mint]
        matched = sum(1 for row in mint_rows if row["_provider_count"] >= 2)
        total = len(mint_rows)
        feature["provider_matched_event_count_5m"] = matched
        feature["provider_event_count_5m"] = total
        feature["provider_agreement_coverage_pct"] = matched * 100.0 / total if total else None
        creators = {row.get("creator") for row in mint_rows if row.get("creator")}
        if len(creators) == 1:
            creator = next(iter(creators))
            feature["creator_sold_60s"] = any(
                row["relation"] == "sold" and row.get("actor_wallet") == creator
                and row["observed_at"] >= as_of.astimezone(timezone.utc) - timedelta(seconds=60)
                for row in mint_rows
            )
        else:
            feature["creator_sold_60s"] = None
        _attach_rust_evidence(feature)
    return features


async def fetch_replay_event_history(conn, mints: list[str], start_at: datetime, end_at: datetime,
                                     max_events: int = 500_000) -> list[dict]:
    """Load bounded decoded on-chain evidence once for an entire chronological replay."""
    if not mints:
        return []
    if (start_at.tzinfo is None or start_at.utcoffset() is None
            or end_at.tzinfo is None or end_at.utcoffset() is None
            or end_at < start_at or max_events < 1):
        raise ValueError("invalid_replay_event_history_bounds")
    provider_ids = configured_provider_ids()
    rows = await conn.fetch(
        """SELECT e.mint,e.signature,e.event_index,e.program_id,e.actor_wallet,e.relation,
                  e.provider_id,e.observed_at,tl.creator,
                  COALESCE(src.provider_count,0) AS provider_count
           FROM collector_decoded_events e
           LEFT JOIN token_launches tl ON tl.mint=e.mint
           LEFT JOIN LATERAL (
             SELECT COUNT(DISTINCT s.provider_id) AS provider_count
             FROM collector_decoded_event_sources s
             WHERE s.signature=e.signature AND s.event_index=e.event_index
               AND s.program_id=e.program_id AND s.slot=e.slot AND s.mint=e.mint
               AND s.actor_wallet=e.actor_wallet AND s.relation=e.relation
               AND s.instruction_name=e.instruction_name
               AND s.provider_id=ANY($5::text[])
           ) src ON TRUE
           WHERE e.mint=ANY($1::text[]) AND e.observed_at >= $2 - interval '5 minutes'
             AND e.observed_at <= $3
           ORDER BY e.observed_at ASC,e.slot ASC,e.event_index ASC
           LIMIT $4""",
        mints, start_at.astimezone(timezone.utc), end_at.astimezone(timezone.utc),
        max_events + 1, list(provider_ids),
    )
    if len(rows) > max_events:
        raise ValueError("replay_onchain_event_history_limit_exceeded")
    events = []
    for row in rows:
        event = dict(row)
        event["_provider_count"] = int(event.pop("provider_count", 0))
        events.append(event)
    return events
