"""Evidence-backed rolling features for historical paper replay.

Counts use decoded Pump/PumpSwap instruction events. Quote flow is deliberately
not inferred from owner-level transaction balance deltas, which are not
instruction-level swap amounts.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Iterable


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
        # A canonical event is considered independently corroborated only when
        # at least two distinct providers supplied its exact event identity.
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
        result[mint] = {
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
    return result


async def fetch_replay_features(conn, mints: list[str], as_of: datetime) -> dict[str, dict]:
    if not mints:
        return {}
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must be timezone-aware")
    rows = await conn.fetch(
        """SELECT e.mint,e.signature,e.event_index,e.program_id,e.actor_wallet,e.relation,
                  e.provider_id,e.observed_at,tl.creator,
                  COALESCE(src.provider_count,0) AS provider_count
           FROM collector_decoded_events e
           LEFT JOIN token_launches tl ON tl.mint=e.mint
           LEFT JOIN (
             SELECT signature,event_index,program_id,mint,actor_wallet,relation,instruction_name,
                    COUNT(DISTINCT provider_id) AS provider_count
             FROM collector_decoded_event_sources
             GROUP BY signature,event_index,program_id,mint,actor_wallet,relation,instruction_name
           ) src ON src.signature=e.signature AND src.event_index=e.event_index
                AND src.program_id=e.program_id AND src.mint=e.mint
                AND src.actor_wallet=e.actor_wallet AND src.relation=e.relation
                AND src.instruction_name=e.instruction_name
           WHERE e.mint=ANY($1::text[]) AND e.observed_at <= $2
             AND e.observed_at >= $2 - interval '5 minutes'
           ORDER BY e.observed_at ASC,e.slot ASC,e.event_index ASC""",
        mints, as_of.astimezone(timezone.utc),
    )
    expanded = []
    for row in rows:
        event = dict(row)
        event["_provider_count"] = int(event.pop("provider_count", 0))
        expanded.append(event)
    # The canonical event table has one row per event. Its independent-source
    # count is authoritative; one canonical provider_id alone is not quorum.
    features = build_replay_features(expanded, as_of)
    # Recompute matched coverage using the exact provider_count returned by SQL.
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
    rows = await conn.fetch(
        """SELECT e.mint,e.signature,e.event_index,e.program_id,e.actor_wallet,e.relation,
                  e.provider_id,e.observed_at,tl.creator,
                  COALESCE(src.provider_count,0) AS provider_count
           FROM collector_decoded_events e
           LEFT JOIN token_launches tl ON tl.mint=e.mint
           LEFT JOIN (
             SELECT signature,event_index,program_id,mint,actor_wallet,relation,instruction_name,
                    COUNT(DISTINCT provider_id) AS provider_count
             FROM collector_decoded_event_sources
             GROUP BY signature,event_index,program_id,mint,actor_wallet,relation,instruction_name
           ) src ON src.signature=e.signature AND src.event_index=e.event_index
                AND src.program_id=e.program_id AND src.mint=e.mint
                AND src.actor_wallet=e.actor_wallet AND src.relation=e.relation
                AND src.instruction_name=e.instruction_name
           WHERE e.mint=ANY($1::text[]) AND e.observed_at >= $2 - interval '5 minutes'
             AND e.observed_at <= $3
           ORDER BY e.observed_at ASC,e.slot ASC,e.event_index ASC
           LIMIT $4""",
        mints, start_at.astimezone(timezone.utc), end_at.astimezone(timezone.utc), max_events + 1,
    )
    if len(rows) > max_events:
        raise ValueError("replay_onchain_event_history_limit_exceeded")
    events = []
    for row in rows:
        event = dict(row)
        event["_provider_count"] = int(event.pop("provider_count", 0))
        events.append(event)
    return events
