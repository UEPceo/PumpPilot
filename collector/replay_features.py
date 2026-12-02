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
        for row in recent_5m:
            key = (row.get("signature"), row.get("event_index"), row.get("program_id"))
            provider = row.get("provider_id")
            if provider:
                by_event[key].add(provider)
        matched = sum(1 for providers in by_event.values() if len(providers) >= 2)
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
             SELECT signature,event_index,program_id,COUNT(DISTINCT provider_id) AS provider_count
             FROM collector_decoded_event_sources
             GROUP BY signature,event_index,program_id
           ) src ON src.signature=e.signature AND src.event_index=e.event_index
                AND src.program_id=e.program_id
           WHERE e.mint=ANY($1::text[]) AND e.observed_at <= $2
             AND e.observed_at >= $2 - interval '5 minutes'
           ORDER BY e.observed_at ASC,e.slot ASC,e.event_index ASC""",
        mints, as_of.astimezone(timezone.utc),
    )
    expanded = []
    for row in rows:
        event = dict(row)
        provider_count = int(event.pop("provider_count", 0))
        # Expand only the provenance count needed by the pure aggregator. Provider
        # identity is retained; the query returns one canonical row per event.
        event["provider_id"] = event["provider_id"] if provider_count >= 1 else None
        event["_provider_count"] = provider_count
        expanded.append(event)
    # The canonical event table has one row per event. Use its independent-source
    # count directly to avoid pretending one canonical row equals one provider.
    normalized = []
    for event in expanded:
        normalized.append({**event, "provider_id": None})
    features = build_replay_features(normalized, as_of)
    by_mint = {row["mint"]: row for row in expanded}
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
