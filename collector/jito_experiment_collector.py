"""Opt-in research producer: dual-provider buy events to immutable Jito assignments."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os

from .jito_experiment_scheduler import persist_randomized_opportunity_batch

LOG = logging.getLogger("pumppilot.jito_experiment_collector")

SQL = """
SELECT e.signature,e.event_index,e.program_id,e.mint,e.actor_wallet,
       floor(extract(epoch FROM e.received_at)*1000)::bigint observed_at_ms,
       s.snapshot_id,s.pair_address,s.price_usd::text price_usd,
       s.liquidity_usd::text liquidity_usd,s.volume_m5_usd::text volume_m5_usd,
       s.buys_m5,s.sells_m5
FROM collector_decoded_events e JOIN paper_candidate_queue q ON q.mint=e.mint
JOIN LATERAL (SELECT snapshot_id,pair_address,price_usd,liquidity_usd,volume_m5_usd,buys_m5,sells_m5,observed_at
 FROM collector_market_snapshots WHERE token_mint=e.mint AND target_is_base=TRUE
 AND price_usd>0 AND liquidity_usd>0
 AND observed_at<=e.received_at
 AND observed_at>=e.received_at-interval '30 seconds'
 ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1) s ON TRUE
WHERE e.relation='bought' AND e.received_at>=now()-interval '30 seconds'
 AND e.received_at<=now()
 AND q.candidate_state IN ('awaiting_evidence','awaiting_engine_input')
 AND EXISTS (SELECT 1 FROM collector_event_balance_deltas d WHERE d.signature=e.signature
 AND d.event_index=e.event_index AND d.program_id=e.program_id AND d.mint=e.mint
 AND d.actor_wallet=e.actor_wallet AND d.relation='bought' AND d.direction_consistent=TRUE AND d.token_delta_raw>0)
 AND (SELECT count(DISTINCT src.provider_id) FROM collector_decoded_event_sources src
 WHERE src.signature=e.signature AND src.event_index=e.event_index AND src.program_id=e.program_id
 AND src.slot=e.slot AND src.mint=e.mint AND src.actor_wallet=e.actor_wallet AND src.relation=e.relation
 AND src.provider_id=ANY($2::text[]))>=2
 AND NOT EXISTS (SELECT 1 FROM jito_landing_experiment_assignments a
 WHERE a.opportunity_id=e.signature||':'||e.event_index::text||':'||e.program_id)
ORDER BY e.received_at DESC LIMIT $1
"""


def load_jito_experiment_scheduler_config():
    raw = os.getenv("COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED", "false").strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("jito_experiment_scheduler_enabled_invalid")
    enabled = raw in {"true", "1"}
    try:
        interval = float(os.getenv("COLLECTOR_JITO_EXPERIMENT_SCHEDULER_INTERVAL_SECONDS", "15"))
    except ValueError:
        raise RuntimeError("jito_experiment_scheduler_interval_invalid") from None
    if not 5 <= interval <= 300:
        raise RuntimeError("jito_experiment_scheduler_interval_out_of_range")
    region = os.getenv("JITO_EXPERIMENT_REGION", "").strip().lower()
    if enabled and (not region or len(region) > 32 or not region.replace("-", "").isalnum()):
        raise RuntimeError("jito_experiment_region_required_or_invalid")
    return enabled, interval, region or "disabled"


def _digest(row):
    context = {
        "snapshot_id": int(row["snapshot_id"]),
        "pair_address": str(row["pair_address"]),
        "price_usd": str(row["price_usd"]),
        "liquidity_usd": str(row["liquidity_usd"]),
        "volume_m5_usd": str(row["volume_m5_usd"]) if row["volume_m5_usd"] is not None else None,
        "buys_m5": row["buys_m5"],
        "sells_m5": row["sells_m5"],
    }
    return hashlib.sha256(json.dumps(
        context, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()


def build_observed_opportunities(rows, region):
    out = []
    for r in rows:
        ts = r["observed_at_ms"]
        idx = r["event_index"]
        if (not isinstance(ts, int) or isinstance(ts, bool) or ts <= 0
                or not isinstance(idx, int) or isinstance(idx, bool)):
            continue
        # Opportunity identity is signature:event_index:program_id; a row
        # without a real signature or program id has no identity and must
        # never be projected into a fabricated opportunity.
        signature = r["signature"]
        program_id = r["program_id"]
        if (not isinstance(signature, str) or not signature
                or not isinstance(program_id, str) or not program_id):
            continue
        out.append({
            "opportunity_id": f"{signature}:{idx}:{program_id}",
            "actor_wallet": r["actor_wallet"],
            "mint": r["mint"],
            "market_context_sha256": _digest(r),
            "region": region,
            "urgency": "normal",
            "regime": "unclassified",
            "observed_at_ms": ts,
        })
    return out


async def collect_jito_experiment_opportunities(pool, region, provider_ids):
    async with pool.acquire() as conn:
        rows = await conn.fetch(SQL, 200, provider_ids)
    candidates = build_observed_opportunities(rows, region)
    if len(candidates) < 2:
        return {
            "observed_candidates": len(candidates),
            "matched_pairs_persisted": 0,
            "unmatched_candidates": len(candidates),
            "dispatch_performed": False,
        }
    async with pool.acquire() as conn:
        result = await persist_randomized_opportunity_batch(conn, candidates)
    return {"observed_candidates": len(candidates), **result}


async def jito_experiment_scheduler_loop(pool, *, interval_seconds, region, provider_ids):
    LOG.warning(
        "jito_experiment_scheduler_started research_only=true region=%s dispatch_enabled=false",
        region,
    )
    while True:
        started = asyncio.get_running_loop().time()
        try:
            result = await collect_jito_experiment_opportunities(pool, region, provider_ids)
            LOG.info(
                "jito_experiment_assignment_cycle region=%s observed=%s matched=%s "
                "unmatched=%s dispatch_performed=false",
                region,
                result.get("observed_candidates", 0),
                result.get("matched_pairs_persisted", 0),
                result.get("unmatched_candidates", 0),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "jito_experiment_assignment_cycle_failed error_type=%s",
                type(exc).__name__,
            )
        await asyncio.sleep(max(1.0, interval_seconds - (asyncio.get_running_loop().time() - started)))
