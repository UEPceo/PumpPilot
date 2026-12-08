"""Scheduled, evidence-preserving launch checkpoints.

This collector records what was actually observed at the 1m/5m/15m launch
milestones. Missing fields remain NULL and these records are deliberately
never promoted to complete: holder-risk percentages and a fresh, size-specific
executable sell quote require independent evidence not supplied by this module.
"""
from __future__ import annotations

import asyncio
import logging
import os

LOG = logging.getLogger("pumppilot.launch_checkpoints")

POLL_SECONDS = max(5, int(os.getenv("LAUNCH_CHECKPOINT_POLL_SECONDS", "15")))
BATCH_LIMIT = max(1, min(500, int(os.getenv("LAUNCH_CHECKPOINT_BATCH_SIZE", "100"))))

# The offsets are stable identifiers in launch_checkpoints' (mint, checkpoint_name) key.
CHECKPOINT_OFFSETS = (("1m", 60), ("5m", 300), ("15m", 900))

CAPTURE_DUE_CHECKPOINTS_SQL = """
WITH offsets(checkpoint_name, delay_seconds) AS (
    VALUES ('1m', 60), ('5m', 300), ('15m', 900)
),
due AS MATERIALIZED (
    SELECT l.mint, l.creator, l.created_at,
           l.created_at + make_interval(secs => o.delay_seconds) AS scheduled_at,
           o.checkpoint_name,
           now() AS captured_at
    FROM token_launches l
    CROSS JOIN offsets o
    WHERE l.completeness = 'complete'
      AND l.created_at IS NOT NULL
      AND l.created_at + make_interval(secs => o.delay_seconds) <= now()
      AND NOT EXISTS (
          SELECT 1 FROM launch_checkpoints k
          WHERE k.mint = l.mint AND k.checkpoint_name = o.checkpoint_name
      )
    ORDER BY l.created_at, o.delay_seconds
    LIMIT $1
),
event_evidence AS (
    SELECT d.mint,
           COUNT(DISTINCT e.actor_wallet) FILTER (WHERE e.relation = 'bought')::integer AS buyers,
           COUNT(DISTINCT e.actor_wallet) FILTER (WHERE e.relation = 'sold')::integer AS sellers,
           MAX(e.slot) AS latest_slot,
           COUNT(DISTINCT e.id)::integer AS decoded_event_count
    FROM due d
    LEFT JOIN collector_decoded_events e
      ON e.mint = d.mint
     AND COALESCE(e.observed_at, e.received_at) >= d.created_at
     AND COALESCE(e.observed_at, e.received_at) <= d.captured_at
    GROUP BY d.mint
),
market_evidence AS (
    SELECT DISTINCT ON (d.mint, d.checkpoint_name)
           d.mint, d.checkpoint_name, m.snapshot_id, m.observed_at,
           m.liquidity_usd
    FROM due d
    LEFT JOIN collector_market_snapshots m
      ON m.token_mint = d.mint
     AND m.target_is_base = TRUE
     AND m.observed_at <= d.captured_at
    ORDER BY d.mint, d.checkpoint_name, m.observed_at DESC NULLS LAST,
             m.snapshot_id DESC NULLS LAST
)
INSERT INTO launch_checkpoints (
    mint, checkpoint_name, scheduled_at, captured_at, drift_ms, slot,
    liquidity_quote, market_cap_quote, unique_buyers, unique_sellers,
    creator_sold_supply_pct, related_wallet_sold_supply_pct,
    top1_holder_pct, top5_holder_pct, top10_holder_pct,
    sell_quote_available, sell_quote_age_ms, sell_price_impact_pct,
    sell_depth_to_position_ratio, feed_coverage, completeness
)
SELECT d.mint, d.checkpoint_name, d.scheduled_at, d.captured_at,
       GREATEST(0, (EXTRACT(EPOCH FROM (d.captured_at-d.scheduled_at))*1000)::bigint),
       e.latest_slot,
       NULL, NULL, e.buyers, e.sellers,
       NULL, NULL, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL,
       jsonb_build_object(
           'capture_source', 'collector_launch_checkpoint_scheduler',
           'scheduled_observation', TRUE,
           'market_snapshot_present', (m.snapshot_id IS NOT NULL),
           'market_snapshot_age_ms', CASE WHEN m.observed_at IS NULL THEN NULL
             ELSE GREATEST(0, (EXTRACT(EPOCH FROM (d.captured_at-m.observed_at))*1000)::bigint) END,
           'market_liquidity_usd_observed', m.liquidity_usd,
           'decoded_event_count', COALESCE(e.decoded_event_count, 0),
           'holder_distribution_available', FALSE,
           'creator_distribution_available', FALSE,
           'size_specific_exit_quote_available', FALSE,
           'missing_fields', jsonb_build_array(
             'liquidity_quote_and_market_cap_quote',
             'creator_and_related_wallet_distribution',
             'top_holder_distribution',
             'size_specific_executable_sell_quote'
           )
       ),
       CASE WHEN d.captured_at-d.scheduled_at > interval '30 seconds'
            THEN 'censored' ELSE 'partial' END
FROM due d
LEFT JOIN event_evidence e ON e.mint = d.mint
LEFT JOIN market_evidence m
  ON m.mint = d.mint AND m.checkpoint_name = d.checkpoint_name
ON CONFLICT (mint, checkpoint_name) DO NOTHING
"""

async def capture_due_checkpoints(pool) -> int:
    async with pool.acquire() as conn:
        result = await conn.execute(CAPTURE_DUE_CHECKPOINTS_SQL, BATCH_LIMIT)
    try:
        return int(result.rsplit(" ", 1)[-1])
    except (AttributeError, ValueError):
        return 0


async def run_with_pool(pool) -> None:
    """Persist scheduled observations; never synthesize missing risk or exit evidence."""
    while True:
        try:
            inserted = await capture_due_checkpoints(pool)
            if inserted:
                LOG.info("launch checkpoints captured=%d (partial/censored pending independent evidence)", inserted)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("launch checkpoint capture failed error_type=%s", type(exc).__name__)
        await asyncio.sleep(POLL_SECONDS)
