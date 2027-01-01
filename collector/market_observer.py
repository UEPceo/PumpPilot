"""Poll public DEX Screener market context for tokens seen by the Solana collector.

Snapshots are indicative market observations only. They are not OHLCV candles,
on-chain reserves, a size-specific sell quote, or execution-ready liquidity.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
import asyncpg

from .shadow_outcomes import label_matured_observations, label_matured_ohlcv_observations
from .opportunity_age import sample_opportunity_age
from .gecko_ohlcv import start_ohlcv_task
from .candidate_discovery import activity_buys_m5_sql
from . import fast_lane
from . import hourly_profile

LOG = logging.getLogger("pumppilot.market_observer")
BASE_URL = "https://api.dexscreener.com"
BATCH_SIZE = 30
POLL_INTERVAL_SECONDS = max(2, int(os.getenv("MARKET_POLL_INTERVAL_SECONDS", "2")))
# Short pause after a failed claim so a sick pool is not hammered in a hot loop.
CLAIM_RETRY_DELAY_SECONDS = 5
TOKEN_REFRESH_SECONDS = max(15, int(os.getenv("MARKET_TOKEN_REFRESH_SECONDS", "30")))
# Hourly intensity profile bounds for the rotation (lane 3) due
# age: peak CET hours refresh generic tokens sooner, trough hours
# later, inside [20, 60] s. The hot lane (HOT_DUE_SECONDS), the
# near-gate lane and the watchlist lane (both ride the 15 s lane
# refresh) are evidence critical and never scaled.
ROTATION_REFRESH_PROFILE_MIN_SECONDS = 20
ROTATION_REFRESH_PROFILE_MAX_SECONDS = 60
_LAST_ROTATION_REFRESH_SECONDS: int | None = None


def rotation_refresh_seconds(*, now=None) -> int:
    """Rotation-lane snapshot due age under the hourly profile.

    Only the generic rotation lane's due age moves (claim SQL $1);
    one DexScreener batch request per poll period either way, so
    the provider rate is unchanged -- what changes is how fresh a
    rotation mint must be before it is re-polled, i.e. where the
    existing budget lands by hour.
    """
    return int(round(hourly_profile.scaled_due_seconds(
        TOKEN_REFRESH_SECONDS,
        minimum=ROTATION_REFRESH_PROFILE_MIN_SECONDS,
        maximum=ROTATION_REFRESH_PROFILE_MAX_SECONDS,
        now=now)))
SHADOW_LABEL_INTERVAL_SECONDS = max(15, int(os.getenv("SHADOW_LABEL_INTERVAL_SECONDS", "30")))
# Hot-tier due window: the strategy rejects source_lag_ms > 2000, so
# the hot lane is period-bound at POLL_INTERVAL_SECONDS (2 s): the
# loop sleeps only the remainder of the period after claim+fetch+
# persist instead of a full interval on top of the work, which made
# the real cadence 2 s + work and only a fraction of envelopes saw
# lag <= 2000 ms. One DexScreener batch request per period either
# way; the free-tier rate is unchanged in kind (<=30 batches/min).
HOT_DUE_SECONDS = 2
# Jitter allowance on the hot due check only: observed_at is stamped
# at fetch start (see run_with_pool), a few ms after the period
# starts, so a strict 2 s due check at the next period boundary
# would skip the hot mint for a whole extra period. The allowance
# never raises the request rate -- the period-bound loop is the
# binding cadence -- it only stops a boundary miss.
HOT_DUE_JITTER_MS = 250
# DexScreener 429 backoff (2026-12-23): the hot lane polls every 2 s,
# so a 429 used to be retried at the next period boundary forever --
# hammering a provider that just said slow down, on a free tier.
# Consecutive 429s now back off exponentially (60 s base, 900 s cap,
# same shape as the Gecko/RPC gates) with Retry-After as a floor,
# never a reduction; a successful batch resets the streak. The 2 s
# cadence and batch size are unchanged when not rate-limited.
DEXSCREENER_429_BASE_BACKOFF_SECONDS = 60.0
DEXSCREENER_429_MAX_BACKOFF_SECONDS = 900.0


class DexScreenerRateLimited(RuntimeError):
    """HTTP 429 from DexScreener, carrying the parsed Retry-After."""

    def __init__(self, retry_after_seconds: float | None = None):
        super().__init__("dexscreener_transient_http_429")
        self.retry_after_seconds = retry_after_seconds


def dexscreener_retry_after_seconds(
    value: str | None, *, now: datetime | None = None,
) -> float | None:
    """Parse Retry-After (seconds or HTTP-date), bounded to the cap."""
    if not value:
        return None
    try:
        return min(DEXSCREENER_429_MAX_BACKOFF_SECONDS,
                   max(1.0, float(value.strip())))
    except (TypeError, ValueError):
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            reference = now or datetime.now(timezone.utc)
            return min(DEXSCREENER_429_MAX_BACKOFF_SECONDS,
                       max(1.0, (retry_at - reference).total_seconds()))
        except (TypeError, ValueError, OverflowError):
            return None


def dexscreener_429_backoff_seconds(
    consecutive_429s: int, retry_after_seconds: float | None = None,
) -> float:
    """Exponential 429 cooldown; Retry-After is a floor, never less."""
    streak = max(1, int(consecutive_429s))
    delay = min(
        DEXSCREENER_429_MAX_BACKOFF_SECONDS,
        DEXSCREENER_429_BASE_BACKOFF_SECONDS * (2 ** (streak - 1)),
    )
    if retry_after_seconds is not None:
        delay = max(delay, min(
            DEXSCREENER_429_MAX_BACKOFF_SECONDS, retry_after_seconds))
    return delay


def period_sleep_seconds(started_monotonic: float, period_seconds: float,
                         *, now_monotonic: float | None = None) -> float:
    """Remainder of a period-bound loop iteration; never negative."""
    now = time.monotonic() if now_monotonic is None else now_monotonic
    return max(0.0, period_seconds - (now - started_monotonic))



def decimal_or_none(value: Any, *, positive: bool = False) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not number.is_finite() or (positive and number <= 0) or (not positive and number < 0):
        return None
    return number


def int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None


def parse_pair(pair: dict, requested_mints: set[str], observed_at: datetime) -> list[tuple]:
    if not isinstance(pair, dict) or pair.get("chainId") != "solana":
        return []
    base = pair.get("baseToken") or {}
    quote = pair.get("quoteToken") or {}
    base_address = base.get("address") if isinstance(base, dict) else None
    quote_address = quote.get("address") if isinstance(quote, dict) else None
    pair_address = pair.get("pairAddress")
    if not isinstance(pair_address, str) or not pair_address:
        return []
    targets = []
    if base_address in requested_mints:
        targets.append((base_address, True))
    if quote_address in requested_mints and quote_address != base_address:
        targets.append((quote_address, False))
    liquidity = pair.get("liquidity") or {}
    volume = pair.get("volume") or {}
    txns = pair.get("txns") or {}
    created = pair.get("pairCreatedAt")
    pair_created_at = None
    if isinstance(created, (int, float)) and not isinstance(created, bool) and created > 0:
        try:
            pair_created_at = datetime.fromtimestamp(created / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            pair_created_at = None
    rows = []
    for mint, target_is_base in targets:
        # DexScreener's priceUsd/priceNative describe the base token only.
        # Do not invert or misattribute these prices when target is quote token.
        rows.append((
            mint, pair_address, str(pair.get("dexId") or "")[:80] or None,
            base_address, quote_address, target_is_base,
            decimal_or_none(pair.get("priceUsd"), positive=True) if target_is_base else None,
            decimal_or_none(pair.get("priceNative"), positive=True) if target_is_base else None,
            decimal_or_none(liquidity.get("usd")), decimal_or_none(liquidity.get("base")),
            decimal_or_none(liquidity.get("quote")),
            decimal_or_none(volume.get("m5")), decimal_or_none(volume.get("h1")),
            decimal_or_none(volume.get("h6")), decimal_or_none(volume.get("h24")),
            int_or_none((txns.get("m5") or {}).get("buys")),
            int_or_none((txns.get("m5") or {}).get("sells")),
            int_or_none((txns.get("h1") or {}).get("buys")),
            int_or_none((txns.get("h1") or {}).get("sells")),
            int_or_none((txns.get("h6") or {}).get("buys")),
            int_or_none((txns.get("h6") or {}).get("sells")),
            int_or_none((txns.get("h24") or {}).get("buys")),
            int_or_none((txns.get("h24") or {}).get("sells")),
            pair_created_at, observed_at, json.dumps(pair, separators=(",", ":"), sort_keys=True),
        ))
    return rows


async def fetch_pairs(session: aiohttp.ClientSession, mints: list[str]) -> list[dict]:
    if not 1 <= len(mints) <= BATCH_SIZE:
        raise ValueError("market batch must contain 1..30 mints")
    url = f"{BASE_URL}/tokens/v1/solana/{','.join(mints)}"
    async with session.get(url, headers={"Accept": "application/json"}) as response:
        if response.status == 429:
            raise DexScreenerRateLimited(dexscreener_retry_after_seconds(
                response.headers.get("Retry-After")))
        if response.status >= 500:
            raise RuntimeError(f"dexscreener_transient_http_{response.status}")
        response.raise_for_status()
        body = await response.json(content_type=None)
    if not isinstance(body, list):
        raise RuntimeError("dexscreener_invalid_response_shape")
    return [item for item in body if isinstance(item, dict)]


# Fairness within a priority (2026-12-18): score-first ordering
# re-polled the same top-scored awaiting mints every refresh
# window while lower-scored ones never entered the 30-mint
# batch, so their buys_m5 activity froze and the router judged
# them on stale snapshots. Oldest-polled-first inside each
# priority rotates the whole tier; hot (priority 0, due every
# 2 s) is unaffected. Batch size and due windows unchanged.
# Batch 32 lane split: production 2026-12-25 had 3,947 awaiting
# mints rotating oldest-first through ~28 non-hot slots per 2 s
# batch, a ~282 s rotation, so 18/20 daemon candidates were
# stale_component-token_snapshot (>120 s) every cycle and the
# near-gate mints the router/quote producers prepare had frozen
# buys_m5. The same 30-mint batch now reserves a bounded lane
# (<=12) for near-gate awaiting mints (fresh unique>=12, the
# router's near-miss demand floor) ahead of the rotation lane,
# which keeps every remaining slot oldest-first. Same request
# rate, batch size and due windows; allocation only.
NEAR_GATE_SNAPSHOT_LANE_MAX = 12
# Batch 43: near-gate lane refresh. The generic 30 s refresh made
# the token_control liquidity-60s evidence a phase lottery: the
# producer lookback needs a snapshot aged 45-90 s on the same pair,
# and at a 30 s cadence one missed poll (DexScreener 429 backoff,
# claim contention) empties that window exactly while a mint is
# near the gate (measured 2026-12-26: liquidity_60s/drawdown
# missing in near-gate envelopes with fresh current snapshots).
# At 15 s the snapshot ages at envelope time are 0/15/30/45/60/75/
# 90 s, so the window stays populated even with one missed poll.
# Lane-1 mints ride the same 30-mint DexScreener batches the loop
# already fires every 2 s; request rate and batch size unchanged,
# allocation and per-mint due only.
NEAR_GATE_SNAPSHOT_REFRESH_SECONDS = 15
# Batch 53: hot-lease arm of the near-gate snapshot lane. The
# router's hot lease is 8 minutes (candidate_discovery
# HOT_LEASE_MINUTES); the snapshot lane accepts stamps up to
# 10 minutes old to absorb renewal jitter. Measured hot
# concurrency is ~10 leases per 10 minutes (2026-12-27), inside
# the lane cap of 12, so a hot mint with pairs rides the 15 s
# lane instead of the rotation lane, whose measured median
# snapshot gap was ~238 s against the 120 s freshness budget
# (~54 % of gaps stale by construction). Same 30-mint batch,
# same request rate, no new calls; allocation only.
HOT_SNAPSHOT_LANE_LEASE_MINUTES = 10
# Graduated watchlist lane (2026-12-28): the anticipation layer
# for the M3 shadow queue. M3's evaluations read the mint's
# latest snapshot against a 75 s freshness gate, but graduated
# mints outside the curve funnel only reached the observer via
# the rotation lane, where thousands of mints share the leftover
# slots (measured on the live M3 table: snapshot age at shadow
# evaluation median 72 s, p90 256 s -- a phase lottery). Mints
# with an open watchlist episode (paper_graduated_watchlist,
# migration 164: sustained activity, capped at 48) ride their
# own bounded lane at the near-gate 15 s refresh, so their
# evidence is already fresh when a shadow cycle judges them.
# Same 30-mint DexScreener batch, same request rate, same due
# discipline; allocation only, exactly like lanes 0/1.
WATCHLIST_SNAPSHOT_LANE_MAX = 6
# Fast lane (2026-12-28, census proposal P-2 in operational form):
# general-queue candidates approaching judgeable -- near-complete
# evidence, rising activity, or dated pieces misaligned in time
# (collector/fast_lane.py) -- ride their own bounded lane at the
# near-gate 15 s refresh instead of the rotation lane, whose
# measured snapshot age at evaluation was p50 164 s / p90 3,880 s
# (hot/watchlist lanes: 7.1 s). Promotion is refresh-only: it never
# changes evaluation or authorization. Same 30-mint batch, same
# request rate; allocation only.
FAST_LANE_SNAPSHOT_LANE_MAX = 6
# Anti-starvation floor (integrity registry risk R4): the fast
# lane's cap shrinks so the rotation lane always keeps at least
# this many slots in a batch whenever that many rotation mints are
# due. Priority lanes must not starve the general queue they were
# carved from; when the fast lane has no candidates its slots flow
# back to rotation in the same claim, as with every other lane.
ROTATION_LANE_MIN_SLOTS = 6
# Fast-lane allowance for one claim: its own cap, further bounded
# so hot + near-gate + watchlist + the rotation floor fit the
# batch first. Interpolated into CLAIM_TOKENS_SQL twice (the
# fast_taken window sum and the final lane filter) so both uses
# share one definition.
_FAST_LANE_CAP_SQL = (
    f"LEAST({FAST_LANE_SNAPSHOT_LANE_MAX},GREATEST(0,"
    f"$2::int-hot_taken-near_taken-watch_taken"
    f"-LEAST({ROTATION_LANE_MIN_SLOTS},rotation_due)))"
)
_FAST_LANE_TIER_SQL = fast_lane.fast_lane_sql(
    "q", activity_buys_m5_sql("q"))
CLAIM_TOKENS_SQL = f"""WITH candidate_sources AS (
                     SELECT o.mint, max(to_timestamp(o.observed_at_ms/1000.0)) AS last_seen, 2 AS priority, 0 AS score,
                            FALSE AS near_gate, FALSE AS watchlist,
                            NULL::int AS fast_arm, NULL::int AS missing_n
                     FROM paper_strategy_observations o
                     WHERE o.observed_at_ms >= (EXTRACT(EPOCH FROM now()-interval '62 minutes')*1000)::BIGINT
                       AND EXISTS (
                         SELECT 1 FROM unnest(ARRAY[300,900,3600]::int[]) h(seconds)
                         WHERE o.observed_at_ms <= (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                               - (h.seconds+120)::BIGINT*1000
                           AND NOT EXISTS (
                             SELECT 1 FROM paper_strategy_shadow_outcomes x
                             WHERE x.account_id=o.account_id AND x.observation_id=o.observation_id
                               AND x.horizon_seconds=h.seconds
                           )
                       )
                     GROUP BY o.mint
                     UNION ALL
                     SELECT e.mint, max(COALESCE(e.observed_at,e.received_at)) AS last_seen, 3 AS priority, 0 AS score,
                            FALSE AS near_gate, FALSE AS watchlist,
                            NULL::int AS fast_arm, NULL::int AS missing_n
                     FROM collector_decoded_events e
                     WHERE e.relation IN ('created','bought','sold')
                       AND COALESCE(e.observed_at,e.received_at) >= now()-interval '62 minutes'
                       AND COALESCE(e.observed_at,e.received_at) <= now()
                     GROUP BY e.mint
                     UNION ALL
                     SELECT q.mint, max(q.last_seen_at) AS last_seen,
                            -- Hot tier first, same rule as OHLCV (#584): the
                            -- Rust adapter rejects token_snapshot older than
                            -- 120 s, but queue candidates used to rank behind
                            -- shadow observations and every decoded mint, so
                            -- ready candidates starved past the window
                            -- (2026-12-17 funnel: stale token_snapshot 6-7/20).
                            CASE WHEN q.candidate_state='awaiting_engine_input' THEN 0
                                 WHEN q.candidate_state='awaiting_evidence' THEN 1
                                 ELSE 4 END AS priority,
                            max(q.preselection_score) AS score,
                            bool_or(q.candidate_state='awaiting_evidence'
                                    AND ((COALESCE(q.unique_buyers_5m,0)>=12
                                          AND q.unique_buyers_as_of
                                              >= now()-interval '60 seconds')
                                         -- Batch 43: snapshot-proven
                                         -- activity arm, the same
                                         -- buys_m5>=120 bar the quote
                                         -- pollers' shared near-gate
                                         -- definition uses; the queue
                                         -- unique count is refreshed
                                         -- by a slow rotation and can
                                         -- be stale while a mint
                                         -- surges, leaving its market
                                         -- history full of holes.
                                         OR COALESCE({activity_buys_m5_sql('q')},0)>=120
                                         -- Batch 53: hot-lease arm. A
                                         -- live hot lease puts the mint
                                         -- in this lane even when its
                                         -- queue unique count is still
                                         -- 0 and no surge is proven yet:
                                         -- promotion to hot is the
                                         -- router's own signal that the
                                         -- mint is being prepared for
                                         -- evaluation, and on the
                                         -- rotation lane its snapshot
                                         -- was stale about half the
                                         -- time (see the constant).
                                         OR (q.hot_since_at IS NOT NULL
                                             AND q.hot_since_at
                                                 >= now()-interval '{HOT_SNAPSHOT_LANE_LEASE_MINUTES} minutes')))
                              AS near_gate, FALSE AS watchlist,
                            -- Fast lane (collector/fast_lane.py):
                            -- promotion tier of the closest
                            -- general-queue candidates, NULL when
                            -- not promoted. Refresh allocation
                            -- only; assess_candidate never reads it.
                            min({_FAST_LANE_TIER_SQL}) AS fast_arm,
                            min(jsonb_array_length(q.missing_evidence))
                              AS missing_n
                     FROM paper_candidate_queue q
                     WHERE q.candidate_state IN ('awaiting_evidence','awaiting_engine_input','blocked')
                       AND q.readiness_evidence->>'reason' IS DISTINCT FROM 'quote_asset_not_candidate'
                     GROUP BY q.mint, q.candidate_state
                     UNION ALL
                     -- Graduated watchlist (migration 164): an
                     -- open episode is the anticipation signal --
                     -- the mint earned continuous preparation, so
                     -- it enters the claim as its own lane below.
                     SELECT w.mint, w.joined_at AS last_seen, 3 AS priority, 0 AS score,
                            FALSE AS near_gate, TRUE AS watchlist,
                            NULL::int AS fast_arm, NULL::int AS missing_n
                     FROM paper_graduated_watchlist w
                     WHERE w.left_at IS NULL
                   ),
                   candidates AS (
                     SELECT mint,min(priority) AS priority,max(last_seen) AS last_seen,max(score) AS score,
                            bool_or(near_gate) AS near_gate, bool_or(watchlist) AS watchlist,
                            min(fast_arm) AS fast_arm,
                            min(missing_n) AS missing_n
                     FROM candidate_sources GROUP BY mint
                   ), due AS (
                     SELECT c.mint,c.priority,c.score,c.last_seen,
                            p.last_polled_at,
                            CASE WHEN c.priority=0 THEN 0
                                 WHEN c.near_gate THEN 1
                                 WHEN c.watchlist THEN 2
                                 WHEN c.fast_arm IS NOT NULL THEN 3
                                 ELSE 4 END AS lane,
                            -- In-lane service tier: only the
                            -- fast lane differentiates (proximity
                            -- first, then activity, then
                            -- dispersion); 0 elsewhere so the
                            -- pre-existing lanes keep their exact
                            -- ordering.
                            CASE WHEN c.fast_arm IS NOT NULL
                                 THEN c.fast_arm ELSE 0 END AS lane_tier,
                            c.missing_n
                     FROM candidates c
                     LEFT JOIN collector_market_poll_state p ON p.token_mint=c.mint
                     WHERE p.last_polled_at IS NULL
                      -- Hot tier due every 2 s: strategy rejects
                      -- source_lag_ms > 2000, so a 30 s refresh made only
                      -- ~7% of evaluations pass that gate by luck. DexScreener
                      -- batch is 30 mints per request, so the hot set costs
                      -- one request per poll interval. The 250 ms jitter
                      -- allowance (HOT_DUE_JITTER_MS) only absorbs the
                      -- fetch-start stamp offset at the period boundary;
                      -- the period-bound loop caps the actual rate.
                      OR p.last_polled_at < now() - (
                           CASE WHEN c.priority=0
                                THEN ($3::int * interval '1 millisecond')
                                WHEN c.near_gate OR c.watchlist
                                     OR c.fast_arm IS NOT NULL
                                THEN ($4::int * interval '1 second')
                                ELSE ($1::int * interval '1 second') END)
                   ), ranked AS (
                     SELECT due.*,
                            ROW_NUMBER() OVER (
                              PARTITION BY lane
                              ORDER BY priority ASC, lane_tier ASC,
                                       last_polled_at ASC NULLS FIRST,
                                       score DESC,last_seen DESC,mint ASC
                            ) AS lane_rank
                     FROM due
                   ), capped AS (
                     SELECT ranked.*,
                            SUM(CASE WHEN lane=0 THEN 1 ELSE 0 END)
                              OVER () AS hot_taken,
                            SUM(CASE WHEN lane=1
                                      AND lane_rank<={NEAR_GATE_SNAPSHOT_LANE_MAX}
                                     THEN 1 ELSE 0 END)
                              OVER () AS near_taken,
                            SUM(CASE WHEN lane=2
                                      AND lane_rank<={WATCHLIST_SNAPSHOT_LANE_MAX}
                                     THEN 1 ELSE 0 END)
                              OVER () AS watch_taken,
                            SUM(CASE WHEN lane=4 THEN 1 ELSE 0 END)
                              OVER () AS rotation_due
                     FROM ranked
                   ), capped2 AS (
                     SELECT capped.*,
                            SUM(CASE WHEN lane=3
                                      AND lane_rank<={_FAST_LANE_CAP_SQL}
                                     THEN 1 ELSE 0 END)
                              OVER () AS fast_taken
                     FROM capped
                   )
                   SELECT mint, lane FROM capped2
                   WHERE lane=0
                      OR (lane=1
                          AND lane_rank<={NEAR_GATE_SNAPSHOT_LANE_MAX})
                      OR (lane=2
                          AND lane_rank<={WATCHLIST_SNAPSHOT_LANE_MAX})
                      -- Fast lane: bounded cap that also yields
                      -- to the rotation floor (see
                      -- ROTATION_LANE_MIN_SLOTS).
                      OR (lane=3
                          AND lane_rank<={_FAST_LANE_CAP_SQL})
                      -- Rotation lane keeps every slot the hot,
                      -- near-gate, watchlist and fast lanes did
                      -- not use, oldest first.
                      OR (lane=4
                          AND lane_rank <= GREATEST(
                                0,$2::int-hot_taken-near_taken
                                  -watch_taken-fast_taken))
                   ORDER BY lane ASC,priority ASC,
                            last_polled_at ASC NULLS FIRST,
                            score DESC,last_seen DESC,mint ASC
                   LIMIT $2"""


async def claim_tokens(pool: asyncpg.Pool) -> list[str]:
    global _LAST_ROTATION_REFRESH_SECONDS
    refresh_seconds = rotation_refresh_seconds()
    if refresh_seconds != _LAST_ROTATION_REFRESH_SECONDS:
        LOG.info(
            "hourly_profile consumer=market_observer version=%s "
            "multiplier=%.2f rotation_refresh_seconds=%s",
            hourly_profile.PROFILE_VERSION,
            hourly_profile.current_multiplier(), refresh_seconds)
        _LAST_ROTATION_REFRESH_SECONDS = refresh_seconds
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984209)
            rows = await conn.fetch(
                CLAIM_TOKENS_SQL,
                refresh_seconds, BATCH_SIZE,
                HOT_DUE_SECONDS * 1000 - HOT_DUE_JITTER_MS,
                NEAR_GATE_SNAPSHOT_REFRESH_SECONDS,
            )
            mints = [row["mint"] for row in rows]
            if mints:
                lane_counts = {lane: 0 for lane in range(5)}
                for row in rows:
                    lane = row.get("lane")
                    if lane in lane_counts:
                        lane_counts[lane] += 1
                LOG.info(
                    "market claim lanes hot=%d near_gate=%d "
                    "watchlist=%d fast=%d rotation=%d",
                    lane_counts[0], lane_counts[1], lane_counts[2],
                    lane_counts[3], lane_counts[4])
            for mint in mints:
                await conn.execute(
                    """INSERT INTO collector_market_poll_state(token_mint,last_polled_at,last_status)
                       VALUES($1,now(),'pending') ON CONFLICT(token_mint) DO UPDATE SET
                         last_polled_at=now(),last_status='pending',last_error=NULL,updated_at=now()""", mint,
                )
            return mints


async def persist_batch(
    pool: asyncpg.Pool, mints: list[str], pairs: list[dict], observed_at: datetime,
) -> int:
    requested = set(mints)
    rows = [row for pair in pairs for row in parse_pair(pair, requested, observed_at)]
    async with pool.acquire() as conn:
        async with conn.transaction():
            if rows:
                await conn.executemany(
                    """INSERT INTO collector_market_snapshots
                       (token_mint,pair_address,dex_id,base_token_address,quote_token_address,
                        target_is_base,price_usd,price_native,liquidity_usd,liquidity_base,
                        liquidity_quote,volume_m5_usd,volume_h1_usd,volume_h6_usd,volume_h24_usd,
                        buys_m5,sells_m5,buys_h1,sells_h1,buys_h6,sells_h6,buys_h24,sells_h24,
                        pair_created_at,observed_at,raw_payload)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
                              $16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26::jsonb)
                       ON CONFLICT(token_mint,pair_address,observed_at) DO NOTHING""",
                    rows,
                )
            for mint in mints:
                count = sum(1 for row in rows if row[0] == mint)
                await conn.execute(
                    """INSERT INTO collector_market_poll_state
                       (token_mint,last_polled_at,last_status,last_error,pair_count,updated_at)
                       VALUES($1,$2,$3,NULL,$4,now())
                       ON CONFLICT(token_mint) DO UPDATE SET
                         last_polled_at=EXCLUDED.last_polled_at,last_status=EXCLUDED.last_status,
                         last_error=NULL,pair_count=EXCLUDED.pair_count,updated_at=now()""",
                    mint, observed_at, "ok" if count else "empty", count,
                )
    return len(rows)


async def mark_batch_error(pool: asyncpg.Pool, mints: list[str], error: str) -> None:
    async with pool.acquire() as conn:
        for mint in mints:
            await conn.execute(
                """INSERT INTO collector_market_poll_state
                   (token_mint,last_polled_at,last_status,last_error,updated_at)
                   VALUES($1,now(),'error',$2,now())
                   ON CONFLICT(token_mint) DO UPDATE SET
                     last_polled_at=now(),last_status='error',last_error=EXCLUDED.last_error,updated_at=now()""",
                mint, error[:160],
            )


async def persist_preselection_observations(pool: asyncpg.Pool, *, limit: int = 200) -> int:
    """Persist real candidate/market snapshots as explicitly non-executable WATCH observations."""
    if not 1 <= limit <= 1000:
        raise ValueError("preselection_observation_limit_out_of_range")
    async with pool.acquire() as conn:
        async with conn.transaction():
            # 214, not 211: 211 is the Gecko claim lock; sharing it made
            # this long transaction block OHLCV claims (2026-12-19).
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984214)
            account_id = await conn.fetchval(
                """SELECT account_id FROM paper_accounts
                   WHERE account_mode='research'
                   ORDER BY created_at,account_id LIMIT 1"""
            )
            if account_id is None:
                LOG.warning("strategy observation bootstrap skipped: no research account")
                return 0
            # Two-phase selection (2027-01-01): the single-statement
            # form (lateral join + dedup anti-join over the whole
            # awaiting stock) stopped finishing inside the pool's 15 s
            # command timeout once the snapshot/observation tables
            # grew to multi-GB size; persist_preselection_observations
            # died with TimeoutError on every cadence from 2026-12-31
            # 11:48 UTC and paper_decisions froze. Materialise the
            # top-(5*limit) candidates by score with their latest
            # snapshot first (indexed lookups only), then run the
            # dedup anti-join against just that bounded set. Measured
            # on production: ~0.2 s vs >25 s. Semantics preserved
            # unless more than 4/5 of the window is already persisted
            # for its current snapshot; then this pass returns fewer
            # rows and the next cadence continues.
            rows = await conn.fetch(
                """WITH ranked AS MATERIALIZED (
                     SELECT c.mint,c.candidate_state,c.preselection_score,
                            c.dual_provider_flow_events,c.unique_buyers_5m,
                            c.unique_sellers_5m,c.candles_1m_count,c.market_data_age_ms,
                            c.missing_evidence,c.readiness_evidence,
                            s.snapshot_id,s.pair_address,s.price_usd,s.liquidity_usd,
                            s.volume_m5_usd,s.buys_m5,s.sells_m5,s.observed_at
                     FROM paper_candidate_queue c
                     JOIN LATERAL (
                       SELECT snapshot_id,pair_address,price_usd,liquidity_usd,
                              volume_m5_usd,buys_m5,s.sells_m5,observed_at
                       FROM collector_market_snapshots
                       WHERE token_mint=c.mint AND target_is_base=TRUE
                         AND price_usd>0 AND liquidity_usd>0
                       ORDER BY observed_at DESC,snapshot_id DESC LIMIT 1
                     ) s ON TRUE
                     WHERE c.candidate_state IN ('awaiting_evidence','awaiting_engine_input','blocked')
                       AND c.readiness_evidence->>'reason' IS DISTINCT FROM 'quote_asset_not_candidate'
                     ORDER BY c.preselection_score DESC,s.observed_at DESC
                     LIMIT $3
                   )
                   SELECT r.mint,r.candidate_state,r.preselection_score,
                          r.dual_provider_flow_events,r.unique_buyers_5m,
                          r.unique_sellers_5m,r.candles_1m_count,r.market_data_age_ms,
                          r.missing_evidence,r.readiness_evidence,
                          r.snapshot_id,r.pair_address,r.price_usd,r.liquidity_usd,
                          r.volume_m5_usd,r.buys_m5,r.sells_m5,r.observed_at
                   FROM ranked r
                   WHERE NOT EXISTS (
                       SELECT 1 FROM paper_strategy_observations o
                       WHERE o.account_id=$1 AND o.mint=r.mint
                         -- Repeat the partial-index predicate of migration
                         -- 119 exactly: Postgres cannot prove
                         -- evidence ? 'bootstrap_snapshot_id' from the
                         -- ->> equality, so without it the index is unusable.
                         AND o.evidence ? 'bootstrap_snapshot_id'
                         AND o.evidence->>'bootstrap_snapshot_id'=r.snapshot_id::text
                     )
                   ORDER BY r.preselection_score DESC,r.observed_at DESC
                   LIMIT $2""",
                account_id, limit, limit * 5,
            )
            inserted = 0
            for row in rows:
                observed_at_ms = int(row["observed_at"].timestamp() * 1000)
                snapshot_id = int(row["snapshot_id"])
                observation_id = "bootstrap-" + hashlib.sha256(
                    f"{account_id}:{row['mint']}:{snapshot_id}".encode()
                ).hexdigest()[:48]
                missing = row["missing_evidence"]
                readiness = row["readiness_evidence"]
                if isinstance(missing, str):
                    missing = json.loads(missing)
                if isinstance(readiness, str):
                    readiness = json.loads(readiness)
                evidence = {
                    "source": "collector_preselection_bootstrap",
                    "bootstrap_snapshot_id": str(snapshot_id),
                    "bootstrap_only": True,
                    "engine_evaluated": False,
                    "strategy_input_ready": False,
                    "entry_authorized": False,
                    "candidate_state": row["candidate_state"],
                    "preselection_score": int(row["preselection_score"]),
                    "dual_provider_flow_events": int(row["dual_provider_flow_events"]),
                    "unique_buyers_5m": int(row["unique_buyers_5m"]),
                    "unique_sellers_5m": int(row["unique_sellers_5m"]),
                    "candles_1m_count": int(row["candles_1m_count"]),
                    "market_data_age_ms": row["market_data_age_ms"],
                    "readiness_evidence": readiness,
                    "missing_evidence": missing,
                    "market_snapshot": {
                        "snapshot_id": snapshot_id,
                        "pair_address": row["pair_address"],
                        "price_usd": str(row["price_usd"]),
                        "liquidity_usd": str(row["liquidity_usd"]),
                        "volume_m5_usd": str(row["volume_m5_usd"]) if row["volume_m5_usd"] is not None else None,
                        "buys_m5": row["buys_m5"],
                        "sells_m5": row["sells_m5"],
                        "observed_at": row["observed_at"].isoformat(),
                    },
                }
                reasons = ["collector_preselection_only", "rust_strategy_evaluation_pending"]
                await conn.execute(
                    """INSERT INTO paper_strategy_observations
                       (observation_id,account_id,mint,action,score,research_mode,
                        stages_passed,stages_total,reasons,evidence,engine_version,observed_at_ms)
                       VALUES($1,$2,$3,'Watch',$4,FALSE,0,7,$5::jsonb,$6::jsonb,
                              'collector-bootstrap-v1',$7)
                       ON CONFLICT(account_id,observation_id) DO NOTHING""",
                    observation_id, account_id, row["mint"], int(row["preselection_score"]),
                    json.dumps(reasons), json.dumps(evidence), observed_at_ms,
                )
                await conn.execute(
                    """INSERT INTO paper_decisions
                       (decision_id,account_id,mint,action,score,research_mode,
                        stages_passed,stages_total,reasons,evidence,engine_version,observed_at)
                       VALUES(md5($1)::uuid,$2,$3,'Watch',$4,FALSE,0,7,$5::jsonb,$6::jsonb,
                              'collector-bootstrap-v1',to_timestamp($7/1000.0))
                       ON CONFLICT(decision_id) DO NOTHING""",
                    observation_id, account_id, row["mint"], int(row["preselection_score"]),
                    json.dumps(reasons), json.dumps(evidence), observed_at_ms,
                )
                inserted += 1
            return inserted


async def ensure_learning_calibration_session(pool: asyncpg.Pool) -> None:
    """Start the temporary learning/calibration window when collector starts."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO runtime_learning_calibration(id,started_at)
               VALUES(1,now()) ON CONFLICT(id) DO NOTHING"""
        )


async def _preselection_loop(pool: asyncpg.Pool) -> None:
    """Preselection bootstrap on its own cadence (2026-12-19).

    It used to run inline after each snapshot batch, so a slow dedup
    query stalled the 2 s hot snapshot poll. Advisory lock inside
    persist_preselection_observations keeps it single-writer;
    failures back off instead of hammering a sick pool.
    """
    delay = max(30, SHADOW_LABEL_INTERVAL_SECONDS)
    while True:
        try:
            observed = await persist_preselection_observations(pool)
            if observed:
                LOG.info("strategy preselection observations persisted=%d", observed)
            delay = max(30, SHADOW_LABEL_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("strategy preselection observer failed type=%s", type(exc).__name__)
            delay = min(300, delay * 2)
        await asyncio.sleep(delay)


OPPORTUNITY_AGE_INTERVAL_SECONDS = max(
    60, int(os.getenv("COLLECTOR_OPPORTUNITY_AGE_INTERVAL_SECONDS", "300")))


async def _opportunity_age_loop(pool: asyncpg.Pool) -> None:
    """Continuous opportunity-age sampling on its own cadence.

    The sampler (collector/opportunity_age.py, latency block
    2026-12-29) was written as a standalone --loop process and was
    never wired into a supervised service: it died on 2026-12-29
    12:34 UTC and the simultaneous-executability series silently
    stopped for days while the spot blockage diagnosis depended on
    it. Running it here, beside the other decoupled loops with the
    same backoff discipline, keeps the measurement alive for as
    long as the observer runs. Measurement only: the snapshot
    table never authorizes anything (shadow_authorizes is pinned
    FALSE by CHECK).
    """
    delay = OPPORTUNITY_AGE_INTERVAL_SECONDS
    while True:
        try:
            summary = await sample_opportunity_age(pool)
            LOG.info(
                "opportunity age sampled candidates=%d with_evidence=%d "
                "simultaneous=%d stale_fraction=%.3f",
                summary.candidates_total, summary.candidates_with_evidence,
                summary.simultaneous_executable_count,
                summary.stale_fraction_snapshot or 0.0,
            )
            delay = OPPORTUNITY_AGE_INTERVAL_SECONDS
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("opportunity age sampler failed type=%s", type(exc).__name__)
            delay = min(1800, delay * 2)
        await asyncio.sleep(delay)


async def _shadow_label_loop(pool: asyncpg.Pool) -> None:
    """Shadow labeling on its own cadence, parallel to snapshots.

    Same decoupling as preselection: labeling matured observations
    must never delay hot token_snapshot refresh. Both labelers stay
    sequential inside this loop (shared tables); failures back off.
    """
    delay = SHADOW_LABEL_INTERVAL_SECONDS
    while True:
        failed = False
        try:
            labelled = await label_matured_observations(pool)
            if labelled:
                LOG.info("strategy shadow outcomes labelled dexscreener=%d", labelled)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed = True
            LOG.warning("strategy dexscreener shadow labeler failed type=%s", type(exc).__name__)
        try:
            ohlcv_labelled = await label_matured_ohlcv_observations(pool)
            if ohlcv_labelled:
                LOG.info("strategy shadow outcomes labelled geckoterminal_1m=%d", ohlcv_labelled)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed = True
            LOG.warning("strategy OHLCV shadow labeler failed type=%s", type(exc).__name__)
        delay = min(300, delay * 2) if failed else SHADOW_LABEL_INTERVAL_SECONDS
        await asyncio.sleep(delay)


async def run_with_pool(pool: asyncpg.Pool) -> None:
    """Run market snapshots and OHLCV ingestion using the collector's shared DB pool.

    Snapshot polling, preselection bootstrap and shadow labeling run
    as independent tasks: none may stall the 2 s hot snapshot cadence.
    """
    timeout = aiohttp.ClientTimeout(total=8)
    connector = aiohttp.TCPConnector(limit=4, ttl_dns_cache=300)
    tasks: list[asyncio.Task] = []
    try:
        await ensure_learning_calibration_session(pool)
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            tasks.append(await start_ohlcv_task(pool, session))
            tasks.append(asyncio.create_task(_preselection_loop(pool)))
            tasks.append(asyncio.create_task(_shadow_label_loop(pool)))
            tasks.append(asyncio.create_task(_opportunity_age_loop(pool)))
            consecutive_429s = 0
            while True:
                backoff_seconds = 0.0
                # Period-bound hot lane: the period starts here and
                # the loop sleeps only its remainder, so hot mints
                # refresh every POLL_INTERVAL_SECONDS start-to-start
                # instead of interval + claim/fetch/persist work.
                period_started = time.monotonic()
                try:
                    mints = await claim_tokens(pool)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # A claim failure (e.g. asyncpg pool/command timeout) must
                    # not kill the observer loop and the whole collector
                    # process: back off briefly and try again next round.
                    LOG.warning("market snapshot claim failed type=%s", type(exc).__name__)
                    await asyncio.sleep(CLAIM_RETRY_DELAY_SECONDS)
                    continue
                if mints:
                    try:
                        # observed_at at fetch start, not after the
                        # response lands: the snapshot describes the
                        # market as requested, and stamping it at
                        # persist time understated source_lag_ms by
                        # the fetch+persist duration. Honest lag plus
                        # the period-bound cadence is what the 2 s
                        # strategy gate actually sees.
                        observed_at = datetime.now(timezone.utc)
                        pairs = await fetch_pairs(session, mints)
                        consecutive_429s = 0
                        inserted = await persist_batch(pool, mints, pairs, observed_at)
                        LOG.info("market snapshot batch tokens=%d pairs=%d", len(mints), inserted)
                    except asyncio.CancelledError:
                        raise
                    except DexScreenerRateLimited as exc:
                        # 429: exponential cooldown instead of the
                        # next 2 s period boundary. No claim/fetch
                        # happens during the backoff sleep below.
                        consecutive_429s += 1
                        backoff_seconds = dexscreener_429_backoff_seconds(
                            consecutive_429s, exc.retry_after_seconds)
                        try:
                            await mark_batch_error(pool, mints, type(exc).__name__)
                        except Exception:
                            pass
                        LOG.warning(
                            "market snapshot rate limited consecutive_429s=%d "
                            "backoff_seconds=%.0f",
                            consecutive_429s, backoff_seconds)
                    except Exception as exc:
                        try:
                            await mark_batch_error(pool, mints, type(exc).__name__)
                        except Exception:
                            pass
                        LOG.warning("market snapshot batch failed type=%s", type(exc).__name__)
                await asyncio.sleep(max(
                    period_sleep_seconds(period_started, POLL_INTERVAL_SECONDS),
                    backoff_seconds))
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass

async def run() -> None:
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=4, command_timeout=15)
    try:
        await run_with_pool(pool)
    finally:
        await pool.close()


async def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    await run()


if __name__ == "__main__":
    asyncio.run(main())
