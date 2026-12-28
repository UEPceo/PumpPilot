"""Rate-limited GeckoTerminal OHLCV ingestion for Solana pools.

OHLCV is chart history, not an executable quote. Provider responses are stored
verbatim with provider identity; malformed or sparse candles are never imputed.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
import asyncpg

LOG = logging.getLogger("pumppilot.ohlcv")
BASE_URL = "https://api.geckoterminal.com/api/v2"
NETWORK = "solana"
TIMEFRAME = "minute"
AGGREGATE = 1
TIMEFRAME_SECONDS = 60
CANDLE_LIMIT = 150
# Batch 20: hot due 60 -> 120 s floor. The OHLCV gate allows the
# newest candle <=240 s and provenance <=300 s, so refreshing both
# hot mints every 60 s spent ~2 of the ~4.6 free slots/min for 4x
# the required freshness and starved the tier-2 pipeline that
# feeds the next hot mint (tier-2 alone needs ~2.67/min). At
# 120 s hot costs ~1/min and tier-2/3 breathe. The floor binds
# even if a stale env still says 60.
POLL_INTERVAL_SECONDS = max(120, int(os.getenv("OHLCV_PAIR_REFRESH_SECONDS", "120")))
# Cold-tier pairs are refreshed at most once per
# OHLCV_COLD_PAIR_REFRESH_SECONDS; hot-tier pairs use
# POLL_INTERVAL_SECONDS. Closed candles are immutable; the Rust gate allows
# 300 s provenance age for OHLCV and the newest candle must have opened
# <=240 s ago, so a 600 s cold refresh made a non-hot candidate pass
# OHLCV at most ~40% of the time by construction (2026-12-22). 240 s
# keeps cold evidence inside the gate window; total request rate is
# unchanged (13 s pacing binds, priority order decides who waits).
COLD_POLL_INTERVAL_SECONDS = max(
    POLL_INTERVAL_SECONDS,
    int(os.getenv("OHLCV_COLD_PAIR_REFRESH_SECONDS", "180")),
)
# Measured on the VPS 2026-12-18: GeckoTerminal free tier from this IP
# sustains ~5 requests/minute, not 10 (26 ok / 18x429 at 6 s pacing).
# 13 s pacing (~4.6/min) stays under the measured ceiling; a 429 installs
# a provider-wide cooldown of at least 30 s regardless of Retry-After: 1.
MIN_REQUEST_INTERVAL_SECONDS = max(
    12.0, float(os.getenv("GECKO_MIN_REQUEST_INTERVAL_SECONDS", "13"))
)
DEFAULT_429_BACKOFF_SECONDS = 60.0
MAX_429_BACKOFF_SECONDS = 900.0
MAX_RESPONSE_BYTES = 2_000_000
# Short pause after a failed claim/reservation so a sick pool is not hammered
# in a hot loop.
CLAIM_RETRY_DELAY_SECONDS = 5
# Bounded cold rotation (2026-12-22 batch 2): the cold tier (priority
# 3) used to be every decoded/Watch/young mint, and never-polled
# pairs (last_polled_at NULLS FIRST) jumped ahead of refreshes, so
# the scarce ~4.6/min free-tier slots spread first-polls over an
# unbounded set and no cold pair stayed inside the 300 s provenance
# window. At 13 s pacing a 180 s cold cycle holds at most ~13
# slots even if cold owned every request; capping the rotation at
# the 12 most relevant cold pairs keeps the set completable within
# its due window before hot/mature preemption. Membership churns by
# relevance (a displaced pair refetches its 150-candle history on
# re-entry); pacing and due windows are unchanged.
COLD_ROTATION_MAX_PAIRS = max(
    1, int(os.getenv("OHLCV_COLD_ROTATION_MAX_PAIRS", "12"))
)
# Bounded tier-2 rotation (2026-12-23 batch 3): tier 2 (Enter
# decisions + maturity-reachable awaiting) was uncapped like the
# cold tier used to be, so under the ~4.6/min free-tier ceiling a
# large mature-awaiting set spread the slots and no tier-2 pair
# stayed inside the 300 s provenance window. At 13 s pacing a
# 180 s due cycle holds ~13 slots total; capping tier 2 at 8
# leaves room for hot/position preemption while keeping the set
# completable. Membership churns by relevance; pacing unchanged.
TIER2_ROTATION_MAX_PAIRS = max(
    1, int(os.getenv("OHLCV_TIER2_ROTATION_MAX_PAIRS", "8"))
)
# Short error due for priority<=2 (2026-12-23 batch 3): a failed
# poll stamped last_polled_at=now(), so a hot/mature pair waited
# the full 60/180 s due window after one transient error and its
# candles aged past the gate. Errored priority<=2 pairs are due
# again after this bound instead; the global 13 s pacing (and the
# 429 cooldown) still bounds the actual request rate, and cold
# tier-3 errors keep the full cold window.
ERROR_RETRY_DUE_SECONDS = max(
    15, int(os.getenv("OHLCV_ERROR_RETRY_DUE_SECONDS", "30"))
)


def sticky_best_pair_sql(mint_expr: str) -> str:
    """Shared sticky-pair selection for OHLCV claim and envelope reads.

    One definition everywhere (claim laterals, the envelope candle
    section and the standalone OHLCV endpoint) so the pair being
    polled is the pair being read. Sticky: a pair that already has
    persisted candles for this mint (poll_state.candle_count > 0,
    which claim/error updates never reset) wins over a liquidity
    flip to another pair, keeping candle history continuous on one
    pair instead of splitting it across pairs the envelope then
    cannot read as a contiguous window. The sticky pair must still
    appear in the recent (30 min) priced/liquid snapshot slice; if
    it dies out of that slice, selection falls back to the most
    liquid recent pair exactly as before. ``mint_expr`` is a trusted
    SQL expression (``$1`` or a correlated column), never user input.
    """
    return f"""WITH recent AS MATERIALIZED (
                 SELECT pair_address,liquidity_usd,observed_at
                 FROM collector_market_snapshots
                 WHERE token_mint={mint_expr} AND target_is_base=TRUE
                   AND price_usd>0 AND liquidity_usd>0
                   AND observed_at>=now()-interval '30 minutes'
               ), latest_pairs AS (
                 SELECT DISTINCT ON (pair_address)
                        pair_address,liquidity_usd,observed_at
                 FROM recent
                 ORDER BY pair_address,observed_at DESC
               ), fallback AS (
                 -- Batch 20: if DexScreener stops returning the pair
                 -- for 30 min, the mint vanished from the OHLCV claim
                 -- and the envelope read pair=NULL although 150
                 -- candles were persisted. The last polled pair with
                 -- candles is the fallback; the 240/300 s gate still
                 -- judges freshness, so this authorizes nothing.
                 SELECT pair_address FROM collector_ohlcv_poll_state
                 WHERE token_mint={mint_expr} AND candle_count>0
                 ORDER BY last_polled_at DESC NULLS LAST,pair_address
                 LIMIT 1
               )
               SELECT pair_address FROM (
                 SELECT COALESCE(
                 (SELECT latest_pairs.pair_address FROM latest_pairs
                  LEFT JOIN collector_ohlcv_poll_state sticky
                    ON sticky.pair_address=latest_pairs.pair_address
                   AND sticky.token_mint={mint_expr}
                   AND sticky.candle_count>0
                  ORDER BY (sticky.pair_address IS NOT NULL) DESC,
                           sticky.last_polled_at DESC NULLS LAST,
                           latest_pairs.liquidity_usd DESC NULLS LAST,
                           latest_pairs.observed_at DESC,
                           latest_pairs.pair_address
                  LIMIT 1),
                 (SELECT pair_address FROM fallback)) AS pair_address
               ) chosen WHERE pair_address IS NOT NULL"""


def contiguous_candle_suffix_sql(mint_expr: str, pair_expr: str) -> str:
    """Closed contiguous 1m-candle suffix length on one pair.

    The envelope reads the sticky pair's newest closed candles and
    rejects gaps/staleness, so maturity must be judged on the
    contiguous suffix ending at the pair's latest closed candle,
    not a multi-pair count in a window (2026-12-23 batch 3: two
    half histories summed to 35 while the gate saw neither).
    Window is 45 minutes (the discovery lookback); a pair with no
    closed candles, or a NULL pair, counts 0. Expressions are
    trusted SQL fragments, never user input.
    """
    return f"""(SELECT count(*) FROM (
                 SELECT oc.candle_opened_at,
                        row_number() OVER (
                          ORDER BY oc.candle_opened_at DESC) AS rn,
                        MAX(oc.candle_opened_at) OVER () AS latest
                 FROM collector_ohlcv_candles oc
                 WHERE oc.token_mint={mint_expr}
                   AND oc.pair_address={pair_expr}
                   AND oc.timeframe_seconds=60
                   AND oc.candle_opened_at
                         >= now()-interval '45 minutes'
                   AND oc.candle_opened_at
                         <= now()-interval '60 seconds'
               ) suffix
               WHERE suffix.candle_opened_at
                     = suffix.latest
                       - (suffix.rn-1)*interval '1 minute')"""


def retry_after_seconds(value: str | None, *, now: datetime | None = None) -> float:
    """Parse Retry-After seconds or HTTP-date, bounded to a 15-minute cooldown."""
    if value:
        try:
            return min(MAX_429_BACKOFF_SECONDS, max(1.0, float(value.strip())))
        except (TypeError, ValueError):
            try:
                retry_at = parsedate_to_datetime(value)
                if retry_at.tzinfo is None:
                    retry_at = retry_at.replace(tzinfo=timezone.utc)
                current = now or datetime.now(timezone.utc)
                return min(MAX_429_BACKOFF_SECONDS, max(1.0, (retry_at - current).total_seconds()))
            except (TypeError, ValueError, OverflowError):
                pass
    return DEFAULT_429_BACKOFF_SECONDS


def _positive_decimal(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() and Decimal("0") < number < Decimal("1e20") else None


@dataclass(frozen=True)
class OhlcvParseQuality:
    raw_rows: int
    accepted_rows: int
    malformed_shape: int
    invalid_timestamp: int
    future_timestamp: int
    invalid_ohlcv: int
    duplicate_timestamp: int
    conflicting_duplicate_timestamp: int

    @property
    def rejected_rows(self) -> int:
        return (
            self.malformed_shape + self.invalid_timestamp + self.future_timestamp
            + self.invalid_ohlcv + self.conflicting_duplicate_timestamp
        )

    @property
    def status(self) -> str:
        if self.rejected_rows:
            return "partial"
        return "empty" if self.raw_rows == 0 or self.accepted_rows == 0 else "ok"


def parse_ohlcv_rows_with_quality(
    body: Any, *, pair_address: str, token_mint: str, fetched_at: datetime,
) -> tuple[list[tuple], OhlcvParseQuality]:
    """Parse provider candles and return bounded quality counters.

    Timestamps must be finite, integer, minute-aligned and not in the future.
    Conflicting duplicate timestamps are discarded entirely. No missing candle
    is synthesized; continuity is assessed later by the API completeness gate.
    """
    if not isinstance(body, dict):
        raise ValueError("gecko_response_not_object")
    data = body.get("data")
    attributes = data.get("attributes") if isinstance(data, dict) else None
    raw_rows = attributes.get("ohlcv_list") if isinstance(attributes, dict) else None
    if not isinstance(raw_rows, list):
        raise ValueError("gecko_ohlcv_list_missing")

    malformed_shape = invalid_timestamp = future_timestamp = 0
    invalid_ohlcv = duplicate_timestamp = conflicting_duplicate_timestamp = 0
    rows_by_open: dict[datetime, tuple] = {}
    raw_by_open: dict[datetime, str] = {}
    conflicted: set[datetime] = set()

    for raw in raw_rows:
        if not isinstance(raw, list) or len(raw) != 6:
            malformed_shape += 1
            continue
        timestamp, open_value, high_value, low_value, close_value, volume_value = raw
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            invalid_timestamp += 1
            continue
        try:
            numeric_timestamp = float(timestamp)
        except (OverflowError, TypeError, ValueError):
            invalid_timestamp += 1
            continue
        if (not math.isfinite(numeric_timestamp) or not numeric_timestamp.is_integer()
                or timestamp <= 0 or int(timestamp) % TIMEFRAME_SECONDS != 0):
            invalid_timestamp += 1
            continue
        try:
            opened = datetime.fromtimestamp(int(timestamp), tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            invalid_timestamp += 1
            continue
        if opened > fetched_at:
            future_timestamp += 1
            continue

        values = [_positive_decimal(x) for x in
                  (open_value, high_value, low_value, close_value)]
        try:
            volume = Decimal(str(volume_value))
        except (InvalidOperation, TypeError, ValueError):
            invalid_ohlcv += 1
            continue
        if (any(x is None for x in values) or not volume.is_finite()
                or volume < 0 or volume >= Decimal("1e20")):
            invalid_ohlcv += 1
            continue
        open_usd, high_usd, low_usd, close_usd = values
        if (high_usd < max(open_usd, close_usd, low_usd)
                or low_usd > min(open_usd, close_usd, high_usd)):
            invalid_ohlcv += 1
            continue

        raw_json = json.dumps(raw, separators=(",", ":"), allow_nan=False)
        if opened in conflicted:
            continue
        if opened in rows_by_open:
            duplicate_timestamp += 1
            if raw_by_open[opened] != raw_json:
                conflicting_duplicate_timestamp += 1
                rows_by_open.pop(opened, None)
                raw_by_open.pop(opened, None)
                conflicted.add(opened)
            continue
        rows_by_open[opened] = (
            pair_address, token_mint, TIMEFRAME_SECONDS, opened,
            open_usd, high_usd, low_usd, close_usd, volume,
            "geckoterminal", fetched_at, raw_json,
        )
        raw_by_open[opened] = raw_json

    rows = [rows_by_open[key] for key in sorted(rows_by_open)]
    quality = OhlcvParseQuality(
        raw_rows=len(raw_rows), accepted_rows=len(rows),
        malformed_shape=malformed_shape, invalid_timestamp=invalid_timestamp,
        future_timestamp=future_timestamp, invalid_ohlcv=invalid_ohlcv,
        duplicate_timestamp=duplicate_timestamp,
        conflicting_duplicate_timestamp=conflicting_duplicate_timestamp,
    )
    return rows, quality


def parse_ohlcv_rows(body: Any, *, pair_address: str, token_mint: str,
                     fetched_at: datetime) -> list[tuple]:
    """Compatibility wrapper; callers needing telemetry use the quality variant."""
    rows, _ = parse_ohlcv_rows_with_quality(
        body, pair_address=pair_address, token_mint=token_mint, fetched_at=fetched_at,
    )
    return rows

async def fetch_ohlcv(session: aiohttp.ClientSession, pair_address: str) -> Any:
    url = f"{BASE_URL}/networks/{NETWORK}/pools/{pair_address}/ohlcv/{TIMEFRAME}"
    params = {
        "aggregate": str(AGGREGATE), "limit": str(CANDLE_LIMIT),
        "currency": "usd", "token": "base", "include_empty_intervals": "true",
    }
    headers = {
        "Accept": "application/json;version=20230203",
        "User-Agent": "PumpPilot-market-data/1.0",
    }
    async with session.get(url, params=params, headers=headers) as response:
        if response.status == 429:
            cooldown = retry_after_seconds(response.headers.get("Retry-After"))
            raise RuntimeError(f"gecko_transient_http_429_retry_after_{cooldown:g}")
        if response.status >= 500:
            raise RuntimeError(f"gecko_transient_http_{response.status}")
        response.raise_for_status()
        chunks = []
        total_bytes = 0
        while True:
            chunk = await response.content.read(64 * 1024)
            if not chunk:
                break
            total_bytes += len(chunk)
            if total_bytes > MAX_RESPONSE_BYTES:
                raise RuntimeError("gecko_response_too_large")
            chunks.append(chunk)
        raw = b"".join(chunks)
        try:
            body = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            content_type = str(response.headers.get("Content-Type", "unknown"))[:60]
            preview = raw[:100].decode("utf-8", errors="replace").replace("\\r", " ").replace("\\n", " ")
            preview = " ".join(preview.split())[:100]
            raise RuntimeError(
                f"gecko_invalid_json_status_{response.status}_content_type_{content_type}_preview_{preview}"
            ) from exc
    return body


# Claim SQL: every branch resolves its pair through the shared
# sticky_best_pair_sql lateral, branches collapse to one row per
# (mint, pair) at their best priority, and the tier-2 / cold
# (priority 3) rotations are bounded to the most relevant pairs
# before the due check, so scarce free-tier slots rotate sets that
# can actually complete their due cycle (2026-12-23 batch 3:
# tier 2 capped too, errored priority<=2 pairs due short).
# $1 = hot due seconds, $2 = cold due seconds,
# $3 = cold rotation cap, $4 = tier-2 rotation cap,
# $5 = error retry due seconds.
CLAIM_NEXT_PAIR_SQL = f"""WITH prioritized AS (
                     SELECT p.mint AS token_mint, s.pair_address, 0 AS priority,
                            0 AS subpriority, max(p.opened_at) AS relevance
                     FROM paper_positions p
                     JOIN LATERAL ({sticky_best_pair_sql("p.mint")}) s ON TRUE
                     WHERE p.status='open'
                     GROUP BY p.mint,s.pair_address
                     UNION ALL
                     SELECT d.mint,s.pair_address,
                            CASE WHEN d.action IN ('EnterPaper','EnterPaperResearch') THEN 2 ELSE 3 END,
                            0 AS subpriority, max(d.observed_at) AS relevance
                     FROM paper_decisions d
                     JOIN LATERAL ({sticky_best_pair_sql("d.mint")}) s ON TRUE
                     WHERE d.observed_at >= now()-interval '30 minutes'
                     GROUP BY d.mint,s.pair_address,d.action
                     UNION ALL
                     -- Keep actively evaluated candidates' candle history fresh
                     -- even after their last decoded swap ages out of the 15m
                     -- event-discovery window. Require a recent market pair so
                     -- stale or abandoned candidates do not trigger API traffic.
                     -- awaiting_engine_input is the hot tier. Awaiting-evidence
                     -- pairs only join tier 2 once mature (>=29 candles or
                     -- >=29 min old): younger pairs cannot reach the 35-candle
                     -- gate, and polling them first starved mature refresh
                     -- under the ~5/min provider ceiling (2026-12-18).
                     SELECT q.mint,s.pair_address,
                            CASE WHEN q.candidate_state='awaiting_engine_input' THEN 1
                                 -- Hot-lease class (batch 42): a mint
                                 -- the router holds in the hot set
                                 -- (hot_since_at inside the 8-minute
                                 -- lease, candidate_discovery
                                 -- HOT_LEASE_MINUTES) shares the hot
                                 -- OHLCV class even while its queue
                                 -- state flaps back to
                                 -- awaiting_evidence between discovery
                                 -- refreshes; without it those mints
                                 -- sat in tier 2/3 with zero polls
                                 -- while the envelope judged them hot
                                 -- (measured 2026-12-26: fresh market
                                 -- pair, no ohlcv_poll_state row at
                                 -- all). Sub-tier 1 below keeps it
                                 -- behind real awaiting_engine_input
                                 -- pairs and inside the same rank cap,
                                 -- so the free-tier pacing is unchanged.
                                 WHEN q.hot_since_at >= now()-interval '8 minutes' THEN 1
                                 -- Near-gate class (batch 20): a mature
                                 -- awaiting mint with fresh unique>=20
                                 -- is one organic spike from hot; its
                                 -- candles must already be fresh when
                                 -- the spike lands, so it shares the
                                 -- hot OHLCV class (capped below)
                                 -- instead of queueing in tier 2/3
                                 -- behind dead pairs. Same pacing.
                                 WHEN q.candles_1m_count>=29
                                      AND COALESCE(q.unique_buyers_5m,0)>=20
                                      AND q.unique_buyers_as_of
                                          >= now()-interval '60 seconds'
                                   THEN 1
                                 WHEN EXISTS (SELECT 1 FROM token_launches tl
                                              WHERE tl.mint=q.mint
                                                AND tl.created_at<=now()-interval '29 minutes')
                                   -- Contiguous suffix on the sticky
                                   -- pair, not a multi-pair count
                                   -- (2026-12-23 batch 3).
                                   OR {contiguous_candle_suffix_sql('q.mint', 's.pair_address')}>=29 THEN 2
                                 ELSE 3 END,
                            -- Batch 21 sub-tier: real hot (1a)
                            -- before near-gate (1b); a never-polled
                            -- near-gate pair used to jump the due
                            -- refresh of an actual hot mint.
                            CASE WHEN q.candidate_state='awaiting_engine_input'
                                 THEN 0 ELSE 1 END AS subpriority,
                            max(q.last_seen_at) AS relevance
                     FROM paper_candidate_queue q
                     JOIN LATERAL ({sticky_best_pair_sql("q.mint")}) s ON TRUE
                     WHERE q.candidate_state IN ('awaiting_evidence','awaiting_engine_input')
                       AND (q.last_seen_at>=now()-interval '2 hours'
                            OR q.candidate_state='awaiting_engine_input')
                     GROUP BY q.mint,s.pair_address,q.candidate_state,q.candles_1m_count,q.unique_buyers_5m,q.unique_buyers_as_of,q.hot_since_at
                     UNION ALL
                     -- Newly decoded launches/swaps are queued for market history
                     -- even before the strategy has emitted a paper decision.
                     SELECT e.mint,s.pair_address,
                            3, 0 AS subpriority,
                            max(COALESCE(e.observed_at,e.received_at)) AS relevance
                     FROM collector_decoded_events e
                     JOIN LATERAL ({sticky_best_pair_sql("e.mint")}) s ON TRUE
                     WHERE e.relation IN ('created','bought','sold')
                       AND COALESCE(e.observed_at,e.received_at)>=now()-interval '15 minutes'
                     GROUP BY e.mint,s.pair_address,e.relation
                     UNION ALL
                     -- Batch 60 (M3 graduated shadow): the sticky
                     -- pairs of the graduated shadow universe join
                     -- the cold class in their own sub-tier (3,1),
                     -- so a graduated mint's candle history exists
                     -- when the shadow judges it (measured
                     -- 2026-12-28: 6/46 universe mints had any
                     -- in-window candles on their pair; the claim
                     -- never selected them because they sit in no
                     -- queue, decision or position). The floor is
                     -- graduated_shadow.MIN_VOLUME_H1_USD, kept as a
                     -- literal here to avoid an import cycle. Same
                     -- global rate limiter, same cold due cadence,
                     -- own (priority,subpriority) partition under
                     -- the same cold rotation cap: the provider
                     -- call rate cannot rise, only cold-slot
                     -- allocation changes. The branch exists only
                     -- while the authorized M3 measurement window
                     -- is open, so the class retires itself with
                     -- the measurement.
                     SELECT ls.token_mint,s.pair_address,
                            3 AS priority, 1 AS subpriority,
                            ls.observed_at AS relevance
                     FROM (
                       SELECT DISTINCT ON (token_mint)
                              token_mint,observed_at
                       FROM collector_market_snapshots
                       WHERE dex_id='pumpswap' AND target_is_base=TRUE
                         AND volume_h1_usd >= 10000
                         AND observed_at>=now()-interval '30 minutes'
                       ORDER BY token_mint,observed_at DESC,snapshot_id DESC
                     ) ls
                     JOIN LATERAL ({sticky_best_pair_sql("ls.token_mint")}) s ON TRUE
                     WHERE EXISTS (
                       SELECT 1 FROM paper_graduated_shadow_mode gm
                       WHERE gm.id=1 AND gm.enabled=TRUE
                         AND gm.window_started_at IS NOT NULL
                         AND now() < gm.window_started_at
                                   + (gm.window_days * interval '1 day'))
                   ), collapsed AS (
                     -- (priority,subpriority) encoded so the
                     -- winning branch keeps its sub-tier.
                     SELECT token_mint,pair_address,
                            min(priority*10+subpriority)/10 AS priority,
                            min(priority*10+subpriority)%10 AS subpriority,
                            max(relevance) AS relevance
                     FROM prioritized
                     GROUP BY token_mint,pair_address
                   ), ranked AS (
                     SELECT c.token_mint,c.pair_address,c.priority,
                            c.subpriority,c.relevance,
                            row_number() OVER (
                              PARTITION BY c.priority,c.subpriority
                              ORDER BY c.relevance DESC,c.pair_address
                            ) AS tier_rank
                     FROM collapsed c
                   )
                   SELECT c.token_mint,c.pair_address
                   FROM ranked c
                   LEFT JOIN collector_ohlcv_poll_state p ON p.pair_address=c.pair_address
                   WHERE (c.priority = 0
                          -- Tier 1 cap stays 4: 2 real hot + 2
                          -- near-gate (batch 21).
                          OR (c.priority = 1 AND c.tier_rank <= 2)
                          OR (c.priority = 2 AND c.tier_rank <= $4::int)
                          OR (c.priority = 3 AND c.tier_rank <= $3::int))
                     AND (p.last_polled_at IS NULL
                      OR p.last_polled_at < now() - (
                           CASE WHEN c.priority <= 2
                                     AND p.last_status='error'
                                THEN LEAST(
                                  CASE WHEN c.priority <= 1
                                       THEN $1::int ELSE $2::int END,
                                  $5::int) * interval '1 second'
                                WHEN c.priority <= 1
                                THEN ($1::int * interval '1 second')
                                ELSE ($2::int * interval '1 second') END
                         ))
                   ORDER BY c.priority ASC,c.subpriority ASC,
                            p.last_polled_at ASC NULLS FIRST,
                            c.relevance DESC,c.pair_address
                   LIMIT 1"""


async def claim_next_pair(pool: asyncpg.Pool) -> tuple[str, str] | None:
    """Open positions first, then recent evaluated candidates; one global poller lock."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984211)
            row = await conn.fetchrow(
                CLAIM_NEXT_PAIR_SQL,
                POLL_INTERVAL_SECONDS,
                COLD_POLL_INTERVAL_SECONDS,
                COLD_ROTATION_MAX_PAIRS,
                TIER2_ROTATION_MAX_PAIRS,
                ERROR_RETRY_DUE_SECONDS,
            )
            if row is None:
                return None
            await conn.execute(
                """INSERT INTO collector_ohlcv_poll_state
                   (pair_address,token_mint,last_polled_at,last_status,last_error,updated_at)
                   VALUES($1,$2,now(),'pending',NULL,now())
                   ON CONFLICT(pair_address) DO UPDATE SET
                     token_mint=EXCLUDED.token_mint,
                     last_polled_at=now(),last_status='pending',
                     last_error=NULL,updated_at=now()""",
                row["pair_address"], row["token_mint"],
            )
            return row["token_mint"], row["pair_address"]


async def persist_ohlcv(pool: asyncpg.Pool, mint: str, pair: str,
                        candles: list[tuple], fetched_at: datetime,
                        quality: OhlcvParseQuality | None = None) -> int:
    async with pool.acquire() as conn:
        async with conn.transaction():
            if candles:
                await conn.executemany(
                    """INSERT INTO collector_ohlcv_candles
                       (pair_address,token_mint,timeframe_seconds,candle_opened_at,
                        open_usd,high_usd,low_usd,close_usd,volume_usd,provider,
                        fetched_at,raw_payload)
                       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)
                       ON CONFLICT(pair_address,timeframe_seconds,candle_opened_at)
                       DO UPDATE SET fetched_at=EXCLUDED.fetched_at,
                         raw_payload=EXCLUDED.raw_payload,
                         open_usd=CASE WHEN collector_ohlcv_candles.candle_opened_at
                           + (collector_ohlcv_candles.timeframe_seconds * interval '1 second')
                           > EXCLUDED.fetched_at THEN EXCLUDED.open_usd
                           ELSE collector_ohlcv_candles.open_usd END,
                         high_usd=CASE WHEN collector_ohlcv_candles.candle_opened_at
                           + (collector_ohlcv_candles.timeframe_seconds * interval '1 second')
                           > EXCLUDED.fetched_at THEN EXCLUDED.high_usd
                           ELSE collector_ohlcv_candles.high_usd END,
                         low_usd=CASE WHEN collector_ohlcv_candles.candle_opened_at
                           + (collector_ohlcv_candles.timeframe_seconds * interval '1 second')
                           > EXCLUDED.fetched_at THEN EXCLUDED.low_usd
                           ELSE collector_ohlcv_candles.low_usd END,
                         close_usd=CASE WHEN collector_ohlcv_candles.candle_opened_at
                           + (collector_ohlcv_candles.timeframe_seconds * interval '1 second')
                           > EXCLUDED.fetched_at THEN EXCLUDED.close_usd
                           ELSE collector_ohlcv_candles.close_usd END,
                         volume_usd=CASE WHEN collector_ohlcv_candles.candle_opened_at
                           + (collector_ohlcv_candles.timeframe_seconds * interval '1 second')
                           > EXCLUDED.fetched_at THEN EXCLUDED.volume_usd
                           ELSE collector_ohlcv_candles.volume_usd END
                       WHERE collector_ohlcv_candles.provider=EXCLUDED.provider""",
                    candles,
                )
            await conn.execute(
                """INSERT INTO collector_ohlcv_poll_state
                   (pair_address,token_mint,last_polled_at,last_status,last_error,candle_count,updated_at)
                   VALUES($1,$2,$3,$4,$5,$6,now())
                   ON CONFLICT(pair_address) DO UPDATE SET
                     token_mint=EXCLUDED.token_mint,last_polled_at=EXCLUDED.last_polled_at,
                     last_status=EXCLUDED.last_status,last_error=EXCLUDED.last_error,
                     candle_count=EXCLUDED.candle_count,updated_at=now()""",
                pair, mint, fetched_at,
                quality.status if quality is not None else ("ok" if candles else "empty"),
                (f"invalid_rows={quality.rejected_rows}/{quality.raw_rows};"
                 f"conflicting_duplicates={quality.conflicting_duplicate_timestamp}"
                 if quality is not None and quality.rejected_rows else None),
                len(candles),
            )
    return len(candles)


async def mark_ohlcv_error(pool: asyncpg.Pool, mint: str, pair: str, error: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_ohlcv_poll_state
               (pair_address,token_mint,last_polled_at,last_status,last_error,updated_at)
               VALUES($1,$2,now(),'error',$3,now())
               ON CONFLICT(pair_address) DO UPDATE SET
                 token_mint=EXCLUDED.token_mint,
                 last_polled_at=now(),
                 last_status='error',last_error=EXCLUDED.last_error,updated_at=now()""",
            pair, mint, error[:160],
        )


async def reserve_global_request_slot(pool: asyncpg.Pool) -> datetime:
    """Reserve a provider-wide request slot durably across workers and restarts."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984212)
            return await conn.fetchval(
                """UPDATE collector_provider_rate_limits
                   SET next_request_at=GREATEST(next_request_at,now())
                       + ($1::double precision * interval '1 second'),
                       updated_at=now()
                   WHERE provider='geckoterminal'
                   RETURNING next_request_at
                       - ($1::double precision * interval '1 second')""",
                MIN_REQUEST_INTERVAL_SECONDS,
            )


def _is_rate_limited(exc: BaseException) -> bool:
    return isinstance(exc, RuntimeError) and str(exc).startswith("gecko_transient_http_429")


def _rate_limit_delay(exc: BaseException) -> float:
    message = str(exc)
    marker = "gecko_transient_http_429_retry_after_"
    if message.startswith(marker):
        try:
            return min(MAX_429_BACKOFF_SECONDS, max(30.0, float(message[len(marker):])))
        except ValueError:
            pass
    return DEFAULT_429_BACKOFF_SECONDS


async def delay_global_request_slot(pool: asyncpg.Pool, delay_seconds: float) -> None:
    """Persist a shared cooldown; repeated 429s do not add delays cumulatively."""
    bounded_delay = min(MAX_429_BACKOFF_SECONDS, max(1.0, float(delay_seconds)))
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE collector_provider_rate_limits
               SET next_request_at = GREATEST(
                     next_request_at,
                     now() + ($1::double precision * interval '1 second')
                   ),
                   updated_at = now()
               WHERE provider = 'geckoterminal'""",
            bounded_delay,
        )


async def run_ohlcv_loop(pool: asyncpg.Pool, session: aiohttp.ClientSession) -> None:
    while True:
        # Reserve the provider slot before claiming a pair: claiming first
        # stamped last_polled_at and aged the selection during the pacing
        # wait, and a 429 then burned the pair's turn (2026-12-18).
        try:
            scheduled_at = await reserve_global_request_slot(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("ohlcv rate-limit reservation failed type=%s",
                        type(exc).__name__)
            await asyncio.sleep(CLAIM_RETRY_DELAY_SECONDS)
            continue
        delay = (scheduled_at - datetime.now(timezone.utc)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            target = await claim_next_pair(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("ohlcv claim failed type=%s", type(exc).__name__)
            await asyncio.sleep(CLAIM_RETRY_DELAY_SECONDS)
            continue
        if target is None:
            await asyncio.sleep(5)
            continue
        mint, pair = target
        fetched_at = datetime.now(timezone.utc)
        try:
            body = await fetch_ohlcv(session, pair)
            candles, quality = parse_ohlcv_rows_with_quality(
                body, pair_address=pair, token_mint=mint, fetched_at=fetched_at,
            )
            count = await persist_ohlcv(pool, mint, pair, candles, fetched_at, quality)
            LOG.info(
                "ohlcv pair=%s mint=%s status=%s raw=%d accepted=%d rejected=%d "
                "duplicates=%d conflicting_duplicates=%d provider=geckoterminal",
                pair, mint, quality.status, quality.raw_rows, quality.accepted_rows,
                quality.rejected_rows, quality.duplicate_timestamp,
                quality.conflicting_duplicate_timestamp,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            reason = str(exc).replace("\\n", " ")[:140] or type(exc).__name__
            if _is_rate_limited(exc):
                try:
                    await delay_global_request_slot(pool, _rate_limit_delay(exc))
                except Exception:
                    LOG.warning("ohlcv rate-limit backoff failed pair=%s", pair)
            await mark_ohlcv_error(pool, mint, pair, f"{type(exc).__name__}:{reason}")
            LOG.warning("ohlcv poll failed pair=%s type=%s reason=%s",
                        pair, type(exc).__name__, reason)


async def start_ohlcv_task(pool: asyncpg.Pool, session: aiohttp.ClientSession) -> asyncio.Task:
    return asyncio.create_task(run_ohlcv_loop(pool, session), name="geckoterminal-ohlcv")
