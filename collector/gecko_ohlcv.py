"""Rate-limited GeckoTerminal OHLCV ingestion for Solana pools.

OHLCV is chart history, not an executable quote. Provider responses are stored
verbatim with provider identity; malformed or sparse candles are never imputed.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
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
CANDLE_LIMIT = 1000
POLL_INTERVAL_SECONDS = max(60, int(os.getenv("OHLCV_PAIR_REFRESH_SECONDS", "60")))
# Cold-tier pairs (history pre-warming only, not gate-critical) are refreshed
# at most once per OHLCV_COLD_PAIR_REFRESH_SECONDS; hot-tier pairs use
# POLL_INTERVAL_SECONDS. This keeps the 120 s freshness gate reachable for
# the pairs the strategy actually evaluates.
COLD_POLL_INTERVAL_SECONDS = max(
    POLL_INTERVAL_SECONDS,
    int(os.getenv("OHLCV_COLD_PAIR_REFRESH_SECONDS", "600")),
)
# Keep the conservative 10 requests/minute steady-state budget. A 429
# installs a provider-wide cooldown using Retry-After when supplied.
MIN_REQUEST_INTERVAL_SECONDS = max(
    6.0, float(os.getenv("GECKO_MIN_REQUEST_INTERVAL_SECONDS", "6"))
)
DEFAULT_429_BACKOFF_SECONDS = 60.0
MAX_429_BACKOFF_SECONDS = 900.0
MAX_RESPONSE_BYTES = 2_000_000
# Short pause after a failed claim/reservation so a sick pool is not hammered
# in a hot loop.
CLAIM_RETRY_DELAY_SECONDS = 5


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


def parse_ohlcv_rows(body: Any, *, pair_address: str, token_mint: str,
                     fetched_at: datetime) -> list[tuple]:
    if not isinstance(body, dict):
        raise ValueError("gecko_response_not_object")
    data = body.get("data")
    attributes = data.get("attributes") if isinstance(data, dict) else None
    raw_rows = attributes.get("ohlcv_list") if isinstance(attributes, dict) else None
    if not isinstance(raw_rows, list):
        raise ValueError("gecko_ohlcv_list_missing")
    rows = []
    seen = set()
    for raw in raw_rows:
        if not isinstance(raw, list) or len(raw) != 6:
            continue
        timestamp, open_value, high_value, low_value, close_value, volume_value = raw
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            continue
        if not float(timestamp).is_integer() or timestamp <= 0:
            continue
        try:
            opened = datetime.fromtimestamp(int(timestamp), tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            continue
        values = [_positive_decimal(x) for x in
                  (open_value, high_value, low_value, close_value)]
        try:
            volume = Decimal(str(volume_value))
        except (InvalidOperation, TypeError, ValueError):
            continue
        if (any(x is None for x in values) or not volume.is_finite()
                or volume < 0 or volume >= Decimal("1e20")):
            continue
        open_usd, high_usd, low_usd, close_usd = values
        if high_usd < max(open_usd, close_usd, low_usd) or low_usd > min(open_usd, close_usd, high_usd):
            continue
        if opened in seen:
            continue
        seen.add(opened)
        rows.append((
            pair_address, token_mint, TIMEFRAME_SECONDS, opened,
            open_usd, high_usd, low_usd, close_usd, volume,
            "geckoterminal", fetched_at,
            json.dumps(raw, separators=(",", ":"), allow_nan=False),
        ))
    rows.sort(key=lambda row: row[3])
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


async def claim_next_pair(pool: asyncpg.Pool) -> tuple[str, str] | None:
    """Open positions first, then recent evaluated candidates; one global poller lock."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984211)
            row = await conn.fetchrow(
                """WITH prioritized AS (
                     SELECT p.mint AS token_mint, s.pair_address, 0 AS priority,
                            max(p.opened_at) AS relevance
                     FROM paper_positions p
                     JOIN LATERAL (
                       SELECT pair_address FROM (
                         SELECT s.pair_address,s.liquidity_usd,s.observed_at,
                                row_number() OVER (PARTITION BY s.pair_address
                                  ORDER BY s.observed_at DESC) AS rn
                         FROM collector_market_snapshots s
                         WHERE s.token_mint=p.mint AND s.target_is_base=TRUE
                           AND s.price_usd>0 AND s.liquidity_usd>0
                           AND s.observed_at>=now()-interval '30 minutes'
                       ) latest
                       WHERE rn=1
                       ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC
                       LIMIT 1
                     ) s ON TRUE
                     WHERE p.status='open'
                     GROUP BY p.mint,s.pair_address
                     UNION ALL
                     SELECT d.mint,s.pair_address,
                            CASE WHEN d.action IN ('EnterPaper','EnterPaperResearch') THEN 1 ELSE 2 END,
                            max(d.observed_at) AS relevance
                     FROM paper_decisions d
                     JOIN LATERAL (
                       SELECT pair_address FROM (
                         SELECT s.pair_address,s.liquidity_usd,s.observed_at,
                                row_number() OVER (PARTITION BY s.pair_address
                                  ORDER BY s.observed_at DESC) AS rn
                         FROM collector_market_snapshots s
                         WHERE s.token_mint=d.mint AND s.target_is_base=TRUE
                           AND s.price_usd>0 AND s.liquidity_usd>0
                           AND s.observed_at>=now()-interval '30 minutes'
                       ) latest
                       WHERE rn=1
                       ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC
                       LIMIT 1
                     ) s ON TRUE
                     WHERE d.observed_at >= now()-interval '24 hours'
                     GROUP BY d.mint,s.pair_address,d.action
                     UNION ALL
                     -- Keep actively evaluated candidates' candle history fresh
                     -- even after their last decoded swap ages out of the 15m
                     -- event-discovery window. Require a recent market pair so
                     -- stale or abandoned candidates do not trigger API traffic.
                     SELECT q.mint,s.pair_address,
                            CASE WHEN q.candidate_state='awaiting_evidence' THEN 1 ELSE 2 END,
                            max(q.last_seen_at) AS relevance
                     FROM paper_candidate_queue q
                     JOIN LATERAL (
                       SELECT pair_address FROM (
                         SELECT s.pair_address,s.liquidity_usd,s.observed_at,
                                row_number() OVER (PARTITION BY s.pair_address
                                  ORDER BY s.observed_at DESC) AS rn
                         FROM collector_market_snapshots s
                         WHERE s.token_mint=q.mint AND s.target_is_base=TRUE
                           AND s.price_usd>0 AND s.liquidity_usd>0
                           AND s.observed_at>=now()-interval '30 minutes'
                       ) latest
                       WHERE rn=1
                       ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC
                       LIMIT 1
                     ) s ON TRUE
                     WHERE q.candidate_state IN ('awaiting_evidence','awaiting_engine_input')
                       AND q.last_seen_at>=now()-interval '2 hours'
                     GROUP BY q.mint,s.pair_address,q.candidate_state
                     UNION ALL
                     -- Newly decoded launches/swaps are queued for market history
                     -- even before the strategy has emitted a paper decision.
                     SELECT e.mint,s.pair_address,
                            CASE WHEN e.relation='created' THEN 2 ELSE 3 END,
                            max(COALESCE(e.observed_at,e.received_at)) AS relevance
                     FROM collector_decoded_events e
                     JOIN LATERAL (
                       SELECT pair_address FROM (
                         SELECT s.pair_address,s.liquidity_usd,s.observed_at,
                                row_number() OVER (PARTITION BY s.pair_address
                                  ORDER BY s.observed_at DESC) AS rn
                         FROM collector_market_snapshots s
                         WHERE s.token_mint=e.mint AND s.target_is_base=TRUE
                           AND s.price_usd>0 AND s.liquidity_usd>0
                           AND s.observed_at>=now()-interval '30 minutes'
                       ) latest
                       WHERE rn=1
                       ORDER BY liquidity_usd DESC NULLS LAST,observed_at DESC
                       LIMIT 1
                     ) s ON TRUE
                     WHERE e.relation IN ('created','bought','sold')
                       AND COALESCE(e.observed_at,e.received_at)>=now()-interval '15 minutes'
                     GROUP BY e.mint,s.pair_address,e.relation
                   )
                   SELECT c.token_mint,c.pair_address
                   FROM prioritized c
                   LEFT JOIN collector_ohlcv_poll_state p ON p.pair_address=c.pair_address
                   WHERE p.last_polled_at IS NULL
                      OR p.last_polled_at < now() - (
                           CASE WHEN c.priority <= 1
                                THEN ($1::int * interval '1 second')
                                ELSE ($2::int * interval '1 second') END
                         )
                   ORDER BY c.priority ASC,p.last_polled_at ASC NULLS FIRST,
                            c.relevance DESC,c.pair_address
                   LIMIT 1""",
                POLL_INTERVAL_SECONDS,
                COLD_POLL_INTERVAL_SECONDS,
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
                        candles: list[tuple], fetched_at: datetime) -> int:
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
                   VALUES($1,$2,$3,$4,NULL,$5,now())
                   ON CONFLICT(pair_address) DO UPDATE SET
                     token_mint=EXCLUDED.token_mint,last_polled_at=EXCLUDED.last_polled_at,
                     last_status=EXCLUDED.last_status,last_error=NULL,
                     candle_count=EXCLUDED.candle_count,updated_at=now()""",
                pair, mint, fetched_at, "ok" if candles else "empty", len(candles),
            )
    return len(candles)


async def mark_ohlcv_error(pool: asyncpg.Pool, mint: str, pair: str, error: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO collector_ohlcv_poll_state
               (pair_address,token_mint,last_polled_at,last_status,last_error,updated_at)
               VALUES($1,$2,now(),'error',$3,now())
               ON CONFLICT(pair_address) DO UPDATE SET
                 token_mint=EXCLUDED.token_mint,last_polled_at=now(),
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
            return min(MAX_429_BACKOFF_SECONDS, max(1.0, float(message[len(marker):])))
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
        try:
            target = await claim_next_pair(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # A claim failure (e.g. asyncpg pool/command timeout) must not
            # kill the OHLCV task: back off briefly and try again next round.
            LOG.warning("ohlcv claim failed type=%s", type(exc).__name__)
            await asyncio.sleep(CLAIM_RETRY_DELAY_SECONDS)
            continue
        if target is None:
            await asyncio.sleep(5)
            continue
        mint, pair = target
        try:
            scheduled_at = await reserve_global_request_slot(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Same guard for the rate-limit reservation: a transient DB
            # failure must not kill the OHLCV task either.
            LOG.warning("ohlcv rate-limit reservation failed pair=%s type=%s",
                        pair, type(exc).__name__)
            await asyncio.sleep(CLAIM_RETRY_DELAY_SECONDS)
            continue
        delay = (scheduled_at - datetime.now(timezone.utc)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        fetched_at = datetime.now(timezone.utc)
        try:
            body = await fetch_ohlcv(session, pair)
            candles = parse_ohlcv_rows(
                body, pair_address=pair, token_mint=mint, fetched_at=fetched_at,
            )
            count = await persist_ohlcv(pool, mint, pair, candles, fetched_at)
            LOG.info("ohlcv pair=%s mint=%s candles=%d provider=geckoterminal",
                     pair, mint, count)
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
