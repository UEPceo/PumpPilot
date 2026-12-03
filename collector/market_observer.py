"""Poll public DEX Screener market context for tokens seen by the Solana collector.

Snapshots are indicative market observations only. They are not OHLCV candles,
on-chain reserves, a size-specific sell quote, or execution-ready liquidity.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
import asyncpg

from .shadow_outcomes import label_matured_observations
from .gecko_ohlcv import start_ohlcv_task

LOG = logging.getLogger("pumppilot.market_observer")
BASE_URL = "https://api.dexscreener.com"
BATCH_SIZE = 30
POLL_INTERVAL_SECONDS = max(2, int(os.getenv("MARKET_POLL_INTERVAL_SECONDS", "2")))
TOKEN_REFRESH_SECONDS = max(60, int(os.getenv("MARKET_TOKEN_REFRESH_SECONDS", "60")))
SHADOW_LABEL_INTERVAL_SECONDS = max(15, int(os.getenv("SHADOW_LABEL_INTERVAL_SECONDS", "30")))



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
        if response.status == 429 or response.status >= 500:
            raise RuntimeError(f"dexscreener_transient_http_{response.status}")
        response.raise_for_status()
        body = await response.json(content_type=None)
    if not isinstance(body, list):
        raise RuntimeError("dexscreener_invalid_response_shape")
    return [item for item in body if isinstance(item, dict)]


async def claim_tokens(pool: asyncpg.Pool) -> list[str]:
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", 731984209)
            rows = await conn.fetch(
                """WITH candidates AS (
                     SELECT e.mint, max(COALESCE(e.observed_at,e.received_at)) AS last_seen
                     FROM collector_decoded_events e
                     WHERE e.relation IN ('created','bought','sold')
                     GROUP BY e.mint
                   )
                   SELECT c.mint FROM candidates c
                   LEFT JOIN collector_market_poll_state p ON p.token_mint=c.mint
                   WHERE p.last_polled_at IS NULL
                      OR p.last_polled_at < now() - ($1::int * interval '1 second')
                   ORDER BY c.last_seen DESC
                   LIMIT $2""",
                TOKEN_REFRESH_SECONDS, BATCH_SIZE,
            )
            mints = [row["mint"] for row in rows]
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


async def run_with_pool(pool: asyncpg.Pool) -> None:
    """Run market snapshots and OHLCV ingestion using the collector's shared DB pool."""
    timeout = aiohttp.ClientTimeout(total=8)
    connector = aiohttp.TCPConnector(limit=4, ttl_dns_cache=300)
    ohlcv_task = None
    try:
        next_shadow_label_at = 0.0
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            ohlcv_task = await start_ohlcv_task(pool, session)
            while True:
                mints = await claim_tokens(pool)
                if mints:
                    try:
                        pairs = await fetch_pairs(session, mints)
                        observed_at = datetime.now(timezone.utc)
                        inserted = await persist_batch(pool, mints, pairs, observed_at)
                        LOG.info("market snapshot batch tokens=%d pairs=%d", len(mints), inserted)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        await mark_batch_error(pool, mints, type(exc).__name__)
                        LOG.warning("market snapshot batch failed type=%s", type(exc).__name__)
                loop_now = asyncio.get_running_loop().time()
                if loop_now >= next_shadow_label_at:
                    try:
                        labelled = await label_matured_observations(pool)
                        if labelled:
                            LOG.info("strategy shadow outcomes labelled=%d", labelled)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        LOG.warning("strategy shadow labeler failed type=%s", type(exc).__name__)
                    next_shadow_label_at = loop_now + SHADOW_LABEL_INTERVAL_SECONDS
                await asyncio.sleep(POLL_INTERVAL_SECONDS)
    finally:
        if ohlcv_task is not None:
            ohlcv_task.cancel()
            try:
                await ohlcv_task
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
