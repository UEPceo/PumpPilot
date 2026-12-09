"""Server-side, read-only client for the official pump.fun Developer API.

This API is supplemental portfolio/social intelligence, not a market-data feed
or transaction API. The key must never leave the collector process.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode

import aiohttp
import asyncpg

LOG = logging.getLogger("pumppilot.pumpfun_readonly")
BASE_URL = "https://api.pump.fun/v1"
WALLET_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
MIN_REQUEST_INTERVAL = 0.55


class PumpFunReadOnlyError(RuntimeError):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


class PumpFunReadOnlyClient:
    def __init__(self, api_key: str, session: aiohttp.ClientSession):
        if not api_key or len(api_key) > 512 or any(ch.isspace() for ch in api_key):
            raise ValueError("invalid pump.fun API key")
        self._api_key = api_key
        self._session = session
        self._lock = asyncio.Lock()
        self._last_request = 0.0

    async def portfolio_summary(self, wallet: str) -> tuple[dict[str, Any], dict[str, str]]:
        if not WALLET_RE.fullmatch(wallet):
            raise ValueError("invalid Solana wallet address")
        async with self._lock:
            wait = MIN_REQUEST_INTERVAL - (asyncio.get_running_loop().time() - self._last_request)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_request = asyncio.get_running_loop().time()
            url = BASE_URL + "/portfolio-summary?" + urlencode({"user": wallet, "period": "1d"})
            try:
                async with self._session.get(
                    url, headers={"Authorization": "Bearer " + self._api_key},
                    allow_redirects=False,
                ) as response:
                    headers = {
                        "rate_limit_remaining": response.headers.get("X-RateLimit-Remaining", ""),
                        "request_id": response.headers.get("X-Request-Id", ""),
                        "degraded": response.headers.get("X-Degraded", ""),
                    }
                    if response.status != 200:
                        # Never persist response bodies: they may contain upstream details.
                        code = "rate_limited" if response.status == 429 else (
                            "region_restricted" if response.status == 403 else
                            "upstream_unavailable" if response.status >= 500 else
                            "upstream_rejected"
                        )
                        raise PumpFunReadOnlyError(response.status, code)
                    raw = await response.text()
                    if len(raw) > 1_000_000:
                        raise PumpFunReadOnlyError(502, "response_too_large")
                    try:
                        payload = json.loads(raw)
                    except json.JSONDecodeError as exc:
                        raise PumpFunReadOnlyError(502, "invalid_json") from exc
                    if not isinstance(payload, dict):
                        raise PumpFunReadOnlyError(502, "unexpected_response_shape")
                    return payload, headers
            except asyncio.TimeoutError as exc:
                raise PumpFunReadOnlyError(504, "upstream_timeout") from exc
            except aiohttp.ClientError as exc:
                raise PumpFunReadOnlyError(502, "upstream_connection_error") from exc


async def poll_linked_wallets(pool: asyncpg.Pool, client: PumpFunReadOnlyClient) -> int:
    async with pool.acquire() as conn:
        wallets = await conn.fetch(
            """SELECT DISTINCT ON (public_key) public_key
               FROM paper_wallet_links
               WHERE verification_status='verified' AND revoked_at IS NULL
                 AND cluster='mainnet-beta'
               ORDER BY public_key,verified_at DESC"""
        )
    saved = 0
    for row in wallets:
        wallet = row["public_key"]
        try:
            payload, headers = await client.portfolio_summary(wallet)
            async with pool.acquire() as conn:
                await conn.execute(
                    """INSERT INTO pumpfun_read_observations
                       (wallet,endpoint,status,payload,rate_limit_remaining,request_id,degraded)
                       VALUES($1,'portfolio-summary','ok',$2::jsonb,$3,$4,$5)""",
                    wallet, json.dumps(payload, separators=(",", ":")),
                    headers["rate_limit_remaining"] or None,
                    headers["request_id"] or None, headers["degraded"] or None,
                )
            saved += 1
        except PumpFunReadOnlyError as exc:
            LOG.warning("pump.fun read-only request failed wallet=%s status=%s code=%s",
                        wallet[:6], exc.status, exc.code)
            async with pool.acquire() as conn:
                await conn.execute(
                    """INSERT INTO pumpfun_read_observations
                       (wallet,endpoint,status,error_code)
                       VALUES($1,'portfolio-summary','error',$2)""",
                    wallet, exc.code,
                )
            if exc.status == 429:
                await asyncio.sleep(5)
        except Exception:
            LOG.exception("pump.fun portfolio poll failed wallet=%s", wallet[:6])
    return saved


def readonly_poll_seconds() -> int:
    """Poll interval for the read-only API. A non-numeric value is a config error, not a transient failure."""
    try:
        return max(60, int(os.getenv("PUMPFUN_READ_POLL_SECONDS", "60")))
    except ValueError as exc:
        raise RuntimeError("PUMPFUN_READ_POLL_SECONDS_invalid") from exc


def validate_readonly_config() -> None:
    """Fail fast on a bad read-only poll interval, but only when the API is enabled.

    Without PUMPFUN_API_KEY the loop parks forever and never reads the value,
    so a stale bad value there must not fail startup.
    """
    if not os.getenv("PUMPFUN_API_KEY", "").strip():
        return
    readonly_poll_seconds()


async def pumpfun_readonly_loop(pool: asyncpg.Pool) -> None:
    api_key = os.getenv("PUMPFUN_API_KEY", "").strip()
    if not api_key:
        LOG.info("official pump.fun read-only API disabled: PUMPFUN_API_KEY is not configured")
        await asyncio.Event().wait()
        return
    timeout = aiohttp.ClientTimeout(total=10, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        client = PumpFunReadOnlyClient(api_key, session)
        interval = readonly_poll_seconds()
        while True:
            started = asyncio.get_running_loop().time()
            try:
                count = await poll_linked_wallets(pool, client)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # A cycle failure (e.g. the initial wallets fetch or the
                # error-row INSERT hitting a DB error) must not kill the
                # loop and, through main()'s gather, the whole collector:
                # log it, sleep out the interval, and try again next round.
                LOG.warning("pump.fun read-only cycle failed error_type=%s", type(exc).__name__)
            else:
                LOG.info("pump.fun read-only portfolio cycle complete wallets=%s", count)
            elapsed = asyncio.get_running_loop().time() - started
            await asyncio.sleep(max(5, interval - elapsed))
