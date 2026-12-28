"""Bounded, read-only discovery clients for official Solana LP data APIs.

Prepared by ChatGPT (OpenAI) for PumpPilot PR #764, 2026-12-27.

These clients only issue GET requests and return provider payloads with source
metadata. They do not sign, build, simulate, or broadcast transactions. The
returned indexed data is NOT proof of on-chain pool identity; adapters must
verify pool/program/mint accounts against trusted Solana RPC before setting
PoolObservation.identity_verified=True.
"""
from __future__ import annotations

from dataclasses import dataclass
from time import monotonic, sleep, time
from threading import Lock
from typing import Callable, Mapping, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
import json


MAX_RESPONSE_BYTES = 2 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 8.0
_MIN_INTERVAL_SECONDS = 0.5

_BASES = {
    "raydium": "https://api-v3.raydium.io",
    "meteora_dlmm": "https://dlmm.datapi.meteora.ag",
    "meteora_damm_v2": "https://damm-v2.datapi.meteora.ag",
    "orca": "https://api.orca.so/v2/solana",
}
_HOST_LOCK = Lock()
_LAST_REQUEST: dict[str, float] = {}


class LiquiditySourceError(RuntimeError):
    """Base error for a read-only pool data provider."""


class SourceRateLimited(LiquiditySourceError):
    """Provider returned HTTP 429; caller must back off."""


class SourceUnavailable(LiquiditySourceError):
    """Provider could not be reached or returned a server error."""


class InvalidSourcePayload(LiquiditySourceError):
    """Provider response did not match the documented response envelope."""


@dataclass(frozen=True)
class SourcePage:
    provider: str
    endpoint: str
    fetched_at_ms: int
    records: tuple[dict, ...]
    next_cursor: Optional[str]
    raw_payload: dict


def _throttle(provider: str, min_interval_seconds: float) -> None:
    if min_interval_seconds < 0:
        raise ValueError("min_interval_seconds cannot be negative")
    # Serialize requests per provider so concurrent workers cannot bypass the
    # local minimum interval. The wait is bounded by the configured interval.
    with _HOST_LOCK:
        now = monotonic()
        previous = _LAST_REQUEST.get(provider)
        if previous is not None:
            wait = min_interval_seconds - (now - previous)
            if wait > 0:
                sleep(wait)
        _LAST_REQUEST[provider] = monotonic()


def _read_json(
    provider: str,
    path: str,
    params: Mapping[str, object],
    *,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    max_response_bytes: int = MAX_RESPONSE_BYTES,
    transport: Callable = urlopen,
) -> tuple[str, dict]:
    if provider not in _BASES:
        raise ValueError("unsupported liquidity data provider")
    if not path.startswith("/") or "://" in path or ".." in path:
        raise ValueError("provider path must be a fixed relative API path")
    if not (0 < timeout_seconds <= 30):
        raise ValueError("timeout_seconds must be in (0, 30]")
    if not (1024 <= max_response_bytes <= 10 * 1024 * 1024):
        raise ValueError("max_response_bytes is outside the safe bound")
    query = urlencode({key: value for key, value in params.items() if value is not None})
    url = _BASES[provider] + path + (("?" + query) if query else "")
    request = Request(url, headers={
        "Accept": "application/json",
        "User-Agent": "PumpPilot-LiquidityHub/0.1 (+read-only)",
    }, method="GET")
    _throttle(provider, _MIN_INTERVAL_SECONDS)
    try:
        with transport(request, timeout=timeout_seconds) as response:
            # urllib follows redirects by default. Keep the final origin pinned
            # to the provider host so an upstream redirect cannot turn this
            # fixed-source client into an arbitrary outbound fetcher.
            final_url = getattr(response, "geturl", lambda: url)()
            expected = urlsplit(url)
            actual = urlsplit(final_url)
            if actual.scheme != "https" or actual.netloc != expected.netloc:
                raise InvalidSourcePayload(f"{provider} redirected outside its pinned HTTPS origin")
            status = getattr(response, "status", 200)
            if status == 429:
                raise SourceRateLimited(f"{provider} rate limited the request")
            if status >= 500:
                raise SourceUnavailable(f"{provider} returned HTTP {status}")
            if status < 200 or status >= 300:
                raise LiquiditySourceError(f"{provider} returned HTTP {status}")
            body = response.read(max_response_bytes + 1)
    except HTTPError as exc:
        if exc.code == 429:
            raise SourceRateLimited(f"{provider} rate limited the request") from None
        if exc.code >= 500:
            raise SourceUnavailable(f"{provider} returned HTTP {exc.code}") from None
        raise LiquiditySourceError(f"{provider} returned HTTP {exc.code}") from None
    except (URLError, TimeoutError, OSError) as exc:
        raise SourceUnavailable(f"{provider} request failed: {type(exc).__name__}") from None
    if len(body) > max_response_bytes:
        raise InvalidSourcePayload(f"{provider} response exceeded the size limit")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise InvalidSourcePayload(f"{provider} returned invalid JSON") from None
    if not isinstance(payload, dict):
        raise InvalidSourcePayload(f"{provider} response root must be an object")
    return url, payload


def _page(provider: str, endpoint: str, payload: dict, fetched_at_ms: int) -> SourcePage:
    if provider == "raydium":
        if payload.get("success") is not True:
            raise InvalidSourcePayload("Raydium API v3 response is not successful")
        data = payload.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise InvalidSourcePayload("Raydium list-v2 data envelope is malformed")
        records = data["data"]
        cursor = data.get("nextPageId")
    elif provider in ("meteora_dlmm", "meteora_damm_v2"):
        records = payload.get("data")
        if not isinstance(records, list):
            raise InvalidSourcePayload(f"{provider} pool data must be an array")
        cursor = payload.get("next_page") or payload.get("nextPage") or None
        if cursor is None:
            current_page = payload.get("current_page")
            pages = payload.get("pages")
            if (isinstance(current_page, int) and not isinstance(current_page, bool)
                    and isinstance(pages, int) and not isinstance(pages, bool)
                    and current_page < pages):
                cursor = str(current_page + 1)
    elif provider == "orca":
        records = payload.get("data")
        meta = payload.get("meta")
        if not isinstance(records, list) or not isinstance(meta, dict):
            raise InvalidSourcePayload("Orca API response envelope is malformed")
        cursor = meta.get("next")
    else:
        raise ValueError("unsupported liquidity data provider")
    if any(not isinstance(record, dict) for record in records):
        raise InvalidSourcePayload(f"{provider} returned a non-object pool record")
    if cursor is not None and not isinstance(cursor, str):
        raise InvalidSourcePayload(f"{provider} returned an invalid pagination cursor")
    return SourcePage(
        provider=provider, endpoint=endpoint, fetched_at_ms=fetched_at_ms,
        records=tuple(records), next_cursor=cursor, raw_payload=payload,
    )


def fetch_pool_page(
    provider: str,
    *,
    page_size: int = 100,
    cursor: Optional[str] = None,
    min_tvl_usd: Optional[int] = None,
    transport: Callable = urlopen,
) -> SourcePage:
    """Fetch one bounded page from an official public read API.

    Pagination is intentionally caller-driven: this function never crawls an
    unbounded provider catalogue. No returned field is treated as on-chain
    identity proof. Use a separate dual-RPC account verifier before ranking.
    """
    if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 1000:
        raise ValueError("page_size must be an integer in [1, 1000]")
    if min_tvl_usd is not None and (
        isinstance(min_tvl_usd, bool) or not isinstance(min_tvl_usd, int) or min_tvl_usd < 0
    ):
        raise ValueError("min_tvl_usd must be a non-negative integer")
    if cursor is not None and (not isinstance(cursor, str) or len(cursor) > 2048):
        raise ValueError("cursor must be a string of at most 2048 characters")

    if provider == "raydium":
        endpoint = "/pools/info/list-v2"
        params = {
            "size": page_size, "nextPageId": cursor,
            "sortField": "liquidity", "sortType": "desc",
        }
    elif provider in ("meteora_dlmm", "meteora_damm_v2"):
        endpoint = "/pools"
        params = {
            "page": int(cursor) if cursor is not None and cursor.isdigit() else 1,
            "page_size": page_size, "sort_by": "tvl:desc",
            "filter_by": f"tvl>={min_tvl_usd}" if min_tvl_usd is not None else None,
        }
        if cursor is not None and not cursor.isdigit():
            raise ValueError("Meteora cursor must be a numeric page number")
    elif provider == "orca":
        endpoint = "/pools"
        params = {
            "size": page_size, "next": cursor, "sortBy": "tvl",
            "sortDirection": "desc", "stats": "24h,7d",
            "minTvl": min_tvl_usd,
        }
    else:
        raise ValueError("unsupported liquidity data provider")

    url, payload = _read_json(provider, endpoint, params, transport=transport)
    return _page(provider, url, payload, int(time() * 1000))
