"""Read-only, bounded Jito Block Engine regional latency probes.

This module only calls getTipAccounts. It never signs, builds, or submits
transactions and is suitable for PAPER observability and route-latency research.
"""
from __future__ import annotations

import asyncio
import json
import math
import re
import time
from urllib.parse import urlparse

TIP_ACCOUNTS_METHOD = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "getTipAccounts",
    "params": [],
}
MAX_RESPONSE_BYTES = 64 * 1024
MAX_ENDPOINTS = 8
BASE58_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def parse_jito_region_endpoints(raw: str) -> tuple[str, ...]:
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("jito_region_endpoints_required")
    endpoints = tuple(item.strip() for item in raw.split(",") if item.strip())
    if not 1 <= len(endpoints) <= MAX_ENDPOINTS or len(set(endpoints)) != len(endpoints):
        raise ValueError("jito_region_endpoint_count_or_duplicate_invalid")
    for endpoint in endpoints:
        parsed = urlparse(endpoint)
        host = (parsed.hostname or "").lower()
        allowed_host = (
            host == "mainnet.block-engine.jito.wtf"
            or host.endswith(".mainnet.block-engine.jito.wtf")
        )
        if (
            parsed.scheme != "https"
            or not allowed_host
            or parsed.path not in {"/api/v1/getTipAccounts", "/api/v1/bundles"}
            or parsed.port not in (None, 443)
            or parsed.query
            or parsed.fragment
            or parsed.username
            or parsed.password
        ):
            raise ValueError("jito_region_endpoint_invalid")
    return endpoints


def load_jito_region_probe_config(env=None) -> tuple[bool, tuple[str, ...], float, float]:
    import os

    env = os.environ if env is None else env
    raw_enabled = str(env.get("JITO_REGION_PROBE_ENABLED", "false")).strip().lower()
    if raw_enabled not in {"true", "false", "1", "0"}:
        raise RuntimeError("jito_region_probe_enabled_invalid")
    enabled = raw_enabled in {"true", "1"}
    raw_endpoints = str(env.get("JITO_BLOCK_ENGINE_URLS", "")).strip()
    if not enabled:
        return False, (), 60.0, 1.5
    try:
        endpoints = parse_jito_region_endpoints(raw_endpoints)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    try:
        interval = float(env.get("JITO_REGION_PROBE_INTERVAL_SECONDS", "60"))
        timeout = float(env.get("JITO_REGION_PROBE_TIMEOUT_SECONDS", "1.5"))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("jito_region_probe_timing_invalid") from exc
    if not math.isfinite(interval) or not 30 <= interval <= 600:
        raise RuntimeError("jito_region_probe_interval_out_of_range")
    if not math.isfinite(timeout) or not 0.25 <= timeout <= 5:
        raise RuntimeError("jito_region_probe_timeout_out_of_range")
    return True, endpoints, interval, timeout


async def _probe_one(session, endpoint: str, timeout_seconds: float) -> dict:
    started = time.perf_counter()
    try:
        import aiohttp

        async with session.post(
            endpoint,
            json=TIP_ACCOUNTS_METHOD,
            timeout=aiohttp.ClientTimeout(total=timeout_seconds),
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                return {
                    "endpoint": endpoint, "ok": False, "latency_ms": None,
                    "tip_accounts_count": 0, "error": f"http_{response.status}",
                }
            raw = await response.content.read(MAX_RESPONSE_BYTES + 1)
        if len(raw) > MAX_RESPONSE_BYTES:
            return {
                "endpoint": endpoint, "ok": False, "latency_ms": None,
                "tip_accounts_count": 0, "error": "response_too_large",
            }
        try:
            payload = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return {
                "endpoint": endpoint, "ok": False, "latency_ms": None,
                "tip_accounts_count": 0, "error": "invalid_json",
            }
        accounts = payload.get("result") if isinstance(payload, dict) else None
        if (
            not isinstance(payload, dict)
            or payload.get("jsonrpc") != "2.0"
            or payload.get("id") != 1
            or not isinstance(accounts, list)
            or not 1 <= len(accounts) <= 32
            or any(not isinstance(item, str) or not BASE58_RE.fullmatch(item) for item in accounts)
        ):
            return {
                "endpoint": endpoint, "ok": False, "latency_ms": None,
                "tip_accounts_count": 0, "error": "response_shape_invalid",
            }
        return {
            "endpoint": endpoint,
            "ok": True,
            "latency_ms": round((time.perf_counter() - started) * 1000.0, 3),
            "tip_accounts_count": len(accounts),
            "error": None,
        }
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        return {
            "endpoint": endpoint, "ok": False, "latency_ms": None,
            "tip_accounts_count": 0, "error": type(exc).__name__.lower(),
        }


async def probe_jito_regions(session, endpoints: tuple[str, ...], timeout_seconds: float = 1.5) -> list[dict]:
    """Probe all configured regions concurrently; successful regions sort by RTT."""
    if not isinstance(endpoints, tuple) or not 1 <= len(endpoints) <= MAX_ENDPOINTS:
        raise ValueError("jito_region_endpoints_invalid")
    validated = parse_jito_region_endpoints(",".join(endpoints))
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
        raise ValueError("jito_region_probe_timeout_invalid")
    if not math.isfinite(timeout_seconds) or not 0.25 <= timeout_seconds <= 5:
        raise ValueError("jito_region_probe_timeout_invalid")
    results = await asyncio.gather(*(
        _probe_one(session, endpoint, float(timeout_seconds)) for endpoint in validated
    ))
    return sorted(results, key=lambda row: (
        not row["ok"],
        row["latency_ms"] if row["latency_ms"] is not None else float("inf"),
        row["endpoint"],
    ))
