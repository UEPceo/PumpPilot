"""Bounded, read-only acquisition of one globally finalized Solana block.

This module deliberately performs no persistence, journal mutation, retries,
slot-range iteration, checkpoint promotion, or worker scheduling. The caller
must charge the shared per-provider RPC budget before invoking it.
"""
from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from .rpc_rate_limit import record_provider_rate_limit, wait_for_provider_slot

from .global_slot_coverage import (
    PROVIDER_OPERATOR_BY_ID,
    build_finalized_provider_witness,
    reconcile_finalized_provider_witnesses,
)

MAX_RESPONSE_BYTES = 8 * 1024 * 1024
REQUEST_TIMEOUT_SECONDS = 8.0
MAX_SUPPORTED_TRANSACTION_VERSION = 1
REVIEWED_BLOCK_PROVIDER_IDS = frozenset(PROVIDER_OPERATOR_BY_ID)


@dataclass(frozen=True)
class FinalizedRpcProvider:
    provider_id: str
    http_url: str
    bearer_token: str | None = None


def _provider_is_valid(provider: Any) -> bool:
    if not isinstance(provider, FinalizedRpcProvider):
        return False
    if provider.provider_id not in REVIEWED_BLOCK_PROVIDER_IDS:
        return False
    if not isinstance(provider.http_url, str):
        return False
    parsed = urlsplit(provider.http_url)
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and not parsed.username
        and not parsed.password
        and parsed.query == ""
        and parsed.fragment == ""
    )


async def _rpc_call(
    session: aiohttp.ClientSession,
    provider: FinalizedRpcProvider,
    method: str,
    params: list,
    max_response_bytes: int,
) -> tuple[Any, str | None, int, float]:
    request = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    headers = {"Authorization": f"Bearer {provider.bearer_token}"} if provider.bearer_token else None
    started = time.monotonic()
    try:
        await wait_for_provider_slot(
            provider.provider_id,
            priority="background",
            caller="global_slot_scan",
            method=method,
        )
        async with session.post(provider.http_url, json=request, headers=headers) as response:
            if response.status == 429:
                record_provider_rate_limit(
                    provider.provider_id,
                    response.headers.get("Retry-After"),
                    method=method,
                )
            if response.content_length is not None and response.content_length > max_response_bytes:
                return None, "response_size_cap_exceeded", int(response.content_length), (time.monotonic() - started) * 1000
            chunks: list[bytes] = []
            total = 0
            async for chunk in response.content.iter_chunked(64 * 1024):
                total += len(chunk)
                if total > max_response_bytes:
                    return None, "response_size_cap_exceeded", total, (time.monotonic() - started) * 1000
                chunks.append(chunk)
            elapsed = (time.monotonic() - started) * 1000
            if response.status != 200:
                return None, f"http_{response.status}", total, elapsed
            try:
                payload = json.loads(b"".join(chunks))
            except (TypeError, ValueError):
                return None, "invalid_json", total, elapsed
            if not isinstance(payload, dict) or payload.get("jsonrpc") != "2.0":
                return None, "invalid_rpc_envelope", total, elapsed
            if payload.get("error") is not None:
                error = payload["error"]
                code = error.get("code") if isinstance(error, dict) else "unknown"
                return None, f"rpc_error_{code}", total, elapsed
            if "result" not in payload:
                return None, "missing_result", total, elapsed
            return payload["result"], None, total, elapsed
    except asyncio.TimeoutError:
        return None, "timeout", 0, (time.monotonic() - started) * 1000
    except aiohttp.ClientError as exc:
        return None, type(exc).__name__, 0, (time.monotonic() - started) * 1000


async def _fetch_provider_witness(
    session: aiohttp.ClientSession,
    provider: FinalizedRpcProvider,
    slot: int,
    program_ids: set[str],
    max_response_bytes: int,
) -> dict:
    watermark, error, watermark_bytes, watermark_ms = await _rpc_call(
        session, provider, "getSlot", [{"commitment": "finalized"}], max_response_bytes,
    )
    if error:
        return {
            "provider_id": provider.provider_id,
            "status": "finalized_watermark_unavailable",
            "reason": error,
            "response_bytes": watermark_bytes,
            "latency_ms": round(watermark_ms, 2),
        }
    if not isinstance(watermark, int) or isinstance(watermark, bool) or watermark < slot:
        return {
            "provider_id": provider.provider_id,
            "status": "slot_not_finalized",
            "finalized_slot": watermark if isinstance(watermark, int) else None,
            "response_bytes": watermark_bytes,
            "latency_ms": round(watermark_ms, 2),
        }

    block, error, block_bytes, block_ms = await _rpc_call(
        session,
        provider,
        "getBlock",
        [slot, {
            "commitment": "finalized",
            "encoding": "json",
            "transactionDetails": "full",
            "maxSupportedTransactionVersion": MAX_SUPPORTED_TRANSACTION_VERSION,
            "rewards": False,
        }], max_response_bytes,
    )
    if error or block is None:
        return {
            "provider_id": provider.provider_id,
            "status": "block_unavailable",
            "reason": error or "block_null",
            "finalized_slot": watermark,
            "response_bytes": watermark_bytes + block_bytes,
            "latency_ms": round(watermark_ms + block_ms, 2),
        }
    witness = build_finalized_provider_witness(
        slot, provider.provider_id, provider.http_url, watermark, block, program_ids,
    )
    if witness is None:
        return {
            "provider_id": provider.provider_id,
            "status": "block_shape_or_identity_incomplete",
            "finalized_slot": watermark,
            "response_bytes": watermark_bytes + block_bytes,
            "latency_ms": round(watermark_ms + block_ms, 2),
        }
    return {
        "provider_id": provider.provider_id,
        "status": "witness_ready",
        "witness": witness,
        "response_bytes": watermark_bytes + block_bytes,
        "latency_ms": round(watermark_ms + block_ms, 2),
    }


async def scan_finalized_slot(
    slot: int,
    providers: tuple[FinalizedRpcProvider, FinalizedRpcProvider],
    program_ids: set[str],
    *,
    timeout_seconds: float = REQUEST_TIMEOUT_SECONDS,
    max_response_bytes: int = MAX_RESPONSE_BYTES,
) -> dict:
    """Acquire and reconcile exactly one slot; every uncertainty stays open.

    The caller owns provider-rate grants and durable state transitions. Exactly
    two provider calls are made (one getSlot and one getBlock per provider), with
    at most two HTTP requests in flight. No retries or hidden slot scans occur.
    """
    if (not isinstance(slot, int) or isinstance(slot, bool) or slot <= 0
            or not isinstance(program_ids, set) or not program_ids
            or not isinstance(providers, tuple) or len(providers) != 2
            or any(not _provider_is_valid(item) for item in providers)
            or providers[0].provider_id == providers[1].provider_id
            or PROVIDER_OPERATOR_BY_ID[providers[0].provider_id]
               == PROVIDER_OPERATOR_BY_ID[providers[1].provider_id]
            or urlsplit(providers[0].http_url).hostname == urlsplit(providers[1].http_url).hostname
            or not 1.0 <= timeout_seconds <= 30.0
            or not 1024 <= max_response_bytes <= 32 * 1024 * 1024):
        return {"status": "invalid_scan_request", "complete": False, "slot": slot}

    # Keep the cap configurable for tests, but never allow callers to raise it
    # above the module hard limit.
    response_cap = min(max_response_bytes, MAX_RESPONSE_BYTES)
    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    connector = aiohttp.TCPConnector(limit=2, limit_per_host=1)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        results = await asyncio.gather(*(
            _fetch_provider_witness(session, provider, slot, program_ids, response_cap)
            for provider in providers
        ))

    ready = [item for item in results if item["status"] == "witness_ready"]
    if len(ready) != 2:
        return {
            "status": "provider_witness_gap",
            "complete": False,
            "slot": slot,
            "providers": results,
        }
    reconciled = reconcile_finalized_provider_witnesses(
        [item["witness"] for item in ready],
    )
    return {
        **reconciled,
        "complete": False,
        "providers": [
            {key: value for key, value in item.items() if key != "witness"}
            for item in results
        ],
        "response_bytes": sum(item["response_bytes"] for item in results),
        "latency_ms_max": max(item["latency_ms"] for item in results),
        "response_cap_bytes": response_cap,
        "persistence_required": True,
    }
