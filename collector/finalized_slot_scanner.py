"""Bounded, read-only acquisition of one globally finalized Solana block.

This module deliberately performs no persistence, journal mutation, retries,
slot-range iteration, checkpoint promotion, or worker scheduling. The caller
must charge the shared per-provider RPC budget before invoking it.
"""
from __future__ import annotations

import asyncio
import json
import math
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from .rpc_rate_limit import record_provider_rate_limit, wait_for_provider_slot

from .global_slot_coverage import (
    PROVIDER_OPERATOR_BY_ID,
    advance_finalized_block_lineage,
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
    if (not isinstance(provider, FinalizedRpcProvider)
            or not isinstance(provider.provider_id, str)
            or provider.provider_id not in REVIEWED_BLOCK_PROVIDER_IDS
            or not isinstance(provider.http_url, str)):
        return False
    try:
        parsed = urlsplit(provider.http_url)
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and not parsed.username
        and not parsed.password
        and parsed.fragment == ""
        and (provider.bearer_token is None
             or (isinstance(provider.bearer_token, str)
                 and bool(provider.bearer_token)
                 and "\r" not in provider.bearer_token
                 and "\n" not in provider.bearer_token))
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
            method=method, deadline_seconds=45.0,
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
            or any(not isinstance(program_id, str) or not program_id for program_id in program_ids)
            or isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds) or not 1.0 <= timeout_seconds <= 30.0
            or isinstance(max_response_bytes, bool)
            or not isinstance(max_response_bytes, int)
            or not 1024 <= max_response_bytes <= 32 * 1024 * 1024
            or not isinstance(providers, tuple) or len(providers) != 2
            or any(not _provider_is_valid(item) for item in providers)
            or providers[0].provider_id == providers[1].provider_id
            or PROVIDER_OPERATOR_BY_ID[providers[0].provider_id]
               == PROVIDER_OPERATOR_BY_ID[providers[1].provider_id]
            or (urlsplit(providers[0].http_url).hostname or "").lower().rstrip(".")
               == (urlsplit(providers[1].http_url).hostname or "").lower().rstrip(".")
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


async def _fetch_finalized_slot_list(
    session: aiohttp.ClientSession,
    provider: FinalizedRpcProvider,
    start_slot: int,
    end_slot: int,
    response_cap: int,
) -> dict:
    watermark, error, watermark_bytes, watermark_ms = await _rpc_call(
        session, provider, "getSlot", [{"commitment": "finalized"}], response_cap,
    )
    if error or not isinstance(watermark, int) or isinstance(watermark, bool) or watermark < end_slot:
        return {"provider_id": provider.provider_id, "status": "finalized_watermark_gap",
                "reason": error or "finalized_watermark_below_range_end",
                "finalized_slot": watermark if isinstance(watermark, int) else None}
    slots, error, slots_bytes, slots_ms = await _rpc_call(
        session, provider, "getBlocks",
        [start_slot, end_slot, {"commitment": "finalized"}],
        response_cap,
    )
    if error:
        return {"provider_id": provider.provider_id, "status": "slot_list_unavailable",
                "reason": error, "finalized_slot": watermark,
                "response_bytes": watermark_bytes + slots_bytes,
                "latency_ms": round(watermark_ms + slots_ms, 2)}
    if (not isinstance(slots, list)
            or any(not isinstance(item, int) or isinstance(item, bool)
                   or item < start_slot or item > end_slot for item in slots)
            or slots != sorted(set(slots))):
        return {"provider_id": provider.provider_id, "status": "slot_list_invalid",
                "reason": "slot_list_not_strictly_increasing_or_out_of_range",
                "finalized_slot": watermark}
    return {"provider_id": provider.provider_id, "status": "slot_list_ready",
            "finalized_slot": watermark, "slots": slots,
            "response_bytes": watermark_bytes + slots_bytes,
            "latency_ms": round(watermark_ms + slots_ms, 2)}


async def scan_finalized_range(
    start_slot: int,
    end_slot: int,
    anchor_slot: int,
    anchor_blockhash: str,
    providers: tuple[FinalizedRpcProvider, FinalizedRpcProvider],
    program_ids: set[str],
    *,
    max_produced_blocks: int = 16,
    max_slot_span: int = 256,
    timeout_seconds: float = REQUEST_TIMEOUT_SECONDS,
    max_response_bytes: int = MAX_RESPONSE_BYTES,
) -> dict:
    """Prove a bounded produced-block sequence from a known finalized anchor.

    getBlocks is queried independently from both providers to distinguish
    produced slots from skipped slot numbers. Every produced block is then
    independently fetched and reconciled by scan_finalized_slot. Parent
    linkage proves each skipped interval; a missing block or disagreement
    remains unresolved. No persistence or safe-prefix promotion occurs here.
    """
    if (not isinstance(anchor_slot, int) or isinstance(anchor_slot, bool) or anchor_slot <= 0
            or not isinstance(start_slot, int) or isinstance(start_slot, bool)
            or start_slot != anchor_slot + 1
            or not isinstance(end_slot, int) or isinstance(end_slot, bool)
            or not isinstance(max_slot_span, int) or isinstance(max_slot_span, bool)
            or end_slot < start_slot or end_slot - start_slot + 1 > max_slot_span
            or not isinstance(anchor_blockhash, str) or not anchor_blockhash
            or not isinstance(max_produced_blocks, int) or isinstance(max_produced_blocks, bool)
            or not 1 <= max_produced_blocks <= 32
            or not isinstance(max_slot_span, int) or isinstance(max_slot_span, bool)
            or not 1 <= max_slot_span <= 512
            or not isinstance(providers, tuple) or len(providers) != 2
            or any(not _provider_is_valid(item) for item in providers)
            or providers[0].provider_id == providers[1].provider_id
            or PROVIDER_OPERATOR_BY_ID[providers[0].provider_id]
               == PROVIDER_OPERATOR_BY_ID[providers[1].provider_id]
            or (urlsplit(providers[0].http_url).hostname or "").lower().rstrip(".")
               == (urlsplit(providers[1].http_url).hostname or "").lower().rstrip(".")
            or not isinstance(program_ids, set) or not program_ids
            or any(not isinstance(program_id, str) or not program_id for program_id in program_ids)
            or isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds) or not 1.0 <= timeout_seconds <= 30.0
            or isinstance(max_response_bytes, bool)
            or not isinstance(max_response_bytes, int)
            or not 1024 <= max_response_bytes <= 32 * 1024 * 1024):
        return {"status": "invalid_scan_range", "complete": False}

    response_cap = min(max_response_bytes, 256 * 1024)
    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    connector = aiohttp.TCPConnector(limit=2, limit_per_host=1)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        provider_lists = await asyncio.gather(*(
            _fetch_finalized_slot_list(session, provider, start_slot, end_slot, response_cap)
            for provider in providers
        ))

    if any(item.get("status") != "slot_list_ready" for item in provider_lists):
        return {"status": "finalized_slot_list_gap", "complete": False,
                "start_slot": start_slot, "end_slot": end_slot,
                "providers": provider_lists}
    left, right = provider_lists
    if left["slots"] != right["slots"]:
        return {"status": "provider_slot_list_disagreement", "complete": False,
                "start_slot": start_slot, "end_slot": end_slot,
                "provider_slots": {left["provider_id"]: left["slots"],
                                   right["provider_id"]: right["slots"]}}
    produced_slots = left["slots"]
    if not produced_slots:
        return {"status": "empty_range_without_parent_link_proof", "complete": False,
                "start_slot": start_slot, "end_slot": end_slot,
                "providers": provider_lists}
    if len(produced_slots) > max_produced_blocks:
        return {"status": "produced_block_batch_cap_exceeded", "complete": False,
                "start_slot": start_slot, "end_slot": end_slot,
                "produced_block_count": len(produced_slots),
                "max_produced_blocks": max_produced_blocks}

    blocks = []
    skipped_ranges = []
    previous_slot = anchor_slot
    previous_hash = anchor_blockhash
    for slot in produced_slots:
        evidence = await scan_finalized_slot(
            slot, providers, program_ids,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )
        if evidence.get("status") != "enumerated":
            return {"status": "block_evidence_gap", "complete": False,
                    "failed_slot": slot, "block_evidence": evidence,
                    "verified_blocks": blocks, "skipped_ranges": skipped_ranges}
        lineage = advance_finalized_block_lineage(previous_slot, previous_hash, evidence)
        if not lineage.get("complete"):
            return {"status": "block_lineage_gap", "complete": False,
                    "failed_slot": slot, "lineage": lineage,
                    "verified_blocks": blocks, "skipped_ranges": skipped_ranges}
        if lineage["skipped_slot_count"]:
            skipped_ranges.append({
                "start_slot": lineage["skipped_slot_start"],
                "end_slot": lineage["skipped_slot_end"],
                "before_slot": previous_slot,
                "after_slot": slot,
                "before_blockhash": previous_hash,
                "after_blockhash": evidence["blockhash"],
            })
        if blocks and (
            evidence.get("operator_ids") != blocks[0].get("operator_ids")
            or evidence.get("endpoint_hosts") != blocks[0].get("endpoint_hosts")
        ):
            return {"status": "block_provider_identity_changed_within_range",
                    "complete": False, "failed_slot": slot,
                    "verified_blocks": blocks, "skipped_ranges": skipped_ranges}
        blocks.append(evidence)
        previous_slot = slot
        previous_hash = evidence["blockhash"]

    if previous_slot != end_slot:
        return {"status": "range_end_not_produced_or_parent_linked", "complete": False,
                "start_slot": start_slot, "end_slot": end_slot,
                "last_verified_slot": previous_slot,
                "verified_blocks": blocks, "skipped_ranges": skipped_ranges}

    return {
        "status": "range_enumerated",
        "complete": False,
        "start_slot": start_slot,
        "end_slot": end_slot,
        "anchor_slot": anchor_slot,
        "anchor_blockhash": anchor_blockhash,
        "last_verified_slot": previous_slot,
        "last_verified_blockhash": previous_hash,
        "produced_slots": produced_slots,
        "verified_block_count": len(blocks),
        "verified_blocks": blocks,
        "skipped_ranges": skipped_ranges,
        "block_witness_provider_ids": sorted([providers[0].provider_id, providers[1].provider_id]),
        "block_operator_ids": blocks[0]["operator_ids"],
        "block_endpoint_hosts": blocks[0]["endpoint_hosts"],
        "provider_finalized_slots": {
            left["provider_id"]: left["finalized_slot"],
            right["provider_id"]: right["finalized_slot"],
        },
        "provider_slot_lists": {
            left["provider_id"]: left["slots"],
            right["provider_id"]: right["slots"],
        },
        "persistence_required": True,
    }
