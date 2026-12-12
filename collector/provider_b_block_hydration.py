"""Bounded provider-B getBlock hydration helpers.

The caller owns provider selection and the fallback to getTransaction. This
module only extracts an exact, complete transaction view from a block.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import OrderedDict
from typing import Any

LOG = logging.getLogger("pumppilot.collector.block_hydration")

CACHE_TTL_SECONDS = 12.0
CACHE_MAX_BLOCKS = 2
CACHE_MAX_BYTES = 32 * 1024 * 1024
# Parsed Python objects can occupy several times their JSON wire size.
CACHE_MEMORY_EXPANSION_FACTOR = 8
DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024
_READ_CHUNK_BYTES = 64 * 1024

_BLOCK_CACHE: OrderedDict[tuple[str, int], tuple[float, dict[str, Any], int]] = OrderedDict()
_BLOCK_INFLIGHT: dict[tuple[str, int], asyncio.Task] = {}
_BLOCK_LOCK = asyncio.Lock()


def clear_block_cache() -> None:
    """Clear process-local cache; intended for deterministic tests and shutdown."""
    _BLOCK_CACHE.clear()
    _BLOCK_INFLIGHT.clear()


def extract_transaction_from_block(
    block: dict[str, Any], *, slot: int, signature: str,
) -> dict[str, Any] | None:
    """Return one exact signature as getTransaction-shaped data, or fail closed."""
    if (
        not isinstance(block, dict)
        or not isinstance(slot, int)
        or isinstance(slot, bool)
        or slot <= 0
        or not isinstance(signature, str)
        or not signature
    ):
        return None
    transactions = block.get("transactions")
    if not isinstance(transactions, list):
        return None

    matches: list[dict[str, Any]] = []
    for entry in transactions:
        if not isinstance(entry, dict):
            continue
        transaction = entry.get("transaction")
        if not isinstance(transaction, dict):
            continue
        signatures = transaction.get("signatures")
        if isinstance(signatures, list) and signatures and signatures[0] == signature:
            matches.append(entry)
    if len(matches) != 1:
        return None

    entry = matches[0]
    transaction = entry.get("transaction")
    meta = entry.get("meta")
    if not isinstance(transaction, dict) or not isinstance(meta, dict):
        return None
    message = transaction.get("message")
    signatures = transaction.get("signatures")
    if not isinstance(message, dict) or not isinstance(signatures, list) or not signatures:
        return None
    if signatures[0] != signature:
        return None

    required_meta = (
        "fee", "err", "preBalances", "postBalances", "innerInstructions",
        "logMessages", "preTokenBalances", "postTokenBalances",
    )
    if any(key not in meta for key in required_meta):
        return None
    if (
        isinstance(meta.get("fee"), bool)
        or not isinstance(meta.get("fee"), int)
        or not isinstance(meta.get("preBalances"), list)
        or not isinstance(meta.get("postBalances"), list)
        or not isinstance(meta.get("innerInstructions"), (list, type(None)))
        or not isinstance(meta.get("logMessages"), (list, type(None)))
        or not isinstance(meta.get("preTokenBalances"), list)
        or not isinstance(meta.get("postTokenBalances"), list)
    ):
        return None

    # Address-table transactions require loaded addresses to decode account
    # indices correctly. Missing them must trigger getTransaction fallback.
    lookups = message.get("addressTableLookups")
    if lookups and not isinstance(meta.get("loadedAddresses"), dict):
        return None
    if isinstance(meta.get("loadedAddresses"), dict):
        loaded = meta["loadedAddresses"]
        if (
            not isinstance(loaded.get("writable", []), list)
            or not isinstance(loaded.get("readonly", []), list)
        ):
            return None

    version = entry.get("version")
    if version not in (None, "legacy", 0, 1):
        return None

    return {
        "slot": slot,
        "blockTime": block.get("blockTime"),
        "transaction": transaction,
        "meta": meta,
        "signature": signature,
    }


def _cache_bytes() -> int:
    return sum(item[2] for item in _BLOCK_CACHE.values())


async def _read_bounded(response, max_response_bytes: int) -> bytes | None:
    """Read the complete response, but never retain more than cap + 1 bytes."""
    chunks: list[bytes] = []
    total = 0
    while total <= max_response_bytes:
        chunk = await response.content.read(
            min(_READ_CHUNK_BYTES, max_response_bytes + 1 - total)
        )
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)
        total += len(chunk)
    return None


async def _fetch_block(
    session, provider, slot: int, *,
    wait_for_slot, record_rate_limit, attempts: int, timeout_seconds: float,
    max_response_bytes: int, commitment: str,
) -> tuple[dict[str, Any] | None, int]:
    request = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlock",
        "params": [slot, {
            "commitment": commitment,
            "encoding": "json",
            "transactionDetails": "full",
            "rewards": False,
            "maxSupportedTransactionVersion": 1,
        }],
    }
    for attempt in range(attempts):
        delay = min(0.5 * (2 ** attempt), 2.0)
        try:
            await wait_for_slot(provider.provider_id, priority="decode")
            headers = (
                {"Authorization": f"Bearer {provider.bearer_token}"}
                if provider.bearer_token else None
            )
            async with session.post(
                provider.http_url, json=request, headers=headers,
                timeout=timeout_seconds,
            ) as response:
                if response.status in (401, 403):
                    LOG.warning(
                        "getBlock authorization rejected provider=%s status=%s fail_closed=true",
                        provider.provider_id, response.status,
                    )
                    return None, 0
                if response.status == 429 or response.status >= 500:
                    retry_after = response.headers.get("Retry-After")
                    if response.status == 429:
                        delay = record_rate_limit(provider.provider_id, retry_after)
                    if attempt + 1 < attempts:
                        await asyncio.sleep(max(0.0, float(delay)))
                        continue
                    return None, 0
                response.raise_for_status()
                if (
                    response.content_length is not None
                    and response.content_length > max_response_bytes
                ):
                    LOG.warning(
                        "getBlock response cap exceeded provider=%s slot=%s bytes=%s",
                        provider.provider_id, slot, response.content_length,
                    )
                    return None, response.content_length
                raw = await _read_bounded(response, max_response_bytes)
                if raw is None:
                    LOG.warning(
                        "getBlock response cap exceeded provider=%s slot=%s cap_bytes=%s",
                        provider.provider_id, slot, max_response_bytes,
                    )
                    return None, max_response_bytes + 1
                body = json.loads(raw)
                if not isinstance(body, dict):
                    return None, len(raw)
                if body.get("error"):
                    error = body["error"]
                    code = error.get("code") if isinstance(error, dict) else "unknown"
                    LOG.info(
                        "getBlock RPC unavailable provider=%s slot=%s code=%s",
                        provider.provider_id, slot, code,
                    )
                    if attempt + 1 < attempts and code in (-32005, -32004, -32002):
                        await asyncio.sleep(delay)
                        continue
                    return None, len(raw)
                block = body.get("result")
                if not isinstance(block, dict):
                    return None, len(raw)
                return block, len(raw)
        except Exception as exc:
            # Do not leak endpoint URLs, bearer tokens, or exception messages.
            if attempt + 1 < attempts:
                await asyncio.sleep(delay)
                continue
            LOG.info(
                "getBlock transport unavailable provider=%s slot=%s reason=%s",
                provider.provider_id, slot, type(exc).__name__,
            )
            return None, 0
    return None, 0


async def fetch_block_transaction(
    session, provider, signature: str, slot: int, *,
    wait_for_slot, record_rate_limit, attempts: int = 2,
    timeout_seconds: float = 8.0,
    max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    commitment: str = "confirmed",
) -> dict[str, Any] | None:
    """Fetch/cache one slot per provider and return the exact complete transaction."""
    if (
        not isinstance(slot, int) or isinstance(slot, bool) or slot <= 0
        or not isinstance(signature, str) or not signature
        or not isinstance(max_response_bytes, int) or isinstance(max_response_bytes, bool)
        or max_response_bytes <= 0 or max_response_bytes > CACHE_MAX_BYTES
        or not isinstance(attempts, int) or isinstance(attempts, bool) or attempts < 1
    ):
        return None

    cache_key = (provider.provider_id, slot)
    loop = asyncio.get_running_loop()
    async with _BLOCK_LOCK:
        now = loop.time()
        cached = _BLOCK_CACHE.get(cache_key)
        if cached is not None:
            expires, block, _size = cached
            if expires > now:
                _BLOCK_CACHE.move_to_end(cache_key)
                return extract_transaction_from_block(
                    block, slot=slot, signature=signature,
                )
            _BLOCK_CACHE.pop(cache_key, None)

        task = _BLOCK_INFLIGHT.get(cache_key)
        if task is None:
            async def load():
                block, wire_size = await _fetch_block(
                    session, provider, slot, wait_for_slot=wait_for_slot,
                    record_rate_limit=record_rate_limit, attempts=attempts,
                    timeout_seconds=timeout_seconds,
                    max_response_bytes=max_response_bytes, commitment=commitment,
                )
                estimated_memory = wire_size * CACHE_MEMORY_EXPANSION_FACTOR
                if (
                    block is not None
                    and 0 < wire_size <= max_response_bytes
                    and estimated_memory <= CACHE_MAX_BYTES
                ):
                    async with _BLOCK_LOCK:
                        now_inner = loop.time()
                        for key, (expiry, _value, _bytes) in list(_BLOCK_CACHE.items()):
                            if expiry <= now_inner:
                                _BLOCK_CACHE.pop(key, None)
                        while _BLOCK_CACHE and (
                            len(_BLOCK_CACHE) >= CACHE_MAX_BLOCKS
                            or _cache_bytes() + estimated_memory > CACHE_MAX_BYTES
                        ):
                            _BLOCK_CACHE.popitem(last=False)
                        _BLOCK_CACHE[cache_key] = (
                            now_inner + CACHE_TTL_SECONDS, block, estimated_memory,
                        )
                return block

            task = asyncio.create_task(load())
            _BLOCK_INFLIGHT[cache_key] = task

            def cleanup(done: asyncio.Task) -> None:
                if _BLOCK_INFLIGHT.get(cache_key) is done:
                    _BLOCK_INFLIGHT.pop(cache_key, None)

            task.add_done_callback(cleanup)

    block = await asyncio.shield(task)
    return (
        extract_transaction_from_block(block, slot=slot, signature=signature)
        if block else None
    )
