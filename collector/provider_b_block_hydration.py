"""Bounded provider-B ``getBlock`` hydration for the decode path.

Rebuild of draft PR #450 on current main. The draft's core design was sound
(exact-signature extraction, fail-closed metadata validation, bounded cache,
single-flight per slot, fallback to ``getTransaction``), but it predated the
decode-first RPC slot scheduler (#563), the 429 defer-to-retry philosophy and
the raw-payload A/B dispute check, and it carried no metrics. This module
keeps the core and fixes those gaps:

- The extracted view is shaped exactly like a ``getTransaction`` result
  (``slot``/``blockTime``/``transaction``/``meta`` plus ``version`` when the
  block entry carries one). The draft added a ``signature`` key, which would
  make every B view differ from A's raw payload and trigger the Alchemy
  tiebreaker dispute path on every signature.
- One attempt, no inline retry sleep. On 429 or RPC -32005 the shared
  provider cooldown is recorded and the caller falls back to the existing
  ``getTransaction`` path immediately, exactly like the decode path does.
- A short negative cache per slot stops every candidate in a failing slot
  from burning its own heavy ``getBlock`` attempt before falling back.
- The slot wait carries the caller's own decode deadline (hydration audit
  2026-12-28): the first version waited unbounded, so under a saturated
  pacing queue a worker could wait past its deadline here and then queue
  again for ``getTransaction``. A deadline expiry consumes no grant, is
  reported as ``slot_deadline_expired`` and never negative-caches the slot
  (queue pressure is not a failing slot).
- Counters make the feature measurable after deployment: block fetches,
  cache/single-flight serves, distinct slots covered, signatures served,
  estimated ``getTransaction`` calls saved, fallbacks by reason, 429/-32005
  events, response bytes and fetch latency.

The caller owns provider selection (provider B only) and the fallback. This
module never weakens the 2-of-2 quorum: it only changes how provider B's own
view is transported, and any doubt returns ``None``.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

LOG = logging.getLogger("pumppilot.collector.block_hydration")

# Parsed Python objects occupy several times their JSON wire size. The factor
# is deliberately conservative; the byte cap bounds estimated resident memory,
# not wire bytes.
CACHE_MEMORY_EXPANSION_FACTOR = 6
CACHE_MAX_ESTIMATED_BYTES = 48 * 1024 * 1024
_READ_CHUNK_BYTES = 64 * 1024

_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"0", "false", "no", "off", ""}

# (env var, default, minimum, maximum). Fail-closed like decode_config: an
# operator typo must not silently widen memory or response bounds.
_RANGES = {
    "COLLECTOR_PROVIDER_B_BLOCK_MAX_RESPONSE_MB": (16, 1, 32),
    "COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS": (4, 1, 16),
    "COLLECTOR_PROVIDER_B_BLOCK_CACHE_TTL_SECONDS": (30, 1, 300),
    "COLLECTOR_PROVIDER_B_BLOCK_NEGATIVE_CACHE_SECONDS": (5, 0, 60),
}


@dataclass(frozen=True)
class BlockHydrationConfig:
    enabled: bool = False
    max_response_bytes: int = 16 * 1024 * 1024
    cache_max_blocks: int = 4
    cache_ttl_seconds: float = 30.0
    negative_cache_seconds: float = 5.0


def _validated_int(env: Mapping[str, str], name: str) -> int:
    default, minimum, maximum = _RANGES[name]
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw.strip(), 10)
    except ValueError as exc:
        raise ValueError(f"{name.lower()}_invalid") from exc
    if not minimum <= value <= maximum:
        raise ValueError(f"{name.lower()}_out_of_range")
    return value


def load_block_hydration_config(
    env: Mapping[str, str] | None = None,
) -> BlockHydrationConfig:
    """Load provider-B block hydration settings, failing closed.

    Disabled by default. An unrecognised boolean or an out-of-range bound
    raises instead of being clamped, so enabling this on the VPS is always
    the exact configuration the operator wrote.
    """
    source = os.environ if env is None else env
    raw_enabled = str(
        source.get("COLLECTOR_PROVIDER_B_BLOCK_HYDRATION_ENABLED", "")
    ).strip().lower()
    if raw_enabled in _TRUE_VALUES:
        enabled = True
    elif raw_enabled in _FALSE_VALUES:
        enabled = False
    else:
        raise ValueError("collector_provider_b_block_hydration_enabled_invalid")
    return BlockHydrationConfig(
        enabled=enabled,
        max_response_bytes=(
            _validated_int(source, "COLLECTOR_PROVIDER_B_BLOCK_MAX_RESPONSE_MB")
            * 1024 * 1024
        ),
        cache_max_blocks=_validated_int(
            source, "COLLECTOR_PROVIDER_B_BLOCK_CACHE_MAX_BLOCKS"
        ),
        cache_ttl_seconds=float(_validated_int(
            source, "COLLECTOR_PROVIDER_B_BLOCK_CACHE_TTL_SECONDS"
        )),
        negative_cache_seconds=float(_validated_int(
            source, "COLLECTOR_PROVIDER_B_BLOCK_NEGATIVE_CACHE_SECONDS"
        )),
    )


@dataclass
class BlockHydrationMetrics:
    """Window counters, reset by the rpc_capacity diagnostics loop."""

    block_fetches: int = 0
    cache_serves: int = 0
    singleflight_joins: int = 0
    negative_cache_hits: int = 0
    signatures_served: int = 0
    extraction_rejected: int = 0
    http_429_events: int = 0
    rpc_behind_events: int = 0
    oversized_responses: int = 0
    response_bytes_total: int = 0
    fetch_latency_ms_total: float = 0.0
    fetch_latency_ms_max: float = 0.0
    slots_covered: set = field(default_factory=set)
    fallbacks: dict = field(default_factory=dict)

    def record_fallback(self, reason: str) -> None:
        self.fallbacks[reason] = self.fallbacks.get(reason, 0) + 1

    def snapshot(self, reset: bool = False) -> dict:
        # Each served signature avoided one getTransaction call; each block
        # fetch cost one provider slot. The difference is the slot saving
        # estimate for the window (negative while warming up is honest).
        saved = self.signatures_served - self.block_fetches
        result = {
            "block_fetches": self.block_fetches,
            "cache_serves": self.cache_serves,
            "singleflight_joins": self.singleflight_joins,
            "negative_cache_hits": self.negative_cache_hits,
            "signatures_served": self.signatures_served,
            "slots_covered": len(self.slots_covered),
            "get_transaction_calls_saved_estimate": saved,
            "extraction_rejected": self.extraction_rejected,
            "http_429_events": self.http_429_events,
            "rpc_behind_events": self.rpc_behind_events,
            "oversized_responses": self.oversized_responses,
            "response_bytes_total": self.response_bytes_total,
            "fetch_latency_ms_total": round(self.fetch_latency_ms_total, 2),
            "fetch_latency_ms_max": round(self.fetch_latency_ms_max, 2),
            "fallbacks": dict(sorted(self.fallbacks.items())),
        }
        if reset:
            self.__init__()
        return result


METRICS = BlockHydrationMetrics()


def block_hydration_metrics_snapshot(reset: bool = False) -> dict:
    return METRICS.snapshot(reset=reset)


# (provider_id, slot) -> (expires_at, block_time, signature index, est. bytes)
# The index maps signature -> block entry, or None for a duplicated signature
# (ambiguous, always rejected). Indexing once per fetch keeps repeat serves
# O(1) instead of rescanning thousands of entries per candidate.
_BLOCK_CACHE: OrderedDict[tuple[str, int], tuple[float, Any, dict, int]] = OrderedDict()
_BLOCK_INFLIGHT: dict[tuple[str, int], asyncio.Task] = {}
_NEGATIVE_CACHE: dict[tuple[str, int], float] = {}
_BLOCK_LOCK = asyncio.Lock()


def clear_block_cache() -> None:
    """Clear process-local caches; intended for deterministic tests/shutdown."""
    _BLOCK_CACHE.clear()
    _BLOCK_INFLIGHT.clear()
    _NEGATIVE_CACHE.clear()


def _validated_entry_view(
    entry: Any, *, slot: int, block_time: Any, signature: str,
) -> dict[str, Any] | None:
    """Return one block entry as exact getTransaction-shaped data, or None."""
    if not isinstance(entry, dict):
        return None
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

    view: dict[str, Any] = {
        "slot": slot,
        "blockTime": block_time,
        "transaction": transaction,
        "meta": meta,
    }
    if version is not None:
        view["version"] = version
    return view


def _index_block(block: Any, *, slot: int) -> tuple[Any, dict] | None:
    """Validate block-level shape and index entries by first signature."""
    if not isinstance(block, dict):
        return None
    parent_slot = block.get("parentSlot")
    if parent_slot is not None and (
        isinstance(parent_slot, bool)
        or not isinstance(parent_slot, int)
        or not 0 <= parent_slot < slot
    ):
        return None
    transactions = block.get("transactions")
    if not isinstance(transactions, list):
        return None
    index: dict[str, Any] = {}
    for entry in transactions:
        if not isinstance(entry, dict):
            continue
        transaction = entry.get("transaction")
        if not isinstance(transaction, dict):
            continue
        signatures = transaction.get("signatures")
        if not isinstance(signatures, list) or not signatures:
            continue
        signature = signatures[0]
        if not isinstance(signature, str) or not signature:
            continue
        # A duplicated signature is ambiguous evidence: mark it so extraction
        # rejects it instead of picking a winner.
        index[signature] = None if signature in index else entry
    return block.get("blockTime"), index


def extract_transaction_from_block(
    block: dict[str, Any], *, slot: int, signature: str,
) -> dict[str, Any] | None:
    """Return one exact signature as getTransaction-shaped data, or fail closed."""
    if (
        not isinstance(slot, int)
        or isinstance(slot, bool)
        or slot <= 0
        or not isinstance(signature, str)
        or not signature
    ):
        return None
    indexed = _index_block(block, slot=slot)
    if indexed is None:
        return None
    block_time, index = indexed
    entry = index.get(signature)
    if entry is None:
        return None
    return _validated_entry_view(
        entry, slot=slot, block_time=block_time, signature=signature,
    )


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


async def _fetch_block_once(
    session, provider, slot: int, *,
    wait_for_slot, record_rate_limit, timeout_seconds: float,
    max_response_bytes: int, commitment: str,
    deadline_seconds: float | None = None,
) -> tuple[tuple[Any, dict] | None, int, str | None]:
    """One getBlock attempt. Returns ((block_time, index), wire_bytes, reason).

    ``reason`` is None on success and otherwise the fallback reason. There is
    no inline retry: a heavy call that just failed must not burn another
    provider slot while a decode worker waits; the caller falls back to
    getTransaction, whose own 429 handling defers to pending retry.
    """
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
    started: float | None = None
    try:
        # Charged as decode work with its own caller name: this call replaces
        # decode getTransaction calls for the slot, so queueing it as
        # background would stall the decode workers waiting on it behind the
        # 4:1 ratio. slot_coverage's audit getBlock stays background.
        # Bounded by the caller's own slot-wait budget (hydration audit
        # 2026-12-28): an unbounded wait here could hold a decode worker
        # past its deadline and still fall back to a second queue wait in
        # getTransaction, doubling the delay this path exists to remove.
        await wait_for_slot(
            provider.provider_id, priority="decode", caller="decode_get_block",
            deadline_seconds=deadline_seconds,
        )
        METRICS.block_fetches += 1
        # Fetch latency excludes slot-queue wait, which rpc_capacity already
        # reports as avg_slot_wait_seconds for this caller.
        started = time.monotonic()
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
                return None, 0, f"http_{response.status}"
            if response.status == 429:
                cooldown = record_rate_limit(
                    provider.provider_id, response.headers.get("Retry-After"),
                )
                METRICS.http_429_events += 1
                LOG.info(
                    "getBlock rate limited provider=%s slot=%s cooldown=%.2fs fallback=getTransaction",
                    provider.provider_id, slot, cooldown,
                )
                return None, 0, "http_429"
            if response.status >= 500:
                return None, 0, f"http_{response.status}"
            response.raise_for_status()
            if (
                response.content_length is not None
                and response.content_length > max_response_bytes
            ):
                METRICS.oversized_responses += 1
                LOG.warning(
                    "getBlock response cap exceeded provider=%s slot=%s bytes=%s",
                    provider.provider_id, slot, response.content_length,
                )
                return None, int(response.content_length), "oversized"
            raw = await _read_bounded(response, max_response_bytes)
            if raw is None:
                METRICS.oversized_responses += 1
                LOG.warning(
                    "getBlock response cap exceeded provider=%s slot=%s cap_bytes=%s",
                    provider.provider_id, slot, max_response_bytes,
                )
                return None, max_response_bytes + 1, "oversized"
            METRICS.response_bytes_total += len(raw)
            try:
                body = json.loads(raw)
            except ValueError:
                return None, len(raw), "invalid_json"
            if not isinstance(body, dict):
                return None, len(raw), "invalid_envelope"
            if body.get("error"):
                error = body["error"]
                code = error.get("code") if isinstance(error, dict) else "unknown"
                if code == -32005:
                    # Node behind / block not yet available: same shared
                    # cooldown precedent as slot_coverage, then fallback.
                    record_rate_limit(provider.provider_id)
                    METRICS.rpc_behind_events += 1
                LOG.info(
                    "getBlock RPC unavailable provider=%s slot=%s code=%s",
                    provider.provider_id, slot, code,
                )
                return None, len(raw), f"rpc_{code}"
            block = body.get("result")
            if block is None:
                return None, len(raw), "block_null"
            indexed = _index_block(block, slot=slot)
            if indexed is None:
                return None, len(raw), "block_shape_invalid"
            return indexed, len(raw), None
    except asyncio.CancelledError:
        raise
    except TimeoutError as exc:
        if str(exc) == "rpc_slot_deadline_expired":
            # Queue pressure, not a failing slot: no grant was consumed.
            # The caller falls back to getTransaction with its remaining
            # budget, and load() must not negative-cache the slot for it.
            LOG.info(
                "getBlock slot wait deadline expired provider=%s slot=%s "
                "fallback=getTransaction",
                provider.provider_id, slot,
            )
            return None, 0, "slot_deadline_expired"
        LOG.info(
            "getBlock transport unavailable provider=%s slot=%s reason=%s",
            provider.provider_id, slot, type(exc).__name__,
        )
        return None, 0, f"transport_{type(exc).__name__}"
    except Exception as exc:  # noqa: BLE001 - fallback covers every transport fault
        # Do not leak endpoint URLs, bearer tokens, or exception messages.
        LOG.info(
            "getBlock transport unavailable provider=%s slot=%s reason=%s",
            provider.provider_id, slot, type(exc).__name__,
        )
        return None, 0, f"transport_{type(exc).__name__}"
    finally:
        if started is not None:
            latency_ms = (time.monotonic() - started) * 1000.0
            METRICS.fetch_latency_ms_total += latency_ms
            METRICS.fetch_latency_ms_max = max(
                METRICS.fetch_latency_ms_max, latency_ms
            )


async def fetch_block_transaction(
    session, provider, signature: str, slot: int, *,
    wait_for_slot, record_rate_limit,
    config: BlockHydrationConfig,
    timeout_seconds: float = 8.0,
    commitment: str = "confirmed",
    deadline_seconds: float | None = None,
) -> dict[str, Any] | None:
    """Serve one signature from provider B's block view, or return None.

    ``None`` always means "use the existing getTransaction path": disabled
    config, invalid input, negative-cached slot, any RPC/transport failure,
    oversized response, missing/duplicate signature or incomplete metadata.
    """
    if (
        not config.enabled
        or not isinstance(slot, int) or isinstance(slot, bool) or slot <= 0
        or not isinstance(signature, str) or not signature
    ):
        return None

    cache_key = (provider.provider_id, slot)
    loop = asyncio.get_running_loop()
    async with _BLOCK_LOCK:
        now = loop.time()
        cached = _BLOCK_CACHE.get(cache_key)
        if cached is not None:
            expires, block_time, index, _size = cached
            if expires > now:
                _BLOCK_CACHE.move_to_end(cache_key)
                entry = index.get(signature)
                view = (
                    _validated_entry_view(
                        entry, slot=slot, block_time=block_time,
                        signature=signature,
                    )
                    if entry is not None else None
                )
                if view is not None:
                    METRICS.cache_serves += 1
                    METRICS.signatures_served += 1
                    METRICS.slots_covered.add(slot)
                else:
                    METRICS.extraction_rejected += 1
                    METRICS.record_fallback("extraction_rejected")
                return view
            _BLOCK_CACHE.pop(cache_key, None)

        negative_until = _NEGATIVE_CACHE.get(cache_key)
        if negative_until is not None:
            if negative_until > now:
                METRICS.negative_cache_hits += 1
                METRICS.record_fallback("negative_cache")
                return None
            _NEGATIVE_CACHE.pop(cache_key, None)

        task = _BLOCK_INFLIGHT.get(cache_key)
        if task is None:
            async def load():
                indexed, wire_size, reason = await _fetch_block_once(
                    session, provider, slot,
                    wait_for_slot=wait_for_slot,
                    record_rate_limit=record_rate_limit,
                    timeout_seconds=timeout_seconds,
                    max_response_bytes=config.max_response_bytes,
                    commitment=commitment,
                    deadline_seconds=deadline_seconds,
                )
                estimated_memory = wire_size * CACHE_MEMORY_EXPANSION_FACTOR
                async with _BLOCK_LOCK:
                    now_inner = loop.time()
                    if (
                        indexed is not None
                        and 0 < wire_size <= config.max_response_bytes
                        and estimated_memory <= CACHE_MAX_ESTIMATED_BYTES
                    ):
                        for key, (expiry, _bt, _idx, _bytes) in list(
                            _BLOCK_CACHE.items()
                        ):
                            if expiry <= now_inner:
                                _BLOCK_CACHE.pop(key, None)
                        while _BLOCK_CACHE and (
                            len(_BLOCK_CACHE) >= config.cache_max_blocks
                            or sum(item[3] for item in _BLOCK_CACHE.values())
                            + estimated_memory > CACHE_MAX_ESTIMATED_BYTES
                        ):
                            _BLOCK_CACHE.popitem(last=False)
                        block_time, index = indexed
                        _BLOCK_CACHE[cache_key] = (
                            now_inner + config.cache_ttl_seconds,
                            block_time, index, estimated_memory,
                        )
                    elif indexed is None and reason != "slot_deadline_expired" \
                            and config.negative_cache_seconds > 0:
                        # One failing slot must not make every candidate in
                        # it burn a heavy getBlock attempt before fallback.
                        # A slot-deadline expiry is queue pressure, not a
                        # failing slot, so it never lands here.
                        _NEGATIVE_CACHE[cache_key] = (
                            now_inner + config.negative_cache_seconds
                        )
                return indexed, reason

            task = asyncio.create_task(load())
            _BLOCK_INFLIGHT[cache_key] = task

            def cleanup(done: asyncio.Task) -> None:
                if _BLOCK_INFLIGHT.get(cache_key) is done:
                    _BLOCK_INFLIGHT.pop(cache_key, None)

            task.add_done_callback(cleanup)
        else:
            METRICS.singleflight_joins += 1

    indexed, reason = await asyncio.shield(task)
    if indexed is None:
        METRICS.record_fallback(reason or "unknown")
        return None
    block_time, index = indexed
    entry = index.get(signature)
    view = (
        _validated_entry_view(
            entry, slot=slot, block_time=block_time, signature=signature,
        )
        if entry is not None else None
    )
    if view is not None:
        METRICS.signatures_served += 1
        METRICS.slots_covered.add(slot)
    else:
        METRICS.extraction_rejected += 1
        METRICS.record_fallback("extraction_rejected")
    return view
