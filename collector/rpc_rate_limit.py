"""Shared per-provider HTTP RPC pacing and 429 cooldown.

All collector subsystems use the same limiter so independent observers cannot
accidentally multiply the request rate against one provider. Provider quorum
requirements remain unchanged.

Traffic classes
---------------
The limiter does not raise the total rate: one slot per provider per
``COLLECTOR_RPC_MIN_INTERVAL_SECONDS`` regardless of class. It only orders
access to that slot:

- ``"decode"`` — ``getTransaction`` hydration (live intake and pending retry).
  Decode is the bottleneck for learning signal: every signature needs one slot
  per provider, and background loops (curves, fees, mint/holder evidence,
  Jupiter mint checks) can otherwise saturate the shared budget (~39 of 40
  calls/min/provider at full tilt) and starve it.
- ``"background"`` — everything else. A background caller defers while a
  decode caller is waiting, up to
  ``COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS`` (default 5 s), then takes
  the next slot anyway so background work cannot starve under sustained
  decode load.
"""
from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from urllib.parse import urlparse

# Code defaults match the deployed Compose/.env.example values, so running
# outside Compose can never silently multiply the request rate against free
# providers (previously 1.0 s / 30 s here vs 1.5 s / 60 s deployed).
DEFAULT_MIN_INTERVAL_SECONDS = 1.5
DEFAULT_429_COOLDOWN_SECONDS = 60.0
DEFAULT_BACKGROUND_MAX_DEFER_SECONDS = 5.0

DECODE_PRIORITY = "decode"
BACKGROUND_PRIORITY = "background"
PRIORITIES = frozenset({DECODE_PRIORITY, BACKGROUND_PRIORITY})
DEFAULT_PRIORITY = BACKGROUND_PRIORITY


@dataclass
class ProviderRateState:
    lock: asyncio.Lock
    next_request_at: float = 0.0
    cooldown_until: float = 0.0
    # Decode callers currently waiting for (or holding) a slot. Background
    # callers check this counter without holding the lock so a decode caller
    # that is queued behind background work still jumps the queue.
    decode_waiters: int = 0
    slot_grants: int = 0
    decode_slot_grants: int = 0
    background_slot_grants: int = 0
    slot_wait_seconds_total: float = 0.0
    # Observational count of HTTP 429 responses recorded for this provider;
    # the evidence required before anyone lowers pacing. Reset with the
    # other slot counters by the diagnostics snapshot.
    rate_limit_429_events: int = 0


_PROVIDER_RATE_STATES: dict[str, ProviderRateState] = {}


def _provider_rate_state(provider_id: str) -> ProviderRateState:
    state = _PROVIDER_RATE_STATES.get(provider_id)
    if state is None:
        state = ProviderRateState(asyncio.Lock())
        _PROVIDER_RATE_STATES[provider_id] = state
    return state


def provider_id_for_url(url: str) -> str:
    """Resolve configured provider identity; use hostname only for unknown endpoints."""
    for suffix in ("A", "B", "C"):
        configured = os.getenv(f"SOLANA_PROVIDER_{suffix}_HTTP", "").strip()
        if configured and configured == url:
            return os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", suffix.lower()).strip() or suffix.lower()
    return urlparse(url).hostname or "unknown-provider"


def _minimum_interval_seconds(provider_id: str) -> float:
    """Resolve an optional per-provider interval, falling back to the shared default."""
    suffix = next((item for item in ("A", "B", "C")
                   if os.getenv(f"SOLANA_PROVIDER_{item}_ID", "").strip() == provider_id), None)
    raw = os.getenv(f"COLLECTOR_RPC_MIN_INTERVAL_SECONDS_{suffix}") if suffix else None
    if raw is None:
        raw = os.getenv("COLLECTOR_RPC_MIN_INTERVAL_SECONDS",
                        str(DEFAULT_MIN_INTERVAL_SECONDS))
    try:
        interval = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_min_interval_invalid") from exc
    if not 0.05 <= interval <= 60.0:
        raise ValueError("rpc_min_interval_out_of_range")
    return interval


def _429_cooldown_seconds() -> float:
    raw = os.getenv("COLLECTOR_RPC_429_COOLDOWN_SECONDS",
                    str(DEFAULT_429_COOLDOWN_SECONDS))
    try:
        delay = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_429_cooldown_invalid") from exc
    if not 1.0 <= delay <= 3600.0:
        raise ValueError("rpc_429_cooldown_out_of_range")
    return delay


def _background_max_defer_seconds() -> float:
    raw = os.getenv("COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS",
                    str(DEFAULT_BACKGROUND_MAX_DEFER_SECONDS))
    try:
        defer = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("rpc_background_max_defer_invalid") from exc
    if not 0.0 <= defer <= 60.0:
        raise ValueError("rpc_background_max_defer_out_of_range")
    return defer


def validate_provider_rate_limit_config() -> None:
    """Validate shared and configured A/B/C pacing values before tasks start."""
    _minimum_interval_seconds("__unconfigured_provider__")
    for suffix in ("A", "B", "C"):
        provider_id = os.getenv(f"SOLANA_PROVIDER_{suffix}_ID", "").strip()
        if provider_id:
            _minimum_interval_seconds(provider_id)
    _429_cooldown_seconds()
    _background_max_defer_seconds()


def provider_rate_metrics_snapshot(reset: bool = False) -> list[dict]:
    """Return bounded in-memory slot/wait counters for periodic diagnostics."""
    now = asyncio.get_running_loop().time()
    result = []
    for provider_id, state in sorted(_PROVIDER_RATE_STATES.items()):
        interval = _minimum_interval_seconds(provider_id)
        result.append({
            "provider_id": provider_id,
            "slot_grants": state.slot_grants,
            "decode_slot_grants": state.decode_slot_grants,
            "background_slot_grants": state.background_slot_grants,
            "slot_wait_seconds_total": round(state.slot_wait_seconds_total, 3),
            "decode_waiters": state.decode_waiters,
            "cooldown_remaining_seconds": round(max(0.0, state.cooldown_until - now), 2),
            "minimum_interval_seconds": interval,
            "rate_limit_429_events": state.rate_limit_429_events,
        })
        if reset:
            state.slot_grants = 0
            state.decode_slot_grants = 0
            state.background_slot_grants = 0
            state.slot_wait_seconds_total = 0.0
            state.rate_limit_429_events = 0
    return result



async def wait_for_provider_slot(provider_id: str, priority: str = DEFAULT_PRIORITY) -> None:
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    if priority not in PRIORITIES:
        raise ValueError("rpc_priority_unknown")
    state = _provider_rate_state(provider_id)
    loop = asyncio.get_running_loop()
    requested_at = loop.time()
    if priority == DECODE_PRIORITY:
        state.decode_waiters += 1
    try:
        if priority == BACKGROUND_PRIORITY:
            # Defer to a waiting decode caller instead of consuming the next
            # slot. The cap keeps background work moving when decode load is
            # sustained; the interval itself is still honoured below.
            defer_deadline = loop.time() + _background_max_defer_seconds()
            while state.decode_waiters > 0 and loop.time() < defer_deadline:
                await asyncio.sleep(0.02)
        async with state.lock:
            # Re-check after sleeping: another concurrent request may receive a 429
            # while this task is waiting for its ordinary inter-request interval.
            while True:
                wait = max(state.next_request_at, state.cooldown_until) - loop.time()
                if wait <= 0:
                    break
                await asyncio.sleep(wait)
            interval = _minimum_interval_seconds(provider_id)
            state.next_request_at = loop.time() + interval
            state.slot_grants += 1
            state.slot_wait_seconds_total += max(0.0, loop.time() - requested_at)
            if priority == DECODE_PRIORITY:
                state.decode_slot_grants += 1
            else:
                state.background_slot_grants += 1
    finally:
        if priority == DECODE_PRIORITY:
            state.decode_waiters -= 1


def record_provider_rate_limit(provider_id: str, retry_after: str | None = None) -> float:
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    delay = _429_cooldown_seconds()
    if retry_after:
        try:
            delay = max(delay, min(300.0, float(retry_after)))
        except (TypeError, ValueError):
            pass
    state = _provider_rate_state(provider_id)
    state.rate_limit_429_events += 1
    state.cooldown_until = max(
        state.cooldown_until, asyncio.get_running_loop().time() + delay,
    )
    return delay


async def wait_for_rpc_url(url: str, priority: str = DEFAULT_PRIORITY) -> str:
    provider_id = provider_id_for_url(url)
    await wait_for_provider_slot(provider_id, priority=priority)
    return provider_id


def record_rpc_rate_limit(url: str, retry_after: str | None = None) -> float:
    return record_provider_rate_limit(provider_id_for_url(url), retry_after)


def reset_provider_rate_limits_for_tests() -> None:
    _PROVIDER_RATE_STATES.clear()
