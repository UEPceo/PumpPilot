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


def _background_max_defer_seconds() -> float:
    try:
        return max(0.0, float(os.getenv("COLLECTOR_RPC_BACKGROUND_MAX_DEFER_SECONDS", "5.0")))
    except (TypeError, ValueError):
        return 5.0


async def wait_for_provider_slot(provider_id: str, priority: str = DEFAULT_PRIORITY) -> None:
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    if priority not in PRIORITIES:
        raise ValueError("rpc_priority_unknown")
    state = _provider_rate_state(provider_id)
    loop = asyncio.get_running_loop()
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
            try:
                interval = max(0.05, float(os.getenv("COLLECTOR_RPC_MIN_INTERVAL_SECONDS", "1.0")))
            except (TypeError, ValueError):
                interval = 1.0
            state.next_request_at = loop.time() + interval
    finally:
        if priority == DECODE_PRIORITY:
            state.decode_waiters -= 1


def record_provider_rate_limit(provider_id: str, retry_after: str | None = None) -> float:
    if not provider_id:
        raise ValueError("rpc_provider_id_required")
    try:
        delay = max(1.0, float(os.getenv("COLLECTOR_RPC_429_COOLDOWN_SECONDS", "30")))
    except (TypeError, ValueError):
        delay = 30.0
    if retry_after:
        try:
            delay = max(delay, min(300.0, float(retry_after)))
        except (TypeError, ValueError):
            pass
    state = _provider_rate_state(provider_id)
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
