"""Executable sell depth as a multiple of the intended paper position.

The Rust gates require sell_depth_to_position_ratio. Missing values block review.
A ratio below 1 blocks as low exit depth, and a ratio below 2 also blocks
(launch behaviour treats it as LowExitDepth; rug-pull treats it as high severity).
Strategy exitability separately requires the ratio to be at least 2.

This module measures the largest of 1x, 2x, 3x and 5x whose live Jupiter sell
quote stays inside the engine's route-impact cap of 2 percentage points
(paper_snapshot route_impact_exceeds_limit / paper_exit_quote_model_eligible).
When a quote has no impact, the round-trip loss versus that multiple of the
position is used instead, with the same 2 percent cap. Nothing is inferred from
displayed liquidity, and the result is never larger than a size that was quoted.
"""
from __future__ import annotations

import asyncio
import os
import logging
import time
from decimal import Decimal, InvalidOperation, ROUND_DOWN

import aiohttp

from .jupiter_gateway import PRIORITY_LADDER, JupiterGateway, JupiterRateLimited
from .jupiter_route_quotes import (
    JUPITER_PAIR_LOCK, SOL_MINT, fetch_order_quote, wait_for_jupiter_request_turn,
)

_gateway: JupiterGateway | None = None
LOG = logging.getLogger("pumppilot.sell_depth")

# Engine route-impact cap, in percentage points. Distinct from the depth
# multiple of 2 that the entry gates require.
MAX_ROUTE_IMPACT_PCT = Decimal("2")
DEPTH_MULTIPLES = (1, 2, 3, 5)
MIN_SUCCESSFUL_SIZES = 2
# One Jupiter interval is 2.1s keyless. A 1x buy plus four sells cannot finish
# inside the single-quote 3s budget, so the batch is void once it is older
# than the time those spaced calls actually need.
DEPTH_BATCH_MAX_MS = 15_000
# Cache TTL aligned with the 45 s refire throttle (2026-12-22):
# at 10 s the cached ratio was usable only ~10/56 s of each refire
# cycle, so a hot Jupiter mint usually presented depth=None at
# envelope time although a ladder had just been paid for. 55 s
# (raised from 40 s, 2026-12-22 batch 2) covers the full refire
# cycle plus the ~11 s ladder itself, so depth duty cycle is
# continuous instead of expiring before the next ladder can land;
# it is still well inside the 120 s component freshness the gate
# enforces, and the fresh size-specific exit quote remains a
# separate requirement; no threshold changes. Fewer ladders are
# fired, so Jupiter free-tier pacing is unchanged or lighter.
CACHE_TTL_MS = 55_000
# Evidence age bound for a completed ladder batch. DEPTH_BATCH_MAX_MS
# bounds the fetch span (legs must be near-simultaneous); reusing it
# as the evidence age made the cache unusable after 15 s, so depth
# duty cycle was ~15/45 s despite a paid ladder (2026-12-22).
# 55 s stays inside the 120 s component freshness; the fresh
# size-specific exit quote (<=3 s) is a separate gate.
DEPTH_EVIDENCE_MAX_AGE_MS = CACHE_TTL_MS
# A ladder is five paced Jupiter requests: at the keyless 2.1 s interval it
# needs ~10.5 s of pacing alone, and JUPITER_PAIR_LOCK serializes ladders
# globally, so provider throughput is roughly one mint per ladder duration
# no matter how many envelopes ask. The evidence handler used to await the
# ladder unbounded while holding the cache lock across the whole fetch:
# with 20 candidates per daemon cycle at concurrency 4, envelopes queued
# behind each other's ladders, blew the daemon's 15 s client budget, and
# degraded every candidate (prefetch ~77 s/cycle, 2026-12-16/17). Depth
# evidence is fail-closed when missing (ratio None blocks entry), so the
# wait is bounded instead: at most MAX_LADDERS_IN_SYSTEM fetches exist at
# once (one running, one queued on the pair lock), further mints return
# None immediately, and a waiter that hits its deadline leaves the fetch
# running in the background to populate the cache. Nothing is inferred;
# a mint either has fresh quoted depth or it does not.
# One ladder at a time: two concurrent ladders interleave legs at
# ~4.2 s spacing, exceed DEPTH_BATCH_MAX_MS and abort after burning
# turns without a ratio (2026-12-17 budget trace).
MAX_LADDERS_IN_SYSTEM = 1
# Re-fire throttle per mint+size: cache expiry alone re-fired a
# 5-turn ladder every ~18-21 s/mint (~30 turns/min for hot=2,
# saturating the 28.6/min keyless gateway). One ladder/min/mint
# costs 10 turns/min and leaves room for route/entry turns.
LADDER_MIN_REFIRE_SECONDS = 45.0
LADDER_FETCH_TIMEOUT_SECONDS = 25.0
DEFAULT_LADDER_WAIT_SECONDS = 12.0
# 2026-12-17 follow-up: with the wait merely bounded by the envelope
# budget (~13.5 s), every batch of four envelopes still waited the full
# budget for the two admitted ladders, so prefetch stayed ~65 s/cycle
# (5 batches x ~13.5 s) although ready=true and every other section was
# sub-second. Keyless throughput is ~1 ladder per 11 s; asking 20
# candidates per cycle to wait for it spends the cycle, not the grifo.
# The envelope now waits at most LADDER_WAIT_CAP_SECONDS; the fetch
# continues in the background and populates the cache, so a candidate
# that stays in the queue gets fresh depth on a later cycle without any
# cycle paying ladder latency. Mints beyond admission register bounded
# interest instead of being dropped: the candidate queue is ordered by
# preselection_score DESC and the daemon prefetches in that order, so
# FIFO interest is score prioritisation -- the best candidates get the
# scarce ladders first. Interest expires quickly; a mint that left the
# queue must not consume Jupiter pacing. Missing depth stays missing
# (ratio None blocks entry); nothing is inferred or reused stale.
LADDER_WAIT_CAP_SECONDS = 2.0
MAX_PENDING_INTEREST = 8
PENDING_INTEREST_TTL_SECONDS = 30.0

_cache: dict[tuple, tuple[int, list | None]] = {}
_cache_lock = asyncio.Lock()
_inflight: dict[tuple, asyncio.Task] = {}
# key -> (mint, position_lamports, enqueued_monotonic, request_now_ms)
_pending: dict[tuple, tuple[str, int, float, int]] = {}
_last_ladder_started: dict[tuple, float] = {}
_stats: dict[str, int] = {}


def _bump(name: str) -> None:
    _stats[name] = _stats.get(name, 0) + 1


def ladder_stats() -> dict[str, int]:
    return dict(_stats)


def clear_depth_cache() -> None:
    _cache.clear()
    _inflight.clear()
    _pending.clear()
    _last_ladder_started.clear()
    _stats.clear()


def cached_sell_depth_ratio(mint: str, position_lamports: int,
                            now_ms: int) -> float | None:
    """Fresh cached ladder ratio without spending a turn (batch 21).

    Venue selection judges the complete tuple: Jupiter with no
    cached ladder depth must not mask a curve/PumpSwap tuple
    whose depth is deterministic from quorum reserves.
    """
    hit, aged = _cached_ladder((mint, position_lamports), now_ms)
    if not hit or not aged:
        return None
    return executable_sell_depth_ratio(aged)


def intended_position_lamports(risk: dict | None) -> int | None:
    """Paper size from account risk, before the unknown round-trip cost haircut.

    Omitting the cost term makes the probed position slightly larger than the
    engine's final size, so depth is measured against a harder target.
    """
    if not isinstance(risk, dict):
        return None
    try:
        equity = Decimal(str(risk["equity_sol"]))
        risk_fraction = Decimal(str(risk["risk_fraction"]))
        stop = Decimal(str(risk["stop_distance_fraction"]))
        max_position = Decimal(str(risk["max_position_sol"]))
        current = Decimal(str(risk["current_exposure_sol"]))
        max_exposure = Decimal(str(risk["max_exposure_sol"]))
    except (KeyError, InvalidOperation, ValueError, TypeError):
        return None
    if not all(value.is_finite() for value in (
        equity, risk_fraction, stop, max_position, current, max_exposure,
    )):
        return None
    if equity <= 0 or risk_fraction <= 0 or stop <= 0 or max_position <= 0:
        return None
    if current < 0 or max_exposure <= current:
        return None
    # Probe depth at the size an entry would actually take: research
    # sizing caps risk_fraction at 0.001 and the quote/notional size is
    # PAPER_QUOTE_SIZE_SOL (0.03 default, calibration 30 trades/1 SOL).
    # Probing the uncapped account formula measured depth against ~11x
    # the real position and rejected candidates on ratio alone.
    quote_cap = Decimal(os.getenv("PAPER_QUOTE_SIZE_SOL", "0.03"))
    size = min(
        equity * min(risk_fraction, Decimal("0.001")) / stop,
        max_position, max_exposure - current, quote_cap,
    )
    if size <= 0:
        return None
    lamports = int((size * Decimal(1_000_000_000)).to_integral_value(rounding=ROUND_DOWN))
    return lamports if lamports > 0 else None


def _impact_pct(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not number.is_finite() or number < -100 or number > 100:
        return None
    return number


def _within_impact_limit(quote: dict, limit: Decimal) -> bool:
    impact = _impact_pct(quote.get("sell_impact_pct"))
    if impact is not None:
        return abs(impact) <= limit
    try:
        buy_in = Decimal(str(quote.get("buy_in_lamports")))
        sell_out = Decimal(str(quote.get("sell_out_lamports")))
    except (InvalidOperation, ValueError, TypeError):
        return False
    if not buy_in.is_finite() or not sell_out.is_finite() or buy_in <= 0 or sell_out < 0:
        return False
    loss_pct = max(Decimal(0), (buy_in - sell_out) / buy_in * Decimal(100))
    return loss_pct <= limit


def executable_sell_depth_ratio(quotes, *, max_age_ms: int = DEPTH_EVIDENCE_MAX_AGE_MS) -> float | None:
    """Largest quoted multiple inside the impact cap, or 0 when none qualify.

    Returns None when fewer than two sizes succeeded, any successful size is
    stale, or the batch did not actually quote the size it would report.
    """
    if not quotes:
        return None
    successful = []
    for quote in quotes:
        if not isinstance(quote, dict) or quote.get("successful") is not True:
            continue
        multiple = quote.get("multiple")
        if isinstance(multiple, bool) or not isinstance(multiple, int) or multiple not in DEPTH_MULTIPLES:
            continue
        age = quote.get("age_ms")
        if isinstance(age, bool) or not isinstance(age, int) or age < 0 or age > max_age_ms:
            return None
        successful.append(quote)
    if len(successful) < MIN_SUCCESSFUL_SIZES:
        return None
    passed = [
        quote["multiple"] for quote in successful
        if _within_impact_limit(quote, MAX_ROUTE_IMPACT_PCT)
    ]
    if not passed:
        return 0.0
    return float(max(passed))


def _quote_view(multiple: int, sell: dict | None, position_lamports: int, age_ms: int = 0) -> dict:
    if not sell or not str(sell.get("out_amount", "")).isdigit() or int(sell["out_amount"]) <= 0:
        return {"multiple": multiple, "successful": False}
    return {
        "multiple": multiple,
        "successful": True,
        "age_ms": age_ms,
        "sell_impact_pct": sell.get("price_impact_pct"),
        "buy_in_lamports": position_lamports * multiple,
        "sell_out_lamports": int(sell["out_amount"]),
    }


def _finalize_ladder_ages(legs: list, batch_end_mono: float) -> list:
    """Age each leg from its own observation instant.

    ``legs`` is a list of (quote_view, leg_completed_mono | None).
    The previous age was elapsed-since-batch-start at each leg's
    completion, which inverted reality (2026-12-23 audit): the
    first leg reported the youngest age although it is the oldest
    quote in the batch, and the last leg reported the full batch
    span although it was just observed. Age at batch end is
    end - leg_observed; _cached_ladder then adds cache age anchored
    at completion, so a served age is exactly now - leg_observed.
    """
    quotes = []
    for view, leg_completed_mono in legs:
        if view.get("successful") and leg_completed_mono is not None:
            view = {**view, "age_ms": max(
                0, int((batch_end_mono - leg_completed_mono) * 1000))}
        quotes.append(view)
    return quotes


def _cached_ladder(key: tuple, now_ms: int) -> tuple[bool, list | None]:
    """(hit, payload) for a fresh cache entry; caller holds _cache_lock."""
    cached = _cache.get(key)
    if cached is None:
        return False, None
    stored_ms, payload = cached
    age = now_ms - stored_ms
    if not 0 <= age <= CACHE_TTL_MS:
        return False, None
    if payload is None:
        return True, None
    aged = [
        {**quote, "age_ms": int(quote.get("age_ms") or 0) + age}
        if quote.get("successful") else quote
        for quote in payload
    ]
    if any(
        quote.get("successful") and int(quote.get("age_ms") or 0) > DEPTH_EVIDENCE_MAX_AGE_MS
        for quote in aged
    ):
        return False, None
    return True, aged


def _start_ladder_locked(key: tuple, mint: str, position_lamports: int, now_ms: int) -> asyncio.Task:
    """Create the fetch task; caller holds _cache_lock and checked admission."""
    _bump("admitted")
    _last_ladder_started[key] = time.monotonic()
    task = asyncio.ensure_future(_run_ladder(key, mint, position_lamports, now_ms))
    _inflight[key] = task
    return task


def _pump_pending_locked() -> None:
    """Start queued interest while admission allows; caller holds the lock.

    FIFO order is the prioritisation: envelopes arrive in candidate-queue
    order (preselection_score DESC), so the earliest interest is the
    best-scored mint still waiting for depth. Expired interest is dropped
    without spending Jupiter pacing on a candidate that left the queue.
    """
    now = time.monotonic()
    while _pending and len(_inflight) < MAX_LADDERS_IN_SYSTEM:
        key, (mint, lamports, enqueued, request_now_ms) = next(iter(_pending.items()))
        del _pending[key]
        if now - enqueued > PENDING_INTEREST_TTL_SECONDS:
            _bump("pending_expired")
            continue
        # Cache ageing is anchored at fetch completion (see _run_ladder),
        # so the request timestamp only needs to advance by queue time.
        aged_now_ms = request_now_ms + int((now - enqueued) * 1000)
        _start_ladder_locked(key, mint, lamports, aged_now_ms)


async def _run_ladder(key: tuple, mint: str, position_lamports: int, now_ms: int) -> list | None:
    started = time.monotonic()
    try:
        payload = await asyncio.wait_for(
            _fetch_ladder(mint, position_lamports),
            timeout=LADDER_FETCH_TIMEOUT_SECONDS,
        )
    except asyncio.CancelledError:
        async with _cache_lock:
            _inflight.pop(key, None)
            _pump_pending_locked()
        raise
    except Exception as exc:
        LOG.warning("sell depth ladder failed error_type=%s", type(exc).__name__)
        payload = None
    # Anchor the cache entry at completion, not at request: a keyless
    # ladder takes ~11 s, so a request-anchored entry was already older
    # than CACHE_TTL_MS when stored and background completion could never
    # serve a later cycle. Each leg's age_ms is measured from its own
    # observation to batch end and _cached_ladder adds cache age on
    # top, so completion anchoring keeps the reported age exact
    # (now - leg_observed) against the evidence age bound.
    completed_now_ms = now_ms + int((time.monotonic() - started) * 1000)
    async with _cache_lock:
        _cache[key] = (completed_now_ms, payload)
        _inflight.pop(key, None)
        _bump("completed")
        _pump_pending_locked()
    LOG.info(
        "sell_depth_ladder_stats requested=%s cache_hits=%s admitted=%s "
        "queued=%s wait_timeouts=%s served=%s completed=%s "
        "pending_expired=%s pending_dropped=%s pending=%s inflight=%s",
        _stats.get("requested", 0), _stats.get("cache_hits", 0),
        _stats.get("admitted", 0), _stats.get("queued", 0),
        _stats.get("wait_timeouts", 0), _stats.get("served", 0),
        _stats.get("completed", 0), _stats.get("pending_expired", 0),
        _stats.get("pending_dropped", 0), len(_pending), len(_inflight),
    )
    return payload


async def quote_sell_depth_ladder(
    mint: str, position_lamports: int, now_ms: int,
    *, wait_seconds: float = DEFAULT_LADDER_WAIT_SECONDS,
    gateway: JupiterGateway | None = None,
) -> list | None:
    """Quote 1x/2x/3x/5x sells. Cache a mint+size for a short TTL. Fail closed.

    The wait is bounded by ``wait_seconds`` and by admission: when
    MAX_LADDERS_IN_SYSTEM fetches already exist for other mints this
    returns None immediately instead of queueing behind serialized
    ladders. A fetch that outlives its waiter keeps running in the
    background and populates the cache; missing depth stays missing
    (ratio None), never inferred.
    """
    global _gateway
    if gateway is not None:
        _gateway = gateway
    if not isinstance(mint, str) or not mint or not isinstance(position_lamports, int) or position_lamports <= 0:
        return None
    if isinstance(now_ms, bool) or not isinstance(now_ms, int):
        return None
    key = (mint, position_lamports)
    async with _cache_lock:
        _bump("requested")
        hit, payload = _cached_ladder(key, now_ms)
        if hit:
            _bump("cache_hits")
            if payload is not None:
                _bump("served")
            return payload
        task = _inflight.get(key)
        if task is None:
            last_started = _last_ladder_started.get(key)
            if last_started is not None and (
                time.monotonic() - last_started < LADDER_MIN_REFIRE_SECONDS
            ):
                _bump("throttled")
                return None
            if len(_inflight) >= MAX_LADDERS_IN_SYSTEM:
                # Register bounded interest instead of dropping the mint:
                # FIFO arrival order is candidate score order, and the
                # background fetch populates the cache for a later cycle.
                # The envelope itself never queues behind the ladder.
                if key not in _pending:
                    if len(_pending) >= MAX_PENDING_INTEREST:
                        _bump("pending_dropped")
                    else:
                        _pending[key] = (
                            mint, position_lamports, time.monotonic(), now_ms,
                        )
                        _bump("queued")
                return None
            _pending.pop(key, None)
            task = _start_ladder_locked(key, mint, position_lamports, now_ms)
    if wait_seconds <= 0:
        return None
    try:
        result = await asyncio.wait_for(asyncio.shield(task), timeout=wait_seconds)
    except (asyncio.TimeoutError, TimeoutError):
        _bump("wait_timeouts")
        return None
    if result is not None:
        _bump("served")
    return result


async def _fetch_ladder(mint: str, position_lamports: int) -> list | None:
    timeout = aiohttp.ClientTimeout(total=4, connect=2)
    gateway = _gateway
    if gateway is not None:
        return await _fetch_ladder_gateway(mint, position_lamports, timeout, gateway)
    async with JUPITER_PAIR_LOCK:
        await wait_for_jupiter_request_turn()
        started = time.monotonic()
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                buy = await fetch_order_quote(
                    session, SOL_MINT, mint, str(position_lamports),
                    throttle_after=False, pace_request=False,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("sell depth buy quote failed error_type=%s", type(exc).__name__)
                return None
            token_out = buy.get("out_amount") if isinstance(buy, dict) else None
            if not isinstance(token_out, str) or not token_out.isdigit() or int(token_out) <= 0:
                return None
            base_tokens = int(token_out)
            legs = []
            for multiple in DEPTH_MULTIPLES:
                raw_tokens = base_tokens * multiple
                if raw_tokens <= 0 or raw_tokens > 2**64 - 1:
                    legs.append(({"multiple": multiple, "successful": False}, None))
                    continue
                try:
                    sell = await fetch_order_quote(
                        session, mint, SOL_MINT, str(raw_tokens), throttle_after=False,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning("sell depth sell quote failed error_type=%s", type(exc).__name__)
                    legs.append(({"multiple": multiple, "successful": False}, None))
                    continue
                legs.append((_quote_view(multiple, sell, position_lamports),
                             time.monotonic()))
        batch_end = time.monotonic()
        if int((batch_end - started) * 1000) > DEPTH_BATCH_MAX_MS:
            return None
        return _finalize_ladder_ages(legs, batch_end)


async def _fetch_ladder_gateway(mint, position_lamports, timeout, gateway):
    """Ladder legs reserve gateway turns at ladder priority; exit/entry
    quotes interleave between legs. Abort remaining legs on 429 or when
    projected batch age would exceed the freshness bound."""
    # Batch span starts at the buy leg: the token basis every sell
    # leg is sized from is observed then, so excluding it understated
    # batch age/coherence span (2026-12-23 audit).
    started = time.monotonic()
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            buy = await fetch_order_quote(
                session, SOL_MINT, mint, str(position_lamports),
                throttle_after=False, gateway=gateway,
                priority=PRIORITY_LADDER, caller="ladder_buy")
        except JupiterRateLimited:
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("sell depth buy quote failed error_type=%s", type(exc).__name__)
            return None
        token_out = buy.get("out_amount") if isinstance(buy, dict) else None
        if not isinstance(token_out, str) or not token_out.isdigit() or int(token_out) <= 0:
            return None
        base_tokens = int(token_out)
        legs = []
        for index, multiple in enumerate(DEPTH_MULTIPLES):
            remaining_legs = len(DEPTH_MULTIPLES) - index
            elapsed_ms = int((time.monotonic() - started) * 1000)
            if elapsed_ms + remaining_legs * 2100 > DEPTH_BATCH_MAX_MS:
                return None
            raw_tokens = base_tokens * multiple
            if raw_tokens <= 0 or raw_tokens > 2**64 - 1:
                legs.append(({"multiple": multiple, "successful": False}, None))
                continue
            try:
                sell = await fetch_order_quote(
                    session, mint, SOL_MINT, str(raw_tokens),
                    throttle_after=False, gateway=gateway,
                    priority=PRIORITY_LADDER, caller="ladder_sell")
            except JupiterRateLimited:
                return None
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("sell depth sell quote failed error_type=%s", type(exc).__name__)
                legs.append(({"multiple": multiple, "successful": False}, None))
                continue
            legs.append((_quote_view(multiple, sell, position_lamports),
                         time.monotonic()))
    batch_end = time.monotonic()
    if int((batch_end - started) * 1000) > DEPTH_BATCH_MAX_MS:
        return None
    return _finalize_ladder_ages(legs, batch_end)
