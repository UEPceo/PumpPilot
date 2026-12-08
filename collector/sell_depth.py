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
import logging
import time
from decimal import Decimal, InvalidOperation, ROUND_DOWN

import aiohttp

from .jupiter_route_quotes import (
    JUPITER_PAIR_LOCK, SOL_MINT, _request_interval, fetch_order_quote,
)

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
CACHE_TTL_MS = 10_000

_cache: dict[tuple, tuple[int, list | None]] = {}
_cache_lock = asyncio.Lock()


def clear_depth_cache() -> None:
    _cache.clear()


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
    size = min(equity * risk_fraction / stop, max_position, max_exposure - current)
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


def executable_sell_depth_ratio(quotes, *, max_age_ms: int = DEPTH_BATCH_MAX_MS) -> float | None:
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


def _quote_view(multiple: int, sell: dict | None, position_lamports: int, age_ms: int) -> dict:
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


async def quote_sell_depth_ladder(mint: str, position_lamports: int, now_ms: int) -> list | None:
    """Quote 1x/2x/3x/5x sells. Cache a mint+size for a short TTL. Fail closed."""
    if not isinstance(mint, str) or not mint or not isinstance(position_lamports, int) or position_lamports <= 0:
        return None
    if isinstance(now_ms, bool) or not isinstance(now_ms, int):
        return None
    key = (mint, position_lamports)
    async with _cache_lock:
        cached = _cache.get(key)
        if cached is not None:
            stored_ms, payload = cached
            age = now_ms - stored_ms
            if 0 <= age <= CACHE_TTL_MS and payload is None:
                return None
            if 0 <= age <= CACHE_TTL_MS and payload is not None:
                aged = [
                    {**quote, "age_ms": int(quote.get("age_ms") or 0) + age}
                    if quote.get("successful") else quote
                    for quote in payload
                ]
                if not any(
                    quote.get("successful") and int(quote.get("age_ms") or 0) > DEPTH_BATCH_MAX_MS
                    for quote in aged
                ):
                    return aged
        try:
            payload = await _fetch_ladder(mint, position_lamports)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning("sell depth ladder failed error_type=%s", type(exc).__name__)
            payload = None
        _cache[key] = (now_ms, payload)
        return payload


async def _fetch_ladder(mint: str, position_lamports: int) -> list | None:
    timeout = aiohttp.ClientTimeout(total=4, connect=2)
    async with JUPITER_PAIR_LOCK:
        # Spacing before the first request stays outside the batch age.
        await asyncio.sleep(_request_interval())
        started = time.monotonic()
        async with aiohttp.ClientSession(timeout=timeout) as session:
            try:
                buy = await fetch_order_quote(
                    session, SOL_MINT, mint, str(position_lamports), throttle_after=False,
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
            quotes = []
            for multiple in DEPTH_MULTIPLES:
                raw_tokens = base_tokens * multiple
                if raw_tokens <= 0 or raw_tokens > 2**64 - 1:
                    quotes.append({"multiple": multiple, "successful": False})
                    continue
                await asyncio.sleep(_request_interval())
                try:
                    sell = await fetch_order_quote(
                        session, mint, SOL_MINT, str(raw_tokens), throttle_after=False,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning("sell depth sell quote failed error_type=%s", type(exc).__name__)
                    quotes.append({"multiple": multiple, "successful": False})
                    continue
                age_ms = int((time.monotonic() - started) * 1000)
                quotes.append(_quote_view(multiple, sell, position_lamports, age_ms))
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if elapsed_ms > DEPTH_BATCH_MAX_MS:
            return None
        return quotes
