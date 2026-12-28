"""Perps P1 read-only data foundation: Hyperliquid market-data collector.

Implements phase P1 of docs/PERPS_MODULE_DESIGN_SPEC.md (section 6.2):
ingestion of Hyperliquid mainnet public data -- per-asset context
(open interest, funding, premium, mark/oracle/mid, day volume), the
hourly funding history, and L2 book aggregates -- into the
perps-namespaced store created by migration 168.

Why this exists: the venue serves no free history of open interest,
order book or liquidations, so the strategy families designed around
them (spec section 4; F4 OI-confirmed momentum, F6 post-liquidation
reversion) are only evaluable on data sampled forward by our own
collector. The offline momentum evaluation (2026-12-27) found no
demonstrable net OOS edge (0/288 buckets), so nothing here advances
toward an operation: there is no ledger, no order path, no key
material anywhere in this module, and ``execution_ready`` for the
perps domain stays false.

Trust and budget boundaries:

* Read-only public Info API (``https://api.hyperliquid.xyz/info``).
  No account, no keys, no signing, no Exchange endpoint.
* Its own rate budget, independent of the Solana RPC budgets: the
  public limit is 1,200 weight/minute/IP and a full cycle costs
  ~14 weight (one metaAndAssetCtxs + one fundingHistory per asset +
  one l2Book per asset), so the default 300 s cycle uses ~3
  weight/minute -- two orders of magnitude under the ceiling.
* Two controls, either of which stops the collection: the
  ``COLLECTOR_PERPS_ENABLED`` env switch (default off; registers the
  loop at all, mirroring the Jito scheduler convention) and the
  ``perps_collection_mode`` singleton row (seeded disabled by
  migration 168; the loop also disables it itself when the
  venue-liveness gate trips, spec section 5.5).
* Fail-closed data quality: every cycle persists a health row with
  the funding-continuity, mark/oracle coherence and freshness
  verdicts; a venue that stops answering coherently flips the mode
  row off instead of silently collecting garbage.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

import aiohttp

LOG = logging.getLogger("pumppilot.perps_collector")

VENUE = "hyperliquid"
INFO_URL = "https://api.hyperliquid.xyz/info"
DEFAULT_ASSETS = ("BTC", "ETH", "SOL", "HYPE")

# Cycle shape: one context poll + one l2Book per asset + funding
# backfill only when a gap is detected (steady state: zero extra
# calls, because the hourly settlement is already persisted).
DEFAULT_CYCLE_SECONDS = 300.0
MIN_CYCLE_SECONDS = 120.0
MAX_CYCLE_SECONDS = 3600.0
HTTP_TIMEOUT_SECONDS = 15.0
# Venue liveness (spec 5.5): this many consecutive failed cycles in a
# row means the venue is treated as down/changed and the collection
# disables itself until a human reviews it.
LIVENESS_FAILURE_LIMIT = 3
# Mark/oracle coherence: Hyperliquid's mark is built from oracle and
# book state, so a persistent deviation beyond this band means the
# data (or the venue) is not what the spec assumes.
COHERENCE_WARN_BPS = Decimal("50")
# Funding history pages are capped at 500 rows by the venue.
FUNDING_PAGE_LIMIT = 500
# Backfill never reaches further back than this in one cycle; the
# steady-state gap is one hour, the cap only binds after long outages.
FUNDING_BACKFILL_MAX_HOURS = 24 * 35

MODE_SQL = """
SELECT enabled, venue, assets FROM perps_collection_mode WHERE id = 1
"""

SNAPSHOT_SQL = """
INSERT INTO perps_asset_snapshots (
    venue, asset, observed_at, funding_rate, open_interest,
    open_interest_usd, mark_px, oracle_px, mid_px, premium,
    prev_day_px, day_ntl_vlm, impact_bid_px, impact_ask_px,
    max_leverage, sz_decimals, margin_table_id
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
    $15, $16, $17
)
ON CONFLICT (venue, asset, observed_at) DO NOTHING
"""

FUNDING_EXISTS_SQL = """
SELECT funding_time FROM perps_funding_history
WHERE venue = $1 AND asset = $2 AND funding_time >= $3 AND funding_time < $4
"""

FUNDING_LATEST_SQL = """
SELECT max(funding_time) FROM perps_funding_history
WHERE venue = $1 AND asset = $2
"""

FUNDING_SQL = """
INSERT INTO perps_funding_history (
    venue, asset, funding_time, funding_rate, premium
) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (venue, asset, funding_time) DO NOTHING
"""

L2_SQL = """
INSERT INTO perps_l2_snapshots (
    venue, asset, observed_at, best_bid_px, best_ask_px, mid_px,
    spread_bps, bid_depth_10bps_usd, ask_depth_10bps_usd,
    bid_depth_25bps_usd, ask_depth_25bps_usd, imbalance_25bps,
    bid_levels, ask_levels
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14
)
ON CONFLICT (venue, asset, observed_at) DO NOTHING
"""

HEALTH_SQL = """
INSERT INTO perps_collection_health (
    venue, cycle_started_at, cycle_finished_at, status,
    assets_polled, snapshots_written, funding_rows_written,
    l2_written, funding_gap_assets, coherence_max_dev_bps,
    venue_liveness_ok, detail
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
"""

DISABLE_MODE_SQL = """
UPDATE perps_collection_mode
SET enabled = FALSE, disabled_at = $2, disabled_reason = $3,
    updated_at = now()
WHERE id = 1 AND enabled
"""


def load_perps_collector_config(environ: dict | None = None):
    """Env config, fail-closed like the Jito scheduler's.

    Returns (enabled, cycle_seconds). The env switch only registers
    the loop; the durable on/off control is the mode row.
    """
    env = environ or os.environ
    raw = env.get("COLLECTOR_PERPS_ENABLED", "false").strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("perps_collector_enabled_invalid")
    enabled = raw in {"true", "1"}
    try:
        cycle = float(env.get(
            "COLLECTOR_PERPS_CYCLE_SECONDS", str(DEFAULT_CYCLE_SECONDS)))
    except ValueError:
        raise RuntimeError("perps_collector_cycle_seconds_invalid") from None
    if not MIN_CYCLE_SECONDS <= cycle <= MAX_CYCLE_SECONDS:
        raise RuntimeError("perps_collector_cycle_seconds_out_of_range")
    return enabled, cycle


def _decimal(raw: Any) -> Decimal | None:
    """Venue numeric field to Decimal; absent/garbled reads as None.

    A None here is honest missing data (the snapshot row still lands,
    with the gap visible), never a fabricated zero.
    """
    if raw is None:
        return None
    try:
        value = Decimal(str(raw))
    except (InvalidOperation, ValueError):
        return None
    if value.is_nan() or value.is_infinite():
        return None
    return value


def _int(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def parse_asset_contexts(payload: Any, assets: Iterable[str]) -> list[dict]:
    """metaAndAssetCtxs payload -> one normalized row per wanted asset.

    Assets the venue no longer lists are simply absent from the
    result; the caller treats a missing wanted asset as a data
    quality failure, never as a zero row.
    """
    if not isinstance(payload, list) or len(payload) != 2:
        raise ValueError("perps_meta_ctxs_shape_invalid")
    meta, ctxs = payload
    if not isinstance(meta, dict) or not isinstance(ctxs, list):
        raise ValueError("perps_meta_ctxs_shape_invalid")
    universe = meta.get("universe")
    if (not isinstance(universe, list) or not universe
            or len(universe) != len(ctxs)):
        raise ValueError("perps_meta_ctxs_universe_mismatch")
    wanted = set(assets)
    rows: list[dict] = []
    for entry, ctx in zip(universe, ctxs):
        if not isinstance(entry, dict) or not isinstance(ctx, dict):
            continue
        name = entry.get("name")
        if name not in wanted or entry.get("isDelisted"):
            continue
        mark = _decimal(ctx.get("markPx"))
        oracle = _decimal(ctx.get("oraclePx"))
        oi = _decimal(ctx.get("openInterest"))
        impact = ctx.get("impactPxs")
        impact_bid = impact_ask = None
        if isinstance(impact, list) and len(impact) == 2:
            impact_bid = _decimal(impact[0])
            impact_ask = _decimal(impact[1])
        rows.append({
            "asset": name,
            "funding_rate": _decimal(ctx.get("funding")),
            "open_interest": oi,
            "open_interest_usd": (
                oi * mark if oi is not None and mark is not None else None),
            "mark_px": mark,
            "oracle_px": oracle,
            "mid_px": _decimal(ctx.get("midPx")),
            "premium": _decimal(ctx.get("premium")),
            "prev_day_px": _decimal(ctx.get("prevDayPx")),
            "day_ntl_vlm": _decimal(ctx.get("dayNtlVlm")),
            "impact_bid_px": impact_bid,
            "impact_ask_px": impact_ask,
            "max_leverage": _int(entry.get("maxLeverage")),
            "sz_decimals": _int(entry.get("szDecimals")),
            "margin_table_id": _int(entry.get("marginTableId")),
        })
    return rows


def parse_funding_rows(payload: Any) -> list[dict]:
    """fundingHistory payload -> normalized hourly settlement rows."""
    if not isinstance(payload, list):
        raise ValueError("perps_funding_history_shape_invalid")
    rows: list[dict] = []
    for item in payload:
        if not isinstance(item, dict):
            continue
        when_ms = _int(item.get("time"))
        rate = _decimal(item.get("fundingRate"))
        if when_ms is None or rate is None:
            continue
        rows.append({
            "funding_time": datetime.fromtimestamp(
                when_ms / 1000.0, tz=timezone.utc),
            "funding_rate": rate,
            "premium": _decimal(item.get("premium")),
        })
    rows.sort(key=lambda r: r["funding_time"])
    return rows


def l2_aggregates(payload: Any) -> dict | None:
    """l2Book payload -> top-of-book and depth aggregates (or None).

    Depth is notional USD within +/-10 and +/-25 bps of mid;
    imbalance is (bid - ask) / (bid + ask) at 25 bps, in [-1, 1].
    Raw levels are never persisted (aggregates only, migration 168).
    """
    if not isinstance(payload, dict):
        return None
    levels = payload.get("levels")
    if not isinstance(levels, list) or len(levels) != 2:
        return None

    def _side(raw: Any) -> list[tuple[Decimal, Decimal]]:
        out: list[tuple[Decimal, Decimal]] = []
        if not isinstance(raw, list):
            return out
        for level in raw:
            if not isinstance(level, dict):
                continue
            px = _decimal(level.get("px"))
            sz = _decimal(level.get("sz"))
            if px is None or sz is None or px <= 0 or sz < 0:
                continue
            out.append((px, sz))
        return out

    bids = _side(levels[0])
    asks = _side(levels[1])
    if not bids or not asks:
        return None
    best_bid = max(px for px, _sz in bids)
    best_ask = min(px for px, _sz in asks)
    if best_ask < best_bid:
        return None
    mid = (best_bid + best_ask) / 2
    spread_bps = (best_ask - best_bid) / mid * Decimal("10000")

    def _depth(side: list[tuple[Decimal, Decimal]], bps: int,
               is_bid: bool) -> Decimal:
        if is_bid:
            floor = mid * (Decimal(1) - Decimal(bps) / Decimal(10000))
            return sum(px * sz for px, sz in side if px >= floor)
        ceil = mid * (Decimal(1) + Decimal(bps) / Decimal(10000))
        return sum(px * sz for px, sz in side if px <= ceil)

    bid10 = _depth(bids, 10, True)
    ask10 = _depth(asks, 10, False)
    bid25 = _depth(bids, 25, True)
    ask25 = _depth(asks, 25, False)
    total25 = bid25 + ask25
    imbalance = (bid25 - ask25) / total25 if total25 > 0 else None
    return {
        "best_bid_px": best_bid,
        "best_ask_px": best_ask,
        "mid_px": mid,
        "spread_bps": spread_bps,
        "bid_depth_10bps_usd": bid10,
        "ask_depth_10bps_usd": ask10,
        "bid_depth_25bps_usd": bid25,
        "ask_depth_25bps_usd": ask25,
        "imbalance_25bps": imbalance,
        "bid_levels": len(bids),
        "ask_levels": len(asks),
    }


def coherence_deviation_bps(row: dict) -> Decimal | None:
    """|mark - oracle| / oracle in bps; None when not computable."""
    mark = row.get("mark_px")
    oracle = row.get("oracle_px")
    if mark is None or oracle is None or oracle <= 0:
        return None
    return abs(mark - oracle) / oracle * Decimal("10000")


def expected_funding_hours(start: datetime, end: datetime) -> list[datetime]:
    """Hour boundaries in [start, end): the settlements that must exist."""
    first = start.replace(minute=0, second=0, microsecond=0)
    if first < start:
        first += timedelta(hours=1)
    out: list[datetime] = []
    cursor = first
    while cursor < end:
        out.append(cursor)
        cursor += timedelta(hours=1)
    return out


class HyperliquidInfoClient:
    """Minimal read-only Info API client (public data, no keys)."""

    def __init__(self, session: aiohttp.ClientSession,
                 url: str = INFO_URL) -> None:
        self._session = session
        self._url = url

    async def _post(self, payload: dict) -> Any:
        async with self._session.post(
            self._url, json=payload,
            timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT_SECONDS),
        ) as resp:
            resp.raise_for_status()
            return await resp.json(content_type=None)

    async def meta_and_asset_ctxs(self) -> Any:
        return await self._post({"type": "metaAndAssetCtxs"})

    async def funding_history(self, coin: str, start_ms: int,
                              end_ms: int) -> Any:
        return await self._post({
            "type": "fundingHistory", "coin": coin,
            "startTime": start_ms, "endTime": end_ms,
        })

    async def l2_book(self, coin: str) -> Any:
        return await self._post({"type": "l2Book", "coin": coin})


async def _fetch_funding_gap(
    conn, client: HyperliquidInfoClient, asset: str,
    now: datetime, detail: dict,
) -> tuple[int, bool]:
    """Backfill one asset's missing hourly settlements.

    Returns (rows_written, gap_fully_closed). The window starts at
    the latest persisted settlement (or the backfill cap before now)
    and pages forward at the venue's 500-row limit; idempotent
    inserts make re-runs free of duplicates.
    """
    latest = await conn.fetchval(FUNDING_LATEST_SQL, VENUE, asset)
    if latest is None:
        start = now - timedelta(hours=FUNDING_BACKFILL_MAX_HOURS)
    else:
        start = latest + timedelta(hours=1)
    if start >= now:
        return 0, True
    written = 0
    cursor = start
    while cursor < now:
        page_end = min(cursor + timedelta(hours=FUNDING_PAGE_LIMIT), now)
        payload = await client.funding_history(
            asset,
            int(cursor.timestamp() * 1000),
            int(page_end.timestamp() * 1000),
        )
        for row in parse_funding_rows(payload):
            result = await conn.execute(
                FUNDING_SQL, VENUE, asset, row["funding_time"],
                row["funding_rate"], row["premium"])
            if result.endswith(" 1"):
                written += 1
        cursor = page_end
    existing = {
        r["funding_time"]
        for r in await conn.fetch(
            FUNDING_EXISTS_SQL, VENUE, asset, start, now)
    }
    missing = [h for h in expected_funding_hours(start, now)
               if h not in existing]
    if missing:
        detail.setdefault("funding_missing_hours", {})[asset] = [
            h.isoformat() for h in missing[:8]]
        return written, False
    return written, True


async def run_collection_cycle(pool, client: HyperliquidInfoClient,
                               assets: list[str], now: datetime) -> dict:
    """One full collection cycle; persists data + one health row.

    Raises on transport/venue failure (the loop counts consecutive
    failures toward the liveness gate); data-quality problems are
    reported in the health row instead of raising.
    """
    started = now
    detail: dict[str, Any] = {}
    payload = await client.meta_and_asset_ctxs()
    rows = parse_asset_contexts(payload, assets)
    by_asset = {r["asset"]: r for r in rows}
    missing_assets = [a for a in assets if a not in by_asset]
    if missing_assets:
        detail["missing_assets"] = missing_assets

    snapshots_written = 0
    max_dev: Decimal | None = None
    async with pool.acquire() as conn:
        for row in rows:
            result = await conn.execute(
                SNAPSHOT_SQL, VENUE, row["asset"], started,
                row["funding_rate"], row["open_interest"],
                row["open_interest_usd"], row["mark_px"],
                row["oracle_px"], row["mid_px"], row["premium"],
                row["prev_day_px"], row["day_ntl_vlm"],
                row["impact_bid_px"], row["impact_ask_px"],
                row["max_leverage"], row["sz_decimals"],
                row["margin_table_id"])
            if result.endswith(" 1"):
                snapshots_written += 1
            dev = coherence_deviation_bps(row)
            if dev is not None and (max_dev is None or dev > max_dev):
                max_dev = dev

    funding_written = 0
    gap_assets: list[str] = []
    l2_written = 0
    async with pool.acquire() as conn:
        for asset in assets:
            written, closed = await _fetch_funding_gap(
                conn, client, asset, started, detail)
            funding_written += written
            if not closed:
                gap_assets.append(asset)
    for asset in assets:
        aggregates = l2_aggregates(await client.l2_book(asset))
        if aggregates is None:
            detail.setdefault("l2_missing", []).append(asset)
            continue
        async with pool.acquire() as conn:
            result = await conn.execute(
                L2_SQL, VENUE, asset, started,
                aggregates["best_bid_px"], aggregates["best_ask_px"],
                aggregates["mid_px"], aggregates["spread_bps"],
                aggregates["bid_depth_10bps_usd"],
                aggregates["ask_depth_10bps_usd"],
                aggregates["bid_depth_25bps_usd"],
                aggregates["ask_depth_25bps_usd"],
                aggregates["imbalance_25bps"],
                aggregates["bid_levels"], aggregates["ask_levels"])
            if result.endswith(" 1"):
                l2_written += 1

    degraded = bool(
        missing_assets or gap_assets or detail.get("l2_missing")
        or (max_dev is not None and max_dev > COHERENCE_WARN_BPS))
    if max_dev is not None and max_dev > COHERENCE_WARN_BPS:
        detail["coherence_warn_bps"] = str(COHERENCE_WARN_BPS)
    status = "degraded" if degraded else "ok"
    finished = datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        await conn.execute(
            HEALTH_SQL, VENUE, started, finished, status,
            len(rows), snapshots_written, funding_written, l2_written,
            gap_assets, max_dev, True,
            json.dumps(detail, sort_keys=True))
    return {
        "status": status,
        "assets_polled": len(rows),
        "snapshots_written": snapshots_written,
        "funding_rows_written": funding_written,
        "l2_written": l2_written,
        "funding_gap_assets": gap_assets,
        "coherence_max_dev_bps": max_dev,
    }


async def _disable_mode(pool, reason: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            DISABLE_MODE_SQL, 1, datetime.now(timezone.utc),
            reason[:280])


async def perps_collector_loop(pool, session: aiohttp.ClientSession, *,
                               cycle_seconds: float) -> None:
    """Collection loop; exits when the mode row disables the domain.

    The loop returning is a designed stop (the worker supervisor
    treats a returned loop as an exit), so a liveness trip or an
    operator disable ends the collection until the next collector
    restart with the row re-enabled -- never a silent retry storm
    against a venue the spec says to treat as suspect (section 5.5).
    """
    client = HyperliquidInfoClient(session)
    LOG.warning(
        "perps_collector_started venue=%s cycle_seconds=%s "
        "execution_ready=false research_only=true",
        VENUE, cycle_seconds)
    consecutive_failures = 0
    while True:
        started_loop = asyncio.get_running_loop().time()
        cycle_started_at = datetime.now(timezone.utc)
        async with pool.acquire() as conn:
            mode = await conn.fetchrow(MODE_SQL)
        if mode is None or not mode["enabled"]:
            LOG.warning("perps_collection_mode_disabled; loop exiting")
            return
        if mode["venue"] != VENUE:
            await _disable_mode(
                pool, f"venue_mismatch:{mode['venue']}")
            LOG.error("perps venue mismatch mode=%s; disabled", mode["venue"])
            return
        assets = [str(a) for a in (mode["assets"] or DEFAULT_ASSETS)]
        try:
            result = await run_collection_cycle(
                pool, client, assets, datetime.now(timezone.utc))
            consecutive_failures = 0
            LOG.info(
                "perps_collection_cycle status=%s assets=%s snapshots=%s "
                "funding_rows=%s l2=%s gaps=%s coherence_max_dev_bps=%s",
                result["status"], result["assets_polled"],
                result["snapshots_written"],
                result["funding_rows_written"], result["l2_written"],
                result["funding_gap_assets"],
                result["coherence_max_dev_bps"])
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - liveness accounting
            consecutive_failures += 1
            LOG.warning(
                "perps_collection_cycle_failed error_type=%s "
                "consecutive_failures=%s",
                type(exc).__name__, consecutive_failures)
            try:
                finished = datetime.now(timezone.utc)
                async with pool.acquire() as conn:
                    await conn.execute(
                        HEALTH_SQL, VENUE, cycle_started_at, finished,
                        "failed", 0, 0, 0, 0, [], None, False,
                        json.dumps(
                            {"error_type": type(exc).__name__},
                            sort_keys=True))
            except Exception:  # noqa: BLE001 - health is best-effort here
                LOG.warning("perps_collection_health_write_failed")
            if consecutive_failures >= LIVENESS_FAILURE_LIMIT:
                await _disable_mode(
                    pool,
                    f"venue_liveness_failures:{consecutive_failures}")
                LOG.error(
                    "perps venue liveness gate tripped; collection disabled")
                return
        elapsed = asyncio.get_running_loop().time() - started_loop
        await asyncio.sleep(max(1.0, cycle_seconds - elapsed))
