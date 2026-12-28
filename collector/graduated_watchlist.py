"""Graduated watchlist: anticipation layer for the M3 shadow queue.

Preparation only, measurement only. M3 (graduated_shadow) judges
graduated PumpSwap mints with the curve route's unmodified gates,
but its first evaluations kept dying on evidence timing rather
than on the gates: measured on the live M3 table on 2026-12-28,
the market snapshot a shadow cycle read had median age 72 s and
p90 256 s against the router's 75 s freshness gate, and only
5 of 482 shadow observations carried complete evidence. The
snapshot producer already polls every mint that matters to the
curve funnel; graduated mints outside that funnel rotate through
its leftover slots, so their freshness at evaluation time is a
phase lottery.

The watchlist applies the operator's anticipation strategy to
that gap: pick the graduated mints whose activity is SUSTAINED,
and keep their in-house evidence fresh continuously, so when an
M3 cycle judges a watched mint the pieces are already measured.

* Selection is automatic and revisable, from rows already in
  PostgreSQL (no provider calls, no new quotas). A mint joins
  when its hourly-max ``volume_h1_usd`` reached the M3 universe
  floor in at least ``MIN_HOURS_ABOVE`` of the last
  ``WINDOW_HOURS`` hourly buckets, it is present now (latest
  snapshot <= 30 min old, volume and liquidity at/above their
  floors), ranked by sustained score (hours above x median
  sustained volume), capped at ``MAX_WATCHING`` open episodes.
  Measured on production 2026-12-28 (quiet morning hours): 22
  mints met the persistence bar, median sustained volume ~$57k.
* A mint leaves after ``LEAVE_ABSENT_HOURS`` with no above-floor
  snapshot -- hysteresis against the join bar, so membership
  does not flap on one quiet hour.
* Membership is an EPISODE in ``paper_graduated_watchlist``
  (migration 164: joined_at / left_at), which is what makes the
  measurement attributable: every M3 observation splits into
  watchlist vs rest by mint + interval.
* Preparation is allocation, not rate: while watching, the
  mint's snapshots ride a bounded lane of the market observer's
  existing DexScreener claim (see market_observer
  WATCHLIST_SNAPSHOT_LANE_MAX; same 30-mint batches, same
  request rate), and its Gecko candles already flow through the
  batch-60 graduated cold tier. Holders/checkpoint pieces are
  used only where producers already collect them for the mint;
  nothing new is fetched for anyone.

The loop runs only while the authorized M3 measurement window
(``paper_graduated_shadow_mode``) is open -- when the window
closes, preparation has nothing left to prepare for. There is
no route from this module to authorization: it never writes the
candidate queue, decisions, intents, positions or edge outcomes,
it changes no gate and no threshold, and the M3 router stays
unmodified.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from collector.candidate_discovery import EXCLUDED_QUOTE_MINTS
from collector.graduated_shadow import (
    min_volume_h1_usd, shadow_window_open)

LOG = logging.getLogger("pumppilot.graduated_watchlist")

# Selection criteria, fixed against production data on 2026-12-28
# (see module docstring) and env-overridable within bounds so the
# daily work can retune the preparation set without a code change.
# None of these is an evaluation gate: they choose WHICH graduated
# mints get their evidence kept fresh, never how any mint is
# judged.
WINDOW_HOURS = 6
MIN_HOURS_ABOVE = 4
LEAVE_ABSENT_HOURS = 3
MAX_WATCHING = 48
LIQUIDITY_FLOOR_USD = Decimal("10000")
LATEST_SNAPSHOT_MAX_AGE_MINUTES = 30
CYCLE_INTERVAL_SECONDS = 300.0
FETCH_TIMEOUT_SECONDS = 60

LEAVE_REASON_ACTIVITY_CEASED = "activity_ceased"


def graduated_watchlist_enabled(environ: dict | None = None) -> bool:
    """Env master switch; default on, mirroring the M3 convention:
    the M3 mode row is the durable control (this loop only runs
    while that window is open); this switch only stops the loop
    from being registered at all."""
    raw = (environ or os.environ).get("COLLECTOR_GRADUATED_WATCHLIST_ENABLED")
    if raw is None:
        return True
    return raw.strip().lower() not in {"false", "0", "no", "off"}


def _bounded_float(raw: str | None, default: float,
                   low: float, high: float, name: str) -> float:
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError:
        raise RuntimeError(name)
    if not low <= value <= high:
        raise RuntimeError(name)
    return value


def _bounded_int(raw: str | None, default: int,
                 low: int, high: int, name: str) -> int:
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise RuntimeError(name)
    if not low <= value <= high:
        raise RuntimeError(name)
    return value


def cycle_interval_seconds(environ: dict | None = None) -> float:
    env = environ or os.environ
    return _bounded_float(
        env.get("COLLECTOR_GRADUATED_WATCHLIST_INTERVAL_SECONDS"),
        CYCLE_INTERVAL_SECONDS, 60.0, 1800.0,
        "collector_graduated_watchlist_interval_seconds_invalid")


def window_hours(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_WATCHLIST_WINDOW_HOURS"),
        WINDOW_HOURS, 3, 24,
        "collector_graduated_watchlist_window_hours_invalid")


def min_hours_above(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_WATCHLIST_MIN_HOURS_ABOVE"),
        MIN_HOURS_ABOVE, 1, 24,
        "collector_graduated_watchlist_min_hours_above_invalid")


def leave_absent_hours(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_WATCHLIST_LEAVE_ABSENT_HOURS"),
        LEAVE_ABSENT_HOURS, 1, 24,
        "collector_graduated_watchlist_leave_absent_hours_invalid")


def max_watching(environ: dict | None = None) -> int:
    env = environ or os.environ
    return _bounded_int(
        env.get("COLLECTOR_GRADUATED_WATCHLIST_MAX_WATCHING"),
        MAX_WATCHING, 1, 200,
        "collector_graduated_watchlist_max_watching_invalid")


def liquidity_floor_usd(environ: dict | None = None) -> Decimal:
    env = environ or os.environ
    raw = env.get("COLLECTOR_GRADUATED_WATCHLIST_LIQUIDITY_FLOOR_USD")
    if raw is None or raw == "":
        return LIQUIDITY_FLOOR_USD
    try:
        value = Decimal(raw)
    except Exception:
        raise RuntimeError(
            "collector_graduated_watchlist_liquidity_floor_usd_invalid")
    if not value.is_finite() or value < 0:
        raise RuntimeError(
            "collector_graduated_watchlist_liquidity_floor_usd_invalid")
    return value


# Per-mint sustained-activity aggregates over the lookback window,
# plus the latest snapshot and the open-episode state. One row per
# mint that has any snapshot in the window, plus every currently
# watched mint (even with no snapshots left in the window, so its
# episode can be closed by the leave rule).
# $1 = volume floor, $2 = window hours, $3 = excluded quote mints.
AGGREGATE_SQL = """
    WITH hourly AS (
             SELECT token_mint,
                    date_trunc('hour', observed_at) AS bucket,
                    max(volume_h1_usd) AS max_vol
             FROM collector_market_snapshots
             WHERE dex_id='pumpswap' AND target_is_base=TRUE
               AND observed_at >= now()-($2::int*interval '1 hour')
             GROUP BY token_mint, date_trunc('hour', observed_at)
           ),
           activity AS (
             SELECT token_mint,
                    count(*) FILTER (WHERE max_vol >= $1) AS hours_above,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY max_vol)
                      FILTER (WHERE max_vol >= $1) AS median_vol_above,
                    max(CASE WHEN max_vol >= $1 THEN bucket END)
                      AS last_above_bucket
             FROM hourly
             GROUP BY token_mint
           ),
           last_above AS (
             SELECT s.token_mint, max(s.observed_at) AS last_above_at
             FROM collector_market_snapshots s
             JOIN activity a ON a.token_mint=s.token_mint
             WHERE s.dex_id='pumpswap' AND s.target_is_base=TRUE
               AND s.observed_at >= now()-($2::int*interval '1 hour')
               AND s.volume_h1_usd >= $1
             GROUP BY s.token_mint
           ),
           latest AS (
             SELECT DISTINCT ON (token_mint)
                    token_mint, pair_address, volume_h1_usd,
                    liquidity_usd, observed_at
             FROM collector_market_snapshots
             WHERE dex_id='pumpswap' AND target_is_base=TRUE
               AND observed_at >= now()-interval '30 minutes'
             ORDER BY token_mint, observed_at DESC
           )
    SELECT a.token_mint AS mint,
           a.hours_above,
           a.median_vol_above::text AS median_vol_above,
           la.last_above_at,
           l.pair_address AS latest_pair_address,
           l.volume_h1_usd::text AS latest_volume_h1_usd,
           l.liquidity_usd::text AS latest_liquidity_usd,
           l.observed_at AS latest_observed_at,
           (w.id IS NOT NULL) AS watching,
           w.id AS episode_id,
           w.joined_at
    FROM activity a
    LEFT JOIN last_above la ON la.token_mint=a.token_mint
    LEFT JOIN latest l ON l.token_mint=a.token_mint
    LEFT JOIN paper_graduated_watchlist w
      ON w.mint=a.token_mint AND w.left_at IS NULL
    WHERE a.token_mint <> ALL($3::text[])
    UNION ALL
    SELECT w.mint, 0, NULL, NULL, NULL, NULL, NULL, NULL,
           TRUE, w.id, w.joined_at
    FROM paper_graduated_watchlist w
    WHERE w.left_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM activity a WHERE a.token_mint=w.mint)
"""

MODE_SQL = """SELECT enabled,window_started_at,window_days,disabled_at,
                     disabled_reason
              FROM paper_graduated_shadow_mode WHERE id=1"""

INSERT_EPISODE_SQL = """INSERT INTO paper_graduated_watchlist
                          (mint,pair_address,qualification)
                        VALUES ($1,$2,$3::jsonb)"""

CLOSE_EPISODE_SQL = """UPDATE paper_graduated_watchlist
                       SET left_at=now(),leave_reason=$2,updated_at=now()
                       WHERE id=$1 AND left_at IS NULL"""


def _decimal_or_none(value: Any) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def qualification_payload(row: dict, *, floor: Decimal) -> dict:
    """The auditable record of why this episode was earned."""
    return {
        "source": "collector_graduated_watchlist",
        "volume_floor_usd": str(floor),
        "hours_above": int(row.get("hours_above") or 0),
        "median_vol_above_usd": (
            str(_decimal_or_none(row.get("median_vol_above")))
            if row.get("median_vol_above") is not None else None),
        "latest_volume_h1_usd": row.get("latest_volume_h1_usd"),
        "latest_liquidity_usd": row.get("latest_liquidity_usd"),
        "score": str(sustained_score(row)),
    }


def sustained_score(row: dict) -> Decimal:
    """Ranking score: hours above the floor x median sustained
    volume. Persistence first, size second -- a mint that was
    loud for one hour never outranks one that held the floor
    all window."""
    median = _decimal_or_none(row.get("median_vol_above"))
    if median is None:
        return Decimal("0")
    return Decimal(int(row.get("hours_above") or 0)) * median


def plan_watchlist_actions(rows: list[dict], *, now: datetime,
                           floor: Decimal, liquidity_floor: Decimal,
                           min_hours: int, leave_absent: timedelta,
                           max_open: int,
                           latest_max_age: timedelta) -> tuple[list[dict], list[dict]]:
    """Pure join/leave planning over AGGREGATE_SQL rows.

    Returns (joins, leaves): joins are candidate rows to open an
    episode for, leaves are watching rows whose episode closes.
    Hysteresis is structural: joining needs `min_hours` above the
    floor inside the window AND presence right now; leaving needs
    a full `leave_absent` stretch with no above-floor snapshot,
    so one quiet hour never rotates a mint out and one loud hour
    never rotates one in.
    """
    leaves: list[dict] = []
    watching_open = 0
    for row in rows:
        if not row.get("watching"):
            continue
        watching_open += 1
        last_above = row.get("last_above_at")
        if last_above is None or now - last_above >= leave_absent:
            leaves.append(row)
    slots = max_open - (watching_open - len(leaves))
    joins: list[dict] = []
    if slots > 0:
        candidates = []
        for row in rows:
            if row.get("watching"):
                continue
            if int(row.get("hours_above") or 0) < min_hours:
                continue
            latest_at = row.get("latest_observed_at")
            if latest_at is None or now - latest_at > latest_max_age:
                continue
            latest_vol = _decimal_or_none(row.get("latest_volume_h1_usd"))
            if latest_vol is None or latest_vol < floor:
                continue
            latest_liq = _decimal_or_none(row.get("latest_liquidity_usd"))
            if latest_liq is None or latest_liq < liquidity_floor:
                continue
            candidates.append(row)
        candidates.sort(
            key=lambda r: (-sustained_score(r), r["mint"]))
        joins = candidates[:slots]
    return joins, leaves


async def _read_mode(conn) -> dict | None:
    row = await conn.fetchrow(MODE_SQL)
    return dict(row) if row is not None else None


async def run_graduated_watchlist_cycle(pool, *,
                                        environ: dict | None = None) -> int:
    """One selection cycle: rotate episodes by sustained activity.

    Returns the number of open episodes after the cycle (0 while
    the M3 window is closed -- preparation stops with the
    measurement it prepares for)."""
    env = environ or os.environ
    floor = min_volume_h1_usd(env)
    now = datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        mode = await _read_mode(conn)
        if not shadow_window_open(mode, now=now):
            return 0
        rows = await conn.fetch(
            AGGREGATE_SQL, floor, window_hours(env),
            list(EXCLUDED_QUOTE_MINTS),
            timeout=FETCH_TIMEOUT_SECONDS)
    joins, leaves = plan_watchlist_actions(
        [dict(row) for row in rows], now=now, floor=floor,
        liquidity_floor=liquidity_floor_usd(env),
        min_hours=min_hours_above(env),
        leave_absent=timedelta(hours=leave_absent_hours(env)),
        max_open=max_watching(env),
        latest_max_age=timedelta(minutes=LATEST_SNAPSHOT_MAX_AGE_MINUTES))
    if joins or leaves:
        async with pool.acquire() as conn:
            async with conn.transaction():
                for row in leaves:
                    await conn.execute(
                        CLOSE_EPISODE_SQL, row["episode_id"],
                        LEAVE_REASON_ACTIVITY_CEASED)
                for row in joins:
                    await conn.execute(
                        INSERT_EPISODE_SQL, row["mint"],
                        row.get("latest_pair_address"),
                        json.dumps(qualification_payload(row, floor=floor)))
    watching = sum(1 for row in rows if row.get("watching")) \
        - len(leaves) + len(joins)
    LOG.info(
        "graduated_watchlist_cycle watching=%s joined=%s left=%s",
        watching, len(joins), len(leaves))
    return watching


async def graduated_watchlist_loop(pool) -> None:
    """Periodic watchlist maintenance on the collector's pool.

    Failure-isolated like the other analysis loops: a failed
    cycle logs and retries on the next interval; it can never
    take down intake, decode or discovery with it."""
    interval = cycle_interval_seconds()
    while True:
        try:
            await run_graduated_watchlist_cycle(pool)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "graduated_watchlist_cycle_failed error=%s",
                type(exc).__name__)
        await asyncio.sleep(interval)
