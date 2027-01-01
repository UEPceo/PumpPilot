"""Perps shadow runtime: simulated positions over collected P1 data.

The actuation path of the perps domain in shadow (spec phase P3
mechanics, authorized in shadow by the operator's 2026-12-28 scope
expansion): signal -> decision with named reasons -> simulated
entry/exit against collected snapshots with venue costs -> risk
mirror carrying -> sealed net outcome (spec 5.4). It reads ONLY
the perps_* tables written by the P1 collector and writes only the
shadow tables of migration 169. No orders, no keys, no venue calls:
if the collection stalls, the runtime's positions freeze on the
last collected mark and the cycle reports the gap instead of
inventing prices (a position whose data gap exceeds the configured
tolerance seals as ``data_gap`` so the cohort never silently
carries a position through unobserved time).

Risk doctrine (spec 5.3), enforced here and by the mode row:
isolated margin only, one open position per (asset, strategy,
variant), leverage from the mode row (default 1x, research ceiling
3x), distance-to-liquidation gate at entry, 3% adverse price stop,
strategy time stops, the mirror's 1.5x-mmr buffer exit, liquidation
as its own sealed outcome class, and the domain kill switch: when
realized shadow loss reaches the mode row's cap the loop disables
the row itself. Promotion out of shadow is the learner's evidence
decision (perps_learner gates), never this loop's.

Variants (spec addendum 2026-12-29): when the mode row enables
the aggressive arm, F5/F3 are additionally evaluated with their
pre-registered aggressive entry bands at the mode row's aggressive
leverage tier. The arm is a second bucket of the same experiment,
not a replacement: it shares every domain cap and the same kill
switch (the realized-loss sum covers both arms), enters only
after the strict baseline has had its evaluation in the cycle,
and its outcomes seal under variant='aggressive' for the learner
to compare against the baseline under identical gates. The
momentum control never runs an aggressive arm.

Universe (spec addendum 2026-12-29, competitive program): the
shadow evaluates exactly the assets the collection mode row lists
-- that row is the single source of truth for the universe, for
both loops. Evaluating an asset the collector is not collecting
would build features on stale rows and seal positions as
data_gap; ignoring a collected asset would waste the extremes it
was admitted to catch. (Before this addendum the runtime carried
its own hardcoded four-asset list; the divergence was latent
only because the two happened to agree.)

Adaptation (2027-01-01, after the completed 100-operation
calibration; pre-registration in perps_strategy's docstring):
the F5 strict/aggressive arms are retired and replaced by the
single ``confirmed`` arm on dislocation assets; F3 gains the
``guarded`` arm beside strict/aggressive; the control is capped
at one open position; and the mode row gains ``entries_enabled``:
when it is false the cycle still carries and seals every open
position by its own rules but evaluates NO entries -- the
durable form of stopping the shadow (the operator stopped it on
2027-01-01 with the calibration complete), distinct from
``enabled``, whose false exits the loop and would strand open
positions unmanaged.

Calibration cohorts (migrations 175-176; second calibration
pre-registered in docs/PERPS_CALIBRATION_2_2027-01-01.md,
operator order 2027-01-01): when the mode row carries
``cohort_first_position_id``, a bounded cohort runs from that
position id on. Membership is by position id, NOT by entry
time: a shadow position's entry_time is the observed_at of the
latest collected snapshot it filled against, which lags the
entry decision by up to a collection cadence -- the second
calibration's first entries (decided in the first cycle after
activation) carry an entry_time BEFORE the activation instant
and an entry-time boundary misclassifies them (found by the
launch verification, corrected by migration 176). A position
inherited from the previous calibration keeps its lower id and
belongs to the earlier sample even when it seals after the
cohort starts. While a cohort is active the kill switch reads
the cohort's realized sum (so its cap is the cohort's own
250 USD, not what remains of the domain total), and entries
stop when the cohort's entry count reaches
``cohort_max_entries`` (the cycle then carries/seals only, the
same shape as the entries gate). ``cohort_started_at`` records
the activation instant for the report. With the cohort columns
NULL every gate behaves exactly as before migration 175.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from .perps_collector import DEFAULT_ASSETS
from .perps_position import (
    PerpPosition, apply_slippage, mmr_for, slippage_bps)
from .perps_position import TAKER_FEE_RATE
from .perps_strategy import (
    PREMIUM_CONFIRMED_ASSETS, build_features, entry_signal,
    exit_signal, liq_distance_ok, max_hold_for, rule_params,
    stop_price_for)

LOG = logging.getLogger("pumppilot.perps_shadow")

VENUE = "hyperliquid"
STRATEGIES = ("premium_reversion", "funding_contrarian",
              "momentum_control")
DEFAULT_CYCLE_SECONDS = 300.0
MIN_CYCLE_SECONDS = 120.0
MAX_CYCLE_SECONDS = 3600.0
# A position carried through more than this much unobserved time is
# sealed as data_gap: the cohort must never pretend it watched a
# market it did not watch.
DATA_GAP_TOLERANCE = timedelta(minutes=20)
SNAPSHOT_LOOKBACK = timedelta(days=8)
FUNDING_LOOKBACK = timedelta(days=91)

MODE_SQL = """
SELECT enabled, venue, paper_equity_usd, margin_per_position_usd,
       leverage, max_open_positions, max_aggregate_notional_usd,
       max_realized_loss_usd, aggressive_enabled, aggressive_leverage,
       entries_enabled, cohort_started_at, cohort_max_entries,
       cohort_first_position_id
FROM perps_shadow_mode WHERE id = 1
"""

# Arms evaluated per strategy, in order: the strict baseline is
# always the control and is evaluated first; the aggressive arm
# (spec addendum 2026-12-29) exists only for the designed
# families, never for the momentum control.
#
# Adaptation 2027-01-01: F5's strict/aggressive arms are retired
# (measured losers, gross and net, over the completed
# calibration); the family runs only its confirmed arm. F3 gains
# the guarded arm beside its two existing arms. The control
# never gains arms.
ARMS = {
    "premium_reversion": ("confirmed",),
    "funding_contrarian": ("strict", "aggressive", "guarded"),
    "momentum_control": ("strict",),
}

COLLECTION_MODE_SQL = """
SELECT enabled, assets FROM perps_collection_mode WHERE id = 1
"""

SNAPSHOTS_SQL = """
SELECT observed_at, funding_rate, open_interest, mark_px, oracle_px,
       mid_px, premium, max_leverage
FROM perps_asset_snapshots
WHERE venue = $1 AND asset = $2 AND observed_at >= $3
ORDER BY observed_at ASC
"""

FUNDING_SQL = """
SELECT funding_time, funding_rate, premium
FROM perps_funding_history
WHERE venue = $1 AND asset = $2 AND funding_time >= $3
ORDER BY funding_time ASC
"""

LATEST_L2_SQL = """
SELECT observed_at, spread_bps, bid_depth_10bps_usd,
       ask_depth_10bps_usd, bid_depth_25bps_usd,
       ask_depth_25bps_usd
FROM perps_l2_snapshots
WHERE venue = $1 AND asset = $2
ORDER BY observed_at DESC LIMIT 1
"""

OPEN_POSITIONS_SQL = """
SELECT * FROM perps_shadow_positions WHERE venue = $1
ORDER BY entry_time ASC
"""

INSERT_POSITION_SQL = """
INSERT INTO perps_shadow_positions (
    venue, strategy, variant, asset, side, leverage, margin_usd,
    size, entry_time, entry_price, entry_mark_px, entry_fee_usd,
    entry_slippage_bps, stop_price, max_hold_until, features,
    fee_state
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
          $14, $15, $16, $17)
RETURNING position_id
"""

UPDATE_POSITION_SQL = """
UPDATE perps_shadow_positions
SET funding_paid_usd = $2, funding_hours_applied = $3,
    min_margin_ratio = $4, min_dist_liq_pct = $5,
    buffer_breached = $6
WHERE position_id = $1
"""

DELETE_POSITION_SQL = """
DELETE FROM perps_shadow_positions WHERE position_id = $1
"""

INSERT_OUTCOME_SQL = """
INSERT INTO perps_shadow_outcomes (
    position_id, venue, strategy, variant, asset, side, leverage,
    margin_usd, size, entry_time, exit_time, entry_price,
    exit_price, gross_pnl_usd, entry_fee_usd, exit_fee_usd,
    funding_paid_usd, net_pnl_usd, net_r, exit_reason,
    outcome_class, min_margin_ratio, min_dist_liq_pct,
    buffer_breached, features, fee_state
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
          $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25,
          $26)
"""

REALIZED_SQL = """
SELECT coalesce(sum(net_pnl_usd), 0) AS realized,
       count(*) AS outcomes
FROM perps_shadow_outcomes WHERE venue = $1
"""

# Cohort-scoped twin of REALIZED_SQL (migrations 175-176): only
# the outcomes at or after the cohort's first position id. The
# kill switch reads this sum while a cohort is active, and the
# report counts the cohort from it.
COHORT_REALIZED_SQL = """
SELECT coalesce(sum(net_pnl_usd), 0) AS realized,
       count(*) AS outcomes
FROM perps_shadow_outcomes WHERE venue = $1 AND position_id >= $2
"""

OUTCOMES_SQL = """
SELECT strategy, variant, asset, leverage, entry_time, net_r,
       net_pnl_usd, entry_fee_usd, exit_fee_usd, funding_paid_usd,
       outcome_class, exit_reason, features
FROM perps_shadow_outcomes WHERE venue = $1
ORDER BY entry_time ASC
"""

DISABLE_MODE_SQL = """
UPDATE perps_shadow_mode
SET enabled = FALSE, disabled_at = $1, disabled_reason = $2,
    updated_at = now()
WHERE id = 1 AND enabled
"""


def resolve_shadow_assets(collection_row) -> list[str]:
    """The universe the shadow evaluates: the collection row's.

    The collection mode row is the single source of truth for the
    asset universe (spec addendum 2026-12-29, competitive
    program): the shadow evaluates exactly what the collector
    collects -- no more (features would be built on stale rows),
    no less (an admitted asset's extremes are the point of
    admitting it). A missing row or an empty list falls back to
    the collector's own default majors, the same fallback the
    collector applies to a NULL assets array.
    """
    if collection_row is None:
        return list(DEFAULT_ASSETS)
    try:
        raw = collection_row["assets"]
    except (KeyError, IndexError, TypeError):
        raw = None
    if not raw:
        return list(DEFAULT_ASSETS)
    assets = [str(a) for a in raw if str(a)]
    return assets or list(DEFAULT_ASSETS)


def load_perps_shadow_config(environ: dict | None = None):
    """Env config, fail-closed: (enabled, cycle_seconds)."""
    env = environ or os.environ
    raw = env.get("COLLECTOR_PERPS_SHADOW_ENABLED", "false").strip().lower()
    if raw not in {"true", "false", "1", "0"}:
        raise RuntimeError("perps_shadow_enabled_invalid")
    enabled = raw in {"true", "1"}
    try:
        cycle = float(env.get(
            "COLLECTOR_PERPS_SHADOW_CYCLE_SECONDS",
            str(DEFAULT_CYCLE_SECONDS)))
    except ValueError:
        raise RuntimeError("perps_shadow_cycle_seconds_invalid") from None
    if not MIN_CYCLE_SECONDS <= cycle <= MAX_CYCLE_SECONDS:
        raise RuntimeError("perps_shadow_cycle_seconds_out_of_range")
    return enabled, cycle


def impact_bps_for(book: dict | None, side: str,
                   notional: Decimal) -> Decimal:
    """Depth-walk impact estimate from a collected L2 aggregate.

    Walk-2 model (spec addendum 2026-12-29, competitive
    program): the adverse price of the marginal level the order
    reaches, walking the two depth bands the collector stores --
    the +/-10 bps band first, then the 10-25 bps band -- and,
    beyond the collected +/-25 bps depth, continuing at the
    second band's marginal slope instead of capping. Walk-1
    priced the whole walk off the 25 bps band alone (consumed
    fraction x 25): it overstated small orders, which never leave
    the first band, and understated orders larger than the
    collected book, which it capped at 25 bps. The side
    convention is unchanged: a long is priced against bid depth
    and a short against ask depth -- the depth that would absorb
    the position's exit, which is also the conservative side for
    its entry. A book row missing the 10 bps band (or with a
    degenerate one) falls back to the walk-1 formula on the
    25 bps band alone, so older rows price exactly as before.
    """
    if not book:
        return Decimal(0)
    if side == "long":
        depth_10 = book.get("bid_depth_10bps_usd")
        depth_25 = book.get("bid_depth_25bps_usd")
    else:
        depth_10 = book.get("ask_depth_10bps_usd")
        depth_25 = book.get("ask_depth_25bps_usd")
    if depth_25 is None or depth_25 <= 0:
        return Decimal(25)
    if depth_10 is None or depth_10 < 0 or depth_10 >= depth_25:
        consumed = min(Decimal(1), notional / depth_25)
        return consumed * Decimal(25)
    if notional <= depth_10:
        return (notional / depth_10) * Decimal(10)
    if notional <= depth_25:
        return (Decimal(10)
                + ((notional - depth_10) / (depth_25 - depth_10))
                * Decimal(15))
    slope = Decimal(15) / (depth_25 - depth_10)
    return Decimal(25) + (notional - depth_25) * slope


def _book_for(book_row, side: str, notional: Decimal) -> dict | None:
    if book_row is None:
        return None
    return {
        "spread_bps": book_row["spread_bps"],
        "impact_bps": impact_bps_for(book_row, side, notional),
    }


def _json_object(value) -> dict:
    """Normalize a JSONB value read through asyncpg.

    The worker pool registers no JSON codec, so JSONB columns can
    arrive as ``str`` (the api.py pattern); accept both shapes.
    """
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _position_from_row(row) -> PerpPosition:
    return PerpPosition(
        asset=row["asset"], side=row["side"],
        leverage=int(row["leverage"]), max_leverage=0,
        margin_usd=row["margin_usd"], size=row["size"],
        entry_price=row["entry_price"],
        entry_fee_usd=row["entry_fee_usd"],
        funding_paid_usd=row["funding_paid_usd"],
        min_margin_ratio=row["min_margin_ratio"],
        min_dist_liq_pct=row["min_dist_liq_pct"],
        buffer_breached=bool(row["buffer_breached"]),
        features=_json_object(row["features"]),
        fee_state=_json_object(row["fee_state"]),
    )


async def _load_asset_data(conn, asset: str, now: datetime):
    snapshots = [dict(r) for r in await conn.fetch(
        SNAPSHOTS_SQL, VENUE, asset, now - SNAPSHOT_LOOKBACK)]
    funding = [dict(r) for r in await conn.fetch(
        FUNDING_SQL, VENUE, asset, now - FUNDING_LOOKBACK)]
    book = await conn.fetchrow(LATEST_L2_SQL, VENUE, asset)
    return snapshots, funding, book


def _due_funding_rows(funding: list[dict], position_row,
                      now: datetime) -> list[dict]:
    """Settlements strictly after the last applied one, up to now."""
    applied = int(position_row["funding_hours_applied"])
    start = position_row["entry_time"]
    due = [r for r in funding
           if start < r["funding_time"] <= now]
    return due[applied:]


def _data_gap_seal(position_row) -> dict:
    """Seal for a position whose market stopped being observed.

    The position is closed at its entry price with zero gross: the
    runtime never invents an exit price it did not collect. The
    entry fee is the only cost booked, and the exit_reason names
    the gap so the cohort can exclude or audit these rows.
    """
    return {
        "exit_price": position_row["entry_price"],
        "gross_pnl_usd": Decimal(0),
        "exit_fee_usd": Decimal(0),
        "net_pnl_usd": -position_row["entry_fee_usd"],
        "exit_reason": "data_gap", "outcome_class": "closed",
    }


async def _seal(conn, position_row, position: PerpPosition,
                seal: dict, now: datetime) -> None:
    """Persist the sealed outcome and remove the open position."""
    net = seal["net_pnl_usd"]
    await conn.execute(
        INSERT_OUTCOME_SQL,
        position_row["position_id"], VENUE, position_row["strategy"],
        position_row.get("variant", "strict"),
        position_row["asset"], position_row["side"],
        int(position_row["leverage"]), position_row["margin_usd"],
        position_row["size"], position_row["entry_time"], now,
        position_row["entry_price"], seal["exit_price"],
        seal["gross_pnl_usd"], position_row["entry_fee_usd"],
        seal["exit_fee_usd"], position.funding_paid_usd, net,
        net / position_row["margin_usd"], seal["exit_reason"],
        seal["outcome_class"], position.min_margin_ratio,
        position.min_dist_liq_pct, position.buffer_breached,
        json.dumps(_json_object(position_row["features"]), default=str),
        json.dumps(_json_object(position_row["fee_state"]), default=str))
    await conn.execute(DELETE_POSITION_SQL, position_row["position_id"])


async def _carry_position(conn, position_row, snapshots, funding,
                          book, now: datetime) -> str:
    """Advance one open position over the newly collected data.

    Returns the action taken: 'sealed:<reason>', 'buffer_exit_pending'
    or 'carried'. Processing order per cycle: funding settlements
    due, liquidation check on the latest mark, price stop, strategy
    exit; the position row is updated with the mirror state if it
    survives.
    """
    position = _position_from_row(position_row)
    # max_leverage rides in the fee_state pin (venue meta at entry).
    position.max_leverage = int(
        position.fee_state.get("max_leverage") or 0)
    if position.max_leverage < 1:
        await _seal(conn, position_row, position,
                    _data_gap_seal(position_row), now)
        return "sealed:data_gap"

    latest = snapshots[-1] if snapshots else None
    if latest is None or latest["observed_at"] < (
            now - DATA_GAP_TOLERANCE):
        await _seal(conn, position_row, position,
                    _data_gap_seal(position_row), now)
        return "sealed:data_gap"

    due = _due_funding_rows(funding, position_row, latest["observed_at"])
    oracle = latest["oracle_px"] or latest["mark_px"]
    for row in due:
        if oracle is not None:
            position.apply_funding(row["funding_rate"], oracle)
    applied_total = int(position_row["funding_hours_applied"]) + len(due)

    mark = latest["mark_px"] or latest["mid_px"]
    liquidation = position.observe(mark)
    if liquidation:
        seal = position.seal_liquidation(liquidation)
        await _seal(conn, position_row, position, seal,
                    latest["observed_at"])
        return f"sealed:{liquidation}"

    features = build_features(now, snapshots, funding)
    exit_decision = exit_signal(
        position_row["strategy"], features,
        {"side": position_row["side"],
         "entry_time": position_row["entry_time"],
         "max_hold_until": position_row["max_hold_until"]}, now,
        variant=position_row.get("variant", "strict"))
    stop = position_row["stop_price"]
    stop_hit = stop is not None and (
        (position_row["side"] == "long" and mark <= stop)
        or (position_row["side"] == "short" and mark >= stop))
    book_map = _book_for(book, position_row["side"],
                         position_row["margin_usd"]
                         * int(position_row["leverage"]))
    slip = slippage_bps(book_map)
    if position.buffer_breached:
        seal = position.seal_close(mark, slip, "buffer_exit")
        await _seal(conn, position_row, position, seal,
                    latest["observed_at"])
        return "sealed:buffer_exit"
    if stop_hit:
        seal = position.seal_close(mark, slip, "price_stop")
        await _seal(conn, position_row, position, seal,
                    latest["observed_at"])
        return "sealed:price_stop"
    if exit_decision["exit"]:
        seal = position.seal_close(
            mark, slip, exit_decision["reason"])
        await _seal(conn, position_row, position, seal,
                    latest["observed_at"])
        return f"sealed:{exit_decision['reason']}"

    await conn.execute(
        UPDATE_POSITION_SQL, position_row["position_id"],
        position.funding_paid_usd, applied_total,
        position.min_margin_ratio, position.min_dist_liq_pct,
        position.buffer_breached)
    return "carried"


async def _maybe_enter(conn, mode, strategy: str, asset: str,
                       snapshots, funding, book, open_keys: set,
                       open_count: int, open_notional: Decimal,
                       now: datetime, variant: str = "strict") -> dict:
    """One entry decision; every reject names its reason.

    The variant selects the arm's entry band and leverage tier;
    margin, caps and the section 5.3 gate are the mode row's,
    shared by both arms.
    """
    if (asset, strategy, variant) in open_keys:
        return {"entered": False, "reason": "position_already_open"}
    if variant == "confirmed" and asset not in PREMIUM_CONFIRMED_ASSETS:
        # The confirmed arm exists only where the collected
        # premium distribution produces cost-covering
        # dislocations (adaptation 2027-01-01); on majors the
        # premise is falsified and the arm never evaluates.
        return {"entered": False,
                "reason": "confirmed_asset_out_of_scope"}
    if open_count >= int(mode["max_open_positions"]):
        return {"entered": False, "reason": "max_open_positions"}
    margin = mode["margin_per_position_usd"]
    leverage = int(mode["aggressive_leverage"]
                   if variant == "aggressive" else mode["leverage"])
    notional = margin * leverage
    if open_notional + notional > mode["max_aggregate_notional_usd"]:
        return {"entered": False, "reason": "aggregate_notional_cap"}
    features = build_features(now, snapshots, funding)
    signal = entry_signal(strategy, features, variant=variant)
    if not signal["enter"]:
        return {"entered": False, "reason": signal["reason"]}
    latest = snapshots[-1]
    mark = latest["mark_px"] or latest["mid_px"]
    if mark is None or mark <= 0:
        return {"entered": False, "reason": "mark_missing"}
    max_leverage = latest.get("max_leverage")
    if not max_leverage:
        return {"entered": False, "reason": "venue_meta_missing"}
    side = signal["side"]
    book_map = _book_for(book, side, notional)
    slip = slippage_bps(book_map)
    fill = apply_slippage(mark, side, slip, entering=True)
    size = notional / fill
    entry_fee = size * fill * TAKER_FEE_RATE
    probe = PerpPosition(
        asset=asset, side=side, leverage=leverage,
        max_leverage=int(max_leverage), margin_usd=margin,
        size=size, entry_price=fill, entry_fee_usd=entry_fee)
    ok, gate_reason = liq_distance_ok(
        fill, probe.liq_price(), features.get("rv_24h_pct"))
    if not ok:
        return {"entered": False, "reason": gate_reason}
    fee_state = {
        "taker_fee_rate": str(TAKER_FEE_RATE),
        "max_leverage": int(max_leverage),
        "mmr": str(mmr_for(int(max_leverage))),
        "slippage_bps": str(slip),
        "slippage_source": "collected_l2" if book else "floor",
        "slippage_model": "walk2_marginal",
        "venue": VENUE,
    }
    feature_pin = {
        k: (str(v) if isinstance(v, Decimal) else v)
        for k, v in features.items()
        if k not in ("mark_px", "oracle_px", "mid_px")
    }
    feature_pin["signal_reason"] = signal["reason"]
    if "signal_value" in signal:
        feature_pin["signal_value"] = signal["signal_value"]
    # The arm and its exact entry band ride in the pin: a sealed
    # outcome must be auditable against the rule that opened it.
    feature_pin["variant"] = variant
    feature_pin["rule_params"] = {
        k: str(v) for k, v in rule_params(strategy, variant).items()}
    await conn.execute(
        INSERT_POSITION_SQL, VENUE, strategy, variant, asset, side,
        leverage, margin, size, latest["observed_at"], fill, mark,
        entry_fee, slip, stop_price_for(fill, side, variant=variant),
        max_hold_for(strategy, latest["observed_at"]),
        json.dumps(feature_pin, default=str),
        json.dumps(fee_state, default=str))
    return {"entered": True, "reason": signal["reason"], "side": side,
            "variant": variant}


async def run_shadow_cycle(pool, now: datetime) -> dict:
    """One shadow cycle: carry open positions, then evaluate entries."""
    async with pool.acquire() as conn:
        mode = await conn.fetchrow(MODE_SQL)
        collection = await conn.fetchrow(COLLECTION_MODE_SQL)
    if mode is None or not mode["enabled"]:
        return {"status": "mode_disabled"}
    if collection is None or not collection["enabled"]:
        return {"status": "collection_disabled"}
    assets = resolve_shadow_assets(collection)
    summary: dict[str, Any] = {
        "status": "ok", "carried": [], "entered": [], "rejects": {}}

    async with pool.acquire() as conn:
        open_rows = [dict(r) for r in await conn.fetch(
            OPEN_POSITIONS_SQL, VENUE)]
    data_cache: dict[str, tuple] = {}
    for row in open_rows:
        asset = row["asset"]
        if asset not in data_cache:
            async with pool.acquire() as conn:
                data_cache[asset] = await _load_asset_data(
                    conn, asset, now)
        snapshots, funding, book = data_cache[asset]
        async with pool.acquire() as conn:
            action = await _carry_position(
                conn, row, snapshots, funding, book, now)
        summary["carried"].append(
            {"asset": asset, "strategy": row["strategy"],
             "variant": row.get("variant", "strict"),
             "action": action})

    async with pool.acquire() as conn:
        open_rows = [dict(r) for r in await conn.fetch(
            OPEN_POSITIONS_SQL, VENUE)]
    open_keys = {(r["asset"], r["strategy"],
                  r.get("variant", "strict")) for r in open_rows}
    open_notional = sum(
        (r["margin_usd"] * int(r["leverage"]) for r in open_rows),
        Decimal(0))
    aggressive_on = bool(mode["aggressive_enabled"])
    # Entries gate (adaptation 2027-01-01): with entries_enabled
    # false the cycle is carry-only -- open positions still seal
    # by their own rules, but nothing new is evaluated. This is
    # the durable stopped state of the shadow; `enabled` false
    # would exit the loop and strand the open book.
    entries_enabled = bool(mode["entries_enabled"])
    summary["entries_enabled"] = entries_enabled
    # Calibration cohort (migrations 175-176): with a cohort
    # boundary on the mode row, entries belong to the cohort and
    # stop at its pre-registered entry cap; the count is the
    # cohort's sealed outcomes plus its still-open positions,
    # recomputed here -- after the carry, so positions that just
    # sealed count as sealed, never twice. Membership is by
    # position id (see the module docstring): positions opened
    # before the cohort are not the cohort's, however long they
    # live, and a position decided after activation is the
    # cohort's even when its snapshot-stamped entry_time is not.
    cohort_first_position_id = mode["cohort_first_position_id"]
    cohort_max_entries = mode["cohort_max_entries"]
    cohort_entries: int | None = None
    if cohort_first_position_id is not None:
        async with pool.acquire() as conn:
            cohort_state = await conn.fetchrow(
                COHORT_REALIZED_SQL, VENUE, cohort_first_position_id)
        cohort_open = sum(
            1 for r in open_rows
            if r["position_id"] >= cohort_first_position_id)
        cohort_entries = int(cohort_state["outcomes"]) + cohort_open
        summary["cohort_entries"] = cohort_entries
        summary["cohort_max_entries"] = cohort_max_entries
    cohort_complete = (
        cohort_max_entries is not None
        and cohort_entries is not None
        and cohort_entries >= cohort_max_entries)
    summary["cohort_complete"] = bool(cohort_complete)
    entries_open = entries_enabled and not cohort_complete
    control_open = sum(
        1 for r in open_rows if r["strategy"] == "momentum_control")
    for asset in assets if entries_open else ():
        if cohort_complete:
            break
        if asset not in data_cache:
            async with pool.acquire() as conn:
                data_cache[asset] = await _load_asset_data(
                    conn, asset, now)
        snapshots, funding, book = data_cache[asset]
        for strategy in STRATEGIES:
            if cohort_complete:
                break
            for variant in ARMS[strategy]:
                if cohort_complete:
                    break
                if variant == "aggressive" and not aggressive_on:
                    continue
                if strategy == "momentum_control" and control_open >= 1:
                    # The control is a baseline, not a strategy:
                    # at most one of the domain's slots (plan A,
                    # adaptation 2027-01-01).
                    summary["rejects"][
                        f"{asset}:{strategy}:{variant}"] = (
                        "control_slot_cap")
                    continue
                async with pool.acquire() as conn:
                    result = await _maybe_enter(
                        conn, mode, strategy, asset, snapshots,
                        funding, book, open_keys, len(open_rows),
                        open_notional, now, variant=variant)
                if result["entered"]:
                    if strategy == "momentum_control":
                        control_open += 1
                    if cohort_entries is not None:
                        cohort_entries += 1
                        summary["cohort_entries"] = cohort_entries
                        if (cohort_max_entries is not None
                                and cohort_entries
                                >= cohort_max_entries):
                            cohort_complete = True
                            summary["cohort_complete"] = True
                    summary["entered"].append(
                        {"asset": asset, "strategy": strategy,
                         "variant": variant, "side": result["side"]})
                    open_keys.add((asset, strategy, variant))
                    open_rows.append({})
                    arm_leverage = int(
                        mode["aggressive_leverage"]
                        if variant == "aggressive"
                        else mode["leverage"])
                    open_notional += (
                        mode["margin_per_position_usd"] * arm_leverage)
                else:
                    summary["rejects"][
                        f"{asset}:{strategy}:{variant}"] = (
                        result["reason"])

    async with pool.acquire() as conn:
        realized = await conn.fetchrow(REALIZED_SQL, VENUE)
    summary["realized_net_usd"] = realized["realized"]
    summary["sealed_outcomes"] = int(realized["outcomes"])
    # While a cohort is active the kill switch reads the cohort's
    # realized sum: the cap is the cohort's own pre-registered
    # budget, not what the previous calibration left of the
    # domain total (migration 175). The domain totals above stay
    # in the summary for the record.
    kill_realized = realized["realized"]
    if cohort_first_position_id is not None:
        async with pool.acquire() as conn:
            cohort_realized = await conn.fetchrow(
                COHORT_REALIZED_SQL, VENUE, cohort_first_position_id)
        summary["cohort_realized_net_usd"] = cohort_realized["realized"]
        summary["cohort_sealed_outcomes"] = int(
            cohort_realized["outcomes"])
        kill_realized = cohort_realized["realized"]
    if kill_realized <= -mode["max_realized_loss_usd"]:
        async with pool.acquire() as conn:
            await conn.execute(
                DISABLE_MODE_SQL, now,
                f"realized_loss_cap_reached:{kill_realized}")
        summary["status"] = "kill_switch_tripped"
        LOG.error(
            "perps shadow kill switch tripped realized=%s cap=%s",
            kill_realized, mode["max_realized_loss_usd"])
    return summary


async def perps_shadow_loop(pool, *, cycle_seconds: float) -> None:
    """Shadow loop; exits when the shadow mode row disables the domain."""
    LOG.warning(
        "perps_shadow_started venue=%s cycle_seconds=%s "
        "execution_ready=false shadow_only=true",
        VENUE, cycle_seconds)
    while True:
        started = asyncio.get_running_loop().time()
        async with pool.acquire() as conn:
            mode = await conn.fetchrow(MODE_SQL)
        if mode is None or not mode["enabled"]:
            LOG.warning("perps_shadow_mode_disabled; loop exiting")
            return
        try:
            summary = await run_shadow_cycle(
                pool, datetime.now(timezone.utc))
            LOG.info(
                "perps_shadow_cycle status=%s carried=%s entered=%s "
                "realized=%s outcomes=%s cohort_entries=%s "
                "cohort_realized=%s cohort_outcomes=%s",
                summary.get("status"), len(summary.get("carried", [])),
                summary.get("entered", []),
                summary.get("realized_net_usd"),
                summary.get("sealed_outcomes"),
                summary.get("cohort_entries"),
                summary.get("cohort_realized_net_usd"),
                summary.get("cohort_sealed_outcomes"))
            if summary.get("status") == "kill_switch_tripped":
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - loop resilience
            LOG.warning(
                "perps_shadow_cycle_failed error_type=%s",
                type(exc).__name__)
        elapsed = asyncio.get_running_loop().time() - started
        await asyncio.sleep(max(1.0, cycle_seconds - elapsed))
