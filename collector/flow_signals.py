"""On-chain flow detection in shadow (operator order 2027-01-02).

Design and pre-registered evaluation: docs/FLOW_DETECTION_SHADOW.md.
That document was written before this producer emitted its first
signal; the thresholds below are its constants, not values tuned on
outcomes.

Why this exists: spot evidence capacity is the binding constraint
of the bot (slot coverage completes ~1 mint/day, launch ~39/day),
so which mints receive dual evidence first is a direct lever
against the simultaneity blockade. The pre-existing anticipation
signal, ``hot_demand_rising``, rides on the hot-loop counters
(``organic_buyers_30s``, ``unique_buyers_5m``) whose source -- the
dual-provider reconciled router flow -- is structurally ~0, so the
anticipation layer is effectively inert. This module rebuilds
anticipation on the decoded event stream, the one flow source that
actually arrives (~5,900 events/day, median decode lag 6 s,
measured 2027-01-02).

Measurement only. This module reads PostgreSQL rows that already
exist (zero provider calls, zero quota), persists signals to
``collector_flow_signals`` (migration 178) with
``shadow_authorizes=false`` pinned by a database CHECK, and labels
them forward (5/15/60 min) from price series already collected.
There is no route from this module to authorization: it never
writes candidate queues, decisions, intents, positions or edge
outcomes, and nothing in the decision runtime reads its tables.
The only use a detector can earn under the pre-registration is
evidence prioritization, via a separate future change.

Standalone, in the style of backfill.py / build_bucket_prior.py:
``python -m collector.flow_signals --once`` (one detection +
labeling pass; the host systemd timer runs it every 2 minutes) or
``--loop``. Switch ``COLLECTOR_FLOW_SIGNALS_ENABLED`` defaults off;
the timer unit is what turns it on.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

LOG = logging.getLogger("pumppilot.flow_signals")

DETECTOR_VERSION = 1

LAMPORTS_PER_SOL = 1_000_000_000
WSOL_MINT = "So11111111111111111111111111111111111111112"

GRID_SECONDS = 120
WINDOW_SECONDS = 600          # detector trailing window (10 min)
LABEL_TOLERANCE_BEFORE_S = 180
LABEL_TOLERANCE_AFTER_S = 240

# D1 net_flow_burst. Floors calibrated on flow VOLUME at design
# time (never on outcomes): a 24 h clock-bucket simulation over the
# decoded stream measured 2 windows/day at buys>=8/unique>=5 --
# over a year to the 100-episode judgment sample -- vs 7/day at
# buys>=6/unique>=4. Rolling windows catch boundary-straddling
# bursts the buckets split, so the live rate lands somewhat above
# the bucket count; either way 6 buys in 10 min is a strong
# deviation in a stream whose median mint sees 1-3 swaps/day.
D1_MIN_BUYS = 6
D1_MIN_UNIQUE_BUYERS = 4
D1_MAX_SELL_RATIO = 1.0 / 3.0
D1_MIN_ACCELERATION = 2.0
D1_COOLDOWN_S = 1800

# D2 fresh_wallet_inflow
D2_MIN_FRESH_BUYERS = 5
D2_MIN_FRESH_SHARE = 0.5
D2_FRESH_WALLET_MAX_AGE_S = 3600
D2_COOLDOWN_S = 1800

# D3 whale_first_entry
D3_MIN_SOL = 10.0

# D4 creator_flow
D4_ADD_MIN_MINUTES_AFTER_CREATE = 10
D4_ADD_MIN_TOTAL_BUYS = 2
D4_COOLDOWN_S = 3600

# D5 graduation_approach (lamports of real quote reserves)
D5_MIN_RESERVES_LAMPORTS = 55 * LAMPORTS_PER_SOL
D5_MIN_RISE_LAMPORTS = 10 * LAMPORTS_PER_SOL
D5_COOLDOWN_S = 6 * 3600

# D6 cluster_co_entry
D6_MIN_BUYERS = 4
D6_MIN_COMPONENT = 3
D6_COOLDOWN_S = 1800

MAX_TICKS_PER_PASS = 45       # 90 minutes of grid catch-up per pass
LABEL_SWEEP_LIMIT = 500


def flow_signals_enabled(environ: dict | None = None) -> bool:
    raw = (environ or os.environ).get("COLLECTOR_FLOW_SIGNALS_ENABLED")
    if raw is None:
        return False
    return raw.strip().lower() in {"true", "1", "yes", "on"}


# ---------------------------------------------------------------------------
# Pure window aggregation and detectors (no I/O; unit-tested directly)
# ---------------------------------------------------------------------------

@dataclass
class SwapEvent:
    mint: str
    actor: str
    is_buy: bool
    at: datetime


@dataclass
class MintWindow:
    buys: int = 0
    sells: int = 0
    buyers: set = field(default_factory=set)
    sellers: set = field(default_factory=set)
    buy_times: dict = field(default_factory=dict)  # actor -> [datetime]

    def add(self, ev: SwapEvent) -> None:
        if ev.is_buy:
            self.buys += 1
            self.buyers.add(ev.actor)
            self.buy_times.setdefault(ev.actor, []).append(ev.at)
        else:
            self.sells += 1
            self.sellers.add(ev.actor)


@dataclass
class SignalDraft:
    detector: str
    kind: str
    direction: str
    mint: str
    detected_at: datetime
    window_start: datetime
    window_end: datetime
    magnitude: float
    features: dict


def aggregate_windows(events: Iterable[SwapEvent], split: datetime):
    """Split events into (previous, current) per-mint windows at `split`."""
    prev: dict[str, MintWindow] = {}
    cur: dict[str, MintWindow] = {}
    for ev in events:
        bucket = cur if ev.at > split else prev
        bucket.setdefault(ev.mint, MintWindow()).add(ev)
    return prev, cur


def evaluate_net_flow_burst(mint: str, cur: MintWindow, prev: MintWindow,
                            window_start: datetime, window_end: datetime
                            ) -> Optional[SignalDraft]:
    if cur.buys < D1_MIN_BUYS:
        return None
    if len(cur.buyers) < D1_MIN_UNIQUE_BUYERS:
        return None
    if cur.sells > cur.buys * D1_MAX_SELL_RATIO:
        return None
    if prev.buys > 0 and cur.buys < D1_MIN_ACCELERATION * prev.buys:
        return None
    if prev.buys == 0 and cur.buys < D1_MIN_BUYS * 2:
        # From a standing start the burst must be twice the floor to
        # count as acceleration rather than a mint's first trades.
        return None
    return SignalDraft(
        detector="net_flow_burst", kind="net_flow_burst",
        direction="positive", mint=mint, detected_at=window_end,
        window_start=window_start, window_end=window_end,
        magnitude=float((cur.buys - cur.sells) + len(cur.buyers)),
        features={"buys": cur.buys, "sells": cur.sells,
                  "unique_buyers": len(cur.buyers),
                  "prev_buys": prev.buys})


def evaluate_fresh_wallet_inflow(mint: str, cur: MintWindow,
                                 first_seen: dict, window_start: datetime,
                                 window_end: datetime
                                 ) -> Optional[SignalDraft]:
    """first_seen maps actor -> first-ever decoded event time (or None)."""
    if len(cur.buyers) < D2_MIN_FRESH_BUYERS:
        return None
    fresh = 0
    for actor in cur.buyers:
        seen = first_seen.get(actor)
        if seen is None:
            continue
        first_buy = min(cur.buy_times[actor])
        if (first_buy - seen).total_seconds() < D2_FRESH_WALLET_MAX_AGE_S:
            fresh += 1
    if fresh < D2_MIN_FRESH_BUYERS:
        return None
    if fresh < D2_MIN_FRESH_SHARE * len(cur.buyers):
        return None
    return SignalDraft(
        detector="fresh_wallet_inflow", kind="fresh_wallet_inflow",
        direction="positive", mint=mint, detected_at=window_end,
        window_start=window_start, window_end=window_end,
        magnitude=float(fresh),
        features={"fresh_buyers": fresh, "unique_buyers": len(cur.buyers)})


def largest_linked_component(buyers: Iterable[str],
                             edges: Iterable[tuple],
                             funders: dict) -> set:
    """Largest set of buyers connected by funding links.

    edges: (source, destination) pairs with both ends in the buyer
    set. funders: funder wallet -> set of buyers it funded; two
    buyers sharing one funder are connected (one actor, several
    wallets, is the coordination footprint D6 exists to catch).
    """
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    buyer_set = set(buyers)
    for actor in buyer_set:
        find(actor)
    for src, dst in edges:
        if src in buyer_set and dst in buyer_set:
            union(src, dst)
    for funded in funders.values():
        funded_buyers = [b for b in funded if b in buyer_set]
        for other in funded_buyers[1:]:
            union(funded_buyers[0], other)
    components: dict[str, set] = {}
    for actor in buyer_set:
        components.setdefault(find(actor), set()).add(actor)
    if not components:
        return set()
    return max(components.values(), key=len)


def evaluate_cluster_co_entry(mint: str, cur: MintWindow, component: set,
                              window_start: datetime, window_end: datetime
                              ) -> Optional[SignalDraft]:
    if len(cur.buyers) < D6_MIN_BUYERS:
        return None
    if len(component) < D6_MIN_COMPONENT:
        return None
    return SignalDraft(
        detector="cluster_co_entry", kind="cluster_co_entry",
        direction="positive", mint=mint, detected_at=window_end,
        window_start=window_start, window_end=window_end,
        magnitude=float(len(component)),
        features={"unique_buyers": len(cur.buyers),
                  "component_size": len(component)})


def evaluate_graduation_approach(mint: str, reserves_now: float,
                                 curve_complete: bool,
                                 reserves_baseline: Optional[float],
                                 at: datetime) -> Optional[SignalDraft]:
    if curve_complete or reserves_baseline is None:
        return None
    if reserves_now < D5_MIN_RESERVES_LAMPORTS:
        return None
    if reserves_now - reserves_baseline < D5_MIN_RISE_LAMPORTS:
        return None
    return SignalDraft(
        detector="graduation_approach", kind="graduation_approach",
        direction="positive", mint=mint, detected_at=at,
        window_start=at - timedelta(seconds=WINDOW_SECONDS),
        window_end=at,
        magnitude=reserves_now / LAMPORTS_PER_SOL,
        features={"real_reserves_sol": reserves_now / LAMPORTS_PER_SOL,
                  "rise_sol": (reserves_now - reserves_baseline)
                  / LAMPORTS_PER_SOL})


# ---------------------------------------------------------------------------
# Forward labeling (pure math over one source's price series)
# ---------------------------------------------------------------------------

def _nearest_point(points: list, t0: datetime):
    best = None
    best_gap = None
    for ts, price in points:
        gap = abs((ts - t0).total_seconds())
        if gap <= LABEL_TOLERANCE_BEFORE_S + LABEL_TOLERANCE_AFTER_S:
            if best_gap is None or gap < best_gap:
                best, best_gap = (ts, price), gap
    return best


def _first_point_in(points: list, lo: datetime, hi: datetime):
    for ts, price in points:
        if lo <= ts <= hi:
            return (ts, price)
    return None


def compute_labels(points: list, t0: datetime) -> Optional[dict]:
    """points: sorted [(ts, price)] from ONE source series.

    Returns None when no p0 exists within tolerance; otherwise the
    label dict (horizons may individually be None when the series
    has no point inside their window yet).
    """
    if not points:
        return None
    base = _nearest_point(points, t0)
    if base is None:
        return None
    p0 = base[1]
    if not p0 or p0 <= 0:
        return None
    labels: dict[str, Optional[float]] = {"price_t0": p0}
    for horizon_s, key in ((300, "ret_5m"), (900, "ret_15m"),
                           (3600, "ret_60m")):
        hit = _first_point_in(
            points,
            t0 + timedelta(seconds=horizon_s - 60),
            t0 + timedelta(seconds=horizon_s + LABEL_TOLERANCE_AFTER_S))
        labels[key] = (hit[1] / p0 - 1.0) if hit else None
    forward = [p for ts, p in points
               if t0 < ts <= t0 + timedelta(seconds=3600) and p > 0]
    labels["mfe_60m"] = (max(forward) / p0 - 1.0) if forward else None
    labels["mae_60m"] = (min(forward) / p0 - 1.0) if forward else None
    return labels


# ---------------------------------------------------------------------------
# Database layer (asyncpg imported lazily so the pure logic above --
# and its tests -- never require the driver)
# ---------------------------------------------------------------------------

def _floor_grid(ts: datetime) -> datetime:
    epoch = int(ts.timestamp())
    return datetime.fromtimestamp(
        epoch - (epoch % GRID_SECONDS), tz=timezone.utc)


async def _last_signal_at(conn, detector: str, kind: str, mint: str):
    return await conn.fetchval(
        "SELECT max(detected_at) FROM collector_flow_signals "
        "WHERE detector=$1 AND kind=$2 AND mint=$3",
        detector, kind, mint)


async def _insert_signal(conn, draft: SignalDraft) -> bool:
    result = await conn.execute(
        "INSERT INTO collector_flow_signals "
        "(detector, detector_version, kind, direction, mint, detected_at,"
        " window_start, window_end, magnitude, features) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb) "
        "ON CONFLICT (detector, detector_version, mint, window_end) "
        "DO NOTHING",
        draft.detector, DETECTOR_VERSION, draft.kind, draft.direction,
        draft.mint, draft.detected_at, draft.window_start,
        draft.window_end, draft.magnitude,
        json.dumps(draft.features))
    return result.endswith(" 1")


async def _fetch_swaps(conn, start: datetime, end: datetime) -> list:
    rows = await conn.fetch(
        "SELECT mint, actor_wallet, relation, received_at "
        "FROM collector_decoded_events "
        "WHERE received_at > $1 AND received_at <= $2 "
        "AND relation IN ('bought','sold') "
        "AND mint IS NOT NULL AND actor_wallet IS NOT NULL "
        "ORDER BY received_at",
        start, end)
    return [SwapEvent(mint=r["mint"], actor=r["actor_wallet"],
                       is_buy=(r["relation"] == "bought"),
                       at=r["received_at"]) for r in rows]


async def _wallet_first_seen(conn, actors: list) -> dict:
    if not actors:
        return {}
    rows = await conn.fetch(
        "SELECT actor_wallet, min(received_at) AS first_seen "
        "FROM collector_decoded_events "
        "WHERE actor_wallet = ANY($1::text[]) GROUP BY 1", actors)
    return {r["actor_wallet"]: r["first_seen"] for r in rows}


async def _funding_links_among(conn, buyers: list):
    """(edges inside the buyer set, funder -> funded buyers)."""
    if not buyers:
        return [], {}
    edge_rows = await conn.fetch(
        "SELECT source_wallet, destination_wallet "
        "FROM collector_wallet_funding_links "
        "WHERE source_wallet = ANY($1::text[]) "
        "AND destination_wallet = ANY($1::text[]) LIMIT 5000", buyers)
    edges = [(r["source_wallet"], r["destination_wallet"])
             for r in edge_rows]
    funder_rows = await conn.fetch(
        "SELECT source_wallet, destination_wallet "
        "FROM collector_wallet_funding_links "
        "WHERE destination_wallet = ANY($1::text[]) LIMIT 20000", buyers)
    funders: dict[str, set] = {}
    for r in funder_rows:
        funders.setdefault(r["source_wallet"], set()).add(
            r["destination_wallet"])
    return edges, funders


async def _detect_windowed(conn, tick: datetime, stats: dict) -> None:
    window_start = tick - timedelta(seconds=WINDOW_SECONDS)
    events = await _fetch_swaps(
        conn, tick - timedelta(seconds=2 * WINDOW_SECONDS), tick)
    prev, cur = aggregate_windows(events, window_start)
    empty = MintWindow()
    for mint, cur_w in cur.items():
        prev_w = prev.get(mint, empty)
        # D1
        draft = evaluate_net_flow_burst(
            mint, cur_w, prev_w, window_start, tick)
        if draft is not None:
            last = await _last_signal_at(
                conn, draft.detector, draft.kind, mint)
            if last is None or (tick - last).total_seconds() >= D1_COOLDOWN_S:
                if await _insert_signal(conn, draft):
                    stats["net_flow_burst"] += 1
        # D2 (prefilter: enough distinct buyers to ever qualify)
        if len(cur_w.buyers) >= D2_MIN_FRESH_BUYERS:
            first_seen = await _wallet_first_seen(
                conn, sorted(cur_w.buyers))
            draft = evaluate_fresh_wallet_inflow(
                mint, cur_w, first_seen, window_start, tick)
            if draft is not None:
                last = await _last_signal_at(
                    conn, draft.detector, draft.kind, mint)
                if (last is None
                        or (tick - last).total_seconds() >= D2_COOLDOWN_S):
                    if await _insert_signal(conn, draft):
                        stats["fresh_wallet_inflow"] += 1
        # D6 (prefilter: enough distinct buyers to ever qualify)
        if len(cur_w.buyers) >= D6_MIN_BUYERS:
            edges, funders = await _funding_links_among(
                conn, sorted(cur_w.buyers))
            component = largest_linked_component(
                cur_w.buyers, edges, funders)
            draft = evaluate_cluster_co_entry(
                mint, cur_w, component, window_start, tick)
            if draft is not None:
                last = await _last_signal_at(
                    conn, draft.detector, draft.kind, mint)
                if (last is None
                        or (tick - last).total_seconds() >= D6_COOLDOWN_S):
                    if await _insert_signal(conn, draft):
                        stats["cluster_co_entry"] += 1
    # D5 from curve quotes observed inside this tick's window
    quote_rows = await conn.fetch(
        "SELECT DISTINCT ON (mint) mint, real_quote_reserves::float8 AS res,"
        " curve_complete FROM pumpfun_curve_quotes "
        "WHERE observed_at > $1 AND observed_at <= $2 "
        "ORDER BY mint, observed_at DESC", window_start, tick)
    for row in quote_rows:
        if row["curve_complete"]:
            continue
        baseline = await conn.fetchval(
            "SELECT real_quote_reserves::float8 FROM pumpfun_curve_quotes "
            "WHERE mint=$1 AND observed_at <= $2 AND observed_at > $3 "
            "ORDER BY observed_at DESC LIMIT 1",
            row["mint"], tick - timedelta(seconds=1200),
            tick - timedelta(seconds=3600))
        draft = evaluate_graduation_approach(
            row["mint"], row["res"], False, baseline, tick)
        if draft is None:
            continue
        last = await _last_signal_at(
            conn, draft.detector, draft.kind, row["mint"])
        if last is None or (tick - last).total_seconds() >= D5_COOLDOWN_S:
            if await _insert_signal(conn, draft):
                stats["graduation_approach"] += 1


async def _detect_event_driven(conn, start: datetime, end: datetime,
                               stats: dict) -> None:
    # D3 whale first entries, priced sources only.
    candidates: dict[tuple, float] = {}
    for row in await conn.fetch(
            "SELECT mint, user_wallet, sol_amount::float8 AS lamports,"
            " received_at FROM collector_pump_trade_events "
            "WHERE received_at > $1 AND received_at <= $2 AND is_buy "
            "AND sol_amount >= $3",
            start, end, D3_MIN_SOL * LAMPORTS_PER_SOL):
        key = (row["mint"], row["user_wallet"])
        candidates[key] = max(candidates.get(key, 0.0),
                              row["lamports"] / LAMPORTS_PER_SOL)
    for row in await conn.fetch(
            "SELECT token_mint, actor_wallet,"
            " (quote_amount_raw / power(10, quote_decimals))::float8 AS sol,"
            " received_at FROM collector_capital_flow_events "
            "WHERE received_at > $1 AND received_at <= $2 "
            "AND direction='inflow_to_token' AND quote_mint=$3 "
            "AND attribution_status IN"
            " ('single_swap_quote_reconciled',"
            "  'single_swap_instruction_quote_exact') "
            "AND quote_amount_raw / power(10, quote_decimals) >= $4",
            start, end, WSOL_MINT, D3_MIN_SOL):
        key = (row["token_mint"], row["actor_wallet"])
        candidates[key] = max(candidates.get(key, 0.0), row["sol"])
    for (mint, wallet), sol in candidates.items():
        prior = await conn.fetchval(
            "SELECT 1 FROM collector_decoded_events WHERE mint=$1 "
            "AND actor_wallet=$2 AND relation='bought' "
            "AND received_at <= $3 LIMIT 1", mint, wallet, start)
        if prior:
            continue
        draft = SignalDraft(
            detector="whale_first_entry", kind="whale_first_entry",
            direction="positive", mint=mint, detected_at=end,
            window_start=start, window_end=end, magnitude=float(sol),
            features={"sol_amount": float(sol), "wallet": wallet})
        if await _insert_signal(conn, draft):
            stats["whale_first_entry"] += 1
    # D4 creator flow: the creator's own trades in range.
    creator_rows = await conn.fetch(
        "SELECT e.mint, e.relation, e.received_at, t.created_at "
        "FROM collector_decoded_events e "
        "JOIN token_launches t ON t.mint = e.mint "
        "WHERE e.received_at > $1 AND e.received_at <= $2 "
        "AND e.actor_wallet = t.creator "
        "AND e.relation IN ('bought','sold') ORDER BY e.received_at",
        start, end)
    for row in creator_rows:
        mint = row["mint"]
        at = row["received_at"]
        minutes = (at - row["created_at"]).total_seconds() / 60.0
        if row["relation"] == "sold":
            earlier_sell = await conn.fetchval(
                "SELECT 1 FROM collector_decoded_events e "
                "JOIN token_launches t ON t.mint = e.mint "
                "WHERE e.mint=$1 AND e.actor_wallet = t.creator "
                "AND e.relation='sold' AND e.received_at < $2 LIMIT 1",
                mint, at)
            if earlier_sell:
                continue
            kind, direction = "creator_exit", "risk"
        else:
            if minutes < D4_ADD_MIN_MINUTES_AFTER_CREATE:
                continue
            total_buys = await conn.fetchval(
                "SELECT count(*) FROM collector_decoded_events e "
                "JOIN token_launches t ON t.mint = e.mint "
                "WHERE e.mint=$1 AND e.actor_wallet = t.creator "
                "AND e.relation='bought' AND e.received_at <= $2",
                mint, at)
            if not total_buys or total_buys < D4_ADD_MIN_TOTAL_BUYS:
                continue
            kind, direction = "creator_add", "positive"
        draft = SignalDraft(
            detector="creator_flow", kind=kind, direction=direction,
            mint=mint, detected_at=at, window_start=at, window_end=at,
            magnitude=float(minutes),
            features={"minutes_since_create": minutes})
        last = await _last_signal_at(conn, "creator_flow", kind, mint)
        if last is None or (at - last).total_seconds() >= D4_COOLDOWN_S:
            if await _insert_signal(conn, draft):
                stats[kind] += 1


# --- labeling ---------------------------------------------------------------

async def _snapshot_points(conn, mint: str, start: datetime,
                           end: datetime) -> list:
    pair = await conn.fetchval(
        "SELECT pair_address FROM collector_market_snapshots "
        "WHERE token_mint=$1 AND observed_at >= $2 AND observed_at <= $3 "
        "AND price_usd IS NOT NULL GROUP BY pair_address "
        "ORDER BY count(*) DESC LIMIT 1", mint, start, end)
    if pair is None:
        return []
    rows = await conn.fetch(
        "SELECT observed_at, price_usd::float8 AS price "
        "FROM collector_market_snapshots WHERE token_mint=$1 "
        "AND pair_address=$2 AND observed_at >= $3 AND observed_at <= $4 "
        "AND price_usd IS NOT NULL ORDER BY observed_at",
        mint, pair, start, end)
    return [(r["observed_at"], r["price"]) for r in rows]


async def _quote_points(conn, mint: str, start: datetime,
                        end: datetime) -> list:
    rows = await conn.fetch(
        "SELECT observed_at,"
        " virtual_quote_reserves::float8"
        " / NULLIF(virtual_token_reserves::float8, 0) AS price "
        "FROM pumpfun_curve_quotes WHERE mint=$1 "
        "AND observed_at >= $2 AND observed_at <= $3 "
        "AND virtual_token_reserves > 0 ORDER BY observed_at",
        mint, start, end)
    return [(r["observed_at"], r["price"]) for r in rows
            if r["price"] is not None]


async def _trade_event_points(conn, mint: str, start: datetime,
                              end: datetime) -> list:
    rows = await conn.fetch(
        "SELECT received_at,"
        " virtual_sol_reserves::float8"
        " / NULLIF(virtual_token_reserves::float8, 0) AS price "
        "FROM collector_pump_trade_events WHERE mint=$1 "
        "AND received_at >= $2 AND received_at <= $3 "
        "AND virtual_token_reserves > 0 ORDER BY received_at",
        mint, start, end)
    return [(r["received_at"], r["price"]) for r in rows
            if r["price"] is not None]


async def _curve_observation_points(conn, mint: str, start: datetime,
                                    end: datetime) -> list:
    rows = await conn.fetch(
        "SELECT derived_at, price_sol::float8 AS price "
        "FROM collector_curve_market_observations WHERE mint=$1 "
        "AND derived_at >= $2 AND derived_at <= $3 "
        "AND price_sol IS NOT NULL ORDER BY derived_at",
        mint, start, end)
    return [(r["derived_at"], r["price"]) for r in rows]


_PRICE_SOURCES = (
    ("market_snapshots", _snapshot_points),
    ("curve_quotes", _quote_points),
    ("pump_trade_events", _trade_event_points),
    ("curve_observations", _curve_observation_points),
)


async def _label_sweep(conn, now: datetime, stats: dict) -> None:
    rows = await conn.fetch(
        "SELECT id, mint, detected_at, price_source FROM"
        " collector_flow_signals WHERE label_status IN ('pending','partial')"
        " AND detected_at < $1 ORDER BY detected_at LIMIT $2",
        now - timedelta(seconds=300), LABEL_SWEEP_LIMIT)
    for row in rows:
        t0 = row["detected_at"]
        start = t0 - timedelta(seconds=LABEL_TOLERANCE_BEFORE_S)
        end = t0 + timedelta(seconds=3600 + LABEL_TOLERANCE_AFTER_S)
        sources = _PRICE_SOURCES
        if row["price_source"]:
            sources = tuple(s for s in _PRICE_SOURCES
                            if s[0] == row["price_source"]) or _PRICE_SOURCES
        labels = None
        used = None
        for name, fetch in sources:
            points = await fetch(conn, row["mint"], start, end)
            labels = compute_labels(points, t0)
            if labels is not None:
                used = name
                break
        if labels is None:
            if now > t0 + timedelta(seconds=4500):
                await conn.execute(
                    "UPDATE collector_flow_signals SET"
                    " label_status='no_price_t0', labeled_at=$2 WHERE id=$1",
                    row["id"], now)
                stats["labels_no_price"] += 1
            continue
        if labels["ret_60m"] is not None:
            status = "complete"
        elif any(labels[k] is not None for k in
                 ("ret_5m", "ret_15m", "mfe_60m")):
            status = "partial"
        else:
            status = "partial"
        await conn.execute(
            "UPDATE collector_flow_signals SET price_t0=$2,"
            " price_source=$3, ret_5m=$4, ret_15m=$5, ret_60m=$6,"
            " mfe_60m=$7, mae_60m=$8, label_status=$9, labeled_at=$10 "
            "WHERE id=$1",
            row["id"], labels["price_t0"], used, labels["ret_5m"],
            labels["ret_15m"], labels["ret_60m"], labels["mfe_60m"],
            labels["mae_60m"], status, now)
        stats["labels_written"] += 1


# --- pass driver --------------------------------------------------------------

async def run_once(pool) -> dict:
    stats = {name: 0 for name in (
        "net_flow_burst", "fresh_wallet_inflow", "cluster_co_entry",
        "graduation_approach", "whale_first_entry", "creator_add",
        "creator_exit", "labels_written", "labels_no_price", "ticks")}
    async with pool.acquire() as conn:
        await conn.execute("SET statement_timeout = '30000'")
        now = datetime.now(timezone.utc)
        watermark = await conn.fetchval(
            "SELECT last_window_end FROM collector_flow_signal_state "
            "WHERE id=1")
        last_tick = _floor_grid(now - timedelta(seconds=10))
        if watermark is None:
            first_tick = last_tick - timedelta(
                seconds=2 * GRID_SECONDS)
        else:
            first_tick = watermark + timedelta(seconds=GRID_SECONDS)
        ticks = []
        tick = first_tick
        while tick <= last_tick and len(ticks) < MAX_TICKS_PER_PASS:
            ticks.append(tick)
            tick += timedelta(seconds=GRID_SECONDS)
        range_start = (watermark if watermark is not None
                       else ticks[0] - timedelta(seconds=GRID_SECONDS))
        for tick in ticks:
            await _detect_windowed(conn, tick, stats)
            stats["ticks"] += 1
        if ticks:
            await _detect_event_driven(conn, range_start, ticks[-1], stats)
            await conn.execute(
                "INSERT INTO collector_flow_signal_state"
                " (id, last_window_end, updated_at) VALUES (1, $1, now()) "
                "ON CONFLICT (id) DO UPDATE SET last_window_end=$1,"
                " updated_at=now()", ticks[-1])
        await _label_sweep(conn, now, stats)
    return stats


async def _amain(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="collector.flow_signals")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--once", action="store_true")
    group.add_argument("--loop", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if not flow_signals_enabled():
        LOG.info("flow_signals disabled by COLLECTOR_FLOW_SIGNALS_ENABLED")
        return 0
    import asyncpg  # lazy: pure logic and tests must not require it

    database_url = os.environ.get("DATABASE_URL", "")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required")
    pool = await asyncpg.create_pool(
        database_url, min_size=1, max_size=2, command_timeout=40)
    try:
        while True:
            stats = await run_once(pool)
            LOG.info("flow_signals pass: %s", stats)
            if args.once:
                break
            await asyncio.sleep(GRID_SECONDS)
    finally:
        await pool.close()
    return 0


def main() -> None:
    raise SystemExit(asyncio.run(_amain()))


if __name__ == "__main__":
    main()
