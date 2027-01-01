"""Perps exit lab: paired trailing-stop counterfactuals (read-only).

One-shot operator CLI in the perps_cohort_report pattern. For
every sealed shadow outcome it replays the asset's own collected
mark path (perps_asset_snapshots between entry and the designed
exit) and asks what a trailing stop would have sealed instead,
on a small pre-registered grid. The comparison is PAIRED -- same
entry, same sampled path, same fee/funding conventions -- so it
isolates the exit rule, which is the one design axis the live
shadow cannot A/B without spending its scarce position slots on
duplicate positions.

Method and its declared approximations:

- The trailing rule is denominated in units of the position's
  own designed stop distance (the 3% price stop): once the mark
  has moved favourably by ``activation`` x stop distance, the
  exit arms; the position seals when the mark retraces
  ``trail`` x stop distance from its favourable peak. Grid:
  activation in {0.5, 1.0}, trail in {0.5, 1.0}.
- Second grid, pre-registered 2027-01-01 (adaptation, point E):
  the stop-unit grid never acted on the completed calibration
  (acted=0 everywhere: a 1.5% activation is unreachable inside
  holds whose whole excursion is 20-130 bps), so the same rule
  is also denominated in raw price bps of entry -- activation
  in {25, 50} bps, trail in {15, 30} bps. Both grids are
  reported side by side; neither is favoured in advance.
- If the trailing rule never triggers before the designed exit,
  the counterfactual IS the designed outcome (same exit, same
  net R) -- the rule can only differ where it would have acted.
- The counterfactual exit is priced with the outcome's recorded
  entry slippage (the exit slippage the runtime used was not
  persisted; same book family, declared approximation) and the
  venue taker fee at the counterfactual price. Funding is the
  designed outcome's average cost per settlement times the
  settlements actually due before the counterfactual exit --
  again declared: it assumes a flat per-settlement cost, which
  understates funding variance but never invents a settlement.
- Liquidations and data_gap seals are excluded: a trailing rule
  is meaningless against a venue liquidation, and a data gap
  means the path was not watched.
- The path is the runtime's own sampled path (120 s snapshots):
  intra-interval peaks are invisible to the lab exactly as they
  are to the runtime, which is the honest comparison for this
  harness -- and the reason the WebSocket question is probed
  separately.

Nothing here is scheduled, enabled or read by any runtime path;
the lab authorizes nothing. If a grid point dominates the
designed exits across a real cohort, the follow-up is a
pre-registered live shadow exit variant, not a quiet rule swap.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal

import asyncpg

from .database_url_guard import validated_database_url
from .perps_position import TAKER_FEE_RATE
from .perps_shadow import _json_object
from .perps_strategy import PRICE_STOP_PCT

VENUE = "hyperliquid"

# Pre-registered grid, in units of the designed stop distance.
GRID = tuple(
    (Decimal(a), Decimal(t))
    for a in ("0.5", "1.0") for t in ("0.5", "1.0"))

# Second pre-registered grid (2027-01-01), in raw price bps of
# entry: (activation_bps, trail_bps).
BPS_GRID = tuple(
    (Decimal(a), Decimal(t))
    for a in ("25", "50") for t in ("15", "30"))


def bps_grid_key(activation_bps: Decimal, trail_bps: Decimal) -> str:
    return f"bps{activation_bps}/trail{trail_bps}"

OUTCOMES_SQL = """
SELECT position_id, strategy, variant, asset, side, leverage,
       margin_usd, size, entry_time, exit_time, entry_price,
       entry_fee_usd, funding_paid_usd, net_r, exit_reason,
       outcome_class, fee_state
FROM perps_shadow_outcomes
WHERE venue = $1
ORDER BY entry_time
"""

MARKS_SQL = """
SELECT observed_at, mark_px FROM perps_asset_snapshots
WHERE venue = $1 AND asset = $2
  AND observed_at >= $3 AND observed_at <= $4
ORDER BY observed_at ASC
"""

FUNDING_SQL = """
SELECT funding_time FROM perps_funding_history
WHERE venue = $1 AND asset = $2
  AND funding_time > $3 AND funding_time <= $4
ORDER BY funding_time ASC
"""


def grid_key(activation: Decimal, trail: Decimal) -> str:
    return f"act{activation}/trail{trail}"


def simulate_trailing(marks: list[dict], side: str,
                      entry_price: Decimal, stop_dist: Decimal,
                      activation: Decimal, trail: Decimal):
    """First trailing trigger on the sampled mark path, or None.

    ``marks`` are the collected snapshots strictly after entry,
    up to and including the designed exit. Returns
    (exit_time, exit_mark) at the first snapshot where the
    retracement from the favourable peak reaches the trail
    distance, once the peak has reached the activation distance.
    """
    sign = Decimal(1) if side == "long" else Decimal(-1)
    peak_gain = Decimal(0)
    armed = False
    for row in marks:
        mark = row["mark_px"]
        if mark is None:
            continue
        gain = sign * (mark - entry_price)
        if gain > peak_gain:
            peak_gain = gain
        if peak_gain >= activation * stop_dist:
            armed = True
        if armed and peak_gain - gain >= trail * stop_dist:
            return row["observed_at"], mark
    return None


def counterfactual_net_r(outcome: dict, marks: list[dict],
                         funding_times: list[datetime],
                         activation: Decimal,
                         trail: Decimal) -> Decimal:
    """Net R of one outcome under one trailing grid point (pure).

    Falls back to the designed net R whenever the trailing rule
    would not have acted first -- the paired-comparison
    convention documented in the module docstring.
    """
    return _counterfactual(
        outcome, marks, funding_times,
        outcome["entry_price"] * PRICE_STOP_PCT, activation, trail)


def counterfactual_net_r_bps(outcome: dict, marks: list[dict],
                             funding_times: list[datetime],
                             activation_bps: Decimal,
                             trail_bps: Decimal) -> Decimal:
    """The bps grid point: distances are raw bps of entry price.

    Expressed through the same simulator by taking the stop
    distance as the activation distance itself and the trail as
    its fraction, so both grids share one arithmetic path.
    """
    stop_dist = outcome["entry_price"] * activation_bps / Decimal(10000)
    return _counterfactual(
        outcome, marks, funding_times, stop_dist, Decimal(1),
        trail_bps / activation_bps)


def _counterfactual(outcome: dict, marks: list[dict],
                    funding_times: list[datetime],
                    stop_dist: Decimal, activation: Decimal,
                    trail: Decimal) -> Decimal:
    designed_r = outcome["net_r"]
    entry_price = outcome["entry_price"]
    trigger = simulate_trailing(
        marks, outcome["side"], entry_price, stop_dist,
        activation, trail)
    if trigger is None:
        return designed_r
    exit_time, exit_mark = trigger
    if exit_time >= outcome["exit_time"]:
        return designed_r
    fee_state = outcome.get("fee_state") or {}
    if isinstance(fee_state, str):
        fee_state = _json_object(fee_state)
    slip_raw = fee_state.get("slippage_bps")
    slip = Decimal(slip_raw) if slip_raw is not None else Decimal(0)
    sign = Decimal(1) if outcome["side"] == "long" else Decimal(-1)
    # Exit fill: adverse slippage against the exiting side.
    fill = exit_mark * (
        Decimal(1) - sign * slip / Decimal(10000))
    size = outcome["size"]
    gross = sign * (fill - entry_price) * size
    exit_fee = TAKER_FEE_RATE * size * fill
    # Funding: designed average cost per settlement, times the
    # settlements due strictly before the counterfactual exit.
    total_settlements = len(funding_times)
    if total_settlements:
        due = sum(1 for t in funding_times if t <= exit_time)
        funding = (outcome["funding_paid_usd"]
                   * Decimal(due) / Decimal(total_settlements))
    else:
        funding = Decimal(0)
    net = gross - outcome["entry_fee_usd"] - exit_fee - funding
    return net / outcome["margin_usd"]


def build_lab(cases: list[dict]) -> dict:
    """Paired designed-vs-trailing stats per bucket (pure).

    Each case: {"outcome": ..., "marks": [...],
    "funding_times": [...]}. Only closed, non-data_gap outcomes
    are eligible; the caller filters, the lab counts what it was
    given and reports exclusions it can see.
    """
    buckets: dict[str, dict] = {}
    eligible = 0
    for case in cases:
        outcome = case["outcome"]
        if outcome["outcome_class"] != "closed":
            continue
        if outcome["exit_reason"] == "data_gap":
            continue
        eligible += 1
        key = "|".join([
            outcome["strategy"], outcome.get("variant", "strict"),
            outcome["asset"], f"{int(outcome['leverage'])}x"])
        bucket = buckets.setdefault(key, {
            "n": 0, "designed_sum_R": Decimal(0),
            "grid": {**{grid_key(a, t): {
                "sum_R": Decimal(0), "diff_sum": Decimal(0),
                "acted": 0, "improved": 0}
                for a, t in GRID},
                **{bps_grid_key(a, t): {
                    "sum_R": Decimal(0), "diff_sum": Decimal(0),
                    "acted": 0, "improved": 0}
                    for a, t in BPS_GRID}},
        })
        bucket["n"] += 1
        designed = outcome["net_r"]
        bucket["designed_sum_R"] += designed
        points = [(grid_key(a, t), counterfactual_net_r(
            outcome, case["marks"], case["funding_times"], a, t))
            for a, t in GRID]
        points += [(bps_grid_key(a, t), counterfactual_net_r_bps(
            outcome, case["marks"], case["funding_times"], a, t))
            for a, t in BPS_GRID]
        for gkey, cf in points:
            cell = bucket["grid"][gkey]
            cell["sum_R"] += cf
            cell["diff_sum"] += cf - designed
            if cf != designed:
                cell["acted"] += 1
            if cf > designed:
                cell["improved"] += 1
    for bucket in buckets.values():
        n = bucket["n"]
        bucket["designed_mean_R"] = bucket["designed_sum_R"] / n
        for cell in bucket["grid"].values():
            cell["mean_R"] = cell["sum_R"] / n
            cell["mean_diff_R"] = cell["diff_sum"] / n
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "eligible_outcomes": eligible,
        "buckets": buckets,
    }


def render_text(report: dict) -> str:
    """Stable plain-text rendering of the exit lab (pure)."""
    lines = [
        "perps exit lab (paired trailing counterfactuals) "
        f"generated_at={report['generated_at']}",
        f"eligible_outcomes={report['eligible_outcomes']}",
    ]
    if not report["buckets"]:
        lines.append("buckets: none (no eligible sealed outcomes yet)")
    for key, bucket in report["buckets"].items():
        lines.append(
            f"bucket {key}: n={bucket['n']} "
            f"designed_mean_R={bucket['designed_mean_R']:.4f}")
        for gkey, cell in bucket["grid"].items():
            lines.append(
                f"  {gkey}: mean_R={cell['mean_R']:.4f} "
                f"mean_diff_R={cell['mean_diff_R']:+.4f} "
                f"acted={cell['acted']} improved={cell['improved']}")
    return "\n".join(lines) + "\n"


async def _fetch_cases(venue: str) -> list[dict]:
    pool = await asyncpg.create_pool(
        validated_database_url(os.getenv("DATABASE_URL")),
        min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(OUTCOMES_SQL, venue)
            cases = []
            for row in rows:
                outcome = dict(row)
                marks = [dict(r) for r in await conn.fetch(
                    MARKS_SQL, venue, outcome["asset"],
                    outcome["entry_time"], outcome["exit_time"])]
                funding = await conn.fetch(
                    FUNDING_SQL, venue, outcome["asset"],
                    outcome["entry_time"], outcome["exit_time"])
                cases.append({
                    "outcome": outcome, "marks": marks,
                    "funding_times": [r["funding_time"]
                                      for r in funding]})
    finally:
        await pool.close()
    return cases


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Perps exit lab: paired trailing-stop "
                    "counterfactuals over sealed outcomes "
                    "(read-only).")
    parser.add_argument("--venue", default=VENUE)
    parser.add_argument("--json", action="store_true",
                        help="emit the report as JSON")
    args = parser.parse_args(argv)
    cases = asyncio.run(_fetch_cases(args.venue))
    report = build_lab(cases)
    if args.json:
        json.dump(report, sys.stdout, indent=2, default=str)
        sys.stdout.write("\n")
    else:
        sys.stdout.write(render_text(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
