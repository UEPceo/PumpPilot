"""Perps strategy layer: features and pre-registered rules over P1 data.

Every rule here was designed before the shadow runtime existed
(strategy design doc 2026-12-27; spec section 4) and is stated as a
falsifiable hypothesis with its rejection conditions. The shadow
cohort -- not enthusiasm -- decides which families live.

Families:

- ``premium_reversion`` (F5). Hypothesis: an extreme premium (mark
  persistently away from oracle, the quantity that drives funding)
  marks a crowded side whose pressure mean-reverts. Rule: premium
  z-score >= +2 against the trailing 7 days of collected snapshots
  opens a SHORT, <= -2 opens a LONG; the position exits when the
  premium normalizes (|z| <= 0.5), at a 3% adverse price stop, or at
  24 h. Falsified if its sealed cohort fails the promotion gates.
- ``funding_contrarian`` (F3). Hypothesis: an hourly funding rate in
  the extreme tails of its own trailing 90-day distribution marks
  crowded positioning that underperforms forward. Rule: percentile
  >= 97.5 opens a SHORT, <= 2.5 opens a LONG; exit when the
  percentile returns to [25, 75], at a 3% adverse stop, or at 48 h.
  The design doc rates this prior weak; it runs because it is cheap
  to falsify on collected data, not because it is believed.
- ``momentum_control`` (F1, CONTROL ONLY). The exact time-series
  momentum rule the offline evaluation refuted (0/288 buckets,
  walk-forward PF 0.92): trailing 7-day sign of the mid return,
  re-evaluated daily, 24 h hold. It exists as the harness baseline:
  if the control "wins" in shadow while the designed families lose,
  the harness itself is suspect and gets audited before any family
  is promoted. It can never be promoted on its own shadow verdict
  without a fresh pre-registered hypothesis.

F4 (OI-confirmed momentum) is deliberately NOT implemented: there
is no OI history to compute point-in-time features against until
the P1 collection has accumulated; it enters only through a later
pre-registration once >= 30 days of collected OI exist (the
P1 -> P2 gate), never retrofitted onto data it did not watch.

Variants (pre-registered 2026-12-29, operator order: aggressive
in perps without sacrificing profitability). Every family except
the control runs in two arms, ``strict`` (the baseline above) and
``aggressive``: more sensitive entry thresholds (F5 z >= 1.5, F3
percentile >= 95 / <= 5) and a higher leverage tier carried by the
shadow mode row. Exits, the 3% price stop, the time stops and the
section 5.3 liquidation-distance gate are IDENTICAL in both arms:
aggressiveness is signal frequency and tier, never weaker risk
gates. Each arm seals its outcomes under its own variant label and
the learner buckets by variant, so the aggressive arm is promoted
or discarded on its own net-R evidence under the same gates as
the baseline -- it never replaces or speaks for the baseline.
``momentum_control`` has NO aggressive arm: it is the exact
refuted rule kept as the harness baseline, and a more sensitive
momentum rule would be a new hypothesis, not a variant of the
control.

Features are computed point-in-time from collected rows only:
premium/funding series from ``perps_asset_snapshots`` and
``perps_funding_history``, realized volatility from snapshot mids,
OI change from snapshots. A feature whose history is insufficient
is None, and a None feature is a named reject, never a default.
"""
from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal

# --- pre-registered rule constants (design doc 2026-12-27) ---------
PREMIUM_Z_ENTER = Decimal("2")
PREMIUM_Z_EXIT = Decimal("0.5")
PREMIUM_WINDOW = timedelta(days=7)
PREMIUM_MIN_SAMPLES = 200  # ~17 h of 5-min snapshots
FUNDING_PCT_ENTER_HIGH = Decimal("97.5")
FUNDING_PCT_ENTER_LOW = Decimal("2.5")
# --- aggressive variant (pre-registered 2026-12-29) ----------------
# Entry thresholds only. Exit bands, stops and holds below are
# shared by both arms on purpose: the experiment isolates the
# entry-threshold and leverage effects, nothing else.
VARIANTS = ("strict", "aggressive")
PREMIUM_Z_ENTER_AGGRESSIVE = Decimal("1.5")
FUNDING_PCT_ENTER_HIGH_AGGRESSIVE = Decimal("95")
FUNDING_PCT_ENTER_LOW_AGGRESSIVE = Decimal("5")
FUNDING_PCT_EXIT_LOW = Decimal("25")
FUNDING_PCT_EXIT_HIGH = Decimal("75")
FUNDING_WINDOW = timedelta(days=90)
FUNDING_MIN_SAMPLES = 24 * 14  # two weeks of hourly settlements
PRICE_STOP_PCT = Decimal("0.03")
PREMIUM_MAX_HOLD = timedelta(hours=24)
FUNDING_MAX_HOLD = timedelta(hours=48)
CONTROL_LOOKBACK = timedelta(days=7)
CONTROL_MAX_HOLD = timedelta(hours=24)
CONTROL_MIN_SAMPLES = 200
# Distance-to-liquidation entry gate (spec 5.3): the liquidation
# price must sit at least this many trailing-24h realized-volatility
# units away from entry. The offline research entered at 3-5x weekly
# vol and still liquidated on multi-day drift, so the gate is a
# necessary condition, never a sufficient one.
LIQ_DISTANCE_VOL_MULT = Decimal("4")
MIN_SNAPSHOTS_FOR_VOL = 100


def rule_params(strategy: str, variant: str = "strict") -> dict:
    """Entry thresholds for one (strategy, variant) arm.

    The strict arm is the pre-registered baseline of the design
    doc; the aggressive arm (2026-12-29) widens only the entry
    band. The control ignores the variant axis entirely: there is
    exactly one control rule, the refuted one.
    """
    aggressive = variant == "aggressive"
    if strategy == "premium_reversion":
        return {
            "z_enter": (PREMIUM_Z_ENTER_AGGRESSIVE if aggressive
                        else PREMIUM_Z_ENTER),
            "z_exit": PREMIUM_Z_EXIT,
        }
    if strategy == "funding_contrarian":
        return {
            "pct_high": (FUNDING_PCT_ENTER_HIGH_AGGRESSIVE if aggressive
                         else FUNDING_PCT_ENTER_HIGH),
            "pct_low": (FUNDING_PCT_ENTER_LOW_AGGRESSIVE if aggressive
                        else FUNDING_PCT_ENTER_LOW),
            "pct_exit_low": FUNDING_PCT_EXIT_LOW,
            "pct_exit_high": FUNDING_PCT_EXIT_HIGH,
        }
    return {}


def _mean(values: list[Decimal]) -> Decimal:
    return sum(values) / Decimal(len(values))


def _pstdev(values: list[Decimal], mean: Decimal) -> Decimal:
    if len(values) < 2:
        return Decimal(0)
    var = sum((v - mean) ** 2 for v in values) / Decimal(len(values))
    return var.sqrt()


def zscore(series: list[Decimal], current: Decimal) -> Decimal | None:
    """Z of the current value against the trailing series (excluded)."""
    if len(series) < 2:
        return None
    mean = _mean(series)
    sd = _pstdev(series, mean)
    if sd <= 0:
        return None
    return (current - mean) / sd


def percentile_rank(series: list[Decimal], current: Decimal) -> Decimal | None:
    """Percentile (0..100) of current within the trailing series."""
    if not series:
        return None
    below = sum(1 for v in series if v <= current)
    return Decimal(below) / Decimal(len(series)) * Decimal(100)


def realized_vol_pct(mids: list[Decimal],
                     step_seconds: float) -> Decimal | None:
    """Realized vol of log returns, scaled to a 24 h move (percent).

    ``mids`` are consecutive snapshot mids spaced ``step_seconds``
    apart; the result expresses the expected absolute 24 h move so
    the liquidation-distance gate compares like with like.
    """
    if len(mids) < 3:
        return None
    rets = []
    for prev, cur in zip(mids, mids[1:]):
        if prev > 0 and cur > 0:
            rets.append(Decimal(str(math.log(float(cur / prev)))))
    if len(rets) < 2:
        return None
    mean = _mean(rets)
    sd = _pstdev(rets, mean)
    steps_per_day = Decimal(str(86400.0 / step_seconds))
    return sd * steps_per_day.sqrt() * Decimal(100)


def build_features(now: datetime, snapshots: list[dict],
                   funding_rows: list[dict]) -> dict:
    """Point-in-time features from collected rows for one asset.

    ``snapshots``: ascending collected asset snapshots (dicts with
    observed_at, premium, mid_px, mark_px, oracle_px,
    open_interest); ``funding_rows``: ascending hourly settlements
    (funding_time, funding_rate, premium). Only rows at or before
    ``now`` are used; the latest snapshot is the decision point.
    """
    snaps = [s for s in snapshots if s["observed_at"] <= now]
    features: dict = {"as_of": now.isoformat()}
    if not snaps:
        features["data_status"] = "no_snapshots"
        return features
    latest = snaps[-1]
    features["data_status"] = "ok"
    features["mark_px"] = latest.get("mark_px")
    features["oracle_px"] = latest.get("oracle_px")
    features["mid_px"] = latest.get("mid_px")

    premium_series = [
        s["premium"] for s in snaps
        if s["observed_at"] >= now - PREMIUM_WINDOW
        and s.get("premium") is not None]
    current_premium = latest.get("premium")
    features["premium_samples"] = len(premium_series)
    features["premium_z"] = (
        zscore(premium_series[:-1], current_premium)
        if current_premium is not None
        and len(premium_series) >= PREMIUM_MIN_SAMPLES else None)

    funding = [r for r in funding_rows if r["funding_time"] <= now]
    trailing = [r["funding_rate"] for r in funding
                if r["funding_time"] >= now - FUNDING_WINDOW]
    features["funding_samples"] = len(trailing)
    features["funding_pct"] = (
        percentile_rank(trailing[:-1], trailing[-1])
        if len(trailing) >= FUNDING_MIN_SAMPLES else None)
    features["funding_now"] = trailing[-1] if trailing else None

    day_ago = now - timedelta(hours=24)
    recent = [s for s in snaps if s["observed_at"] >= day_ago]
    mids = [s["mid_px"] for s in recent if s.get("mid_px") is not None]
    features["rv_24h_pct"] = (
        realized_vol_pct(mids, _median_step_seconds(recent))
        if len(mids) >= MIN_SNAPSHOTS_FOR_VOL else None)

    week = [s for s in snaps if s["observed_at"] >= now - CONTROL_LOOKBACK]
    week_mids = [s["mid_px"] for s in week if s.get("mid_px") is not None]
    features["control_samples"] = len(week_mids)
    if len(week_mids) >= CONTROL_MIN_SAMPLES and week_mids[0] > 0:
        features["control_ret"] = (
            week_mids[-1] / week_mids[0] - Decimal(1))
    else:
        features["control_ret"] = None

    oi_now = latest.get("open_interest")
    oi_day = next(
        (s["open_interest"] for s in reversed(snaps)
         if s["observed_at"] <= day_ago
         and s.get("open_interest") is not None), None)
    features["oi_change_24h_pct"] = (
        (oi_now / oi_day - Decimal(1)) * Decimal(100)
        if oi_now is not None and oi_day not in (None, 0) else None)
    features["vol_regime"] = _vol_regime(features.get("rv_24h_pct"))
    return features


def _median_step_seconds(snaps: list[dict]) -> float:
    """Median spacing of consecutive snapshots, in seconds.

    The realized-vol scaling must follow the collection's real
    cadence, not an assumed one: the cadence is an env knob (300 s
    at launch, 120 s since the 2026-12-29 variant addendum), and a
    hard-coded step would silently mis-scale the volatility the
    section 5.3 gate compares against. Falls back to 300 s when the
    spacing cannot be derived.
    """
    deltas = sorted(
        (b["observed_at"] - a["observed_at"]).total_seconds()
        for a, b in zip(snaps, snaps[1:])
        if b["observed_at"] > a["observed_at"])
    if not deltas:
        return 300.0
    mid = len(deltas) // 2
    if len(deltas) % 2:
        return float(deltas[mid])
    return float((deltas[mid - 1] + deltas[mid]) / 2)


def _vol_regime(rv_pct: Decimal | None) -> str:
    """Coarse vol regime label for the learner buckets.

    Absolute bands (majors, 24 h realized vol): the bucket axis only
    needs to separate calm from violent tape; it is recalibrated
    only through a pre-registered change, never silently.
    """
    if rv_pct is None:
        return "unknown"
    if rv_pct < Decimal("2"):
        return "low"
    if rv_pct < Decimal("5"):
        return "mid"
    return "high"


def entry_signal(strategy: str, features: dict,
                 variant: str = "strict") -> dict:
    """Pre-registered entry rule -> {enter, side, reason, ...}.

    A reject always names its reason; an insufficient history is a
    reject, never a default entry. ``variant`` selects the arm's
    entry band (see rule_params); the control ignores it.
    """
    if features.get("data_status") != "ok":
        return {"enter": False, "reason": "no_snapshots"}
    if strategy == "premium_reversion":
        z_enter = rule_params(strategy, variant)["z_enter"]
        z = features.get("premium_z")
        if z is None:
            return {"enter": False, "reason": "premium_history_insufficient"}
        if z >= z_enter:
            return {"enter": True, "side": "short",
                    "reason": "premium_z_high", "signal_value": str(z)}
        if z <= -z_enter:
            return {"enter": True, "side": "long",
                    "reason": "premium_z_low", "signal_value": str(z)}
        return {"enter": False, "reason": "premium_z_inside_band",
                "signal_value": str(z)}
    if strategy == "funding_contrarian":
        params = rule_params(strategy, variant)
        pct = features.get("funding_pct")
        if pct is None:
            return {"enter": False, "reason": "funding_history_insufficient"}
        if pct >= params["pct_high"]:
            return {"enter": True, "side": "short",
                    "reason": "funding_pct_extreme_high",
                    "signal_value": str(pct)}
        if pct <= params["pct_low"]:
            return {"enter": True, "side": "long",
                    "reason": "funding_pct_extreme_low",
                    "signal_value": str(pct)}
        return {"enter": False, "reason": "funding_pct_inside_band",
                "signal_value": str(pct)}
    if strategy == "momentum_control":
        ret = features.get("control_ret")
        if ret is None:
            return {"enter": False, "reason": "control_history_insufficient"}
        if ret > 0:
            return {"enter": True, "side": "long",
                    "reason": "control_trailing_return_positive",
                    "signal_value": str(ret)}
        if ret < 0:
            return {"enter": True, "side": "short",
                    "reason": "control_trailing_return_negative",
                    "signal_value": str(ret)}
        return {"enter": False, "reason": "control_trailing_return_zero"}
    return {"enter": False, "reason": "unknown_strategy"}


def exit_signal(strategy: str, features: dict, position: dict,
                now: datetime, variant: str = "strict") -> dict:
    """Pre-registered exit rule for an open shadow position.

    Price stop and liquidation are the risk mirror's business; this
    covers the strategy exits: normalization/reversal, adverse price
    stop (checked against the position's stop price by the runtime)
    and the time stop. Exit bands are shared by both arms; only the
    F5 reversal check uses the arm's own entry band, so a position
    is closed by the same signal strength that could have opened
    its mirror image in the same arm.
    """
    if now >= position["max_hold_until"]:
        return {"exit": True, "reason": "time_stop"}
    if strategy == "premium_reversion":
        params = rule_params(strategy, variant)
        z = features.get("premium_z")
        if z is not None and abs(z) <= params["z_exit"]:
            return {"exit": True, "reason": "signal_normalized"}
        if z is not None and position["side"] == "short" and z <= -params["z_enter"]:
            return {"exit": True, "reason": "signal_reversed"}
        if z is not None and position["side"] == "long" and z >= params["z_enter"]:
            return {"exit": True, "reason": "signal_reversed"}
        return {"exit": False, "reason": "hold"}
    if strategy == "funding_contrarian":
        params = rule_params(strategy, variant)
        pct = features.get("funding_pct")
        if pct is not None and params["pct_exit_low"] <= pct <= params["pct_exit_high"]:
            return {"exit": True, "reason": "signal_normalized"}
        return {"exit": False, "reason": "hold"}
    if strategy == "momentum_control":
        ret = features.get("control_ret")
        if ret is not None and (
                (position["side"] == "long" and ret < 0)
                or (position["side"] == "short" and ret > 0)):
            return {"exit": True, "reason": "signal_reversed"}
        return {"exit": False, "reason": "hold"}
    return {"exit": False, "reason": "hold"}


def stop_price_for(entry_price: Decimal, side: str) -> Decimal:
    """The pre-registered 3% adverse price stop."""
    if side == "long":
        return entry_price * (Decimal(1) - PRICE_STOP_PCT)
    return entry_price * (Decimal(1) + PRICE_STOP_PCT)


def max_hold_for(strategy: str, entry_time: datetime) -> datetime:
    if strategy == "premium_reversion":
        return entry_time + PREMIUM_MAX_HOLD
    if strategy == "funding_contrarian":
        return entry_time + FUNDING_MAX_HOLD
    return entry_time + CONTROL_MAX_HOLD


def liq_distance_ok(entry_price: Decimal, liq_price: Decimal,
                    rv_24h_pct: Decimal | None) -> tuple[bool, str]:
    """Spec 5.3 distance-to-liquidation gate, in vol units."""
    if rv_24h_pct is None:
        return False, "vol_unknown"
    if entry_price <= 0:
        return False, "entry_price_invalid"
    dist_pct = abs(entry_price - liq_price) / entry_price * Decimal(100)
    if dist_pct >= LIQ_DISTANCE_VOL_MULT * rv_24h_pct:
        return True, "liq_distance_ok"
    return False, "liq_distance_too_close"
