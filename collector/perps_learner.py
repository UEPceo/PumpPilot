"""Perps learner: sealed-outcome cohort and promotion gates.

Port of the offline research learner (2026-12-27) to the repo,
reading the shadow runtime's sealed outcomes. Deliberately
standalone: no state, cohort or code path is shared with the spot
NetEdgeLearner (spec section 6.5). Buckets are
``strategy | variant | asset | vol_regime | leverage`` -- the
design doc's axes, with the strategy family explicit because
promotion is decided per family, never for "perps" as a whole,
and the variant axis (spec addendum 2026-12-29) explicit because
the aggressive arm is a separate experiment from the strict
baseline: each arm is promoted or discarded on its own net-R
evidence under the identical gates below, and neither arm's
outcomes ever count toward the other's cohort.

Promotion gates (shadow -> operational PAPER), pre-registered in
the spec addendum:

- n >= 30 sealed outcomes in the bucket, spanning >= 2 distinct
  30-day windows with >= 10 outcomes each;
- Newey-West (HAC) one-sided 95% lower confidence bound of the mean
  net R > 0 (net of fees, funding and slippage, by construction of
  the sealed outcome);
- profit factor on net R >= 1.35;
- max drawdown of the cumulative net-R curve <= 15 R;
- ZERO liquidations in the bucket: any liquidation bars promotion
  until a human-reviewed post-mortem is attached (spec 5.4).

A bucket that fails stays in shadow and keeps collecting; a family
whose buckets keep failing across two full window pairs is a
falsified hypothesis and is retired by a pre-registered note, not
by quietly widening the gates.
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timezone

MIN_N = 30
MIN_WINDOWS = 2
MIN_PER_WINDOW = 10
MIN_PF = 1.35
MAX_DD_R = 15.0
WINDOW_MS = 30 * 24 * 3600_000
# Shrinkage prior scale for the REPORTED posterior mean of R
# (adaptation 2027-01-01, point D): a declared N(0, tau) prior on
# a bucket's true mean R. It only tempers how the cohort report
# presents small-n buckets; the promotion gates above never read
# the posterior -- they run on the raw net R and its NW bound.
SHRINKAGE_TAU = 0.02


def _wilson_lcb(wins: int, n: int, z: float = 1.645) -> float:
    if n == 0:
        return 0.0
    p = wins / n
    denom = 1.0 + z * z / n
    centre = p + z * z / (2 * n)
    margin = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return max(0.0, (centre - margin) / denom)


def _nw_lcb_mean(values: list[float], z: float = 1.645) -> float:
    """One-sided 95% Newey-West LCB for the mean of a dependent series."""
    n = len(values)
    if n < 3:
        return float("-inf")
    mean = sum(values) / n
    dev = [v - mean for v in values]
    lag = int(4.0 * (n / 100.0) ** (2.0 / 9.0)) + 1
    gamma0 = sum(d * d for d in dev) / n
    var = gamma0
    for j in range(1, min(lag, n - 1) + 1):
        w = 1.0 - j / (lag + 1.0)
        cov = sum(dev[i] * dev[i - j] for i in range(j, n)) / n
        var += 2.0 * w * cov
    var = max(var, 1e-12)
    se = math.sqrt(var / n)
    return mean - z * se


def bucket_key(outcome: dict) -> str:
    features = outcome.get("features") or {}
    # Outcomes sealed before migration 171 carry no variant; they
    # are the strict baseline by construction (the column default
    # backfills them, and the feature pin names the arm as well).
    variant = (outcome.get("variant") or features.get("variant")
               or "strict")
    return (f"{outcome['strategy']}|{variant}|{outcome['asset']}|"
            f"{features.get('vol_regime', 'unknown')}|"
            f"{outcome['leverage']}x")


def bucket_stats(outcomes: list[dict]) -> dict:
    """Cohort statistics + promotion verdict for one bucket."""
    ordered = sorted(outcomes, key=lambda o: o["entry_time"])
    rs = [float(o["net_r"]) for o in ordered]
    n = len(rs)
    wins = [r for r in rs if r > 0]
    losses = [r for r in rs if r <= 0]
    gross_win = sum(wins)
    gross_loss = -sum(losses)
    pf = (gross_win / gross_loss) if gross_loss > 0 else (
        float("inf") if gross_win > 0 else 0.0)
    cum = peak = max_dd = 0.0
    for r in rs:
        cum += r
        peak = max(peak, cum)
        max_dd = max(max_dd, peak - cum)
    windows: dict[int, int] = defaultdict(int)
    for o in ordered:
        entry = o["entry_time"]
        if isinstance(entry, datetime):
            ms = int(entry.replace(tzinfo=timezone.utc).timestamp() * 1000)
        else:
            ms = int(entry)
        windows[ms // WINDOW_MS] += 1
    good_windows = sum(1 for c in windows.values() if c >= MIN_PER_WINDOW)
    liqs = sum(1 for o in ordered if o["outcome_class"] != "closed")
    # Shrinkage posterior (report-only, adaptation 2027-01-01):
    # for a normal model with known within-bucket variance s^2
    # and prior N(0, tau^2) on the mean, the posterior mean is
    # sum_R / (n + s^2/tau^2); the prior contributes s^2/tau^2
    # pseudo-observations, reported as the effective-n increment
    # so a reader can see exactly how hard a small bucket was
    # pulled toward zero. With n < 2 there is no variance
    # estimate and the posterior is reported fully shrunk by the
    # n=1 pseudo-count convention s^2 = tau^2 (pseudo = 1).
    raw_mean = (sum(rs) / n) if n else 0.0
    if n >= 2:
        var = sum((r - raw_mean) ** 2 for r in rs) / (n - 1)
    else:
        var = SHRINKAGE_TAU ** 2
    pseudo = var / (SHRINKAGE_TAU ** 2)
    post_mean = (sum(rs) / (n + pseudo)) if n else 0.0
    exit_mix: dict[str, int] = {}
    for o in ordered:
        reason = o.get("exit_reason") or "unknown"
        exit_mix[reason] = exit_mix.get(reason, 0) + 1
    stats = {
        "n": n,
        "sum_R": sum(rs),
        "mean_R": raw_mean,
        "post_mean_R": post_mean,
        "n_effective": n + pseudo,
        "exit_mix": exit_mix,
        "pf": pf,
        "win_rate": (len(wins) / n) if n else 0.0,
        "wilson_lcb95_winrate": _wilson_lcb(len(wins), n),
        "nw_lcb95_mean_R": _nw_lcb_mean(rs),
        "max_dd_R": max_dd,
        "liquidations": liqs,
        "windows_ge10": good_windows,
        "total_funding_paid": sum(
            float(o["funding_paid_usd"]) for o in ordered),
        "total_fees": sum(
            float(o["entry_fee_usd"]) + float(o["exit_fee_usd"])
            for o in ordered),
    }
    reasons: list[str] = []
    if liqs > 0:
        verdict = "NOT_PROMOTED_LIQUIDATION_BAR"
        reasons.append(
            f"{liqs} liquidation(s) in bucket: post-mortem required")
    elif n < MIN_N:
        verdict = "NOT_PROMOTED"
        reasons.append(f"n={n} < {MIN_N}")
    elif good_windows < MIN_WINDOWS:
        verdict = "NOT_PROMOTED"
        reasons.append(
            f"windows with >={MIN_PER_WINDOW} outcomes: "
            f"{good_windows} < {MIN_WINDOWS}")
    elif stats["nw_lcb95_mean_R"] <= 0:
        verdict = "NOT_PROMOTED"
        reasons.append(
            f"NW LCB95 mean R = {stats['nw_lcb95_mean_R']:.4f} <= 0")
    elif pf < MIN_PF:
        verdict = "NOT_PROMOTED"
        reasons.append(f"PF = {pf:.2f} < {MIN_PF}")
    elif max_dd > MAX_DD_R:
        verdict = "NOT_PROMOTED"
        reasons.append(f"max DD = {max_dd:.1f}R > {MAX_DD_R}R")
    else:
        verdict = "PROMOTABLE"
    stats["verdict"] = verdict
    stats["verdict_reasons"] = reasons
    return stats


def evaluate_cohort(outcomes: list[dict]) -> dict[str, dict]:
    """Bucket stats for a list of sealed outcome dicts."""
    buckets: dict[str, list[dict]] = defaultdict(list)
    for outcome in outcomes:
        buckets[bucket_key(outcome)].append(outcome)
    return {k: bucket_stats(v) for k, v in sorted(buckets.items())}
