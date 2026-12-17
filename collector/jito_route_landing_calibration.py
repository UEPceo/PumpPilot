"""Research-only paired Jito landing calibration.

This module never submits transactions or recommends a tip from global tip-floor
percentiles. It requires matched treatment/control observations for the same
opportunity and reports a route/region/urgency/regime stratum only when sample
size, landing confidence, and paired incremental net expectancy all pass.
"""
from __future__ import annotations

from collections import defaultdict
from math import sqrt
from statistics import mean

MIN_PAIRED_OBSERVATIONS = 100
MIN_LANDING_WILSON_LCB = 0.80
Z_95 = 1.959963984540054


def _integer(value, name, *, minimum=0):
    if isinstance(value, bool):
        raise ValueError(f"{name}_invalid")
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name}_invalid") from exc
    if isinstance(value, str):
        if str(parsed) != value.strip():
            raise ValueError(f"{name}_invalid")
    elif parsed != value:
        raise ValueError(f"{name}_invalid")
    if parsed < minimum:
        raise ValueError(f"{name}_invalid")
    return parsed


def _signed_integer(value, name):
    if isinstance(value, bool):
        raise ValueError(f"{name}_invalid")
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{name}_invalid") from exc
    if isinstance(value, str):
        if str(parsed) != value.strip():
            raise ValueError(f"{name}_invalid")
    elif parsed != value:
        raise ValueError(f"{name}_invalid")
    return parsed


def wilson_lower_bound(successes: int, trials: int, z: float = Z_95) -> float | None:
    if trials <= 0 or successes < 0 or successes > trials:
        return None
    p = successes / trials
    z2 = z * z
    denominator = 1.0 + z2 / trials
    centre = p + z2 / (2.0 * trials)
    margin = z * sqrt((p * (1.0 - p) / trials) + z2 / (4.0 * trials * trials))
    bound = max(0.0, (centre - margin) / denominator)
    return 0.0 if bound < 1e-12 else bound


def hac_mean_lcb95(values: list[float]) -> float | None:
    """One-sided 95% Newey-West/Bartlett lower bound in observation order."""
    n = len(values)
    if n < 2:
        return None
    avg = mean(values)
    residuals = [value - avg for value in values]
    lag = min(n - 1, max(1, int(4 * (n / 100.0) ** (2.0 / 9.0))))
    long_run = sum(value * value for value in residuals) / n
    for offset in range(1, lag + 1):
        covariance = sum(residuals[i] * residuals[i - offset] for i in range(offset, n)) / n
        weight = 1.0 - offset / (lag + 1.0)
        long_run += 2.0 * weight * covariance
    variance = max(0.0, long_run) / n
    return avg - 1.6448536269514722 * sqrt(variance)


def _validate_pair(pair):
    if not isinstance(pair, dict):
        raise ValueError("pair_invalid")
    opportunity_id = str(pair.get("opportunity_id") or "").strip()
    if not opportunity_id:
        raise ValueError("opportunity_id_missing")
    treatment = pair.get("treatment")
    control = pair.get("control")
    if not isinstance(treatment, dict) or not isinstance(control, dict):
        raise ValueError("paired_arms_required")
    dimensions = ("route", "region", "urgency", "regime")
    for field in dimensions:
        left = str(treatment.get(field) or "").strip()
        right = str(control.get(field) or "").strip()
        if not left or left != right:
            raise ValueError(f"paired_{field}_mismatch")
    if control.get("landed") not in (True, False) or treatment.get("landed") not in (True, False):
        raise ValueError("landing_outcome_missing")
    tip = _integer(treatment.get("tip_lamports"), "tip_lamports")
    control_tip = _integer(control.get("tip_lamports", 0), "control_tip_lamports")
    if control_tip != 0:
        raise ValueError("control_arm_must_have_zero_tip")
    treatment_pnl = _signed_integer(treatment.get("realized_net_pnl_lamports"), "treatment_pnl")
    control_pnl = _signed_integer(control.get("realized_net_pnl_lamports"), "control_pnl")
    # PnL fields exclude Jito tip; subtract the full treatment tip conservatively.
    incremental_net = treatment_pnl - tip - control_pnl
    return opportunity_id, tuple(str(treatment[field]).strip() for field in dimensions), bool(treatment["landed"]), incremental_net, tip


def calibrate_paired_observations(rows):
    """Summarize matched randomized/controlled opportunities; diagnostics only."""
    groups = defaultdict(list)
    seen = set()
    excluded = defaultdict(int)
    for raw in rows:
        try:
            opportunity, bucket, landed, incremental_net, tip = _validate_pair(raw)
            if opportunity in seen:
                excluded["duplicate_opportunity"] += 1
                continue
            seen.add(opportunity)
            groups[bucket].append((landed, incremental_net, tip))
        except (ValueError, TypeError, KeyError) as exc:
            excluded[str(exc)] += 1

    results = []
    for bucket, observations in sorted(groups.items()):
        n = len(observations)
        landed = sum(item[0] for item in observations)
        deltas = [item[1] for item in observations]
        lower = wilson_lower_bound(landed, n)
        expectancy_lcb = hac_mean_lcb95(deltas)
        eligible = (
            n >= MIN_PAIRED_OBSERVATIONS
            and lower is not None and lower >= MIN_LANDING_WILSON_LCB
            and expectancy_lcb is not None and expectancy_lcb > 0
        )
        results.append({
            "route": bucket[0], "region": bucket[1], "urgency": bucket[2], "regime": bucket[3],
            "paired_observations": n, "treatment_landed": landed,
            "landing_rate": landed / n if n else None,
            "landing_wilson_lcb95": lower,
            "mean_incremental_net_lamports": mean(deltas) if deltas else None,
            "incremental_net_hac_lcb95_lamports": expectancy_lcb,
            "mean_tip_lamports": mean(item[2] for item in observations),
            "calibration_eligible": eligible,
        })
    return {
        "status": "reported" if results else "insufficient_data",
        "method": "paired_opportunity_route_region_urgency_regime",
        "minimum_paired_observations": MIN_PAIRED_OBSERVATIONS,
        "minimum_landing_wilson_lcb95": MIN_LANDING_WILSON_LCB,
        "eligible_strata": sum(item["calibration_eligible"] for item in results),
        "strata": results,
        "excluded": dict(sorted(excluded.items())),
        "policy_action": "none_research_diagnostics_only",
        "limitations": [
            "Requires randomized or otherwise defensible matched control observations for the same opportunity.",
            "PnL inputs must exclude Jito tips; the full treatment tip is subtracted conservatively.",
            "This analyzer does not estimate transaction inclusion from global tip-floor percentiles.",
            "No tip selection, transaction signing, submission, or LIVE authorization is implemented.",
        ],
    }
