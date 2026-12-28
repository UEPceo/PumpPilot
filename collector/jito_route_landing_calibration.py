"""Research-only paired Jito landing calibration with strict temporal integrity."""
from __future__ import annotations

from collections import defaultdict
from math import sqrt
from statistics import NormalDist, mean

MIN_PAIRED_OBSERVATIONS = 100
MIN_LANDING_WILSON_LCB = 0.80
MAX_PAIR_SKEW_MS = 1_000
FAMILYWISE_ALPHA = 0.05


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


def _familywise_z(strata_count: int) -> float:
    if strata_count < 1:
        raise ValueError("strata_count_invalid")
    return NormalDist().inv_cdf(1.0 - FAMILYWISE_ALPHA / strata_count)


def wilson_lower_bound(successes: int, trials: int, z: float | None = None) -> float | None:
    if trials <= 0 or successes < 0 or successes > trials:
        return None
    z = _familywise_z(1) if z is None else z
    p = successes / trials
    z2 = z * z
    denominator = 1.0 + z2 / trials
    centre = p + z2 / (2.0 * trials)
    margin = z * sqrt((p * (1.0 - p) / trials) + z2 / (4.0 * trials * trials))
    bound = max(0.0, (centre - margin) / denominator)
    return 0.0 if bound < 1e-12 else bound


def hac_mean_lcb95(values: list[float], z: float | None = None) -> float | None:
    """One-sided HAC lower bound; values must be in event-time order."""
    n = len(values)
    if n < 2:
        return None
    z = _familywise_z(1) if z is None else z
    avg = mean(values)
    residuals = [value - avg for value in values]
    lag = min(n - 1, max(1, int(4 * (n / 100.0) ** (2.0 / 9.0))))
    long_run = sum(value * value for value in residuals) / n
    for offset in range(1, lag + 1):
        covariance = sum(residuals[i] * residuals[i - offset] for i in range(offset, n)) / n
        weight = 1.0 - offset / (lag + 1.0)
        long_run += 2.0 * weight * covariance
    # A zero HAC variance is not evidence of certainty. Constant sequences
    # (including all-success/all-failure landing deltas) are uninformative
    # for a confidence gate and must fail closed rather than yield LCB=mean.
    if not long_run > 0.0:
        return None
    variance = long_run / n
    return avg - z * sqrt(variance)


def _validate_pair(pair):
    if not isinstance(pair, dict):
        raise ValueError("pair_invalid")
    pair_id = str(pair.get("pair_id") or "").strip()
    if not pair_id:
        raise ValueError("matched_pair_id_missing")
    treatment_opportunity = str(pair.get("treatment_opportunity_id") or "").strip()
    control_opportunity = str(pair.get("control_opportunity_id") or "").strip()
    if (not treatment_opportunity or not control_opportunity
            or treatment_opportunity == control_opportunity):
        raise ValueError("distinct_matched_opportunities_required")
    treatment, control = pair.get("treatment"), pair.get("control")
    if not isinstance(treatment, dict) or not isinstance(control, dict):
        raise ValueError("paired_arms_required")
    treatment_at = _integer(treatment.get("observed_at_ms"), "treatment_observed_at_ms")
    control_at = _integer(control.get("observed_at_ms"), "control_observed_at_ms")
    if abs(treatment_at - control_at) > MAX_PAIR_SKEW_MS:
        raise ValueError("paired_timestamp_skew_exceeded")
    event_at = (treatment_at + control_at) // 2
    treatment_route = str(treatment.get("route") or "").strip()
    control_route = str(control.get("route") or "").strip()
    if not treatment_route or not control_route:
        raise ValueError("paired_route_missing")
    if treatment_route == control_route:
        raise ValueError("paired_routes_identical")
    for field in ("mint", "market_context_sha256"):
        left, right = str(treatment.get(field) or "").strip(), str(control.get(field) or "").strip()
        if not left or left != right:
            raise ValueError(f"paired_{field}_mismatch")
    context_digest = str(treatment.get("market_context_sha256") or "")
    if (len(context_digest) != 64
            or any(ch not in "0123456789abcdef" for ch in context_digest)):
        raise ValueError("market_context_digest_invalid")
    dimensions = ("region", "urgency", "regime")
    for field in dimensions:
        left, right = str(treatment.get(field) or "").strip(), str(control.get(field) or "").strip()
        if not left or left != right:
            raise ValueError(f"paired_{field}_mismatch")
    if type(control.get("landed")) is not bool or type(treatment.get("landed")) is not bool:
        raise ValueError("landing_outcome_missing")
    if treatment.get("pnl_basis") != "all_in_sealed_net_lamports" or control.get("pnl_basis") != "all_in_sealed_net_lamports":
        raise ValueError("sealed_all_in_pnl_basis_required")
    tip = _integer(treatment.get("tip_lamports"), "tip_lamports")
    control_tip = _integer(control.get("tip_lamports", 0), "control_tip_lamports")
    treatment_pnl = _signed_integer(treatment.get("realized_net_pnl_lamports"), "treatment_pnl")
    control_pnl = _signed_integer(control.get("realized_net_pnl_lamports"), "control_pnl")
    return (
        pair_id, (treatment_route, control_route, *(str(treatment[field]).strip() for field in dimensions)),
        event_at, bool(treatment["landed"]), bool(control["landed"]),
        treatment_pnl - control_pnl, tip, control_tip,
    )


def calibrate_paired_observations(rows):
    """Report paired landing and net-PnL effects with family-wise error control."""
    groups, seen, excluded = defaultdict(list), set(), defaultdict(int)
    for raw in rows:
        try:
            opportunity, bucket, event_at, t_landed, c_landed, net_delta, tip, control_tip = _validate_pair(raw)
            if opportunity in seen:
                excluded["duplicate_matched_pair"] += 1
                continue
            seen.add(opportunity)
            groups[bucket].append((event_at, opportunity, t_landed, c_landed, net_delta, tip, control_tip))
        except (ValueError, TypeError, KeyError) as exc:
            excluded[str(exc)] += 1

    ordered_groups = []
    for bucket, raw in sorted(groups.items()):
        ordered = sorted(raw, key=lambda item: item[0])
        counts = defaultdict(int)
        for item in ordered:
            counts[item[0]] += 1
        observations = []
        for item in ordered:
            if counts[item[0]] > 1:
                excluded["temporal_timestamp_collision"] += 1
            else:
                observations.append(item)
        ordered_groups.append((bucket, observations))

    strata_count = len(ordered_groups)
    z = _familywise_z(strata_count) if strata_count else None
    results = []
    for bucket, observations in ordered_groups:
        n = len(observations)
        t_landed, c_landed = sum(x[2] for x in observations), sum(x[3] for x in observations)
        landing_deltas = [int(x[2]) - int(x[3]) for x in observations]
        net_deltas = [x[4] for x in observations]
        t_lower = wilson_lower_bound(t_landed, n, z) if n else None
        c_lower = wilson_lower_bound(c_landed, n, z) if n else None
        landing_delta_lcb = hac_mean_lcb95(landing_deltas, z)
        net_lcb = hac_mean_lcb95(net_deltas, z)
        eligible = (
            n >= MIN_PAIRED_OBSERVATIONS
            and t_lower is not None and t_lower >= MIN_LANDING_WILSON_LCB
            and landing_delta_lcb is not None and landing_delta_lcb > 0
            and net_lcb is not None and net_lcb > 0
        )
        results.append({
            "route": bucket[0], "control_route": bucket[1], "region": bucket[2], "urgency": bucket[3], "regime": bucket[4],
            "paired_observations": n, "treatment_landed": t_landed, "control_landed": c_landed,
            "treatment_landing_rate": t_landed / n if n else None,
            "control_landing_rate": c_landed / n if n else None,
            "paired_landing_rate_delta": mean(landing_deltas) if landing_deltas else None,
            "paired_landing_delta_hac_lcb": landing_delta_lcb,
            "treatment_landing_wilson_lcb": t_lower, "control_landing_wilson_lcb": c_lower,
            "mean_incremental_net_lamports": mean(net_deltas) if net_deltas else None,
            "incremental_net_hac_lcb_lamports": net_lcb,
            "mean_treatment_tip_lamports": mean(x[5] for x in observations) if observations else None,
            "mean_control_tip_lamports": mean(x[6] for x in observations) if observations else None,
            "event_time_start_ms": observations[0][0] if observations else None,
            "event_time_end_ms": observations[-1][0] if observations else None,
            "calibration_eligible": eligible,
        })
    return {
        "status": "reported" if results else "insufficient_data",
        "method": "matched_distinct_opportunity_treatment_control_route_region_urgency_regime_event_time_ordered",
        "pnl_basis": "all_in_sealed_net_lamports",
        "minimum_paired_observations": MIN_PAIRED_OBSERVATIONS,
        "minimum_treatment_landing_wilson_lcb": MIN_LANDING_WILSON_LCB,
        "maximum_pair_timestamp_skew_ms": MAX_PAIR_SKEW_MS,
        "familywise_alpha": FAMILYWISE_ALPHA,
        "multiple_comparison_method": "bonferroni_one_sided",
        "strata_tested": strata_count, "familywise_critical_z": z,
        "eligible_strata": sum(x["calibration_eligible"] for x in results),
        "strata": results, "excluded": dict(sorted(excluded.items())),
        "policy_action": "none_research_diagnostics_only",
        "limitations": [
            "Requires randomized or otherwise defensible matched control assignments across distinct opportunities with identical mint and market-context digest.",
            "Both arms require epoch-millisecond observation timestamps within the configured pair skew.",
            "Duplicate timestamps within a stratum are excluded because their event order is ambiguous.",
            "PnL inputs must be immutable sealed all-in net outcomes; network fees, Jito tips, rent and failed attempts must already be accounted exactly once.",
            "Landing improvement uses HAC on paired treatment-minus-control binary outcomes; zero-variance sequences are ineligible.",
            "HAC confidence assumes the event-time-ordered paired series is sufficiently stationary; dependence and regime shifts remain limitations.",
            "Bonferroni correction is conservative and applies across all reported strata.",
            "No tip selection, transaction signing, submission, or LIVE authorization is implemented.",
        ],
    }
