"""Bounded, deterministic aggregation for persisted decision latency traces.

This module is deliberately pure: callers supply already-read trace objects.
It never infers timing across wall/monotonic clock domains.
"""
from __future__ import annotations

import math
from collections import Counter
from typing import Any, Iterable

SCHEMA_VERSION = 1
MAX_TRACE_ROWS = 10_000
MAX_SAMPLES_PER_STAGE = 10_000

# Scalar fields already emitted by paper_runtime_daemon latency_trace.
STAGES = {
    "collector_server_duration": ("collector_server_duration_ms", "ms"),
    "collector_request_to_decision": ("collector_request_to_decision_us", "us"),
    "rust_strategy_input_fetch": ("rust_strategy_input_fetch_us", "us"),
    "rust_decode": ("rust_decode_us", "us"),
    "rust_adapter_initial": ("rust_adapter_initial_us", "us"),
    "rust_decision_quote_fetch": ("rust_decision_quote_fetch_us", "us"),
    "rust_decision_eval": ("rust_decision_eval_us", "us"),
    "rust_market_context": ("rust_market_context_us", "us"),
    "rust_round_trip_quote": ("rust_round_trip_quote_us", "us"),
    "rust_risk_budget": ("rust_risk_budget_us", "us"),
    "rust_strategy_input_refresh": ("rust_strategy_input_refresh_us", "us"),
    "candidate_compute": ("candidate_compute_us", "us"),
}

EVENT_CLOCK_STATUS = {
    "same_boot_and_time_namespace": "eligible",
    "boot_id_mismatch": "boot_id_mismatch",
    "time_namespace_mismatch": "time_namespace_mismatch",
    "monotonic_order_invalid": "monotonic_order_invalid",
    "decision_clock_unavailable": "missing_clock_anchor",
    "receive_anchor_missing": "missing_clock_anchor",
}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) and result >= 0 else None


def nearest_rank(values: Iterable[float]) -> dict[str, float | int | None]:
    """Nearest-rank quantiles: sorted_values[ceil(p*n)-1], no interpolation."""
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return {"sample_count": 0, "p50": None, "p95": None, "p99": None, "max": None}

    def rank(p: float) -> float:
        index = max(0, math.ceil(p * len(ordered)) - 1)
        return ordered[index]

    return {
        "sample_count": len(ordered),
        "p50": rank(0.50),
        "p95": rank(0.95),
        "p99": rank(0.99),
        "max": ordered[-1],
    }


def _event_samples(trace: dict[str, Any], exclusions: Counter) -> list[float]:
    rows = trace.get("event_receive_to_decision")
    if not isinstance(rows, list):
        exclusions["event_trace_missing_or_malformed"] += 1
        return []
    samples = []
    for row in rows:
        if not isinstance(row, dict):
            exclusions["event_row_malformed"] += 1
            continue
        status = row.get("clock_alignment_status")
        reason = EVENT_CLOCK_STATUS.get(status, "unsupported_clock_status")
        if reason != "eligible":
            exclusions[reason] += 1
            continue
        value = _number(row.get("receive_to_decision_us"))
        if value is None:
            exclusions["missing_or_invalid_duration"] += 1
            continue
        samples.append(value)
    return samples


def _nested_timing_samples(trace: dict[str, Any], field: str, prefix: str,
                          values: dict[str, list[float]], exclusions: Counter) -> bool:
    raw = trace.get(field)
    if raw is None:
        exclusions[f"{prefix}_missing"] += 1
        return False
    if not isinstance(raw, dict):
        exclusions[f"{prefix}_malformed"] += 1
        return False
    eligible = False
    for name, duration in raw.items():
        if not isinstance(name, str) or not name or len(name) > 64:
            exclusions[f"{prefix}_invalid_stage_name"] += 1
            continue
        stage = f"{prefix}.{name}"
        value = _number(duration)
        if value is None:
            exclusions[f"{stage}_invalid"] += 1
            continue
        eligible = True
        bucket = values.setdefault(stage, [])
        if len(bucket) < MAX_SAMPLES_PER_STAGE:
            bucket.append(value)
        else:
            exclusions[f"{stage}_sample_cap_reached"] += 1
    return eligible


def _coverage(trace: dict[str, Any], counts: dict[str, Counter]) -> None:
    coverage = trace.get("launch_slot_coverage")
    if not isinstance(coverage, dict):
        counts["status"]["missing_coverage_object"] += 1
        return
    if coverage.get("status") == "unavailable_no_created_slot":
        counts["status"]["unavailable_no_created_slot"] += 1
        return
    slots = coverage.get("slots")
    if not isinstance(slots, list):
        counts["status"]["malformed_coverage_slots"] += 1
        return
    for row in slots:
        if not isinstance(row, dict):
            counts["status"]["malformed_slot_row"] += 1
            continue
        offset = row.get("offset")
        if offset not in (0, 1, 2):
            counts["status"]["unsupported_offset"] += 1
            continue
        scope = row.get("coverage_scope")
        # A missing row has no scope; count it in the missing bucket only.
        status = row.get("status")
        if status == "missing_row":
            counts[f"offset_{offset}_all"]["missing_row"] += 1
            continue
        if scope not in ("mint", "global"):
            counts["status"]["unknown_scope"] += 1
            continue
        key = f"offset_{offset}_{scope}"
        if status in ("complete", "incomplete"):
            counts[key][status] += 1
        else:
            counts["status"]["unknown_slot_status"] += 1


def aggregate_latency_traces(
    traces: Iterable[dict[str, Any]],
    *,
    generated_at_ms: int,
    window_start_ms: int | None = None,
    window_end_ms: int | None = None,
    max_rows: int = MAX_TRACE_ROWS,
) -> dict[str, Any]:
    """Aggregate a bounded iterable of already-persisted latency_trace objects."""
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= MAX_TRACE_ROWS:
        raise ValueError("max_rows_out_of_range")
    if isinstance(generated_at_ms, bool) or not isinstance(generated_at_ms, int) or generated_at_ms < 0:
        raise ValueError("generated_at_ms_invalid")

    values: dict[str, list[float]] = {name: [] for name in STAGES}
    values["event_receive_to_decision"] = []
    exclusions: Counter = Counter()
    coverage: dict[str, Counter] = {"status": Counter()}
    for offset in (0, 1, 2):
        coverage[f"offset_{offset}_mint"] = Counter()
        coverage[f"offset_{offset}_global"] = Counter()
        coverage[f"offset_{offset}_all"] = Counter()
    trace_count = 0
    eligible_trace_count = 0
    excluded_trace_count = 0
    truncated = False

    for trace in traces:
        if trace_count >= max_rows:
            truncated = True
            break
        trace_count += 1
        if not isinstance(trace, dict):
            exclusions["trace_malformed"] += 1
            excluded_trace_count += 1
            continue
        trace_eligible = False
        if trace.get("trace_id") is None:
            exclusions["trace_id_missing"] += 1
        for stage, (field, _unit) in STAGES.items():
            raw = trace.get(field)
            if raw is None:
                exclusions[f"{stage}_missing"] += 1
                continue
            value = _number(raw)
            if value is None:
                exclusions[f"{stage}_invalid"] += 1
                continue
            trace_eligible = True
            if len(values[stage]) < MAX_SAMPLES_PER_STAGE:
                values[stage].append(value)
            else:
                exclusions[f"{stage}_sample_cap_reached"] += 1
        for nested_field, prefix in (
            ("collector_server_timings_ms", "collector_server_timing_ms"),
            ("refresh_server_timings_ms", "refresh_server_timing_ms"),
        ):
            trace_eligible = _nested_timing_samples(trace, nested_field, prefix, values, exclusions) or trace_eligible
        for event_field, stage_name in (
            ("event_receive_to_decision", "event_receive_to_decision"),
            ("refresh_event_receive_to_decision", "refresh_event_receive_to_decision"),
        ):
            event_trace = dict(trace)
            event_trace["event_receive_to_decision"] = trace.get(event_field)
            event_values = _event_samples(event_trace, exclusions)
            event_room = max(0, MAX_SAMPLES_PER_STAGE - len(values.setdefault(stage_name, [])))
            trace_eligible = bool(event_values) or trace_eligible
            values[stage_name].extend(event_values[:event_room])
            if len(event_values) > event_room:
                exclusions[f"{stage_name}_sample_cap_reached"] += len(event_values) - event_room
        if trace_eligible:
            eligible_trace_count += 1
        else:
            excluded_trace_count += 1
        _coverage(trace, coverage)

    stages = {}
    for stage, samples in values.items():
        report = nearest_rank(samples)
        report["unit"] = "us" if stage in {"event_receive_to_decision", "refresh_event_receive_to_decision"} else STAGES.get(stage, (None, "ms"))[1]
        stages[stage] = report

    slot_coverage = {}
    for offset in (0, 1, 2):
        slot_coverage[str(offset)] = {}
        for scope in ("mint", "global"):
            bucket = coverage.get(f"offset_{offset}_{scope}", Counter())
            complete = bucket["complete"]
            incomplete = bucket["incomplete"]
            total = complete + incomplete
            slot_coverage[str(offset)][scope] = {
                "complete": complete,
                "incomplete": incomplete,
                "observed_rows": total,
                "coverage_pct": (100.0 * complete / total) if total else None,
            }
        missing = coverage.get(f"offset_{offset}_all", Counter())["missing_row"]
        slot_coverage[str(offset)]["missing_row"] = missing

    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at_ms": generated_at_ms,
        "window": {"start_ms": window_start_ms, "end_ms": window_end_ms},
        "trace_count": trace_count,
        "eligible_trace_count": eligible_trace_count,
        "excluded_trace_count": excluded_trace_count,
        "trace_limit": max_rows,
        "truncated": truncated,
        "stages": stages,
        "exclusions": dict(sorted(exclusions.items())),
        "slot_coverage": slot_coverage,
        "coverage_diagnostics": dict(sorted(coverage["status"].items())),
        "clock_policy": "cross_process_monotonic_only_same_boot_and_time_namespace",
        "percentile_method": "nearest_rank_no_interpolation",
    }


# Decision->intent latency (2026-12-23, batch 4): persisted at intent
# creation (migration 146) for entry intents (strategy observation ->
# localnet candidate intent) and exit intents (caller decision ->
# exit intent). Stratified by intent kind and by the dimension that
# explains the wait: route venue / strategy action for entries,
# exit reason for exits. Legacy rows without a persisted value are
# counted as missing, never as zero.
DECISION_TO_INTENT_MAX_MS = 7 * 24 * 60 * 60 * 1000
_STRATUM_VALUE_MAX_LEN = 64


def _stratum_value(value: Any) -> str | None:
    if not isinstance(value, str) or not value or len(value) > _STRATUM_VALUE_MAX_LEN:
        return None
    return value


def aggregate_decision_to_intent(
    rows: Iterable[dict[str, Any]],
    *,
    max_rows: int = MAX_TRACE_ROWS,
) -> dict[str, Any]:
    """Aggregate persisted decision->intent rows, overall and stratified.

    Each row: ``decision_to_intent_ms`` plus optional ``intent_kind``
    (``entry``/``exit``), ``route_venue``, ``strategy_action`` and
    ``reason``. Bounded and deterministic like the trace aggregation.
    """
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) \
            or not 1 <= max_rows <= MAX_TRACE_ROWS:
        raise ValueError("max_rows_out_of_range")
    overall: list[float] = []
    strata: dict[str, dict[str, list[float]]] = {
        "intent_kind": {}, "route_venue": {},
        "strategy_action": {}, "reason": {},
    }
    exclusions: Counter = Counter()
    row_count = 0
    truncated = False
    for row in rows:
        if row_count >= max_rows:
            truncated = True
            break
        row_count += 1
        if not isinstance(row, dict):
            exclusions["row_malformed"] += 1
            continue
        raw = row.get("decision_to_intent_ms")
        if raw is None:
            exclusions["decision_to_intent_missing"] += 1
            continue
        value = _number(raw)
        if value is None or value > DECISION_TO_INTENT_MAX_MS:
            exclusions["decision_to_intent_invalid"] += 1
            continue
        overall.append(value)
        for dimension in strata:
            key = _stratum_value(row.get(dimension))
            if key is None:
                continue
            bucket = strata[dimension].setdefault(key, [])
            if len(bucket) < MAX_SAMPLES_PER_STAGE:
                bucket.append(value)
            else:
                exclusions[f"{dimension}_sample_cap_reached"] += 1

    def report(samples: list[float]) -> dict[str, Any]:
        result = nearest_rank(samples)
        result["unit"] = "ms"
        return result

    return {
        "schema_version": SCHEMA_VERSION,
        "row_count": row_count,
        "sample_count": len(overall),
        "truncated": truncated,
        "overall": report(overall),
        "strata": {
            dimension: {
                key: report(samples)
                for key, samples in sorted(buckets.items())
            }
            for dimension, buckets in strata.items()
        },
        "exclusions": dict(sorted(exclusions.items())),
        "percentile_method": "nearest_rank_no_interpolation",
    }
