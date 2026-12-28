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

# Canonical T0-T10 anchor registry (batch 26). Anchors are instants;
# persisted fields are mostly durations between anchors. An anchor
# with no persisted instant is reported unavailable/missing, never
# as zero. Submit/landing/confirmation do not exist until execution
# is connected; they are not T-anchors yet.
SPAN_REGISTRY = {
    "T0": {"meaning": "processed_advisory_received",
           "persisted": None, "status": "unavailable_no_anchor"},
    "T1": {"meaning": "confirmed_stream_received",
           "persisted": "event_receive_to_decision",
           "status": "duration_only"},
    "T2": {"meaning": "raw_durable_and_queued",
           "persisted": "collector_raw_notifications.received_at",
           "status": "instant_persisted"},
    "T3": {"meaning": "decode_worker_started",
           "persisted": "collector_raw_notifications.decode_first_claimed_at",
           "status": "instant_persisted"},
    "T4": {"meaning": "dual_rpc_hydration_ready",
           "persisted": "collector_raw_notifications.hydration_ready_at",
           "status": "instant_persisted"},
    "T5": {"meaning": "decoded_evidence_committed_quorum",
           "persisted": "collector_raw_notifications.decoded_committed_at",
           "status": "canonical_commit_persisted"},
    "T6": {"meaning": "strategy_input_request_received",
           "persisted": "collector_server_duration_ms",
           "status": "duration_only"},
    "T7": {"meaning": "envelope_generated",
           "persisted": "collector_server_duration_ms",
           "status": "duration_only"},
    "T8": {"meaning": "rust_inputs_ready",
           "persisted": "rust_strategy_input_fetch_us",
           "status": "duration_only"},
    "T9": {"meaning": "decision_ready",
           "persisted": "collector_request_to_decision_us",
           "status": "duration_only"},
    "T10": {"meaning": "observation_or_intent_persisted",
            "persisted": "decision_to_intent_ms",
            "status": "separate_aggregation"},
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
    anchor_present: Counter = Counter()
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
        for anchor, spec in SPAN_REGISTRY.items():
            field = spec["persisted"]
            if field and _number(trace.get(field)) is not None:
                anchor_present[anchor] += 1
        if isinstance(trace.get("event_receive_to_decision"), list) \
                and trace["event_receive_to_decision"]:
            anchor_present["T1"] += 1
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
        "span_registry": SPAN_REGISTRY,
        "span_completeness": {
            anchor: {
                "present": anchor_present[anchor],
                "denominator": trace_count,
                "status": (
                    spec["status"] if spec["persisted"] is None
                    or anchor == "T10"
                    # Anchors persisted as table columns (T2-T5,
                    # migration 166) live outside latency traces:
                    # their status is the registry's own, and the
                    # present count below only ever speaks for
                    # trace-carried fields.
                    or "." in str(spec["persisted"])
                    else "present" if anchor_present[anchor]
                    else "missing"),
            }
            for anchor, spec in SPAN_REGISTRY.items()
        },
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



def aggregate_curve_mirror_shadow(
    rows: Iterable[dict[str, Any]], *, max_rows: int = MAX_TRACE_ROWS,
) -> dict[str, Any]:
    """CurveMirror shadow metrics vs the dual-RPC curve quote (batch 26).

    Measurement only: the mirror stays indicative, never a signal.
    Comparable rows need provider quorum + complete fee schedule on
    the venue quote, the same input size, and |slot delta| <= 2.
    The mirror excludes Block0/Token-2022 transfer fees/network
    costs, so the error mixes definition differences with mirror
    inexactness and must not be read as pure quote error.
    """
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) \
            or not 1 <= max_rows <= MAX_TRACE_ROWS:
        raise ValueError("max_rows_out_of_range")
    status_counts: Counter = Counter()
    exclusions: Counter = Counter()
    ages: list[float] = []
    age_buckets: Counter = Counter()
    token_error_bps: list[float] = []
    sell_error_bps: list[float] = []
    row_count = 0
    comparable = 0
    truncated = False
    for row in rows:
        if row_count >= max_rows:
            truncated = True
            break
        row_count += 1
        if not isinstance(row, dict):
            exclusions["row_malformed"] += 1
            continue
        mirror = row.get("curve_mirror_round_trip")
        if not isinstance(mirror, dict):
            status_counts["null"] += 1
            continue
        status = mirror.get("status")
        status_counts[status if isinstance(status, str) else "unknown"] += 1
        age = _number(mirror.get("age_slots"))
        if age is not None:
            ages.append(age)
            bucket = ("0" if age == 0 else "1-2" if age <= 2
                      else "3-8" if age <= 8 else "9-32" if age <= 32
                      else ">32")
            age_buckets[bucket] += 1
        if status != "indicative":
            continue
        quote = row.get("pumpfun_curve_quote")
        if not isinstance(quote, dict):
            exclusions["venue_quote_missing"] += 1
            continue
        if quote.get("provider_quorum") is not True:
            exclusions["venue_quote_no_quorum"] += 1
            continue
        if quote.get("fee_schedule_complete") is not True:
            exclusions["venue_quote_fee_incomplete"] += 1
            continue
        net = quote.get("net_quote")
        if not isinstance(net, dict):
            exclusions["venue_net_quote_missing"] += 1
            continue
        mirror_slot = _number(mirror.get("slot"))
        quote_slot = _number(quote.get("slot"))
        if mirror_slot is None or quote_slot is None \
                or abs(mirror_slot - quote_slot) > 2:
            exclusions["slot_delta_too_large"] += 1
            continue
        if _number(mirror.get("input_lamports")) is None \
                or _number(mirror.get("input_lamports")) \
                != _number(quote.get("quote_size_lamports")):
            exclusions["input_size_mismatch"] += 1
            continue
        mirror_tokens = _number(mirror.get("tokens_out_raw"))
        venue_tokens = _number(net.get("tokens_received_raw"))
        mirror_sell = _number(mirror.get("net_sell_lamports"))
        venue_sell = _number(net.get("sell_quote_net_lamports"))
        if not mirror_tokens or not venue_tokens \
                or mirror_sell is None or not venue_sell:
            exclusions["amounts_missing"] += 1
            continue
        comparable += 1
        token_error_bps.append(
            (mirror_tokens - venue_tokens) / venue_tokens * 10_000)
        sell_error_bps.append(
            (mirror_sell - venue_sell) / venue_sell * 10_000)

    def signed_report(values: list[float]) -> dict[str, Any]:
        absolute = [abs(v) for v in values]
        return {
            "sample_count": len(values),
            "signed_bps": nearest_rank(values),
            "abs_bps": nearest_rank(absolute),
        }

    return {
        "row_count": row_count,
        "truncated": truncated,
        "status_counts": dict(sorted(status_counts.items())),
        "age_slots": nearest_rank(ages),
        "age_buckets": dict(sorted(age_buckets.items())),
        "comparable_count": comparable,
        "exclusions": dict(sorted(exclusions.items())),
        "tokens_out_error": signed_report(token_error_bps),
        "net_sell_error": signed_report(sell_error_bps),
        "semantics": (
            "shadow_only_indicative; mirror excludes block0, "
            "token_2022 transfer fees and network costs"),
        "execution_ready": False,
    }


# ---------------------------------------------------------------------------
# Ingestion-stage census (latency census, 2026-12-28). Rows are
# collector_raw_notifications records already read by the caller; the
# stage boundaries are the persisted T2-T5 anchors (migration 166).
# All durations are wall-clock seconds between persisted instants of
# the same row: no cross-domain inference, missing anchors exclude
# with a counted reason, never as zero.

INGESTION_STAGES = {
    "queue_wait_to_first_claim": ("received_at", "decode_first_claimed_at"),
    "claim_to_hydration_ready": ("decode_first_claimed_at", "hydration_ready_at"),
    "hydration_ready_to_decoded_commit": ("hydration_ready_at", "decoded_committed_at"),
    "received_to_decoded_commit": ("received_at", "decoded_committed_at"),
    "claim_to_last_attempt": ("decode_first_claimed_at", "last_decode_attempt_at"),
}


def _quantiles_with_p90(values: Iterable[float]) -> dict[str, Any]:
    report = nearest_rank(values)
    ordered = sorted(float(value) for value in values)
    if ordered:
        index = max(0, math.ceil(0.90 * len(ordered)) - 1)
        report["p90"] = ordered[index]
    else:
        report["p90"] = None
    return report


def _instant_seconds(value: Any) -> float | None:
    """Epoch seconds for a datetime or numeric epoch value, else None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        result = float(value)
        return result if math.isfinite(result) else None
    timestamp = getattr(value, "timestamp", None)
    if callable(timestamp):
        try:
            result = float(timestamp())
        except (TypeError, ValueError, OverflowError, OSError):
            return None
        return result if math.isfinite(result) else None
    return None


def aggregate_ingestion_stages(
    rows: Iterable[dict[str, Any]],
    *,
    max_rows: int = MAX_TRACE_ROWS,
) -> dict[str, Any]:
    """Per-stage quantiles for the ingestion pipeline from persisted anchors.

    A row contributes to a stage only when both boundary instants are
    present and ordered; every other row is counted under an exclusion
    reason so a census can state its own coverage honestly.
    """
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) \
            or not 1 <= max_rows <= MAX_TRACE_ROWS:
        raise ValueError("max_rows_out_of_range")
    samples: dict[str, list[float]] = {name: [] for name in INGESTION_STAGES}
    exclusions: Counter = Counter()
    status_counts: Counter = Counter()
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
        status = row.get("decode_status")
        if isinstance(status, str):
            status_counts[status] += 1
        instants = {}
        for field in {
            field for pair in INGESTION_STAGES.values() for field in pair
        }:
            instants[field] = _instant_seconds(row.get(field))
        for stage, (start_field, end_field) in INGESTION_STAGES.items():
            start = instants[start_field]
            end = instants[end_field]
            if start is None or end is None:
                exclusions[f"{stage}_anchor_missing"] += 1
                continue
            duration = end - start
            if duration < 0:
                exclusions[f"{stage}_negative_duration"] += 1
                continue
            if len(samples[stage]) < MAX_SAMPLES_PER_STAGE:
                samples[stage].append(duration)
            else:
                exclusions[f"{stage}_sample_cap_reached"] += 1
    return {
        "row_count": row_count,
        "truncated": truncated,
        "status_counts": dict(sorted(status_counts.items())),
        "stages_seconds": {
            stage: _quantiles_with_p90(samples[stage])
            for stage in INGESTION_STAGES
        },
        "exclusions": dict(sorted(exclusions.items())),
        "anchors": {
            "T2": "collector_raw_notifications.received_at",
            "T3": "collector_raw_notifications.decode_first_claimed_at",
            "T4": "collector_raw_notifications.hydration_ready_at",
            "T5": "collector_raw_notifications.decoded_committed_at",
        },
    }


def compute_evidence_dispersion(
    piece_ages_ms: dict[str, Any],
) -> dict[str, Any]:
    """Temporal dispersion of evidence pieces at evaluation time.

    ``piece_ages_ms`` maps a piece name to its age in milliseconds at
    the instant of evaluation (None/absent when the piece has no
    timestamped backing data). The spread is max-min over the pieces
    that DO carry an age: it measures how far apart in time the
    freshest and stalest dated pieces are, which the missing-piece
    count alone cannot express. With fewer than two dated pieces the
    spread is None, never zero.
    """
    ages: dict[str, float] = {}
    for piece, raw in piece_ages_ms.items():
        if not isinstance(piece, str) or not piece:
            continue
        value = _number(raw)
        if value is not None:
            ages[piece] = value
    if not ages:
        return {
            "pieces_dated": 0,
            "piece_ages_ms": {},
            "min_age_ms": None,
            "max_age_ms": None,
            "spread_ms": None,
        }
    ordered = sorted(ages.values())
    return {
        "pieces_dated": len(ages),
        "piece_ages_ms": dict(sorted(ages.items())),
        "min_age_ms": ordered[0],
        "max_age_ms": ordered[-1],
        "spread_ms": (ordered[-1] - ordered[0]) if len(ordered) >= 2 else None,
    }
