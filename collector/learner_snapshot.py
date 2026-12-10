"""Validation for the versioned durable learner snapshot (D6).

The Rust runtime persists its whole learner state — net-edge buckets,
indicator-model weights, dedup sets, counters and the keyset resume
cursor — as one versioned JSON document. The collector stores it
opaque in ``paper_learner_snapshots`` (migration 069) but re-validates
the schema on every save, fail-closed, so a corrupt or hand-edited
document can never reach a restart and silently change what the
learner believes. No edge, fill, outcome or calibration is invented
here: the document only ever round-trips state the runtime built from
reconciled closed trades.
"""

from __future__ import annotations

MAX_LEARNER_SNAPSHOT_BYTES = 10_485_760
MAX_BUCKETS = 128
MAX_WINDOW_OUTCOMES = 200
MAX_SEEN_IDS = 100_000
SNAPSHOT_VERSION = 1


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value) -> bool:
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and value == value and value not in (float("inf"), float("-inf")))


def _validate_position_ids(value, *, field: str, max_len: int | None = None) -> None:
    if not isinstance(value, list):
        raise ValueError(f"invalid_learner_snapshot_{field}")
    if max_len is not None and len(value) > max_len:
        raise ValueError(f"invalid_learner_snapshot_{field}")
    seen = set()
    for position_id in value:
        if (not isinstance(position_id, str) or not 1 <= len(position_id) <= 128
                or position_id in seen):
            raise ValueError(f"invalid_learner_snapshot_{field}")
        seen.add(position_id)


def _validate_net_edge(net_edge) -> int:
    if not isinstance(net_edge, dict):
        raise ValueError("invalid_learner_snapshot_net_edge")
    if net_edge.get("version") != SNAPSHOT_VERSION:
        raise ValueError("unsupported_learner_snapshot_version")
    total_recorded = net_edge.get("total_recorded")
    if not _is_int(total_recorded) or total_recorded < 0:
        raise ValueError("invalid_learner_snapshot_recorded_count")
    _validate_position_ids(net_edge.get("seen_position_ids"), field="seen_position_ids")
    if len(net_edge["seen_position_ids"]) != total_recorded:
        raise ValueError("learner_snapshot_seen_count_mismatch")
    buckets = net_edge.get("buckets")
    if not isinstance(buckets, list) or len(buckets) > MAX_BUCKETS:
        raise ValueError("invalid_learner_snapshot_buckets")
    last_closed_at_ms = net_edge.get("last_closed_at_ms")
    if not _is_int(last_closed_at_ms) or last_closed_at_ms < 0:
        raise ValueError("invalid_learner_snapshot_last_closed_at")
    computed_last = 0
    seen_keys = set()
    for bucket in buckets:
        if not isinstance(bucket, dict):
            raise ValueError("invalid_learner_snapshot_bucket")
        regime = bucket.get("regime")
        setup = bucket.get("setup")
        if (not _is_int(regime) or not 0 <= regime <= 255
                or not _is_int(setup) or not 0 <= setup <= 65535):
            raise ValueError("invalid_learner_snapshot_bucket_key")
        if (regime, setup) in seen_keys:
            raise ValueError("duplicate_learner_snapshot_bucket")
        seen_keys.add((regime, setup))
        consecutive_losses = bucket.get("consecutive_losses")
        if not _is_int(consecutive_losses) or not 0 <= consecutive_losses <= 255:
            raise ValueError("invalid_learner_snapshot_consecutive_losses")
        outcomes = bucket.get("outcomes")
        if not isinstance(outcomes, list) or len(outcomes) > MAX_WINDOW_OUTCOMES:
            raise ValueError("invalid_learner_snapshot_outcomes")
        previous_ts = None
        streak = 0
        for outcome in outcomes:
            if (not isinstance(outcome, list) or len(outcome) != 2
                    or not _is_int(outcome[0]) or outcome[0] <= 0
                    or not _is_number(outcome[1])
                    or not -1.0 <= outcome[1] <= 10.0):
                raise ValueError("invalid_learner_snapshot_outcome")
            if previous_ts is not None and outcome[0] <= previous_ts:
                raise ValueError("learner_snapshot_outcomes_out_of_order")
            previous_ts = outcome[0]
            streak = streak + 1 if outcome[1] < 0.0 else 0
        bucket_last = outcomes[-1][0] if outcomes else 0
        if bucket.get("last_closed_at_ms") != bucket_last:
            raise ValueError("learner_snapshot_last_closed_mismatch")
        window_all_losses = len(outcomes) == MAX_WINDOW_OUTCOMES and all(
            outcome[1] < 0.0 for outcome in outcomes
        )
        if window_all_losses:
            if consecutive_losses < MAX_WINDOW_OUTCOMES:
                raise ValueError("learner_snapshot_consecutive_losses_mismatch")
        elif streak != consecutive_losses:
            raise ValueError("learner_snapshot_consecutive_losses_mismatch")
        computed_last = max(computed_last, bucket_last)
    if last_closed_at_ms != computed_last:
        raise ValueError("learner_snapshot_last_closed_mismatch")
    return total_recorded


def _validate_indicator(indicator) -> None:
    if not isinstance(indicator, dict):
        raise ValueError("invalid_learner_snapshot_indicator")
    if indicator.get("version") != SNAPSHOT_VERSION:
        raise ValueError("unsupported_learner_snapshot_version")
    buckets = indicator.get("buckets")
    if not isinstance(buckets, list) or len(buckets) > MAX_BUCKETS:
        raise ValueError("invalid_learner_snapshot_buckets")
    last_closed_at_ms = indicator.get("last_closed_at_ms")
    if not _is_int(last_closed_at_ms) or last_closed_at_ms < 0:
        raise ValueError("invalid_learner_snapshot_last_closed_at")
    computed_last = 0
    seen_keys = set()
    for bucket in buckets:
        if not isinstance(bucket, dict):
            raise ValueError("invalid_learner_snapshot_bucket")
        regime = bucket.get("regime")
        setup = bucket.get("setup")
        if (not _is_int(regime) or not 0 <= regime <= 255
                or not _is_int(setup) or not 0 <= setup <= 65535):
            raise ValueError("invalid_learner_snapshot_bucket_key")
        if (regime, setup) in seen_keys:
            raise ValueError("duplicate_learner_snapshot_bucket")
        seen_keys.add((regime, setup))
        weights = bucket.get("weights")
        if not isinstance(weights, list) or len(weights) != 17:
            raise ValueError("invalid_learner_snapshot_weight_count")
        for index, weight in enumerate(weights):
            bound = 0.25 if index == 16 else 2.0
            if not _is_number(weight) or not -bound <= weight <= bound:
                raise ValueError("invalid_learner_snapshot_weight")
        samples = bucket.get("samples")
        if not _is_int(samples) or samples < 1:
            raise ValueError("invalid_learner_snapshot_sample_count")
        residual_mse = bucket.get("residual_mse")
        if not _is_number(residual_mse) or residual_mse < 0.0:
            raise ValueError("invalid_learner_snapshot_residual_mse")
        bucket_last = bucket.get("last_closed_at_ms")
        if not _is_int(bucket_last) or bucket_last <= 0:
            raise ValueError("invalid_learner_snapshot_last_closed_at")
        _validate_position_ids(
            bucket.get("seen_position_ids"),
            field="seen_position_ids",
            max_len=min(samples, MAX_SEEN_IDS),
        )
        computed_last = max(computed_last, bucket_last)
    if last_closed_at_ms != computed_last:
        raise ValueError("learner_snapshot_last_closed_mismatch")


def validate_learner_snapshot(payload) -> dict:
    """Validate a runtime snapshot document, fail-closed.

    Returns ``{"version": 1, "last_edge_outcome_id": int | None,
    "recorded_count": int}``. Raises ``ValueError`` with a stable
    ``learner_snapshot_*`` / ``invalid_*`` message on any mismatch.
    """
    if not isinstance(payload, dict):
        raise ValueError("invalid_learner_snapshot")
    if payload.get("version") != SNAPSHOT_VERSION:
        raise ValueError("unsupported_learner_snapshot_version")
    cursor = payload.get("last_edge_outcome_id")
    if cursor is not None and (not _is_int(cursor) or cursor < 1):
        raise ValueError("invalid_learner_snapshot_cursor")
    if "net_edge" not in payload or "indicator" not in payload:
        raise ValueError("invalid_learner_snapshot")
    recorded_count = _validate_net_edge(payload["net_edge"])
    _validate_indicator(payload["indicator"])
    return {
        "version": SNAPSHOT_VERSION,
        "last_edge_outcome_id": cursor,
        "recorded_count": recorded_count,
    }
