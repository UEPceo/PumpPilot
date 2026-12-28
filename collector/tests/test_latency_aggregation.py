from datetime import datetime, timezone

from collector.latency_aggregation import (
    aggregate_ingestion_stages,
    aggregate_latency_traces,
    compute_evidence_dispersion,
    nearest_rank,
)


def test_nearest_rank_is_deterministic_and_empty_is_null():
    assert nearest_rank([]) == {
        "sample_count": 0, "p50": None, "p95": None, "p99": None, "max": None,
    }
    assert nearest_rank([9, 1, 5, 3]) == {
        "sample_count": 4, "p50": 3.0, "p95": 9.0, "p99": 9.0, "max": 9.0,
    }


def test_aggregation_separates_valid_event_clock_spans_from_exclusions():
    report = aggregate_latency_traces([{
        "trace_id": "t1",
        "collector_server_duration_ms": 8,
        "rust_decode_us": 120,
        "event_receive_to_decision": [
            {"receive_to_decision_us": 2500, "clock_alignment_status": "same_boot_and_time_namespace"},
            {"receive_to_decision_us": None, "clock_alignment_status": "boot_id_mismatch"},
            {"receive_to_decision_us": 10, "clock_alignment_status": "monotonic_order_invalid"},
        ],
        "launch_slot_coverage": {"status": "incomplete", "slots": [
            {"offset": 0, "status": "complete", "coverage_scope": "mint"},
            {"offset": 1, "status": "incomplete", "coverage_scope": "global"},
            {"offset": 2, "status": "missing_row", "coverage_scope": None},
        ]},
    }], generated_at_ms=1000)

    assert report["stages"]["collector_server_duration"]["p50"] == 8
    assert report["stages"]["rust_decode"]["p50"] == 120
    assert report["stages"]["event_receive_to_decision"]["p50"] == 2500
    assert report["exclusions"]["boot_id_mismatch"] == 1
    assert report["exclusions"]["monotonic_order_invalid"] == 1
    assert report["slot_coverage"]["0"]["mint"]["coverage_pct"] == 100
    assert report["slot_coverage"]["1"]["global"]["coverage_pct"] == 0
    assert report["slot_coverage"]["2"]["missing_row"] == 1


def test_missing_trace_and_missing_created_slot_remain_explicit():
    report = aggregate_latency_traces([{
        "launch_slot_coverage": {
            "status": "unavailable_no_created_slot", "slots": [],
        },
    }], generated_at_ms=1000)
    assert report["trace_count"] == 1
    assert report["exclusions"]["trace_id_missing"] == 1
    assert report["coverage_diagnostics"]["unavailable_no_created_slot"] == 1
    assert report["stages"]["candidate_compute"]["p99"] is None


def test_trace_input_is_bounded_and_invalid_window_is_not_fabricated():
    report = aggregate_latency_traces(
        [{"trace_id": "a"}, {"trace_id": "b"}],
        generated_at_ms=1000, max_rows=1,
    )
    assert report["trace_count"] == 1
    assert report["truncated"] is True
    assert report["window"] == {"start_ms": None, "end_ms": None}


def _ts(seconds: float) -> datetime:
    return datetime.fromtimestamp(1_700_000_000 + seconds, tz=timezone.utc)


def test_ingestion_stages_use_persisted_anchors_and_count_exclusions():
    rows = [
        {
            "decode_status": "decoded",
            "received_at": _ts(0), "decode_first_claimed_at": _ts(10),
            "hydration_ready_at": _ts(25), "decoded_committed_at": _ts(30),
            "last_decode_attempt_at": _ts(12),
        },
        {
            "decode_status": "decoded",
            "received_at": _ts(0), "decode_first_claimed_at": _ts(50),
            "hydration_ready_at": _ts(70), "decoded_committed_at": _ts(90),
            "last_decode_attempt_at": _ts(55),
        },
        {
            # Still pending: no claim anchor yet, excluded everywhere.
            "decode_status": "pending",
            "received_at": _ts(0), "decode_first_claimed_at": None,
            "hydration_ready_at": None, "decoded_committed_at": None,
            "last_decode_attempt_at": None,
        },
        {
            # Out-of-order anchors are excluded, never clamped to zero.
            "decode_status": "decoded",
            "received_at": _ts(100), "decode_first_claimed_at": _ts(90),
            "hydration_ready_at": None, "decoded_committed_at": None,
            "last_decode_attempt_at": None,
        },
    ]
    report = aggregate_ingestion_stages(rows)
    assert report["row_count"] == 4
    assert report["status_counts"] == {"decoded": 3, "pending": 1}
    wait = report["stages_seconds"]["queue_wait_to_first_claim"]
    assert wait["sample_count"] == 2
    assert wait["p50"] == 10.0
    assert wait["p90"] == 50.0
    total = report["stages_seconds"]["received_to_decoded_commit"]
    assert total["sample_count"] == 2
    assert total["p50"] == 30.0
    assert total["max"] == 90.0
    assert report["exclusions"][
        "queue_wait_to_first_claim_anchor_missing"] == 1
    assert report["exclusions"][
        "queue_wait_to_first_claim_negative_duration"] == 1
    assert report["exclusions"][
        "hydration_ready_to_decoded_commit_anchor_missing"] == 2


def test_evidence_dispersion_reports_spread_only_with_two_dated_pieces():
    assert compute_evidence_dispersion({}) == {
        "pieces_dated": 0, "piece_ages_ms": {},
        "min_age_ms": None, "max_age_ms": None, "spread_ms": None,
    }
    single = compute_evidence_dispersion({"market_snapshot": 1200})
    assert single["pieces_dated"] == 1
    assert single["spread_ms"] is None
    spread = compute_evidence_dispersion({
        "market_snapshot": 1200, "exit_quote": None,
        "dual_flow_latest_event": 45_000, "wallet_graph_latest_event": -5,
    })
    # Negative ages are invalid data, not a piece: excluded like missing.
    assert spread["pieces_dated"] == 2
    assert spread["min_age_ms"] == 1200.0
    assert spread["max_age_ms"] == 45_000.0
    assert spread["spread_ms"] == 43_800.0


def test_event_samples_are_capped_per_stage():
    report = aggregate_latency_traces([{
        "trace_id": "bounded",
        "event_receive_to_decision": [
            {"receive_to_decision_us": index, "clock_alignment_status": "same_boot_and_time_namespace"}
            for index in range(10_001)
        ],
    }], generated_at_ms=1000)
    stage = report["stages"]["event_receive_to_decision"]
    assert stage["sample_count"] == 10_000
    assert report["exclusions"]["event_receive_to_decision_sample_cap_reached"] == 1
