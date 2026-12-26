from collector.latency_aggregation import aggregate_latency_traces, nearest_rank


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


def test_provider_freshness_uses_same_clock_domain_and_deduplicates_hot_events():
    event = {
        "signature": "sig-a", "slot": 42,
        "provider_observations": [
            {"provider_id": "rpc-a", "collector_received_at_ms": 900,
             "raw_notification_received_at_ms": 850},
            {"provider_id": "rpc-b", "collector_received_at_ms": 800,
             "raw_notification_received_at_ms": 700},
        ],
    }
    report = aggregate_latency_traces([
        {"trace_id": "first", "collector_generated_at_ms": 1000,
         "collector_event_trace": [event]},
        {"trace_id": "newer", "collector_generated_at_ms": 1100,
         "collector_event_trace": [{
             **event,
             "provider_observations": [
                 {"provider_id": "rpc-a", "collector_received_at_ms": 1050,
                  "raw_notification_received_at_ms": 1000},
                 {"provider_id": "rpc-b", "collector_received_at_ms": 1200,
                  "raw_notification_received_at_ms": 1150},
             ],
         }]},
    ], generated_at_ms=1200)
    providers = report["provider_freshness"]["providers"]
    assert providers["rpc-a"]["unique_event_count"] == 1
    assert providers["rpc-a"]["event_source_age_at_envelope_ms"]["p50"] == 50
    assert providers["rpc-a"]["raw_to_decoded_ingest_delay_ms"]["p50"] == 50
    assert providers["rpc-b"]["event_source_age_at_envelope_ms"]["p50"] == 200
    assert report["exclusions"]["provider_receive_anchor_in_future"] == 1
    assert report["provider_freshness"]["clock_domain"] == "collector_host_utc_wall_only"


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
