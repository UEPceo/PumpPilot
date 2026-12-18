import json
from datetime import datetime, timedelta, timezone

from collector.audit_observability import (
    db_slo_summary,
    disk_usage_slo,
    latency_percentiles,
    percentile,
    venue_coverage,
)

T0 = datetime(2026, 12, 19, tzinfo=timezone.utc)


def test_venue_coverage_counts_quotable_nonquotable_reasons_and_unknown():
    rows = [
        {"venue": "pump_bonding_curve", "quotable": True, "reason": None},
        {"venue": "pump_bonding_curve", "quotable": False,
         "reason": "pump_curve_non_sol_quote_not_supported"},
        {"venue": "pump_bonding_curve", "quotable": False,
         "reason": "pump_curve_non_sol_quote_not_supported"},
        {"venue": "pumpswap", "quotable": False,
         "reason": "pumpswap_special_fee_mode_not_supported"},
        {"venue": "jupiter", "quotable": None, "reason": None},
        {"venue": "jupiter", "quotable": False, "reason": None},
    ]
    report = venue_coverage(rows)
    curve = report["venues"]["pump_bonding_curve"]
    assert curve["attempted"] == 3
    assert curve["quotable"] == 1
    assert curve["non_quotable"] == 2
    assert curve["non_quotable_reasons"] == {
        "pump_curve_non_sol_quote_not_supported": 2}
    assert report["venues"]["jupiter"]["unknown"] == 1
    assert report["venues"]["jupiter"]["non_quotable_reasons"] == {
        "reason_not_recorded": 1}
    assert report["total"]["attempted"] == 6
    assert report["total"]["quotable_pct_of_attempted"] == round(100 / 6, 2)
    json.dumps(report, allow_nan=False)
    assert venue_coverage([])["status"] == "no_venue_rows"


def test_percentile_interpolates_and_handles_empty():
    assert percentile([], 0.5) is None
    assert percentile([10.0], 0.99) == 10.0
    assert percentile([0.0, 100.0], 0.5) == 50.0
    assert percentile(list(range(101)), 0.95) == 95.0


def _latency_row(event_s, decode_s, evidence_s, decision_s, quote_s):
    def at(seconds):
        return None if seconds is None else T0 + timedelta(seconds=seconds)
    return {"event_at": at(event_s), "decoded_at": at(decode_s),
            "evidence_at": at(evidence_s), "decision_at": at(decision_s),
            "quote_at": at(quote_s)}


def test_latency_percentiles_exclude_missing_and_negative_by_name():
    rows = [
        _latency_row(0, 1, 3, 6, 10),
        _latency_row(0, 2, 4, 8, 12),
        # Quote captured before the decision: excluded, never clamped.
        _latency_row(0, 1, 3, 6, 5),
        # No decision persisted yet.
        _latency_row(0, 1, 3, None, 9),
        # Naive timestamp is invalid evidence.
        {"event_at": datetime(2026, 12, 19), "decoded_at": T0,
         "evidence_at": T0, "decision_at": T0, "quote_at": T0},
    ]
    report = latency_percentiles(rows)
    segments = report["segments"]
    assert segments["event_to_decode"]["n"] == 4
    assert segments["event_to_decode"]["p50_ms"] == 1000.0
    assert segments["event_to_decode"]["excluded"] == {
        "naive_or_invalid_timestamp": 1}
    # Rows 1, 2 and the naive-event row (its decision/quote are aware).
    assert segments["decision_to_quote"]["n"] == 3
    assert segments["decision_to_quote"]["excluded"]["negative_duration"] == 1
    assert segments["decision_to_quote"]["excluded"]["missing_start_timestamp"] == 1
    assert segments["event_to_quote"]["p99_ms"] is not None
    json.dumps(report, allow_nan=False)
    assert latency_percentiles([])["status"] == "no_candidate_rows"


def test_db_slo_summary_shapes_pg_stat_and_names_warnings():
    database = {
        "database_size_bytes": 123456, "temp_files": 7, "temp_bytes": 999,
        "deadlocks": 0, "xact_commit": 100, "xact_rollback": 2,
        "stats_reset": T0, "max_connections": 100,
    }
    tables = [{
        "relname": "collector_raw_notifications", "n_live_tup": 1000,
        "n_dead_tup": 50000, "last_autovacuum": T0,
        "last_autoanalyze": None, "autovacuum_count": 3,
    }]
    connections = [{"state": "active", "count": 90},
                   {"state": None, "count": 5}]
    disk = {"status": "reported", "used_pct": 91.0}
    report = db_slo_summary(database, tables, connections, disk)
    assert report["temp_bytes"] == 999
    assert report["stats_reset"] == T0.isoformat()
    assert report["connections_total"] == 95
    assert report["connection_utilization"] == 0.95
    assert "connection_utilization_above_80pct" in report["warnings"]
    assert "disk_used_above_85pct" in report["warnings"]
    assert any(w.startswith("dead_tuple_ratio_high:") for w in report["warnings"])
    json.dumps(report, allow_nan=False)
    assert db_slo_summary(None, [], [], disk)["status"] == "unavailable"


def test_disk_slo_never_guesses_a_path():
    assert disk_usage_slo(None)["status"] == "not_configured"
    assert disk_usage_slo("/nonexistent-pumppilot-path-xyz")["status"] == "unavailable"
    reported = disk_usage_slo("/")
    assert reported["status"] == "reported"
    assert 0 <= reported["used_pct"] <= 100
