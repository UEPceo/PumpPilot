from collector.jito_route_landing_calibration import (
    calibrate_paired_observations,
    hac_mean_lcb95,
    wilson_lower_bound,
)


def pair(index, *, landed=True, treatment_pnl=2_000_000, control_pnl=500_000, tip=100_000):
    dimensions = {"route": "pumpswap", "region": "eu", "urgency": "normal", "regime": "volatile"}
    event_at = 1_800_000_000_000 + index * 2_000
    return {
        "opportunity_id": f"op-{index}",
        "treatment": {**dimensions, "observed_at_ms": event_at + 100, "landed": landed,
                      "tip_lamports": tip, "realized_net_pnl_lamports": treatment_pnl},
        "control": {**dimensions, "observed_at_ms": event_at, "landed": True,
                    "tip_lamports": 0, "realized_net_pnl_lamports": control_pnl},
    }


def test_wilson_lower_bound_is_conservative_and_bounded():
    assert wilson_lower_bound(100, 100) < 1.0
    assert wilson_lower_bound(0, 100) == 0.0
    assert wilson_lower_bound(1, 0) is None


def test_hac_lcb_rejects_nonpositive_incremental_expectancy():
    assert hac_mean_lcb95([100.0] * 100) > 0
    assert hac_mean_lcb95([-100.0] * 100) < 0


def test_route_calibration_requires_minimum_pairs_and_positive_net_lcb():
    report = calibrate_paired_observations([pair(i) for i in range(100)])
    assert report["status"] == "reported"
    assert report["eligible_strata"] == 1
    assert report["strata"][0]["calibration_eligible"] is True
    assert report["policy_action"] == "none_research_diagnostics_only"
    assert report["strata"][0]["event_time_start_ms"] < report["strata"][0]["event_time_end_ms"]


def test_route_calibration_never_promotes_small_or_negative_samples():
    small = calibrate_paired_observations([pair(i) for i in range(99)])
    assert small["eligible_strata"] == 0
    negative = calibrate_paired_observations([
        pair(i, treatment_pnl=-100_000, control_pnl=100_000) for i in range(100)
    ])
    assert negative["eligible_strata"] == 0


def test_route_calibration_rejects_unpaired_dimensions_and_duplicate_opportunities():
    bad = pair(1)
    bad["control"]["region"] = "us"
    report = calibrate_paired_observations([bad, pair(2), pair(2)])
    assert report["eligible_strata"] == 0
    assert report["excluded"]["paired_region_mismatch"] == 1
    assert report["excluded"]["duplicate_opportunity"] == 1


def test_hac_is_invariant_to_input_arrival_order():
    rows = [pair(i, treatment_pnl=1_000_000 + (i % 7) * 50_000) for i in range(120)]
    forward = calibrate_paired_observations(rows)["strata"][0]
    reversed_report = calibrate_paired_observations(list(reversed(rows)))["strata"][0]
    assert forward["incremental_net_hac_lcb95_lamports"] == reversed_report["incremental_net_hac_lcb95_lamports"]
    assert forward["event_time_start_ms"] == reversed_report["event_time_start_ms"]


def test_temporal_integrity_rejects_missing_and_excessively_skewed_pairs():
    missing = pair(1)
    del missing["treatment"]["observed_at_ms"]
    skewed = pair(2)
    skewed["treatment"]["observed_at_ms"] += 1_001
    report = calibrate_paired_observations([missing, skewed])
    assert report["status"] == "insufficient_data"
    assert report["excluded"]["treatment_observed_at_ms_invalid"] == 1
    assert report["excluded"]["paired_timestamp_skew_exceeded"] == 1


def test_temporal_integrity_excludes_ambiguous_timestamp_collisions():
    first = pair(1)
    second = pair(2)
    second["treatment"]["observed_at_ms"] = first["treatment"]["observed_at_ms"]
    second["control"]["observed_at_ms"] = first["control"]["observed_at_ms"]
    report = calibrate_paired_observations([first, second])
    assert report["strata"][0]["paired_observations"] == 0
    assert report["excluded"]["temporal_timestamp_collision"] == 2
