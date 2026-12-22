from collector.jito_route_landing_calibration import (
    calibrate_paired_observations, hac_mean_lcb95, wilson_lower_bound,
)


def pair(index, *, treatment_landed=True, control_landed=True,
         treatment_pnl=None, control_pnl=500_000, tip=100_000, route="jito_bundle", control_route="direct_rpc"):
    if treatment_pnl is None:
        treatment_pnl = 2_000_000 + (index % 7) * 50_000
    dims = {"region": "eu", "urgency": "normal", "regime": "volatile"}
    treatment_dims = {**dims, "route": route, "mint": "So11111111111111111111111111111111111111112",
                      "market_context_sha256": "d" * 64}
    control_dims = {**dims, "route": control_route, "mint": "So11111111111111111111111111111111111111112",
                    "market_context_sha256": "d" * 64}
    event_at = 1_800_000_000_000 + index * 2_000
    return {
        "pair_id": f"pair-{route}-{index}",
        "treatment_opportunity_id": f"treatment-opp-{route}-{index}",
        "control_opportunity_id": f"control-opp-{route}-{index}",
        "treatment": {**treatment_dims, "observed_at_ms": event_at + 100, "landed": treatment_landed,
                      "tip_lamports": tip, "realized_net_pnl_lamports": treatment_pnl,
                      "pnl_basis": "all_in_sealed_net_lamports"},
        "control": {**control_dims, "observed_at_ms": event_at, "landed": control_landed,
                    "tip_lamports": 0, "realized_net_pnl_lamports": control_pnl,
                    "pnl_basis": "all_in_sealed_net_lamports"},
    }


def test_wilson_lower_bound_is_conservative_and_bounded():
    assert wilson_lower_bound(100, 100) < 1.0
    assert wilson_lower_bound(0, 100) == 0.0
    assert wilson_lower_bound(1, 0) is None


def test_hac_lcb_rejects_nonpositive_incremental_expectancy():
    assert hac_mean_lcb95([100.0 + (i % 5) for i in range(100)]) > 0
    assert hac_mean_lcb95([-100.0 - (i % 5) for i in range(100)]) < 0


def test_route_calibration_requires_minimum_pairs_and_positive_net_lcb():
    report = calibrate_paired_observations([pair(i, control_landed=False) for i in range(100)])
    result = report["strata"][0]
    assert report["status"] == "reported" and report["eligible_strata"] == 0
    assert result["treatment_landed"] == 100 and result["control_landed"] == 0
    assert result["paired_landing_rate_delta"] == 1.0
    assert result["paired_landing_delta_hac_lcb"] is None
    assert result["calibration_eligible"] is False
    assert report["policy_action"] == "none_research_diagnostics_only"
    assert result["event_time_start_ms"] < result["event_time_end_ms"]


def test_no_landing_improvement_means_ineligible_even_with_high_landing_rates():
    result = calibrate_paired_observations([pair(i) for i in range(120)])["strata"][0]
    assert result["treatment_landing_rate"] == result["control_landing_rate"] == 1.0
    assert result["paired_landing_rate_delta"] == 0.0
    assert result["paired_landing_delta_hac_lcb"] is None
    assert result["calibration_eligible"] is False


def test_small_and_negative_samples_are_not_promoted():
    assert calibrate_paired_observations([pair(i, control_landed=False) for i in range(99)])["eligible_strata"] == 0
    negative = [pair(i, control_landed=False, treatment_pnl=-100_000, control_pnl=100_000) for i in range(100)]
    assert calibrate_paired_observations(negative)["eligible_strata"] == 0


def test_unpaired_dimensions_and_duplicate_opportunities_are_rejected():
    bad = pair(1)
    bad["control"]["region"] = "us"
    report = calibrate_paired_observations([bad, pair(2), pair(2)])
    assert report["eligible_strata"] == 0
    assert report["excluded"]["paired_region_mismatch"] == 1
    assert report["excluded"]["duplicate_matched_pair"] == 1


def test_hac_is_invariant_to_input_arrival_order():
    rows = [pair(i, control_landed=False, treatment_pnl=1_000_000 + (i % 7) * 50_000) for i in range(120)]
    a, b = calibrate_paired_observations(rows)["strata"][0], calibrate_paired_observations(rows[::-1])["strata"][0]
    assert a["incremental_net_hac_lcb_lamports"] == b["incremental_net_hac_lcb_lamports"]
    assert a["event_time_start_ms"] == b["event_time_start_ms"]


def test_missing_and_excessively_skewed_timestamps_are_rejected():
    missing, skewed = pair(1), pair(2)
    del missing["treatment"]["observed_at_ms"]
    skewed["treatment"]["observed_at_ms"] += 1_001
    report = calibrate_paired_observations([missing, skewed])
    assert report["status"] == "insufficient_data"
    assert report["excluded"]["treatment_observed_at_ms_invalid"] == 1
    assert report["excluded"]["paired_timestamp_skew_exceeded"] == 1


def test_ambiguous_timestamp_collisions_exclude_both_pairs():
    first, second = pair(1), pair(2)
    second["treatment"]["observed_at_ms"] = first["treatment"]["observed_at_ms"]
    second["control"]["observed_at_ms"] = first["control"]["observed_at_ms"]
    report = calibrate_paired_observations([first, second])
    assert report["strata"][0]["paired_observations"] == 0
    assert report["excluded"]["temporal_timestamp_collision"] == 2


def test_multiple_comparison_correction_grows_with_strata_count():
    one = calibrate_paired_observations([pair(i, control_landed=False, route="a") for i in range(100)])
    rows = ([pair(i, control_landed=False, route="a") for i in range(100)]
            + [pair(i, control_landed=False, route="b") for i in range(100)])
    many = calibrate_paired_observations(rows)
    assert one["strata_tested"] == 1 and many["strata_tested"] == 2
    assert many["familywise_critical_z"] > one["familywise_critical_z"]
    assert many["multiple_comparison_method"] == "bonferroni_one_sided"


def test_invalid_boolean_and_missing_control_landing_are_rejected():
    invalid, missing = pair(1), pair(2)
    invalid["treatment"]["landed"] = 1
    del missing["control"]["landed"]
    report = calibrate_paired_observations([invalid, missing])
    assert report["excluded"]["landing_outcome_missing"] == 2


def test_hac_zero_variance_sequences_are_not_treated_as_certain():
    assert hac_mean_lcb95([1.0] * 100) is None
    assert hac_mean_lcb95([0.0] * 100) is None


def test_paired_landing_hac_uses_variation_and_can_detect_incremental_gain():
    rows = []
    for i in range(200):
        # Both arms have a mixture of landed/not-landed outcomes; treatment
        # has a 10 percentage-point uplift with event-time variation.
        rows.append(pair(i, treatment_landed=(i % 10 != 0),
                         control_landed=(i % 10 >= 2),
                         treatment_pnl=2_000_000 + (i % 7) * 10_000))
    result = calibrate_paired_observations(rows)["strata"][0]
    assert result["paired_landing_rate_delta"] > 0
    assert result["paired_landing_delta_hac_lcb"] > 0
    assert result["calibration_eligible"] is True



def test_sealed_net_pnl_does_not_subtract_jito_tip_twice():
    rows = [pair(i, control_landed=False, treatment_pnl=1_000_000 + (i % 7) * 10_000,
                 control_pnl=0, tip=100_000) for i in range(120)]
    result = calibrate_paired_observations(rows)["strata"][0]
    assert result["mean_incremental_net_lamports"] == sum(
        1_000_000 + (i % 7) * 10_000 for i in range(120)
    ) / 120
    assert result["mean_treatment_tip_lamports"] == 100_000


def test_unsealed_or_pre_tip_pnl_basis_is_rejected():
    invalid = pair(1)
    invalid["treatment"]["pnl_basis"] = "gross_before_costs"
    report = calibrate_paired_observations([invalid])
    assert report["status"] == "insufficient_data"
    assert report["excluded"]["sealed_all_in_pnl_basis_required"] == 1



def test_treatment_and_control_may_use_different_routes():
    rows = [pair(i, control_landed=(i % 5 != 0), treatment_landed=(i % 5 != 1),
                 treatment_pnl=1_000_000 + (i % 7) * 20_000,
                 control_pnl=800_000 + (i % 9) * 10_000) for i in range(120)]
    result = calibrate_paired_observations(rows)["strata"][0]
    assert result["route"] == "jito_bundle"
    assert result["control_route"] == "direct_rpc"
