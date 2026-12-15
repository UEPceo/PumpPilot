from collector.jito_route_landing_calibration import (
    calibrate_paired_observations,
    hac_mean_lcb95,
    wilson_lower_bound,
)


def pair(index, *, landed=True, treatment_pnl=2_000_000, control_pnl=500_000, tip=100_000):
    dimensions = {"route": "pumpswap", "region": "eu", "urgency": "normal", "regime": "volatile"}
    return {
        "opportunity_id": f"op-{index}",
        "treatment": {**dimensions, "landed": landed, "tip_lamports": tip,
                      "realized_net_pnl_lamports": treatment_pnl},
        "control": {**dimensions, "landed": True, "tip_lamports": 0,
                    "realized_net_pnl_lamports": control_pnl},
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
