//! All-in round-trip cost model. All absolute network costs are normalized by
//! the quoted trade notional; missing or invalid values fail closed.

#[derive(Clone, Debug, PartialEq)]
pub struct CostBreakdown {
    pub notional_lamports: u64,
    pub buy_fee_bps: u16,
    pub sell_fee_bps: u16,
    pub entry_impact_bps: u16,
    pub exit_impact_bps: u16,
    pub buy_transfer_fee_bps: u16,
    pub sell_transfer_fee_bps: u16,
    /// Sum for the complete round trip, not per leg.
    pub signature_fee_lamports: u64,
    pub priority_fee_lamports: u64,
    pub rent_and_ata_lamports: u64,
    pub tip_lamports: u64,
    pub quote_age_ms: u64,
}

impl CostBreakdown {
    pub fn round_trip_fraction(&self) -> Option<f64> {
        if self.notional_lamports == 0 { return None; }
        let bps = [
            self.buy_fee_bps, self.sell_fee_bps,
            self.entry_impact_bps, self.exit_impact_bps,
            self.buy_transfer_fee_bps, self.sell_transfer_fee_bps,
        ];
        if bps.iter().any(|v| *v > 10_000) { return None; }
        let variable = bps.iter().map(|v| *v as f64 / 10_000.0).sum::<f64>();
        let fixed_lamports = self.signature_fee_lamports
            .saturating_add(self.priority_fee_lamports)
            .saturating_add(self.rent_and_ata_lamports)
            .saturating_add(self.tip_lamports);
        let fixed = fixed_lamports as f64 / self.notional_lamports as f64;
        let total = variable + fixed;
        if total.is_finite() && (0.0..=5.0).contains(&total) { Some(total) } else { None }
    }

    /// Research stress: multiply measured costs, never expected returns.
    pub fn stressed_round_trip_fraction(&self, multiplier: f64) -> Option<f64> {
        if !multiplier.is_finite() || !(1.0..=5.0).contains(&multiplier) { return None; }
        let stressed = self.round_trip_fraction()? * multiplier;
        if stressed.is_finite() && stressed <= 5.0 { Some(stressed) } else { None }
    }

    pub fn quote_is_fresh(&self, max_age_ms: u64) -> bool {
        self.quote_age_ms <= max_age_ms
    }
}

pub fn net_edge_clears(
    expected_gross_edge_fraction: f64,
    all_in_cost_fraction: f64,
    minimum_net_edge_buffer: f64,
) -> bool {
    expected_gross_edge_fraction.is_finite()
        && all_in_cost_fraction.is_finite()
        && minimum_net_edge_buffer.is_finite()
        && (0.0..=1.0).contains(&expected_gross_edge_fraction)
        && (0.0..=5.0).contains(&all_in_cost_fraction)
        && (0.0..=0.10).contains(&minimum_net_edge_buffer)
        && expected_gross_edge_fraction > all_in_cost_fraction + minimum_net_edge_buffer
}


pub const MIN_EXIT_RELIABILITY_RESOLVED_POSITIONS: u64 = 50;
pub const MAX_EXIT_RELIABILITY_CENSOR_RATE: f64 = 0.20;
/// Current PAPER exit calibration is rejected when its newest supporting
/// intent outcome is older than seven days. Historical pre-OOS snapshots
/// are exempt because their cutoff is part of the walk-forward design.
pub const MAX_EXIT_RELIABILITY_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Conservative lower confidence bound from terminal PAPER exit-intent outcomes.
/// Pending/unknown positions remain censored and excessive censoring invalidates
/// calibration. This measures the PAPER intent model only, not chain execution.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExitReliabilityCalibration {
    pub successful_positions: u64,
    pub failed_positions: u64,
    pub censored_positions: u64,
    pub success_probability_lcb95: f64,
}

/// Current (not historical pre-OOS) exit calibration is usable only when
/// its latest supporting terminal outcome is present, not future-dated, and
/// within the configured freshness horizon.
pub fn exit_reliability_is_fresh(
    latest_observed_at_ms: Option<u64>,
    now_ms: u64,
) -> bool {
    latest_observed_at_ms
        .and_then(|observed_at| now_ms.checked_sub(observed_at))
        .map(|age_ms| age_ms <= MAX_EXIT_RELIABILITY_AGE_MS)
        .unwrap_or(false)
}

pub fn calibrate_exit_reliability(
    successful_positions: u64,
    failed_positions: u64,
    censored_positions: u64,
) -> Option<ExitReliabilityCalibration> {
    let resolved = successful_positions.checked_add(failed_positions)?;
    let total = resolved.checked_add(censored_positions)?;
    if resolved < MIN_EXIT_RELIABILITY_RESOLVED_POSITIONS || total == 0 {
        return None;
    }
    let censor_rate = censored_positions as f64 / total as f64;
    if !censor_rate.is_finite() || censor_rate > MAX_EXIT_RELIABILITY_CENSOR_RATE {
        return None;
    }
    // Censored positions are not silently assumed missing-at-random. Keep
    // the explicit censor-rate ceiling above, and count every remaining
    // censored position as a failed exit in the conservative lower bound.
    // The returned raw counts remain separate for auditability.
    let conservative_n = total as f64;
    let p = successful_positions as f64 / conservative_n;
    // One-sided 95% Wilson lower bound (z = 1.6448536269514722).
    const Z: f64 = 1.644_853_626_951_472_2;
    let z2 = Z * Z;
    let denominator = 1.0 + z2 / conservative_n;
    let center = p + z2 / (2.0 * conservative_n);
    let margin = Z * (p * (1.0 - p) / conservative_n
        + z2 / (4.0 * conservative_n * conservative_n)).sqrt();
    let lower = ((center - margin) / denominator).clamp(0.0, 1.0);
    if !lower.is_finite() { return None; }
    Some(ExitReliabilityCalibration {
        successful_positions, failed_positions, censored_positions,
        success_probability_lcb95: lower,
    })
}

/// Research-only estimate of the two mutually exclusive exit outcomes.
/// `failure_net_return_fraction` must include the loss and costs incurred
/// when a position cannot be exited as planned; it is never assumed to be 0.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExitOutcomeEstimate {
    pub successful_exit_probability: f64,
    /// Gross return conditional on a successful exit, before round-trip costs.
    pub gross_return_if_exited_fraction: f64,
    pub all_in_cost_fraction: f64,
    /// Net return in the failed/unsellable exit scenario, including incurred costs.
    pub failure_net_return_fraction: f64,
    /// Conservative model/estimation uncertainty haircut.
    pub uncertainty_buffer_fraction: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExpectedNetOutcome {
    pub conditional_success_net_return_fraction: f64,
    pub expected_net_return_fraction: f64,
}

/// Probability-weighted net outcome. This is an analytical primitive only:
/// callers must calibrate exit probabilities and failure outcomes from
/// chronological, size-specific, reconciled evidence before using it in a gate.
pub fn expected_net_outcome(input: ExitOutcomeEstimate) -> Option<ExpectedNetOutcome> {
    let p = input.successful_exit_probability;
    let gross = input.gross_return_if_exited_fraction;
    let costs = input.all_in_cost_fraction;
    let failure = input.failure_net_return_fraction;
    let uncertainty = input.uncertainty_buffer_fraction;
    if !p.is_finite() || !(0.0..=1.0).contains(&p)
        || !gross.is_finite() || !(-1.0..=10.0).contains(&gross)
        || !costs.is_finite() || !(0.0..=5.0).contains(&costs)
        || !failure.is_finite() || !(-6.0..=0.0).contains(&failure)
        || !uncertainty.is_finite() || !(0.0..=0.10).contains(&uncertainty) {
        return None;
    }
    let conditional = gross - costs;
    let expected = p * conditional + (1.0 - p) * failure - uncertainty;
    if !conditional.is_finite() || !expected.is_finite() {
        return None;
    }
    Some(ExpectedNetOutcome {
        conditional_success_net_return_fraction: conditional,
        expected_net_return_fraction: expected,
    })
}

pub fn recommended_buffer(strategy_type: &str) -> f64 {
    match strategy_type {
        "liquidity_range" => 0.002,
        "momentum" | "breakout" => 0.004,
        "wallet_alpha" => 0.003,
        "mean_reversion" => 0.0025,
        _ => 0.003,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn costs() -> CostBreakdown {
        CostBreakdown {
            notional_lamports: 100_000_000,
            buy_fee_bps: 30, sell_fee_bps: 30,
            entry_impact_bps: 20, exit_impact_bps: 20,
            buy_transfer_fee_bps: 0, sell_transfer_fee_bps: 0,
            signature_fee_lamports: 5_000,
            priority_fee_lamports: 10_000,
            rent_and_ata_lamports: 0, tip_lamports: 0,
            quote_age_ms: 500,
        }
    }

    #[test]
    fn current_exit_reliability_requires_fresh_non_future_timestamp() {
        let now = 2_000_000_000;
        assert!(exit_reliability_is_fresh(Some(now - 1_000), now));
        assert!(exit_reliability_is_fresh(
            Some(now - MAX_EXIT_RELIABILITY_AGE_MS), now));
        assert!(!exit_reliability_is_fresh(
            Some(now - MAX_EXIT_RELIABILITY_AGE_MS - 1), now));
        assert!(!exit_reliability_is_fresh(Some(now + 1), now));
        assert!(!exit_reliability_is_fresh(None, now));
    }

    #[test]
    fn exit_reliability_requires_minimum_resolved_sample_and_bounds_censoring() {
        assert!(calibrate_exit_reliability(48, 1, 0).is_none());
        assert!(calibrate_exit_reliability(50, 0, 13).is_none());
        let calibrated = calibrate_exit_reliability(50, 0, 0).unwrap();
        assert!(calibrated.success_probability_lcb95 < 1.0);
        assert!(calibrated.success_probability_lcb95 > 0.8);
        assert_eq!(calibrated.successful_positions, 50);
    }

    #[test]
    fn exit_reliability_treats_censored_positions_as_failures_in_lower_bound() {
        let uncensored = calibrate_exit_reliability(80, 20, 0).unwrap();
        let censored = calibrate_exit_reliability(80, 20, 10).unwrap();
        assert!(censored.success_probability_lcb95 < uncensored.success_probability_lcb95);
        assert_eq!(censored.censored_positions, 10);
        assert!(calibrate_exit_reliability(80, 20, 26).is_none());
    }

    #[test]
    fn exit_reliability_penalizes_failures_and_rejects_over_censoring() {
        let clean = calibrate_exit_reliability(90, 10, 0).unwrap();
        let lower = calibrate_exit_reliability(80, 20, 0).unwrap();
        assert!(clean.success_probability_lcb95 > lower.success_probability_lcb95);
        assert!(calibrate_exit_reliability(90, 10, 26).is_none());
    }

    #[test]
    fn expected_net_outcome_weights_success_and_failed_exit() {
        let outcome = expected_net_outcome(ExitOutcomeEstimate {
            successful_exit_probability: 0.8,
            gross_return_if_exited_fraction: 0.10,
            all_in_cost_fraction: 0.03,
            failure_net_return_fraction: -0.40,
            uncertainty_buffer_fraction: 0.01,
        }).unwrap();
        assert!((outcome.conditional_success_net_return_fraction - 0.07).abs() < 1e-12);
        // 0.8 * 0.07 + 0.2 * -0.40 - 0.01 = -0.034
        assert!((outcome.expected_net_return_fraction - (-0.034)).abs() < 1e-12);
    }

    #[test]
    fn expected_net_outcome_fails_closed_on_missing_or_invalid_probabilities() {
        let base = ExitOutcomeEstimate {
            successful_exit_probability: 0.8,
            gross_return_if_exited_fraction: 0.10,
            all_in_cost_fraction: 0.03,
            failure_net_return_fraction: -0.40,
            uncertainty_buffer_fraction: 0.01,
        };
        let mut invalid = base;
        invalid.successful_exit_probability = f64::NAN;
        assert_eq!(expected_net_outcome(invalid), None);
        invalid = base;
        invalid.successful_exit_probability = 1.01;
        assert_eq!(expected_net_outcome(invalid), None);
        invalid = base;
        invalid.failure_net_return_fraction = 0.01;
        assert_eq!(expected_net_outcome(invalid), None);
    }

    #[test]
    fn expected_net_outcome_includes_quoted_cost_proxy_in_failed_exit_case() {
        let outcome = expected_net_outcome(ExitOutcomeEstimate {
            successful_exit_probability: 0.0,
            gross_return_if_exited_fraction: 0.10,
            all_in_cost_fraction: 0.025,
            failure_net_return_fraction: -1.025,
            uncertainty_buffer_fraction: 0.0,
        }).unwrap();
        assert!((outcome.expected_net_return_fraction - (-1.025)).abs() < 1e-12);
        let mut invalid = ExitOutcomeEstimate {
            successful_exit_probability: 0.0,
            gross_return_if_exited_fraction: 0.10,
            all_in_cost_fraction: 0.025,
            failure_net_return_fraction: -6.01,
            uncertainty_buffer_fraction: 0.0,
        };
        assert_eq!(expected_net_outcome(invalid), None);
        invalid.failure_net_return_fraction = -1.025;
        assert!(expected_net_outcome(invalid).is_some());
    }

    #[test]
    fn expected_net_outcome_penalizes_unsellable_scenario() {
        let base = ExitOutcomeEstimate {
            successful_exit_probability: 1.0,
            gross_return_if_exited_fraction: 0.05,
            all_in_cost_fraction: 0.02,
            failure_net_return_fraction: -0.50,
            uncertainty_buffer_fraction: 0.0,
        };
        let certain = expected_net_outcome(base).unwrap().expected_net_return_fraction;
        let mut uncertain = base;
        uncertain.successful_exit_probability = 0.5;
        let uncertain_value = expected_net_outcome(uncertain).unwrap().expected_net_return_fraction;
        assert!(uncertain_value < certain);
    }

    #[test]
    fn includes_variable_and_absolute_round_trip_costs() {
        let c = costs();
        let value = c.round_trip_fraction().unwrap();
        assert!((value - 0.01015).abs() < 1e-9);
    }

    #[test]
    fn stress_multiplier_applies_to_cost_only() {
        let c = costs();
        assert!((c.stressed_round_trip_fraction(1.5).unwrap()
            - c.round_trip_fraction().unwrap() * 1.5).abs() < 1e-12);
    }

    #[test]
    fn zero_notional_and_invalid_bps_fail_closed() {
        let mut c = costs();
        c.notional_lamports = 0;
        assert_eq!(c.round_trip_fraction(), None);
        c = costs();
        c.buy_fee_bps = 10_001;
        assert_eq!(c.round_trip_fraction(), None);
    }

    #[test]
    fn stale_quote_is_not_fresh() {
        let mut c = costs();
        c.quote_age_ms = 1_501;
        assert!(!c.quote_is_fresh(1_500));
    }

    #[test]
    fn edge_must_exceed_cost_and_buffer() {
        assert!(net_edge_clears(0.03, 0.02, 0.003));
        assert!(!net_edge_clears(0.023, 0.02, 0.003));
        assert!(!net_edge_clears(f64::NAN, 0.02, 0.003));
    }
}
