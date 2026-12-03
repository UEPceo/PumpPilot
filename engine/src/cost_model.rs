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
