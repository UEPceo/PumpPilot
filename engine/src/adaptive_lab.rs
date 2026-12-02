//! Stateful adaptation scenarios for the headless virtual lab.
use crate::adaptive::{AdaptiveController, AdaptiveDecision, MarketRegime, PositionAction, RegimeObservation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdaptiveScenario {
    HealthyHold,
    PersistentDistribution,
    CriticalLiquidityShock,
    FeedLoss,
    VolatilitySpike,
    PoorStrategyExpectancy,
    StaleSellQuote,
    RecoveryAfterTransientShock,
    MalformedObservation,
    OnchainCreatorSale,
    OnchainSellerDominance,
    OnchainQuorumLoss,
}

impl AdaptiveScenario {
    pub const ALL: [Self; 12] = [
        Self::HealthyHold, Self::PersistentDistribution, Self::CriticalLiquidityShock,
        Self::FeedLoss, Self::VolatilitySpike, Self::PoorStrategyExpectancy,
        Self::StaleSellQuote, Self::RecoveryAfterTransientShock, Self::MalformedObservation,
        Self::OnchainCreatorSale, Self::OnchainSellerDominance, Self::OnchainQuorumLoss,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::HealthyHold => "adaptive_healthy_hold",
            Self::PersistentDistribution => "adaptive_persistent_distribution",
            Self::CriticalLiquidityShock => "adaptive_critical_liquidity_shock",
            Self::FeedLoss => "adaptive_feed_loss",
            Self::VolatilitySpike => "adaptive_volatility_spike",
            Self::PoorStrategyExpectancy => "adaptive_poor_strategy_expectancy",
            Self::StaleSellQuote => "adaptive_stale_sell_quote",
            Self::RecoveryAfterTransientShock => "adaptive_recovery_after_transient_shock",
            Self::MalformedObservation => "adaptive_malformed_observation",
            Self::OnchainCreatorSale => "adaptive_onchain_creator_sale",
            Self::OnchainSellerDominance => "adaptive_onchain_seller_dominance",
            Self::OnchainQuorumLoss => "adaptive_onchain_quorum_loss",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AdaptiveLabResult {
    pub scenario: AdaptiveScenario,
    pub decisions: Vec<AdaptiveDecision>,
    pub expectation_met: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AdaptiveLabReport {
    pub runs: Vec<AdaptiveLabResult>,
    pub passed: usize,
    pub failed: usize,
}

impl AdaptiveLabReport {
    pub fn is_success(&self) -> bool {
        self.failed == 0 && self.passed == AdaptiveScenario::ALL.len()
    }
}

fn healthy() -> RegimeObservation {
    RegimeObservation {
        feed_healthy: true,
        sell_quote_fresh: true,
        liquidity_drop_pct: Some(2.0),
        drawdown_from_peak_pct: Some(3.0),
        price_change_pct: Some(4.0),
        organic_buyers_change_pct: Some(10.0),
        volatility_ratio: Some(1.0), indicator_data_fresh: true,
        indicator_alignment: Some(0), indicator_conflict_ratio: Some(0.05),
        indicator_trend_strength: Some(0.5),
        strategy_expectancy_bps: Some(8.0),
        strategy_closed_trade_count: 40,
        onchain_evidence_fresh: true, onchain_event_count_5m: 12,
        unique_buyers_30s: 8, unique_sellers_30s: 3,
        creator_sold_60s: Some(false), provider_agreement_coverage_pct: Some(100.0),
        net_quote_flow_ratio_pct: Some(10.0), top_wallet_flow_share_pct: Some(20.0),
    }
}

pub fn run_scenario(scenario: AdaptiveScenario) -> AdaptiveLabResult {
    let mut controller = AdaptiveController::default();
    let mut x = healthy();
    let mut decisions = Vec::new();
    let expectation_met = match scenario {
        AdaptiveScenario::HealthyHold => {
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Expansion && d.actions.contains(&PositionAction::Hold);
            decisions.push(d); ok
        }
        AdaptiveScenario::PersistentDistribution => {
            x.liquidity_drop_pct = Some(25.0);
            decisions.push(controller.evaluate(&x));
            let d = controller.evaluate(&x);
            let ok = d.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 })
                && d.actions.contains(&PositionAction::FreezeNewEntries);
            decisions.push(d); ok
        }
        AdaptiveScenario::CriticalLiquidityShock => {
            x.liquidity_drop_pct = Some(45.0);
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Capitulation && d.actions.contains(&PositionAction::ExitReview);
            decisions.push(d); ok
        }
        AdaptiveScenario::FeedLoss => {
            x.feed_healthy = false;
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Unknown
                && d.actions.contains(&PositionAction::FreezeNewEntries)
                && d.actions.contains(&PositionAction::Hold)
                && !d.actions.contains(&PositionAction::ExitReview);
            decisions.push(d); ok
        }
        AdaptiveScenario::VolatilitySpike => {
            x.volatility_ratio = Some(3.2);
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::HighVolatility
                && d.actions.contains(&PositionAction::TightenRisk)
                && d.actions.contains(&PositionAction::FreezeNewEntries);
            decisions.push(d); ok
        }
        AdaptiveScenario::PoorStrategyExpectancy => {
            x.strategy_expectancy_bps = Some(-12.0);
            decisions.push(controller.evaluate(&x));
            let d = controller.evaluate(&x);
            let ok = d.actions.contains(&PositionAction::PauseStrategy)
                && d.actions.contains(&PositionAction::ReduceExposure { basis_points: 5_000 });
            decisions.push(d); ok
        }
        AdaptiveScenario::StaleSellQuote => {
            x.sell_quote_fresh = false;
            let d = controller.evaluate(&x);
            let ok = d.actions.contains(&PositionAction::FreezeNewEntries)
                && d.reasons.contains(&"sell_quote_stale_or_unavailable");
            decisions.push(d); ok
        }
        AdaptiveScenario::RecoveryAfterTransientShock => {
            x.liquidity_drop_pct = Some(25.0);
            decisions.push(controller.evaluate(&x));
            x = healthy();
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Expansion
                && d.actions.contains(&PositionAction::Hold)
                && d.adverse_observations == 0;
            decisions.push(d); ok
        }
        AdaptiveScenario::MalformedObservation => {
            x.drawdown_from_peak_pct = Some(f64::NAN);
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Unknown
                && d.actions.contains(&PositionAction::FreezeNewEntries);
            decisions.push(d); ok
        }
        AdaptiveScenario::OnchainCreatorSale => {
            x.creator_sold_60s = Some(true);
            let d = controller.evaluate(&x);
            let ok = d.actions.contains(&PositionAction::ExitReview)
                && d.actions.contains(&PositionAction::FreezeNewEntries)
                && d.reasons.contains(&"creator_wallet_selling_detected");
            decisions.push(d); ok
        }
        AdaptiveScenario::OnchainSellerDominance => {
            x.unique_buyers_30s = 2;
            x.unique_sellers_30s = 7;
            decisions.push(controller.evaluate(&x));
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Distribution
                && d.actions.contains(&PositionAction::ReduceExposure { basis_points: 2_500 });
            decisions.push(d); ok
        }
        AdaptiveScenario::OnchainQuorumLoss => {
            x.provider_agreement_coverage_pct = Some(75.0);
            let d = controller.evaluate(&x);
            let ok = d.regime == MarketRegime::Unknown
                && d.actions.contains(&PositionAction::FreezeNewEntries)
                && d.actions.contains(&PositionAction::Hold)
                && !d.actions.contains(&PositionAction::ExitReview);
            decisions.push(d); ok
        }
    };
    AdaptiveLabResult { scenario, decisions, expectation_met }
}

pub fn run_suite() -> AdaptiveLabReport {
    let runs: Vec<_> = AdaptiveScenario::ALL.into_iter().map(run_scenario).collect();
    let passed = runs.iter().filter(|r| r.expectation_met).count();
    let failed = runs.len() - passed;
    AdaptiveLabReport { runs, passed, failed }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_adaptive_scenarios_pass_deterministically() {
        let first = run_suite();
        let second = run_suite();
        assert!(first.is_success(), "failed {} of {}", first.failed, first.runs.len());
        assert_eq!(first, second);
    }

    #[test]
    fn feed_loss_never_fabricates_executable_exit() {
        let r = run_scenario(AdaptiveScenario::FeedLoss);
        let d = r.decisions.last().unwrap();
        assert!(d.actions.contains(&PositionAction::Hold));
        assert!(!d.actions.contains(&PositionAction::ExitReview));
    }
}
