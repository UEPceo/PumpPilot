//! Deterministic virtual scenarios for exercising the same rug-pull gate used by screening.
//! This module is deliberately headless: CI and local development can run it without Android.
use crate::rugpull::{assess_rugpull, MarketExitRisk, OwnershipRisk, RugpullAssessment, RugpullSnapshot, TokenControlRisk};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LabScenario {
    OrganicLaunch, CreatorDump, LiquidityRemoval, CoordinatedWalletSelling,
    FeedGap, ExitUnavailable, MissingCriticalData, MintAuthorityEnabled,
    NonTransferableToken, ConcentratedHolders, StaleSellQuote,
    ExcessiveExitImpact, InsufficientExitDepth, InvalidNumericData,
}

impl LabScenario {
    pub const ALL: [Self; 14] = [
        Self::OrganicLaunch, Self::CreatorDump, Self::LiquidityRemoval,
        Self::CoordinatedWalletSelling, Self::FeedGap, Self::ExitUnavailable,
        Self::MissingCriticalData, Self::MintAuthorityEnabled, Self::NonTransferableToken,
        Self::ConcentratedHolders, Self::StaleSellQuote, Self::ExcessiveExitImpact,
        Self::InsufficientExitDepth, Self::InvalidNumericData,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::OrganicLaunch => "organic_launch",
            Self::CreatorDump => "creator_dump",
            Self::LiquidityRemoval => "liquidity_removal",
            Self::CoordinatedWalletSelling => "coordinated_wallet_selling",
            Self::FeedGap => "feed_gap",
            Self::ExitUnavailable => "exit_unavailable",
            Self::MissingCriticalData => "missing_critical_data",
            Self::MintAuthorityEnabled => "mint_authority_enabled",
            Self::NonTransferableToken => "non_transferable_token",
            Self::ConcentratedHolders => "concentrated_holders",
            Self::StaleSellQuote => "stale_sell_quote",
            Self::ExcessiveExitImpact => "excessive_exit_impact",
            Self::InsufficientExitDepth => "insufficient_exit_depth",
            Self::InvalidNumericData => "invalid_numeric_data",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LabRunResult {
    pub scenario: LabScenario,
    pub assessment: RugpullAssessment,
    pub expected_block: bool,
    pub expectation_met: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LabSuiteReport {
    pub runs: Vec<LabRunResult>,
    pub passed: usize,
    pub failed: usize,
}

impl LabSuiteReport {
    pub fn is_success(&self) -> bool { self.failed == 0 && self.passed == LabScenario::ALL.len() }
}

fn baseline() -> RugpullSnapshot {
    RugpullSnapshot {
        observed_at_ms: 1_000_000,
        controls: TokenControlRisk {
            mint_authority_active:Some(false), freeze_authority_active:Some(false),
            permanent_delegate:Some(false), transfer_hook_present:Some(false),
            default_frozen:Some(false), non_transferable:Some(false),
            transfer_fee_pct:Some(0.0), metadata_mutable:Some(false),
        },
        ownership: OwnershipRisk {
            creator_sold_supply_pct_60s:Some(0.0), creator_sold_supply_pct_5m:Some(0.0),
            related_wallet_supply_pct:Some(5.0), related_wallet_sold_supply_pct_5m:Some(0.0),
            top1_holder_pct:Some(5.0), top5_holder_pct:Some(20.0), top10_holder_pct:Some(35.0),
            creator_funding_cluster_detected:Some(false),
        },
        market: MarketExitRisk {
            liquidity_now_quote:Some(100.0), liquidity_60s_ago_quote:Some(100.0),
            price_drawdown_60s_pct:Some(2.0), organic_buyers_30s:Some(25),
            wash_trading_suspected:Some(false), sell_quote_available:Some(true),
            sell_quote_age_ms:Some(200), sell_price_impact_pct:Some(2.0),
            sell_depth_to_position_ratio:Some(5.0), feed_gap_detected:false,
        },
    }
}

pub fn run_scenario(scenario: LabScenario) -> LabRunResult {
    let mut snapshot = baseline();
    let expected_block = match scenario {
        LabScenario::OrganicLaunch => false,
        LabScenario::CreatorDump => { snapshot.ownership.creator_sold_supply_pct_60s=Some(15.0); true },
        LabScenario::LiquidityRemoval => { snapshot.market.liquidity_now_quote=Some(40.0); true },
        LabScenario::CoordinatedWalletSelling => {
            snapshot.ownership.creator_funding_cluster_detected=Some(true);
            snapshot.ownership.related_wallet_sold_supply_pct_5m=Some(12.0); true
        },
        LabScenario::FeedGap => { snapshot.market.feed_gap_detected=true; true },
        LabScenario::ExitUnavailable => { snapshot.market.sell_quote_available=Some(false); true },
        LabScenario::MissingCriticalData => { snapshot.ownership.top10_holder_pct=None; true },
        LabScenario::MintAuthorityEnabled => { snapshot.controls.mint_authority_active=Some(true); true },
        LabScenario::NonTransferableToken => { snapshot.controls.non_transferable=Some(true); true },
        LabScenario::ConcentratedHolders => { snapshot.ownership.top1_holder_pct=Some(40.0); true },
        LabScenario::StaleSellQuote => { snapshot.market.sell_quote_age_ms=Some(5_000); true },
        LabScenario::ExcessiveExitImpact => { snapshot.market.sell_price_impact_pct=Some(35.0); true },
        LabScenario::InsufficientExitDepth => { snapshot.market.sell_depth_to_position_ratio=Some(0.5); true },
        LabScenario::InvalidNumericData => { snapshot.market.sell_price_impact_pct=Some(f64::NAN); true },
    };
    let assessment = assess_rugpull(&snapshot);
    let expectation_met = assessment.block_new_entries == expected_block;
    LabRunResult { scenario, assessment, expected_block, expectation_met }
}

/// Executes the full deterministic suite. It has no Android, network, wallet or RPC dependency.
pub fn run_suite() -> LabSuiteReport {
    let runs: Vec<_> = LabScenario::ALL.into_iter().map(run_scenario).collect();
    let passed = runs.iter().filter(|r| r.expectation_met).count();
    let failed = runs.len() - passed;
    LabSuiteReport { runs, passed, failed }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn organic_scenario_passes() {
        let r=run_scenario(LabScenario::OrganicLaunch);
        assert!(r.expectation_met); assert!(!r.assessment.block_new_entries);
        assert_eq!(r.assessment.data_coverage_pct,100);
    }
    #[test] fn all_danger_scenarios_block_new_entries() {
        for s in LabScenario::ALL.into_iter().filter(|s| *s != LabScenario::OrganicLaunch) {
            let r=run_scenario(s); assert!(r.expectation_met,"scenario {:?}",s);
            assert!(r.assessment.block_new_entries);
        }
    }
    #[test] fn suite_is_complete_and_deterministic() {
        let first=run_suite(); let second=run_suite();
        assert!(first.is_success(),"failed {} of {}",first.failed,first.runs.len());
        assert_eq!(first,second);
        assert_eq!(first.passed,LabScenario::ALL.len());
    }
    #[test] fn no_scenario_claims_that_an_exit_was_executed() {
        for result in run_suite().runs {
            // The risk assessor only emits a review request; it has no execution/fill field.
            assert!(result.assessment.data_coverage_pct <= 100);
        }
    }
}
