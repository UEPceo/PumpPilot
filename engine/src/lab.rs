//! Deterministic virtual scenarios for exercising the same rug-pull gate used by screening.
use crate::rugpull::{assess_rugpull, MarketExitRisk, OwnershipRisk, RugpullAssessment, RugpullSnapshot, TokenControlRisk};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LabScenario { OrganicLaunch, CreatorDump, LiquidityRemoval, CoordinatedWalletSelling, FeedGap, ExitUnavailable }

#[derive(Clone, Debug, PartialEq)]
pub struct LabRunResult {
    pub scenario: LabScenario,
    pub assessment: RugpullAssessment,
    pub expected_block: bool,
    pub expectation_met: bool,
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
    };
    let assessment = assess_rugpull(&snapshot);
    let expectation_met = assessment.block_new_entries == expected_block;
    LabRunResult { scenario, assessment, expected_block, expectation_met }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn organic_scenario_passes() {
        let r=run_scenario(LabScenario::OrganicLaunch);
        assert!(r.expectation_met); assert!(!r.assessment.block_new_entries);
    }
    #[test] fn all_danger_scenarios_block_new_entries() {
        for s in [LabScenario::CreatorDump,LabScenario::LiquidityRemoval,
            LabScenario::CoordinatedWalletSelling,LabScenario::FeedGap,LabScenario::ExitUnavailable] {
            let r=run_scenario(s); assert!(r.expectation_met,"scenario {:?}",s);
            assert!(r.assessment.block_new_entries);
        }
    }
}
