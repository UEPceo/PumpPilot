//! Headless tests for the research-driven strategy decision pipeline.
use crate::behavior::{LaunchBehaviour, TraderCohort};
use crate::market::Candle;
use crate::strategy::{evaluate_entry, AccountRisk, EntryAction, ExecutionReadiness, StrategyDecision, StrategyInput};
use crate::TokenSnapshot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StrategyScenario {
    EvidenceCompletePaperEntry,
    UnprovenStrategyResearchEntry,
    SingleProvider,
    ProviderDisagreement,
    PartialProviderCoverage,
    CreatorDump,
    WashTrading,
    OrganicDemandCollapse,
    StaleExitQuote,
    ExcessiveExitImpact,
    GrossEdgeBelowAllInCosts,
    MissingCostEvidence,
    LosingStrategy,
    ExcessiveRisk,
    MissingCriticalData,
    FeedGap,
}

impl StrategyScenario {
    pub const ALL: [Self;16] = [
        Self::EvidenceCompletePaperEntry,Self::UnprovenStrategyResearchEntry,Self::SingleProvider,Self::ProviderDisagreement,
        Self::PartialProviderCoverage,Self::CreatorDump,Self::WashTrading,Self::OrganicDemandCollapse,Self::StaleExitQuote,
        Self::ExcessiveExitImpact,Self::GrossEdgeBelowAllInCosts,Self::MissingCostEvidence,Self::LosingStrategy,Self::ExcessiveRisk,
        Self::MissingCriticalData,Self::FeedGap,
    ];
    pub fn name(self)->&'static str {
        match self {
            Self::EvidenceCompletePaperEntry=>"research_complete_evidence_paper_entry",
            Self::UnprovenStrategyResearchEntry=>"research_unproven_strategy_sample_only",
            Self::SingleProvider=>"research_single_provider_watch",
            Self::ProviderDisagreement=>"research_provider_disagreement_watch",
            Self::PartialProviderCoverage=>"research_partial_provider_coverage_watch",
            Self::CreatorDump=>"research_creator_dump_reject",
            Self::WashTrading=>"research_wash_trading_reject",
            Self::OrganicDemandCollapse=>"research_organic_demand_watch",
            Self::StaleExitQuote=>"research_stale_exit_quote_watch",
            Self::ExcessiveExitImpact=>"research_exit_impact_watch",
            Self::GrossEdgeBelowAllInCosts=>"research_expected_edge_below_all_in_costs_watch",
            Self::MissingCostEvidence=>"research_missing_cost_or_edge_evidence_watch",
            Self::LosingStrategy=>"research_losing_strategy_reject",
            Self::ExcessiveRisk=>"research_excessive_risk_reject",
            Self::MissingCriticalData=>"research_missing_data_reject",
            Self::FeedGap=>"research_feed_gap_reject",
        }
    }
}

#[derive(Clone,Debug,PartialEq)]
pub struct StrategyLabResult {
    pub scenario:StrategyScenario,
    pub decision:StrategyDecision,
    pub expectation_met:bool,
}
#[derive(Clone,Debug,PartialEq)]
pub struct StrategyLabReport { pub runs:Vec<StrategyLabResult>,pub passed:usize,pub failed:usize }
impl StrategyLabReport { pub fn is_success(&self)->bool { self.failed==0 } }

fn safe_rugpull()->crate::rugpull::RugpullSnapshot {
    use crate::rugpull::{MarketExitRisk,OwnershipRisk,RugpullSnapshot,TokenControlRisk};
    RugpullSnapshot {
        observed_at_ms:10_000,
        controls:TokenControlRisk{mint_authority_active:Some(false),freeze_authority_active:Some(false),
            permanent_delegate:Some(false),transfer_hook_present:Some(false),default_frozen:Some(false),
            non_transferable:Some(false),transfer_fee_pct:Some(0.0),metadata_mutable:Some(false)},
        ownership:OwnershipRisk{creator_sold_supply_pct_60s:Some(0.0),creator_sold_supply_pct_5m:Some(0.0),
            related_wallet_supply_pct:Some(5.0),related_wallet_sold_supply_pct_5m:Some(0.0),
            top1_holder_pct:Some(5.0),top5_holder_pct:Some(20.0),top10_holder_pct:Some(35.0),
            creator_funding_cluster_detected:Some(false)},
        market:MarketExitRisk{liquidity_now_quote:Some(100.0),liquidity_60s_ago_quote:Some(100.0),
            price_drawdown_60s_pct:Some(2.0),organic_buyers_30s:Some(20),wash_trading_suspected:Some(false),
            sell_quote_available:Some(true),sell_quote_age_ms:Some(200),sell_price_impact_pct:Some(2.0),
            sell_depth_to_position_ratio:Some(5.0),feed_gap_detected:false},
    }
}
fn fixture()->StrategyInput {
    StrategyInput {
        onchain_graph:crate::strategy::OnchainGraphEvidence{edge_count:4,connected_wallets:3,event_count:12,evidence_count:12,provider_confirmed_evidence_count:12,provider_agreement_coverage_pct:Some(100.0),relation_types:3,latest_event_age_ms:Some(250)},
        snapshot:TokenSnapshot{age_seconds:90,liquidity_sol:Some(50.0),market_cap_sol:Some(500.0),
            mint_authority_active:Some(false),freeze_authority_active:Some(false),top10_holder_pct:Some(20.0),
            creator_rug_rate:Some(0.0),buy_sell_ratio:Some(1.5),volume_5m_sol:Some(20.0),
            volume_1h_sol:Some(100.0),source_lag_ms:100},
        behaviour:LaunchBehaviour{age_seconds:90,feed_gap_detected:false,creator_prior_launches_60m:Some(0),
            creator_sold_within_60s:Some(false),creator_bundle_supply_pct:Some(2.0),
            first_block_external_buyers:Some(3),sniper_wallets_first_3_blocks:Some(1),
            organic_buyers_30s:Some(15),unique_buyers_5m:Some(40),top10_holder_pct:Some(20.0),
            sell_depth_to_position_ratio:Some(3.0),wash_trade_suspected:Some(false),metadata_host:None},
        rugpull:safe_rugpull(),
        candles:vec![
            Candle{open:10.0,high:10.2,low:9.9,close:10.1,volume:10.0},
            Candle{open:10.1,high:10.3,low:10.0,close:10.2,volume:10.0},
            Candle{open:10.2,high:10.4,low:10.1,close:10.3,volume:10.0},
            Candle{open:10.3,high:10.5,low:10.2,close:10.4,volume:10.0},
            Candle{open:10.4,high:10.6,low:10.3,close:10.5,volume:10.0},
            Candle{open:10.5,high:11.2,low:10.4,close:11.0,volume:20.0},
        ],
        execution:ExecutionReadiness{provider_count:2,matching_provider_count:2,mismatched_provider_count:0,
            provider_agreement_coverage_pct:Some(100.0),slot_gap_detected:false,sell_quote_fresh:true,sell_quote_age_ms:Some(500),
            sell_depth_to_position_ratio:Some(3.0),round_trip_cost_fraction:Some(0.02),expected_gross_edge_fraction:Some(0.05),minimum_net_edge_fraction:Some(0.005),
            estimated_entry_impact_pct:Some(1.0),estimated_exit_impact_pct:Some(2.0),assessment_state:crate::strategy::ExecutionAssessmentState::Executable,assessment_unknown_components:Vec::new()},
        account:AccountRisk{equity_sol:10.0,risk_fraction:0.005,stop_distance_fraction:0.15,
            max_position_sol:0.25,current_exposure_sol:0.0,max_exposure_sol:1.0,daily_loss_fraction:0.0},
        strategy_cohort:Some(TraderCohort::ConsistentlyProfitable),curve_mirror_observation:None,calibration_mode_allowed:false,
    }
}

pub fn run_scenario(s:StrategyScenario)->StrategyLabResult {
    let mut x=fixture();
    let expected=match s {
        StrategyScenario::EvidenceCompletePaperEntry=>EntryAction::EnterPaper,
        StrategyScenario::UnprovenStrategyResearchEntry=>{x.strategy_cohort=Some(TraderCohort::Unproven);EntryAction::EnterPaperResearch},
        StrategyScenario::SingleProvider=>{x.execution.provider_count=1;EntryAction::Watch},
        StrategyScenario::ProviderDisagreement=>{x.execution.mismatched_provider_count=1;EntryAction::Watch},
        StrategyScenario::PartialProviderCoverage=>{x.execution.provider_agreement_coverage_pct=Some(80.0);EntryAction::Watch},
        StrategyScenario::CreatorDump=>{x.behaviour.creator_sold_within_60s=Some(true);EntryAction::Reject},
        StrategyScenario::WashTrading=>{x.behaviour.wash_trade_suspected=Some(true);EntryAction::Reject},
        StrategyScenario::OrganicDemandCollapse=>{x.behaviour.organic_buyers_30s=Some(1);EntryAction::Watch},
        StrategyScenario::StaleExitQuote=>{x.execution.sell_quote_fresh=false;EntryAction::Watch},
        StrategyScenario::ExcessiveExitImpact=>{x.execution.estimated_exit_impact_pct=Some(12.0);EntryAction::Watch},
        StrategyScenario::GrossEdgeBelowAllInCosts=>{x.execution.expected_gross_edge_fraction=Some(0.02);EntryAction::Watch},
        StrategyScenario::MissingCostEvidence=>{x.execution.round_trip_cost_fraction=None;EntryAction::Reject},
        StrategyScenario::LosingStrategy=>{x.strategy_cohort=Some(TraderCohort::Losing);EntryAction::Reject},
        StrategyScenario::ExcessiveRisk=>{x.account.risk_fraction=0.02;EntryAction::Reject},
        StrategyScenario::MissingCriticalData=>{x.behaviour.creator_bundle_supply_pct=None;EntryAction::Reject},
        StrategyScenario::FeedGap=>{x.execution.slot_gap_detected=true;EntryAction::Reject},
    };
    let decision=evaluate_entry(&x);
    let expectation_met=decision.action==expected
        && (matches!(decision.action,EntryAction::EnterPaper|EntryAction::EnterPaperResearch)
            || decision.estimated_position_sol==0.0);
    StrategyLabResult{scenario:s,decision,expectation_met}
}
pub fn run_suite()->StrategyLabReport {
    let runs=StrategyScenario::ALL.into_iter().map(run_scenario).collect::<Vec<_>>();
    let passed=runs.iter().filter(|x|x.expectation_met).count();
    let failed=runs.len()-passed;
    StrategyLabReport{runs,passed,failed}
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn strategy_lab_is_deterministic_and_fail_closed() {
        let a=run_suite();let b=run_suite();
        assert!(a.is_success(),"{} strategy scenarios failed",a.failed);
        assert_eq!(a,b);
        assert_eq!(a.passed,16);
        assert!(a.runs.iter().filter(|x|!matches!(x.decision.action,EntryAction::EnterPaper|EntryAction::EnterPaperResearch))
            .all(|x|x.decision.estimated_position_sol==0.0));
    }
}
