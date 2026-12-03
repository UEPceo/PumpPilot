//! Behavioural research features for Pump.fun launches and trader cohorts.
//! Outputs are descriptive research features, not calibrated probabilities or buy orders.
//! All PnL inputs must be realized, net of fees, priority fees and execution costs.

use std::collections::BTreeMap;

#[derive(Clone, Debug, Default)]
pub struct LaunchBehaviour {
    pub age_seconds: u64,
    pub feed_gap_detected: bool,
    pub creator_prior_launches_60m: Option<u32>,
    pub creator_sold_within_60s: Option<bool>,
    pub creator_bundle_supply_pct: Option<f64>,
    pub first_block_external_buyers: Option<u32>,
    pub sniper_wallets_first_3_blocks: Option<u32>,
    pub organic_buyers_30s: Option<u32>,
    pub unique_buyers_5m: Option<u32>,
    pub top10_holder_pct: Option<f64>,
    /// Estimated executable sell depth divided by this strategy's intended position.
    pub sell_depth_to_position_ratio: Option<f64>,
    pub wash_trade_suspected: Option<bool>,
    /// Metadata host is retained for research segmentation only and never affects score.
    pub metadata_host: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaunchFlag {
    FeedGap,
    ObservationTooFresh,
    CreatorFastSell,
    CreatorBundleConcentration,
    HighHolderConcentration,
    WeakOrganicParticipation,
    LowExitDepth,
    WashTradingSuspected,
    RepeatedCreatorLaunches,
    InsufficientCriticalData,
    InvalidFeature,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LaunchBehaviourAssessment {
    /// 0..100 heuristic risk index. It is not a probability.
    pub risk_index: u8,
    /// Fraction of core fields present, in percent.
    pub data_coverage_pct: u8,
    pub flags: Vec<LaunchFlag>,
    /// Means only "eligible for paper/research review", never an order.
    pub eligible_for_paper_review: bool,
}

fn valid_pct(value: f64) -> bool { value.is_finite() && (0.0..=100.0).contains(&value) }

/// Score the observed launch behaviour. Missing core fields reduce coverage and block review.
/// Metadata host is deliberately excluded: it is easy to spoof and regime-dependent.
pub fn assess_launch_behaviour(x: &LaunchBehaviour) -> LaunchBehaviourAssessment {
    let core_present = [
        x.creator_sold_within_60s.is_some(),
        x.creator_bundle_supply_pct.is_some(),
        x.first_block_external_buyers.is_some(),
        x.organic_buyers_30s.is_some(),
        x.unique_buyers_5m.is_some(),
        x.top10_holder_pct.is_some(),
        x.sell_depth_to_position_ratio.is_some(),
        x.wash_trade_suspected.is_some(),
        x.creator_prior_launches_60m.is_some(),
        x.sniper_wallets_first_3_blocks.is_some(),
    ];
    let present = core_present.iter().filter(|v| **v).count();
    let coverage = (present * 100 / core_present.len()) as u8;
    let mut flags = Vec::new();
    let mut risk: i32 = 0;

    if x.feed_gap_detected { flags.push(LaunchFlag::FeedGap); risk += 100; }
    if x.age_seconds < 3 { flags.push(LaunchFlag::ObservationTooFresh); risk += 10; }

    match x.creator_sold_within_60s {
        Some(true) => { flags.push(LaunchFlag::CreatorFastSell); risk += 30; },
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.creator_bundle_supply_pct {
        Some(v) if valid_pct(v) => {
            if v >= 20.0 { flags.push(LaunchFlag::CreatorBundleConcentration); risk += 25; }
            else if v >= 10.0 { risk += 12; }
        }
        Some(_) => { flags.push(LaunchFlag::InvalidFeature); risk += 100; }
        None => flags.push(LaunchFlag::InsufficientCriticalData),
    }
    match x.first_block_external_buyers {
        Some(0) => risk += 8,
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.organic_buyers_30s {
        Some(0) => { flags.push(LaunchFlag::WeakOrganicParticipation); risk += 18; },
        Some(1..=3) => { flags.push(LaunchFlag::WeakOrganicParticipation); risk += 8; },
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.unique_buyers_5m {
        Some(0) => { flags.push(LaunchFlag::WeakOrganicParticipation); risk += 18; },
        Some(1..=9) => { flags.push(LaunchFlag::WeakOrganicParticipation); risk += 10; },
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.top10_holder_pct {
        Some(v) if valid_pct(v) => {
            if v > 60.0 { flags.push(LaunchFlag::HighHolderConcentration); risk += 30; }
            else if v > 45.0 { flags.push(LaunchFlag::HighHolderConcentration); risk += 18; }
        }
        Some(_) => { flags.push(LaunchFlag::InvalidFeature); risk += 100; }
        None => flags.push(LaunchFlag::InsufficientCriticalData),
    }
    match x.sell_depth_to_position_ratio {
        Some(v) if v.is_finite() && v >= 0.0 => {
            if v < 1.0 { flags.push(LaunchFlag::LowExitDepth); risk += 35; }
            else if v < 2.0 { flags.push(LaunchFlag::LowExitDepth); risk += 15; }
        }
        Some(_) => { flags.push(LaunchFlag::InvalidFeature); risk += 100; }
        None => flags.push(LaunchFlag::InsufficientCriticalData),
    }
    match x.wash_trade_suspected {
        Some(true) => { flags.push(LaunchFlag::WashTradingSuspected); risk += 35; },
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.creator_prior_launches_60m {
        Some(n) if n >= 4 => { flags.push(LaunchFlag::RepeatedCreatorLaunches); risk += 10; },
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }
    match x.sniper_wallets_first_3_blocks {
        Some(n) if n >= 4 => risk += 8,
        None => flags.push(LaunchFlag::InsufficientCriticalData),
        _ => {}
    }

    let critical_complete = present == core_present.len();
    let invalid = flags.contains(&LaunchFlag::InvalidFeature);
    let blocked = x.feed_gap_detected || invalid
        || flags.contains(&LaunchFlag::ObservationTooFresh)
        || flags.contains(&LaunchFlag::CreatorFastSell)
        || flags.contains(&LaunchFlag::CreatorBundleConcentration)
        || flags.contains(&LaunchFlag::HighHolderConcentration)
        || flags.contains(&LaunchFlag::LowExitDepth)
        || flags.contains(&LaunchFlag::WashTradingSuspected);
    LaunchBehaviourAssessment {
        risk_index: risk.clamp(0, 100) as u8,
        data_coverage_pct: coverage,
        flags,
        eligible_for_paper_review: critical_complete && !blocked && risk < 45,
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ClosedTradePnl {
    pub closed_at_ms: u64,
    /// Realized PnL in SOL after all trading and execution costs.
    pub net_pnl_sol: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraderCohort {
    ConsistentlyProfitable,
    Losing,
    Unproven,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TraderProfile {
    pub closed_trades: usize,
    pub profitable_trades: usize,
    pub losing_trades: usize,
    pub win_rate_pct: f64,
    pub net_pnl_sol: f64,
    pub expectancy_sol: f64,
    /// None means there were no realized losing trades.
    pub profit_factor: Option<f64>,
    pub max_drawdown_pct: f64,
    pub active_30d_periods: usize,
    pub positive_30d_periods: usize,
    pub cohort: TraderCohort,
}

/// Combined gate used by strategy orchestration. A pass means paper-review eligibility only.
#[derive(Clone, Debug)]
pub struct CombinedAssessment {
    pub market: crate::Assessment,
    pub behaviour: LaunchBehaviourAssessment,
    pub eligible_for_paper_review: bool,
}

pub fn assess_with_behaviour(
    snapshot: &crate::TokenSnapshot,
    behaviour: &LaunchBehaviour,
) -> CombinedAssessment {
    let market = crate::assess(snapshot);
    let behaviour = assess_launch_behaviour(behaviour);
    let eligible_for_paper_review = market.accepted && behaviour.eligible_for_paper_review;
    CombinedAssessment { market, behaviour, eligible_for_paper_review }
}

/// Build a cohort only from fully closed positions. This prevents open-position
/// mark-to-market and win-rate-only leaderboards from masquerading as realized skill.
pub fn profile_trader(trades: &[ClosedTradePnl]) -> Option<TraderProfile> {
    if trades.is_empty() || trades.iter().any(|t| !t.net_pnl_sol.is_finite()) { return None; }
    let mut ordered = trades.to_vec();
    ordered.sort_by_key(|t| t.closed_at_ms);

    let mut net = 0.0;
    let mut gross_profit = 0.0;
    let mut gross_loss = 0.0;
    let mut wins = 0usize;
    let mut losses = 0usize;
    let mut peak = 0.0_f64;
    let mut max_dd = 0.0_f64;
    let mut periods: BTreeMap<u64, f64> = BTreeMap::new();

    for t in &ordered {
        net += t.net_pnl_sol;
        if t.net_pnl_sol > 0.0 { wins += 1; gross_profit += t.net_pnl_sol; }
        else if t.net_pnl_sol < 0.0 { losses += 1; gross_loss += -t.net_pnl_sol; }
        let period = t.closed_at_ms / (30 * 24 * 60 * 60 * 1000);
        *periods.entry(period).or_insert(0.0) += t.net_pnl_sol;
        peak = peak.max(net);
        if peak > 0.0 { max_dd = max_dd.max((peak - net) / peak); }
    }

    let pf = if gross_loss > 0.0 { Some(gross_profit / gross_loss) } else { None };
    let positive_periods = periods.values().filter(|v| **v > 0.0).count();
    let n = ordered.len();
    let win_rate = wins as f64 / n as f64 * 100.0;
    let expectancy = net / n as f64;
    let enough_history = n >= 30 && periods.len() >= 2;
    let cohort = if enough_history && net > 0.0
        && pf.map(|v| v >= 1.15).unwrap_or(gross_profit > 0.0)
        && positive_periods * 2 >= periods.len() {
        TraderCohort::ConsistentlyProfitable
    } else if enough_history && (net < 0.0 || pf.map(|v| v < 1.0).unwrap_or(false)) {
        TraderCohort::Losing
    } else {
        TraderCohort::Unproven
    };

    Some(TraderProfile {
        closed_trades: n,
        profitable_trades: wins,
        losing_trades: losses,
        win_rate_pct: win_rate,
        net_pnl_sol: net,
        expectancy_sol: expectancy,
        profit_factor: pf,
        max_drawdown_pct: max_dd * 100.0,
        active_30d_periods: periods.len(),
        positive_30d_periods: positive_periods,
        cohort,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete_launch() -> LaunchBehaviour {
        LaunchBehaviour {
            age_seconds: 90, feed_gap_detected: false,
            creator_prior_launches_60m: Some(0), creator_sold_within_60s: Some(false),
            creator_bundle_supply_pct: Some(2.0), first_block_external_buyers: Some(2),
            sniper_wallets_first_3_blocks: Some(0), organic_buyers_30s: Some(12),
            unique_buyers_5m: Some(45), top10_holder_pct: Some(22.0),
            sell_depth_to_position_ratio: Some(3.0), wash_trade_suspected: Some(false),
            metadata_host: Some("ipfs.io".into()),
        }
    }

    #[test] fn complete_launch_can_enter_paper_review_not_auto_buy() {
        let a = assess_launch_behaviour(&complete_launch());
        assert!(a.eligible_for_paper_review);
        assert_eq!(a.data_coverage_pct, 100);
    }
    #[test] fn combined_gate_requires_market_and_behaviour_pass() {
        let snapshot = crate::TokenSnapshot {
            age_seconds: 90, liquidity_sol: Some(50.0), market_cap_sol: Some(500.0),
            mint_authority_active: Some(false), freeze_authority_active: Some(false),
            top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
            buy_sell_ratio: Some(1.0), volume_5m_sol: Some(10.0),
            volume_1h_sol: Some(100.0), source_lag_ms: 100,
        };
        let pass = assess_with_behaviour(&snapshot, &complete_launch());
        assert!(pass.eligible_for_paper_review);
        let mut bad = complete_launch(); bad.creator_sold_within_60s = Some(true);
        assert!(!assess_with_behaviour(&snapshot, &bad).eligible_for_paper_review);
        let mut stale = snapshot.clone(); stale.source_lag_ms = 75_001;
        assert!(!assess_with_behaviour(&stale, &complete_launch()).eligible_for_paper_review);
    }
    #[test] fn feed_gap_is_hard_block() {
        let mut x = complete_launch(); x.feed_gap_detected = true;
        assert!(!assess_launch_behaviour(&x).eligible_for_paper_review);
    }
    #[test] fn first_seconds_are_not_actionable() {
        let mut x = complete_launch(); x.age_seconds = 2;
        assert!(!assess_launch_behaviour(&x).eligible_for_paper_review);
    }
    #[test] fn large_creator_bundle_is_blocked() {
        let mut x = complete_launch(); x.creator_bundle_supply_pct = Some(25.0);
        assert!(!assess_launch_behaviour(&x).eligible_for_paper_review);
    }
    #[test] fn creator_fast_sell_is_hard_block() {
        let mut x = complete_launch(); x.creator_sold_within_60s = Some(true);
        assert!(!assess_launch_behaviour(&x).eligible_for_paper_review);
    }
    #[test] fn unknown_core_data_blocks_review() {
        let mut x = complete_launch(); x.top10_holder_pct = None;
        let a = assess_launch_behaviour(&x);
        assert!(!a.eligible_for_paper_review);
        assert_eq!(a.data_coverage_pct, 90);
    }
    #[test] fn metadata_host_does_not_change_score() {
        let mut a = complete_launch(); let mut b = a.clone();
        a.metadata_host = Some("ipfs.io".into()); b.metadata_host = Some("arweave.net".into());
        assert_eq!(assess_launch_behaviour(&a).risk_index, assess_launch_behaviour(&b).risk_index);
    }
    #[test] fn invalid_nan_feature_is_blocked() {
        let mut x = complete_launch(); x.top10_holder_pct = Some(f64::NAN);
        assert!(!assess_launch_behaviour(&x).eligible_for_paper_review);
    }
    #[test] fn classifies_consistent_positive_net_trader() {
        let mut t = Vec::new();
        for i in 0..20 { t.push(ClosedTradePnl{closed_at_ms:1_000_000_000+i*60_000,net_pnl_sol:0.02}); }
        for i in 0..20 { t.push(ClosedTradePnl{closed_at_ms:3_000_000_000+i*60_000,net_pnl_sol:-0.005}); }
        let p = profile_trader(&t).unwrap();
        assert_eq!(p.cohort, TraderCohort::ConsistentlyProfitable);
        assert!(p.net_pnl_sol > 0.0);
    }
    #[test] fn classifies_net_losing_trader() {
        let mut t = Vec::new();
        for i in 0..20 { t.push(ClosedTradePnl{closed_at_ms:1_000_000_000+i*60_000,net_pnl_sol:-0.01}); }
        for i in 0..20 { t.push(ClosedTradePnl{closed_at_ms:3_000_000_000+i*60_000,net_pnl_sol:-0.01}); }
        assert_eq!(profile_trader(&t).unwrap().cohort, TraderCohort::Losing);
    }
    #[test] fn small_sample_is_unproven_even_if_profitable() {
        let t = vec![ClosedTradePnl{closed_at_ms:1,net_pnl_sol:10.0}; 5];
        assert_eq!(profile_trader(&t).unwrap().cohort, TraderCohort::Unproven);
    }
    #[test] fn rejects_non_finite_pnl() {
        let t = [ClosedTradePnl{closed_at_ms:1,net_pnl_sol:f64::NAN}];
        assert!(profile_trader(&t).is_none());
    }
    #[test] fn counts_only_realized_pnl_and_reports_drawdown() {
        let t = [
            ClosedTradePnl{closed_at_ms:1,net_pnl_sol:1.0},
            ClosedTradePnl{closed_at_ms:2,net_pnl_sol:-0.5},
            ClosedTradePnl{closed_at_ms:3,net_pnl_sol:0.5},
        ];
        let p = profile_trader(&t).unwrap();
        assert!((p.max_drawdown_pct-50.0).abs()<1e-9);
        assert!((p.net_pnl_sol-1.0).abs()<1e-9);
    }
}
