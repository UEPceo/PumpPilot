//! Wires closed-trade net-edge learning into paper entry and adaptive position control.
//! This is an in-process paper runtime adapter; the learner state is durable
//! through the versioned snapshot (`snapshot_json` / `restore_learner_history_with_snapshot`).
use crate::adaptive::{AdaptiveController, AdaptiveDecision, MarketRegime, PositionAction, RegimeObservation};
use crate::edge_optimizer::{
    capped_net_edge_lcb, ClosedTradeOutcome, EdgeAction, EdgeAssessment, NetEdgeLearner, SetupKey,
};
use crate::paper_execution::PaperBook;
use crate::paper_ledger_client::PaperLedgerClient;
use crate::paper_snapshot::{field, integer_field, object, parse_json_value_large, Value};
use crate::strategy::{evaluate_entry, EntryAction, EntryGateDiagnostic, GateState, StrategyDecision, StrategyInput};
use crate::indicator_intelligence::{analyze as analyze_indicators, AdaptiveIndicatorLearner, IndicatorAssessment, IndicatorTrainingSample};
use crate::ftrl_proximal::{FtrlConfig, FtrlFeature, FtrlOutcome, FtrlProximal, hash_feature};
use crate::discounted_bandit::{DiscountedThompson, ReconciledOutcome as BanditOutcome};
use crate::change_detector::{BucketDriftMonitor, DriftConfig};
use crate::portfolio_allocator::{
    allocate_portfolio, paper_allocation_fraction, strategy_policy, AllocationContext,
    PortfolioState, StrategyInput as PortfolioStrategyInput, MIN_CASH_RESERVE,
};
use std::collections::{HashMap, HashSet};

fn edge_diagnostic_state(action: EdgeAction) -> GateState {
    match action {
        EdgeAction::AllowValidated => GateState::Pass,
        EdgeAction::ReduceResearchOnly => GateState::Unknown,
        EdgeAction::Block => GateState::Fail,
    }
}

fn indicator_diagnostic_state(assessment: &IndicatorAssessment) -> GateState {
    if assessment.allow_validated {
        GateState::Pass
    } else if assessment.research_only {
        GateState::Unknown
    } else {
        GateState::Fail
    }
}

/// Outcome of a learner-history restore: how many closed outcomes the
/// runtime now represents, whether they came from the durable snapshot,
/// and how many outcomes the keyset catch-up refresh added after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LearnerRestoreOutcome {
    pub restored_count: usize,
    pub used_snapshot: bool,
    pub refreshed_after_snapshot: usize,
}

/// Timestamp diagnostics for the training data currently held by one learner.
/// This describes the newest reconciled close represented in memory, not the
/// time the snapshot was saved or the time the learner was restored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LearnerTrainingClock {
    pub learner: &'static str,
    pub status: &'static str,
    pub sample_count: usize,
    pub last_closed_at_ms: Option<u64>,
    pub age_ms: Option<u64>,
}

fn learner_training_clock(
    learner: &'static str, sample_count: usize, last_closed_at_ms: u64, now_ms: u64,
) -> LearnerTrainingClock {
    let (status, last_closed_at_ms, age_ms) = if sample_count == 0 {
        ("empty", None, None)
    } else if last_closed_at_ms == 0 {
        ("timestamp_unavailable", None, None)
    } else if last_closed_at_ms > now_ms {
        ("future_timestamp", Some(last_closed_at_ms), None)
    } else {
        ("observed", Some(last_closed_at_ms), Some(now_ms - last_closed_at_ms))
    };
    LearnerTrainingClock { learner, status, sample_count, last_closed_at_ms, age_ms }
}



/// Build the paper-only portfolio allocation from reconciled out-of-sample evidence.
/// Callers must supply one input per family with a causal signal generator and a
/// complete closed-trade evidence series. Families without a generator or evidence
/// are deliberately absent and therefore receive a zero weight.
pub fn allocate_paper_portfolio(
    inputs: &[PortfolioStrategyInput],
    context: &AllocationContext,
) -> PortfolioState {
    allocate_portfolio(inputs, context)
}

/// Apply the allocator's equity fraction at the PAPER strategy boundary.
/// A missing family, failed gate, frozen portfolio, invalid equity, or invalid
/// requested size blocks the candidate; this helper has no LIVE execution path.
pub fn apply_paper_portfolio_allocation(
    mut decision: StrategyDecision,
    portfolio: &PortfolioState,
    family_key: &str,
    paper_equity_sol: f64,
) -> StrategyDecision {
    if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
        return decision;
    }

    let report = portfolio.allocations.iter().find(|item| item.key == family_key);
    let policy = strategy_policy(family_key);
    let weight = paper_allocation_fraction(portfolio, family_key);
    let report_authorized = report.map(|item| {
        item.gates_passed
            && matches!(&item.decision,
                crate::portfolio_allocator::AllocationDecision::Allow { fraction }
                if fraction.is_finite() && *fraction > 0.0
                    && (*fraction - item.weight).abs() <= 1e-12)
    }).unwrap_or(false);
    let book_valid = portfolio.cash_reserve_fraction.is_finite()
        && portfolio.cash_reserve_fraction >= MIN_CASH_RESERVE
        && portfolio.total_allocated.is_finite()
        && portfolio.total_allocated >= 0.0
        && portfolio.total_allocated <= 1.0 - MIN_CASH_RESERVE + 1e-12
        && (portfolio.cash_reserve_fraction + portfolio.total_allocated - 1.0).abs() <= 1e-9
        && portfolio.freeze_reasons.is_empty();
    let policy_valid = policy.map(|item| weight <= item.max_weight + 1e-12).unwrap_or(false);

    if portfolio.frozen || !book_valid || !report_authorized || !policy_valid
        || !paper_equity_sol.is_finite() || paper_equity_sol <= 0.0
        || !weight.is_finite() || weight <= 0.0
        || !decision.estimated_position_sol.is_finite() || decision.estimated_position_sol <= 0.0
    {
        decision.action = EntryAction::Reject;
        decision.estimated_position_sol = 0.0;
        decision.research_mode = false;
        decision.reasons.push("paper_portfolio_allocation_missing_or_blocked");
        return decision;
    }

    let family_cap_sol = paper_equity_sol * weight;
    if !family_cap_sol.is_finite() || family_cap_sol <= 0.0 {
        decision.action = EntryAction::Reject;
        decision.estimated_position_sol = 0.0;
        decision.research_mode = false;
        decision.reasons.push("paper_portfolio_allocation_invalid_cap");
        return decision;
    }

    decision.estimated_position_sol = decision.estimated_position_sol.min(family_cap_sol);
    if !decision.estimated_position_sol.is_finite() || decision.estimated_position_sol <= 0.0 {
        decision.action = EntryAction::Reject;
        decision.estimated_position_sol = 0.0;
        decision.research_mode = false;
        decision.reasons.push("paper_portfolio_allocation_zero_size");
    } else {
        decision.reasons.push("paper_portfolio_allocation_applied");
    }
    decision
}

pub fn apply_edge_gate(mut decision: StrategyDecision, edge: &EdgeAssessment) -> StrategyDecision {
    if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
        return decision;
    }
    match edge.action {
        EdgeAction::Block => {
            decision.action = EntryAction::Reject;
            decision.estimated_position_sol = 0.0;
            decision.research_mode = false;
            decision.reasons.push(edge.reason);
        }
        EdgeAction::ReduceResearchOnly => {
            decision.action = EntryAction::EnterPaperResearch;
            decision.research_mode = true;
            decision.estimated_position_sol *= edge.risk_multiplier;
            decision.reasons.push(edge.reason);
            if !decision.estimated_position_sol.is_finite() || decision.estimated_position_sol <= 0.0 {
                decision.action = EntryAction::Reject;
                decision.estimated_position_sol = 0.0;
                decision.research_mode = false;
                decision.reasons.push("edge_risk_adjustment_invalid");
            }
        }
        EdgeAction::AllowValidated => {
            // Never promote a decision that the underlying strategy only authorized for research.
            if decision.action == EntryAction::EnterPaperResearch {
                decision.research_mode = true;
            }
        }
    }
    decision
}

#[derive(Clone, Copy, Debug)]
pub struct OnchainFlowEvidence {
    pub age_ms: u64,
    /// Valid dual-provider quote-attributed flow events as a percentage of
    /// the coverage denominator. The denominator excludes only dual-provider
    /// native-SOL legacy curve sells whose quote is unattributable by
    /// construction (counted/exposed separately by the collector, never as
    /// valid flow); ambiguous, unattributed-missing-quote and single-source
    /// events stay in the denominator, so anything below exactly 100.0
    /// blocks. `None` means a zero denominator (no attributable events),
    /// never a fabricated 100.
    pub provider_coverage_pct: Option<f64>,
    /// Valid dual-provider quote-attributed events only. By-construction
    /// excluded sells do not increment this count, so a window containing
    /// only excluded sells has `event_count_5m == 0` and still blocks.
    pub event_count_5m: u32,
    pub unique_buyers_30s: u32,
    pub unique_sellers_30s: u32,
    /// Net quote flow divided by gross quote flow, within one quote mint/decimals pair.
    pub net_flow_ratio_pct: Option<f64>,
    pub top_wallet_share_pct: Option<f64>,
    pub buyer_change_pct: Option<f64>,
    pub creator_sold_60s: Option<bool>,
    pub price_change_pct: Option<f64>,
}

/// Tri-state audit of the independent on-chain flow gate. This is diagnostic only;
/// the actual authorization decision remains in apply_onchain_flow_gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnchainFlowGateDiagnostic {
    pub state: GateState,
    pub reasons: Vec<&'static str>,
}

pub fn diagnose_onchain_flow_gate(evidence: &OnchainFlowEvidence) -> OnchainFlowGateDiagnostic {
    let mut failures = Vec::new();
    let mut missing = Vec::new();

    if evidence.age_ms > 120_000 { failures.push("onchain_flow_stale_over_120s"); }
    if evidence.event_count_5m == 0 { missing.push("onchain_flow_no_observed_events"); }

    match evidence.provider_coverage_pct {
        Some(v) if !v.is_finite() || !(0.0..=100.0).contains(&v) || v != 100.0 =>
            failures.push("onchain_flow_provider_coverage_not_100pct"),
        None => missing.push("onchain_flow_provider_coverage_missing"),
        _ => {}
    }
    match evidence.net_flow_ratio_pct {
        Some(v) if !v.is_finite() || !(-100.0..=100.0).contains(&v) =>
            failures.push("onchain_flow_net_ratio_invalid"),
        None => missing.push("onchain_flow_net_ratio_missing"),
        _ => {}
    }
    match evidence.top_wallet_share_pct {
        Some(v) if !v.is_finite() || !(0.0..=100.0).contains(&v) =>
            failures.push("onchain_flow_top_wallet_share_invalid"),
        None => missing.push("onchain_flow_top_wallet_share_missing"),
        _ => {}
    }
    if evidence.buyer_change_pct
        .map(|v| !v.is_finite() || !(-100.0..=1000.0).contains(&v))
        .unwrap_or(false) {
        failures.push("onchain_flow_buyer_change_invalid");
    }
    if evidence.price_change_pct
        .map(|v| !v.is_finite() || !(-100.0..=1000.0).contains(&v))
        .unwrap_or(false) {
        failures.push("onchain_flow_price_change_invalid");
    }
    if evidence.creator_sold_60s == Some(true) {
        failures.push("onchain_creator_sale_observed");
    }
    if evidence.net_flow_ratio_pct.map(|v| v <= -30.0).unwrap_or(false)
        && evidence.unique_sellers_30s > evidence.unique_buyers_30s {
        failures.push("onchain_flow_negative_distribution");
    }
    if evidence.buyer_change_pct.map(|v| v <= -50.0).unwrap_or(false)
        && evidence.price_change_pct.map(|v| v < 0.0).unwrap_or(false) {
        failures.push("onchain_flow_buyers_and_price_declining");
    }

    let concentrated = evidence.net_flow_ratio_pct.map(|v| v >= 20.0).unwrap_or(false)
        && evidence.top_wallet_share_pct.map(|v| v >= 75.0).unwrap_or(false)
        && evidence.unique_buyers_30s <= evidence.unique_sellers_30s;
    let has_failures = !failures.is_empty();
    let has_missing = !missing.is_empty();
    let mut reasons = failures;
    if concentrated { reasons.push("onchain_flow_concentrated_demand_research_only"); }
    reasons.extend(missing.iter().copied());

    let state = if has_failures { GateState::Fail }
        else if has_missing { GateState::Unknown }
        else { GateState::Pass };
    OnchainFlowGateDiagnostic { state, reasons }
}

pub fn apply_onchain_flow_gate(
    mut decision: StrategyDecision,
    evidence: &OnchainFlowEvidence,
) -> StrategyDecision {
    if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
        return decision;
    }
    let valid = evidence.age_ms <= 120_000
        && evidence.event_count_5m > 0
        && evidence.provider_coverage_pct == Some(100.0)
        && evidence.net_flow_ratio_pct.map(|v| v.is_finite() && (-100.0..=100.0).contains(&v)).unwrap_or(false)
        && evidence.top_wallet_share_pct.map(|v| v.is_finite() && (0.0..=100.0).contains(&v)).unwrap_or(false)
        && evidence.buyer_change_pct.map(|v| v.is_finite() && (-100.0..=1000.0).contains(&v)).unwrap_or(true)
        && evidence.price_change_pct.map(|v| v.is_finite() && (-100.0..=1000.0).contains(&v)).unwrap_or(true);
    if !valid {
        decision.action = EntryAction::Watch;
        decision.estimated_position_sol = 0.0;
        decision.research_mode = false;
        decision.reasons.push("onchain_flow_evidence_stale_or_unconfirmed");
        return decision;
    }
    let negative_distribution = evidence.creator_sold_60s == Some(true)
        || (evidence.net_flow_ratio_pct.unwrap_or(0.0) <= -30.0
            && evidence.unique_sellers_30s > evidence.unique_buyers_30s)
        || (evidence.buyer_change_pct.map(|v| v <= -50.0).unwrap_or(false)
            && evidence.price_change_pct.map(|v| v < 0.0).unwrap_or(false));
    if negative_distribution {
        decision.action = EntryAction::Reject;
        decision.estimated_position_sol = 0.0;
        decision.research_mode = false;
        decision.reasons.push(if evidence.creator_sold_60s == Some(true) { "onchain_creator_sale_blocks_entry" } else { "onchain_quote_flow_distribution_blocks_entry" });
        return decision;
    }
    let concentrated_demand = evidence.net_flow_ratio_pct.unwrap_or(0.0) >= 20.0
        && evidence.top_wallet_share_pct.unwrap_or(100.0) >= 75.0
        && evidence.unique_buyers_30s <= evidence.unique_sellers_30s;
    if concentrated_demand {
        decision.action = EntryAction::EnterPaperResearch;
        decision.research_mode = true;
        decision.estimated_position_sol *= 0.10;
        decision.reasons.push("onchain_positive_flow_is_highly_concentrated");
        if !decision.estimated_position_sol.is_finite() || decision.estimated_position_sol <= 0.0 {
            decision.action = EntryAction::Reject;
            decision.estimated_position_sol = 0.0;
            decision.research_mode = false;
            decision.reasons.push("onchain_flow_risk_adjustment_invalid");
        }
        return decision;
    }
    decision.reasons.push("onchain_flow_quorum_validated");
    decision
}

/// Apply the latest continuous strategy-health report before persisting a candidate.
pub fn apply_strategy_health_gate(
    mut decision: StrategyDecision,
    status: &str,
) -> Result<StrategyDecision, &'static str> {
    if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
        return Ok(decision);
    }
    match status {
        "critical" => {
            decision.action = EntryAction::Reject;
            decision.estimated_position_sol = 0.0;
            decision.research_mode = false;
            decision.reasons.push("strategy_health_critical_freezes_new_entries");
        }
        "degraded" => {
            decision.estimated_position_sol *= 0.25;
            decision.reasons.push("strategy_health_degraded_size_reduced_75pct");
            if !decision.estimated_position_sol.is_finite() || decision.estimated_position_sol <= 0.0 {
                decision.action = EntryAction::Reject;
                decision.estimated_position_sol = 0.0;
                decision.research_mode = false;
                decision.reasons.push("strategy_health_size_adjustment_invalid");
            }
        }
        "healthy" | "insufficient_data" => {}
        _ => return Err("unknown_strategy_health_state"),
    }
    Ok(decision)
}

pub fn evaluate_entry_with_edge(
    input: &StrategyInput,
    key: SetupKey,
    learner: &NetEdgeLearner,
) -> StrategyDecision {
    let base = evaluate_entry(input);
    let assessment = learner.assess(key);
    apply_edge_gate(base, &assessment)
}

/// Derive the *net* edge the strategy may use from the closed-trade
/// `NetEdgeLearner` for one setup bucket (brain tanda 2, piece 1). The
/// learner trains on realized net returns (after every cost), so its
/// HAC 95% lower confidence bound is already net of costs: it must be
/// compared against the minimum net-edge buffer only. Writing it into
/// `expected_gross_edge_fraction` unchanged made the stage-5 gate
/// subtract the round-trip cost a second time (2026-12-23 audit);
/// `StrategyInputBuild::apply_learner_edge` performs the conversion
/// to the gross-equivalent the gate consumes. The bound is returned
/// only when `assess(key)` is `AllowValidated` — at least 30
/// reconciled closed trades, positive mean net return, positive
/// lower bound, no five-loss cooldown. Every other assessment yields
/// `None`: no cohort, insufficient sample, negative mean, or edge not
/// statistically clear never invents an edge, so stage 5 stays
/// fail-closed. A bound above +100% is capped at 1.0, not discarded:
/// it is stronger evidence, and the cap only lowers the claim.
pub fn learner_edge_for(learner: &NetEdgeLearner, key: SetupKey) -> Option<f64> {
    let assessment = learner.assess(key);
    if assessment.action != EdgeAction::AllowValidated {
        return None;
    }
    capped_net_edge_lcb(assessment.lower_confidence_bound?)
}

#[derive(Clone, Debug, Default)]
pub struct AdaptiveNetEdgeRuntime {
    pub learner: NetEdgeLearner,
    pub indicator_learner: AdaptiveIndicatorLearner,
    pub controller: AdaptiveController,
    /// Auxiliary research learners are reconstructed from the immutable closed ledger on restart.
    /// They never authorize entries or increase position size.
    ftrl_learner: Option<FtrlProximal>,
    discounted_thompson: Option<DiscountedThompson>,
    drift_monitors: HashMap<SetupKey, BucketDriftMonitor>,
    /// Last outcome_id consumed from the reconciled edge-history ledger.
    /// The ledger table is append-only on a monotonic BIGSERIAL key, so
    /// this cursor is the exact resume point for the next refresh; a
    /// close committed between pages is picked up, never re-fetched.
    last_edge_outcome_id: Option<u64>,
    position_controllers: HashMap<String, AdaptiveController>,
    position_state_timestamps: HashMap<String, u64>,
}

impl AdaptiveNetEdgeRuntime {
    fn observe_auxiliary_page(
        &mut self,
        outcomes: &[ClosedTradeOutcome],
        indicator_samples: &[IndicatorTrainingSample],
    ) -> Result<(), String> {
        let mut ftrl = match self.ftrl_learner.clone() {
            Some(value) => value,
            None => FtrlProximal::new(FtrlConfig {
                alpha: 0.1, beta: 1.0, l1: 0.01, l2: 1.0,
                max_features: 256, max_seen_positions: 1_000_000,
            }).map_err(|error| format!("ftrl_init:{error:?}"))?,
        };
        let mut bandit = match self.discounted_thompson.clone() {
            Some(value) => value,
            None => DiscountedThompson::new(30 * 24 * 60 * 60 * 1000)
                .map_err(|error| format!("thompson_init:{error:?}"))?,
        };
        let mut drift = self.drift_monitors.clone();
        let mut seen_ftrl = HashSet::new();
        for sample in indicator_samples.iter() {
            if !seen_ftrl.insert(sample.position_id.clone()) { continue; }
            let entry_features = sample.values.iter().enumerate().map(|(index, value)| FtrlFeature {
                hash: hash_feature(&format!("indicator_v1_{index}")),
                value: *value,
                observed_at_ms: sample.opened_at_ms,
            }).collect::<Vec<_>>();
            ftrl.observe(FtrlOutcome {
                position_id: sample.position_id.clone(),
                opened_at_ms: sample.opened_at_ms,
                closed_at_ms: sample.closed_at_ms,
                net_return_fraction: sample.net_return_fraction,
                reconciled: true,
                entry_features,
            }, sample.closed_at_ms).map_err(|error| format!("ftrl_closed_outcome:{error:?}"))?;
        }
        for outcome in outcomes {
            bandit.update(BanditOutcome {
                position_id: outcome.position_id.clone(),
                key: outcome.key,
                net_return_fraction: outcome.net_return_fraction,
                closed_at_ms: outcome.closed_at_ms,
                reconciled: true,
            }, outcome.closed_at_ms).map_err(|error| format!("thompson_closed_outcome:{error:?}"))?;
            let monitor = drift.entry(outcome.key).or_insert(
                BucketDriftMonitor::new(DriftConfig {
                    delta: 0.005, threshold: 0.10, minimum_samples: 30,
                }).map_err(|error| format!("drift_init:{error:?}"))?
            );
            monitor.observe(&outcome.position_id, outcome.net_return_fraction, true)
                .map_err(|error| format!("drift_closed_outcome:{error:?}"))?;
        }
        self.ftrl_learner = Some(ftrl);
        self.discounted_thompson = Some(bandit);
        self.drift_monitors = drift;
        Ok(())
    }

    /// Auxiliary models are replayed from the append-only reconciled ledger on
    /// startup. This is intentionally separate from the compact net-edge snapshot:
    /// no auxiliary model can be restored without validating its full source history.
    fn rebuild_auxiliary_history(
        &mut self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<(), String> {
        self.ftrl_learner = None;
        self.discounted_thompson = None;
        self.drift_monitors.clear();
        let mut after = None;
        loop {
            let page = client.edge_history_page(account_id, after, 500)
                .map_err(|error| format!("auxiliary_learner_history_fetch:{error}"))?;
            if let (Some(next), Some(previous)) = (page.next_cursor, after) {
                if next <= previous { return Err("auxiliary_learner_cursor_not_advancing".into()); }
            }
            let count = page.outcomes.len();
            self.observe_auxiliary_page(&page.outcomes, &page.indicator_samples)?;
            after = page.next_cursor;
            if !page.has_more { break; }
            if count == 0 { return Err("auxiliary_learner_empty_nonterminal_page".into()); }
        }
        Ok(())
    }

    /// Read-only diagnostics; these learners never participate in entry authorization.
    pub fn auxiliary_learner_counts(&self) -> (u64, usize, usize) {
        (
            self.ftrl_learner.as_ref().map(FtrlProximal::sample_count).unwrap_or(0),
            self.discounted_thompson.as_ref().map(DiscountedThompson::unique_positions).unwrap_or(0),
            self.drift_monitors.len(),
        )
    }

    /// Expose learner training-data clocks without inventing snapshot-save or
    /// restore timestamps. No freshness threshold is applied here: consumers
    /// receive the exact age and must not interpret "observed" as "fresh".
    pub fn learner_training_clock_diagnostics(&self, now_ms: u64) -> [LearnerTrainingClock; 2] {
        [
            learner_training_clock(
                "net_edge",
                self.learner.recorded_count(),
                self.learner.last_closed_at_ms(),
                now_ms,
            ),
            learner_training_clock(
                "adaptive_indicator",
                self.indicator_learner.recorded_count(),
                self.indicator_learner.last_closed_at_ms(),
                now_ms,
            ),
        ]
    }

    /// Net edge for one setup bucket from this runtime's closed-trade
    /// learner: `Some(HAC 95% LCB)` only when the bucket is
    /// `AllowValidated`, `None` otherwise. See `learner_edge_for`.
    pub fn learner_edge_for(&self, key: SetupKey) -> Option<f64> {
        learner_edge_for(&self.learner, key)
    }

    pub fn evaluate_entry_with_onchain_flow(
        &self, input: &StrategyInput, key: SetupKey, evidence: &OnchainFlowEvidence,
    ) -> StrategyDecision {
        let decision = self.evaluate_entry(input, key);
        apply_onchain_flow_gate(decision, evidence)
    }

    pub fn evaluate_entry(&self, input: &StrategyInput, key: SetupKey) -> StrategyDecision {
        let mut decision = evaluate_entry_with_edge(input, key, &self.learner);
        if let Some(score) = self.learner.assess(key).mean_profit_score {
            if score >= 60.0 {
                decision.reasons.push("historical_profit_score_positive");
            } else if score <= 40.0 {
                decision.reasons.push("historical_profit_score_negative");
            } else {
                decision.reasons.push("historical_profit_score_neutral");
            }
        }
        if !matches!(decision.action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) {
            return decision;
        }
        let Some(indicators) = analyze_indicators(&input.candles) else {
            decision.action = EntryAction::Watch;
            decision.estimated_position_sol = 0.0;
            decision.research_mode = false;
            decision.reasons.push("indicator_history_missing_or_invalid");
            return decision;
        };
        let indicator_key = SetupKey { regime: indicators.regime as u8, setup: key.setup };
        let assessment = self.indicator_learner.assess(indicator_key, &indicators.values);
        if assessment.allow_validated {
            decision.reasons.push("indicator_model_positive_net_edge");
        } else if assessment.research_only {
            if decision.action == EntryAction::EnterPaper {
                decision.action = EntryAction::EnterPaperResearch;
                decision.research_mode = true;
                decision.estimated_position_sol *= 0.10;
            }
            decision.reasons.push(assessment.reason);
        } else {
            decision.action = EntryAction::Reject;
            decision.estimated_position_sol = 0.0;
            decision.research_mode = false;
            decision.reasons.push(assessment.reason);
        }
        decision
    }

    /// Diagnose the exact learner assessments used by candidate evaluation.
    /// This is observational only: it does not mutate learner state or the decision.
    /// Callers must mark these gates NOT_EVALUATED when an upstream gate prevented
    /// the runtime from reaching the learner stage.
    pub fn diagnose_runtime_entry_gates(
        &self, input: &StrategyInput, key: SetupKey,
    ) -> Vec<EntryGateDiagnostic> {
        let edge = self.learner.assess(key);
        let edge_state = edge_diagnostic_state(edge.action);
        let mut diagnostics = vec![
            EntryGateDiagnostic {
                gate: "net_edge_learner",
                state: edge_state,
                reason: edge.reason,
            },
        ];

        let (indicator_state, indicator_reason) = match analyze_indicators(&input.candles) {
            None => (GateState::Unknown, "indicator_history_missing_or_invalid"),
            Some(indicators) => {
                let indicator_key = SetupKey {
                    regime: indicators.regime as u8,
                    setup: key.setup,
                };
                let assessment = self.indicator_learner.assess(
                    indicator_key, &indicators.values,
                );
                (indicator_diagnostic_state(&assessment), assessment.reason)
            }
        };
        diagnostics.push(EntryGateDiagnostic {
            gate: "adaptive_indicator_learner",
            state: indicator_state,
            reason: indicator_reason,
        });
        diagnostics
    }

    /// Serialize the whole learner state as one versioned JSON document
    /// (D6). The net-edge learner, the indicator model and the keyset
    /// resume cursor are all preserved. Position hysteresis is NOT part
    /// of this document: per-position controllers are restored through
    /// the existing `controller-state` endpoints.
    pub fn snapshot_json(&self) -> String {
        let cursor = match self.last_edge_outcome_id {
            Some(id) => id.to_string(),
            None => "null".into(),
        };
        format!(
            "{{\"version\":{},\"last_edge_outcome_id\":{},\"net_edge\":{},\"indicator\":{}}}",
            crate::edge_optimizer::LEARNER_SNAPSHOT_VERSION,
            cursor, self.learner.snapshot_json(), self.indicator_learner.snapshot_json(),
        )
    }

    /// Restore a document produced by `snapshot_json`. The two learners
    /// are validated independently and fail closed; the cursor is taken
    /// from the document.
    pub fn restore_snapshot_json(&mut self, input: &str) -> Result<(), String> {
        let value = parse_json_value_large(input)?;
        let root = object(&value)?;
        if integer_field(root, "version")? != crate::edge_optimizer::LEARNER_SNAPSHOT_VERSION {
            return Err("unsupported_learner_snapshot_version".into());
        }
        let cursor = match field(root, "last_edge_outcome_id")? {
            Value::Null => None,
            Value::Number(_) | Value::String(_) => {
                let cursor = integer_field(root, "last_edge_outcome_id")?;
                if cursor < 1 {
                    return Err("invalid_learner_snapshot_cursor".into());
                }
                Some(cursor as u64)
            }
            _ => return Err("invalid_learner_snapshot_cursor".into()),
        };
        let learner = NetEdgeLearner::restore_snapshot_value(field(root, "net_edge")?)?;
        let indicator_learner =
            AdaptiveIndicatorLearner::restore_snapshot_value(field(root, "indicator")?)?;
        self.learner = learner;
        self.indicator_learner = indicator_learner;
        self.last_edge_outcome_id = cursor;
        Ok(())
    }

    /// Persist the current learner state to the versioned snapshot table.
    /// Best-effort by callers: a failed save must never freeze entries
    /// or stop the daemon, because the full replay remains available.
    pub fn persist_learner_snapshot(
        &self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<(), String> {
        client.save_learner_snapshot(account_id, &self.snapshot_json())
            .map_err(|error| error.to_string())
    }

    /// Restore learner state, preferring the durable snapshot and falling
    /// back to the full keyset replay when no snapshot exists, it fails
    /// to parse, or its envelope cross-checks disagree. After a snapshot
    /// load, the keyset refresh catches up from the snapshot cursor, so
    /// closes committed after the snapshot (including between the save
    /// and this load) are picked up, never re-fetched and never lost.
    /// A failed catch-up also falls back to the full replay; only when
    /// the replay fails too does this return an error.
    pub fn restore_learner_history_with_snapshot(
        &mut self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<LearnerRestoreOutcome, String> {
        let snapshot_state = client.learner_snapshot(account_id).ok().and_then(|snapshot| {
            let mut candidate = AdaptiveNetEdgeRuntime::default();
            candidate.restore_snapshot_json(&snapshot.snapshot_json).ok()?;
            if candidate.last_edge_outcome_id != snapshot.last_edge_outcome_id
                || candidate.learner.recorded_count() != snapshot.recorded_count {
                return None;
            }
            Some(candidate)
        });
        let outcome = if let Some(candidate) = snapshot_state {
            self.learner = candidate.learner;
            self.indicator_learner = candidate.indicator_learner;
            self.last_edge_outcome_id = candidate.last_edge_outcome_id;
            let restored = self.learner.recorded_count();
            match self.refresh_learner_history(client, account_id) {
                Ok(added) => LearnerRestoreOutcome {
                    restored_count: restored + added,
                    used_snapshot: true,
                    refreshed_after_snapshot: added,
                },
                Err(_) => {
                    let total = self.restore_learner_history(client, account_id)?;
                    LearnerRestoreOutcome {
                        restored_count: total,
                        used_snapshot: false,
                        refreshed_after_snapshot: 0,
                    }
                }
            }
        } else {
            let total = self.restore_learner_history(client, account_id)?;
            LearnerRestoreOutcome {
                restored_count: total,
                used_snapshot: false,
                refreshed_after_snapshot: 0,
            }
        };
        // A full ledger restore already rebuilt auxiliary models while paging.
        // When the compact snapshot path was used, auxiliary learners still need
        // a full replay because their state is intentionally not trusted from that
        // compact snapshot.
        if outcome.used_snapshot {
            self.rebuild_auxiliary_history(client, account_id)?;
        }
        Ok(outcome)
    }

    /// Rebuild learner state from every page of the reconciled PostgreSQL fill ledger.
    /// The learner is replaced only after the complete history has been fetched and validated.
    /// Pages are walked by keyset cursor (`outcome_id`): a close committed between
    /// pages is picked up by the next fetch, so the refresh can no longer abort on a
    /// total that changed mid-walk.
    pub fn restore_learner_history(
        &mut self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<usize, String> {
        self.ftrl_learner = None;
        self.discounted_thompson = None;
        self.drift_monitors.clear();
        let mut rebuilt = NetEdgeLearner::default();
        let mut rebuilt_indicators = AdaptiveIndicatorLearner::default();
        let mut after: Option<u64> = None;
        let mut total = 0usize;
        loop {
            let page = client.edge_history_page(account_id, after, 500)
                .map_err(|error| error.to_string())?;
            if let (Some(cursor), Some(prev)) = (page.next_cursor, after) {
                if cursor <= prev {
                    return Err("edge_history_cursor_not_advancing".into());
                }
            }
            let count = page.outcomes.len();
            self.observe_auxiliary_page(&page.outcomes, &page.indicator_samples)?;
            for outcome in page.outcomes {
                rebuilt.record_closed(outcome).map_err(|e| e.to_string())?;
            }
            for sample in page.indicator_samples {
                rebuilt_indicators.record_closed(sample).map_err(|e| e.to_string())?;
            }
            total = total.checked_add(count).ok_or("edge_history_offset_overflow")?;
            after = page.next_cursor;
            if !page.has_more {
                break;
            }
            if count == 0 { return Err("edge_history_empty_nonterminal_page".into()); }
        }
        self.learner = rebuilt;
        self.indicator_learner = rebuilt_indicators;
        self.last_edge_outcome_id = after;
        Ok(total)
    }

    /// Append only newly committed outcomes after the last durable cursor. The API uses
    /// a monotonic outcome_id order, so the cursor is the exact resume point and a
    /// close committed between pages is picked up by the next fetch.
    pub fn refresh_learner_history(
        &mut self, client: &PaperLedgerClient, account_id: &str,
    ) -> Result<usize, String> {
        let mut next_learner = self.learner.clone();
        let mut next_indicators = self.indicator_learner.clone();
        let mut next_auxiliary = self.clone();
        let mut after = self.last_edge_outcome_id;
        let mut added = 0usize;
        loop {
            let page = client.edge_history_page(account_id, after, 500)
                .map_err(|error| error.to_string())?;
            if let (Some(cursor), Some(prev)) = (page.next_cursor, after) {
                if cursor <= prev {
                    return Err("edge_history_cursor_not_advancing".into());
                }
            }
            let count = page.outcomes.len();
            next_auxiliary.observe_auxiliary_page(&page.outcomes, &page.indicator_samples)?;
            for outcome in page.outcomes {
                next_learner.record_closed(outcome).map_err(|e| e.to_string())?;
            }
            for sample in page.indicator_samples {
                next_indicators.record_closed(sample).map_err(|e| e.to_string())?;
            }
            added = added.checked_add(count).ok_or("edge_history_added_overflow")?;
            after = page.next_cursor;
            if !page.has_more {
                break;
            }
            if count == 0 { return Err("edge_history_empty_nonterminal_page".into()); }
        }
        self.learner = next_learner;
        self.indicator_learner = next_indicators;
        self.ftrl_learner = next_auxiliary.ftrl_learner;
        self.discounted_thompson = next_auxiliary.discounted_thompson;
        self.drift_monitors = next_auxiliary.drift_monitors;
        self.last_edge_outcome_id = after;
        Ok(added)
    }

    /// Restore the persisted hysteresis state before the position is evaluated again.
    pub fn restore_position_controller_state(
        &mut self, client: &PaperLedgerClient, account_id: &str, position_id: &str,
    ) -> Result<u8, String> {
        let state = client.position_controller_state(account_id, position_id)
            .map_err(|error| error.to_string())?;
        let controller = self.position_controllers.entry(position_id.to_string())
            .or_insert_with(AdaptiveController::default);
        controller.restore_adverse_observations(state.adverse_observations);
        self.position_state_timestamps.insert(position_id.to_string(), state.observed_at_ms);
        Ok(state.adverse_observations)
    }

    /// Persist the latest counter before any directive derived from this observation is applied.
    /// The timestamp is monotonic per position, including after wall-clock rollback.
    pub fn persist_position_controller_state(
        &mut self, client: &PaperLedgerClient, account_id: &str, position_id: &str,
        wall_clock_ms: u64,
    ) -> Result<u8, String> {
        let count = self.position_controllers.get(position_id)
            .map(AdaptiveController::adverse_observations).unwrap_or(0);
        let previous = self.position_state_timestamps.get(position_id).copied().unwrap_or(0);
        let observed_at_ms = wall_clock_ms.max(previous.saturating_add(1)).max(1);
        client.record_position_controller_state(account_id, position_id, count, observed_at_ms, previous)
            .map_err(|error| error.to_string())?;
        self.position_state_timestamps.insert(position_id.to_string(), observed_at_ms);
        Ok(count)
    }

    /// Evaluate market deterioration independently per open position. The caller must
    /// persist every returned directive before mutating the local PaperBook.
    pub fn evaluate_position_market(
        &mut self, position_id: &str, observation: &RegimeObservation,
    ) -> AdaptiveDecision {
        self.position_controllers.entry(position_id.to_string())
            .or_insert_with(AdaptiveController::default).evaluate(observation)
    }

    /// Enrich market deterioration with reconciled closed-trade expectancy.
    /// A persisted entry bucket (`setup != 0`) consults that exact bucket;
    /// a legacy position without a bucket (`setup == 0`) falls back to the
    /// explicit pooled regime assessment. Shadow outcomes and quote-only
    /// observations never enter this learner.
    pub fn evaluate_position_market_with_edge(
        &mut self,
        position_id: &str,
        observation: &RegimeObservation,
        key: SetupKey,
    ) -> AdaptiveDecision {
        let edge = if key.setup == 0 {
            self.learner.assess_regime(key.regime)
        } else {
            self.learner.assess(key)
        };
        let mut enriched = observation.clone();
        enriched.strategy_closed_trade_count = edge.sample_count.min(u32::MAX as usize) as u32;
        enriched.strategy_expectancy_bps = match edge.action {
            EdgeAction::Block => Some(edge.mean_net_return.unwrap_or(-0.10) * 10_000.0),
            EdgeAction::ReduceResearchOnly | EdgeAction::AllowValidated =>
                edge.mean_net_return.map(|value| value * 10_000.0),
        };
        self.evaluate_position_market(position_id, &enriched)
    }

    /// Combine the live position controller with chart-indicator deterioration.
    /// This emits risk directives only; it never submits a sell or relaxes existing risk.
    pub fn evaluate_position_indicators(
        &mut self,
        position_id: &str,
        observation: &RegimeObservation,
        candles: &[crate::market::Candle],
        key: SetupKey,
    ) -> AdaptiveDecision {
        let mut decision = self.evaluate_position_market_with_edge(position_id, observation, key);
        let Some(indicators) = analyze_indicators(candles) else {
            decision.actions.push(PositionAction::FreezeNewEntries);
            decision.actions.push(PositionAction::ExitReview);
            decision.reasons.push("position_indicator_history_missing_or_invalid");
            return decision;
        };
        decision.regime = match indicators.regime {
            crate::indicator_intelligence::IndicatorRegime::Expansion => MarketRegime::Expansion,
            crate::indicator_intelligence::IndicatorRegime::Range => MarketRegime::Range,
            crate::indicator_intelligence::IndicatorRegime::Distribution => MarketRegime::Distribution,
            crate::indicator_intelligence::IndicatorRegime::HighVolatility => MarketRegime::HighVolatility,
        };
        let indicator_key = SetupKey { regime: indicators.regime as u8, setup: key.setup };
        let assessment = self.indicator_learner.assess(indicator_key, &indicators.values);
        match indicators.alignment {
            crate::indicator_intelligence::IndicatorAlignment::Bearish => {
                decision.actions.push(PositionAction::FreezeNewEntries);
                if assessment.samples >= 100
                    && assessment.expected_net_return.map(|v| v <= 0.0).unwrap_or(false) {
                    decision.actions.push(PositionAction::ReduceExposure { basis_points: 2500 });
                    decision.reasons.push("bearish_indicators_and_non_positive_learned_edge");
                } else {
                    decision.actions.push(PositionAction::ExitReview);
                    decision.reasons.push("bearish_indicator_alignment_requires_exit_review");
                }
            }
            crate::indicator_intelligence::IndicatorAlignment::Mixed if indicators.conflict_ratio >= 0.35 => {
                decision.actions.push(PositionAction::TightenRisk);
                decision.reasons.push("indicator_signals_conflict_tighten_risk");
            }
            _ if indicators.regime == crate::indicator_intelligence::IndicatorRegime::HighVolatility => {
                decision.actions.push(PositionAction::TightenRisk);
                decision.reasons.push("indicator_volatility_expansion_tighten_risk");
            }
            _ => {}
        }
        let mut unique = Vec::new();
        for action in decision.actions.drain(..) {
            if !unique.contains(&action) { unique.push(action); }
        }
        decision.actions = unique;
        decision
    }

    /// Accept an outcome only when the corresponding PaperBook position is closed and its
    /// realized SOL PnL has the same sign as the supplied ledger-derived net return.
    /// The caller must construct the fraction from reconciled fills and total entry notional.
    pub fn record_reconciled_closed_trade(
        &mut self,
        book: &PaperBook,
        outcome: ClosedTradeOutcome,
    ) -> Result<(), &'static str> {
        let position = book.position(&outcome.position_id).ok_or("paper_position_not_found")?;
        if !position.closed {
            return Err("paper_position_not_closed");
        }
        let pnl = position.realized_net_pnl_sol;
        if !pnl.is_finite() || !outcome.net_return_fraction.is_finite()
            || pnl.signum() != outcome.net_return_fraction.signum() {
            return Err("closed_trade_outcome_does_not_match_paper_ledger");
        }
        self.learner.record_closed(outcome)
    }

    /// Feed the selected setup's closed-trade expectancy into the existing regime controller,
    /// then persist its risk instructions into the paper book.
    pub fn evaluate_open_positions(
        &mut self,
        book: &mut PaperBook,
        key: SetupKey,
        mut observation: RegimeObservation,
    ) -> AdaptiveDecision {
        let edge = self.learner.assess(key);
        observation.strategy_closed_trade_count = edge.sample_count.min(u32::MAX as usize) as u32;
        observation.strategy_expectancy_bps = match edge.action {
            EdgeAction::Block => Some(edge.mean_net_return.unwrap_or(-0.10) * 10_000.0),
            EdgeAction::ReduceResearchOnly => edge.mean_net_return.map(|v| v * 10_000.0),
            EdgeAction::AllowValidated => edge.mean_net_return.map(|v| v * 10_000.0),
        };
        let decision = self.controller.evaluate(&observation);
        book.apply_adaptive_decision(&decision);
        decision
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::Pattern;

    #[test]
    fn learner_gate_diagnostic_states_preserve_research_uncertainty() {
        assert_eq!(edge_diagnostic_state(EdgeAction::AllowValidated), GateState::Pass);
        assert_eq!(edge_diagnostic_state(EdgeAction::ReduceResearchOnly), GateState::Unknown);
        assert_eq!(edge_diagnostic_state(EdgeAction::Block), GateState::Fail);

        let untrained = IndicatorAssessment {
            expected_net_return: None, lower_bound: None, samples: 0,
            allow_validated: false, research_only: true,
            reason: "indicator_model_untrained",
        };
        let validated = IndicatorAssessment {
            expected_net_return: Some(0.02), lower_bound: Some(0.01), samples: 30,
            allow_validated: true, research_only: false,
            reason: "indicator_model_positive_net_edge",
        };
        let adverse = IndicatorAssessment {
            expected_net_return: Some(-0.01), lower_bound: Some(-0.02), samples: 30,
            allow_validated: false, research_only: false,
            reason: "indicator_model_negative_net_edge",
        };
        assert_eq!(indicator_diagnostic_state(&untrained), GateState::Unknown);
        assert_eq!(indicator_diagnostic_state(&validated), GateState::Pass);
        assert_eq!(indicator_diagnostic_state(&adverse), GateState::Fail);
    }

    fn paper_decision() -> StrategyDecision {
        StrategyDecision {
            action: EntryAction::EnterPaper, score: 90, estimated_position_sol: 0.2,
            pattern: Pattern::BullishBreakout, reasons: vec![], stages_passed: 7,
            stages_total: 7, research_mode: false, calibration_mode: false, cohort_source: crate::bootstrap::CohortSource::Normal, edge_exception: None,
        }
    }

    fn healthy_observation() -> RegimeObservation {
        RegimeObservation {
            feed_healthy: true, sell_quote_fresh: true,
            liquidity_drop_pct: Some(0.0), drawdown_from_peak_pct: Some(1.0),
            price_change_pct: Some(0.5), organic_buyers_change_pct: Some(5.0),
            volatility_ratio: Some(1.0), indicator_data_fresh: true,
            indicator_alignment: Some(0), indicator_conflict_ratio: Some(0.05),
            indicator_trend_strength: Some(0.5), strategy_expectancy_bps: Some(10.0),
            strategy_closed_trade_count: 100, onchain_evidence_fresh: true,
            onchain_event_count_5m: 20, unique_buyers_30s: 10,
            unique_sellers_30s: 3, creator_sold_60s: Some(false),
            provider_agreement_coverage_pct: Some(100.0),
            net_quote_flow_ratio_pct: Some(10.0), top_wallet_flow_share_pct: Some(20.0),
        }
    }

    #[test]
    fn position_controller_receives_only_reconciled_setup_expectancy() {
        let key = SetupKey { regime: 1, setup: 0 };
        let mut runtime = AdaptiveNetEdgeRuntime::default();
        for index in 0..25u64 {
            let outcome_key = SetupKey { regime: key.regime, setup: (index % 5) as u16 + 1 };
            runtime.learner.record_closed(ClosedTradeOutcome {
                key: outcome_key,
                position_id: format!("closed-paper-{index}"),
                net_return_fraction: -0.02,
                closed_at_ms: 1_000 + index, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        let decision = runtime.evaluate_position_market_with_edge(
            "open-position",
            &healthy_observation(),
            key,
        );
        assert!(decision.actions.contains(&PositionAction::PauseStrategy));
        assert!(decision.reasons.contains(&"rolling_net_expectancy_below_threshold"));
    }

    #[test]
    fn exact_entry_bucket_blocks_position_when_only_its_setup_cools() {
        let mut runtime = AdaptiveNetEdgeRuntime::default();
        let key = SetupKey { regime: 1, setup: 3 };
        // Setup 3 cools down: 15 wins, then 5 consecutive losses (20 samples).
        for index in 0..15u64 {
            runtime.learner.record_closed(ClosedTradeOutcome {
                key,
                position_id: format!("closed-setup3-win-{index}"),
                net_return_fraction: 0.02,
                closed_at_ms: 1_000 + index, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        for index in 0..5u64 {
            runtime.learner.record_closed(ClosedTradeOutcome {
                key,
                position_id: format!("closed-setup3-loss-{index}"),
                net_return_fraction: -0.02,
                closed_at_ms: 2_000 + index, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        // The rest of regime 1 keeps winning afterwards, so the pooled regime
        // assessment stays positive while setup 3 alone is on cooldown.
        for index in 0..15u64 {
            let other = SetupKey { regime: 1, setup: [1u16, 2, 4, 5][index as usize % 4] };
            runtime.learner.record_closed(ClosedTradeOutcome {
                key: other,
                position_id: format!("closed-other-setup-win-{index}"),
                net_return_fraction: 0.02,
                closed_at_ms: 3_000 + index, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        let exact = runtime.evaluate_position_market_with_edge(
            "open-position-setup3",
            &healthy_observation(),
            key,
        );
        assert!(exact.actions.contains(&PositionAction::PauseStrategy));
        assert!(exact.reasons.contains(&"rolling_net_expectancy_below_threshold"));
        // Legacy position without a bucket (setup 0) keeps the explicit pooled
        // regime fallback: the regime as a whole is still positive.
        let pooled = runtime.evaluate_position_market_with_edge(
            "open-position-legacy",
            &healthy_observation(),
            SetupKey { regime: 1, setup: 0 },
        );
        assert!(!pooled.actions.contains(&PositionAction::PauseStrategy));
        assert!(!pooled.reasons.contains(&"rolling_net_expectancy_below_threshold"));
    }

    #[test]
    fn missing_signal_family_gets_zero_allocation_and_blocks_paper_entry() {
        let state = PortfolioState {
            allocations: vec![],
            cash_reserve_fraction: 1.0,
            total_allocated: 0.0,
            frozen: false,
            freeze_reasons: vec![],
        };
        let decision = apply_paper_portfolio_allocation(
            paper_decision(), &state, "mean_reversion_range", 10.0,
        );
        assert_eq!(decision.action, EntryAction::Reject);
        assert_eq!(decision.estimated_position_sol, 0.0);
        assert!(decision.reasons.contains(&"paper_portfolio_allocation_missing_or_blocked"));
    }

    #[test]
    fn paper_allocation_caps_position_at_family_equity_weight() {
        let state = PortfolioState {
            allocations: vec![crate::portfolio_allocator::StrategyReport {
                key: "selective_launch".to_string(),
                gates_passed: true,
                decision: crate::portfolio_allocator::AllocationDecision::Allow { fraction: 0.12 },
                weight: 0.12,
                stressed_lcb_95: Some(0.001),
                profit_factor: Some(1.5),
                trades: 300,
                regime: MarketRegime::Expansion,
                reasons: vec![],
            }],
            cash_reserve_fraction: 0.88,
            total_allocated: 0.12,
            frozen: false,
            freeze_reasons: vec![],
        };
        let decision = apply_paper_portfolio_allocation(
            paper_decision(), &state, "selective_launch", 1.0,
        );
        assert_eq!(decision.action, EntryAction::EnterPaper);
        assert!((decision.estimated_position_sol - 0.12).abs() < 1e-12);
        assert!(decision.reasons.contains(&"paper_portfolio_allocation_applied"));
    }

    #[test]
    fn frozen_portfolio_and_invalid_equity_fail_closed() {
        let state = PortfolioState {
            allocations: vec![],
            cash_reserve_fraction: 1.0,
            total_allocated: 0.0,
            frozen: true,
            freeze_reasons: vec!["provider_disagreement"],
        };
        let frozen = apply_paper_portfolio_allocation(
            paper_decision(), &state, "selective_launch", 10.0,
        );
        assert_eq!(frozen.action, EntryAction::Reject);
        let invalid_equity = apply_paper_portfolio_allocation(
            paper_decision(), &state, "selective_launch", f64::NAN,
        );
        assert_eq!(invalid_equity.action, EntryAction::Reject);
    }

    #[test]
    fn candidate_entry_is_blocked_by_reconciled_negative_quote_flow() {
        let evidence = OnchainFlowEvidence {
            age_ms: 2_000, provider_coverage_pct: Some(100.0), event_count_5m: 18,
            unique_buyers_30s: 2, unique_sellers_30s: 9,
            net_flow_ratio_pct: Some(-42.0), top_wallet_share_pct: Some(40.0),
            buyer_change_pct: Some(-60.0), creator_sold_60s: Some(false), price_change_pct: Some(-4.0),
        };
        let decision = apply_onchain_flow_gate(paper_decision(), &evidence);
        assert_eq!(decision.action, EntryAction::Reject);
        assert_eq!(decision.estimated_position_sol, 0.0);
        assert!(decision.reasons.contains(&"onchain_quote_flow_distribution_blocks_entry"));
    }

    #[test]
    fn strategy_health_degraded_reduces_size_and_critical_rejects() {
        let mut decision = paper_decision();
        decision.action = EntryAction::EnterPaper;
        decision.estimated_position_sol = 1.0;
        let degraded = apply_strategy_health_gate(decision.clone(), "degraded").unwrap();
        assert_eq!(degraded.estimated_position_sol, 0.25);
        assert!(degraded.reasons.contains(&"strategy_health_degraded_size_reduced_75pct"));
        let critical = apply_strategy_health_gate(decision, "critical").unwrap();
        assert_eq!(critical.action, EntryAction::Reject);
        assert_eq!(critical.estimated_position_sol, 0.0);
    }

    #[test]
    fn strategy_health_does_not_change_watch_and_rejects_unknown_status() {
        let mut watch_decision = paper_decision();
        watch_decision.action = EntryAction::Watch;
        let watch = apply_strategy_health_gate(watch_decision.clone(), "degraded").unwrap();
        assert_eq!(watch.action, EntryAction::Watch);
        assert_eq!(watch.estimated_position_sol, watch_decision.estimated_position_sol);
        let entry = paper_decision();
        assert_eq!(apply_strategy_health_gate(entry, "unknown"), Err("unknown_strategy_health_state"));
    }

    #[test]
    fn creator_sale_blocks_candidate_even_when_aggregate_flow_is_positive() {
        let evidence = OnchainFlowEvidence {
            age_ms: 1_000, provider_coverage_pct: Some(100.0), event_count_5m: 12,
            unique_buyers_30s: 8, unique_sellers_30s: 2,
            net_flow_ratio_pct: Some(40.0), top_wallet_share_pct: Some(25.0),
            buyer_change_pct: Some(25.0), creator_sold_60s: Some(true), price_change_pct: Some(4.0),
        };
        let decision = apply_onchain_flow_gate(paper_decision(), &evidence);
        assert_eq!(decision.action, EntryAction::Reject);
        assert!(decision.reasons.contains(&"onchain_creator_sale_blocks_entry"));
    }

    #[test]
    fn concentrated_positive_flow_is_research_sized_not_promoted() {
        let evidence = OnchainFlowEvidence {
            age_ms: 1_000, provider_coverage_pct: Some(100.0), event_count_5m: 12,
            unique_buyers_30s: 2, unique_sellers_30s: 2,
            net_flow_ratio_pct: Some(35.0), top_wallet_share_pct: Some(82.0),
            buyer_change_pct: Some(10.0), creator_sold_60s: Some(false), price_change_pct: Some(2.0),
        };
        let decision = apply_onchain_flow_gate(paper_decision(), &evidence);
        assert_eq!(decision.action, EntryAction::EnterPaperResearch);
        assert!(decision.research_mode);
        assert!((decision.estimated_position_sol - 0.02).abs() < 1e-9);
    }

    #[test]
    fn missing_or_stale_flow_evidence_downgrades_candidate_to_watch() {
        let evidence = OnchainFlowEvidence {
            age_ms: 180_000, provider_coverage_pct: Some(75.0), event_count_5m: 4,
            unique_buyers_30s: 4, unique_sellers_30s: 1,
            net_flow_ratio_pct: Some(30.0), top_wallet_share_pct: Some(20.0),
            buyer_change_pct: Some(5.0), creator_sold_60s: Some(false), price_change_pct: Some(1.0),
        };
        let decision = apply_onchain_flow_gate(paper_decision(), &evidence);
        assert_eq!(decision.action, EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
    }

    #[test]
    fn bearish_chart_indicators_trigger_position_review_not_automatic_sale() {
        let mut runtime = AdaptiveNetEdgeRuntime::default();
        let candles = (0..40).map(|i| {
            let close = 20.0 - i as f64 * 0.2;
            crate::market::Candle {
                open: close + 0.1, high: close + 0.2, low: close - 0.2,
                close, volume: 100.0 + i as f64,
            }
        }).collect::<Vec<_>>();
        let decision = runtime.evaluate_position_indicators(
            "position-1", &healthy_observation(), &candles,
            SetupKey { regime: 2, setup: 7 },
        );
        assert!(decision.actions.contains(&PositionAction::FreezeNewEntries));
        assert!(decision.actions.contains(&PositionAction::ExitReview));
        assert!(!decision.actions.iter().any(|action| matches!(action, PositionAction::ReduceExposure { .. })));
    }

    #[test]
    fn unknown_edge_downgrades_validated_entry_to_research_size() {
        let mut d = paper_decision();
        let a = EdgeAssessment { action: EdgeAction::ReduceResearchOnly, sample_count: 0,
            mean_net_return: None, mean_profit_score: None, lower_confidence_bound: None, risk_multiplier: 0.10,
            reason: "unproven_setup_research_only" };
        d = apply_edge_gate(d, &a);
        assert_eq!(d.action, EntryAction::EnterPaperResearch);
        assert!(d.research_mode);
        assert!((d.estimated_position_sol - 0.02).abs() < 1e-12);
    }

    #[test]
    fn negative_edge_rejects_even_high_score_entry() {
        let a = EdgeAssessment { action: EdgeAction::Block, sample_count: 40,
            mean_net_return: Some(-0.01), mean_profit_score: None, lower_confidence_bound: Some(-0.02),
            risk_multiplier: 0.0, reason: "negative_or_zero_mean_net_edge" };
        let d = apply_edge_gate(paper_decision(), &a);
        assert_eq!(d.action, EntryAction::Reject);
        assert_eq!(d.estimated_position_sol, 0.0);
    }

    #[test]
    fn uncertain_edge_reduces_size_and_never_promotes_research() {
        let a = EdgeAssessment { action: EdgeAction::ReduceResearchOnly, sample_count: 35,
            mean_net_return: Some(0.001), mean_profit_score: None, lower_confidence_bound: Some(-0.001),
            risk_multiplier: 0.25, reason: "positive_mean_but_edge_not_statistically_clear" };
        let d = apply_edge_gate(paper_decision(), &a);
        assert_eq!(d.action, EntryAction::EnterPaperResearch);
        assert!((d.estimated_position_sol - 0.05).abs() < 1e-12);
    }

    #[test]
    fn validated_edge_does_not_promote_underlying_research_decision() {
        let mut d = paper_decision();
        d.action = EntryAction::EnterPaperResearch; d.research_mode = true;
        let a = EdgeAssessment { action: EdgeAction::AllowValidated, sample_count: 80,
            mean_net_return: Some(0.02), mean_profit_score: None, lower_confidence_bound: Some(0.01),
            risk_multiplier: 1.0, reason: "positive_lower_bound_net_edge" };
        let d = apply_edge_gate(d, &a);
        assert_eq!(d.action, EntryAction::EnterPaperResearch);
    }

    #[test]
    fn auxiliary_learners_consume_only_closed_reconciled_entry_features() {
        use crate::indicator_intelligence::{IndicatorTrainingSample, FEATURE_COUNT};
        let key = SetupKey { regime: 1, setup: 17 };
        let outcome = ClosedTradeOutcome {
            key,
            position_id: "aux-position-1".into(),
            net_return_fraction: 0.025,
            closed_at_ms: 1_000, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal };
        let sample = IndicatorTrainingSample {
            key,
            position_id: "aux-position-1".into(),
            values: [0.25; FEATURE_COUNT],
            net_return_fraction: 0.025,
            opened_at_ms: 900,
            closed_at_ms: 1_000,
        };
        let mut runtime = AdaptiveNetEdgeRuntime::default();
        runtime.observe_auxiliary_page(&[outcome.clone()], &[sample]).unwrap();
        assert_eq!(runtime.auxiliary_learner_counts(), (1, 1, 1));

        let no_features = ClosedTradeOutcome {
            position_id: "aux-position-2".into(),
            closed_at_ms: 2_000,
            ..outcome.clone() };
        runtime.observe_auxiliary_page(&[no_features], &[]).unwrap();
        // Thompson and drift consume reconciled close outcomes; FTRL does not
        // invent an entry feature vector for historical positions without one.
        assert_eq!(runtime.auxiliary_learner_counts(), (1, 2, 1));
    }

    fn feed_outcomes(runtime: &mut AdaptiveNetEdgeRuntime, start: u64, count: u64) {
        use crate::indicator_intelligence::{IndicatorTrainingSample, FEATURE_COUNT};
        for i in start..start + count {
            let key = SetupKey { regime: (i % 3) as u8, setup: 7 + (i % 2) as u16 };
            let ret = if i % 5 == 0 { -0.01 } else { 0.02 };
            runtime.learner.record_closed(ClosedTradeOutcome {
                key, position_id: format!("pos-{i}"),
                net_return_fraction: ret, closed_at_ms: 1000 + i, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
            runtime.indicator_learner.record_closed(IndicatorTrainingSample {
                key, position_id: format!("pos-{i}"), values: [0.25; FEATURE_COUNT],
                net_return_fraction: ret, opened_at_ms: 900 + i, closed_at_ms: 1000 + i,
            }).unwrap();
        }
    }

    fn assert_same_learned_state(left: &AdaptiveNetEdgeRuntime, right: &AdaptiveNetEdgeRuntime) {
        assert_eq!(left.learner.recorded_count(), right.learner.recorded_count());
        assert_eq!(left.indicator_learner.recorded_count(), right.indicator_learner.recorded_count());
        for regime in 0..3u8 {
            for setup in [7u16, 8] {
                let key = SetupKey { regime, setup };
                assert_eq!(left.learner.assess(key), right.learner.assess(key));
                assert_eq!(
                    left.indicator_learner.assess(key, &[0.25; crate::indicator_intelligence::FEATURE_COUNT]),
                    right.indicator_learner.assess(key, &[0.25; crate::indicator_intelligence::FEATURE_COUNT]),
                );
            }
        }
        assert_eq!(left.snapshot_json(), right.snapshot_json());
    }

    #[test]
    fn snapshot_restores_exactly_the_replayed_learner_state() {
        let mut replayed = AdaptiveNetEdgeRuntime::default();
        feed_outcomes(&mut replayed, 0, 130);
        let document = replayed.snapshot_json();
        let mut restored = AdaptiveNetEdgeRuntime::default();
        restored.restore_snapshot_json(&document).unwrap();
        assert_same_learned_state(&replayed, &restored);
    }

    #[test]
    fn snapshot_catch_up_after_concurrent_close_matches_full_replay() {
        // A close committed after the snapshot was saved (concurrent with
        // the load) is appended on top of the restored state, exactly as
        // the keyset catch-up refresh does after a snapshot load.
        let mut snapshotted = AdaptiveNetEdgeRuntime::default();
        feed_outcomes(&mut snapshotted, 0, 120);
        let document = snapshotted.snapshot_json();
        let mut caught_up = AdaptiveNetEdgeRuntime::default();
        caught_up.restore_snapshot_json(&document).unwrap();
        feed_outcomes(&mut caught_up, 120, 10);
        let mut replayed = AdaptiveNetEdgeRuntime::default();
        feed_outcomes(&mut replayed, 0, 130);
        assert_same_learned_state(&replayed, &caught_up);
    }

    #[test]
    fn corrupt_snapshot_documents_fail_closed() {
        let mut runtime = AdaptiveNetEdgeRuntime::default();
        feed_outcomes(&mut runtime, 0, 10);
        let document = runtime.snapshot_json();
        let mut restored = AdaptiveNetEdgeRuntime::default();
        assert!(restored.restore_snapshot_json(
            &document.replacen("\"version\":2", "\"version\":3", 1)
        ).is_err());
        // Cursor inside the document disagrees with nothing else, but a
        // cursor of zero was never produced by the ledger.
        assert!(restored.restore_snapshot_json(
            &document.replacen("\"last_edge_outcome_id\":null", "\"last_edge_outcome_id\":0", 1)
        ).is_err());
        assert!(restored.restore_snapshot_json("not json").is_err());
        assert!(restored.restore_snapshot_json("{\"version\":1}").is_err());
        // A failed restore leaves the runtime untouched.
        assert_eq!(restored.learner.recorded_count(), 0);
    }

    // Brain tanda 2, piece 1: the learner is the only producer of the
    // gross edge the strategy consumes. The edge is the HAC 95% lower
    // bound, and it exists only for a validated bucket.
    fn learner_with_trades(n: usize, returns: &[f64]) -> NetEdgeLearner {
        let key = SetupKey { regime: 2, setup: 17 };
        let mut learner = NetEdgeLearner::default();
        for i in 0..n {
            learner.record_closed(ClosedTradeOutcome {
                key,
                position_id: format!("edge-producer-{i}"),
                net_return_fraction: returns[i % returns.len()],
                closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        learner
    }

    #[test]
    fn learner_edge_is_hac_lower_bound_only_when_allow_validated() {
        let key = SetupKey { regime: 2, setup: 17 };
        let learner = learner_with_trades(40, &[0.019, 0.021]);
        assert_eq!(learner.assess(key).action, EdgeAction::AllowValidated);
        let edge = learner_edge_for(&learner, key);
        assert!(edge.is_some());
        let edge = edge.unwrap();
        assert!(edge > 0.0);
        // The bound is conservative: never above the realized mean (+2%).
        assert!(edge <= 0.02);
    }

    #[test]
    fn learner_edge_is_none_below_minimum_sample() {
        let key = SetupKey { regime: 2, setup: 17 };
        let learner = learner_with_trades(29, &[0.02]);
        assert_eq!(learner.assess(key).action, EdgeAction::ReduceResearchOnly);
        assert_eq!(learner_edge_for(&learner, key), None);
    }

    #[test]
    fn learner_edge_is_none_with_negative_mean() {
        let key = SetupKey { regime: 2, setup: 17 };
        let learner = learner_with_trades(40, &[-0.01]);
        assert_eq!(learner.assess(key).action, EdgeAction::Block);
        assert_eq!(learner_edge_for(&learner, key), None);
    }

    #[test]
    fn learner_edge_is_none_when_edge_not_statistically_clear() {
        let key = SetupKey { regime: 2, setup: 17 };
        // Positive mean (+0.25%) but clustered losses: the HAC bound does
        // not clear zero, so the bucket stays research-only and no edge
        // is produced.
        let learner = learner_with_trades(40, &[0.02, 0.02, 0.02, 0.02, -0.015, -0.015, -0.015, -0.015]);
        let assessment = learner.assess(key);
        assert_eq!(assessment.action, EdgeAction::ReduceResearchOnly);
        assert_eq!(learner_edge_for(&learner, key), None);
    }

    #[test]
    fn learner_edge_is_none_for_unknown_setup() {
        let key = SetupKey { regime: 2, setup: 17 };
        let learner = NetEdgeLearner::default();
        assert_eq!(learner_edge_for(&learner, key), None);
    }

    #[test]
    fn learner_edge_above_one_is_capped_not_discarded() {
        let key = SetupKey { regime: 2, setup: 17 };
        // Consistent +200% net closes validate with an LCB above 1;
        // the produced edge caps at 1.0 instead of vanishing.
        let learner = learner_with_trades(40, &[1.99, 2.01]);
        assert_eq!(learner.assess(key).action, EdgeAction::AllowValidated);
        assert!(learner.assess(key).lower_confidence_bound.unwrap() > 1.0);
        assert_eq!(learner_edge_for(&learner, key), Some(1.0));
    }

    fn stage_five_fixture() -> StrategyInput {
        use crate::behavior::{LaunchBehaviour, TraderCohort};
        use crate::market::Candle;
        use crate::rugpull::{MarketExitRisk, OwnershipRisk, RugpullSnapshot, TokenControlRisk};
        use crate::strategy::{AccountRisk, ExecutionReadiness, OnchainGraphEvidence};
        use crate::TokenSnapshot;
        let candles = vec![
            Candle{open:10.0,high:10.2,low:9.9,close:10.1,volume:10.0},
            Candle{open:10.1,high:10.3,low:10.0,close:10.2,volume:10.0},
            Candle{open:10.2,high:10.4,low:10.1,close:10.3,volume:10.0},
            Candle{open:10.3,high:10.5,low:10.2,close:10.4,volume:10.0},
            Candle{open:10.4,high:10.6,low:10.3,close:10.5,volume:10.0},
            Candle{open:10.5,high:11.2,low:10.4,close:11.0,volume:20.0},
        ];
        StrategyInput {
            onchain_graph: OnchainGraphEvidence {
                edge_count: 4, connected_wallets: 3, event_count: 12,
                evidence_count: 12, provider_confirmed_evidence_count: 12,
                provider_agreement_coverage_pct: Some(100.0),
                relation_types: 3, latest_event_age_ms: Some(250),
            },
            snapshot: TokenSnapshot{age_seconds:90,liquidity_sol:Some(50.0),market_cap_sol:Some(500.0),
                mint_authority_active:Some(false),freeze_authority_active:Some(false),top10_holder_pct:Some(20.0),
                creator_rug_rate:Some(0.0),buy_sell_ratio:Some(1.5),volume_5m_sol:Some(20.0),
                volume_1h_sol:Some(100.0),source_lag_ms:100},
            behaviour: LaunchBehaviour{age_seconds:90,feed_gap_detected:false,creator_prior_launches_60m:Some(0),
                creator_sold_within_60s:Some(false),creator_bundle_supply_pct:Some(2.0),
                first_block_external_buyers:Some(3),sniper_wallets_first_3_blocks:Some(1),
                organic_buyers_30s:Some(15),unique_buyers_5m:Some(40),top10_holder_pct:Some(20.0),
                sell_depth_to_position_ratio:Some(3.0),wash_trade_suspected:Some(false),metadata_host:None},
            rugpull: RugpullSnapshot {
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
            },
            candles,
            // No edge yet: the collector leaves it None by design. A
            // produced net edge must clear the 0.5% buffer; the 2%
            // cost is already inside the learner's net returns.
            execution:ExecutionReadiness{provider_count:2,matching_provider_count:2,mismatched_provider_count:0,
                provider_agreement_coverage_pct:Some(100.0),slot_gap_detected:false,sell_quote_fresh:true,sell_quote_age_ms:Some(500),
                sell_depth_to_position_ratio:Some(3.0),round_trip_cost_fraction:Some(0.02),expected_gross_edge_fraction:None,minimum_net_edge_fraction:Some(0.005),
                estimated_entry_impact_pct:Some(1.0),estimated_exit_impact_pct:Some(2.0),assessment_state:crate::strategy::ExecutionAssessmentState::Executable,assessment_unknown_components:Vec::new()},
            account:AccountRisk{equity_sol:10.0,risk_fraction:0.005,stop_distance_fraction:0.15,
                max_position_sol:0.25,current_exposure_sol:0.0,max_exposure_sol:1.0,daily_loss_fraction:0.0},
            strategy_cohort:Some(TraderCohort::ConsistentlyProfitable),
            curve_mirror_observation:None,
            calibration_mode_allowed:false,
        }
    }

    #[test]
    fn stage_five_passes_only_with_learner_produced_edge() {
        let key = SetupKey { regime: 2, setup: 17 };
        // No cohort: the edge stays None and stage 5 fails closed.
        let input = stage_five_fixture();
        let unvalidated = learner_with_trades(10, &[0.04]);
        assert_eq!(learner_edge_for(&unvalidated, key), None);
        let decision = evaluate_entry_with_edge(&input, key, &unvalidated);
        assert_eq!(decision.action, EntryAction::Watch);
        assert!(decision.reasons.contains(&"exitability_or_net_edge_after_all_in_costs_failed"));
        assert_eq!(decision.stages_passed, 6);
        // Validated cohort (+4% consistent net): the learner produces
        // a net edge above the 0.5% buffer, and stage 5 passes end to
        // end once converted to the gross-equivalent (net + measured
        // cost) the gate consumes. The net bound itself is never
        // charged the round-trip cost a second time.
        let learner = learner_with_trades(40, &[0.039, 0.041]);
        let edge = learner_edge_for(&learner, key).expect("validated learner must produce an edge");
        assert!(edge > 0.005);
        let mut input = stage_five_fixture();
        input.execution.expected_gross_edge_fraction = Some(edge + 0.02);
        let decision = evaluate_entry_with_edge(&input, key, &learner);
        assert_eq!(decision.action, EntryAction::EnterPaper);
        assert!(!decision.research_mode);
        assert_eq!(decision.stages_passed, 7);
        assert!(decision.estimated_position_sol > 0.0);
        // Negative cohort: no edge is produced and stage 5 still blocks.
        let losing = learner_with_trades(40, &[-0.01]);
        assert_eq!(learner_edge_for(&losing, key), None);
        let input = stage_five_fixture();
        let decision = evaluate_entry_with_edge(&input, key, &losing);
        assert_eq!(decision.action, EntryAction::Watch);
        assert_eq!(decision.stages_passed, 6);
    }
    #[test]
    fn onchain_flow_diagnostics_distinguish_missing_from_adverse_evidence() {
        let missing = OnchainFlowEvidence {
            age_ms: 10, provider_coverage_pct: None, event_count_5m: 0,
            unique_buyers_30s: 0, unique_sellers_30s: 0, net_flow_ratio_pct: None,
            top_wallet_share_pct: None, buyer_change_pct: None, creator_sold_60s: None,
            price_change_pct: None,
        };
        let diagnostic = diagnose_onchain_flow_gate(&missing);
        assert_eq!(diagnostic.state, GateState::Unknown);
        assert!(diagnostic.reasons.contains(&"onchain_flow_provider_coverage_missing"));

        let adverse = OnchainFlowEvidence {
            age_ms: 10, provider_coverage_pct: Some(95.0), event_count_5m: 12,
            unique_buyers_30s: 2, unique_sellers_30s: 8, net_flow_ratio_pct: Some(-40.0),
            top_wallet_share_pct: Some(20.0), buyer_change_pct: None, creator_sold_60s: Some(true),
            price_change_pct: Some(-5.0),
        };
        let diagnostic = diagnose_onchain_flow_gate(&adverse);
        assert_eq!(diagnostic.state, GateState::Fail);
        assert!(diagnostic.reasons.contains(&"onchain_creator_sale_observed"));
        assert!(diagnostic.reasons.contains(&"onchain_flow_negative_distribution"));
    }


    #[test]
    fn onchain_flow_gate_coverage_semantics_stay_fail_closed() {
        // Coverage semantics (collector): the denominator excludes only
        // dual-provider native-SOL curve sells unattributable by
        // construction, and those never count in event_count_5m. The gate
        // itself is unchanged: exactly 100% and at least one valid event.
        let base = OnchainFlowEvidence {
            age_ms: 500, provider_coverage_pct: Some(100.0), event_count_5m: 20,
            unique_buyers_30s: 10, unique_sellers_30s: 3, net_flow_ratio_pct: Some(12.0),
            top_wallet_share_pct: Some(25.0), buyer_change_pct: Some(15.0),
            creator_sold_60s: Some(false), price_change_pct: Some(3.0),
        };
        // Only by-construction excluded sells in the window: zero valid
        // events and NULL (zero-denominator) coverage must not pass.
        let only_excluded = OnchainFlowEvidence {
            provider_coverage_pct: None, event_count_5m: 0, ..base
        };
        assert_eq!(
            apply_onchain_flow_gate(paper_decision(), &only_excluded).action,
            EntryAction::Watch
        );
        assert_ne!(diagnose_onchain_flow_gate(&only_excluded).state, GateState::Pass);
        // Even a reported 100% cannot substitute for valid events.
        let hundred_without_events = OnchainFlowEvidence { event_count_5m: 0, ..base };
        assert_eq!(
            apply_onchain_flow_gate(paper_decision(), &hundred_without_events).action,
            EntryAction::Watch
        );
        // Ambiguous / unattributed-missing / single-source events remain in
        // the denominator, so coverage below 100 still blocks.
        let below_hundred = OnchainFlowEvidence {
            provider_coverage_pct: Some(99.0), ..base
        };
        assert_eq!(
            apply_onchain_flow_gate(paper_decision(), &below_hundred).action,
            EntryAction::Watch
        );
        assert_eq!(diagnose_onchain_flow_gate(&below_hundred).state, GateState::Fail);
    }

    #[test]
    fn onchain_flow_diagnostics_pass_complete_fresh_neutral_flow() {
        let evidence = OnchainFlowEvidence {
            age_ms: 500, provider_coverage_pct: Some(100.0), event_count_5m: 20,
            unique_buyers_30s: 10, unique_sellers_30s: 3, net_flow_ratio_pct: Some(12.0),
            top_wallet_share_pct: Some(25.0), buyer_change_pct: Some(15.0),
            creator_sold_60s: Some(false), price_change_pct: Some(3.0),
        };
        assert_eq!(diagnose_onchain_flow_gate(&evidence).state, GateState::Pass);
    }

}


#[cfg(test)]
mod learner_training_clock_tests {
    use super::learner_training_clock;

    #[test]
    fn empty_learner_has_no_fabricated_timestamp_or_age() {
        let clock = learner_training_clock("net_edge", 0, 0, 10_000);
        assert_eq!(clock.status, "empty");
        assert_eq!(clock.last_closed_at_ms, None);
        assert_eq!(clock.age_ms, None);
    }

    #[test]
    fn learner_age_uses_latest_reconciled_close_timestamp() {
        let clock = learner_training_clock("net_edge", 42, 9_450, 10_000);
        assert_eq!(clock.status, "observed");
        assert_eq!(clock.sample_count, 42);
        assert_eq!(clock.last_closed_at_ms, Some(9_450));
        assert_eq!(clock.age_ms, Some(550));
    }

    #[test]
    fn future_training_timestamp_is_reported_without_negative_age() {
        let clock = learner_training_clock("adaptive_indicator", 3, 10_001, 10_000);
        assert_eq!(clock.status, "future_timestamp");
        assert_eq!(clock.last_closed_at_ms, Some(10_001));
        assert_eq!(clock.age_ms, None);
    }

    #[test]
    fn nonempty_learner_without_close_timestamp_is_explicitly_unknown() {
        let clock = learner_training_clock("net_edge", 2, 0, 10_000);
        assert_eq!(clock.status, "timestamp_unavailable");
        assert_eq!(clock.last_closed_at_ms, None);
        assert_eq!(clock.age_ms, None);
    }
}
