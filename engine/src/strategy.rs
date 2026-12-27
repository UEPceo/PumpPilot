//! Research-driven, deterministic paper-entry orchestration.
//! This is an auditable decision pipeline, not an ML model or a live order executor.
use crate::behavior::{assess_with_behaviour, LaunchBehaviour, TraderCohort};
use crate::market::{detect_pattern, position_size_with_costs, Candle, Pattern};
use crate::TokenSnapshot;

/// Unified execution assessment state (audit layer 5), recomputed in
/// Rust from per-component origins; the collector's entry_allowed is
/// never trusted. InsufficientEvidence (any mandatory component
/// unknown, or assessment missing/malformed) blocks entry as Watch and
/// cannot be cleared by calibration exemption or learner edge.
/// Policy-zero (declared Jito policy) is distinct from unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionAssessmentState {
    Observed,
    PartiallyVerified,
    Executable,
    Rejected,
    InsufficientEvidence,
}

impl ExecutionAssessmentState {
    pub fn blocks_entry(self) -> bool {
        matches!(self, Self::InsufficientEvidence | Self::Rejected)
    }
}

#[derive(Clone, Debug)]
pub struct ExecutionReadiness {
    pub provider_count: u8,
    pub matching_provider_count: u8,
    pub mismatched_provider_count: u8,
    /// Percentage of observed events independently matched by both providers.
    pub provider_agreement_coverage_pct: Option<f64>,
    pub slot_gap_detected: bool,
    pub sell_quote_fresh: bool,
    pub sell_quote_age_ms: Option<u64>,
    pub sell_depth_to_position_ratio: Option<f64>,
    /// All-in round-trip cost fraction: AMM/provider/network/priority fees,
    /// token transfer fees, spread, price impact and slippage for this size.
    pub round_trip_cost_fraction: Option<f64>,
    /// Conservative expected gross move for this exact strategy setup, before costs.
    /// The closed-trade learner produces a *net* edge (its outcomes are
    /// realized net returns); `apply_learner_edge` converts it to the
    /// gross-equivalent stored here (net LCB + measured round-trip
    /// cost, capped at 1.0) so the stage-5 comparison
    /// `gross > cost + buffer` is exactly `net_lcb > buffer` and the
    /// cost is never subtracted twice.
    pub expected_gross_edge_fraction: Option<f64>,
    /// Additional net edge buffer required after all-in costs (model uncertainty).
    pub minimum_net_edge_fraction: Option<f64>,
    pub estimated_entry_impact_pct: Option<f64>,
    pub estimated_exit_impact_pct: Option<f64>,
    pub assessment_state: ExecutionAssessmentState,
    pub assessment_unknown_components: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct AccountRisk {
    pub equity_sol: f64,
    pub risk_fraction: f64,
    pub stop_distance_fraction: f64,
    pub max_position_sol: f64,
    pub current_exposure_sol: f64,
    pub max_exposure_sol: f64,
    pub daily_loss_fraction: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct OnchainGraphEvidence {
    pub edge_count: u64,
    pub connected_wallets: u64,
    pub event_count: u64,
    pub evidence_count: u64,
    pub provider_confirmed_evidence_count: u64,
    pub provider_agreement_coverage_pct: Option<f64>,
    pub relation_types: u64,
    pub latest_event_age_ms: Option<u64>,
}

/// Confirmed dual-provider Pump TradeEvent state attached for audit/context only.
/// Strategy gates intentionally do not consume this observation as a quote or authorization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurveMirrorObservation {
    pub source: String,
    pub mint: String,
    pub signature: String,
    pub slot: u64,
    pub transaction_index: u64,
    pub event_index: u32,
    pub current_feed_slot: Option<u64>,
    pub age_slots: Option<u64>,
    pub provider_agreement_count: u8,
    pub confirmed: bool,
    pub virtual_sol_reserves: u64,
    pub virtual_token_reserves: u64,
    pub real_sol_reserves: u64,
    pub real_token_reserves: u64,
    pub fee_basis_points: u64,
    pub creator_fee_basis_points: u64,
    pub observed_events: u64,
    pub recorded_at_ms: u64,
    /// Always false until transaction simulation and exact account-delta validation exist.
    pub execution_ready: bool,
    pub indicative_only: bool,
}

#[derive(Clone, Debug)]
pub struct StrategyInput {
    pub snapshot: TokenSnapshot,
    /// Direct wallet/token graph evidence; absence or staleness prevents entry review.
    pub onchain_graph: OnchainGraphEvidence,
    pub behaviour: LaunchBehaviour,
    /// Full token-control, creator/related-wallet selling and market-exit screen.
    pub rugpull: crate::rugpull::RugpullSnapshot,
    pub candles: Vec<Candle>,
    pub execution: ExecutionReadiness,
    pub account: AccountRisk,
    /// Optional profile derived only from fully closed, net-of-cost trades.
    pub strategy_cohort: Option<TraderCohort>,
    /// Optional CurveMirror state for provenance/audit only. The evaluator does
    /// not use it as liquidity, a quote, execution evidence or an entry gate.
    pub curve_mirror_observation: Option<CurveMirrorObservation>,
    /// PAPER calibration mode (D1): when true, stage 5 may pass with an
    /// uncalibrated edge (see `evaluate_entry`). The ledger enforces the
    /// mode and its budgets; this flag is only the daemon's pre-check view
    /// of it. Defaults to false everywhere it is constructed.
    pub calibration_mode_allowed: bool,
}

impl StrategyInput {
    pub fn with_onchain_graph(&self, graph: OnchainGraphEvidence) -> Self {
        let mut updated = self.clone();
        updated.onchain_graph = graph;
        updated
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryAction {
    Reject,
    Watch,
    EnterPaper,
    /// Exploratory paper sample only; never eligible for live execution.
    EnterPaperResearch,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StrategyDecision {
    pub action: EntryAction,
    /// Heuristic ranking score, not a probability or calibrated expected return.
    pub score: u8,
    pub estimated_position_sol: f64,
    pub pattern: Pattern,
    pub reasons: Vec<&'static str>,
    pub stages_passed: u8,
    pub stages_total: u8,
    pub research_mode: bool,
    /// Stage 5 passed only via the PAPER calibration exemption (uncalibrated
    /// edge, measured admissible cost). Always forces research mode; never
    /// implies an edge value — `expected_gross_edge_fraction` stays None.
    pub calibration_mode: bool,
    /// Cohort this decision's entry belongs to (bootstrap lane, P1).
    /// `Normal` for every decision unless the bootstrap lane applied
    /// its labels; the ledger persists it intent -> position -> outcome.
    pub cohort_source: crate::bootstrap::CohortSource,
    /// The single meta-gate exception a bootstrap entry carries
    /// (`bootstrap_no_cohort`); inseparable from the bootstrap cohort
    /// label and always `None` for normal decisions.
    pub edge_exception: Option<&'static str>,
}

fn valid_positive(v: Option<f64>) -> bool {
    v.map(|x| x.is_finite() && x > 0.0).unwrap_or(false)
}

/// Evaluate in strict order: integrity -> token/launch risk -> organic demand
/// -> price structure -> exitability/cost -> account risk -> paper entry.
pub fn evaluate_entry(x: &StrategyInput) -> StrategyDecision {
    let mut reasons = Vec::new();
    let mut stages = 0u8;
    let total = 7u8;
    let mut score = 0i32;
    let mut reject = false;
    let mut watch = false;

    // 1. Data integrity and independent-provider agreement.
    if x.execution.slot_gap_detected || x.behaviour.feed_gap_detected {
        reasons.push("feed_gap_detected");
        reject = true;
    } else if x.snapshot.source_lag_ms > 2_000 {
        reasons.push("stale_market_feed");
        reject = true;
    } else if x.execution.provider_count < 2
        || x.execution.matching_provider_count < 2
        || x.execution.mismatched_provider_count > 0
        || x.execution.provider_agreement_coverage_pct
            .map(|v| !v.is_finite() || v < 100.0 || v > 100.0)
            .unwrap_or(true) {
        reasons.push("independent_provider_agreement_missing");
        watch = true;
    } else {
        stages += 1;
        score += 15;
    }

    // The persistent wallet graph is part of the evidence circuit, not display-only telemetry.
    if x.onchain_graph.evidence_count == 0
        || x.onchain_graph.edge_count == 0
        || x.onchain_graph.connected_wallets == 0
        || x.onchain_graph.provider_confirmed_evidence_count == 0
        || x.onchain_graph.provider_agreement_coverage_pct != Some(100.0)
        || x.onchain_graph.latest_event_age_ms.map(|age| age > 120_000).unwrap_or(true) {
        reasons.push("onchain_wallet_graph_missing_or_stale");
        watch = true;
    }

    // 2. Token controls, concentration, creator behaviour and critical coverage.
    let combined = assess_with_behaviour(&x.snapshot, &x.behaviour);
    if !combined.market.accepted {
        reasons.push("token_market_risk_screen_failed");
        reject = true;
    }
    if !combined.behaviour.eligible_for_paper_review {
        reasons.push("launch_behaviour_screen_failed_or_incomplete");
        reject = true;
    }
    let rugpull = crate::rugpull::assess_rugpull(&x.rugpull);
    if rugpull.block_new_entries {
        reasons.push("rugpull_or_exitability_screen_failed_or_incomplete");
        reject = true;
    }
    if combined.market.accepted && combined.behaviour.eligible_for_paper_review
        && !rugpull.block_new_entries {
        stages += 1;
        score += 20;
    }

    // 3. Demand quality: buyers must be broadening, not just one large buy spike.
    let ratio = x.snapshot.buy_sell_ratio;
    let organic_buyers = x.behaviour.organic_buyers_30s;
    let unique_buyers = x.behaviour.unique_buyers_5m;
    let demand_ok = ratio.map(|v| v.is_finite() && (1.10..=3.0).contains(&v)).unwrap_or(false)
        && organic_buyers.map(|v| v >= 8).unwrap_or(false)
        && unique_buyers.map(|v| v >= 20).unwrap_or(false)
        && x.behaviour.first_block_external_buyers.map(|v| v >= 2).unwrap_or(false)
        && x.behaviour.sniper_wallets_first_3_blocks.map(|v| v <= 3).unwrap_or(false)
        && x.behaviour.wash_trade_suspected == Some(false);
    if demand_ok {
        stages += 1;
        score += 20;
    } else {
        reasons.push("organic_demand_not_confirmed");
        watch = true;
    }

    // 4. Price action: require structure and volume confirmation, not a raw buy spike.
    let pattern = detect_pattern(&x.candles, 5);
    let volume_ratio = crate::market::volume_ratio(&x.candles, 5);
    let price_action_ok = matches!(pattern, Pattern::BullishBreakout | Pattern::BullishPullback)
        && volume_ratio.map(|v| v.is_finite() && v >= 1.2 && v <= 5.0).unwrap_or(false);
    if price_action_ok {
        stages += 1;
        score += 15;
    } else {
        reasons.push("bullish_structure_or_volume_confirmation_missing");
        watch = true;
    }

    // 5. Exitability. A displayed liquidity figure is not a substitute for a fresh,
    // size-specific sell quote and enough depth for the intended position.
    let quote_age_ok = x.execution.sell_quote_age_ms.map(|v| v <= 3_000).unwrap_or(false);
    let depth_ok = x.execution.sell_depth_to_position_ratio
        .map(|v| v.is_finite() && v >= 2.0).unwrap_or(false);
    let impact_ok = x.execution.estimated_entry_impact_pct
        .zip(x.execution.estimated_exit_impact_pct)
        .map(|(a,b)| a.is_finite() && b.is_finite() && a >= 0.0 && b >= 0.0 && a <= 3.0 && b <= 5.0)
        .unwrap_or(false);
    let all_in_cost = x.execution.round_trip_cost_fraction;
    let edge_buffer = x.execution.minimum_net_edge_fraction;
    let gross_edge = x.execution.expected_gross_edge_fraction;
    let cost_measured_ok = all_in_cost
        .map(|cost| cost.is_finite() && (0.0..=0.20).contains(&cost))
        .unwrap_or(false);
    let cost_ok = all_in_cost.zip(edge_buffer).zip(gross_edge)
        .map(|((cost, buffer), edge)| {
            cost.is_finite() && (0.0..=0.20).contains(&cost)
                && buffer.is_finite() && (0.0..=0.10).contains(&buffer)
                && edge.is_finite() && (0.0..=1.0).contains(&edge)
                && edge > cost + buffer
        }).unwrap_or(false);
    // Calibration mode (D1): with no calibrated edge yet, a measured,
    // admissible round-trip cost is enough for stage 5 on a research
    // account. The exemption is recorded on the decision, never an
    // invented edge number, and it can only ever produce
    // EnterPaperResearch (see research_mode below). When the mode is off,
    // or an edge value exists, this path is unreachable.
    let assessment_blocks = x.execution.assessment_state.blocks_entry();
    if assessment_blocks {
        reasons.push("insufficient_execution_evidence");
    }
    let calibration_exempt = !assessment_blocks
        && x.calibration_mode_allowed && gross_edge.is_none() && cost_measured_ok;
    if !assessment_blocks && x.execution.sell_quote_fresh && quote_age_ok && depth_ok && impact_ok && (cost_ok || calibration_exempt) {
        stages += 1;
        score += 15;
        if calibration_exempt {
            reasons.push("calibration_mode_edge_uncalibrated");
        }
    } else {
        reasons.push("exitability_or_net_edge_after_all_in_costs_failed");
        watch = true;
    }

    // 7. Strategy health. A losing/unproven strategy may observe but not open new risk.
    let mut research_mode = match x.strategy_cohort {
        Some(TraderCohort::ConsistentlyProfitable) => { stages += 1; score += 5; false }
        Some(TraderCohort::Losing) => {
            reasons.push("strategy_closed_trade_cohort_losing");
            reject = true;
            false
        }
        Some(TraderCohort::Unproven) | None => {
            reasons.push("strategy_edge_not_yet_proven_research_sample_only");
            stages += 1;
            true
        }
    };
    // A calibration exemption can only ever authorize a research entry:
    // even a ConsistentlyProfitable cohort cannot turn an uncalibrated
    // stage 5 into a non-research EnterPaper.
    if calibration_exempt {
        research_mode = true;
    }

    // 6. Account risk. Reject instead of silently clipping invalid risk parameters.
    let entry = x.candles.last().map(|c| c.close).unwrap_or(f64::NAN);
    let stop = entry * (1.0 - x.account.stop_distance_fraction);
    let account_values = [
        x.account.equity_sol, x.account.risk_fraction, x.account.stop_distance_fraction,
        x.account.max_position_sol, x.account.current_exposure_sol, x.account.max_exposure_sol,
        x.account.daily_loss_fraction, entry,
    ];
    let account_valid = account_values.iter().all(|v| v.is_finite())
        && x.account.equity_sol > 0.0
        && x.account.risk_fraction > 0.0 && x.account.risk_fraction <= 0.01
        && x.account.stop_distance_fraction > 0.0 && x.account.stop_distance_fraction < 0.50
        && x.account.max_position_sol > 0.0
        && x.account.current_exposure_sol >= 0.0
        && x.account.max_exposure_sol > x.account.current_exposure_sol
        && (0.0..0.03).contains(&x.account.daily_loss_fraction)
        && valid_positive(x.execution.round_trip_cost_fraction);
    let effective_risk_fraction = if research_mode {
        x.account.risk_fraction.min(0.001)
    } else { x.account.risk_fraction };
    let size = if account_valid {
        position_size_with_costs(
            x.account.equity_sol, effective_risk_fraction, entry, stop,
            x.execution.round_trip_cost_fraction.unwrap(),
            x.account.max_position_sol, x.account.current_exposure_sol,
            x.account.max_exposure_sol, x.account.daily_loss_fraction,
        )
    } else { 0.0 };
    if size.is_finite() && size > 0.0 {
        stages += 1;
        score += 10;
    } else {
        reasons.push("account_risk_or_position_size_invalid");
        reject = true;
    }

    let action = if reject {
        EntryAction::Reject
    } else if watch || stages < total {
        EntryAction::Watch
    } else if research_mode {
        EntryAction::EnterPaperResearch
    } else {
        EntryAction::EnterPaper
    };
    StrategyDecision {
        action,
        score: score.clamp(0, 100) as u8,
        estimated_position_sol: if matches!(action, EntryAction::EnterPaper | EntryAction::EnterPaperResearch) { size } else { 0.0 },
        pattern,
        reasons,
        stages_passed: stages,
        stages_total: total,
        research_mode,
        calibration_mode: calibration_exempt,
        cohort_source: crate::bootstrap::CohortSource::Normal,
        edge_exception: None,
    }
}

/// Three-valued diagnostic state for an entry gate. UNKNOWN is not a pass:
/// the strategy remains WATCH-only until the missing source is refreshed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateState { Pass, Fail, Unknown }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryGateDiagnostic {
    pub gate: &'static str,
    pub state: GateState,
    pub reason: &'static str,
}

/// Explain the strict entry pipeline without weakening or mutating its decision.
/// Values are classified as UNKNOWN only when required evidence is absent;
/// observed adverse values are FAIL. This is diagnostic output, not authorization.
pub fn diagnose_entry_gates(x: &StrategyInput) -> Vec<EntryGateDiagnostic> {
    let mut out = Vec::with_capacity(12);
    let mut push = |gate, state, reason| out.push(EntryGateDiagnostic { gate, state, reason });

    // Observed disagreement is FAIL even if the second provider is unavailable.
    let provider_state = if x.execution.slot_gap_detected || x.behaviour.feed_gap_detected
        || x.snapshot.source_lag_ms > 2_000 || x.execution.mismatched_provider_count > 0 {
        GateState::Fail
    } else if x.execution.provider_count < 2
        || x.execution.matching_provider_count < 2
        || x.execution.provider_agreement_coverage_pct.is_none() {
        GateState::Unknown
    } else if x.execution.provider_agreement_coverage_pct
        .map(|v| !v.is_finite() || v != 100.0).unwrap_or(false) {
        GateState::Fail
    } else { GateState::Pass };
    push("provider_integrity", provider_state, "dual_provider_quorum_and_slot_continuity");

    let graph_incomplete = x.onchain_graph.evidence_count == 0
        || x.onchain_graph.edge_count == 0 || x.onchain_graph.connected_wallets == 0
        || x.onchain_graph.provider_confirmed_evidence_count == 0
        || x.onchain_graph.provider_agreement_coverage_pct.is_none()
        || x.onchain_graph.latest_event_age_ms.is_none();
    // A zero-row graph is absence of evidence, not observed provider disagreement.
    let graph_has_observations = x.onchain_graph.evidence_count > 0
        || x.onchain_graph.edge_count > 0 || x.onchain_graph.event_count > 0;
    let graph_adverse = graph_has_observations && (
        x.onchain_graph.provider_agreement_coverage_pct
            .map(|v| !v.is_finite() || v != 100.0).unwrap_or(false)
        || x.onchain_graph.latest_event_age_ms.map(|age| age > 120_000).unwrap_or(false)
    );
    let graph_state = if graph_adverse { GateState::Fail }
        else if graph_incomplete { GateState::Unknown }
        else { GateState::Pass };
    push("onchain_graph", graph_state, "fresh_provider_confirmed_wallet_graph");

    let combined = assess_with_behaviour(&x.snapshot, &x.behaviour);
    let rug = crate::rugpull::assess_rugpull(&x.rugpull);
    let market_evidence_complete = x.snapshot.liquidity_sol.is_some()
        && x.snapshot.market_cap_sol.is_some()
        && x.snapshot.mint_authority_active.is_some()
        && x.snapshot.freeze_authority_active.is_some()
        && x.snapshot.top10_holder_pct.is_some()
        && x.snapshot.creator_rug_rate.is_some();
    let launch_evidence_complete = combined.behaviour.data_coverage_pct == 100;
    // The rug-pull screen blocks both observed adverse risk and incomplete
    // evidence. Diagnostics must preserve that distinction: High/Critical is
    // FAIL; incomplete coverage is UNKNOWN (the evaluator still blocks both).
    let rug_adverse = matches!(
        rug.severity,
        crate::rugpull::RugpullSeverity::High | crate::rugpull::RugpullSeverity::Critical
    ) || x.rugpull.market.feed_gap_detected;
    let risk_state = if rug_adverse {
        GateState::Fail
    } else if !market_evidence_complete || !launch_evidence_complete
        || rug.data_coverage_pct < 100 {
        GateState::Unknown
    } else if rug.block_new_entries || !combined.market.accepted
        || !combined.behaviour.eligible_for_paper_review {
        GateState::Fail
    } else { GateState::Pass };
    push("token_and_launch_risk", risk_state, "controls_concentration_creator_and_exit_risk");

    let demand_missing = x.snapshot.buy_sell_ratio.is_none()
        || x.behaviour.organic_buyers_30s.is_none()
        || x.behaviour.unique_buyers_5m.is_none()
        || x.behaviour.first_block_external_buyers.is_none()
        || x.behaviour.sniper_wallets_first_3_blocks.is_none()
        || x.behaviour.wash_trade_suspected.is_none();
    // A known adverse observation must not be hidden by a different missing field.
    let demand_adverse = x.snapshot.buy_sell_ratio
        .map(|v| !v.is_finite() || !(1.10..=3.0).contains(&v)).unwrap_or(false)
        || x.behaviour.organic_buyers_30s.map(|v| v < 8).unwrap_or(false)
        || x.behaviour.unique_buyers_5m.map(|v| v < 20).unwrap_or(false)
        || x.behaviour.first_block_external_buyers.map(|v| v < 2).unwrap_or(false)
        || x.behaviour.sniper_wallets_first_3_blocks.map(|v| v > 3).unwrap_or(false)
        || x.behaviour.wash_trade_suspected == Some(true);
    let demand_state = if demand_adverse { GateState::Fail }
        else if demand_missing { GateState::Unknown }
        else { GateState::Pass };
    push("organic_demand", demand_state, "organic_buyers_first_block_snipers_and_wash");

    let pattern = detect_pattern(&x.candles, 5);
    let volume = crate::market::volume_ratio(&x.candles, 5);
    let price_pass = matches!(pattern, Pattern::BullishBreakout | Pattern::BullishPullback)
        && volume.map(|v| v.is_finite() && (1.2..=5.0).contains(&v)).unwrap_or(false);
    let price_state = if matches!(pattern, Pattern::InvalidData)
        || volume.map(|v| !v.is_finite() || !(1.2..=5.0).contains(&v)).unwrap_or(false) {
        GateState::Fail
    } else if matches!(pattern, Pattern::InsufficientData) || volume.is_none() {
        GateState::Unknown
    } else if price_pass { GateState::Pass } else { GateState::Fail };
    push("price_structure", price_state, "bullish_pattern_and_volume_confirmation");

    let quote_unknown = x.execution.sell_quote_age_ms.is_none()
        || x.execution.sell_depth_to_position_ratio.is_none()
        || x.execution.round_trip_cost_fraction.is_none()
        || x.execution.estimated_entry_impact_pct.is_none()
        || x.execution.estimated_exit_impact_pct.is_none();
    let quote_pass = x.execution.sell_quote_fresh
        && x.execution.sell_quote_age_ms.map(|v| v <= 3_000).unwrap_or(false)
        && x.execution.sell_depth_to_position_ratio.map(|v| v.is_finite() && v >= 2.0).unwrap_or(false)
        && x.execution.round_trip_cost_fraction.map(|v| v.is_finite() && (0.0..=0.20).contains(&v)).unwrap_or(false)
        && x.execution.estimated_entry_impact_pct.zip(x.execution.estimated_exit_impact_pct)
            .map(|(a,b)| a.is_finite() && b.is_finite() && (0.0..=3.0).contains(&a) && (0.0..=5.0).contains(&b)).unwrap_or(false);
    let quote_adverse = x.execution.sell_quote_age_ms.map(|v| v > 3_000).unwrap_or(false)
        || x.execution.sell_depth_to_position_ratio.map(|v| !v.is_finite() || v < 2.0).unwrap_or(false)
        || x.execution.round_trip_cost_fraction.map(|v| !v.is_finite() || !(0.0..=0.20).contains(&v)).unwrap_or(false)
        || x.execution.estimated_entry_impact_pct.map(|v| !v.is_finite() || !(0.0..=3.0).contains(&v)).unwrap_or(false)
        || x.execution.estimated_exit_impact_pct.map(|v| !v.is_finite() || !(0.0..=5.0).contains(&v)).unwrap_or(false)
        || (!x.execution.sell_quote_fresh && x.execution.sell_quote_age_ms.is_some());
    let quote_state = if quote_adverse { GateState::Fail }
        else if quote_unknown { GateState::Unknown }
        else if quote_pass { GateState::Pass }
        else { GateState::Fail };
    push("exitability_and_cost", quote_state, "fresh_size_specific_sell_quote_depth_impact_and_all_in_cost");

    let edge_state = match (x.execution.expected_gross_edge_fraction, x.execution.round_trip_cost_fraction,
        x.execution.minimum_net_edge_fraction) {
        (Some(edge), Some(cost), Some(buffer)) if edge.is_finite() && cost.is_finite() && buffer.is_finite() =>
            if edge > cost + buffer { GateState::Pass } else { GateState::Fail },
        // Calibration mode can permit a separately labelled research observation,
        // but an unmeasured edge is never reported as PASS.
        _ => GateState::Unknown,
    };
    push("net_edge", edge_state, "measured_gross_edge_must_exceed_all_in_cost_plus_buffer");

    let cohort_state = match x.strategy_cohort {
        Some(TraderCohort::ConsistentlyProfitable) => GateState::Pass,
        Some(TraderCohort::Losing) => GateState::Fail,
        Some(TraderCohort::Unproven) | None => GateState::Unknown,
    };
    push("closed_trade_cohort", cohort_state, "only_reconciled_closed_trade_cohort_can_prove_edge");

    let account_state = if !x.account.equity_sol.is_finite() || x.account.equity_sol <= 0.0
        || !x.account.risk_fraction.is_finite() || x.account.risk_fraction <= 0.0
        || x.account.risk_fraction > 0.01 || !x.account.stop_distance_fraction.is_finite()
        || x.account.stop_distance_fraction <= 0.0 || x.account.stop_distance_fraction >= 0.50
        || !x.account.max_position_sol.is_finite() || x.account.max_position_sol <= 0.0
        || !x.account.current_exposure_sol.is_finite() || !x.account.max_exposure_sol.is_finite()
        || x.account.current_exposure_sol < 0.0 || x.account.max_exposure_sol <= x.account.current_exposure_sol
        || !x.account.daily_loss_fraction.is_finite() || !(0.0..0.03).contains(&x.account.daily_loss_fraction) {
        GateState::Fail
    } else { GateState::Pass };
    push("account_risk", account_state, "risk_budget_stop_distance_and_exposure_limits");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::behavior::TraderCohort;

    fn safe_rugpull() -> crate::rugpull::RugpullSnapshot {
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

    fn fixture() -> StrategyInput {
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
            rugpull:safe_rugpull(),
            candles,
            execution:ExecutionReadiness{provider_count:2,matching_provider_count:2,mismatched_provider_count:0,
                provider_agreement_coverage_pct:Some(100.0),slot_gap_detected:false,sell_quote_fresh:true,sell_quote_age_ms:Some(500),
                sell_depth_to_position_ratio:Some(3.0),round_trip_cost_fraction:Some(0.02),expected_gross_edge_fraction:Some(0.05),minimum_net_edge_fraction:Some(0.005),
                estimated_entry_impact_pct:Some(1.0),estimated_exit_impact_pct:Some(2.0),assessment_state:crate::strategy::ExecutionAssessmentState::Executable,assessment_unknown_components:Vec::new()},
            account:AccountRisk{equity_sol:10.0,risk_fraction:0.005,stop_distance_fraction:0.15,
                max_position_sol:0.25,current_exposure_sol:0.0,max_exposure_sol:1.0,daily_loss_fraction:0.0},
            strategy_cohort:Some(TraderCohort::ConsistentlyProfitable),
            curve_mirror_observation: None,
            calibration_mode_allowed:false,
        }
    }

    #[test] fn missing_or_stale_onchain_graph_blocks_entry() {
        let mut x = fixture();
        x.onchain_graph.evidence_count = 0;
        let decision = evaluate_entry(&x);
        assert_eq!(decision.action, EntryAction::Watch);
        assert!(decision.reasons.contains(&"onchain_wallet_graph_missing_or_stale"));
        let mut stale = fixture();
        stale.onchain_graph.latest_event_age_ms = Some(120_001);
        let decision = evaluate_entry(&stale);
        assert_eq!(decision.action, EntryAction::Watch);
        assert!(decision.reasons.contains(&"onchain_wallet_graph_missing_or_stale"));
    }

    #[test] fn graph_without_dual_provider_confirmation_never_enters() {
        let mut single_provider = fixture();
        single_provider.onchain_graph.provider_confirmed_evidence_count = 0;
        single_provider.onchain_graph.provider_agreement_coverage_pct = Some(0.0);
        let decision = evaluate_entry(&single_provider);
        assert_eq!(decision.action, EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
        assert!(decision.reasons.contains(&"onchain_wallet_graph_missing_or_stale"));

        let mut partial = fixture();
        partial.onchain_graph.provider_agreement_coverage_pct = Some(99.9);
        let decision = evaluate_entry(&partial);
        assert_eq!(decision.action, EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
    }

    #[test] fn complete_evidence_can_only_authorize_paper_entry() {
        let d=evaluate_entry(&fixture());
        assert_eq!(d.action,EntryAction::EnterPaper);
        assert!(!d.research_mode);
        assert!(d.estimated_position_sol>0.0 && d.estimated_position_sol<=0.25);
        assert_eq!(d.stages_passed,7);
    }
    #[test] fn missing_provider_agreement_never_enters() {
        let mut x=fixture(); x.execution.provider_count=1;
        let d=evaluate_entry(&x); assert_eq!(d.action,EntryAction::Watch);
        assert_eq!(d.estimated_position_sol,0.0);
    }
    #[test] fn partial_provider_agreement_coverage_never_enters() {
        let mut x=fixture(); x.execution.provider_agreement_coverage_pct=Some(99.9);
        let d=evaluate_entry(&x); assert_eq!(d.action,EntryAction::Watch);
        assert_eq!(d.estimated_position_sol,0.0);
    }
    #[test] fn provider_disagreement_blocks_new_entry() {
        let mut x=fixture(); x.execution.mismatched_provider_count=1;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Watch);
    }
    #[test] fn feed_gap_rejects_candidate() {
        let mut x=fixture(); x.execution.slot_gap_detected=true;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn creator_fast_sell_rejects_candidate() {
        let mut x=fixture(); x.behaviour.creator_sold_within_60s=Some(true);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn related_wallet_dump_rejects_candidate() {
        let mut x=fixture();x.rugpull.ownership.related_wallet_sold_supply_pct_5m=Some(12.0);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn liquidity_removal_rejects_candidate() {
        let mut x=fixture();x.rugpull.market.liquidity_now_quote=Some(50.0);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn missing_token2022_control_data_rejects_candidate() {
        let mut x=fixture();x.rugpull.controls.permanent_delegate=None;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn suspected_wash_trading_cannot_enter() {
        let mut x=fixture(); x.behaviour.wash_trade_suspected=Some(true);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn weak_unique_buyers_remains_watch_only() {
        let mut x=fixture(); x.behaviour.unique_buyers_5m=Some(5);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Watch);
    }
    #[test] fn stale_sell_quote_prevents_entry() {
        let mut x=fixture(); x.execution.sell_quote_fresh=false;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Watch);
    }
    #[test] fn high_exit_impact_prevents_entry() {
        let mut x=fixture(); x.execution.estimated_exit_impact_pct=Some(12.0);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Watch);
    }
    #[test] fn losing_strategy_is_rejected() {
        let mut x=fixture(); x.strategy_cohort=Some(TraderCohort::Losing);
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn unproven_strategy_generates_only_small_research_paper_sample() {
        let mut x=fixture(); x.strategy_cohort=Some(TraderCohort::Unproven);
        let d=evaluate_entry(&x);
        assert_eq!(d.action,EntryAction::EnterPaperResearch);
        assert!(d.research_mode);
        assert!(d.estimated_position_sol*(0.15+0.02)<=10.0*0.001+1e-9);
    }
    #[test] fn account_risk_over_one_percent_rejects() {
        let mut x=fixture(); x.account.risk_fraction=0.02;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    #[test] fn bullish_pattern_without_volume_is_watch_only() {
        let mut x=fixture(); x.candles.last_mut().unwrap().volume=11.0;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Watch);
    }
    #[test] fn missing_critical_launch_fields_reject() {
        let mut x=fixture(); x.behaviour.creator_bundle_supply_pct=None;
        assert_eq!(evaluate_entry(&x).action,EntryAction::Reject);
    }
    // PAPER calibration mode (D1): stage 5 passes on a measured, admissible
    // cost with no calibrated edge — research-only, labelled, never by
    // inventing an edge value.
    #[test] fn calibration_mode_allows_entry_with_uncalibrated_edge() {
        let mut x=fixture();
        x.execution.expected_gross_edge_fraction=None;
        x.calibration_mode_allowed=true;
        let d=evaluate_entry(&x);
        assert_eq!(d.action,EntryAction::EnterPaperResearch);
        assert!(d.research_mode);
        assert!(d.calibration_mode);
        assert!(d.reasons.contains(&"calibration_mode_edge_uncalibrated"));
        assert_eq!(d.stages_passed, d.stages_total);
    }
    #[test] fn uncalibrated_edge_without_calibration_mode_is_watch_only() {
        let mut x=fixture();
        x.execution.expected_gross_edge_fraction=None;
        let d=evaluate_entry(&x);
        assert_eq!(d.action,EntryAction::Watch);
        assert!(!d.calibration_mode);
        assert!(d.reasons.contains(&"exitability_or_net_edge_after_all_in_costs_failed"));
    }
    #[test] fn calibration_mode_does_not_bypass_cost_ceiling() {
        let mut x=fixture();
        x.execution.expected_gross_edge_fraction=None;
        x.execution.round_trip_cost_fraction=Some(0.25);
        x.calibration_mode_allowed=true;
        let d=evaluate_entry(&x);
        assert_eq!(d.action,EntryAction::Watch);
        assert!(!d.calibration_mode);
    }
    #[test] fn calibration_mode_never_produces_non_research_entry() {
        // Even a ConsistentlyProfitable cohort cannot turn an uncalibrated
        // stage 5 into EnterPaper; the fixture already has that cohort.
        let mut x=fixture();
        x.execution.expected_gross_edge_fraction=None;
        x.calibration_mode_allowed=true;
        let d=evaluate_entry(&x);
        assert_ne!(d.action,EntryAction::EnterPaper);
        assert!(d.research_mode);
    }
    #[test] fn calibration_mode_ignored_when_edge_is_calibrated() {
        let mut x=fixture();
        x.calibration_mode_allowed=true;
        let d=evaluate_entry(&x);
        assert_eq!(d.action,EntryAction::EnterPaper);
        assert!(!d.calibration_mode);
        assert!(!d.reasons.contains(&"calibration_mode_edge_uncalibrated"));
    }
    #[test]
    fn incomplete_rugpull_evidence_is_unknown_not_an_observed_failure() {
        let mut input = fixture();
        input.rugpull.ownership.top10_holder_pct = None;
        let gate = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "token_and_launch_risk").unwrap();
        assert_eq!(gate.state, GateState::Unknown);
        // The actual strategy boundary remains fail-closed through the builder's
        // missing-evidence list; this diagnostic never authorizes an entry.
    }

    #[test]
    fn observed_critical_creator_sell_is_a_risk_failure() {
        let mut input = fixture();
        input.rugpull.ownership.creator_sold_supply_pct_60s = Some(12.0);
        let gate = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "token_and_launch_risk").unwrap();
        assert_eq!(gate.state, GateState::Fail);
    }

    #[test]
    fn gate_diagnostics_distinguish_unknown_from_observed_failure() {
        let mut missing = fixture();
        missing.behaviour.wash_trade_suspected = None;
        let gates = diagnose_entry_gates(&missing);
        let demand = gates.iter().find(|gate| gate.gate == "organic_demand").unwrap();
        assert_eq!(demand.state, GateState::Unknown);

        let mut adverse = fixture();
        adverse.behaviour.wash_trade_suspected = Some(true);
        let gates = diagnose_entry_gates(&adverse);
        let demand = gates.iter().find(|gate| gate.gate == "organic_demand").unwrap();
        assert_eq!(demand.state, GateState::Fail);
    }

    #[test]
    fn gate_diagnostics_keep_missing_execution_quote_unknown() {
        let mut input = fixture();
        input.execution.sell_quote_age_ms = None;
        input.execution.sell_quote_fresh = false;
        let gates = diagnose_entry_gates(&input);
        let quote = gates.iter().find(|gate| gate.gate == "exitability_and_cost").unwrap();
        assert_eq!(quote.state, GateState::Unknown);
        assert_eq!(evaluate_entry(&input).action, EntryAction::Watch);
    }

    #[test]
    fn curve_mirror_observation_is_provenance_only_and_cannot_change_entry_decision() {
        let mut baseline = fixture();
        let expected = evaluate_entry(&baseline);
        baseline.curve_mirror_observation = Some(CurveMirrorObservation {
            source: "confirmed_dual_provider_trade_event_journal".into(),
            mint: "11111111111111111111111111111111".into(),
            signature: "11111111111111111111111111111111".into(),
            slot: 100,
            transaction_index: 2,
            event_index: 1,
            current_feed_slot: Some(101),
            age_slots: Some(1),
            provider_agreement_count: 2,
            confirmed: true,
            virtual_sol_reserves: 1,
            virtual_token_reserves: 1,
            real_sol_reserves: 1,
            real_token_reserves: 1,
            fee_basis_points: 10_000,
            creator_fee_basis_points: 0,
            observed_events: 1,
            recorded_at_ms: 1,
            execution_ready: false,
            indicative_only: true,
        });
        assert_eq!(evaluate_entry(&baseline), expected);
    }

    #[test]
    fn risk_diagnostics_do_not_label_missing_market_or_launch_data_as_failure() {
        let mut missing_market = fixture();
        missing_market.snapshot.top10_holder_pct = None;
        let gates = diagnose_entry_gates(&missing_market);
        assert_eq!(gates.iter().find(|gate| gate.gate == "token_and_launch_risk").unwrap().state, GateState::Unknown);

        let mut missing_launch = fixture();
        missing_launch.behaviour.first_block_external_buyers = None;
        let gates = diagnose_entry_gates(&missing_launch);
        assert_eq!(gates.iter().find(|gate| gate.gate == "token_and_launch_risk").unwrap().state, GateState::Unknown);

        let mut adverse = fixture();
        adverse.behaviour.creator_sold_within_60s = Some(true);
        let gates = diagnose_entry_gates(&adverse);
        assert_eq!(gates.iter().find(|gate| gate.gate == "token_and_launch_risk").unwrap().state, GateState::Fail);
    }

    #[test]
    fn gate_diagnostics_never_promote_missing_or_unproven_cohort_to_pass() {
        let mut input = fixture();
        input.strategy_cohort = None;
        let cohort = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "closed_trade_cohort").unwrap();
        assert_eq!(cohort.state, GateState::Unknown);

        input.strategy_cohort = Some(TraderCohort::Unproven);
        let cohort = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "closed_trade_cohort").unwrap();
        assert_eq!(cohort.state, GateState::Unknown);
    }


    #[test]
    fn gate_diagnostics_classify_zero_provider_coverage_without_a_quorum_as_unknown() {
        let mut input = fixture();
        input.execution.provider_count = 1;
        input.execution.matching_provider_count = 1;
        input.execution.provider_agreement_coverage_pct = Some(0.0);
        let provider = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "provider_integrity").unwrap();
        assert_eq!(provider.state, GateState::Unknown);
    }


    #[test]
    fn gate_diagnostics_classify_empty_graph_as_unknown_not_provider_failure() {
        let mut input = fixture();
        input.onchain_graph.edge_count = 0;
        input.onchain_graph.event_count = 0;
        input.onchain_graph.evidence_count = 0;
        input.onchain_graph.connected_wallets = 0;
        input.onchain_graph.provider_confirmed_evidence_count = 0;
        input.onchain_graph.provider_agreement_coverage_pct = Some(0.0);
        input.onchain_graph.latest_event_age_ms = None;
        let graph = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "onchain_graph").unwrap();
        assert_eq!(graph.state, GateState::Unknown);
    }


    #[test]
    fn gate_diagnostics_preserve_observed_failure_when_other_demand_evidence_is_missing() {
        let mut input = fixture();
        input.behaviour.wash_trade_suspected = Some(true);
        input.behaviour.first_block_external_buyers = None;
        let demand = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "organic_demand").unwrap();
        assert_eq!(demand.state, GateState::Fail);
    }


    #[test]
    fn gate_diagnostics_report_provider_disagreement_as_failure_even_with_one_provider() {
        let mut input = fixture();
        input.execution.provider_count = 1;
        input.execution.mismatched_provider_count = 1;
        let provider = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "provider_integrity").unwrap();
        assert_eq!(provider.state, GateState::Fail);
    }


    #[test]
    fn gate_diagnostics_do_not_mark_calibration_mode_as_measured_edge() {
        let mut input = fixture();
        input.execution.expected_gross_edge_fraction = None;
        input.calibration_mode_allowed = true;
        let edge = diagnose_entry_gates(&input).into_iter()
            .find(|gate| gate.gate == "net_edge").unwrap();
        assert_eq!(edge.state, GateState::Unknown);
    }


    #[test]
    fn observed_rug_risk_remains_failure_when_other_risk_evidence_is_missing() {
        let mut input = fixture();
        input.snapshot.top10_holder_pct = None;
        input.rugpull.ownership.creator_sold_supply_pct_60s = Some(10.0);
        let gates = diagnose_entry_gates(&input);
        assert_eq!(
            gates.iter().find(|gate| gate.gate == "token_and_launch_risk").unwrap().state,
            GateState::Fail
        );
    }


}
