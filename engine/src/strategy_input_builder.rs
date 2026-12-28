//! Strict assembly boundary for automatically sourced StrategyInput components.
//! This module does not invent defaults: missing source objects fail construction,
//! while incomplete fields inside supplied observations are surfaced as explicit gates.
use crate::behavior::{assess_launch_behaviour, LaunchBehaviour, TraderCohort};
use crate::market::Candle;
use crate::rugpull::{assess_rugpull, RugpullSnapshot};
use crate::strategy::{
    evaluate_entry, AccountRisk, EntryAction, ExecutionReadiness,
    OnchainGraphEvidence, StrategyDecision, StrategyInput,
};
use crate::TokenSnapshot;
use crate::market::Pattern;

#[derive(Clone, Debug, Default)]
pub struct StrategyInputParts {
    pub snapshot: Option<TokenSnapshot>,
    pub onchain_graph: Option<OnchainGraphEvidence>,
    pub behaviour: Option<LaunchBehaviour>,
    pub rugpull: Option<RugpullSnapshot>,
    pub candles: Option<Vec<Candle>>,
    pub execution: Option<ExecutionReadiness>,
    pub account: Option<AccountRisk>,
    pub strategy_cohort: Option<TraderCohort>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvidenceProvenance {
    pub source: String,
    pub observed_at_ms: u64,
    pub field_path: String,
    pub slot: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateEvidenceProvenance {
    pub component: &'static str,
    pub status: &'static str,
    pub source: Option<String>,
    pub observed_at_ms: Option<u64>,
    pub age_ms: Option<u64>,
    pub field_path: Option<String>,
    pub slot: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct StrategyInputBuild {
    pub input: StrategyInput,
    /// Explicit blockers discovered while validating the assembled evidence.
    /// A non-empty list means the input is diagnostic/WATCH-only.
    pub missing_evidence: Vec<&'static str>,
    pub evidence_generated_at_ms: u64,
    pub provenance: Vec<EvidenceProvenance>,
}

impl StrategyInputBuild {
    /// Per-gate component mapping. Missing source metadata stays explicit.
    pub fn gate_provenance(&self, gate: &str, now_ms: u64) -> Vec<GateEvidenceProvenance> {
        let components: &[&'static str] = match gate {
            "provider_integrity" => &["execution_readiness", "launch_behaviour", "token_snapshot"],
            "onchain_graph" => &["onchain_graph"],
            "token_and_launch_risk" => &["token_snapshot", "launch_behaviour", "token_control_and_ownership_risk"],
            "organic_demand" => &["token_snapshot", "launch_behaviour"],
            "price_structure" => &["ohlcv_history"],
            "exitability_and_cost" | "net_edge" => &["execution_readiness"],
            "closed_trade_cohort" => &["strategy_cohort"],
            "account_risk" => &["account_risk_snapshot"],
            _ => &[],
        };
        let mut out = Vec::new();
        for component in components {
            let matching: Vec<_> = self.provenance.iter()
                .filter(|record| record.field_path == *component).collect();
            if matching.is_empty() {
                out.push(GateEvidenceProvenance {
                    component, status: "missing", source: None, observed_at_ms: None,
                    age_ms: None, field_path: None, slot: None,
                });
            } else {
                for record in matching {
                    let future = record.observed_at_ms > now_ms;
                    out.push(GateEvidenceProvenance {
                        component,
                        status: if future { "future_observation" } else { "present" },
                        source: Some(record.source.clone()),
                        observed_at_ms: Some(record.observed_at_ms),
                        age_ms: if future { None } else { Some(now_ms.saturating_sub(record.observed_at_ms)) },
                        field_path: Some(record.field_path.clone()),
                        slot: record.slot,
                    });
                }
            }
        }
        out
    }

    /// The only supported evaluation entry point for assembled inputs.
    /// Any missing source evidence forces WATCH and prevents paper entry evaluation.
    pub fn evaluate(&self) -> StrategyDecision {
        if !self.missing_evidence.is_empty() {
            return StrategyDecision {
                action: EntryAction::Watch,
                score: 0,
                estimated_position_sol: 0.0,
                pattern: Pattern::InsufficientData,
                reasons: self.missing_evidence.clone(),
                stages_passed: 0,
                stages_total: 7,
                research_mode: false,
                calibration_mode: false,
                cohort_source: crate::bootstrap::CohortSource::Normal,
                edge_exception: None,
            };
        }
        evaluate_entry(&self.input)
    }
    /// Refresh the rugpull screen's sell-quote fields from a fresh,
    /// decision-boundary sell quote (see rugpull::refresh_sell_quote_from_fresh_quote)
    /// and drop the rugpull missing-evidence entry when the refreshed screen passes.
    /// Every other missing-evidence entry is untouched: a still-stale execution
    /// quote or uncalibrated edge keeps the build WATCH-only, as designed.
    /// Returns true when the rugpull entry was cleared.
    pub fn refresh_rugpull_sell_quote(
        &mut self,
        sell_output_lamports: u64,
        age_ms: u64,
        sell_price_impact_pct: f64,
    ) -> bool {
        self.refresh_rugpull_sell_quote_tuple(
            sell_output_lamports, age_ms, sell_price_impact_pct, None)
    }

    /// Tuple variant: also re-measures rugpull sell depth from the
    /// fresh quote's reserves (2026-12-19).
    pub fn refresh_rugpull_sell_quote_tuple(
        &mut self,
        sell_output_lamports: u64,
        age_ms: u64,
        sell_price_impact_pct: f64,
        sell_depth_to_position_ratio: Option<f64>,
    ) -> bool {
        if !crate::rugpull::refresh_sell_quote_tuple(
            &mut self.input.rugpull,
            sell_output_lamports,
            age_ms,
            sell_price_impact_pct,
            sell_depth_to_position_ratio,
        ) {
            return false;
        }
        if assess_rugpull(&self.input.rugpull).block_new_entries {
            return false;
        }
        let before = self.missing_evidence.len();
        self.missing_evidence
            .retain(|entry| *entry != "complete_token_control_ownership_and_exit_risk");
        self.missing_evidence.len() < before
    }

    /// Refresh the execution sell-quote freshness from a fresh,
    /// decision-boundary sell quote — the round-trip quote fetched for the
    /// entry itself — and drop the stale-execution-quote missing-evidence
    /// entry when the refreshed execution evidence passes. Only the age
    /// and freshness are re-measured: depth, costs and impacts still come
    /// from the envelope's route quote for the same size. Without this the
    /// build keeps the stale-execution-quote blocker even though the entry
    /// economics were just assessed on a fresh quote, so no entry could
    /// ever be evaluated. A still-stale quote, insufficient depth or
    /// invalid costs keep the build WATCH-only. Returns true when the
    /// execution entry was cleared.
    pub fn refresh_execution_sell_quote(&mut self, age_ms: u64) -> bool {
        self.refresh_execution_fresh_quote(age_ms, None, None, None, None)
    }

    /// Full-tuple execution refresh (2026-12-19): depth, all-in cost
    /// and both impacts are replaced from the fresh quote's own
    /// reserves when supplied, instead of judging the envelope's
    /// older values against the fresh age. The same completeness
    /// bars judge the result; invalid tuple values fail closed by
    /// leaving the blocker in place.
    pub fn refresh_execution_fresh_quote(
        &mut self,
        age_ms: u64,
        sell_depth_to_position_ratio: Option<f64>,
        round_trip_cost_fraction: Option<f64>,
        estimated_entry_impact_pct: Option<f64>,
        estimated_exit_impact_pct: Option<f64>,
    ) -> bool {
        self.input.execution.sell_quote_fresh = age_ms <= 3_000;
        self.input.execution.sell_quote_age_ms = Some(age_ms);
        if sell_depth_to_position_ratio.is_some() {
            self.input.execution.sell_depth_to_position_ratio =
                sell_depth_to_position_ratio;
        }
        if round_trip_cost_fraction.is_some() {
            self.input.execution.round_trip_cost_fraction =
                round_trip_cost_fraction;
        }
        if estimated_entry_impact_pct.is_some() {
            self.input.execution.estimated_entry_impact_pct =
                estimated_entry_impact_pct;
        }
        if estimated_exit_impact_pct.is_some() {
            self.input.execution.estimated_exit_impact_pct =
                estimated_exit_impact_pct;
        }
        if !execution_evidence_is_complete(&self.input.execution) {
            return false;
        }
        let before = self.missing_evidence.len();
        self.missing_evidence
            .retain(|entry| *entry != "fresh_size_specific_exit_quote_depth_and_all_in_costs");
        self.missing_evidence.len() < before
    }

    /// Apply the PAPER calibration mode to an assembled build (D1): set
    /// the stage-5 exemption flag on the input and drop the
    /// exit-quote/cost missing-evidence entry when the mode allows it and
    /// the calibration execution evidence passes — fresh quote, enough
    /// depth, measured admissible cost, valid impacts, and an uncalibrated
    /// edge. With a calibrated edge this is a no-op: the normal net-edge
    /// condition still applies. Every other missing-evidence entry is
    /// untouched. Returns true when the entry was cleared.
    pub fn apply_calibration_mode(&mut self, allowed: bool) -> bool {
        self.input.calibration_mode_allowed = allowed;
        if !allowed || !execution_evidence_is_complete_for_calibration(&self.input.execution) {
            return false;
        }
        let before = self.missing_evidence.len();
        self.missing_evidence
            .retain(|entry| *entry != "fresh_size_specific_exit_quote_depth_and_all_in_costs");
        self.missing_evidence.len() < before
    }

    /// Apply the learner-produced *net* edge to an assembled build
    /// (brain tanda 2, piece 1): when the closed-trade learner
    /// validates the setup bucket, its HAC 95% lower bound is a net
    /// edge — the learner trains on realized net returns, already
    /// after every cost. The stage-5 gate consumes a gross edge and
    /// requires `gross > cost + buffer`; storing the net bound there
    /// unchanged subtracted the round-trip cost a second time
    /// (2026-12-23 audit), so this converts to the gross-equivalent
    /// `min(net_capped + measured_cost, 1.0)`, making the gate
    /// exactly `net_lcb > buffer`. A net bound above +100% caps at
    /// 1.0 rather than being discarded. The collector never supplies
    /// this value (it stays None by design), so the fill only applies
    /// when the execution evidence has no edge yet and never
    /// overwrites collector evidence. Without a measured, admissible
    /// round-trip cost the conversion cannot be made and nothing is
    /// filled (fail-closed; the calibration exemption remains
    /// available on the uncalibrated edge). Callers must apply this
    /// after the final cost refresh for the decision. A filled edge
    /// that clears the full execution-evidence condition (fresh
    /// quote, depth, admissible cost, valid impacts, net edge above
    /// buffer via `net_edge_clears` on the gross-equivalent) drops
    /// the exit-quote/cost entry; a filled edge that does not clear
    /// it is recorded but leaves the entry in place, and the build
    /// stays WATCH-only. `None` is a no-op. Returns true when the
    /// entry was cleared.
    pub fn apply_learner_edge(&mut self, net_edge: Option<f64>) -> bool {
        let Some(net_edge) = net_edge else { return false; };
        if self.input.execution.expected_gross_edge_fraction.is_some() {
            return false;
        }
        let Some(net_edge) = crate::edge_optimizer::capped_net_edge_lcb(net_edge) else {
            return false;
        };
        let Some(cost) = self.input.execution.round_trip_cost_fraction else {
            return false;
        };
        if !cost.is_finite() || !(0.0..=0.20).contains(&cost) {
            return false;
        }
        self.input.execution.expected_gross_edge_fraction =
            Some((net_edge + cost).min(1.0));
        if !execution_evidence_is_complete(&self.input.execution) {
            return false;
        }
        let before = self.missing_evidence.len();
        self.missing_evidence
            .retain(|entry| *entry != "fresh_size_specific_exit_quote_depth_and_all_in_costs");
        self.missing_evidence.len() < before
    }
}

/// The calibration-mode (D1) execution-evidence condition: the same
/// freshness, depth, cost and impact checks as
/// `execution_evidence_is_complete`, but with the positive-net-edge
/// requirement replaced by "edge uncalibrated, cost measured and
/// admissible". A calibrated edge never takes this path.
fn execution_evidence_is_complete_for_calibration(execution: &ExecutionReadiness) -> bool {
    execution.sell_quote_fresh
        && execution.sell_quote_age_ms.map(|age| age <= 3_000).unwrap_or(false)
        && execution.sell_depth_to_position_ratio.map(|v| v.is_finite() && v >= 2.0).unwrap_or(false)
        && execution.expected_gross_edge_fraction.is_none()
        && execution.round_trip_cost_fraction
            .map(|v| v.is_finite() && (0.0..=0.20).contains(&v)).unwrap_or(false)
        && execution.estimated_entry_impact_pct
            .map(|v| v.is_finite() && (0.0..=3.0).contains(&v)).unwrap_or(false)
        && execution.estimated_exit_impact_pct
            .map(|v| v.is_finite() && (0.0..=5.0).contains(&v)).unwrap_or(false)
}

/// The full execution-evidence condition: a fresh size-specific exit
/// quote with enough depth and valid all-in costs. Shared by the build
/// and by the decision-boundary refresh so both judge the same gate.
fn execution_evidence_is_complete(execution: &ExecutionReadiness) -> bool {
    execution.sell_quote_fresh
        && execution.sell_quote_age_ms.map(|age| age <= 3_000).unwrap_or(false)
        && execution.sell_depth_to_position_ratio.map(|v| v.is_finite() && v >= 2.0).unwrap_or(false)
        && execution_evidence_is_valid(execution)
}

fn execution_evidence_is_valid(execution: &ExecutionReadiness) -> bool {
    let cost = execution.round_trip_cost_fraction;
    let gross = execution.expected_gross_edge_fraction;
    let buffer = execution.minimum_net_edge_fraction;
    let all_in_cost_valid = cost.map(|v| v.is_finite() && (0.0..=0.20).contains(&v)).unwrap_or(false)
        && gross.map(|v| v.is_finite() && (0.0..=1.0).contains(&v)).unwrap_or(false)
        && buffer.map(|v| v.is_finite() && (0.0..=0.10).contains(&v)).unwrap_or(false);
    let impact_valid = execution.estimated_entry_impact_pct
        .map(|v| v.is_finite() && (0.0..=3.0).contains(&v)).unwrap_or(false)
        && execution.estimated_exit_impact_pct
            .map(|v| v.is_finite() && (0.0..=5.0).contains(&v)).unwrap_or(false);
    let positive_net_edge = match (cost, gross, buffer) {
        (Some(cost), Some(gross), Some(buffer)) =>
            crate::cost_model::net_edge_clears(gross, cost, buffer),
        _ => false,
    };
    all_in_cost_valid && impact_valid && positive_net_edge
}

pub fn build_strategy_input(parts: StrategyInputParts, now_ms: u64)
    -> Result<StrategyInputBuild, Vec<&'static str>>
{
    let mut missing_components = Vec::new();
    if parts.snapshot.is_none() { missing_components.push("token_snapshot"); }
    if parts.onchain_graph.is_none() { missing_components.push("onchain_graph"); }
    if parts.behaviour.is_none() { missing_components.push("launch_behaviour"); }
    if parts.rugpull.is_none() { missing_components.push("token_control_and_ownership_risk"); }
    if parts.candles.is_none() { missing_components.push("ohlcv_history"); }
    if parts.execution.is_none() { missing_components.push("execution_readiness"); }
    if parts.account.is_none() { missing_components.push("account_risk_snapshot"); }
    if !missing_components.is_empty() { return Err(missing_components); }

    let snapshot = parts.snapshot.expect("validated snapshot component");
    let onchain_graph = parts.onchain_graph.expect("validated graph component");
    let behaviour = parts.behaviour.expect("validated behaviour component");
    let rugpull = parts.rugpull.expect("validated rugpull component");
    let candles = parts.candles.expect("validated candles component");
    let execution = parts.execution.expect("validated execution component");
    let account = parts.account.expect("validated account component");

    let mut missing_evidence = Vec::new();
    // Cohort evidence must come only from fully closed, reconciled, net-of-cost PAPER trades.
    // Keep an absent cohort visible in the diagnostic build and force WATCH below.
    if parts.strategy_cohort.is_none() {
        missing_evidence.push("closed_trade_strategy_cohort");
    }
    if snapshot.source_lag_ms > 75_000 { missing_evidence.push("fresh_token_snapshot"); }
    if snapshot.liquidity_sol.map(|v| !v.is_finite() || v <= 0.0).unwrap_or(true)
        || snapshot.market_cap_sol.map(|v| !v.is_finite() || v <= 0.0).unwrap_or(true)
        || snapshot.mint_authority_active.is_none()
        || snapshot.freeze_authority_active.is_none()
        || snapshot.top10_holder_pct.is_none()
        || snapshot.creator_rug_rate.is_none() {
        missing_evidence.push("complete_token_snapshot_controls_and_market");
    }
    if onchain_graph.edge_count == 0 || onchain_graph.connected_wallets == 0
        || onchain_graph.event_count == 0 || onchain_graph.evidence_count == 0
        || onchain_graph.provider_confirmed_evidence_count == 0
        || onchain_graph.provider_agreement_coverage_pct != Some(100.0)
        || onchain_graph.latest_event_age_ms.map(|age| age > 120_000).unwrap_or(true) {
        missing_evidence.push("fresh_evidence_backed_onchain_graph");
    }
    if !assess_launch_behaviour(&behaviour).eligible_for_paper_review {
        missing_evidence.push("complete_launch_behaviour_evidence");
    }
    if assess_rugpull(&rugpull).block_new_entries {
        missing_evidence.push("complete_token_control_ownership_and_exit_risk");
    }
    if candles.len() < 35 || candles.iter().any(|c| !c.is_valid()) {
        missing_evidence.push("at_least_35_valid_ohlcv_candles");
    }
    if execution.provider_count < 2 || execution.matching_provider_count < 2
        || execution.mismatched_provider_count != 0
        || execution.provider_agreement_coverage_pct != Some(100.0)
        || execution.slot_gap_detected {
        missing_evidence.push("independent_provider_quorum_and_slot_continuity");
    }
    if !execution_evidence_is_complete(&execution) {
        missing_evidence.push("fresh_size_specific_exit_quote_depth_and_all_in_costs");
    }
    if execution.assessment_state.blocks_entry() {
        // Never cleared by calibration exemption or learner edge:
        // those only retain the exit-quote/cost entry above.
        missing_evidence.push("insufficient_execution_evidence");
    }
    let account_values = [
        account.equity_sol, account.risk_fraction, account.stop_distance_fraction,
        account.max_position_sol, account.current_exposure_sol, account.max_exposure_sol,
        account.daily_loss_fraction,
    ];
    if account_values.iter().any(|v| !v.is_finite())
        || account.equity_sol <= 0.0 || account.risk_fraction <= 0.0
        || account.risk_fraction > 0.01 || account.stop_distance_fraction <= 0.0
        || account.stop_distance_fraction >= 0.50 || account.max_position_sol <= 0.0
        || account.current_exposure_sol < 0.0 || account.max_exposure_sol <= 0.0
        || account.daily_loss_fraction < 0.0 || account.daily_loss_fraction >= 0.03 {
        missing_evidence.push("valid_account_risk_and_daily_loss_snapshot");
    }
    if rugpull.observed_at_ms == 0 || rugpull.observed_at_ms > now_ms
        || now_ms.saturating_sub(rugpull.observed_at_ms) > 120_000 {
        missing_evidence.push("fresh_token_risk_snapshot_timestamp");
    }

    Ok(StrategyInputBuild {
        evidence_generated_at_ms: now_ms,
        provenance: Vec::new(),
        input: StrategyInput {
            snapshot, onchain_graph, behaviour, rugpull, candles, execution, account,
            strategy_cohort: parts.strategy_cohort,
            curve_mirror_observation: None,
            // Calibration mode is never implied by assembly: the daemon sets
            // it explicitly via apply_calibration_mode after reading the
            // ledger's mode row from the calibration payload.
            calibration_mode_allowed: false,
        },
        missing_evidence,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rugpull::{MarketExitRisk, OwnershipRisk, TokenControlRisk};

    fn valid_execution_readiness() -> ExecutionReadiness {
        ExecutionReadiness {
            provider_count: 2, matching_provider_count: 2, mismatched_provider_count: 0,
            provider_agreement_coverage_pct: Some(100.0), slot_gap_detected: false,
            sell_quote_fresh: true, sell_quote_age_ms: Some(100),
            sell_depth_to_position_ratio: Some(3.0),
            round_trip_cost_fraction: Some(0.02),
            expected_gross_edge_fraction: Some(0.08),
            minimum_net_edge_fraction: Some(0.01),
            estimated_entry_impact_pct: Some(0.5),
            estimated_exit_impact_pct: Some(1.0),
            assessment_state: crate::strategy::ExecutionAssessmentState::Executable,
            assessment_unknown_components: Vec::new(),
        }
    }

    #[test]
    fn execution_evidence_rejects_out_of_range_costs_and_impacts() {
        let mut execution = valid_execution_readiness();
        execution.round_trip_cost_fraction = Some(0.25);
        assert!(!execution_evidence_is_valid(&execution));

        execution = valid_execution_readiness();
        execution.estimated_exit_impact_pct = Some(6.0);
        assert!(!execution_evidence_is_valid(&execution));

        execution = valid_execution_readiness();
        execution.estimated_entry_impact_pct = Some(f64::NAN);
        assert!(!execution_evidence_is_valid(&execution));
    }

    #[test]
    fn execution_evidence_requires_positive_net_edge_after_costs_and_buffer() {
        let mut execution = valid_execution_readiness();
        execution.expected_gross_edge_fraction = Some(0.03);
        execution.round_trip_cost_fraction = Some(0.02);
        execution.minimum_net_edge_fraction = Some(0.02);
        assert!(!execution_evidence_is_valid(&execution));
        assert!(execution_evidence_is_valid(&valid_execution_readiness()));
    }

    #[test]
    fn missing_components_are_reported_without_fabricated_defaults() {
        let missing = build_strategy_input(StrategyInputParts::default(), 10_000).unwrap_err();
        assert_eq!(missing, vec![
            "token_snapshot", "onchain_graph", "launch_behaviour",
            "token_control_and_ownership_risk", "ohlcv_history",
            "execution_readiness", "account_risk_snapshot",
        ]);
    }

    #[test]
    fn missing_closed_trade_cohort_is_explicitly_watch_only() {
        let parts = StrategyInputParts {
            snapshot: Some(crate::TokenSnapshot {
                age_seconds: 1, liquidity_sol: None, market_cap_sol: None,
                mint_authority_active: None, freeze_authority_active: None,
                top10_holder_pct: None, creator_rug_rate: None, buy_sell_ratio: None,
                volume_5m_sol: None, volume_1h_sol: None, source_lag_ms: 0,
            }),
            onchain_graph: Some(OnchainGraphEvidence::default()),
            behaviour: Some(LaunchBehaviour {
                age_seconds: 1, feed_gap_detected: false, creator_prior_launches_60m: None,
                creator_sold_within_60s: None, creator_bundle_supply_pct: None,
                first_block_external_buyers: None, sniper_wallets_first_3_blocks: None,
                organic_buyers_30s: None, unique_buyers_5m: None, top10_holder_pct: None,
                sell_depth_to_position_ratio: None, wash_trade_suspected: None, metadata_host: None,
            }),
            rugpull: Some(RugpullSnapshot::default()),
            candles: Some(Vec::new()),
            execution: Some(valid_execution_readiness()),
            account: Some(AccountRisk {
                equity_sol: 10.0, risk_fraction: 0.005, stop_distance_fraction: 0.15,
                max_position_sol: 0.25, current_exposure_sol: 0.0,
                max_exposure_sol: 1.0, daily_loss_fraction: 0.0,
            }),
            strategy_cohort: None,
        };
        let built = build_strategy_input(parts, 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"closed_trade_strategy_cohort"));
        assert_eq!(built.evaluate().action, EntryAction::Watch);
        assert_eq!(built.evaluate().estimated_position_sol, 0.0);
    }

    #[test]
    fn complete_components_with_stale_graph_remain_explicitly_blocked() {
        let parts = StrategyInputParts {
            snapshot: Some(crate::TokenSnapshot {
                age_seconds: 90, liquidity_sol: Some(50.0), market_cap_sol: Some(500.0),
                mint_authority_active: Some(false), freeze_authority_active: Some(false),
                top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
                buy_sell_ratio: Some(1.5), volume_5m_sol: Some(20.0),
                volume_1h_sol: Some(100.0), source_lag_ms: 100,
            }),
            onchain_graph: Some(OnchainGraphEvidence {
                edge_count: 2, connected_wallets: 2, event_count: 4,
                evidence_count: 4, provider_confirmed_evidence_count: 4,
                provider_agreement_coverage_pct: Some(100.0),
                relation_types: 2, latest_event_age_ms: Some(120_001),
            }),
            behaviour: Some(LaunchBehaviour {
                age_seconds: 90, feed_gap_detected: false, creator_prior_launches_60m: None,
                creator_sold_within_60s: None, creator_bundle_supply_pct: None,
                first_block_external_buyers: None, sniper_wallets_first_3_blocks: None,
                organic_buyers_30s: None, unique_buyers_5m: None, top10_holder_pct: None,
                sell_depth_to_position_ratio: None, wash_trade_suspected: None, metadata_host: None,
            }),
            rugpull: Some(RugpullSnapshot { observed_at_ms: 10_001, ..RugpullSnapshot::default() }),
            candles: Some(Vec::new()),
            execution: Some(ExecutionReadiness {
                provider_count: 0, matching_provider_count: 0, mismatched_provider_count: 0,
                provider_agreement_coverage_pct: None, slot_gap_detected: false,
                sell_quote_fresh: false, sell_quote_age_ms: None,
                sell_depth_to_position_ratio: None, round_trip_cost_fraction: None,
                expected_gross_edge_fraction: None, minimum_net_edge_fraction: None,
                estimated_entry_impact_pct: None, estimated_exit_impact_pct: None,
                assessment_state: crate::strategy::ExecutionAssessmentState::InsufficientEvidence,
                assessment_unknown_components: Vec::new(),
            }),
            account: Some(AccountRisk {
                equity_sol: 10.0, risk_fraction: 0.005, stop_distance_fraction: 0.15,
                max_position_sol: 0.25, current_exposure_sol: 0.0,
                max_exposure_sol: 1.0, daily_loss_fraction: 0.0,
            }),
            strategy_cohort: Some(TraderCohort::Unproven),
        };
        let built = build_strategy_input(parts.clone(), 10_000).unwrap();
        assert!(!built.missing_evidence.contains(&"closed_trade_strategy_cohort"));
        assert!(built.missing_evidence.contains(&"fresh_evidence_backed_onchain_graph"));
        assert!(built.missing_evidence.contains(&"complete_launch_behaviour_evidence"));
        assert!(built.missing_evidence.contains(&"complete_token_control_ownership_and_exit_risk"));
        assert!(built.missing_evidence.contains(&"at_least_35_valid_ohlcv_candles"));
        assert!(built.missing_evidence.contains(&"fresh_token_risk_snapshot_timestamp"));
        let decision = built.evaluate();
        assert_eq!(decision.action, EntryAction::Watch);
        assert_eq!(decision.estimated_position_sol, 0.0);
        assert_eq!(decision.stages_passed, 0);

        let mut single_provider = parts;
        let graph = single_provider.onchain_graph.as_mut().unwrap();
        graph.provider_confirmed_evidence_count = 0;
        graph.provider_agreement_coverage_pct = Some(0.0);
        let single_provider = build_strategy_input(single_provider, 10_000).unwrap();
        assert!(single_provider.missing_evidence.contains(&"fresh_evidence_backed_onchain_graph"));
        assert_eq!(single_provider.evaluate().action, EntryAction::Watch);
    }

    fn safe_rugpull_stale_sell_quote() -> RugpullSnapshot {
        RugpullSnapshot {
            observed_at_ms: 9_990,
            controls: TokenControlRisk { mint_authority_active: Some(false), freeze_authority_active: Some(false),
                permanent_delegate: Some(false), transfer_hook_present: Some(false), default_frozen: Some(false),
                non_transferable: Some(false), transfer_fee_pct: Some(0.0), metadata_mutable: Some(false) },
            ownership: OwnershipRisk { creator_sold_supply_pct_60s: Some(0.0), creator_sold_supply_pct_5m: Some(0.0),
                related_wallet_supply_pct: Some(5.0), related_wallet_sold_supply_pct_5m: Some(0.0),
                top1_holder_pct: Some(5.0), top5_holder_pct: Some(20.0), top10_holder_pct: Some(35.0),
                creator_funding_cluster_detected: Some(false) },
            market: MarketExitRisk { liquidity_now_quote: Some(100.0), liquidity_60s_ago_quote: Some(100.0),
                price_drawdown_60s_pct: Some(2.0), organic_buyers_30s: Some(20), wash_trading_suspected: Some(false),
                sell_quote_available: Some(true), sell_quote_age_ms: Some(45_000), sell_price_impact_pct: Some(2.0),
                sell_depth_to_position_ratio: Some(5.0), feed_gap_detected: false },
        }
    }

    fn parts_with_stale_rugpull_sell_quote() -> StrategyInputParts {
        StrategyInputParts {
            snapshot: Some(crate::TokenSnapshot {
                age_seconds: 90, liquidity_sol: Some(50.0), market_cap_sol: Some(500.0),
                mint_authority_active: Some(false), freeze_authority_active: Some(false),
                top10_holder_pct: Some(20.0), creator_rug_rate: Some(0.0),
                buy_sell_ratio: Some(1.5), volume_5m_sol: Some(20.0),
                volume_1h_sol: Some(100.0), source_lag_ms: 100,
            }),
            onchain_graph: Some(OnchainGraphEvidence {
                edge_count: 2, connected_wallets: 2, event_count: 4,
                evidence_count: 4, provider_confirmed_evidence_count: 4,
                provider_agreement_coverage_pct: Some(100.0),
                relation_types: 2, latest_event_age_ms: Some(60_000),
            }),
            behaviour: Some(LaunchBehaviour {
                age_seconds: 90, feed_gap_detected: false, creator_prior_launches_60m: None,
                creator_sold_within_60s: None, creator_bundle_supply_pct: None,
                first_block_external_buyers: None, sniper_wallets_first_3_blocks: None,
                organic_buyers_30s: None, unique_buyers_5m: None, top10_holder_pct: None,
                sell_depth_to_position_ratio: None, wash_trade_suspected: None, metadata_host: None,
            }),
            rugpull: Some(safe_rugpull_stale_sell_quote()),
            candles: Some(Vec::new()),
            execution: Some(valid_execution_readiness()),
            account: Some(AccountRisk {
                equity_sol: 10.0, risk_fraction: 0.005, stop_distance_fraction: 0.15,
                max_position_sol: 0.25, current_exposure_sol: 0.0,
                max_exposure_sol: 1.0, daily_loss_fraction: 0.0,
            }),
            strategy_cohort: Some(TraderCohort::Unproven),
        }
    }

    fn parts_with_stale_execution_sell_quote() -> StrategyInputParts {
        // Same fixture, but the rugpull screen is fresh and only the
        // envelope's execution sell quote is stale (60 s poller quote).
        let mut parts = parts_with_stale_rugpull_sell_quote();
        parts.rugpull.as_mut().unwrap().market.sell_quote_age_ms = Some(200);
        let mut execution = valid_execution_readiness();
        execution.sell_quote_fresh = false;
        execution.sell_quote_age_ms = Some(60_000);
        parts.execution = Some(execution);
        parts
    }

    #[test]
    fn fresh_sell_quote_clears_the_stale_execution_quote_entry() {
        let mut built = build_strategy_input(parts_with_stale_execution_sell_quote(), 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        assert!(!built.input.execution.sell_quote_fresh);
        assert!(built.refresh_execution_sell_quote(200));
        assert!(built.input.execution.sell_quote_fresh);
        assert_eq!(built.input.execution.sell_quote_age_ms, Some(200));
        assert!(!built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // A fresh quote that is already stale is applied but still blocks honestly.
        let mut built = build_strategy_input(parts_with_stale_execution_sell_quote(), 10_000).unwrap();
        assert!(!built.refresh_execution_sell_quote(3_500));
        assert!(!built.input.execution.sell_quote_fresh);
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Fresh age but insufficient depth still blocks: only the age is re-measured.
        let mut parts = parts_with_stale_execution_sell_quote();
        parts.execution.as_mut().unwrap().sell_depth_to_position_ratio = Some(1.0);
        let mut built = build_strategy_input(parts, 10_000).unwrap();
        assert!(!built.refresh_execution_sell_quote(200));
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
    }

    #[test]
    fn fresh_sell_quote_clears_only_the_rugpull_missing_evidence_entry() {
        let mut built = build_strategy_input(parts_with_stale_rugpull_sell_quote(), 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"complete_token_control_ownership_and_exit_risk"));
        assert!(built.refresh_rugpull_sell_quote(1_000_000, 200, 2.0));
        assert!(!built.missing_evidence.contains(&"complete_token_control_ownership_and_exit_risk"));
        // The refresh is scoped to the rugpull screen: other evidence gaps still force WATCH.
        assert!(built.missing_evidence.contains(&"complete_launch_behaviour_evidence"));
        assert!(built.missing_evidence.contains(&"at_least_35_valid_ohlcv_candles"));
        assert_eq!(built.evaluate().action, EntryAction::Watch);
        // An invalid fresh quote leaves the screen (and the entry) untouched.
        let mut built = build_strategy_input(parts_with_stale_rugpull_sell_quote(), 10_000).unwrap();
        assert!(!built.refresh_rugpull_sell_quote(0, 200, 2.0));
        assert!(built.missing_evidence.contains(&"complete_token_control_ownership_and_exit_risk"));
        // A fresh quote that is already stale is applied but still blocks honestly.
        let mut built = build_strategy_input(parts_with_stale_rugpull_sell_quote(), 10_000).unwrap();
        assert!(!built.refresh_rugpull_sell_quote(1_000_000, 2_000, 2.0));
        assert!(built.missing_evidence.contains(&"complete_token_control_ownership_and_exit_risk"));
    }

    // PAPER calibration mode (D1): assembly never implies the mode; the
    // daemon applies it explicitly, and only an uncalibrated edge with a
    // measured, admissible cost clears the exit-quote/cost entry.
    fn parts_with_uncalibrated_edge() -> StrategyInputParts {
        let mut parts = parts_with_stale_execution_sell_quote();
        let mut execution = valid_execution_readiness();
        execution.expected_gross_edge_fraction = None;
        parts.execution = Some(execution);
        parts
    }

    #[test]
    fn calibration_mode_clears_exit_quote_entry_only_with_uncalibrated_edge_and_admissible_cost() {
        let mut built = build_strategy_input(parts_with_uncalibrated_edge(), 10_000).unwrap();
        assert!(!built.input.calibration_mode_allowed);
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        assert!(built.apply_calibration_mode(true));
        assert!(built.input.calibration_mode_allowed);
        assert!(!built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Disabling the mode clears the flag but does not re-add the entry:
        // the build is re-assembled from source on the next poll.
        assert!(!built.apply_calibration_mode(false));
        assert!(!built.input.calibration_mode_allowed);
    }

    #[test]
    fn calibration_mode_does_not_clear_entry_with_calibrated_edge_or_over_ceiling_cost() {
        // Calibrated edge with a stale quote: the entry is present and the
        // exemption does not apply — with a calibrated edge the normal
        // net-edge condition governs, and apply_calibration_mode is a
        // no-op for the entry (only the flag is set).
        let mut built = build_strategy_input(parts_with_stale_execution_sell_quote(), 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        assert!(!built.apply_calibration_mode(true));
        assert!(built.input.calibration_mode_allowed);
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Over-ceiling cost: the exemption never bypasses the cost ceiling.
        let mut parts = parts_with_uncalibrated_edge();
        parts.execution.as_mut().unwrap().round_trip_cost_fraction = Some(0.25);
        let mut built = build_strategy_input(parts, 10_000).unwrap();
        assert!(!built.apply_calibration_mode(true));
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Stale quote: freshness is still required.
        let mut parts = parts_with_uncalibrated_edge();
        parts.execution.as_mut().unwrap().sell_quote_fresh = false;
        parts.execution.as_mut().unwrap().sell_quote_age_ms = Some(60_000);
        let mut built = build_strategy_input(parts, 10_000).unwrap();
        assert!(!built.apply_calibration_mode(true));
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
    }

    // Brain tanda 2, piece 1: the learner-produced net edge fills the
    // uncalibrated execution evidence (converted to gross-equivalent
    // net + cost) and clears the exit-quote/cost entry only when the
    // net edge clears the buffer. Fixture: cost 2%, buffer 1%.
    fn parts_with_uncalibrated_edge_and_fresh_quote() -> StrategyInputParts {
        let mut parts = parts_with_uncalibrated_edge();
        let execution = parts.execution.as_mut().unwrap();
        execution.sell_quote_fresh = true;
        execution.sell_quote_age_ms = Some(200);
        parts
    }

    #[test]
    fn learner_edge_clears_exit_quote_entry_only_when_net_edge_clears() {
        let mut built = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        assert_eq!(built.input.execution.expected_gross_edge_fraction, None);
        // Net edge 5% clears the 1% buffer: stored gross-equivalent
        // is net + cost = 7%, and the entry is dropped.
        assert!(built.apply_learner_edge(Some(0.05)));
        assert!((built.input.execution.expected_gross_edge_fraction.unwrap() - 0.07).abs() < 1e-12);
        assert!(!built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Every other missing-evidence entry is untouched.
        assert!(built.missing_evidence.contains(&"complete_launch_behaviour_evidence"));
        assert!(built.missing_evidence.contains(&"at_least_35_valid_ohlcv_candles"));
    }

    #[test]
    fn sizing_consumes_current_learner_estimate_as_soon_as_bucket_validates() {
        // Accelerated learning verification (2026-12-28): the
        // sizing chain has no manual step and no configuration flag.
        // Sealed outcomes recorded into the learner — exactly what
        // the runtime's per-cycle history refresh does — flip
        // `learner_edge_for` from None to the validated LCB on the
        // same learner state, and the next build for that bucket
        // carries the estimate as its gross edge for sizing.
        use crate::edge_optimizer::{ClosedTradeOutcome, NetEdgeLearner, SetupKey};
        use crate::strategy_runtime::learner_edge_for;
        let key = SetupKey { regime: 2, setup: 17 };
        let mut learner = NetEdgeLearner::default();
        let mut record = |learner: &mut NetEdgeLearner, i: usize| {
            learner.record_closed(ClosedTradeOutcome {
                key,
                position_id: format!("sizing-chain-{i}"),
                net_return_fraction: if i % 2 == 0 { 0.019 } else { 0.021 },
                closed_at_ms: i as u64 + 1,
                manifest_digest: "a".repeat(64),
                cohort_source: crate::bootstrap::CohortSource::Normal,
            }).unwrap();
        };
        for i in 0..29 { record(&mut learner, i); }
        // Below the per-bucket minimum the sizing path sees no edge.
        assert_eq!(learner_edge_for(&learner, key), None);
        for i in 29..40 { record(&mut learner, i); }
        let edge = learner_edge_for(&learner, key)
            .expect("validated bucket must produce an edge on the same state");
        let mut built = build_strategy_input(
            parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(built.apply_learner_edge(Some(edge)));
        // Gross-equivalent = validated net LCB + measured cost (2%).
        assert!((built.input.execution.expected_gross_edge_fraction.unwrap()
            - (edge + 0.02)).abs() < 1e-12);
    }

    #[test]
    fn learner_edge_below_cost_plus_buffer_leaves_entry_in_place() {
        let mut built = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        // Net edge 0.5% does not clear the 1% buffer: recorded as
        // gross-equivalent 2.5%, but the entry stays and the build
        // stays WATCH-only.
        assert!(!built.apply_learner_edge(Some(0.005)));
        assert!((built.input.execution.expected_gross_edge_fraction.unwrap() - 0.025).abs() < 1e-12);
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // A calibrated edge takes the normal path: the calibration
        // exemption no longer applies once an edge value exists.
        assert!(!built.apply_calibration_mode(true));
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
    }

    #[test]
    fn learner_net_edge_is_not_charged_cost_twice() {
        // Regression (2026-12-23): net LCB 1.5% with cost 2% and
        // buffer 1% must clear (net > buffer) even though it is below
        // cost + buffer; the old gross storage double-subtracted cost.
        let mut built = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(built.apply_learner_edge(Some(0.015)));
        assert!((built.input.execution.expected_gross_edge_fraction.unwrap() - 0.035).abs() < 1e-12);
        assert!(!built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        // Net edge exactly at the buffer does not clear (strict >).
        let mut built = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(!built.apply_learner_edge(Some(0.01)));
        assert!(built.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
    }

    #[test]
    fn learner_net_edge_above_one_caps_and_missing_cost_fails_closed() {
        // Net LCB above +100% caps instead of being discarded.
        let mut built = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(built.apply_learner_edge(Some(2.0)));
        assert_eq!(built.input.execution.expected_gross_edge_fraction, Some(1.0));
        // Without a measured cost the net->gross conversion cannot be
        // made: nothing is filled and the edge stays uncalibrated.
        let mut parts = parts_with_uncalibrated_edge_and_fresh_quote();
        parts.execution.as_mut().unwrap().round_trip_cost_fraction = None;
        let mut built = build_strategy_input(parts, 10_000).unwrap();
        assert!(!built.apply_learner_edge(Some(0.05)));
        assert_eq!(built.input.execution.expected_gross_edge_fraction, None);
        // Over-ceiling cost likewise fills nothing.
        let mut parts = parts_with_uncalibrated_edge_and_fresh_quote();
        parts.execution.as_mut().unwrap().round_trip_cost_fraction = Some(0.25);
        let mut built = build_strategy_input(parts, 10_000).unwrap();
        assert!(!built.apply_learner_edge(Some(0.05)));
        assert_eq!(built.input.execution.expected_gross_edge_fraction, None);
    }

    #[test]
    fn learner_edge_never_overwrites_collector_edge_and_none_is_noop() {
        let mut built = build_strategy_input(parts_with_stale_execution_sell_quote(), 10_000).unwrap();
        assert_eq!(built.input.execution.expected_gross_edge_fraction, Some(0.08));
        assert!(!built.apply_learner_edge(Some(0.05)));
        assert_eq!(built.input.execution.expected_gross_edge_fraction, Some(0.08));
        let mut uncalibrated = build_strategy_input(parts_with_uncalibrated_edge_and_fresh_quote(), 10_000).unwrap();
        assert!(!uncalibrated.apply_learner_edge(None));
        assert_eq!(uncalibrated.input.execution.expected_gross_edge_fraction, None);
        assert!(uncalibrated.missing_evidence.contains(&"fresh_size_specific_exit_quote_depth_and_all_in_costs"));
        assert!(!uncalibrated.apply_learner_edge(Some(f64::NAN)));
        assert_eq!(uncalibrated.input.execution.expected_gross_edge_fraction, None);
    }

    #[test]
    fn gate_provenance_is_attributed_without_inventing_missing_sources() {
        let mut built = build_strategy_input(parts_with_stale_execution_sell_quote(), 10_000).unwrap();
        built.provenance = vec![
            EvidenceProvenance {
                source: "rpc_a+rpc_b".into(),
                observed_at_ms: 9_700,
                field_path: "execution_readiness".into(),
                slot: Some(123_456),
            },
        ];
        let evidence = built.gate_provenance("exitability_and_cost", 10_250);
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].component, "execution_readiness");
        assert_eq!(evidence[0].status, "present");
        assert_eq!(evidence[0].source.as_deref(), Some("rpc_a+rpc_b"));
        assert_eq!(evidence[0].observed_at_ms, Some(9_700));
        assert_eq!(evidence[0].age_ms, Some(550));
        assert_eq!(evidence[0].slot, Some(123_456));

        let missing = built.gate_provenance("onchain_graph", 10_250);
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].status, "missing");
        assert_eq!(missing[0].source, None);
        assert_eq!(missing[0].age_ms, None);
        assert_eq!(missing[0].slot, None);
    }

}
