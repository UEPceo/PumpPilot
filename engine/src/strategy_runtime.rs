//! Wires closed-trade net-edge learning into paper entry and adaptive position control.
//! This is an in-process paper runtime adapter; durable learner-history storage is a separate gate.
use crate::adaptive::{AdaptiveController, AdaptiveDecision, RegimeObservation};
use crate::edge_optimizer::{ClosedTradeOutcome, EdgeAction, EdgeAssessment, NetEdgeLearner, SetupKey};
use crate::paper_execution::PaperBook;
use crate::strategy::{evaluate_entry, EntryAction, StrategyDecision, StrategyInput};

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

pub fn evaluate_entry_with_edge(
    input: &StrategyInput,
    key: SetupKey,
    learner: &NetEdgeLearner,
) -> StrategyDecision {
    let base = evaluate_entry(input);
    let assessment = learner.assess(key);
    apply_edge_gate(base, &assessment)
}

#[derive(Clone, Debug, Default)]
pub struct AdaptiveNetEdgeRuntime {
    pub learner: NetEdgeLearner,
    pub controller: AdaptiveController,
}

impl AdaptiveNetEdgeRuntime {
    pub fn evaluate_entry(&self, input: &StrategyInput, key: SetupKey) -> StrategyDecision {
        evaluate_entry_with_edge(input, key, &self.learner)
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
    use crate::strategy::{Pattern};

    fn paper_decision() -> StrategyDecision {
        StrategyDecision {
            action: EntryAction::EnterPaper, score: 90, estimated_position_sol: 0.2,
            pattern: Pattern::BullishBreakout, reasons: vec![], stages_passed: 7,
            stages_total: 7, research_mode: false,
        }
    }

    #[test]
    fn unknown_edge_downgrades_validated_entry_to_research_size() {
        let mut d = paper_decision();
        let a = EdgeAssessment { action: EdgeAction::ReduceResearchOnly, sample_count: 0,
            mean_net_return: None, lower_confidence_bound: None, risk_multiplier: 0.10,
            reason: "unproven_setup_research_only" };
        d = apply_edge_gate(d, &a);
        assert_eq!(d.action, EntryAction::EnterPaperResearch);
        assert!(d.research_mode);
        assert!((d.estimated_position_sol - 0.02).abs() < 1e-12);
    }

    #[test]
    fn negative_edge_rejects_even_high_score_entry() {
        let a = EdgeAssessment { action: EdgeAction::Block, sample_count: 40,
            mean_net_return: Some(-0.01), lower_confidence_bound: Some(-0.02),
            risk_multiplier: 0.0, reason: "negative_or_zero_mean_net_edge" };
        let d = apply_edge_gate(paper_decision(), &a);
        assert_eq!(d.action, EntryAction::Reject);
        assert_eq!(d.estimated_position_sol, 0.0);
    }

    #[test]
    fn uncertain_edge_reduces_size_and_never_promotes_research() {
        let a = EdgeAssessment { action: EdgeAction::ReduceResearchOnly, sample_count: 35,
            mean_net_return: Some(0.001), lower_confidence_bound: Some(-0.001),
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
            mean_net_return: Some(0.02), lower_confidence_bound: Some(0.01),
            risk_multiplier: 1.0, reason: "positive_lower_bound_net_edge" };
        let d = apply_edge_gate(d, &a);
        assert_eq!(d.action, EntryAction::EnterPaperResearch);
    }
}
