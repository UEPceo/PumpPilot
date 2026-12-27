//! PAPER cohort bootstrap (P1-P3, proposal 2026-12-27, issue #500).
//!
//! The strict route can never produce its first validated cohort: the
//! NetEdgeLearner has no closed outcomes, so its edge is `None`, and an
//! uncalibrated edge is exactly what the calibration exemption records
//! on an otherwise-passing research decision. The bootstrap lane makes
//! that situation explicit instead of implicit:
//!
//! - **Eligibility (shadow, P2):** a deep evaluation whose reasons are
//!   only the two unproven-edge annotations plus known non-gating
//!   annotations, and which the strict route shaped as
//!   `EnterPaperResearch` via the calibration exemption, is a candidate
//!   whose ONLY blocker is the missing edge itself. One more gating
//!   reason — any gate judging the token or the moment — disqualifies.
//! - **Labels (P1):** such an entry, when the lane is open, carries
//!   `cohort_source = "bootstrap"` and
//!   `edge_exception = "bootstrap_no_cohort"` from intent to sealed
//!   outcome v2. The ledger enforces the pairing; the labels can never
//!   be dropped or appear separately.
//! - **Lane (P3):** fixed sizing, kill criteria and graduation are
//!   codified here and in `paper_ledger`; the lane flag lives in the
//!   `paper_bootstrap_mode` singleton (migration 159) and ships OFF.
//!   Activation is phase P4, a separate operator decision. With the
//!   flag off, every function in this module is inert: shadow
//!   assessment is measurement only and `apply_bootstrap_lane` is
//!   never invoked by callers unless their lane pre-check passed.

use crate::strategy::{EntryAction, StrategyDecision};

/// Stage-5 annotation recorded when the calibration exemption passes
/// an entry with an uncalibrated (absent) learner edge.
pub const EDGE_VETO_CALIBRATION_MODE: &str = "calibration_mode_edge_uncalibrated";
/// Stage-7 annotation recorded when the strategy cohort is unproven.
pub const EDGE_VETO_STRATEGY_UNPROVEN: &str =
    "strategy_edge_not_yet_proven_research_sample_only";
/// The only edge exception the bootstrap lane may ever record.
pub const EDGE_EXCEPTION_BOOTSTRAP: &str = "bootstrap_no_cohort";

/// Fixed per-trade bootstrap size in SOL (no edge, no confidence to
/// scale with). Mirrors `paper_bootstrap_mode.size_sol`.
pub const BOOTSTRAP_SIZE_SOL: f64 = 0.25;
/// Kill criterion: latch the lane at this realized bootstrap loss
/// (half the calibration loss budget). Mirrors the mode row.
pub const BOOTSTRAP_KILL_MAX_REALIZED_LOSS_SOL: f64 = 0.25;
/// Kill criterion: latch the lane after this many consecutive losing
/// bootstrap closes. Mirrors the mode row.
pub const BOOTSTRAP_MAX_CONSECUTIVE_LOSSES: u32 = 5;

/// Reasons that annotate a decision without gating it. Every other
/// reason code names a gate that judged the token or the moment, so
/// its presence disqualifies a bootstrap candidate. The two edge
/// annotations are the head of this list by design: they are the only
/// ones the lane may ever excuse.
const NON_BLOCKING_ANNOTATIONS: &[&str] = &[
    EDGE_VETO_CALIBRATION_MODE,
    EDGE_VETO_STRATEGY_UNPROVEN,
    "historical_profit_score_positive",
    "historical_profit_score_negative",
    "historical_profit_score_neutral",
    "indicator_model_positive_net_edge",
    // Indicator-learner research-only demotions: the candidate still
    // enters as research under the strict route, so they annotate the
    // entry shape rather than block it.
    "indicator_model_untrained",
    "indicator_model_insufficient_history",
    "indicator_model_edge_uncertain",
    // Exit-reliability overlay annotations at the persisted boundary.
    "quant_expected_net_outcome_positive_after_exit_risk",
    "quant_exit_reliability_not_calibrated_shadow_only",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CohortSource {
    Normal,
    Bootstrap,
}

impl CohortSource {
    pub fn as_str(self) -> &'static str {
        match self {
            CohortSource::Normal => "normal",
            CohortSource::Bootstrap => "bootstrap",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "normal" => Some(CohortSource::Normal),
            "bootstrap" => Some(CohortSource::Bootstrap),
            _ => None,
        }
    }
}

impl Default for CohortSource {
    fn default() -> Self {
        CohortSource::Normal
    }
}

/// The edge-veto codes a shadow-eligible evaluation carries, in the
/// order they appear on the decision (deduplicated).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BootstrapShadow {
    pub veto_codes: Vec<&'static str>,
}

/// Assess whether a finished strategy decision is bootstrap-eligible:
/// every gate judging the token or the moment passed (the decision is
/// the calibration-exempt research entry), and the only annotations
/// are the unproven-edge codes plus known non-gating annotations.
///
/// Returns `None` for every other decision, including decisions that
/// carry a validated edge (the normal path — nothing to bootstrap) and
/// decisions blocked by any real gate.
pub fn assess_bootstrap_shadow(decision: &StrategyDecision) -> Option<BootstrapShadow> {
    if decision.action != EntryAction::EnterPaperResearch
        || !decision.research_mode
        || !decision.calibration_mode
    {
        return None;
    }
    let mut veto_codes: Vec<&'static str> = Vec::new();
    for reason in &decision.reasons {
        if !NON_BLOCKING_ANNOTATIONS.contains(reason) {
            return None;
        }
        if (*reason == EDGE_VETO_CALIBRATION_MODE || *reason == EDGE_VETO_STRATEGY_UNPROVEN)
            && !veto_codes.contains(reason)
        {
            veto_codes.push(reason);
        }
    }
    // The calibration annotation is present exactly when stage 5
    // passed via the exemption with edge == None. Without it the
    // decision either has a validated edge or failed stage 5 under a
    // different (gating) reason, which the loop above already rejects.
    if !veto_codes.contains(&EDGE_VETO_CALIBRATION_MODE) {
        return None;
    }
    Some(BootstrapShadow { veto_codes })
}

/// Apply the bootstrap lane to a decision when the caller's lane
/// pre-check passed. Labels the decision and fixes its size at the
/// lane size. Returns true when the lane was applied.
///
/// With `lane_open == false` this is a strict no-op, so callers can
/// thread the flag through unconditionally and production behaviour
/// with the flag off is identical to the pre-lane code.
pub fn apply_bootstrap_lane(decision: &mut StrategyDecision, lane_open: bool) -> bool {
    if !lane_open {
        return false;
    }
    if assess_bootstrap_shadow(decision).is_none() {
        return false;
    }
    decision.cohort_source = CohortSource::Bootstrap;
    decision.edge_exception = Some(EDGE_EXCEPTION_BOOTSTRAP);
    decision.estimated_position_sol = BOOTSTRAP_SIZE_SOL;
    true
}

/// Kill-criterion verdict for the lane counters, mirroring the
/// ledger's transactional latch reasons. `None` means the lane may
/// stay open (subject to the calibration caps, which are not the
/// lane's to judge).
pub fn bootstrap_kill_trigger(
    realized_loss_sol: f64,
    consecutive_losses: u32,
) -> Option<&'static str> {
    if realized_loss_sol.is_finite()
        && realized_loss_sol >= BOOTSTRAP_KILL_MAX_REALIZED_LOSS_SOL
    {
        return Some("bootstrap_kill:realized_loss_limit");
    }
    if consecutive_losses >= BOOTSTRAP_MAX_CONSECUTIVE_LOSSES {
        return Some("bootstrap_kill:consecutive_losses");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::Pattern;

    fn decision(reasons: Vec<&'static str>) -> StrategyDecision {
        StrategyDecision {
            action: EntryAction::EnterPaperResearch,
            score: 80,
            estimated_position_sol: 1.5,
            pattern: Pattern::BullishBreakout,
            reasons,
            stages_passed: 7,
            stages_total: 7,
            research_mode: true,
            calibration_mode: true,
            cohort_source: CohortSource::Normal,
            edge_exception: None,
        }
    }

    #[test]
    fn eligible_when_only_edge_annotations_block() {
        let shadow = assess_bootstrap_shadow(&decision(vec![
            EDGE_VETO_CALIBRATION_MODE,
            EDGE_VETO_STRATEGY_UNPROVEN,
        ]))
        .expect("eligible");
        assert_eq!(
            shadow.veto_codes,
            vec![EDGE_VETO_CALIBRATION_MODE, EDGE_VETO_STRATEGY_UNPROVEN]
        );
    }

    #[test]
    fn eligible_with_only_the_calibration_annotation() {
        let shadow = assess_bootstrap_shadow(&decision(vec![EDGE_VETO_CALIBRATION_MODE]))
            .expect("eligible");
        assert_eq!(shadow.veto_codes, vec![EDGE_VETO_CALIBRATION_MODE]);
    }

    #[test]
    fn eligible_with_non_blocking_annotations_alongside() {
        let shadow = assess_bootstrap_shadow(&decision(vec![
            EDGE_VETO_CALIBRATION_MODE,
            EDGE_VETO_STRATEGY_UNPROVEN,
            "indicator_model_untrained",
            "historical_profit_score_neutral",
        ]))
        .expect("eligible");
        assert_eq!(shadow.veto_codes.len(), 2);
    }

    #[test]
    fn any_third_gate_reason_disqualifies() {
        for blocker in [
            "organic_demand_not_confirmed",
            "token_market_risk_screen_failed",
            "bullish_structure_or_volume_confirmation_missing",
            "exitability_or_net_edge_after_all_in_costs_failed",
            "onchain_wallet_graph_missing_or_stale",
            "account_risk_or_position_size_invalid",
            "strategy_closed_trade_cohort_losing",
            "quant_expected_net_outcome_non_positive",
            "indicator_model_negative_net_edge",
            "some_future_gate_code",
        ] {
            let assessed = assess_bootstrap_shadow(&decision(vec![
                EDGE_VETO_CALIBRATION_MODE,
                EDGE_VETO_STRATEGY_UNPROVEN,
                blocker,
            ]));
            assert!(assessed.is_none(), "blocker {blocker} must disqualify");
        }
    }

    #[test]
    fn no_edge_annotation_means_nothing_to_bootstrap() {
        // A validated-edge research entry (unproven cohort only) is the
        // normal path, not a bootstrap candidate.
        assert!(assess_bootstrap_shadow(&decision(vec![EDGE_VETO_STRATEGY_UNPROVEN])).is_none());
        assert!(assess_bootstrap_shadow(&decision(vec![])).is_none());
    }

    #[test]
    fn non_research_or_non_calibration_shapes_are_ineligible() {
        let mut validated = decision(vec![EDGE_VETO_CALIBRATION_MODE]);
        validated.action = EntryAction::EnterPaper;
        validated.research_mode = false;
        assert!(assess_bootstrap_shadow(&validated).is_none());
        let mut no_exemption = decision(vec![EDGE_VETO_CALIBRATION_MODE]);
        no_exemption.calibration_mode = false;
        assert!(assess_bootstrap_shadow(&no_exemption).is_none());
        let mut watch = decision(vec![EDGE_VETO_CALIBRATION_MODE]);
        watch.action = EntryAction::Watch;
        assert!(assess_bootstrap_shadow(&watch).is_none());
    }

    #[test]
    fn lane_application_labels_and_fixes_size() {
        let mut entry = decision(vec![
            EDGE_VETO_CALIBRATION_MODE,
            EDGE_VETO_STRATEGY_UNPROVEN,
        ]);
        assert!(apply_bootstrap_lane(&mut entry, true));
        assert_eq!(entry.cohort_source, CohortSource::Bootstrap);
        assert_eq!(entry.edge_exception, Some(EDGE_EXCEPTION_BOOTSTRAP));
        assert_eq!(entry.estimated_position_sol, BOOTSTRAP_SIZE_SOL);
    }

    #[test]
    fn lane_is_a_noop_when_flag_off() {
        let mut entry = decision(vec![
            EDGE_VETO_CALIBRATION_MODE,
            EDGE_VETO_STRATEGY_UNPROVEN,
        ]);
        let before = entry.clone();
        assert!(!apply_bootstrap_lane(&mut entry, false));
        assert_eq!(entry, before);
    }

    #[test]
    fn lane_refuses_ineligible_decisions_even_when_open() {
        let mut blocked = decision(vec![
            EDGE_VETO_CALIBRATION_MODE,
            "organic_demand_not_confirmed",
        ]);
        assert!(!apply_bootstrap_lane(&mut blocked, true));
        assert_eq!(blocked.cohort_source, CohortSource::Normal);
        assert_eq!(blocked.edge_exception, None);
        assert_eq!(blocked.estimated_position_sol, 1.5);
    }

    #[test]
    fn kill_triggers_match_the_ledger_thresholds() {
        assert_eq!(
            bootstrap_kill_trigger(0.25, 0),
            Some("bootstrap_kill:realized_loss_limit")
        );
        assert_eq!(
            bootstrap_kill_trigger(0.30, 2),
            Some("bootstrap_kill:realized_loss_limit")
        );
        assert_eq!(
            bootstrap_kill_trigger(0.10, 5),
            Some("bootstrap_kill:consecutive_losses")
        );
        assert_eq!(bootstrap_kill_trigger(0.249, 4), None);
        assert_eq!(bootstrap_kill_trigger(0.0, 0), None);
        // Loss is judged first when both thresholds are crossed.
        assert_eq!(
            bootstrap_kill_trigger(0.25, 5),
            Some("bootstrap_kill:realized_loss_limit")
        );
        // A non-finite loss reading never latches on its own.
        assert_eq!(bootstrap_kill_trigger(f64::NAN, 0), None);
    }

    #[test]
    fn cohort_source_round_trips() {
        for (value, parsed) in [
            ("normal", CohortSource::Normal),
            ("bootstrap", CohortSource::Bootstrap),
        ] {
            assert_eq!(CohortSource::from_str(value), Some(parsed));
            assert_eq!(parsed.as_str(), value);
        }
        assert_eq!(CohortSource::from_str("Bootstrap"), None);
        assert_eq!(CohortSource::from_str(""), None);
    }
}
