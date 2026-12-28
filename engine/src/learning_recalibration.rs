//! Event-driven recalibration of the NetEdgeLearner (2026-12-28).
//!
//! The learner's history refresh already runs on every healthy
//! runtime cycle and `assess` / `learner_edge_for` are computed live
//! at decision time, so a newly sealed outcome is *visible* to the
//! next decision within one cycle. What did not exist was a durable,
//! proactive recalibration: the full learning state (per-bucket and
//! pooled-regime assessments plus the expanding walk-forward / OOS
//! graduation report) was only ever produced lazily, inside a
//! candidate evaluation that happened to reach the quant stage, and
//! it left no record. Whether the system "knew" that the latest
//! outcomes changed the picture depended on an unrelated candidate
//! showing up.
//!
//! This module is the trigger and the report for that recalibration.
//! Every `RECALIBRATION_OUTCOME_INTERVAL` newly sealed real outcomes,
//! the runtime recomputes the full state and records it
//! (`paper_learning_recalibrations`, migration 163). The report is a
//! *record of a computation*, never an input: it is built exclusively
//! from `NetEdgeLearner::assess`, `assess_regime` and
//! `learner_edge_for`, and no authorization path reads it back. Every
//! graduation criterion (cohort size, HAC LCB, per-bucket minimums,
//! the walk-forward gate) is exactly the one the live paths already
//! enforce; the recalibration only shortens the time between "the
//! outcomes exist" and "a full recalibration is computed and on
//! record". It creates no outcomes and simulates none.
use crate::edge_optimizer::{EdgeAction, EdgeAssessment, NetEdgeLearner, SetupKey};
use crate::paper_ledger_client::sha256_hex;
use crate::paper_snapshot::{
    field, integer_field, object, parse_json_value_large, QuantResearchEvidence, Value,
};
use crate::paper_snapshot::{json_escape, json_number};
use crate::strategy_runtime::learner_edge_for;

/// Sealed real outcomes between recorded recalibrations.
///
/// Five is small next to every graduation minimum in the system
/// (30 per bucket for the learner, 300 OOS trades for the
/// walk-forward gate), so a threshold crossing is on record within
/// at most four outcomes of happening; and it is large enough that
/// the recalibration does not rerun the walk-forward fetch on every
/// single close. Over the whole 30-trade calibration window this
/// fires at most six times.
pub const RECALIBRATION_OUTCOME_INTERVAL: u64 = 5;

/// Durable trigger state for the recalibration cadence.
///
/// The only state is the outcome count covered by the last
/// *recorded* recalibration, restored from the ledger on first use
/// so a runtime restart neither re-fires an already recorded
/// interval nor skips one. Pure arithmetic: the daemon owns the
/// fetching, computing and persisting.
#[derive(Clone, Debug, Default)]
pub struct RecalibrationTracker {
    last_recorded_outcome_count: Option<u64>,
}

impl RecalibrationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Restore from the durable record (the latest recorded
    /// recalibration's outcome count). `None` from the ledger means
    /// no recalibration has ever been recorded.
    pub fn restore(&mut self, last_recorded_outcome_count: Option<u64>) {
        self.last_recorded_outcome_count = last_recorded_outcome_count;
    }

    pub fn last_recorded_outcome_count(&self) -> Option<u64> {
        self.last_recorded_outcome_count
    }

    /// True when `current_outcome_count` has crossed a new multiple
    /// of the interval since the last recorded recalibration.
    pub fn due(&self, current_outcome_count: u64) -> bool {
        let last = self.last_recorded_outcome_count.unwrap_or(0);
        current_outcome_count > last
            && current_outcome_count / RECALIBRATION_OUTCOME_INTERVAL
                > last / RECALIBRATION_OUTCOME_INTERVAL
    }

    /// The outcome count at which the next recalibration fires.
    pub fn next_trigger_outcome_count(&self, current_outcome_count: u64) -> u64 {
        let last = self.last_recorded_outcome_count.unwrap_or(0);
        let base = last.max(current_outcome_count);
        (base / RECALIBRATION_OUTCOME_INTERVAL + 1) * RECALIBRATION_OUTCOME_INTERVAL
    }

    /// Mark a recalibration as recorded at `outcome_count`. Counts
    /// never move backwards: a stale or duplicate mark is ignored.
    pub fn mark_recorded(&mut self, outcome_count: u64) {
        let last = self.last_recorded_outcome_count.unwrap_or(0);
        if outcome_count > last {
            self.last_recorded_outcome_count = Some(outcome_count);
        }
    }
}

/// The walk-forward / OOS slice of a recalibration, copied from the
/// same on-demand report the allocator consumes
/// (`QuantResearchEvidence`). The recalibration recomputes nothing
/// here: it records what the gate's own report said at this outcome
/// count.
#[derive(Clone, Debug, PartialEq)]
pub struct WalkForwardRecalibration {
    pub status: String,
    pub graduation_passed: bool,
    pub graduation_failures: Vec<String>,
    pub eligible_closed_trades: Option<u64>,
    pub oos_selected_closed_trades: Option<u64>,
    pub oos_start_at_ms: Option<u64>,
}

impl WalkForwardRecalibration {
    pub fn from_evidence(evidence: &QuantResearchEvidence) -> Self {
        Self {
            status: evidence.status.clone(),
            graduation_passed: evidence.graduation_passed,
            graduation_failures: evidence.graduation_failures.clone(),
            eligible_closed_trades: evidence.eligible_closed_trades,
            oos_selected_closed_trades: evidence.oos_selected_closed_trades,
            oos_start_at_ms: evidence.oos_start_at_ms,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct BucketRecalibration {
    pub key: SetupKey,
    pub assessment: EdgeAssessment,
    /// Exactly `learner_edge_for(learner, key)` at this outcome
    /// count: the capped net-edge LCB the sizing path would consume
    /// for a validated bucket, `None` otherwise.
    pub learner_edge: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RegimeRecalibration {
    pub regime: u8,
    pub assessment: EdgeAssessment,
}

/// One full recalibration: the learner's complete assessment state
/// plus the walk-forward graduation state, at one outcome count.
#[derive(Clone, Debug, PartialEq)]
pub struct RecalibrationReport {
    pub outcome_count: u64,
    pub bootstrap_outcome_count: u64,
    pub last_closed_at_ms: u64,
    pub computed_at_ms: u64,
    /// sha256 of the learner snapshot document the report was
    /// computed from; the report is reproducible from those inputs.
    pub inputs_digest: String,
    pub buckets: Vec<BucketRecalibration>,
    pub regimes: Vec<RegimeRecalibration>,
    pub walk_forward: WalkForwardRecalibration,
}

impl RecalibrationReport {
    /// Compute the report from the learner's current state. Pure:
    /// it reads the learner and mutates nothing, so building a
    /// report can never change what the learner authorizes.
    pub fn build(
        learner: &NetEdgeLearner,
        walk_forward: WalkForwardRecalibration,
        computed_at_ms: u64,
    ) -> Self {
        let buckets = learner.bucket_keys().into_iter().map(|key| {
            BucketRecalibration {
                key,
                assessment: learner.assess(key),
                learner_edge: learner_edge_for(learner, key),
            }
        }).collect::<Vec<_>>();
        let mut regimes_seen: Vec<u8> = Vec::new();
        for bucket in &buckets {
            if !regimes_seen.contains(&bucket.key.regime) {
                regimes_seen.push(bucket.key.regime);
            }
        }
        let regimes = regimes_seen.into_iter().map(|regime| {
            RegimeRecalibration { regime, assessment: learner.assess_regime(regime) }
        }).collect::<Vec<_>>();
        Self {
            outcome_count: learner.recorded_count() as u64,
            bootstrap_outcome_count: learner.bootstrap_recorded_count() as u64,
            last_closed_at_ms: learner.last_closed_at_ms(),
            computed_at_ms,
            inputs_digest: sha256_hex(learner.snapshot_json().as_bytes()),
            buckets,
            regimes,
            walk_forward,
        }
    }

    /// Buckets whose assessment is validated at this outcome count.
    pub fn validated_bucket_count(&self) -> usize {
        self.buckets.iter()
            .filter(|bucket| bucket.assessment.action == EdgeAction::AllowValidated)
            .count()
    }

    /// Serialize as the `POST /internal/v1/paper/learning-recalibration`
    /// body. The envelope fields are the table columns; `report`
    /// carries the full computation. Key order is fixed so the
    /// document is stable for a given report.
    pub fn to_json(&self, account_id: &str, previous_outcome_count: u64) -> String {
        let mut out = String::new();
        out.push_str("{\"account_id\":\"");
        out.push_str(&json_escape(account_id));
        out.push_str(&format!(
            "\",\"outcome_count\":{},\"trigger_interval\":{},\"previous_outcome_count\":{},\"inputs_digest\":\"{}\",\"computed_at_ms\":{},\"report\":{{",
            self.outcome_count,
            RECALIBRATION_OUTCOME_INTERVAL,
            previous_outcome_count,
            self.inputs_digest,
            self.computed_at_ms,
        ));
        out.push_str(&format!(
            "\"version\":1,\"outcome_count\":{},\"bootstrap_outcome_count\":{},\"last_closed_at_ms\":{},\"computed_at_ms\":{},\"buckets\":[",
            self.outcome_count,
            self.bootstrap_outcome_count,
            self.last_closed_at_ms,
            self.computed_at_ms,
        ));
        for (index, bucket) in self.buckets.iter().enumerate() {
            if index > 0 { out.push(','); }
            out.push_str(&format!(
                "{{\"regime\":{},\"setup\":{},\"learner_edge\":{},",
                bucket.key.regime,
                bucket.key.setup,
                opt_number(bucket.learner_edge),
            ));
            out.push_str(&assessment_fields_json(&bucket.assessment));
            out.push('}');
        }
        out.push_str("],\"regimes\":[");
        for (index, regime) in self.regimes.iter().enumerate() {
            if index > 0 { out.push(','); }
            out.push_str(&format!("{{\"regime\":{},", regime.regime));
            out.push_str(&assessment_fields_json(&regime.assessment));
            out.push('}');
        }
        out.push_str("],\"walk_forward\":{");
        out.push_str(&format!(
            "\"status\":\"{}\",\"graduation_passed\":{},\"graduation_failures\":[",
            json_escape(&self.walk_forward.status),
            self.walk_forward.graduation_passed,
        ));
        for (index, failure) in self.walk_forward.graduation_failures.iter().enumerate() {
            if index > 0 { out.push(','); }
            out.push('"');
            out.push_str(&json_escape(failure));
            out.push('"');
        }
        out.push_str("],\"eligible_closed_trades\":");
        out.push_str(&opt_integer(self.walk_forward.eligible_closed_trades));
        out.push_str(",\"oos_selected_closed_trades\":");
        out.push_str(&opt_integer(self.walk_forward.oos_selected_closed_trades));
        out.push_str(",\"oos_start_at_ms\":");
        out.push_str(&opt_integer(self.walk_forward.oos_start_at_ms));
        // Close walk_forward, report and the root envelope.
        out.push_str("}}}");
        out
    }
}

fn action_str(action: EdgeAction) -> &'static str {
    match action {
        EdgeAction::AllowValidated => "AllowValidated",
        EdgeAction::ReduceResearchOnly => "ReduceResearchOnly",
        EdgeAction::Block => "Block",
    }
}

fn opt_number(value: Option<f64>) -> String {
    match value {
        Some(v) => json_number(v).unwrap_or_else(|_| "null".into()),
        None => "null".into(),
    }
}

fn opt_integer(value: Option<u64>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "null".into())
}

/// The assessment fields shared by bucket and regime entries,
/// without the surrounding braces (callers add scope keys first).
fn assessment_fields_json(assessment: &EdgeAssessment) -> String {
    format!(
        "\"action\":\"{}\",\"sample_count\":{},\"mean_net_return\":{},\"lower_confidence_bound\":{},\"risk_multiplier\":{},\"reason\":\"{}\"",
        action_str(assessment.action),
        assessment.sample_count,
        opt_number(assessment.mean_net_return),
        opt_number(assessment.lower_confidence_bound),
        json_number(assessment.risk_multiplier).unwrap_or_else(|_| "0".into()),
        json_escape(assessment.reason),
    )
}

/// Parse the outcome count of the latest recorded recalibration
/// from the `GET .../learning-recalibration` response. A
/// `status: "none"` document (no recalibration recorded yet) parses
/// as `None`; anything malformed is an error, never a guess.
pub fn parse_latest_recalibration_count(body: &str) -> Result<Option<u64>, String> {
    let value = parse_json_value_large(body)?;
    let root = object(&value)?;
    let status = match field(root, "status")? {
        Value::String(text) => text.as_str(),
        _ => return Err("invalid_recalibration_latest_status".into()),
    };
    match status {
        "none" => Ok(None),
        "recorded" => {
            let count = integer_field(root, "outcome_count")?;
            if count < 0 {
                return Err("invalid_recalibration_latest_count".into());
            }
            Ok(Some(count as u64))
        }
        _ => Err("unknown_recalibration_latest_status".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::CohortSource;
    use crate::edge_optimizer::ClosedTradeOutcome;

    fn key() -> SetupKey { SetupKey { regime: 2, setup: 17 } }

    fn outcome(index: usize, key: SetupKey, r: f64) -> ClosedTradeOutcome {
        ClosedTradeOutcome {
            key,
            position_id: format!("recal-{index}"),
            net_return_fraction: r,
            closed_at_ms: index as u64 + 1,
            manifest_digest: "a".repeat(64),
            cohort_source: CohortSource::Normal,
        }
    }

    fn learner_with(n: usize, r: f64) -> NetEdgeLearner {
        let mut learner = NetEdgeLearner::default();
        for i in 0..n {
            learner.record_closed(outcome(i, key(), r)).unwrap();
        }
        learner
    }

    fn wf_fixture() -> WalkForwardRecalibration {
        WalkForwardRecalibration {
            status: "insufficient_data".into(),
            graduation_passed: false,
            graduation_failures: vec!["oos_sample_below_minimum".into()],
            eligible_closed_trades: Some(40),
            oos_selected_closed_trades: Some(0),
            oos_start_at_ms: None,
        }
    }

    #[test]
    fn tracker_fires_on_interval_crossings_only() {
        let mut tracker = RecalibrationTracker::new();
        assert!(!tracker.due(0));
        assert!(!tracker.due(4));
        assert!(tracker.due(5));
        assert_eq!(tracker.next_trigger_outcome_count(0), 5);
        tracker.mark_recorded(5);
        assert!(!tracker.due(5));
        assert!(!tracker.due(9));
        assert!(tracker.due(10));
        assert_eq!(tracker.next_trigger_outcome_count(9), 10);
        // A jump across several intervals fires once, at the
        // current count, and re-arms from there.
        tracker.mark_recorded(23);
        assert!(!tracker.due(24));
        assert!(tracker.due(25));
    }

    #[test]
    fn tracker_restore_neither_refires_nor_skips() {
        let mut tracker = RecalibrationTracker::new();
        tracker.restore(Some(10));
        assert_eq!(tracker.last_recorded_outcome_count(), Some(10));
        assert!(!tracker.due(10));
        assert!(!tracker.due(14));
        assert!(tracker.due(15));
        // Restoring "none recorded" behaves like a fresh tracker.
        tracker.restore(None);
        assert!(!tracker.due(4));
        assert!(tracker.due(5));
        // Counts never move backwards.
        tracker.mark_recorded(20);
        tracker.mark_recorded(7);
        assert_eq!(tracker.last_recorded_outcome_count(), Some(20));
    }

    #[test]
    fn report_matches_live_assessments_exactly() {
        // One validated bucket, one blocked bucket, two regimes.
        let mut learner = NetEdgeLearner::default();
        for i in 0..40 {
            learner.record_closed(outcome(i, key(), if i % 2 == 0 { 0.019 } else { 0.021 })).unwrap();
        }
        let other = SetupKey { regime: 3, setup: 9 };
        for i in 0..40 {
            learner.record_closed(ClosedTradeOutcome {
                position_id: format!("recal-neg-{i}"),
                ..outcome(i, other, -0.01)
            }).unwrap();
        }
        let snapshot_before = learner.snapshot_json();
        let report = RecalibrationReport::build(&learner, wf_fixture(), 123_456);
        // Building the report changed nothing in the learner.
        assert_eq!(learner.snapshot_json(), snapshot_before);
        assert_eq!(report.outcome_count, 80);
        assert_eq!(report.validated_bucket_count(), 1);
        assert_eq!(report.buckets.len(), 2);
        for bucket in &report.buckets {
            assert_eq!(bucket.assessment, learner.assess(bucket.key));
            assert_eq!(bucket.learner_edge, learner_edge_for(&learner, bucket.key));
        }
        let validated = report.buckets.iter().find(|b| b.key == key()).unwrap();
        assert_eq!(validated.assessment.action, EdgeAction::AllowValidated);
        assert!(validated.learner_edge.is_some());
        let blocked = report.buckets.iter().find(|b| b.key == other).unwrap();
        assert_eq!(blocked.assessment.action, EdgeAction::Block);
        assert_eq!(blocked.learner_edge, None);
        assert_eq!(report.regimes.len(), 2);
        for regime in &report.regimes {
            assert_eq!(regime.assessment, learner.assess_regime(regime.regime));
        }
        assert_eq!(report.walk_forward, wf_fixture());
    }

    #[test]
    fn report_for_empty_learner_is_total_and_silent() {
        let learner = NetEdgeLearner::default();
        let report = RecalibrationReport::build(&learner, wf_fixture(), 1);
        assert_eq!(report.outcome_count, 0);
        assert!(report.buckets.is_empty());
        assert!(report.regimes.is_empty());
        assert_eq!(report.validated_bucket_count(), 0);
        let body = report.to_json("account-1", 0);
        assert!(body.contains("\"outcome_count\":0"));
        assert!(body.contains("\"buckets\":[]"));
    }

    #[test]
    fn authorization_is_identical_with_and_without_recalibration() {
        // Invariant: for the same sealed outcomes, the decision the
        // authorization path derives is identical whether or not a
        // recalibration report is built in between. The mechanism
        // changes *when* the full state is recomputed and recorded,
        // never *what* is authorized.
        let scenarios: Vec<NetEdgeLearner> = vec![
            NetEdgeLearner::default(),
            learner_with(29, 0.02),
            learner_with(30, 0.02),
            learner_with(40, -0.01),
            learner_with(40, 0.02),
        ];
        for learner in &scenarios {
            let before = (
                learner.assess(key()),
                learner.assess_regime(2),
                learner_edge_for(learner, key()),
                learner.snapshot_json(),
            );
            let _report = RecalibrationReport::build(learner, wf_fixture(), 999);
            let after = (
                learner.assess(key()),
                learner.assess_regime(2),
                learner_edge_for(learner, key()),
                learner.snapshot_json(),
            );
            assert_eq!(before, after);
        }
    }

    #[test]
    fn inputs_digest_is_stable_and_input_sensitive() {
        let a = learner_with(10, 0.02);
        let b = learner_with(10, 0.02);
        let c = learner_with(11, 0.02);
        let digest_a = RecalibrationReport::build(&a, wf_fixture(), 1).inputs_digest;
        assert_eq!(digest_a, RecalibrationReport::build(&b, wf_fixture(), 2).inputs_digest);
        assert_ne!(digest_a, RecalibrationReport::build(&c, wf_fixture(), 1).inputs_digest);
        assert_eq!(digest_a.len(), 64);
    }

    #[test]
    fn report_json_carries_the_full_envelope() {
        // Alternating returns: a constant series has zero variance
        // and the HAC estimate is invalid by design.
        let mut learner = NetEdgeLearner::default();
        for i in 0..40 {
            learner.record_closed(outcome(i, key(), if i % 2 == 0 { 0.019 } else { 0.021 })).unwrap();
        }
        let report = RecalibrationReport::build(&learner, wf_fixture(), 777);
        let body = report.to_json("account-9", 35);
        let parsed = parse_json_value_large(&body)
            .unwrap_or_else(|e| panic!("parse failed: {e}\nbody: {body}"));
        let root = object(&parsed).unwrap();
        assert_eq!(integer_field(root, "outcome_count").unwrap(), 40);
        assert_eq!(integer_field(root, "trigger_interval").unwrap(), 5);
        assert_eq!(integer_field(root, "previous_outcome_count").unwrap(), 35);
        let report_value = field(root, "report").unwrap();
        let report_map = object(report_value).unwrap();
        assert_eq!(integer_field(report_map, "outcome_count").unwrap(), 40);
    }

    #[test]
    fn parse_latest_count_handles_none_recorded_and_garbage() {
        assert_eq!(parse_latest_recalibration_count("{\"status\":\"none\"}").unwrap(), None);
        assert_eq!(
            parse_latest_recalibration_count("{\"status\":\"recorded\",\"outcome_count\":15}").unwrap(),
            Some(15),
        );
        assert!(parse_latest_recalibration_count("{\"status\":\"recorded\"}").is_err());
        assert!(parse_latest_recalibration_count("{\"status\":\"recorded\",\"outcome_count\":-1}").is_err());
        assert!(parse_latest_recalibration_count("not json").is_err());
    }
}
