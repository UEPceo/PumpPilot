//! Bounded decision funnel counters for observability; never changes strategy gates.
use std::collections::BTreeMap;

const MAX_BLOCKERS: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FunnelStage {
    Received,
    EvidenceValidated,
    StrategyEvaluated,
    QuoteValidated,
    RiskBudgetPassed,
    SizingAccepted,
    LocalnetIntentQueued,
    ExitEvaluated,
    FillPersisted,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DecisionFunnel {
    stages: BTreeMap<FunnelStage, u64>,
    blockers: BTreeMap<String, u64>,
    /// Non-empty blocker observations omitted from the bounded map.
    /// This makes cardinality pressure and malformed reason keys visible.
    dropped_blocker_count: u64,
    /// Decision-time quote requests, including unavailable results.
    decision_quote_attempts: u64,
    decision_quote_observed: u64,
    decision_quote_unavailable: u64,
    decision_quote_unusable: u64,
    decision_quote_tuple_invalid: u64,
    quote_age_buckets: [u64; 6],
    decision_ms_buckets: [u64; 6],
}

// Quote/decision histograms make freshness and processing latency measurable.
pub const QUOTE_AGE_BUCKET_BOUNDS_MS: [u64; 5] = [500, 1000, 1500, 3000, 10000];
pub const DECISION_MS_BUCKET_BOUNDS: [u64; 5] = [100, 500, 1000, 3000, 10000];

fn bucket(bounds: &[u64; 5], value: u64) -> usize {
    bounds.iter().position(|bound| value <= *bound).unwrap_or(5)
}

fn buckets_json(bounds: &[u64; 5], counts: &[u64; 6]) -> String {
    let mut parts: Vec<String> = bounds.iter().zip(counts.iter())
        .map(|(bound, count)| format!("\"le_{}\":{}", bound, count))
        .collect();
    parts.push(format!("\"gt_{}\":{}", bounds[4], counts[5]));
    format!("{{{}}}", parts.join(","))
}

impl DecisionFunnel {
    pub fn record_stage(&mut self, stage: FunnelStage) {
        let count = self.stages.entry(stage).or_insert(0);
        *count = count.saturating_add(1);
    }

    pub fn record_blocker(&mut self, reason: &str) {
        let trimmed = reason.trim();
        if trimmed.is_empty() {
            return;
        }
        let key: String = trimmed.chars().take(96)
            .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '_' || *ch == '-')
            .collect();
        if key.is_empty() {
            self.dropped_blocker_count = self.dropped_blocker_count.saturating_add(1);
            return;
        }
        if let Some(count) = self.blockers.get_mut(&key) {
            *count = count.saturating_add(1);
        } else if self.blockers.len() < MAX_BLOCKERS {
            self.blockers.insert(key, 1);
        } else {
            self.dropped_blocker_count = self.dropped_blocker_count.saturating_add(1);
        }
    }

    pub fn merge(&mut self, other: &DecisionFunnel) {
        for (stage, count) in &other.stages {
            let entry = self.stages.entry(*stage).or_insert(0);
            *entry = entry.saturating_add(*count);
        }
        self.dropped_blocker_count = self.dropped_blocker_count
            .saturating_add(other.dropped_blocker_count);
        self.decision_quote_attempts = self.decision_quote_attempts
            .saturating_add(other.decision_quote_attempts);
        self.decision_quote_observed = self.decision_quote_observed
            .saturating_add(other.decision_quote_observed);
        self.decision_quote_unavailable = self.decision_quote_unavailable
            .saturating_add(other.decision_quote_unavailable);
        self.decision_quote_unusable = self.decision_quote_unusable
            .saturating_add(other.decision_quote_unusable);
        self.decision_quote_tuple_invalid = self.decision_quote_tuple_invalid
            .saturating_add(other.decision_quote_tuple_invalid);
        for (name, count) in &other.blockers {
            if let Some(entry) = self.blockers.get_mut(name) {
                *entry = entry.saturating_add(*count);
            } else if self.blockers.len() < MAX_BLOCKERS {
                self.blockers.insert(name.clone(), *count);
            } else {
                self.dropped_blocker_count = self.dropped_blocker_count.saturating_add(*count);
            }
        }
        for i in 0..6 {
            self.quote_age_buckets[i] = self.quote_age_buckets[i]
                .saturating_add(other.quote_age_buckets[i]);
            self.decision_ms_buckets[i] = self.decision_ms_buckets[i]
                .saturating_add(other.decision_ms_buckets[i]);
        }
    }

    pub fn record_quote_attempt(&mut self) {
        self.decision_quote_attempts = self.decision_quote_attempts.saturating_add(1);
    }

    pub fn record_quote_unavailable(&mut self) {
        self.decision_quote_unavailable = self.decision_quote_unavailable.saturating_add(1);
    }

    pub fn record_quote_unusable(&mut self) {
        self.decision_quote_unusable = self.decision_quote_unusable.saturating_add(1);
    }

    pub fn record_quote_tuple_invalid(&mut self) {
        self.decision_quote_tuple_invalid = self.decision_quote_tuple_invalid.saturating_add(1);
    }

    pub fn record_quote_age_ms(&mut self, age_ms: u64) {
        self.decision_quote_observed = self.decision_quote_observed.saturating_add(1);
        let index = bucket(&QUOTE_AGE_BUCKET_BOUNDS_MS, age_ms);
        self.quote_age_buckets[index] = self.quote_age_buckets[index].saturating_add(1);
    }

    pub fn record_decision_ms(&mut self, ms: u64) {
        let index = bucket(&DECISION_MS_BUCKET_BOUNDS, ms);
        self.decision_ms_buckets[index] = self.decision_ms_buckets[index].saturating_add(1);
    }

    pub fn quote_age_le_1500(&self) -> (u64, u64) {
        (self.quote_age_buckets[..3].iter().sum(), self.quote_age_buckets.iter().sum())
    }

    pub fn stage_count(&self, stage: FunnelStage) -> u64 {
        *self.stages.get(&stage).unwrap_or(&0)
    }

    pub fn blocker_count(&self, reason: &str) -> u64 {
        *self.blockers.get(reason).unwrap_or(&0)
    }

    pub fn unique_blockers(&self) -> usize {
        self.blockers.len()
    }

    pub fn dropped_blocker_count(&self) -> u64 {
        self.dropped_blocker_count
    }

    pub fn snapshot_json(&self) -> String {
        let stages = [
            (FunnelStage::Received, "received"),
            (FunnelStage::EvidenceValidated, "evidence_validated"),
            (FunnelStage::StrategyEvaluated, "strategy_evaluated"),
            (FunnelStage::QuoteValidated, "quote_validated"),
            (FunnelStage::RiskBudgetPassed, "risk_budget_passed"),
            (FunnelStage::SizingAccepted, "sizing_accepted"),
            (FunnelStage::LocalnetIntentQueued, "localnet_intent_queued"),
            (FunnelStage::ExitEvaluated, "exit_evaluated"),
            (FunnelStage::FillPersisted, "fill_persisted"),
        ];
        let stage_json = stages.iter()
            .map(|(stage, name)| format!("\"{}\":{}", name, self.stage_count(*stage)))
            .collect::<Vec<_>>().join(",");
        let blocker_json = self.blockers.iter()
            .map(|(name, count)| format!("\"{}\":{}", name, count))
            .collect::<Vec<_>>().join(",");
        let (le1500, total) = self.quote_age_le_1500();
        let pct = if total > 0 {
            format!("{:.2}", 100.0 * le1500 as f64 / total as f64)
        } else {
            "null".to_string()
        };
        let quote_observed_pct = if self.decision_quote_attempts > 0 {
            format!("{:.2}", 100.0 * self.decision_quote_observed as f64
                / self.decision_quote_attempts as f64)
        } else {
            "null".to_string()
        };
        format!(
            "{{\"stages\":{{{}}},\"blockers\":{{{}}},\"unique_blockers\":{},\"dropped_blocker_count\":{},\"decision_quote_attempts\":{},\"decision_quote_observed\":{},\"decision_quote_unavailable\":{},\"decision_quote_unusable\":{},\"decision_quote_tuple_invalid\":{},\"decision_quote_observed_pct\":{},\"quote_age_ms_histogram\":{},\"decision_ms_histogram\":{},\"pct_quote_age_le_1500ms\":{}}}",
            stage_json,
            blocker_json,
            self.unique_blockers(),
            self.dropped_blocker_count,
            self.decision_quote_attempts,
            self.decision_quote_observed,
            self.decision_quote_unavailable,
            self.decision_quote_unusable,
            self.decision_quote_tuple_invalid,
            quote_observed_pct,
            buckets_json(&QUOTE_AGE_BUCKET_BOUNDS_MS, &self.quote_age_buckets),
            buckets_json(&DECISION_MS_BUCKET_BOUNDS, &self.decision_ms_buckets),
            pct,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_stages_and_sanitized_blockers() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_stage(FunnelStage::Received);
        funnel.record_stage(FunnelStage::Received);
        funnel.record_blocker("missing_quote_age");
        funnel.record_blocker("missing_quote_age");
        funnel.record_blocker("");
        assert_eq!(funnel.stage_count(FunnelStage::Received), 2);
        assert_eq!(funnel.blocker_count("missing_quote_age"), 2);
        assert_eq!(funnel.unique_blockers(), 1);
    }

    #[test]
    fn merge_aggregates_cycle_funnel() {
        let mut first = DecisionFunnel::default();
        first.record_stage(FunnelStage::Received);
        first.record_blocker("missing_quote_age");
        let mut second = DecisionFunnel::default();
        second.record_stage(FunnelStage::Received);
        second.record_stage(FunnelStage::StrategyEvaluated);
        second.record_blocker("missing_quote_age");
        first.merge(&second);
        assert_eq!(first.stage_count(FunnelStage::Received), 2);
        assert_eq!(first.stage_count(FunnelStage::StrategyEvaluated), 1);
        assert_eq!(first.blocker_count("missing_quote_age"), 2);
    }

    #[test]
    fn snapshot_json_is_deterministic_and_keeps_unreached_stages_zero() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_stage(FunnelStage::Received);
        funnel.record_blocker("missing_quote_age");
        let json = funnel.snapshot_json();
        assert!(json.contains("\"received\":1"));
        assert!(json.contains("\"sizing_accepted\":0"));
        assert!(json.contains("\"localnet_intent_queued\":0"));
        assert!(!json.contains("entry_authorized"));
        assert!(json.contains("\"missing_quote_age\":1"));
        assert!(json.contains("\"dropped_blocker_count\":0"));
    }

    #[test]
    fn localnet_intent_queue_is_not_an_execution_authorization_stage() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_stage(FunnelStage::LocalnetIntentQueued);
        assert_eq!(funnel.stage_count(FunnelStage::LocalnetIntentQueued), 1);
        let snapshot = funnel.snapshot_json();
        assert!(snapshot.contains("\"localnet_intent_queued\":1"));
        assert!(!snapshot.contains("entry_authorized"));
    }

    #[test]
    fn quote_age_and_decision_histograms() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_quote_age_ms(400);
        funnel.record_quote_age_ms(1500);
        funnel.record_quote_age_ms(9000);
        funnel.record_decision_ms(50);
        funnel.record_decision_ms(20000);
        assert_eq!(funnel.quote_age_le_1500(), (2, 3));
        let json = funnel.snapshot_json();
        assert!(json.contains("\"pct_quote_age_le_1500ms\":66.67"));
        assert!(json.contains("\"le_1500\":1"));
        let mut merged = DecisionFunnel::default();
        merged.merge(&funnel);
        assert_eq!(merged.quote_age_le_1500(), (2, 3));
    }

    #[test]
    fn quote_coverage_counts_unavailable_results_separately_from_freshness() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_quote_attempt();
        funnel.record_quote_age_ms(700);
        funnel.record_quote_attempt();
        funnel.record_quote_unavailable();
        let json = funnel.snapshot_json();
        assert!(json.contains("\"decision_quote_attempts\":2"));
        assert!(json.contains("\"decision_quote_observed\":1"));
        assert!(json.contains("\"decision_quote_unavailable\":1"));
        assert!(json.contains("\"decision_quote_unusable\":0"));
        assert!(json.contains("\"decision_quote_tuple_invalid\":0"));
        assert!(json.contains("\"decision_quote_observed_pct\":50.00"));
        assert!(json.contains("\"pct_quote_age_le_1500ms\":100.00"));

        let mut merged = DecisionFunnel::default();
        merged.merge(&funnel);
        assert!(merged.snapshot_json().contains("\"decision_quote_attempts\":2"));
    }

    #[test]
    fn quote_quality_failures_are_distinct_and_aggregated() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_quote_attempt();
        funnel.record_quote_age_ms(1800);
        funnel.record_quote_unusable();
        funnel.record_quote_attempt();
        funnel.record_quote_age_ms(800);
        funnel.record_quote_tuple_invalid();
        let json = funnel.snapshot_json();
        assert!(json.contains("\"decision_quote_unusable\":1"));
        assert!(json.contains("\"decision_quote_tuple_invalid\":1"));
        let mut merged = DecisionFunnel::default();
        merged.merge(&funnel);
        assert!(merged.snapshot_json().contains("\"decision_quote_unusable\":1"));
        assert!(merged.snapshot_json().contains("\"decision_quote_tuple_invalid\":1"));
    }

    #[test]
    fn quote_coverage_is_unknown_when_no_attempt_was_made() {
        let funnel = DecisionFunnel::default();
        assert!(funnel.snapshot_json().contains("\"decision_quote_observed_pct\":null"));
    }

    #[test]
    fn unique_blocker_cardinality_is_bounded_and_overflow_is_visible() {
        let mut funnel = DecisionFunnel::default();
        for index in 0..(MAX_BLOCKERS + 50) {
            funnel.record_blocker(&format!("reason_{index}"));
        }
        assert_eq!(funnel.unique_blockers(), MAX_BLOCKERS);
        assert_eq!(funnel.dropped_blocker_count(), 50);
        assert!(funnel.snapshot_json().contains("\"dropped_blocker_count\":50"));
    }

    #[test]
    fn malformed_nonempty_reason_is_counted_as_dropped() {
        let mut funnel = DecisionFunnel::default();
        funnel.record_blocker("🔥");
        assert_eq!(funnel.dropped_blocker_count(), 1);
    }

    #[test]
    fn merge_preserves_overflow_from_both_sources_and_destination_capacity() {
        let mut destination = DecisionFunnel::default();
        for index in 0..MAX_BLOCKERS {
            destination.record_blocker(&format!("existing_{index}"));
        }
        let mut source = DecisionFunnel::default();
        source.record_blocker("source_overflow");
        for index in 0..MAX_BLOCKERS {
            source.record_blocker(&format!("source_{index}"));
        }
        assert_eq!(source.dropped_blocker_count(), 1);
        destination.merge(&source);
        assert_eq!(destination.dropped_blocker_count(), (MAX_BLOCKERS + 1) as u64);
    }
}
