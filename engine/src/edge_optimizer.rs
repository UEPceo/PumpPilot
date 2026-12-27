//! Conservative, closed-trade-only adaptation of strategy eligibility.
//! Outcomes must be realized net returns after all fees, slippage and failed-fill costs.
//! This module does not predict returns and never changes production thresholds automatically.
use std::collections::{HashSet, VecDeque};
use crate::paper_snapshot::{
    array, field, integer_field, json_escape, json_number, object,
    parse_json_value_large, Value,
};
use crate::statistics::mean_hac_lower_bound_95;

const WINDOW: usize = 200;
const MIN_SAMPLES: usize = 30;
const MAX_BUCKETS: usize = 128;
const MAX_CONSECUTIVE_LOSSES: u8 = 5;
/// Cap applied to a validated net-edge LCB before it is consumed as an
/// edge fraction. Realized net returns may exceed +100% (the learner
/// accepts up to +1000%), so a consistent bucket can produce an LCB
/// above 1.0; that is stronger evidence, not invalid evidence, and
/// must be capped rather than discarded. The cap only ever lowers the
/// claimed edge, never raises it.
pub const MAX_LEARNER_NET_EDGE_FRACTION: f64 = 1.0;

/// Cap a net-edge lower confidence bound at
/// `MAX_LEARNER_NET_EDGE_FRACTION`. Non-finite or non-positive bounds
/// yield `None` (fail-closed); a bound above the cap yields the cap.
pub fn capped_net_edge_lcb(lcb: f64) -> Option<f64> {
    if !lcb.is_finite() || lcb <= 0.0 {
        return None;
    }
    Some(lcb.min(MAX_LEARNER_NET_EDGE_FRACTION))
}
/// Version of the durable learner snapshot document (D6). A reader must
/// reject any other version rather than guess at an unknown schema.
// v2: outcomes must carry a sealed cost-manifest digest; v1
// snapshots (unsealed outcomes) are rejected, never restored.
pub const LEARNER_SNAPSHOT_VERSION: i64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SetupKey {
    pub regime: u8,
    pub setup: u16,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClosedTradeOutcome {
    pub key: SetupKey,
    /// Stable paper position ID; prevents duplicate learning on retry/replay.
    pub position_id: String,
    /// Realized net return / entry notional, after every cost. Only closed trades are accepted.
    pub net_return_fraction: f64,
    pub closed_at_ms: u64,
    /// Sealed trade cost-manifest digest (outcome v2). Learning
    /// consumes only sealed outcomes; unsealed returns are rejected.
    pub manifest_digest: String,
    /// Cohort the closed trade belongs to (bootstrap lane, P1). The
    /// learner counts bootstrap outcomes separately but assesses them
    /// identically: the label never changes the authorization math.
    pub cohort_source: crate::bootstrap::CohortSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeAction {
    AllowValidated,
    ReduceResearchOnly,
    Block,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EdgeAssessment {
    pub action: EdgeAction,
    pub sample_count: usize,
    pub mean_net_return: Option<f64>,
    /// Mean deterministic 0..100 score derived from each reconciled net return; diagnostic, not a second independent reward.
    pub mean_profit_score: Option<f64>,
    /// HAC 95% lower bound of the realized *net* return (after every
    /// cost). It is a net edge: consumers must compare it against the
    /// minimum net-edge buffer only, never subtract round-trip cost
    /// from it a second time.
    pub lower_confidence_bound: Option<f64>,
    pub risk_multiplier: f64,
    pub reason: &'static str,
}

/// Reason strings for one flavour of series assessment. The bucket
/// and regime assessments share every threshold and multiplier; only
/// the wording (and whether the insufficient-sample branch carries
/// the profit score) differs, exactly as the two original bodies did.
struct SeriesReasons {
    cooldown: &'static str,
    insufficient: &'static str,
    insufficient_includes_score: bool,
    invalid_hac: &'static str,
    non_finite: &'static str,
    negative_mean: &'static str,
    unclear: &'static str,
    validated: &'static str,
}

const BUCKET_SERIES_REASONS: SeriesReasons = SeriesReasons {
    cooldown: "five_consecutive_net_losses_cooldown",
    insufficient: "insufficient_closed_trade_sample",
    insufficient_includes_score: false,
    invalid_hac: "invalid_hac_edge_statistics",
    non_finite: "non_finite_edge_statistics",
    negative_mean: "negative_or_zero_mean_net_edge",
    unclear: "positive_mean_but_edge_not_statistically_clear",
    validated: "positive_lower_bound_net_edge",
};

const REGIME_SERIES_REASONS: SeriesReasons = SeriesReasons {
    cooldown: "five_consecutive_regime_net_losses_cooldown",
    insufficient: "insufficient_regime_closed_trade_sample",
    insufficient_includes_score: true,
    invalid_hac: "invalid_regime_hac_edge_statistics",
    non_finite: "non_finite_regime_edge_statistics",
    negative_mean: "negative_or_zero_regime_net_edge",
    unclear: "positive_regime_mean_but_edge_not_statistically_clear",
    validated: "positive_regime_lower_bound_net_edge",
};

/// The assessment math over one chronological series plus its
/// trailing consecutive-loss streak. `assess` is exactly this over a
/// bucket window and `assess_regime` over the pooled regime series;
/// the educational-prior shadow estimator (`edge_prior`) reuses it
/// over pseudo ++ real series so a combined estimate can never drift
/// from the authorization math. Pure: it reads nothing and mutates
/// nothing.
fn assess_series(values: &[f64], consecutive_losses: u8, reasons: &SeriesReasons) -> EdgeAssessment {
    let n = values.len();
    let mean_profit_score = values.iter()
        .map(|value| profit_score_from_net_return(*value).unwrap_or(0) as f64)
        .sum::<f64>() / n.max(1) as f64;
    if consecutive_losses >= MAX_CONSECUTIVE_LOSSES {
        return EdgeAssessment {
            action: EdgeAction::Block, sample_count: n, mean_net_return: None,
            mean_profit_score: None, lower_confidence_bound: None,
            risk_multiplier: 0.0, reason: reasons.cooldown,
        };
    }
    if n < MIN_SAMPLES {
        return EdgeAssessment {
            action: EdgeAction::ReduceResearchOnly, sample_count: n,
            mean_net_return: None,
            mean_profit_score: if reasons.insufficient_includes_score {
                Some(mean_profit_score)
            } else {
                None
            },
            lower_confidence_bound: None, risk_multiplier: 0.10,
            reason: reasons.insufficient,
        };
    }
    // Returns are chronological. Newey-West/HAC widens uncertainty when
    // neighbouring trades co-move, avoiding an iid assumption in clustered launches.
    let Some(estimate) = mean_hac_lower_bound_95(values) else {
        return EdgeAssessment {
            action: EdgeAction::Block, sample_count: n, mean_net_return: None,
            mean_profit_score: None, lower_confidence_bound: None,
            risk_multiplier: 0.0, reason: reasons.invalid_hac,
        };
    };
    let mean = estimate.mean;
    let lcb = estimate.lower_bound_95;
    if !mean.is_finite() || !lcb.is_finite() {
        return EdgeAssessment {
            action: EdgeAction::Block, sample_count: n, mean_net_return: None,
            mean_profit_score: None, lower_confidence_bound: None,
            risk_multiplier: 0.0, reason: reasons.non_finite,
        };
    }
    if mean <= 0.0 {
        EdgeAssessment {
            action: EdgeAction::Block, sample_count: n,
            mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score),
            lower_confidence_bound: Some(lcb), risk_multiplier: 0.0,
            reason: reasons.negative_mean,
        }
    } else if lcb <= 0.0 {
        EdgeAssessment {
            action: EdgeAction::ReduceResearchOnly, sample_count: n,
            mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score),
            lower_confidence_bound: Some(lcb),
            risk_multiplier: 0.25, reason: reasons.unclear,
        }
    } else {
        EdgeAssessment {
            action: EdgeAction::AllowValidated, sample_count: n,
            mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score),
            lower_confidence_bound: Some(lcb), risk_multiplier: 1.0,
            reason: reasons.validated,
        }
    }
}

/// Trailing consecutive-loss streak of a chronological series.
fn trailing_loss_streak(values: &[f64]) -> u8 {
    let mut streak = 0u8;
    for value in values.iter().rev() {
        if *value < 0.0 { streak = streak.saturating_add(1); } else { break; }
    }
    streak
}

#[derive(Clone, Debug)]
struct Bucket {
    key: SetupKey,
    outcomes: VecDeque<(u64, f64)>,
    consecutive_losses: u8,
}

/// Monotonic tanh transform of realized net return. 50 is break-even.
pub fn profit_score_from_net_return(net_return_fraction: f64) -> Option<u8> {
    if !net_return_fraction.is_finite() || !(-1.0..=10.0).contains(&net_return_fraction) {
        return None;
    }
    let raw = 50.0 + 50.0 * (net_return_fraction / 0.05).tanh();
    Some(raw.round().clamp(0.0, 100.0) as u8)
}

#[derive(Clone, Debug, Default)]
pub struct NetEdgeLearner {
    buckets: Vec<Bucket>,
    seen_position_ids: HashSet<String>,
    total_recorded: usize,
    /// Recorded outcomes whose cohort is bootstrap. Informational
    /// only: `assess` never reads it, so the cohort mix is always
    /// answerable without changing what the learner authorizes.
    bootstrap_recorded: usize,
}

impl NetEdgeLearner {
    /// Record one fully closed trade. Open/unrealized positions must never be fed here.
    /// Invalid or implausible observations are rejected rather than silently clipped.
    pub fn record_closed(&mut self, outcome: ClosedTradeOutcome) -> Result<(), &'static str> {
        let next_total = self.total_recorded.checked_add(1).ok_or("learner_observation_count_overflow")?;
        let r = outcome.net_return_fraction;
        if !r.is_finite() || !(-1.0..=10.0).contains(&r) {
            return Err("invalid_net_return");
        }
        if outcome.position_id.is_empty() || outcome.position_id.len() > 128 {
            return Err("invalid_position_id");
        }
        if self.seen_position_ids.contains(&outcome.position_id) {
            return Err("duplicate_closed_position");
        }
        if outcome.closed_at_ms == 0 {
            return Err("missing_close_timestamp");
        }
        if outcome.manifest_digest.len() != 64
            || !outcome.manifest_digest.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err("unsealed_outcome_manifest_missing");
        }
        let idx = match self.buckets.iter().position(|b| b.key == outcome.key) {
            Some(i) => i,
            None => {
                if self.buckets.len() >= MAX_BUCKETS {
                    return Err("bucket_capacity_reached");
                }
                self.buckets.push(Bucket {
                    key: outcome.key,
                    outcomes: VecDeque::with_capacity(WINDOW),
                    consecutive_losses: 0,
                });
                self.buckets.len() - 1
            }
        };
        let bucket = &mut self.buckets[idx];
        if bucket.outcomes.back().map(|(ts, _)| outcome.closed_at_ms < *ts).unwrap_or(false) {
            return Err("out_of_order_close_timestamp");
        }
        if r < 0.0 {
            bucket.consecutive_losses = bucket.consecutive_losses.saturating_add(1);
        } else {
            bucket.consecutive_losses = 0;
        }
        bucket.outcomes.push_back((outcome.closed_at_ms, r));
        self.seen_position_ids.insert(outcome.position_id);
        self.total_recorded = next_total;
        if outcome.cohort_source == crate::bootstrap::CohortSource::Bootstrap {
            self.bootstrap_recorded = self.bootstrap_recorded.saturating_add(1);
        }
        while bucket.outcomes.len() > WINDOW {
            bucket.outcomes.pop_front();
        }
        Ok(())
    }

    pub fn recorded_count(&self) -> usize { self.total_recorded }

    /// Recorded outcomes that belong to the bootstrap cohort. The
    /// complement (`recorded_count - bootstrap_recorded_count`) is the
    /// normal cohort; the two always sum to the total.
    pub fn bootstrap_recorded_count(&self) -> usize { self.bootstrap_recorded }

    /// Latest close timestamp across all buckets, 0 when nothing was recorded.
    pub fn last_closed_at_ms(&self) -> u64 {
        self.buckets.iter()
            .flat_map(|bucket| bucket.outcomes.back().map(|(ts, _)| *ts))
            .max().unwrap_or(0)
    }

    /// Serialize the full learner state as a versioned JSON document.
    /// The windowed outcomes, the dedup set and the counters are all
    /// preserved, so restoring this document is exactly equivalent to
    /// replaying the whole history through `record_closed` (same
    /// `assess` per bucket, same `recorded_count`). Buckets keep their
    /// insertion order and `seen_position_ids` is sorted, so the
    /// document is deterministic for a given state.
    pub fn snapshot_json(&self) -> String {
        let mut seen: Vec<&String> = self.seen_position_ids.iter().collect();
        seen.sort();
        let mut out = format!("{{\"version\":{},\"total_recorded\":", LEARNER_SNAPSHOT_VERSION);
        out.push_str(&self.total_recorded.to_string());
        out.push_str(",\"bootstrap_recorded\":");
        out.push_str(&self.bootstrap_recorded.to_string());
        out.push_str(",\"last_closed_at_ms\":");
        out.push_str(&self.last_closed_at_ms().to_string());
        out.push_str(",\"seen_position_ids\":[");
        for (index, id) in seen.iter().enumerate() {
            if index > 0 { out.push(','); }
            out.push('"');
            out.push_str(&json_escape(id));
            out.push('"');
        }
        out.push_str("],\"buckets\":[");
        for (index, bucket) in self.buckets.iter().enumerate() {
            if index > 0 { out.push(','); }
            let last = bucket.outcomes.back().map(|(ts, _)| *ts).unwrap_or(0);
            out.push_str(&format!(
                "{{\"regime\":{},\"setup\":{},\"consecutive_losses\":{},\"last_closed_at_ms\":{},\"outcomes\":[",
                bucket.key.regime, bucket.key.setup, bucket.consecutive_losses, last,
            ));
            for (outcome_index, (ts, value)) in bucket.outcomes.iter().enumerate() {
                if outcome_index > 0 { out.push(','); }
                out.push_str(&format!("[{},{}]", ts, json_number(*value).unwrap_or_else(|_| "0".into())));
            }
            out.push_str("]}");
        }
        out.push_str("]}");
        out
    }

    /// Restore a document produced by `snapshot_json`. Every invariant
    /// that `record_closed` enforces is re-checked here, including the
    /// derived counters (`consecutive_losses`, `last_closed_at_ms`,
    /// `seen_position_ids.len() == total_recorded`); a mismatch fails
    /// closed so a corrupt or hand-edited snapshot can never silently
    /// change what the learner believes. Restoring bypasses the
    /// per-bucket ordering check of `record_closed` only in the sense
    /// that the window contents are taken as stored, already ordered.
    pub fn restore_snapshot_json(input: &str) -> Result<Self, String> {
        let value = parse_json_value_large(input)?;
        Self::restore_snapshot_value(&value)
    }

    pub(crate) fn restore_snapshot_value(value: &Value) -> Result<Self, String> {
        let root = object(value)?;
        if integer_field(root, "version")? != LEARNER_SNAPSHOT_VERSION {
            return Err("unsupported_learner_snapshot_version".into());
        }
        let total_recorded = integer_field(root, "total_recorded")?;
        if total_recorded < 0 {
            return Err("invalid_learner_snapshot_recorded_count".into());
        }
        let seen_values = array(field(root, "seen_position_ids")?)?;
        let mut seen_position_ids = HashSet::new();
        for raw in seen_values {
            let Value::String(id) = raw else {
                return Err("invalid_learner_snapshot_seen_position_id".into());
            };
            if id.is_empty() || id.len() > 128 || !seen_position_ids.insert(id.clone()) {
                return Err("invalid_learner_snapshot_seen_position_id".into());
            }
        }
        if seen_position_ids.len() != total_recorded as usize {
            return Err("learner_snapshot_seen_count_mismatch".into());
        }
        let bucket_values = array(field(root, "buckets")?)?;
        if bucket_values.len() > MAX_BUCKETS {
            return Err("learner_snapshot_bucket_capacity".into());
        }
        let mut buckets = Vec::new();
        let mut keys = HashSet::new();
        for raw in bucket_values {
            let bucket_map = object(raw)?;
            let regime = integer_field(bucket_map, "regime")?;
            let setup = integer_field(bucket_map, "setup")?;
            if !(0..=255).contains(&regime) || !(0..=65535).contains(&setup) {
                return Err("invalid_learner_snapshot_bucket_key".into());
            }
            let key = SetupKey { regime: regime as u8, setup: setup as u16 };
            if !keys.insert(key) {
                return Err("duplicate_learner_snapshot_bucket".into());
            }
            let consecutive_losses = integer_field(bucket_map, "consecutive_losses")?;
            if !(0..=255).contains(&consecutive_losses) {
                return Err("invalid_learner_snapshot_consecutive_losses".into());
            }
            let stored_last = integer_field(bucket_map, "last_closed_at_ms")?;
            if stored_last < 0 {
                return Err("invalid_learner_snapshot_last_closed_at".into());
            }
            let outcome_values = array(field(bucket_map, "outcomes")?)?;
            if outcome_values.len() > WINDOW {
                return Err("learner_snapshot_bucket_window_overflow".into());
            }
            let mut outcomes: VecDeque<(u64, f64)> = VecDeque::new();
            let mut previous_ts: Option<u64> = None;
            for pair in outcome_values {
                let items = array(pair)?;
                if items.len() != 2 {
                    return Err("invalid_learner_snapshot_outcome".into());
                }
                let ts = match &items[0] {
                    Value::Number(raw) | Value::String(raw) => raw.parse::<f64>()
                        .map_err(|_| "invalid_learner_snapshot_outcome_timestamp")?,
                    _ => return Err("invalid_learner_snapshot_outcome_timestamp".into()),
                };
                let value = match &items[1] {
                    Value::Number(raw) | Value::String(raw) => raw.parse::<f64>()
                        .map_err(|_| "invalid_learner_snapshot_outcome_value")?,
                    _ => return Err("invalid_learner_snapshot_outcome_value".into()),
                };
                if ts.fract() != 0.0 || ts <= 0.0 || ts > u64::MAX as f64
                    || !value.is_finite() || !(-1.0..=10.0).contains(&value) {
                    return Err("invalid_learner_snapshot_outcome".into());
                }
                let ts = ts as u64;
                if previous_ts.map(|prev| ts <= prev).unwrap_or(false) {
                    return Err("learner_snapshot_outcomes_out_of_order".into());
                }
                previous_ts = Some(ts);
                outcomes.push_back((ts, value));
            }
            let last = outcomes.back().map(|(ts, _)| *ts).unwrap_or(0);
            if last as i64 != stored_last {
                return Err("learner_snapshot_last_closed_mismatch".into());
            }
            // The loss streak is derived from the window tail; a stored
            // value that disagrees with the outcomes is corrupt, not stale.
            // One exception: when the whole 200-sample window is losses,
            // the live counter also counts losses evicted from the window,
            // so any stored streak at or above the window size is valid.
            let mut recomputed: u8 = 0;
            for (_, value) in outcomes.iter().rev() {
                if *value < 0.0 { recomputed = recomputed.saturating_add(1); }
                else { break; }
            }
            let window_all_losses = outcomes.len() == WINDOW
                && outcomes.iter().all(|(_, value)| *value < 0.0);
            let streak_matches = if window_all_losses {
                (consecutive_losses as usize) >= WINDOW
            } else {
                recomputed == consecutive_losses as u8
            };
            if !streak_matches {
                return Err("learner_snapshot_consecutive_losses_mismatch".into());
            }
            buckets.push(Bucket {
                key,
                outcomes,
                consecutive_losses: consecutive_losses as u8,
            });
        }
        let last_closed = integer_field(root, "last_closed_at_ms")?;
        let computed_last = buckets.iter()
            .flat_map(|bucket| bucket.outcomes.back().map(|(ts, _)| *ts))
            .max().unwrap_or(0);
        if last_closed < 0 || last_closed as u64 != computed_last {
            return Err("learner_snapshot_last_closed_mismatch".into());
        }
        // Bootstrap counter: optional so snapshots written before the
        // lane existed restore with zero — exactly right, since no
        // bootstrap outcome could have been recorded before the lane.
        // A present value must be a plausible count, never above the
        // recorded total; anything else is corrupt.
        let bootstrap_recorded = match root.get("bootstrap_recorded") {
            None => 0usize,
            Some(_) => {
                let value = integer_field(root, "bootstrap_recorded")?;
                if value < 0 || value > total_recorded {
                    return Err("invalid_learner_snapshot_bootstrap_count".into());
                }
                value as usize
            }
        };
        Ok(Self {
            buckets,
            seen_position_ids,
            total_recorded: total_recorded as usize,
            bootstrap_recorded,
        })
    }

    /// True once any bucket assesses as validated. The bootstrap lane
    /// graduates (closes itself) at the first non-None edge, so the
    /// daemon checks this after every learner refresh while the lane
    /// is open.
    pub fn has_validated_edge(&self) -> bool {
        self.buckets.iter().any(|bucket| {
            matches!(self.assess(bucket.key).action, EdgeAction::AllowValidated)
        })
    }

    /// Conservative pooled expectancy across all validated setups in one market regime.
    /// Used for open-position supervision when the original setup label is not available
    /// on the restored position snapshot. Outcomes remain ledger-reconciled and chronological.
    pub fn assess_regime(&self, regime: u8) -> EdgeAssessment {
        let mut outcomes = self.buckets.iter()
            .filter(|bucket| bucket.key.regime == regime)
            .flat_map(|bucket| bucket.outcomes.iter().copied())
            .collect::<Vec<_>>();
        outcomes.sort_by_key(|(closed_at_ms, _)| *closed_at_ms);
        let n = outcomes.len();
        if n == 0 {
            return EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: 0,
                mean_net_return: None, mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.10, reason: "unproven_regime_research_only",
            };
        }
        let mut consecutive_losses = 0u8;
        for (_, value) in &outcomes {
            if *value < 0.0 { consecutive_losses = consecutive_losses.saturating_add(1); }
            else { consecutive_losses = 0; }
        }
        let values = outcomes.iter().map(|(_, value)| *value).collect::<Vec<_>>();
        assess_series(&values, consecutive_losses, &REGIME_SERIES_REASONS)
    }

    pub fn assess(&self, key: SetupKey) -> EdgeAssessment {
        let Some(b) = self.buckets.iter().find(|b| b.key == key) else {
            return EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: 0,
                mean_net_return: None, mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.10, reason: "unproven_setup_research_only",
            };
        };
        let values: Vec<f64> = b.outcomes.iter().map(|(_, r)| *r).collect();
        assess_series(&values, b.consecutive_losses, &BUCKET_SERIES_REASONS)
    }

    /// Bucket keys currently present, in insertion order. Read-only
    /// introspection for shadow estimators (edge_prior); never used
    /// by the authorization path.
    pub fn bucket_keys(&self) -> Vec<SetupKey> {
        self.buckets.iter().map(|bucket| bucket.key).collect()
    }

    /// Chronological window values of one bucket (empty when the
    /// bucket does not exist). Read-only: the returned vector is a
    /// copy, so callers can never mutate learner state through it.
    pub fn bucket_values(&self, key: SetupKey) -> Vec<f64> {
        self.buckets.iter().find(|bucket| bucket.key == key)
            .map(|bucket| bucket.outcomes.iter().map(|(_, value)| *value).collect())
            .unwrap_or_default()
    }

    /// The bucket's stored consecutive-loss counter (0 when the
    /// bucket does not exist). Mirrors the counter `assess` reads.
    pub fn bucket_consecutive_losses(&self, key: SetupKey) -> u8 {
        self.buckets.iter().find(|bucket| bucket.key == key)
            .map(|bucket| bucket.consecutive_losses)
            .unwrap_or(0)
    }

    /// Pooled chronological values across every bucket of a regime,
    /// ordered exactly as `assess_regime` orders them (by close
    /// timestamp). Read-only copy.
    pub fn regime_values(&self, regime: u8) -> Vec<f64> {
        let mut outcomes = self.buckets.iter()
            .filter(|bucket| bucket.key.regime == regime)
            .flat_map(|bucket| bucket.outcomes.iter().copied())
            .collect::<Vec<_>>();
        outcomes.sort_by_key(|(closed_at_ms, _)| *closed_at_ms);
        outcomes.iter().map(|(_, value)| *value).collect()
    }

    /// Combined bucket estimate over `pseudo_values ++ bucket window`
    /// using the exact `assess` math. Shadow-only (edge_prior): the
    /// result is an estimate with a synthetic prior, never an
    /// authorization input.
    pub fn assess_bucket_with_prior(
        &self, key: SetupKey, pseudo_values: &[f64],
    ) -> EdgeAssessment {
        let real = self.bucket_values(key);
        let streak = if real.is_empty() {
            trailing_loss_streak(pseudo_values)
        } else {
            self.bucket_consecutive_losses(key)
        };
        let mut combined = Vec::with_capacity(pseudo_values.len() + real.len());
        combined.extend_from_slice(pseudo_values);
        combined.extend_from_slice(&real);
        assess_series(&combined, streak, &BUCKET_SERIES_REASONS)
    }

    /// Combined pooled-regime estimate over
    /// `pseudo_values ++ pooled regime series` using the exact
    /// `assess_regime` math. Shadow-only (edge_prior).
    pub fn assess_regime_with_prior(
        &self, regime: u8, pseudo_values: &[f64],
    ) -> EdgeAssessment {
        let real = self.regime_values(regime);
        let streak = if real.is_empty() {
            trailing_loss_streak(pseudo_values)
        } else {
            trailing_loss_streak(&real)
        };
        let mut combined = Vec::with_capacity(pseudo_values.len() + real.len());
        combined.extend_from_slice(pseudo_values);
        combined.extend_from_slice(&real);
        assess_series(&combined, streak, &REGIME_SERIES_REASONS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key() -> SetupKey { SetupKey { regime: 2, setup: 17 } }
    fn feed(learner: &mut NetEdgeLearner, n: usize, r: f64) {
        for i in 0..n {
            learner.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("p-{i}"), net_return_fraction: r, closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
    }
    #[test]
    fn net_edge_lcb_above_one_is_capped_not_discarded() {
        // Consistent +200% net closes: LCB > 1 is valid strong
        // evidence and caps at 1.0 instead of vanishing.
        let mut l = NetEdgeLearner::default();
        for i in 0..40 {
            l.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("big-{i}"),
                net_return_fraction: if i % 2 == 0 { 1.99 } else { 2.01 },
                closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        let assessment = l.assess(key());
        assert_eq!(assessment.action, EdgeAction::AllowValidated);
        let lcb = assessment.lower_confidence_bound.unwrap();
        assert!(lcb > 1.0, "fixture LCB must exceed the cap: {lcb}");
        assert_eq!(capped_net_edge_lcb(lcb), Some(1.0));
        assert_eq!(capped_net_edge_lcb(0.02), Some(0.02));
        assert_eq!(capped_net_edge_lcb(0.0), None);
        assert_eq!(capped_net_edge_lcb(-0.01), None);
        assert_eq!(capped_net_edge_lcb(f64::NAN), None);
        assert_eq!(capped_net_edge_lcb(f64::INFINITY), None);
    }

    #[test]
    fn profit_score_is_monotonic_and_break_even_is_fifty() {
        assert_eq!(profit_score_from_net_return(0.0), Some(50));
        assert!(profit_score_from_net_return(0.02).unwrap() > 50);
        assert!(profit_score_from_net_return(-0.02).unwrap() < 50);
        assert!(profit_score_from_net_return(0.04).unwrap() > profit_score_from_net_return(0.01).unwrap());
        assert_eq!(profit_score_from_net_return(f64::NAN), None);
    }

    #[test]
    fn unknown_setup_is_research_only() {
        let a = NetEdgeLearner::default().assess(key());
        assert_eq!(a.action, EdgeAction::ReduceResearchOnly);
        assert_eq!(a.risk_multiplier, 0.10);
    }
    #[test]
    fn negative_net_edge_blocks_setup() {
        let mut l = NetEdgeLearner::default(); feed(&mut l, 40, -0.01);
        assert_eq!(l.assess(key()).action, EdgeAction::Block);
    }
    #[test]
    fn positive_consistent_net_edge_can_pass() {
        let mut l = NetEdgeLearner::default();
        for i in 0..40 {
            l.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("positive-{i}"),
                net_return_fraction: if i % 2 == 0 { 0.019 } else { 0.021 },
                closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        assert_eq!(l.assess(key()).action, EdgeAction::AllowValidated);
    }
    #[test]
    fn mixed_results_reduce_risk_when_uncertain() {
        let mut l = NetEdgeLearner::default();
        for i in 0..40 {
            l.record_closed(ClosedTradeOutcome { key: key(), position_id: format!("p-{i}"),
                net_return_fraction: if (i / 4) % 2 == 0 { 0.02 } else { -0.015 },
                closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        assert_eq!(l.assess(key()).action, EdgeAction::ReduceResearchOnly);
    }
    #[test]
    fn clustered_returns_do_not_receive_iid_confidence_credit() {
        let mut alternating = NetEdgeLearner::default();
        let mut clustered = NetEdgeLearner::default();
        for i in 0..80 {
            let alternating_return = if i % 2 == 0 { 0.007 } else { -0.005 };
            let clustered_return = if (i / 4) % 2 == 0 { 0.007 } else { -0.005 };
            alternating.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("alt-{i}"),
                net_return_fraction: alternating_return, closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
            clustered.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("cluster-{i}"),
                net_return_fraction: clustered_return, closed_at_ms: i as u64 + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        assert_eq!(alternating.assess(key()).action, EdgeAction::AllowValidated);
        assert_eq!(clustered.assess(key()).action, EdgeAction::ReduceResearchOnly);
        assert!(clustered.assess(key()).lower_confidence_bound.unwrap()
            < alternating.assess(key()).lower_confidence_bound.unwrap());
    }

    #[test]
    fn five_consecutive_losses_trigger_cooldown() {
        let mut l = NetEdgeLearner::default(); feed(&mut l, 30, 0.01);
        for i in 0..5 {
            l.record_closed(ClosedTradeOutcome { key: key(), position_id: format!("loss-{i}"),
                net_return_fraction: -0.02, closed_at_ms: 31 + i as u64, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        assert_eq!(l.assess(key()).action, EdgeAction::Block);
    }
    #[test]
    fn rejects_invalid_and_out_of_order_observations() {
        let mut l = NetEdgeLearner::default();
        assert_eq!(l.record_closed(ClosedTradeOutcome { key: key(), position_id: "bad-nan".into(),
            net_return_fraction: f64::NAN, closed_at_ms: 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }), Err("invalid_net_return"));
        l.record_closed(ClosedTradeOutcome { key: key(), position_id: "p-5".into(),
            net_return_fraction: 0.01, closed_at_ms: 5, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        assert_eq!(l.record_closed(ClosedTradeOutcome { key: key(), position_id: "p-4".into(),
            net_return_fraction: 0.01, closed_at_ms: 4, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }), Err("out_of_order_close_timestamp"));
    }
    #[test]
    fn buckets_are_isolated_by_regime_and_setup() {
        let mut l = NetEdgeLearner::default(); feed(&mut l, 40, 0.02);
        let other = SetupKey { regime: 3, setup: 17 };
        assert_eq!(l.assess(other).action, EdgeAction::ReduceResearchOnly);
    }

    #[test]
    fn snapshot_round_trips_and_rejects_tampering() {
        let mut learner = NetEdgeLearner::default();
        // Two buckets, one past the 200-sample window (eviction exercised).
        for i in 0..250u64 {
            learner.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("w-{i}"),
                net_return_fraction: if i % 7 == 0 { -0.01 } else { 0.02 },
                closed_at_ms: i + 1, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        for i in 0..40u64 {
            learner.record_closed(ClosedTradeOutcome {
                key: SetupKey { regime: 1, setup: 3 }, position_id: format!("o-{i}"),
                net_return_fraction: 0.015, closed_at_ms: 1000 + i, manifest_digest: "a".repeat(64), cohort_source: crate::bootstrap::CohortSource::Normal }).unwrap();
        }
        let document = learner.snapshot_json();
        let restored = NetEdgeLearner::restore_snapshot_json(&document).unwrap();
        assert_eq!(restored.recorded_count(), learner.recorded_count());
        assert_eq!(restored.assess(key()), learner.assess(key()));
        assert_eq!(
            restored.assess(SetupKey { regime: 1, setup: 3 }),
            learner.assess(SetupKey { regime: 1, setup: 3 }),
        );
        // Deterministic: restoring and re-serializing reproduces the document.
        assert_eq!(restored.snapshot_json(), document);
        // A tampered version, count or streak fails closed.
        assert!(NetEdgeLearner::restore_snapshot_json(
            &document.replacen("\"version\":2", "\"version\":3", 1)
        ).is_err());
        assert!(NetEdgeLearner::restore_snapshot_json(
            &document.replacen("\"total_recorded\":290", "\"total_recorded\":291", 1)
        ).is_err());
        assert!(NetEdgeLearner::restore_snapshot_json(
            &document.replacen("\"consecutive_losses\":0", "\"consecutive_losses\":3", 1)
        ).is_err());
        assert!(NetEdgeLearner::restore_snapshot_json("not json").is_err());
        assert!(NetEdgeLearner::restore_snapshot_json("{\"version\":1}").is_err());
    }
}
