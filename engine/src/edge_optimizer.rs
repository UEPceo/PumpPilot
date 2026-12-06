//! Conservative, closed-trade-only adaptation of strategy eligibility.
//! Outcomes must be realized net returns after all fees, slippage and failed-fill costs.
//! This module does not predict returns and never changes production thresholds automatically.
use std::collections::{HashSet, VecDeque};
use crate::statistics::mean_hac_lower_bound_95;

const WINDOW: usize = 200;
const MIN_SAMPLES: usize = 30;
const MAX_BUCKETS: usize = 128;
const MAX_CONSECUTIVE_LOSSES: u8 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    pub lower_confidence_bound: Option<f64>,
    pub risk_multiplier: f64,
    pub reason: &'static str,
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
        while bucket.outcomes.len() > WINDOW {
            bucket.outcomes.pop_front();
        }
        Ok(())
    }

    pub fn recorded_count(&self) -> usize { self.total_recorded }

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
        if consecutive_losses >= MAX_CONSECUTIVE_LOSSES {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None,
                mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.0, reason: "five_consecutive_regime_net_losses_cooldown",
            };
        }
        let mean_profit_score = outcomes.iter()
            .map(|(_, value)| profit_score_from_net_return(*value).unwrap_or(0) as f64)
            .sum::<f64>() / n as f64;
        if n < MIN_SAMPLES {
            return EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: n,
                mean_net_return: None, mean_profit_score: Some(mean_profit_score),
                lower_confidence_bound: None, risk_multiplier: 0.10,
                reason: "insufficient_regime_closed_trade_sample",
            };
        }
        let values = outcomes.iter().map(|(_, value)| *value).collect::<Vec<_>>();
        let Some(estimate) = mean_hac_lower_bound_95(&values) else {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None,
                mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.0, reason: "invalid_regime_hac_edge_statistics",
            };
        };
        if !estimate.mean.is_finite() || !estimate.lower_bound_95.is_finite() {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None,
                mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.0, reason: "non_finite_regime_edge_statistics",
            };
        }
        if estimate.mean <= 0.0 {
            EdgeAssessment {
                action: EdgeAction::Block, sample_count: n,
                mean_net_return: Some(estimate.mean), mean_profit_score: Some(mean_profit_score),
                lower_confidence_bound: Some(estimate.lower_bound_95), risk_multiplier: 0.0,
                reason: "negative_or_zero_regime_net_edge",
            }
        } else if estimate.lower_bound_95 <= 0.0 {
            EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: n,
                mean_net_return: Some(estimate.mean), mean_profit_score: Some(mean_profit_score),
                lower_confidence_bound: Some(estimate.lower_bound_95), risk_multiplier: 0.25,
                reason: "positive_regime_mean_but_edge_not_statistically_clear",
            }
        } else {
            EdgeAssessment {
                action: EdgeAction::AllowValidated, sample_count: n,
                mean_net_return: Some(estimate.mean), mean_profit_score: Some(mean_profit_score),
                lower_confidence_bound: Some(estimate.lower_bound_95), risk_multiplier: 1.0,
                reason: "positive_regime_lower_bound_net_edge",
            }
        }
    }

    pub fn assess(&self, key: SetupKey) -> EdgeAssessment {
        let Some(b) = self.buckets.iter().find(|b| b.key == key) else {
            return EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: 0,
                mean_net_return: None, mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.10, reason: "unproven_setup_research_only",
            };
        };
        let n = b.outcomes.len();
        let mean_profit_score = b.outcomes.iter()
            .map(|(_, r)| profit_score_from_net_return(*r).unwrap_or(0) as f64)
            .sum::<f64>() / n.max(1) as f64;
        if b.consecutive_losses >= MAX_CONSECUTIVE_LOSSES {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None, mean_profit_score: None,
                lower_confidence_bound: None, risk_multiplier: 0.0,
                reason: "five_consecutive_net_losses_cooldown",
            };
        }
        if n < MIN_SAMPLES {
            return EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: n,
                mean_net_return: None, mean_profit_score: None, lower_confidence_bound: None,
                risk_multiplier: 0.10, reason: "insufficient_closed_trade_sample",
            };
        }
        // Returns are chronological. Newey-West/HAC widens uncertainty when
        // neighbouring trades co-move, avoiding an iid assumption in clustered launches.
        let values: Vec<f64> = b.outcomes.iter().map(|(_, r)| *r).collect();
        let Some(estimate) = mean_hac_lower_bound_95(&values) else {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None, mean_profit_score: None,
                lower_confidence_bound: None, risk_multiplier: 0.0,
                reason: "invalid_hac_edge_statistics",
            };
        };
        let mean = estimate.mean;
        let lcb = estimate.lower_bound_95;
        if !mean.is_finite() || !lcb.is_finite() {
            return EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: None, mean_profit_score: None,
                lower_confidence_bound: None, risk_multiplier: 0.0,
                reason: "non_finite_edge_statistics",
            };
        }
        if mean <= 0.0 {
            EdgeAssessment {
                action: EdgeAction::Block, sample_count: n, mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score),
                lower_confidence_bound: Some(lcb), risk_multiplier: 0.0,
                reason: "negative_or_zero_mean_net_edge",
            }
        } else if lcb <= 0.0 {
            EdgeAssessment {
                action: EdgeAction::ReduceResearchOnly, sample_count: n,
                mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score), lower_confidence_bound: Some(lcb),
                risk_multiplier: 0.25, reason: "positive_mean_but_edge_not_statistically_clear",
            }
        } else {
            EdgeAssessment {
                action: EdgeAction::AllowValidated, sample_count: n,
                mean_net_return: Some(mean), mean_profit_score: Some(mean_profit_score), lower_confidence_bound: Some(lcb),
                risk_multiplier: 1.0, reason: "positive_lower_bound_net_edge",
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key() -> SetupKey { SetupKey { regime: 2, setup: 17 } }
    fn feed(learner: &mut NetEdgeLearner, n: usize, r: f64) {
        for i in 0..n {
            learner.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("p-{i}"), net_return_fraction: r, closed_at_ms: i as u64 + 1,
            }).unwrap();
        }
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
                closed_at_ms: i as u64 + 1,
            }).unwrap();
        }
        assert_eq!(l.assess(key()).action, EdgeAction::AllowValidated);
    }
    #[test]
    fn mixed_results_reduce_risk_when_uncertain() {
        let mut l = NetEdgeLearner::default();
        for i in 0..40 {
            l.record_closed(ClosedTradeOutcome { key: key(), position_id: format!("p-{i}"),
                net_return_fraction: if (i / 4) % 2 == 0 { 0.02 } else { -0.015 },
                closed_at_ms: i as u64 + 1 }).unwrap();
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
                net_return_fraction: alternating_return, closed_at_ms: i as u64 + 1,
            }).unwrap();
            clustered.record_closed(ClosedTradeOutcome {
                key: key(), position_id: format!("cluster-{i}"),
                net_return_fraction: clustered_return, closed_at_ms: i as u64 + 1,
            }).unwrap();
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
                net_return_fraction: -0.02, closed_at_ms: 31 + i as u64 }).unwrap();
        }
        assert_eq!(l.assess(key()).action, EdgeAction::Block);
    }
    #[test]
    fn rejects_invalid_and_out_of_order_observations() {
        let mut l = NetEdgeLearner::default();
        assert_eq!(l.record_closed(ClosedTradeOutcome { key: key(), position_id: "bad-nan".into(),
            net_return_fraction: f64::NAN, closed_at_ms: 1 }), Err("invalid_net_return"));
        l.record_closed(ClosedTradeOutcome { key: key(), position_id: "p-5".into(),
            net_return_fraction: 0.01, closed_at_ms: 5 }).unwrap();
        assert_eq!(l.record_closed(ClosedTradeOutcome { key: key(), position_id: "p-4".into(),
            net_return_fraction: 0.01, closed_at_ms: 4 }), Err("out_of_order_close_timestamp"));
    }
    #[test]
    fn buckets_are_isolated_by_regime_and_setup() {
        let mut l = NetEdgeLearner::default(); feed(&mut l, 40, 0.02);
        let other = SetupKey { regime: 3, setup: 17 };
        assert_eq!(l.assess(other).action, EdgeAction::ReduceResearchOnly);
    }
}
