//! Multi-indicator market interpretation and conservative online learning.
//! Features are normalized, regime-aware and recorded with closed-trade outcomes.
//! The model is deliberately unable to increase risk or authorize live execution.
use crate::market::{atr_percent, ema, rsi, volume_ratio, Candle};
use crate::edge_optimizer::SetupKey;

pub const FEATURE_COUNT: usize = 16;
const MIN_TRAINING_SAMPLES: usize = 100;
const MAX_BUCKETS: usize = 128;
const MAX_SEEN_IDS: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndicatorRegime { Expansion = 0, Range = 1, Distribution = 2, HighVolatility = 3 }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndicatorAlignment { Bullish = 0, Mixed = 1, Bearish = 2 }

#[derive(Clone, Debug, PartialEq)]
pub struct IndicatorAnalysis {
    pub values: [f64; FEATURE_COUNT],
    pub regime: IndicatorRegime,
    pub alignment: IndicatorAlignment,
    pub bullish_votes: u8,
    pub bearish_votes: u8,
    pub conflict_ratio: f64,
    pub trend_strength: f64,
    pub volatility_ratio: f64,
}

impl IndicatorAnalysis {
    /// Stable evidence payload embedded in the immutable entry decision.
    pub fn to_json(&self) -> String {
        let values = self.values.iter().map(|v| format!("{:.10}", v)).collect::<Vec<_>>().join(",");
        format!(
            "{{\"version\":1,\"regime\":{},\"alignment\":{},\"bullish_votes\":{},\"bearish_votes\":{},\"conflict_ratio\":{:.8},\"trend_strength\":{:.8},\"volatility_ratio\":{:.8},\"values\":[{}]}}",
            self.regime as u8, self.alignment as u8, self.bullish_votes, self.bearish_votes,
            self.conflict_ratio, self.trend_strength, self.volatility_ratio, values
        )
    }
}

fn clamp(v: f64, lo: f64, hi: f64) -> f64 { v.max(lo).min(hi) }
fn pct(a: f64, b: f64) -> f64 { if b.abs() <= f64::EPSILON { 0.0 } else { (a / b - 1.0) * 100.0 } }
fn safe_mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() || values.iter().any(|v| !v.is_finite()) { None }
    else { Some(values.iter().sum::<f64>() / values.len() as f64) }
}
fn standard_deviation(values: &[f64], mean: f64) -> Option<f64> {
    if values.len() < 2 { return None; }
    Some((values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (values.len() - 1) as f64).sqrt())
}

/// Interpret price, trend, momentum, volatility, volume, VWAP, band location and
/// candle pressure together. Requires 35 valid candles; missing data is not imputed.
pub fn analyze(candles: &[Candle]) -> Option<IndicatorAnalysis> {
    if candles.len() < 35 || candles.iter().any(|c| !c.is_valid()) { return None; }
    let closes: Vec<f64> = candles.iter().map(|c| c.close).collect();
    let volumes: Vec<f64> = candles.iter().map(|c| c.volume).collect();
    let last = *candles.last()?;
    let fast = ema(&closes, 5)?;
    let medium = ema(&closes, 13)?;
    let slow = ema(&closes, 34)?;
    let prior_fast = ema(&closes[..closes.len()-1], 5)?;
    let rsi14 = rsi(&closes, 14)?;
    let macd_line = ema(&closes, 12)? - ema(&closes, 26)?;
    let macd_signal = {
        let mut line = Vec::new();
        for end in 26..=closes.len() {
            line.push(ema(&closes[..end], 12)? - ema(&closes[..end], 26)?);
        }
        ema(&line, 9)?
    };
    let atr7 = atr_percent(candles, 7)?;
    let atr21 = atr_percent(candles, 21)?;
    let vol_ratio = volume_ratio(candles, 20)?;
    let recent = &candles[candles.len()-20..];
    let recent_closes: Vec<f64> = recent.iter().map(|c| c.close).collect();
    let band_mean = safe_mean(&recent_closes)?;
    let band_sd = standard_deviation(&recent_closes, band_mean)?;
    if last.close <= 0.0 || band_sd.is_none() { return None; }
    let band_sd = band_sd?;
    let band_position = if band_sd > 0.0 { (last.close - band_mean) / (2.0 * band_sd) } else { 0.0 };
    let band_width = 4.0 * band_sd / band_mean;
    let vwap_volume = recent.iter().map(|c| c.volume).sum::<f64>();
    if vwap_volume <= 0.0 { return None; }
    let vwap = recent.iter().map(|c| ((c.high+c.low+c.close)/3.0)*c.volume).sum::<f64>() / vwap_volume;
    let returns = |n: usize| -> f64 {
        if closes.len() <= n { 0.0 } else { pct(last.close, closes[closes.len()-1-n]) }
    };
    let range = (last.high-last.low).max(f64::EPSILON);
    let body = (last.close-last.open) / range;
    let upper_wick = (last.high-last.open.max(last.close)) / range;
    let lower_wick = (last.open.min(last.close)-last.low) / range;
    let trend_fast = pct(fast, medium);
    let trend_slow = pct(medium, slow);
    let volatility_ratio = if atr21 > 0.0 { atr7 / atr21 } else { 1.0 };
    let volume_signal = (vol_ratio.max(0.0001).ln() / 2.0).clamp(-1.0, 1.0);
    let values = [
        clamp(trend_fast / 5.0, -1.0, 1.0),
        clamp(trend_slow / 5.0, -1.0, 1.0),
        clamp(pct(fast, prior_fast) / 3.0, -1.0, 1.0),
        clamp((rsi14 - 50.0) / 50.0, -1.0, 1.0),
        clamp((macd_line / last.close * 100.0) / 5.0, -1.0, 1.0),
        clamp(((macd_line-macd_signal) / last.close * 100.0) / 3.0, -1.0, 1.0),
        clamp(atr7 / 20.0, 0.0, 1.0),
        clamp((volatility_ratio-1.0) / 2.0, -1.0, 1.0),
        volume_signal,
        clamp(band_position, -1.0, 1.0),
        clamp(band_width / 0.5, 0.0, 1.0),
        clamp(pct(last.close, vwap) / 10.0, -1.0, 1.0),
        clamp(returns(3) / 10.0, -1.0, 1.0),
        clamp(returns(8) / 20.0, -1.0, 1.0),
        clamp(body, -1.0, 1.0),
        clamp(lower_wick-upper_wick, -1.0, 1.0),
    ];
    if values.iter().any(|v| !v.is_finite()) { return None; }

    let vote_indices = [0usize,1,2,3,4,5,8,9,11,12,13,14,15];
    let bullish = vote_indices.iter().filter(|&&i| values[i] > 0.12).count() as u8;
    let bearish = vote_indices.iter().filter(|&&i| values[i] < -0.12).count() as u8;
    let total = bullish + bearish;
    let conflict_ratio = if total == 0 { 0.5 } else { bullish.min(bearish) as f64 / total as f64 };
    let alignment = if bullish >= 8 && bullish > bearish.saturating_mul(2) {
        IndicatorAlignment::Bullish
    } else if bearish >= 8 && bearish > bullish.saturating_mul(2) {
        IndicatorAlignment::Bearish
    } else { IndicatorAlignment::Mixed };
    let trend_strength = (values[0].abs()+values[1].abs()+values[2].abs())/3.0;
    let regime = if volatility_ratio > 1.8 {
        IndicatorRegime::HighVolatility
    } else if alignment == IndicatorAlignment::Bearish && values[8] > 0.25 {
        IndicatorRegime::Distribution
    } else if trend_strength > 0.25 && alignment == IndicatorAlignment::Bullish {
        IndicatorRegime::Expansion
    } else { IndicatorRegime::Range };
    Some(IndicatorAnalysis {
        values, regime, alignment, bullish_votes: bullish, bearish_votes: bearish,
        conflict_ratio, trend_strength, volatility_ratio,
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct IndicatorTrainingSample {
    pub key: SetupKey,
    pub position_id: String,
    pub values: [f64; FEATURE_COUNT],
    pub net_return_fraction: f64,
    pub closed_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct IndicatorAssessment {
    pub expected_net_return: Option<f64>,
    pub lower_bound: Option<f64>,
    pub samples: usize,
    pub allow_validated: bool,
    pub research_only: bool,
    pub reason: &'static str,
}

#[derive(Clone, Debug)]
struct ModelBucket {
    key: SetupKey,
    weights: [f64; FEATURE_COUNT + 1],
    samples: usize,
    residual_mse: f64,
    last_closed_at_ms: u64,
    seen: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AdaptiveIndicatorLearner { buckets: Vec<ModelBucket> }

impl AdaptiveIndicatorLearner {
    fn predict(weights: &[f64; FEATURE_COUNT+1], values: &[f64; FEATURE_COUNT]) -> f64 {
        let mut result = weights[FEATURE_COUNT];
        for i in 0..FEATURE_COUNT { result += weights[i] * values[i]; }
        result
    }

    pub fn record_closed(&mut self, sample: IndicatorTrainingSample) -> Result<(), &'static str> {
        if sample.position_id.is_empty() || sample.position_id.len() > 128 || sample.closed_at_ms == 0
            || !sample.net_return_fraction.is_finite()
            || !(-1.0..=10.0).contains(&sample.net_return_fraction)
            || sample.values.iter().any(|v| !v.is_finite() || !(-1.0..=1.0).contains(v)) {
            return Err("invalid_indicator_training_sample");
        }
        let idx = match self.buckets.iter().position(|b| b.key == sample.key) {
            Some(i) => i,
            None => {
                if self.buckets.len() >= MAX_BUCKETS { return Err("indicator_model_bucket_capacity"); }
                self.buckets.push(ModelBucket {
                    key: sample.key, weights: [0.0; FEATURE_COUNT+1],
                    samples: 0, residual_mse: 0.01, last_closed_at_ms: 0, seen: Vec::new(),
                });
                self.buckets.len()-1
            }
        };
        let bucket = &mut self.buckets[idx];
        if bucket.seen.iter().any(|id| id == &sample.position_id) {
            return Err("duplicate_indicator_training_position");
        }
        if sample.closed_at_ms < bucket.last_closed_at_ms {
            return Err("out_of_order_indicator_training_sample");
        }
        let prediction = Self::predict(&bucket.weights, &sample.values);
        let target = clamp(sample.net_return_fraction, -0.50, 0.50);
        let error = target - prediction;
        let alpha = if bucket.samples < 100 { 0.015 } else { 0.005 };
        for i in 0..FEATURE_COUNT {
            bucket.weights[i] = clamp(
                bucket.weights[i] + alpha * (error * sample.values[i] - 0.01 * bucket.weights[i]),
                -2.0, 2.0,
            );
        }
        bucket.weights[FEATURE_COUNT] = clamp(
            bucket.weights[FEATURE_COUNT] + alpha * error, -0.25, 0.25
        );
        let beta = if bucket.samples == 0 { 1.0 } else { 0.05 };
        bucket.residual_mse = (1.0-beta)*bucket.residual_mse + beta*error*error;
        bucket.samples = bucket.samples.saturating_add(1);
        bucket.last_closed_at_ms = sample.closed_at_ms;
        bucket.seen.push(sample.position_id);
        if bucket.seen.len() > MAX_SEEN_IDS { bucket.seen.remove(0); }
        Ok(())
    }

    pub fn assess(&self, key: SetupKey, values: &[f64; FEATURE_COUNT]) -> IndicatorAssessment {
        if values.iter().any(|v| !v.is_finite() || !(-1.0..=1.0).contains(v)) {
            return IndicatorAssessment { expected_net_return: None, lower_bound: None, samples: 0,
                allow_validated: false, research_only: false, reason: "invalid_indicator_features" };
        }
        let Some(bucket) = self.buckets.iter().find(|b| b.key == key) else {
            return IndicatorAssessment { expected_net_return: None, lower_bound: None, samples: 0,
                allow_validated: false, research_only: true, reason: "indicator_model_untrained" };
        };
        let prediction = Self::predict(&bucket.weights, values);
        let lower = prediction - 1.96 * bucket.residual_mse.max(0.0).sqrt();
        if bucket.samples < MIN_TRAINING_SAMPLES {
            return IndicatorAssessment { expected_net_return: Some(prediction), lower_bound: Some(lower),
                samples: bucket.samples, allow_validated: false, research_only: true,
                reason: "indicator_model_insufficient_history" };
        }
        if !prediction.is_finite() || !lower.is_finite() {
            return IndicatorAssessment { expected_net_return: None, lower_bound: None, samples: bucket.samples,
                allow_validated: false, research_only: false, reason: "indicator_model_non_finite" };
        }
        if prediction <= 0.0 {
            IndicatorAssessment { expected_net_return: Some(prediction), lower_bound: Some(lower),
                samples: bucket.samples, allow_validated: false, research_only: false,
                reason: "indicator_model_negative_net_edge" }
        } else if lower <= 0.0 {
            IndicatorAssessment { expected_net_return: Some(prediction), lower_bound: Some(lower),
                samples: bucket.samples, allow_validated: false, research_only: true,
                reason: "indicator_model_edge_uncertain" }
        } else {
            IndicatorAssessment { expected_net_return: Some(prediction), lower_bound: Some(lower),
                samples: bucket.samples, allow_validated: true, research_only: false,
                reason: "indicator_model_positive_net_edge" }
        }
    }

    pub fn recorded_count(&self) -> usize {
        self.buckets.iter().map(|b| b.samples).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn candle(v: f64, volume: f64) -> Candle {
        Candle { open:v-0.1, high:v+0.2, low:v-0.2, close:v, volume }
    }
    fn key() -> SetupKey { SetupKey { regime:0, setup:7 } }
    fn sample(id: usize, ret: f64) -> IndicatorTrainingSample {
        IndicatorTrainingSample { key:key(), position_id:format!("p-{id}"),
            values:[0.5; FEATURE_COUNT], net_return_fraction:ret, closed_at_ms:id as u64 }
    }
    #[test]
    fn interprets_multiple_indicators_and_rejects_short_history() {
        let candles=(0..40).map(|i| candle(10.0+i as f64*0.1, 100.0+i as f64)).collect::<Vec<_>>();
        let a=analyze(&candles).unwrap();
        assert_eq!(a.alignment, IndicatorAlignment::Bullish);
        assert!(a.bullish_votes > a.bearish_votes);
        assert!(analyze(&candles[..20]).is_none());
    }
    #[test]
    fn invalid_candle_data_is_not_imputed() {
        let mut candles=(0..40).map(|i| candle(10.0+i as f64*0.1, 10.0)).collect::<Vec<_>>();
        candles[5].volume=f64::NAN;
        assert!(analyze(&candles).is_none());
    }
    #[test]
    fn model_stays_research_only_until_one_hundred_closed_outcomes() {
        let mut learner=AdaptiveIndicatorLearner::default();
        for i in 1..100 { learner.record_closed(sample(i,0.05)).unwrap(); }
        let a=learner.assess(key(), &[0.5;FEATURE_COUNT]);
        assert!(a.research_only && !a.allow_validated);
        learner.record_closed(sample(100,0.05)).unwrap();
        let a=learner.assess(key(), &[0.5;FEATURE_COUNT]);
        assert!(a.allow_validated);
    }
    #[test]
    fn negative_net_outcomes_are_learned_and_can_block() {
        let mut learner=AdaptiveIndicatorLearner::default();
        for i in 1..=120 { learner.record_closed(sample(i,-0.05)).unwrap(); }
        let a=learner.assess(key(), &[0.5;FEATURE_COUNT]);
        assert!(!a.allow_validated);
    }
    #[test]
    fn duplicate_and_out_of_order_samples_are_rejected() {
        let mut learner=AdaptiveIndicatorLearner::default();
        learner.record_closed(sample(2,0.01)).unwrap();
        assert_eq!(learner.record_closed(sample(2,0.01)), Err("duplicate_indicator_training_position"));
        assert_eq!(learner.record_closed(sample(1,0.01)), Err("out_of_order_indicator_training_sample"));
    }
}
