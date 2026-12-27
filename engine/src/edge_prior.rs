//! Educational prior for the NetEdgeLearner — SHADOW ONLY (F1–F3,
//! design 2026-12-27, issue #500).
//!
//! A prior is *knowledge*, not *evidence*: a small, discounted,
//! inseparably labelled belief built offline from counterfactual
//! shadow price paths (`paper_strategy_shadow_outcomes`). It lives
//! OUTSIDE `NetEdgeLearner`: nothing in this module can record an
//! outcome, mutate the learner, or be read by `assess` /
//! `learner_edge_for`. The combined estimator below only ever
//! *reports* an estimate next to the real-only assessment; the
//! authorization path is bit-identical with or without a prior
//! (invariant I1, pinned by tests).
//!
//! Hard bounds, validated at parse time (a violation invalidates the
//! whole artifact, never a silent clamp):
//! - `kappa` (effective pseudo-sample size) is 1..=10 — at most
//!   `MIN_SAMPLES / 3`, so a prior alone can never reach the sample
//!   minimum (I2) and at the first combined estimate at least 2/3 of
//!   the sample is real.
//! - Pseudo-values are the deterministic equispaced quantiles of the
//!   net shadow pool and carry its real dispersion; a constant prior
//!   would make the HAC estimate `None` by the statistics module's
//!   own anti-fabricated-certainty guard.
//! - The prior decays with a 30-day half-life and retires itself
//!   (`expired`) below one effective pseudo-value; a miscalibration
//!   detector retires it (`miscalibrated`) as soon as real outcomes
//!   disagree with it beyond noise or across zero.
//!
//! Every serialized combined assessment carries the provenance triple
//! `(n_real, kappa_eff, prior_mean)` and `source: "synthetic_prior"`
//! (I3): there is no serialization of a combined estimate without
//! them.

use crate::edge_optimizer::{EdgeAction, EdgeAssessment, NetEdgeLearner, SetupKey};
use crate::paper_snapshot::{
    array, field, integer_field, json_escape, json_number, number, object,
    parse_json_value_large, string, Value,
};

/// The only source label a prior artifact or combined assessment may
/// ever carry.
pub const PRIOR_SOURCE: &str = "synthetic_prior";
/// Default pseudo-sample size chosen by the constructor.
pub const DEFAULT_KAPPA: usize = 5;
/// Hard maximum pseudo-sample size: `MIN_SAMPLES / 3` of the learner.
pub const MAX_KAPPA: usize = 10;
/// Calendar half-life of the prior's effective size, in days.
pub const PRIOR_HALF_LIFE_DAYS: f64 = 30.0;
/// A combined positive signal is only a *review trigger* once this
/// many real outcomes exist in the scope (design §2.5). It never
/// authorizes anything.
pub const SIGNAL_REVIEW_MIN_REAL: usize = 20;
/// Miscalibration detector: minimum real sample for the distance test.
pub const MISCALIBRATION_MIN_REAL_DISTANCE: usize = 10;
/// Miscalibration detector: minimum real sample for the sign test.
pub const MISCALIBRATION_MIN_REAL_SIGN: usize = 15;

const DAY_MS: u64 = 86_400_000;

/// Lifecycle state of a prior as seen by the shadow estimator. `Ok`
/// means the prior contributes its decayed pseudo-values; the other
/// two states contribute zero and exist so the read surface can say
/// *why* the system is back to exactly today's behaviour (I5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PriorStatus {
    Ok,
    Expired,
    Miscalibrated,
}

impl PriorStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            PriorStatus::Ok => "ok",
            PriorStatus::Expired => "expired",
            PriorStatus::Miscalibrated => "miscalibrated",
        }
    }
}

/// A versioned prior artifact, built offline by
/// `collector/build_bucket_prior.py` (F1) and served read-only by the
/// ledger API. Scope is one market regime, or `None` for the pooled
/// artifact that seeds every regime identically (the only scope the
/// current shadow data supports: it carries no per-regime labels).
#[derive(Clone, Debug, PartialEq)]
pub struct BucketPrior {
    pub version: i64,
    pub regime: Option<u8>,
    pub kappa: usize,
    pub pseudo_values: Vec<f64>,
    pub prior_mean: f64,
    pub built_at_ms: u64,
    pub dataset_digest: String,
}

impl BucketPrior {
    /// Parse and validate an artifact document. Any violation fails
    /// the whole artifact closed: an invalid prior is no prior.
    pub fn from_json(input: &str) -> Result<Self, String> {
        let value = parse_json_value_large(input)?;
        let root = object(&value)?;
        if string(root, "source")? != PRIOR_SOURCE {
            return Err("edge_prior_source_mismatch".into());
        }
        if string(root, "scope")? != "regime" {
            return Err("edge_prior_scope_unsupported".into());
        }
        let status = string(root, "status")?;
        if status != "active" {
            return Err("edge_prior_not_active".into());
        }
        let version = integer_field(root, "artifact_version")?;
        if version <= 0 {
            return Err("edge_prior_invalid_version".into());
        }
        let regime = match root.get("regime") {
            None | Some(Value::Null) => None,
            Some(_) => {
                let raw = integer_field(root, "regime")?;
                if !(0..=255).contains(&raw) {
                    return Err("edge_prior_invalid_regime".into());
                }
                Some(raw as u8)
            }
        };
        let kappa_raw = integer_field(root, "kappa")?;
        if !(1..=MAX_KAPPA as i64).contains(&kappa_raw) {
            return Err("edge_prior_kappa_out_of_bounds".into());
        }
        let kappa = kappa_raw as usize;
        let raw_values = array(field(root, "pseudo_values")?)?;
        if raw_values.len() != kappa {
            return Err("edge_prior_pseudo_count_mismatch".into());
        }
        let mut pseudo_values = Vec::with_capacity(kappa);
        for raw in raw_values {
            let v = match raw {
                Value::Number(text) | Value::String(text) => {
                    text.parse::<f64>().map_err(|_| "edge_prior_invalid_pseudo_value")?
                }
                _ => return Err("edge_prior_invalid_pseudo_value".into()),
            };
            if !v.is_finite() || !(-1.0..=10.0).contains(&v) {
                return Err("edge_prior_pseudo_value_out_of_range".into());
            }
            pseudo_values.push(v);
        }
        let prior_mean = number(root, "prior_mean")?;
        let actual_mean = pseudo_values.iter().sum::<f64>() / kappa as f64;
        if (actual_mean - prior_mean).abs() > 1e-6 * actual_mean.abs().max(1.0) {
            return Err("edge_prior_mean_mismatch".into());
        }
        let built_at_ms_raw = integer_field(root, "built_at_ms")?;
        if built_at_ms_raw <= 0 {
            return Err("edge_prior_invalid_built_at".into());
        }
        let dataset = object(field(root, "dataset")?)?;
        let digest = string(dataset, "digest")?;
        if digest.len() != 64
            || !digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("edge_prior_invalid_dataset_digest".into());
        }
        Ok(Self {
            version,
            regime,
            kappa,
            pseudo_values,
            prior_mean,
            built_at_ms: built_at_ms_raw as u64,
            dataset_digest: digest,
        })
    }

    /// Effective pseudo-sample size at `now_ms` after the 30-day
    /// half-life decay. Below one effective pseudo-value the prior is
    /// expired and contributes nothing.
    pub fn kappa_eff(&self, now_ms: u64) -> f64 {
        let age_days = now_ms.saturating_sub(self.built_at_ms) as f64 / DAY_MS as f64;
        self.kappa as f64 * 0.5f64.powf(age_days / PRIOR_HALF_LIFE_DAYS)
    }

    /// Whether the calendar decay alone has retired this prior.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.kappa_eff(now_ms) < 1.0
    }

    /// The pseudo-values that actually enter a combined estimate at
    /// `now_ms`: `floor(kappa_eff)` of them, chosen as an equispaced
    /// subset so the pool's dispersion survives the decay (a prefix
    /// of the sorted quantiles would bias the subset low). Empty
    /// when the prior is expired.
    pub fn effective_pseudo_values(&self, now_ms: u64) -> Vec<f64> {
        let eff = self.kappa_eff(now_ms);
        if eff < 1.0 {
            return Vec::new();
        }
        let k = (eff.floor() as usize).min(self.kappa);
        if k >= self.kappa {
            return self.pseudo_values.clone();
        }
        if k == 1 {
            return vec![self.pseudo_values[self.kappa / 2]];
        }
        (0..k)
            .map(|i| {
                let idx = (i * (self.kappa - 1)) as f64 / (k - 1) as f64;
                self.pseudo_values[idx.round() as usize]
            })
            .collect()
    }

    /// Whether this artifact seeds the given regime: a pooled
    /// artifact (regime `None`) seeds every regime; a scoped one
    /// only its own.
    pub fn applies_to(&self, regime: u8) -> bool {
        self.regime.map(|own| own == regime).unwrap_or(true)
    }
}

/// Miscalibration detector (design §3.2). Compares the real-only
/// pooled mean of one regime against the prior mean:
/// - with at least 10 real outcomes, a distance beyond two pooled
///   standard errors means the prior describes another market;
/// - with at least 15, real and prior means on opposite sides of
///   zero is decisive on its own.
/// Either condition retires the prior until human review.
pub fn prior_miscalibrated(prior_mean: f64, real_values: &[f64]) -> bool {
    let n = real_values.len();
    if n < MISCALIBRATION_MIN_REAL_DISTANCE || !prior_mean.is_finite() {
        return false;
    }
    let mean = real_values.iter().sum::<f64>() / n as f64;
    if !mean.is_finite() {
        return false;
    }
    if n >= MISCALIBRATION_MIN_REAL_SIGN
        && ((mean > 0.0 && prior_mean < 0.0) || (mean < 0.0 && prior_mean > 0.0))
    {
        return true;
    }
    if n < 2 {
        return false;
    }
    let variance = real_values.iter()
        .map(|value| (value - mean) * (value - mean))
        .sum::<f64>() / (n - 1) as f64;
    if !variance.is_finite() || variance <= 0.0 {
        return false;
    }
    let standard_error = (variance / n as f64).sqrt();
    (mean - prior_mean).abs() > 2.0 * standard_error
}

/// One combined (prior + real) estimate, always reported next to the
/// real-only assessment it must never be confused with.
#[derive(Clone, Debug, PartialEq)]
pub struct PriorAssessment {
    /// `"synthetic_prior"` — inseparable from the estimate (I3).
    pub source: &'static str,
    pub n_real: usize,
    pub kappa_eff: f64,
    pub prior_mean: f64,
    pub prior_status: PriorStatus,
    pub combined: EdgeAssessment,
    pub real_only: EdgeAssessment,
    /// Combined LCB > 0 with at least `SIGNAL_REVIEW_MIN_REAL` real
    /// outcomes: a human-review trigger only, never an authorization.
    pub signal_review: bool,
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

fn assessment_json(assessment: &EdgeAssessment) -> String {
    format!(
        "{{\"action\":\"{}\",\"sample_count\":{},\"mean_net_return\":{},\"lower_confidence_bound\":{},\"reason\":\"{}\"}}",
        action_str(assessment.action),
        assessment.sample_count,
        opt_number(assessment.mean_net_return),
        opt_number(assessment.lower_confidence_bound),
        json_escape(assessment.reason),
    )
}

impl PriorAssessment {
    /// Serialize with the provenance triple always present (I3):
    /// there is no code path that emits a combined estimate without
    /// `source`, `n_real`, `kappa_eff` and `prior_mean`.
    pub fn to_json(&self, scope: &str, regime: u8, setup: Option<u16>) -> String {
        let setup_json = match setup {
            Some(value) => value.to_string(),
            None => "null".into(),
        };
        format!(
            "{{\"scope\":\"{}\",\"regime\":{},\"setup\":{},\"source\":\"{}\",\"n_real\":{},\"kappa_eff\":{},\"prior_mean\":{},\"prior_status\":\"{}\",\"signal_review\":{},\"combined\":{},\"real_only\":{}}}",
            scope,
            regime,
            setup_json,
            self.source,
            self.n_real,
            json_number(self.kappa_eff).unwrap_or_else(|_| "0".into()),
            json_number(self.prior_mean).unwrap_or_else(|_| "0".into()),
            self.prior_status.as_str(),
            self.signal_review,
            assessment_json(&self.combined),
            assessment_json(&self.real_only),
        )
    }
}

/// The shadow computation for one cycle: detector first (a
/// miscalibrated prior contributes zero everywhere), then one pooled
/// regime assessment per regime present in the learner and one
/// combined assessment per bucket.
#[derive(Clone, Debug, PartialEq)]
pub struct PriorShadowReport {
    pub artifact_version: i64,
    pub prior_status: PriorStatus,
    pub regime_assessments: Vec<(u8, PriorAssessment)>,
    pub bucket_assessments: Vec<(SetupKey, PriorAssessment)>,
}

impl PriorShadowReport {
    /// Full report document for the ledger shadow endpoint. Always
    /// carries the artifact version, the prior status and the source
    /// label, even when there is nothing to assess yet.
    pub fn to_json(&self, account_id: &str, observed_at_ms: u64) -> String {
        let mut assessments = String::new();
        for (index, (regime, assessment)) in self.regime_assessments.iter().enumerate() {
            if index > 0 { assessments.push(','); }
            assessments.push_str(&assessment.to_json("regime", *regime, None));
        }
        for (key, assessment) in &self.bucket_assessments {
            if !assessments.is_empty() { assessments.push(','); }
            assessments.push_str(&assessment.to_json("bucket", key.regime, Some(key.setup)));
        }
        format!(
            "{{\"account_id\":\"{}\",\"artifact_version\":{},\"source\":\"{}\",\"prior_status\":\"{}\",\"assessments\":[{}],\"observed_at_ms\":{}}}",
            json_escape(account_id),
            self.artifact_version,
            PRIOR_SOURCE,
            self.prior_status.as_str(),
            assessments,
            observed_at_ms,
        )
    }
}

/// Compute the shadow report for the learner's current state.
///
/// Pure and read-only: it takes `&NetEdgeLearner`, copies the series
/// it needs through the learner's read-only accessors, and cannot
/// mutate learner state (I1/I4). When the prior is expired or
/// miscalibrated, every combined assessment is computed with zero
/// pseudo-values and therefore equals the real-only assessment on
/// the same series (I5).
pub fn assess_shadow(
    learner: &NetEdgeLearner,
    prior: &BucketPrior,
    now_ms: u64,
) -> PriorShadowReport {
    let keys = learner.bucket_keys();
    let mut regimes: Vec<u8> = keys.iter().map(|key| key.regime).collect();
    regimes.sort_unstable();
    regimes.dedup();

    let mut status = if prior.is_expired(now_ms) {
        PriorStatus::Expired
    } else {
        PriorStatus::Ok
    };
    if status == PriorStatus::Ok {
        for regime in &regimes {
            if !prior.applies_to(*regime) {
                continue;
            }
            if prior_miscalibrated(prior.prior_mean, &learner.regime_values(*regime)) {
                status = PriorStatus::Miscalibrated;
                break;
            }
        }
    }
    let active = status == PriorStatus::Ok;
    let kappa_eff = if active { prior.kappa_eff(now_ms) } else { 0.0 };

    let mut build = |combined: EdgeAssessment,
                     real_only: EdgeAssessment,
                     n_real: usize|
     -> PriorAssessment {
        let signal_review = active
            && n_real >= SIGNAL_REVIEW_MIN_REAL
            && combined.lower_confidence_bound.map(|lcb| lcb > 0.0).unwrap_or(false);
        PriorAssessment {
            source: PRIOR_SOURCE,
            n_real,
            kappa_eff,
            prior_mean: prior.prior_mean,
            prior_status: status,
            combined,
            real_only,
            signal_review,
        }
    };

    let mut regime_assessments = Vec::new();
    for regime in &regimes {
        if !prior.applies_to(*regime) {
            continue;
        }
        let pseudo = if active {
            prior.effective_pseudo_values(now_ms)
        } else {
            Vec::new()
        };
        let combined = learner.assess_regime_with_prior(*regime, &pseudo);
        let real_only = learner.assess_regime(*regime);
        let n_real = learner.regime_values(*regime).len();
        regime_assessments.push((*regime, build(combined, real_only, n_real)));
    }
    let mut bucket_assessments = Vec::new();
    for key in &keys {
        if !prior.applies_to(key.regime) {
            continue;
        }
        let pseudo = if active {
            prior.effective_pseudo_values(now_ms)
        } else {
            Vec::new()
        };
        let combined = learner.assess_bucket_with_prior(*key, &pseudo);
        let real_only = learner.assess(*key);
        let n_real = learner.bucket_values(*key).len();
        bucket_assessments.push((*key, build(combined, real_only, n_real)));
    }
    PriorShadowReport {
        artifact_version: prior.version,
        prior_status: status,
        regime_assessments,
        bucket_assessments,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::CohortSource;
    use crate::edge_optimizer::ClosedTradeOutcome;
    use crate::strategy_runtime::learner_edge_for;

    const NOW_MS: u64 = 1_767_000_000_000;

    fn artifact_json(kappa: usize, pseudo: &[f64], built_at_ms: u64) -> String {
        let values = pseudo.iter()
            .map(|v| json_number(*v).unwrap())
            .collect::<Vec<_>>().join(",");
        let mean = pseudo.iter().sum::<f64>() / pseudo.len() as f64;
        format!(
            "{{\"source\":\"synthetic_prior\",\"scope\":\"regime\",\"regime\":null,\"status\":\"active\",\"artifact_version\":3,\"kappa\":{},\"pseudo_values\":[{}],\"prior_mean\":{},\"built_at_ms\":{},\"dataset\":{{\"table\":\"paper_strategy_shadow_outcomes\",\"digest\":\"{}\"}}}}",
            kappa, values, json_number(mean).unwrap(), built_at_ms, "b".repeat(64),
        )
    }

    fn prior() -> BucketPrior {
        // Dispersion-carrying negative pool, like the measured one.
        BucketPrior::from_json(&artifact_json(
            5,
            &[-0.14, -0.06, -0.021, 0.004, 0.062],
            NOW_MS - DAY_MS,
        ))
        .unwrap()
    }

    fn feed(learner: &mut NetEdgeLearner, key: SetupKey, values: &[f64], tag: &str) {
        for (i, value) in values.iter().enumerate() {
            learner.record_closed(ClosedTradeOutcome {
                key,
                position_id: format!("{tag}-{i}"),
                net_return_fraction: *value,
                closed_at_ms: (i + 1) as u64,
                manifest_digest: "a".repeat(64),
                cohort_source: CohortSource::Normal,
            })
            .unwrap();
        }
    }

    fn key() -> SetupKey {
        SetupKey { regime: 2, setup: 17 }
    }

    #[test]
    fn artifact_validation_fails_closed() {
        // kappa above the hard maximum invalidates the artifact.
        let too_big = artifact_json(11, &[-0.01; 11], NOW_MS);
        assert_eq!(BucketPrior::from_json(&too_big), Err("edge_prior_kappa_out_of_bounds".into()));
        // Pseudo count must equal kappa.
        let mismatched = artifact_json(5, &[-0.01; 4], NOW_MS);
        assert_eq!(
            BucketPrior::from_json(&mismatched),
            Err("edge_prior_pseudo_count_mismatch".into())
        );
        // A non-active artifact is not a prior.
        let retired = artifact_json(5, &[-0.01; 5], NOW_MS).replace("\"active\"", "\"retired\"");
        assert_eq!(BucketPrior::from_json(&retired), Err("edge_prior_not_active".into()));
        // A wrong source label is not a prior.
        let foreign = artifact_json(5, &[-0.01; 5], NOW_MS)
            .replace("synthetic_prior", "real_cohort");
        assert_eq!(BucketPrior::from_json(&foreign), Err("edge_prior_source_mismatch".into()));
        // A prior_mean that disagrees with the pseudo-values is corrupt.
        let lying = artifact_json(5, &[-0.01; 5], NOW_MS)
            .replace("\"prior_mean\":-0.01", "\"prior_mean\":0.05");
        assert_eq!(BucketPrior::from_json(&lying), Err("edge_prior_mean_mismatch".into()));
    }

    #[test]
    fn decay_halves_kappa_at_thirty_days_and_expires_below_one() {
        let p = prior();
        assert!((p.kappa_eff(NOW_MS) - 5.0 * 0.5f64.powf(1.0 / 30.0)).abs() < 1e-9);
        let at_half_life = p.kappa_eff(p.built_at_ms + 30 * DAY_MS);
        assert!((at_half_life - 2.5).abs() < 1e-9);
        // kappa 5 reaches kappa_eff < 1 after ~70 days: fully retired.
        assert!(p.is_expired(p.built_at_ms + 70 * DAY_MS));
        assert!(p.effective_pseudo_values(p.built_at_ms + 70 * DAY_MS).is_empty());
        // The decayed subset keeps the pool's spread (equispaced, not a prefix).
        let subset = p.effective_pseudo_values(p.built_at_ms + 30 * DAY_MS);
        assert_eq!(subset.len(), 2);
        assert_eq!(subset[0], p.pseudo_values[0]);
        assert_eq!(subset[1], p.pseudo_values[4]);
    }

    #[test]
    fn i2_prior_alone_never_estimates() {
        // No real outcomes at all: even the largest legal prior is
        // below MIN_SAMPLES, so the combined estimate stays None.
        let learner = NetEdgeLearner::default();
        let big = BucketPrior::from_json(&artifact_json(
            10,
            &[-0.20, -0.12, -0.05, -0.02, 0.0, 0.01, 0.03, 0.05, 0.08, 0.12],
            NOW_MS,
        ))
        .unwrap();
        let combined = learner.assess_bucket_with_prior(key(), &big.pseudo_values);
        assert_eq!(combined.action, EdgeAction::ReduceResearchOnly);
        assert_eq!(combined.mean_net_return, None);
        assert_eq!(combined.lower_confidence_bound, None);
    }

    #[test]
    fn i1_authorization_is_bit_identical_with_and_without_prior() {
        // A learner whose bucket validates, one that blocks, one that
        // is unproven: snapshot and authorization outputs must be
        // exactly the same before and after any shadow computation.
        let mut learner = NetEdgeLearner::default();
        let validated: Vec<f64> = (0..40).map(|i| if i % 2 == 0 { 0.019 } else { 0.021 }).collect();
        feed(&mut learner, key(), &validated, "ok");
        let blocked: Vec<f64> = vec![-0.01; 40];
        feed(&mut learner, SetupKey { regime: 3, setup: 9 }, &blocked, "bad");
        let before_snapshot = learner.snapshot_json();
        let before = (
            learner.assess(key()),
            learner.assess(SetupKey { regime: 3, setup: 9 }),
            learner.assess_regime(2),
            learner_edge_for(&learner, key()),
            learner_edge_for(&learner, SetupKey { regime: 3, setup: 9 }),
            learner.recorded_count(),
        );
        let report = assess_shadow(&learner, &prior(), NOW_MS);
        assert!(!report.bucket_assessments.is_empty());
        let after = (
            learner.assess(key()),
            learner.assess(SetupKey { regime: 3, setup: 9 }),
            learner.assess_regime(2),
            learner_edge_for(&learner, key()),
            learner_edge_for(&learner, SetupKey { regime: 3, setup: 9 }),
            learner.recorded_count(),
        );
        assert_eq!(before, after);
        assert_eq!(learner.snapshot_json(), before_snapshot);
    }

    #[test]
    fn i4_shadow_computation_records_nothing() {
        let mut learner = NetEdgeLearner::default();
        feed(&mut learner, key(), &vec![0.01; 12], "x");
        let before = learner.recorded_count();
        let _ = assess_shadow(&learner, &prior(), NOW_MS);
        assert_eq!(learner.recorded_count(), before);
    }

    #[test]
    fn i3_serialization_always_carries_the_provenance_triple() {
        let mut learner = NetEdgeLearner::default();
        // A real stream consistent with the prior pool (same centre
        // and dispersion), so the detector stays silent and the
        // status is ok.
        let pool = [-0.14, -0.06, -0.021, 0.004, 0.062];
        let values: Vec<f64> = (0..25).map(|i| pool[i % pool.len()]).collect();
        feed(&mut learner, key(), &values, "s");
        let report = assess_shadow(&learner, &prior(), NOW_MS);
        let json = report.to_json("account-1", NOW_MS);
        assert!(json.contains("\"source\":\"synthetic_prior\""));
        for assessment in report.bucket_assessments.iter().map(|(_, a)| a) {
            let one = assessment.to_json("bucket", key().regime, Some(key().setup));
            assert!(one.contains("\"source\":\"synthetic_prior\""), "{one}");
            assert!(one.contains("\"n_real\":25"), "{one}");
            assert!(one.contains("\"kappa_eff\":"), "{one}");
            assert!(one.contains("\"prior_mean\":"), "{one}");
            assert!(one.contains("\"prior_status\":\"ok\""), "{one}");
        }
    }

    #[test]
    fn combined_estimate_uses_the_same_math_and_arrives_earlier() {
        // 25 real outcomes consistent with the prior pool: real-only
        // cannot estimate (n < 30); with kappa 5 fresh pseudo-values
        // the combined series reaches 30 and estimates — the measured
        // ~kappa-trade M1 shortening.
        let mut learner = NetEdgeLearner::default();
        let pool = [-0.14, -0.06, -0.021, 0.004, 0.062];
        let values: Vec<f64> = (0..25).map(|i| pool[i % pool.len()]).collect();
        feed(&mut learner, key(), &values, "m");
        let real_only = learner.assess(key());
        assert_eq!(real_only.mean_net_return, None);
        let fresh = BucketPrior::from_json(&artifact_json(
            5,
            &[-0.14, -0.06, -0.021, 0.004, 0.062],
            NOW_MS,
        ))
        .unwrap();
        let report = assess_shadow(&learner, &fresh, NOW_MS);
        let (_, bucket) = &report.bucket_assessments[0];
        assert_eq!(bucket.combined.sample_count, 30);
        assert!(bucket.combined.mean_net_return.is_some());
        // The faithful prior is negative and the real stream is
        // negative: the combined estimate blocks, it never validates.
        assert_eq!(bucket.combined.action, EdgeAction::Block);
        assert!(!bucket.signal_review);
    }

    #[test]
    fn miscalibration_detector_fires_on_distance_and_sign() {
        let prior_mean = -0.03;
        // Real outcomes far above the prior with a tight spread.
        let far: Vec<f64> = (0..12).map(|i| 0.05 + (i as f64) * 0.0001).collect();
        assert!(prior_miscalibrated(prior_mean, &far));
        // Opposite signs with n >= 15 fires even with wide spread.
        let opposite: Vec<f64> = (0..16).map(|i| if i % 2 == 0 { 0.09 } else { 0.01 }).collect();
        assert!(prior_miscalibrated(prior_mean, &opposite));
        // Close to the prior: no fire.
        let close: Vec<f64> = (0..16).map(|i| if i % 2 == 0 { -0.05 } else { -0.01 }).collect();
        assert!(!prior_miscalibrated(prior_mean, &close));
        // Too few real outcomes: the detector stays silent.
        assert!(!prior_miscalibrated(prior_mean, &far[..9]));
    }

    #[test]
    fn i5_miscalibrated_or_expired_prior_equals_real_only() {
        let mut learner = NetEdgeLearner::default();
        // Real stream strongly positive while the prior is negative:
        // the detector retires the prior, and the combined estimate
        // collapses to the real-only one.
        let values: Vec<f64> = (0..35).map(|i| if i % 2 == 0 { 0.049 } else { 0.051 }).collect();
        feed(&mut learner, key(), &values, "pos");
        let report = assess_shadow(&learner, &prior(), NOW_MS);
        assert_eq!(report.prior_status, PriorStatus::Miscalibrated);
        let (_, bucket) = &report.bucket_assessments[0];
        assert_eq!(bucket.kappa_eff, 0.0);
        assert_eq!(bucket.combined, bucket.real_only);
        // An expired prior behaves identically.
        let old = BucketPrior::from_json(&artifact_json(
            5,
            &[-0.14, -0.06, -0.021, 0.004, 0.062],
            NOW_MS - 200 * DAY_MS,
        ))
        .unwrap();
        let report = assess_shadow(&learner, &old, NOW_MS);
        assert_eq!(report.prior_status, PriorStatus::Expired);
        let (_, bucket) = &report.bucket_assessments[0];
        assert_eq!(bucket.combined, bucket.real_only);
    }

    #[test]
    fn scoped_prior_only_seeds_its_own_regime() {
        let mut learner = NetEdgeLearner::default();
        feed(&mut learner, key(), &vec![0.01; 5], "a");
        feed(&mut learner, SetupKey { regime: 7, setup: 1 }, &vec![0.01; 5], "b");
        let scoped_json = artifact_json(5, &[-0.14, -0.06, -0.021, 0.004, 0.062], NOW_MS)
            .replace("\"regime\":null", "\"regime\":7");
        let scoped = BucketPrior::from_json(&scoped_json).unwrap();
        let report = assess_shadow(&learner, &scoped, NOW_MS);
        assert_eq!(report.regime_assessments.len(), 1);
        assert_eq!(report.regime_assessments[0].0, 7);
        assert_eq!(report.bucket_assessments.len(), 1);
        assert_eq!(report.bucket_assessments[0].0.regime, 7);
    }
}
