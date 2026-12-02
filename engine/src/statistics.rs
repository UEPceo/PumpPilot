//! Small, dependency-free statistical primitives used by strategy gates.
//! Confidence bounds account for short-run serial correlation (Newey-West/Bartlett HAC).
//! These are screening statistics, not calibrated probabilities or guarantees.

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MeanEstimate {
    pub mean: f64,
    pub standard_error: f64,
    pub lower_bound_95: f64,
    pub autocorrelation_lag: usize,
}

/// Approximate two-sided 95% Student-t critical value for n-1 degrees of freedom.
/// The strategy gate requires at least 30 observations; lower values are retained
/// for tests and future research but are not used to authorize validated trading.
fn t_critical_95(n: usize) -> f64 {
    match n {
        0..=2 => 12.706,
        3..=3 => 4.303,
        4..=4 => 3.182,
        5..=5 => 2.776,
        6..=6 => 2.571,
        7..=7 => 2.447,
        8..=8 => 2.365,
        9..=9 => 2.306,
        10..=10 => 2.262,
        11..=11 => 2.228,
        12..=12 => 2.201,
        13..=13 => 2.179,
        14..=14 => 2.160,
        15..=15 => 2.145,
        16..=16 => 2.131,
        17..=17 => 2.120,
        18..=18 => 2.110,
        19..=19 => 2.101,
        20..=20 => 2.093,
        21..=21 => 2.086,
        22..=22 => 2.080,
        23..=23 => 2.074,
        24..=24 => 2.069,
        25..=25 => 2.064,
        26..=26 => 2.060,
        27..=27 => 2.056,
        28..=28 => 2.052,
        29..=29 => 2.048,
        30..=30 => 2.045,
        31..=31 => 2.042,
        32..=32 => 2.040,
        33..=33 => 2.037,
        34..=34 => 2.032,
        35..=35 => 2.030,
        36..=36 => 2.028,
        37..=37 => 2.026,
        38..=38 => 2.024,
        39..=39 => 2.023,
        40..=40 => 2.021,
        41..=60 => 2.000,
        61..=120 => 1.980,
        _ => 1.960,
    }
}

/// Estimate the mean and a 95% lower confidence endpoint using a Bartlett-kernel
/// Newey-West long-run variance estimate. Input order must be chronological.
///
/// Automatic bandwidth: floor(4 * (n/100)^(2/9)), bounded to [1, n-1].
/// The lower endpoint uses a finite-sample Student-t approximation.
pub fn mean_hac_lower_bound_95(values: &[f64]) -> Option<MeanEstimate> {
    let n = values.len();
    if n < 2 || values.iter().any(|value| !value.is_finite()) {
        return None;
    }

    let mean = values.iter().sum::<f64>() / n as f64;
    if !mean.is_finite() {
        return None;
    }
    let centered = values.iter().map(|value| value - mean).collect::<Vec<_>>();
    let gamma_zero = centered.iter().map(|value| value * value).sum::<f64>() / n as f64;
    // A perfectly constant finite sample cannot estimate uncertainty. Returning a zero
    // standard error would manufacture certainty, so fail closed instead.
    if gamma_zero <= 1e-24 * mean.abs().max(1.0).powi(2) { return None; }
    let raw_bandwidth = (4.0 * ((n as f64 / 100.0).powf(2.0 / 9.0))).floor() as usize;
    let lag = raw_bandwidth.max(1).min(n - 1);

    let mut long_run_variance = gamma_zero;
    for offset in 1..=lag {
        let covariance = centered[offset..].iter()
            .zip(centered[..n - offset].iter())
            .map(|(left, right)| left * right)
            .sum::<f64>() / n as f64;
        let bartlett_weight = 1.0 - offset as f64 / (lag + 1) as f64;
        long_run_variance += 2.0 * bartlett_weight * covariance;
    }

    // Negative short-run autocorrelation can make a finite-sample HAC estimate
    // smaller than the marginal variance. Do not award an iid confidence bonus:
    // floor long-run variance at gamma-zero, while positive dependence still widens it.
    if !long_run_variance.is_finite() || long_run_variance < 0.0 {
        return None;
    }
    long_run_variance = long_run_variance.max(gamma_zero);
    let standard_error = (long_run_variance / n as f64).sqrt();
    let lower_bound_95 = mean - t_critical_95(n) * standard_error;
    if !standard_error.is_finite() || !lower_bound_95.is_finite() {
        return None;
    }

    Some(MeanEstimate {
        mean,
        standard_error,
        lower_bound_95,
        autocorrelation_lag: lag,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_small_or_non_finite_samples() {
        assert!(mean_hac_lower_bound_95(&[]).is_none());
        assert!(mean_hac_lower_bound_95(&[0.1]).is_none());
        assert!(mean_hac_lower_bound_95(&[0.1, f64::NAN]).is_none());
    }

    #[test]
    fn constant_sample_does_not_manufacture_zero_uncertainty() {
        let values = vec![0.02; 40];
        assert!(mean_hac_lower_bound_95(&values).is_none());
    }

    #[test]
    fn positive_serial_correlation_does_not_reduce_uncertainty() {
        let alternating = (0..80).map(|i| if i % 2 == 0 { 0.012 } else { -0.002 }).collect::<Vec<_>>();
        let clustered = (0..80).map(|i| if (i / 10) % 2 == 0 { 0.012 } else { -0.002 }).collect::<Vec<_>>();
        let independent = mean_hac_lower_bound_95(&alternating).unwrap();
        let autocorrelated = mean_hac_lower_bound_95(&clustered).unwrap();
        assert!(autocorrelated.standard_error > independent.standard_error);
        assert!(autocorrelated.lower_bound_95 < independent.lower_bound_95);
    }

    #[test]
    fn positive_edge_with_uncertainty_keeps_lower_bound_below_mean() {
        let values = (0..100).map(|i| {
            if i % 4 == 0 { -0.01 } else { 0.015 }
        }).collect::<Vec<_>>();
        let estimate = mean_hac_lower_bound_95(&values).unwrap();
        assert!(estimate.lower_bound_95 < estimate.mean);
        assert!(estimate.standard_error > 0.0);
    }
}
