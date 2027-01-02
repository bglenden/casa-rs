// SPDX-License-Identifier: LGPL-3.0-or-later
//! Exposure-weighted robust variances for the real and imaginary visibility parts.

use casa_core::Complex32;
use casa_lattices::robust_statistics::{FitHalfCenter, max_zscore};
use casa_ms::{MsError, MsResult};

use super::classic::Moments;

/// Statistical algorithm used to estimate a visibility's variance.
#[derive(Clone, Copy, Default)]
pub enum StatWtAlgorithm {
    /// Classical moments over all the unflagged samples.
    #[default]
    Classic,
    /// Estimate over the interval delimited by multiples of the IQR.
    HingesFences {
        /// Multiple of the IQR beyond a quartile. Negative keeps every value.
        fence: f64,
    },
    /// Iteratively estimate over samples within a standard deviation limit.
    Chauvenet {
        /// Limit in standard deviations. Negative uses Chauvenet's criterion.
        zscore: f64,
        /// Maximum refinements. Negative seeks convergence.
        maxiter: i64,
    },
    /// Reflect one side of the sample about its center.
    FitToHalf {
        /// Quantity about which to reflect the sample.
        center: FitHalfCenter,
        /// Keep samples on the lower side of the center.
        lower: bool,
    },
}

impl StatWtAlgorithm {
    /// Parse the CASA algorithm name and the parameters it uses.
    pub fn parse(
        name: &str,
        fence: f64,
        center: &str,
        lower: bool,
        zscore: f64,
        maxiter: i64,
    ) -> MsResult<Self> {
        let name = name.to_ascii_lowercase();
        if name.starts_with("cl") {
            Ok(Self::Classic)
        } else if name.starts_with("ch") {
            if zscore.is_nan() {
                return Err(MsError::InvalidInput(
                    "statwt zscore must not be NaN".into(),
                ));
            }
            Ok(Self::Chauvenet { zscore, maxiter })
        } else if name.starts_with('h') {
            if fence.is_nan() {
                return Err(MsError::InvalidInput("statwt fence must not be NaN".into()));
            }
            Ok(Self::HingesFences { fence })
        } else if name.starts_with('f') {
            let center = match center.to_ascii_lowercase().as_str() {
                "mean" => FitHalfCenter::Mean,
                "median" => FitHalfCenter::Median,
                "zero" => FitHalfCenter::Zero,
                _ => {
                    return Err(MsError::InvalidInput(format!(
                        "unknown statwt center {center:?}"
                    )));
                }
            };
            Ok(Self::FitToHalf { center, lower })
        } else {
            Err(MsError::InvalidInput(format!(
                "unknown statwt algorithm {name:?}"
            )))
        }
    }

    pub(super) fn validate(self) -> Result<(), &'static str> {
        match self {
            Self::HingesFences { fence } if fence.is_nan() => Err("statwt fence must not be NaN"),
            Self::Chauvenet { zscore, .. } if zscore.is_nan() => {
                Err("statwt zscore must not be NaN")
            }
            _ => Ok(()),
        }
    }

    pub(super) fn uses_classical_moments(self) -> bool {
        matches!(self, Self::Classic)
            || matches!(self, Self::HingesFences { fence } if fence < 0.0 || fence == f64::INFINITY)
    }

    pub(super) fn variance(self, samples: &[(Complex32, f64)]) -> f64 {
        let mut part: Vec<_> = samples
            .iter()
            .filter(|(_, exposure)| *exposure > 0.0 && exposure.is_finite())
            .map(|(data, exposure)| (f64::from(data.re), *exposure))
            .collect();
        let real = self.component_variance(&part);
        part.clear();
        part.extend(
            samples
                .iter()
                .filter(|(_, exposure)| *exposure > 0.0 && exposure.is_finite())
                .map(|(data, exposure)| (f64::from(data.im), *exposure)),
        );
        (real + self.component_variance(&part)) / 2.0
    }

    fn component_variance(self, points: &[(f64, f64)]) -> f64 {
        if points.is_empty() {
            return f64::NAN;
        }
        let moments = |low: f64, high: f64| {
            let mut result = Moments::default();
            for &(value, weight) in points {
                if low <= value && value <= high {
                    result.add_weighted(value, weight);
                }
            }
            result
        };
        let all = || moments(f64::NEG_INFINITY, f64::INFINITY);
        let sorted = || {
            let mut sorted = points.iter().map(|&(value, _)| value).collect::<Vec<_>>();
            sorted.sort_unstable_by(f64::total_cmp);
            sorted
        };
        let accepted = match self {
            Self::Classic => all(),
            Self::HingesFences { fence } if fence >= 0.0 && fence.is_finite() => {
                let sorted = sorted();
                let q1 = sorted[sorted.len().div_ceil(4) - 1];
                let q3 = sorted[sorted.len() - sorted.len() / 4 - 1];
                let margin = fence * (q3 - q1);
                moments(q1 - margin, q3 + margin)
            }
            Self::HingesFences { .. } => all(),
            Self::Chauvenet { zscore, maxiter } => {
                chauvenet_moments(&moments, all(), zscore, maxiter)
            }
            Self::FitToHalf { center, lower } => {
                let center = match center {
                    FitHalfCenter::Mean => all().mean,
                    FitHalfCenter::Median => {
                        let sorted = sorted();
                        (sorted[sorted.len() / 2] + sorted[(sorted.len() - 1) / 2]) / 2.0
                    }
                    FitHalfCenter::Zero => 0.0,
                };
                let mut variance = 0.0;
                let mut count = 0usize;
                for &(value, weight) in points {
                    if (lower && value <= center) || (!lower && value >= center) {
                        variance += weight * (value - center).powi(2);
                        count += 1;
                    }
                }
                return if count == 0 {
                    // Both components are required. An empty half gives the
                    // whole bin zero inverse variance, including when a
                    // duration bin computes its scalar as exposure / variance.
                    f64::INFINITY
                } else {
                    variance / count as f64
                };
            }
        };
        if accepted.count == 0 {
            0.0
        } else {
            accepted.squared_deviation / accepted.count as f64
        }
    }
}

fn chauvenet_moments(
    moments: &impl Fn(f64, f64) -> Moments,
    mut accepted: Moments,
    zscore: f64,
    maxiter: i64,
) -> Moments {
    const CYCLE_TRACK_START: u64 = 16;
    let iterations = if maxiter < 0 { 1000 } else { maxiter as u64 };
    let mut history: Vec<(Moments, (usize, u64, u64, u64))> = Vec::new();
    for step in 0..=iterations {
        if accepted.count <= 1 {
            break;
        }
        let score = if zscore < 0.0 {
            max_zscore(accepted.count as u64)
        } else {
            zscore
        };
        // Match casacore's `squared_deviation / (total_weight - 1)` when
        // `total_weight > 1`. For small total exposures (`<= 1`, e.g. fast-dump
        // observations where casacore takes `sqrt` of a negative denominator),
        // use the scale-invariant unbiased weighted sample variance instead.
        let variance = if accepted.total_weight > 1.0 {
            accepted.squared_deviation / (accepted.total_weight - 1.0)
        } else if accepted.total_weight > 0.0 {
            (accepted.squared_deviation / accepted.total_weight)
                * (accepted.count as f64 / (accepted.count - 1) as f64)
        } else {
            0.0
        };
        let limit = if score.is_infinite() {
            f64::INFINITY
        } else {
            score * variance.max(0.0).sqrt()
        };
        let next = moments(accepted.mean - limit, accepted.mean + limit);
        if next.count == accepted.count {
            accepted = next;
            break;
        }
        accepted = next;
        if step >= CYCLE_TRACK_START {
            let key = (
                accepted.count,
                accepted.total_weight.to_bits(),
                accepted.mean.to_bits(),
                accepted.squared_deviation.to_bits(),
            );
            if let Some(pos) = history.iter().position(|(_, prev)| *prev == key) {
                let period = (history.len() - pos) as u64;
                let remaining = iterations - step;
                let target = pos + (remaining % period) as usize;
                return history[target].0;
            }
            history.push((accepted, key));
        }
    }
    accepted
}

#[cfg(test)]
mod robust_tests {
    use super::*;

    #[test]
    fn parse_and_validate_reject_nan_fence_and_zscore() {
        assert!(StatWtAlgorithm::parse("h", f64::NAN, "mean", true, -1.0, -1).is_err());
        assert!(StatWtAlgorithm::parse("ch", -1.0, "mean", true, f64::NAN, -1).is_err());
        assert!(
            StatWtAlgorithm::HingesFences { fence: f64::NAN }
                .validate()
                .is_err()
        );
        assert!(
            StatWtAlgorithm::Chauvenet {
                zscore: f64::NAN,
                maxiter: -1
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn infinite_fence_and_zscore_keep_constant_component_without_nan() {
        let samples = [
            (Complex32::new(1.0, 0.0), 1.0),
            (Complex32::new(3.0, 0.0), 1.0),
            (Complex32::new(5.0, 0.0), 1.0),
            (Complex32::new(7.0, 0.0), 1.0),
        ];
        let classic = StatWtAlgorithm::Classic.variance(&samples);
        let hf_inf = StatWtAlgorithm::HingesFences {
            fence: f64::INFINITY,
        };
        assert!(hf_inf.uses_classical_moments());
        assert_eq!(hf_inf.variance(&samples), classic);
        let ch_inf = StatWtAlgorithm::Chauvenet {
            zscore: f64::INFINITY,
            maxiter: 5,
        };
        assert_eq!(ch_inf.variance(&samples), classic);
    }

    #[test]
    fn chauvenet_small_total_exposure_preserves_valid_fast_dump_samples() {
        let samples: Vec<_> = [-2.0_f32, -1.0, 0.0, 1.0, 2.0, -0.5, 0.5, 1.5]
            .into_iter()
            .map(|v| (Complex32::new(v, -v), 0.01))
            .collect();
        let algo = StatWtAlgorithm::Chauvenet {
            zscore: -1.0,
            maxiter: -1,
        };
        let var = algo.variance(&samples);
        assert!(var.is_finite() && var > 0.0, "got {var}");
        // Exposure-scaled population variance equals 0.01 * classic_var(exposure=1).
        let unit: Vec<_> = samples.iter().map(|&(v, _)| (v, 1.0)).collect();
        let expected = 0.01 * StatWtAlgorithm::Classic.variance(&unit);
        assert!(
            (var - expected).abs() <= 1e-12 * expected,
            "{var} vs {expected}"
        );
    }

    #[test]
    fn chauvenet_terminates_on_two_cycle_with_huge_maxiter() {
        let values = [
            -0.6201283_f32,
            -3.9054973,
            1.335_99,
            -0.6047395,
            12.806836,
            0.49551812,
            0.7386208,
            0.45576125,
            -6.6249394,
            -1.2341454,
        ];
        let samples: Vec<_> = values
            .into_iter()
            .map(|v| (Complex32::new(v, 0.0), 2.0))
            .collect();
        let zscore = 0.9338185198169335;
        let even = StatWtAlgorithm::Chauvenet {
            zscore,
            maxiter: 100,
        }
        .variance(&samples);
        let odd = StatWtAlgorithm::Chauvenet {
            zscore,
            maxiter: 101,
        }
        .variance(&samples);
        let huge_even = StatWtAlgorithm::Chauvenet {
            zscore,
            maxiter: i64::MAX - 1,
        }
        .variance(&samples);
        let huge_odd = StatWtAlgorithm::Chauvenet {
            zscore,
            maxiter: i64::MAX,
        }
        .variance(&samples);
        assert_eq!(huge_even, even);
        assert_eq!(huge_odd, odd);
    }
}
