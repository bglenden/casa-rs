// SPDX-License-Identifier: LGPL-3.0-or-later
//! Classical moments and order statistics for projected MS samples.

#[derive(Clone, Copy)]
pub(super) struct Extremum {
    pub(super) value: f64,
    pub(super) dataset: usize,
    pub(super) index: usize,
}

pub(super) struct Moments {
    pub(super) count: usize,
    pub(super) sum: f64,
    pub(super) sum_squares: f64,
    pub(super) sum_weights: f64,
    pub(super) mean: f64,
    squared_deviations: f64,
    pub(super) min: Option<Extremum>,
    pub(super) max: Option<Extremum>,
    has_nan: bool,
    values: Option<Vec<f64>>,
}

pub(super) struct Quantiles {
    pub(super) first: f64,
    pub(super) median: f64,
    pub(super) third: f64,
    pub(super) median_deviation: f64,
}

impl Moments {
    pub(super) fn new(quantiles: bool) -> Self {
        Self {
            count: 0,
            sum: 0.0,
            sum_squares: 0.0,
            sum_weights: 0.0,
            mean: 0.0,
            squared_deviations: 0.0,
            min: None,
            max: None,
            has_nan: false,
            values: quantiles.then(Vec::new),
        }
    }

    pub(super) fn push(
        &mut self,
        value: f64,
        square: f64,
        weight: f64,
        dataset: usize,
        index: usize,
    ) {
        if weight.is_nan() || weight <= 0.0 {
            return;
        }
        self.count += 1;
        self.sum += value * weight;
        self.sum_squares += square * weight;
        self.sum_weights += weight;
        let residual = value - self.mean;
        self.mean += residual * weight / self.sum_weights;
        self.squared_deviations += weight * residual * (value - self.mean);

        let candidate = Extremum {
            value,
            dataset,
            index,
        };
        if value.is_nan() {
            self.has_nan = true;
            if self.min.is_none() {
                self.min = Some(candidate);
            }
            if self.max.is_none() {
                self.max = Some(candidate);
            }
        } else {
            if self
                .min
                .is_none_or(|min| min.value.is_nan() || value < min.value)
            {
                self.min = Some(candidate);
            }
            if self
                .max
                .is_none_or(|max| max.value.is_nan() || value > max.value)
            {
                self.max = Some(candidate);
            }
        }
        if let Some(values) = &mut self.values {
            values.push(value);
        }
    }

    pub(super) fn variance(&self) -> f64 {
        if self.sum_weights > 1.0 {
            let variance = self.squared_deviations / (self.sum_weights - 1.0);
            if variance < 0.0 { 0.0 } else { variance }
        } else {
            0.0
        }
    }

    pub(super) fn rms(&self) -> f64 {
        (self.sum_squares / self.sum_weights).sqrt()
    }

    pub(super) fn quantiles(&mut self) -> Option<Quantiles> {
        let values = self.values.as_mut()?;
        let count = values.len();
        if count == 0 {
            return None;
        }
        if self.has_nan {
            return Some(Quantiles {
                first: f64::NAN,
                median: f64::NAN,
                third: f64::NAN,
                median_deviation: f64::NAN,
            });
        }
        let middle = count / 2;
        let (lower, upper, higher) = values.select_nth_unstable_by(middle, f64::total_cmp);
        let median = if count.is_multiple_of(2) {
            let largest_lower = lower.iter().copied().max_by(f64::total_cmp).unwrap();
            (largest_lower + *upper) / 2.0
        } else {
            *upper
        };
        let first_index = count.div_ceil(4) - 1;
        let third_index = count - count / 4 - 1;
        let first = if first_index == middle {
            *upper
        } else {
            *lower.select_nth_unstable_by(first_index, f64::total_cmp).1
        };
        let third = if third_index == middle {
            *upper
        } else {
            *higher
                .select_nth_unstable_by(third_index - middle - 1, f64::total_cmp)
                .1
        };
        for value in values.iter_mut() {
            *value = (*value - median).abs();
        }
        let (lower, upper, _) = values.select_nth_unstable_by(middle, f64::total_cmp);
        let median_deviation = if count.is_multiple_of(2) {
            let largest_lower = lower.iter().copied().max_by(f64::total_cmp).unwrap();
            (largest_lower + *upper) / 2.0
        } else {
            *upper
        };
        Some(Quantiles {
            first,
            median,
            third,
            median_deviation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_nan_and_non_positive_weights_matching_casa() {
        let mut m = Moments::new(true);
        for (i, (v, w)) in [
            (10.0, f64::NAN),
            (15.0, 0.0),
            (18.0, -2.0),
            (20.0, 1.0),
            (30.0, 2.0),
        ]
        .into_iter()
        .enumerate()
        {
            m.push(v, v * v, w, 0, i);
        }
        assert_eq!(m.count, 2);
        assert!((m.sum_weights - 3.0).abs() < 1e-12);
        assert!((m.mean - 80.0 / 3.0).abs() < 1e-12);
        assert!((m.variance() - 100.0 / 3.0).abs() < 1e-12);
        assert!((m.rms() - (2200.0_f64 / 3.0).sqrt()).abs() < 1e-12);
        let q = m.quantiles().unwrap();
        assert_eq!(q.median, 25.0);
    }

    #[test]
    fn quantiles_match_casa_indices_for_n_1_through_10() {
        let expected = [
            (1, 10.0, 10.0, 10.0, 0.0),
            (2, 10.0, 15.0, 20.0, 5.0),
            (3, 10.0, 20.0, 30.0, 10.0),
            (4, 10.0, 25.0, 30.0, 10.0),
            (5, 20.0, 30.0, 40.0, 10.0),
            (6, 20.0, 35.0, 50.0, 15.0),
            (7, 20.0, 40.0, 60.0, 20.0),
            (8, 20.0, 45.0, 60.0, 20.0),
            (9, 30.0, 50.0, 70.0, 20.0),
            (10, 30.0, 55.0, 80.0, 25.0),
        ];
        for (n, exp_q1, exp_med, exp_q3, exp_mad) in expected {
            let mut m = Moments::new(true);
            for i in 0..n {
                let v = (i + 1) as f64 * 10.0;
                m.push(v, v * v, 1.0, 0, i);
            }
            let q = m.quantiles().unwrap();
            assert_eq!(
                (q.first, q.median, q.third, q.median_deviation),
                (exp_q1, exp_med, exp_q3, exp_mad),
                "n={n}"
            );
        }
    }

    #[test]
    fn nan_samples_give_order_independent_bounds_and_nan_quantiles() {
        for sample_order in [[f64::NAN, 10.0, 20.0], [10.0, f64::NAN, 20.0]] {
            let mut m = Moments::new(true);
            for (i, v) in sample_order.into_iter().enumerate() {
                m.push(v, v * v, 1.0, 0, i);
            }
            assert_eq!(m.count, 3);
            assert_eq!(m.min.unwrap().value, 10.0);
            assert_eq!(m.max.unwrap().value, 20.0);
            assert!(m.mean.is_nan());
            assert!(m.variance().is_nan());
            let q = m.quantiles().unwrap();
            assert!(q.first.is_nan() && q.median.is_nan() && q.third.is_nan());
            assert!(q.median_deviation.is_nan());
        }

        let mut all_nan = Moments::new(true);
        all_nan.push(f64::NAN, f64::NAN, 1.0, 0, 0);
        all_nan.push(f64::NAN, f64::NAN, 1.0, 0, 1);
        assert_eq!(all_nan.count, 2);
        assert!(all_nan.min.unwrap().value.is_nan());
        assert!(all_nan.max.unwrap().value.is_nan());
        assert!(all_nan.quantiles().unwrap().median.is_nan());
    }

    #[test]
    fn weighted_variance_clamps_small_sum_weights_and_roundoff() {
        let mut small = Moments::new(false);
        for (i, v) in [10.0, 20.0, 30.0].into_iter().enumerate() {
            small.push(v, v * v, 0.25, 0, i);
        }
        assert_eq!(small.variance(), 0.0);

        let mut tiny_neg = Moments::new(false);
        tiny_neg.sum_weights = 2.0;
        tiny_neg.squared_deviations = -1e-30;
        assert_eq!(tiny_neg.variance(), 0.0);
    }
}
