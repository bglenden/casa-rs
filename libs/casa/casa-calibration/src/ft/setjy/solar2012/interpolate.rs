// SPDX-License-Identifier: LGPL-3.0-or-later
//! Local cubic and band integration for the tabulated 2012 Solar System models.

const MAX_SPLINE_WINDOW: usize = 11;

pub(super) fn nearest_index(coordinates: &[f64], coordinate: f64) -> usize {
    if coordinates.len() <= 1 {
        return 0;
    }
    let upper = coordinates.partition_point(|&value| value < coordinate);
    let upper = upper.clamp(1, coordinates.len() - 1);
    let left = coordinates[upper - 1];
    let right = coordinates[upper];
    if coordinate < left + (right - left) * 0.5 {
        upper - 1
    } else {
        upper
    }
}

pub(super) fn window(count: usize, nearest: usize) -> std::ops::Range<usize> {
    let first = nearest.saturating_sub(5);
    let last = (nearest + 5).min(count);
    if first == 0 {
        0..count.min(MAX_SPLINE_WINDOW)
    } else if last == count {
        count.saturating_sub(MAX_SPLINE_WINDOW)..count
    } else {
        first..last
    }
}

pub(super) fn interpolate(coordinates: &[f64], values: &[f64], coordinate: f64) -> f64 {
    if values.is_empty() || coordinates.len() != values.len() || !coordinate.is_finite() {
        return f64::NAN;
    }
    if values.len() == 1 {
        return values[0];
    }
    let nearest = nearest_index(coordinates, coordinate);
    let range = window(values.len(), nearest);
    interpolate_window(&coordinates[range.clone()], &values[range], coordinate)
}

pub(super) fn interpolate_window(x: &[f64], y: &[f64], coordinate: f64) -> f64 {
    if x.is_empty() || x.len() != y.len() || !coordinate.is_finite() {
        return f64::NAN;
    }
    if x.len() == 1 {
        return y[0];
    }
    let nearest = nearest_index(x, coordinate);
    let upper = x
        .partition_point(|&value| value < coordinate)
        .clamp(1, x.len() - 1);
    let left = upper - 1;
    let width = x[upper] - x[left];
    let t = (coordinate - x[left]) / width;
    let linear = y[left] + t * (y[upper] - y[left]);
    let min = y.iter().copied().fold(f64::INFINITY, f64::min);
    let max = y.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let half_span = max * 0.5 - min * 0.5;
    let credible = (min - half_span)..=(max + half_span);
    if (4..=MAX_SPLINE_WINDOW).contains(&x.len()) {
        let [a, b] = spline_slopes(x, y, left);
        let t2 = t * t;
        let t3 = t2 * t;
        let cubic = (2. * t3 - 3. * t2 + 1.) * y[left]
            + (t3 - 2. * t2 + t) * width * a
            + (-2. * t3 + 3. * t2) * y[upper]
            + (t3 - t2) * width * b;
        if credible.contains(&cubic) {
            return cubic;
        }
    }
    if credible.contains(&linear) {
        linear
    } else {
        y[nearest]
    }
}

fn spline_slopes(x: &[f64], y: &[f64], segment: usize) -> [f64; 2] {
    // Solve the tridiagonal first-derivative equations for a not-a-knot
    // cubic spline, using the same end conditions as scipy interp1d.
    let count = x.len();
    let mut upper = [0.; MAX_SPLINE_WINDOW];
    let mut rhs = [0.; MAX_SPLINE_WINDOW];
    let step = |row: usize| x[row + 1] - x[row];
    let slope = |row: usize| (y[row + 1] - y[row]) / step(row);
    let first = step(0);
    let second = step(1);
    let span = first + second;
    upper[0] = span / second;
    rhs[0] = ((first + 2. * span) * second * slope(0) + first * first * slope(1)) / (span * second);
    for i in 1..count {
        let left = step(i - 1);
        let (lower, diagonal, above, target) = if i + 1 == count {
            let prior = step(i - 2);
            let span = prior + left;
            (
                span,
                prior,
                0.,
                (left * left * slope(i - 2) + (2. * span + left) * prior * slope(i - 1)) / span,
            )
        } else {
            let right = step(i);
            (
                right,
                2. * (left + right),
                left,
                3. * (right * slope(i - 1) + left * slope(i)),
            )
        };
        let pivot = diagonal - lower * upper[i - 1];
        upper[i] = above / pivot;
        rhs[i] = (target - lower * rhs[i - 1]) / pivot;
    }
    for i in (segment..count - 1).rev() {
        rhs[i] -= upper[i] * rhs[i + 1];
    }
    [rhs[segment], rhs[segment + 1]]
}

pub(super) fn average_over_band(
    coordinates: &[f64],
    values: &[f64],
    band: [f64; 2],
) -> Option<f64> {
    let [low, high] = band;
    if !low.is_finite()
        || !high.is_finite()
        || coordinates.len() != values.len()
        || low < *coordinates.first()?
        || high > *coordinates.last()?
        || high < low
    {
        return None;
    }
    let low_value = interpolate(coordinates, values, low);
    if low == high {
        return Some(low_value);
    }
    let start = coordinates.partition_point(|&value| value < low);
    let end = coordinates.partition_point(|&value| value <= high);
    let high_value = interpolate(coordinates, values, high);
    let mut area = 0.;
    let (mut previous, mut brightness) = (low, low_value);
    for (&next, &value) in coordinates[start..end].iter().zip(&values[start..end]) {
        area += (next - previous) * (brightness + value) * 0.5;
        (previous, brightness) = (next, value);
    }
    area += (high - previous) * (brightness + high_value) * 0.5;
    Some(area / (high - low))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_index_handles_short_slices_and_large_coordinates() {
        assert_eq!(nearest_index(&[], 1.0), 0);
        assert_eq!(nearest_index(&[5.0], 1.0), 0);
        assert_eq!(nearest_index(&[1e308, 1.5e308], 1.1e308), 0);
        assert_eq!(nearest_index(&[1e308, 1.5e308], 1.4e308), 1);
    }

    #[test]
    fn not_a_knot_cubic_spline_reproduces_cubic_polynomial_exactly() {
        let x: Vec<f64> = vec![0.0, 0.7, 1.9, 3.2, 5.0, 7.5];
        let poly = |t: f64| 2.0 - 0.5 * t + 0.3 * t * t - 0.04 * t * t * t;
        let y: Vec<f64> = x.iter().copied().map(poly).collect();
        for probe in [0.35, 1.3, 2.5, 4.1, 6.2] {
            let actual = interpolate(&x, &y, probe);
            assert!(
                (actual - poly(probe)).abs() < 1e-12,
                "probe={probe}: actual={actual}, expected={}",
                poly(probe)
            );
        }
        // Oversized window (> 11 points) falls back safely instead of panicking OOB.
        let long_x: Vec<f64> = (0..14).map(|i| i as f64).collect();
        let long_y: Vec<f64> = long_x.iter().map(|&v| 2.0 * v + 1.0).collect();
        assert!((interpolate_window(&long_x, &long_y, 5.5) - 12.0).abs() < 1e-12);
    }

    #[test]
    fn average_over_band_rejects_nan_and_handles_zero_width() {
        let x = [100e9, 150e9, 200e9, 250e9];
        let y = [10.0, 15.0, 20.0, 25.0];
        // NaN endpoints must return None, never Some(NaN).
        assert_eq!(average_over_band(&x, &y, [f64::NAN, 150e9]), None);
        assert_eq!(average_over_band(&x, &y, [120e9, f64::NAN]), None);
        assert_eq!(average_over_band(&x, &y, [150e9, 120e9]), None);
        assert_eq!(average_over_band(&x, &y, [50e9, 150e9]), None);
        assert_eq!(average_over_band(&x, &y, [150e9, 300e9]), None);
        // Zero-width band evaluates exact interpolated value (avoids CASA ZeroDivisionError).
        assert!((average_over_band(&x, &y, [175e9, 175e9]).unwrap() - 17.5).abs() < 1e-12);
        // Multi-point band average of linear curve equals midpoint value.
        assert!((average_over_band(&x, &y, [120e9, 220e9]).unwrap() - 17.0).abs() < 1e-12);
    }
}
