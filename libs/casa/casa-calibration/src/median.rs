// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calibration median conventions used by casacore.

/// `median(MaskedArray, sorted=false)` tests the unmasked array's
/// length, even when the window or a flag leaves very few valid values.
pub(crate) fn masked_median(samples: &mut [f32], series_len: usize) -> f32 {
    if series_len <= 100 {
        return median_with_even_mean(samples);
    }
    // MaskArrMath.tcc selects (nelementsValid - 1) / 2.
    let lower = (samples.len() - 1) / 2;
    *samples.select_nth_unstable_by(lower, f32::total_cmp).1
}

/// The median, the mean of the middle two for an even count, as casacore's
/// `partialMedians(..., takeEvenMean=True)` that CASA uses for a row's
/// channel-independent weight.
pub(crate) fn median_with_even_mean(values: &mut [f32]) -> f32 {
    if values.is_empty() {
        return 0.0;
    }
    let middle = values.len() / 2;
    let even = values.len().is_multiple_of(2);
    let first = values[0];
    if values
        .iter()
        .all(|value| value.to_bits() == first.to_bits())
    {
        return if even { (first + first) / 2.0 } else { first };
    }
    let (lower, upper, _) = values.select_nth_unstable_by(middle, f32::total_cmp);
    let upper = *upper;
    if even {
        let lower = lower
            .iter()
            .copied()
            .max_by(f32::total_cmp)
            .expect("nonempty even lower half");
        (lower + upper) / 2.0
    } else {
        upper
    }
}
