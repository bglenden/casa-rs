// SPDX-License-Identifier: LGPL-3.0-or-later
//! Iterative MAD line finder matching CASA's `SingleDish/LineFinder.cc` & `LineFindingUtils.cc`.

use std::ops::RangeInclusive;

const BIN_STATISTICS_FAILED: &str = "Failed AlwaysAssert status == LIBSAKURA_SYMBOL(Status_kOK)";

/// MAD-based spectral line detector matching CASA's `LineFinder` (`maskmode="auto"`).
#[derive(Debug, Clone, Copy)]
pub struct MadLineFinder {
    threshold: f32,
    average_limit: i64,
    min_width: i64,
    edges: [i64; 2],
    symmetric_edges: bool,
}

impl MadLineFinder {
    /// Store the controls without validating them. Single-dish tasks skip fully
    /// flagged spectra, so widths and edges are checked only in [`Self::find_lines`].
    /// A single edge applies to both ends. Empty edges keep all channels.
    #[must_use]
    pub fn from_params(threshold: f64, average_limit: i64, min_width: i64, edges: &[i64]) -> Self {
        let left = edges.first().copied().unwrap_or(0);
        let right = edges.get(1).copied().unwrap_or(left);
        Self {
            threshold: threshold as f32,
            average_limit,
            min_width,
            edges: [left, right],
            symmetric_edges: edges.len() == 1,
        }
    }

    /// Validate controls before processing spectra, as required for image baselines.
    ///
    /// # Errors
    /// Requires a finite positive threshold, nonnegative averaging limit,
    /// positive minimum width and at most two nonnegative edge counts.
    pub fn new(
        threshold: f64,
        average_limit: i64,
        min_width: i64,
        edges: &[i64],
    ) -> Result<Self, String> {
        let threshold_f32 = threshold as f32;
        if !threshold.is_finite() || !threshold_f32.is_finite() || threshold_f32 <= 0.0 {
            return Err("threshold must be positive.".into());
        }
        if average_limit < 0 {
            return Err("Failed AlwaysAssert avg_limit >= 0".into());
        }
        if min_width <= 0 {
            return Err("Failed AlwaysAssert minwidth > 0".into());
        }
        if edges.len() > 2 || edges.iter().any(|&v| v < 0) {
            return Err("edge must be a list of 1 or 2 zero or positive elements".into());
        }
        Ok(Self::from_params(
            threshold,
            average_limit,
            min_width,
            edges,
        ))
    }

    /// Exclude edge channels and detected spectral lines from `included`.
    ///
    /// # Errors
    /// Propagates errors from [`Self::find_lines`].
    pub fn exclude_lines(&self, spectrum: &[f32], included: &mut [bool]) -> Result<(), String> {
        for range in self.find_lines(spectrum, included)? {
            included[range].fill(false);
        }
        Ok(())
    }

    /// Mask configured `[left, right]` edge channels and return inclusive channel ranges of detected lines.
    ///
    /// Matching CASA's `MADLineFinder`, configured edge channels are masked in `included`
    /// before checking the minimum valid-channel count or running the binning levels.
    ///
    /// # Errors
    /// Fails on mismatched lengths, non-positive or non-finite `threshold`, invalid widths
    /// or edges, fewer than `2 + left + right` usable channels after masking, or a binning failure.
    pub fn find_lines(
        &self,
        spectrum: &[f32],
        included: &mut [bool],
    ) -> Result<Vec<RangeInclusive<usize>>, String> {
        let channels = spectrum.len();
        if included.len() != channels {
            return Err("Spectrum and line-finder mask lengths disagree.".into());
        }
        if !self.threshold.is_finite() || self.threshold <= 0.0 {
            return Err("threshold must be positive.".into());
        }
        let min_width = usize::try_from(self.min_width)
            .ok()
            .filter(|&width| width != 0)
            .ok_or("Failed AlwaysAssert minwidth > 0")?;
        let average_limit = usize::try_from(self.average_limit)
            .map_err(|_| "Failed AlwaysAssert avg_limit >= 0")?;
        if min_width >= channels {
            return Err("Failed AlwaysAssert maxwidth > static_cast<size_t>(minwidth)".into());
        }
        let edge = |value| {
            usize::try_from(value).map_err(|_| {
                if self.symmetric_edges {
                    "Failed AlwaysAssert edge[0] >= 0"
                } else {
                    "Failed AlwaysAssert edge[0] >= 0 && edge[1] >= 0"
                }
            })
        };
        let [left, right] = [edge(self.edges[0])?, edge(self.edges[1])?];
        let edges = left
            .checked_add(right)
            .ok_or("Invalid line finder edge channels.")?;
        if edges >= channels.saturating_sub(2) {
            return Err(
                "Failed AlwaysAssert edge.first+edge.second<num_data-min_valid_elem".into(),
            );
        }
        included[..left].fill(false);
        included[channels - right..].fill(false);
        if included.iter().filter(|&&valid| valid).count() < 2 + edges {
            return Err(
                "Failed AlwaysAssert num_valid_elem >= min_valid_elem+edge.first+edge.second"
                    .into(),
            );
        }

        let mut factor = 1usize;
        let mut lines = Vec::new();
        loop {
            let offset = factor / 2;
            let (binned, valid) = bin_spectrum(spectrum, included, factor, offset)?;
            lines.extend(self.detect_level(&binned, &valid, channels, factor, offset, min_width)?);
            let Some(next) = factor.checked_mul(4) else {
                break;
            };
            if next > average_limit {
                break;
            }
            factor = next;
        }
        Ok(merge_overlapping(lines))
    }

    fn detect_level(
        self,
        binned: &[f32],
        valid: &[bool],
        channels: usize,
        factor: usize,
        offset: usize,
        min_width: usize,
    ) -> Result<Vec<RangeInclusive<usize>>, String> {
        let mut search = valid.to_vec();
        let mut best = Vec::new();
        let mut best_threshold = f32::MAX;
        let mut best_channels = 0;
        for _ in 0..10 {
            // A level can have too few fully unmasked bins even when the
            // original spectrum has enough channels for its fit.
            if search.iter().filter(|&&valid| valid).take(2).count() < 2 {
                break;
            }
            let median = masked_median(binned, &search, 1.0);
            let deviation: Vec<f32> = binned
                .iter()
                .map(|sample| (sample - median).abs())
                .collect();
            let mad = masked_median(&deviation, &search, 0.8);
            let threshold =
                (f64::from(self.threshold) * (factor as f64).sqrt() * f64::from(mad)) as f32;
            if !threshold.is_finite() {
                return Err(BIN_STATISTICS_FAILED.into());
            }
            if threshold >= best_threshold {
                break;
            }
            let narrowest = (min_width / factor).max(1);
            let mut detected = detect_ranges(&deviation, valid, threshold, narrowest);
            extend_wings(&mut detected, &deviation, valid, mad);
            let widest = (channels / factor).max(1);
            let detected = merge_ranges(detected, widest);
            let ranges: Vec<RangeInclusive<usize>> = detected
                .into_iter()
                .map(|range| {
                    range.start() * factor + offset..=range.end() * factor + (factor - 1) + offset
                })
                .filter(|range| (min_width..=channels).contains(&range.clone().count()))
                .collect();

            // CASA updates the binned search mask with de-binned indices,
            // clipped to the length of the binned array.
            for range in &ranges {
                if *range.start() < search.len() {
                    let end = (*range.end()).min(search.len() - 1);
                    search[*range.start()..=end].fill(false);
                }
            }
            let found: usize = ranges
                .iter()
                .map(|range| range.end() - range.start() + 1)
                .sum();
            if found <= best_channels {
                break;
            }
            best_channels = found;
            best_threshold = threshold;
            best = ranges;
        }
        Ok(best)
    }
}

fn masked_median(values: &[f32], mask: &[bool], fraction: f32) -> f32 {
    let mut samples: Vec<f32> = values
        .iter()
        .zip(mask)
        .filter_map(|(&value, &valid)| valid.then_some(value))
        .collect();
    let count = (samples.len() as f32 * fraction) as usize;
    if count == 0 {
        return f32::NAN;
    }
    let (left, &mut hi, _) = samples.select_nth_unstable_by(count / 2, f32::total_cmp);
    let lo = if count.is_multiple_of(2) {
        left.iter().copied().max_by(f32::total_cmp).unwrap_or(hi)
    } else {
        hi
    };
    (lo + hi) / 2.0
}

fn bin_spectrum(
    spectrum: &[f32],
    included: &[bool],
    factor: usize,
    offset: usize,
) -> Result<(Vec<f32>, Vec<bool>), String> {
    // CASA's binDataAndMask returns zero bins even for an exact fit at
    // this boundary. Computing MAD on that empty result fails.
    if offset + factor >= spectrum.len() {
        return Err(BIN_STATISTICS_FAILED.into());
    }
    Ok(spectrum[offset..]
        .chunks_exact(factor)
        .zip(included[offset..].chunks_exact(factor))
        .map(|(values, mask)| {
            let valid = mask.iter().all(|&value| value);
            let value = if valid {
                values.iter().sum::<f32>() / factor as f32
            } else {
                0.0
            };
            (value, valid)
        })
        .unzip())
}

fn detect_ranges(
    deviation: &[f32],
    valid: &[bool],
    threshold: f32,
    min_width: usize,
) -> Vec<RangeInclusive<usize>> {
    let mut result = Vec::new();
    let mut start = None;
    for (index, line) in deviation
        .iter()
        .zip(valid)
        .map(|(&value, &valid)| valid && value >= threshold)
        .chain([false])
        .enumerate()
    {
        if line {
            start.get_or_insert(index);
        } else if let Some(first) = start.take()
            && index - first >= min_width
        {
            result.push(first..=index - 1);
        }
    }
    result
}

fn extend_wings(ranges: &mut [RangeInclusive<usize>], deviation: &[f32], valid: &[bool], mad: f32) {
    let sign = |index: usize| deviation[index].partial_cmp(&mad);
    for range in ranges {
        let (mut left, mut right) = (*range.start(), *range.end());
        let left_sign = sign(left);
        let right_sign = sign(right);
        while left > 0 && valid[left - 1] && sign(left - 1) == left_sign {
            left -= 1;
        }
        while right + 1 < valid.len() && valid[right + 1] && sign(right + 1) == right_sign {
            right += 1;
        }
        *range = left..=right;
    }
}

fn merge_overlapping(mut ranges: Vec<RangeInclusive<usize>>) -> Vec<RangeInclusive<usize>> {
    ranges.sort_by_key(|range| *range.start());
    let mut overlapping: Vec<RangeInclusive<usize>> = Vec::new();
    for range in ranges {
        if let Some(previous) = overlapping.last_mut()
            && range.start() <= previous.end()
        {
            *previous = *previous.start()..=*(previous.end().max(range.end()));
        } else {
            overlapping.push(range);
        }
    }
    overlapping
}

fn merge_ranges(
    ranges: Vec<RangeInclusive<usize>>,
    max_width: usize,
) -> Vec<RangeInclusive<usize>> {
    let mut result: Vec<RangeInclusive<usize>> = Vec::new();
    for range in merge_overlapping(ranges)
        .into_iter()
        .filter(|range| range.end() - range.start() < max_width)
    {
        if let Some(previous) = result.last_mut() {
            let current_width = range.end() - range.start();
            let previous_width = previous.end() - previous.start();
            let gap = range.start() - previous.end();
            if gap < current_width.min(previous_width) / 4
                && range.end() - previous.start() < max_width
            {
                *previous = *previous.start()..=*range.end();
                continue;
            }
        }
        result.push(range);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_median_uses_the_lowest_fraction_of_valid_samples() {
        let values = [9.0_f32, -1.0, -0.0, 5.0, 2.0, -4.0, 0.0, 7.0, 1.0];
        let mut mask = [true; 9];
        mask[1] = false;
        for len in 2..=values.len() {
            let mut sorted: Vec<_> = values[..len]
                .iter()
                .copied()
                .zip(mask)
                .filter_map(|(value, valid)| valid.then_some(value))
                .collect();
            sorted.sort_by(f32::total_cmp);
            for fraction in [0.8_f32, 1.0] {
                let count = (sorted.len() as f32 * fraction) as usize;
                let actual = masked_median(&values[..len], &mask[..len], fraction);
                if count == 0 {
                    assert!(actual.is_nan());
                } else {
                    let expected = (sorted[(count - 1) / 2] + sorted[count / 2]) / 2.0;
                    assert_eq!(actual.to_bits(), expected.to_bits());
                }
            }
        }
    }

    #[test]
    fn four_channel_bins_return_inclusive_ranges_before_exclusion() {
        let mut spectrum = [0.0; 69];
        spectrum[2..66].copy_from_slice(&[1., -2., 1., -2., 2., -1., 2., -1.].repeat(8));
        // Too narrow at full resolution. With offset two, bin seven spans 30..=33.
        spectrum[30] = 102.0;
        let finder = MadLineFinder::new(5.0, 4, 4, &[2, 3]).unwrap();
        let mut mask = [true; 69];
        let lines = finder.find_lines(&spectrum, &mut mask).unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0], 30..=33);
        assert_eq!(mask, std::array::from_fn(|i| (2..66).contains(&i)));
        finder.exclude_lines(&spectrum, &mut mask).unwrap();
        assert_eq!(
            mask,
            std::array::from_fn(|i| (2..66).contains(&i) && !(30..=33).contains(&i))
        );
    }

    #[test]
    fn masked_bins_are_skipped_but_an_empty_binning_level_fails() {
        let finder = MadLineFinder::new(5.0, 4, 3, &[]).unwrap();
        let mut mask = [true, false].repeat(8);
        assert!(finder.find_lines(&[1.0; 16], &mut mask).unwrap().is_empty());
        assert_eq!(mask, [true, false].repeat(8));
        assert_eq!(
            finder.find_lines(&[1.0; 6], &mut [true; 6]).unwrap_err(),
            "Failed AlwaysAssert status == LIBSAKURA_SYMBOL(Status_kOK)"
        );
        assert_eq!(
            finder.find_lines(&[1.0; 6], &mut [true; 5]).unwrap_err(),
            "Spectrum and line-finder mask lengths disagree."
        );
    }

    #[test]
    fn line_finder_masks_emission_spike_and_edges() {
        let mut spectrum: Vec<f32> = (0..64).map(|i| ((i % 3) as f32 - 1.0) * 0.1).collect();
        spectrum[28..35].fill(20.0);
        let mut mask = vec![true; 64];
        let finder = MadLineFinder::new(5.0, 4, 4, &[2, 2]).unwrap();
        finder.exclude_lines(&spectrum, &mut mask).unwrap();
        assert!(!mask[0] && !mask[1] && !mask[62] && !mask[63]);
        assert!((28..35).all(|i| !mask[i]));
        assert!(mask[10] && mask[50]);
    }

    #[test]
    fn rejects_nonpositive_nan_and_f32_overflowing_thresholds() {
        assert_eq!(
            MadLineFinder::new(1e39, 4, 4, &[]).unwrap_err(),
            "threshold must be positive."
        );
        let spec: Vec<f32> = (0..64).map(|i| ((i % 3) as f32 - 1.0) * 0.1).collect();
        for bad in [-5.0, 0.0, f64::NAN, 1e39] {
            let finder = MadLineFinder::from_params(bad, 4, 4, &[]);
            let mut mask = vec![true; 64];
            assert_eq!(
                finder.find_lines(&spec, &mut mask).unwrap_err(),
                "threshold must be positive."
            );
            assert!(mask.iter().all(|&m| m));
        }
    }
}
