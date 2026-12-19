// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-group weight estimation, summary terms and row updates.
//!
//! Every function here is pure over its inputs, so the batch driver can
//! evaluate the groups of one read batch on separate threads. Each group
//! records its summary contributions as ordered `(weight, count)` terms; the
//! driver folds them into the running [`Moments`](super::classic::Moments) in
//! the original group and row order, which keeps the reported mean and
//! variance bitwise identical to a serial pass.

use std::collections::BTreeMap;
use std::ops::Range;

use casa_core::{ArrayValue, Complex32};
use casa_ms::{MsError, MsResult};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use super::channels::Channels;
use super::classic::VisibilityMoments;
use super::grouping::Group;
use super::output::Output;
use super::{StatWtOptions, StatWtTimeBin};

/// One row's visibilities and flags in casacore cell order: the correlation
/// axis varies fastest, so sample `(correlation, channel)` is at
/// `channel * correlations + correlation`.
#[derive(Clone)]
pub(super) struct Samples {
    shape: [usize; 2],
    values: Vec<Complex32>,
    flags: Vec<bool>,
}

impl Samples {
    /// Wrap flat cell-order buffers of `shape = [correlations, channels]`.
    pub(super) fn from_cell_order(
        shape: [usize; 2],
        values: Vec<Complex32>,
        flags: Vec<bool>,
    ) -> Self {
        assert_eq!(values.len(), shape[0] * shape[1], "visibility cell size");
        assert_eq!(flags.len(), values.len(), "flag cell size");
        Self {
            shape,
            values,
            flags,
        }
    }

    /// Take ownership of two-dimensional visibility and flag cells. Returns
    /// `None` when the cells are not two-dimensional or their shapes differ.
    pub(super) fn from_arrays(values: ArrayD<Complex32>, flags: ArrayD<bool>) -> Option<Self> {
        let &[correlations, channels] = values.shape() else {
            return None;
        };
        if flags.shape() != values.shape() {
            return None;
        }
        Some(Self::from_cell_order(
            [correlations, channels],
            cell_order(values),
            cell_order(flags),
        ))
    }

    pub(super) fn shape(&self) -> [usize; 2] {
        self.shape
    }

    pub(super) fn as_ref(&self) -> SampleRef<'_> {
        SampleRef {
            shape: self.shape,
            values: &self.values,
            flags: &self.flags,
        }
    }
}

/// Borrowed view of one row's visibilities and flags in casacore cell order.
#[derive(Clone, Copy)]
pub(super) struct SampleRef<'a> {
    shape: [usize; 2],
    values: &'a [Complex32],
    flags: &'a [bool],
}

impl SampleRef<'_> {
    fn correlations(&self) -> usize {
        self.shape[0]
    }
}

/// Visibility and flag samples for one read batch, either packed into one
/// flat `[row][channel][correlation]` buffer (one uncached read per column,
/// zero concat copy) or stored per row when cell shapes vary or the storage
/// manager cannot pack them.
pub(super) enum SampleBatch {
    Packed {
        shape: [usize; 2],
        values: Vec<Complex32>,
        flags: Vec<bool>,
    },
    PerRow(Vec<Samples>),
}

impl SampleBatch {
    fn slice(&self, rows: Range<usize>) -> GroupSamples<'_> {
        match self {
            Self::Packed {
                shape,
                values,
                flags,
            } => {
                let stride = shape[0] * shape[1];
                GroupSamples::Packed {
                    shape: *shape,
                    stride,
                    values: &values[rows.start * stride..rows.end * stride],
                    flags: &flags[rows.start * stride..rows.end * stride],
                }
            }
            Self::PerRow(samples) => GroupSamples::PerRow(&samples[rows]),
        }
    }
}

/// Borrowed slice of samples for one group or time window.
#[derive(Clone, Copy)]
pub(super) enum GroupSamples<'a> {
    Packed {
        shape: [usize; 2],
        stride: usize,
        values: &'a [Complex32],
        flags: &'a [bool],
    },
    PerRow(&'a [Samples]),
}

impl<'a> GroupSamples<'a> {
    fn get(self, index: usize) -> SampleRef<'a> {
        match self {
            Self::Packed {
                shape,
                stride,
                values,
                flags,
            } => {
                let start = index * stride;
                SampleRef {
                    shape,
                    values: &values[start..start + stride],
                    flags: &flags[start..start + stride],
                }
            }
            Self::PerRow(samples) => samples[index].as_ref(),
        }
    }

    fn slice(self, range: Range<usize>) -> Self {
        match self {
            Self::Packed {
                shape,
                stride,
                values,
                flags,
            } => Self::Packed {
                shape,
                stride,
                values: &values[range.start * stride..range.end * stride],
                flags: &flags[range.start * stride..range.end * stride],
            },
            Self::PerRow(samples) => Self::PerRow(&samples[range]),
        }
    }

    fn has_uniform_shape(self, expected_channels: usize) -> bool {
        match self {
            Self::Packed { shape, .. } => shape[1] == expected_channels,
            Self::PerRow(samples) => {
                let shape = samples[0].shape();
                shape[1] == expected_channels
                    && samples.iter().all(|sample| sample.shape() == shape)
            }
        }
    }
}

/// Flatten a `[correlation, channel]` cell with the correlation axis fastest.
/// Cells read from casacore storage are Fortran-ordered, so the buffer is
/// reused without copying.
fn cell_order<T: Clone>(array: ArrayD<T>) -> Vec<T> {
    if array.t().is_standard_layout() {
        let len = array.len();
        let (mut buffer, offset) = array.into_raw_vec_and_offset();
        let offset = offset.unwrap_or(0);
        buffer.truncate(offset + len);
        buffer.drain(..offset);
        buffer
    } else {
        array.t().iter().cloned().collect()
    }
}

/// Weight estimates of one group, ready to fold and persist in order.
pub(super) struct GroupOutcome {
    /// `(weight, unflagged count)` contributions to the weight summary,
    /// eight bytes each. A count never exceeds the channels in one bin.
    pub(super) terms: Vec<(f32, u32)>,
    /// Row writes, present only when the caller persists the results.
    pub(super) updates: Vec<RowUpdate>,
}

/// Evaluate the groups of one read batch in parallel. `samples` holds the
/// rows of `batch` in group order. Outcomes are returned in group order.
pub(super) fn evaluate_batch(
    batch: &[Group<'_>],
    samples: &SampleBatch,
    channel_plans: &BTreeMap<i32, Channels>,
    output: &Output,
    options: &StatWtOptions,
    persist: bool,
) -> MsResult<Vec<GroupOutcome>> {
    let mut offsets = Vec::with_capacity(batch.len());
    let mut offset = 0;
    for group in batch {
        offsets.push(offset);
        offset += group.rows.len();
    }
    batch
        .par_iter()
        .zip(offsets)
        .map(|(group, start)| {
            let channels = &channel_plans[&group.rows[0].spectral_window_id];
            let group_samples = samples.slice(start..start + group.rows.len());
            evaluate_group(group, group_samples, channels, output, options, persist)
        })
        .collect()
}

fn evaluate_group(
    group: &Group<'_>,
    samples: GroupSamples<'_>,
    channel_plan: &Channels,
    output: &Output,
    options: &StatWtOptions,
    persist: bool,
) -> MsResult<GroupOutcome> {
    if !samples.has_uniform_shape(channel_plan.fit.len()) {
        return Err(MsError::InvalidInput(
            "visibility shape disagrees with spectral window".into(),
        ));
    }
    let correlations = samples.get(0).correlations();
    let use_duration_scalar = !output.spectral
        && matches!(options.time_bin, StatWtTimeBin::Seconds(_))
        && !options.sliding;
    let mut outcome = GroupOutcome {
        terms: Vec::with_capacity(group.rows.len() * channel_plan.bins.len() * correlations),
        updates: Vec::with_capacity(if persist { group.rows.len() } else { 0 }),
    };
    let mut previous_window = 0..0;
    let mut variances = Vec::new();
    let mut weights = Vec::new();
    for (index, &row) in group.rows.iter().enumerate() {
        let sample = samples.get(index);
        let window = group.window(index, options.time_bin, options.sliding);
        if window != previous_window {
            variances = estimate_variances(
                samples.slice(window.clone()),
                &group.exposures[window.clone()],
                channel_plan,
                options,
            );
            previous_window = window;
        }
        let exposure = group.exposures[index];
        weights.clear();
        weights.extend(variances.iter().map(|&variance| {
            if variance == 0.0 {
                0.0
            } else {
                (exposure / variance) as f32
            }
        }));
        add_summary(
            &mut |weight, count| {
                let count = u32::try_from(count).expect("channel bin count fits u32");
                outcome.terms.push((weight, count));
            },
            sample,
            &weights,
            channel_plan,
            output.spectral,
            options.combine.correlations,
        );
        if persist {
            outcome.updates.push(RowUpdate::new(
                row.row_index,
                group.flag_rows[index],
                sample,
                &weights,
                channel_plan,
                output,
                options,
                use_duration_scalar.then_some((variances.as_slice(), exposure)),
            ));
        }
    }
    Ok(outcome)
}

/// Report each estimated weight with the number of previously unflagged
/// samples it represents. Zero counts are skipped: they leave the summary
/// unchanged.
pub(super) fn add_summary(
    summary: &mut impl FnMut(f32, usize),
    sample: SampleRef<'_>,
    weights: &[f32],
    channels: &Channels,
    spectral: bool,
    combine: bool,
) {
    let correlations = sample.correlations();
    if correlations == 0 {
        return;
    }
    if !spectral {
        let mut seen = vec![false; correlations];
        for (bin, bounds) in channels.bins.iter().enumerate() {
            let flags = &sample.flags[bounds.start * correlations..bounds.end * correlations];
            let weights = &weights[bin * correlations..][..correlations];
            if combine {
                if flags.iter().any(|&flag| !flag) {
                    summary(weights[0], 1);
                }
                continue;
            }
            seen.fill(false);
            let mut remaining = correlations;
            for row_flags in flags.chunks_exact(correlations) {
                for (found, &flag) in seen.iter_mut().zip(row_flags) {
                    if !flag && !*found {
                        *found = true;
                        remaining -= 1;
                    }
                }
                if remaining == 0 {
                    break;
                }
            }
            for (&weight, &found) in weights.iter().zip(&seen) {
                if found {
                    summary(weight, 1);
                }
            }
        }
        return;
    }
    let mut counts = vec![0usize; correlations];
    for (bin, bounds) in channels.bins.iter().enumerate() {
        counts.fill(0);
        for flags in sample.flags[bounds.start * correlations..bounds.end * correlations]
            .chunks_exact(correlations)
        {
            for (count, &flag) in counts.iter_mut().zip(flags) {
                *count += usize::from(!flag);
            }
        }
        let weights = &weights[bin * correlations..][..correlations];
        for (&weight, &count) in weights.iter().zip(&counts) {
            if count != 0 {
                summary(weight, count);
            }
        }
    }
}

/// Values to write for one MAIN row.
pub(super) struct RowUpdate {
    pub(super) row: usize,
    pub(super) values: Vec<ArrayValue>,
    /// Present only when at least one channel flag changed to `true`.
    pub(super) flags: Option<ArrayValue>,
    /// Present only when `FLAG_ROW` changed from its persisted value.
    pub(super) row_flagged: Option<bool>,
}

impl RowUpdate {
    #[allow(clippy::too_many_arguments)]
    fn new(
        row: usize,
        existing_flag_row: bool,
        sample: SampleRef<'_>,
        weights: &[f32],
        channels: &Channels,
        output: &Output,
        options: &StatWtOptions,
        duration_scalar: Option<(&[f64], f64)>,
    ) -> Self {
        let correlations = sample.correlations();
        let is_rejected = |weight: f32| {
            weight == 0.0
                || options
                    .weight_range
                    .is_some_and(|[low, high]| f64::from(weight) < low || f64::from(weight) > high)
        };
        let mut flag_changed = false;
        'check: for (bin, bounds) in channels.bins.iter().enumerate() {
            for correlation in 0..correlations {
                if is_rejected(weights[bin * correlations + correlation])
                    && bounds
                        .clone()
                        .any(|channel| !sample.flags[channel * correlations + correlation])
                {
                    flag_changed = true;
                    break 'check;
                }
            }
        }
        let mut updated_flags = flag_changed.then(|| sample.flags.to_vec());
        let mut spectrum = output.spectral.then(|| vec![0.0_f32; sample.flags.len()]);
        if updated_flags.is_some() || spectrum.is_some() {
            for (bin, bounds) in channels.bins.iter().enumerate() {
                for correlation in 0..correlations {
                    let weight = weights[bin * correlations + correlation];
                    let rejected = is_rejected(weight);
                    let value = if rejected { 0.0 } else { weight };
                    for channel in bounds.clone() {
                        let index = channel * correlations + correlation;
                        if let Some(flags) = &mut updated_flags
                            && rejected
                        {
                            flags[index] = true;
                        }
                        if let Some(spectrum) = &mut spectrum {
                            spectrum[index] = value;
                        }
                    }
                }
            }
        }
        let effective_flags = updated_flags.as_deref().unwrap_or(sample.flags);
        let scalar_weights = if let Some(spectrum) = &spectrum {
            spectral_scalar_weights(
                spectrum,
                effective_flags,
                weights,
                channels,
                correlations,
                options.combine.correlations,
            )
        } else if let Some((variances, exposure)) = duration_scalar {
            // The duration-block scalar path divides exposure by the bin variance directly.
            variances
                .iter()
                .map(|value| (exposure / value) as f32)
                .collect()
        } else {
            weights.to_vec()
        };
        let new_flag_row = effective_flags.iter().all(|&flag| flag);
        let shape = sample.shape;
        Self {
            row,
            values: output.cells(&scalar_weights, spectrum, shape),
            flags: updated_flags.map(|flags| {
                ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), flags).expect("flag cell shape"),
                )
            }),
            row_flagged: (new_flag_row != existing_flag_row).then_some(new_flag_row),
        }
    }
}

fn spectral_scalar_weights(
    spectrum: &[f32],
    flags: &[bool],
    weights: &[f32],
    channels: &Channels,
    correlations: usize,
    combine: bool,
) -> Vec<f32> {
    // With one channel bin, every unflagged channel in a correlation (and
    // across all correlations when combined) carries the same finite weight,
    // so the median equals that weight whenever any channel stays unflagged.
    if channels.bins.len() == 1 && weights.iter().all(|weight| weight.is_finite()) {
        if combine {
            if correlations > 0
                && weights
                    .iter()
                    .all(|&weight| weight.to_bits() == weights[0].to_bits())
            {
                let value = if flags.iter().any(|&flag| !flag) {
                    weights[0]
                } else {
                    0.0
                };
                return vec![value; correlations];
            }
        } else {
            return (0..correlations)
                .map(|correlation| {
                    let any_unflagged = flags
                        .iter()
                        .skip(correlation)
                        .step_by(correlations)
                        .any(|&flag| !flag);
                    if any_unflagged {
                        weights[correlation]
                    } else {
                        0.0
                    }
                })
                .collect();
        }
    }
    spectral_medians(spectrum, flags, correlations, combine)
}

fn spectral_medians(
    spectrum: &[f32],
    flags: &[bool],
    correlations: usize,
    combine: bool,
) -> Vec<f32> {
    let mut values = Vec::with_capacity(flags.len() / correlations.max(1));
    let mut median = |selected: Range<usize>| {
        values.clear();
        for correlation in selected {
            values.extend(
                spectrum
                    .iter()
                    .zip(flags)
                    .skip(correlation)
                    .step_by(correlations)
                    .filter_map(|(&weight, &flag)| (!flag).then_some(weight)),
            );
        }
        let midpoint = values.len() / 2;
        let even = values.len() % 2 == 0;
        if values.is_empty() {
            return 0.0;
        }
        let (lower, middle, _) = values.select_nth_unstable_by(midpoint, f32::total_cmp);
        if even {
            (0.5 * (f64::from(*middle)
                + f64::from(*lower.iter().max_by(|a, b| a.total_cmp(b)).unwrap())))
                as f32
        } else {
            *middle
        }
    };
    if combine {
        vec![median(0..correlations); correlations]
    } else {
        (0..correlations)
            .map(|correlation| median(correlation..correlation + 1))
            .collect()
    }
}

/// Estimate one variance per channel bin and correlation over a time window.
pub(super) fn estimate_variances(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    options: &StatWtOptions,
) -> Vec<f64> {
    let correlations = samples.get(0).correlations();
    if correlations == 0 {
        return Vec::new();
    }
    let combine = options.combine.correlations;
    if options.algorithm.uses_classical_moments() {
        estimate_classical_variances(samples, exposures, channels, correlations, combine, options)
    } else {
        estimate_robust_variances(samples, exposures, channels, correlations, combine, options)
    }
}

fn estimate_classical_variances(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    correlations: usize,
    combine: bool,
    options: &StatWtOptions,
) -> Vec<f64> {
    let mut variances = Vec::with_capacity(channels.bins.len() * correlations);
    let slots = if combine { 1 } else { correlations };
    let mut estimates = vec![VisibilityMoments::default(); slots];
    let mut counts = vec![0usize; slots];
    for ranges in &channels.fit_ranges {
        if !combine && correlations == 2 {
            let (mut e0, mut e1) = (VisibilityMoments::default(), VisibilityMoments::default());
            let (mut c0, mut c1) = (0usize, 0usize);
            for (index, &exposure) in exposures.iter().enumerate() {
                let row = samples.get(index);
                for range in ranges {
                    let slice = range.start * 2..range.end * 2;
                    let (flag_pairs, _) = row.flags[slice.clone()].as_chunks::<2>();
                    let (vis_pairs, _) = row.values[slice].as_chunks::<2>();
                    for (&flags, &vis) in flag_pairs.iter().zip(vis_pairs) {
                        if !flags[0] {
                            c0 += 1;
                            e0.add(vis[0], exposure);
                        }
                        if !flags[1] {
                            c1 += 1;
                            e1.add(vis[1], exposure);
                        }
                    }
                }
            }
            variances.push(if c0 < options.minimum_samples {
                0.0
            } else {
                e0.variance()
            });
            variances.push(if c1 < options.minimum_samples {
                0.0
            } else {
                e1.variance()
            });
            continue;
        }
        estimates.fill(VisibilityMoments::default());
        counts.fill(0);
        for (index, &exposure) in exposures.iter().enumerate() {
            let row = samples.get(index);
            for range in ranges {
                let slice = range.start * correlations..range.end * correlations;
                for (flags, vis) in row.flags[slice.clone()]
                    .chunks_exact(correlations)
                    .zip(row.values[slice].chunks_exact(correlations))
                {
                    for (correlation, (&flag, &visibility)) in flags.iter().zip(vis).enumerate() {
                        if !flag {
                            let bin = if combine { 0 } else { correlation };
                            counts[bin] += 1;
                            estimates[bin].add(visibility, exposure);
                        }
                    }
                }
            }
        }
        let bin_start = variances.len();
        variances.extend((0..slots).map(|slot| {
            if counts[slot] < options.minimum_samples {
                0.0
            } else {
                estimates[slot].variance()
            }
        }));
        if combine {
            variances.resize(bin_start + correlations, variances[bin_start]);
        }
    }
    variances
}

fn estimate_robust_variances(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    correlations: usize,
    combine: bool,
    options: &StatWtOptions,
) -> Vec<f64> {
    let mut variances = Vec::with_capacity(channels.bins.len() * correlations);
    let slots = if combine { 1 } else { correlations };
    let mut robust_samples = vec![Vec::new(); slots];
    for ranges in &channels.fit_ranges {
        for bucket in &mut robust_samples {
            bucket.clear();
        }
        for (index, &exposure) in exposures.iter().enumerate() {
            let row = samples.get(index);
            for range in ranges {
                let slice = range.start * correlations..range.end * correlations;
                for (flags, vis) in row.flags[slice.clone()]
                    .chunks_exact(correlations)
                    .zip(row.values[slice].chunks_exact(correlations))
                {
                    for (correlation, (&flag, &visibility)) in flags.iter().zip(vis).enumerate() {
                        if !flag {
                            let bin = if combine { 0 } else { correlation };
                            robust_samples[bin].push((visibility, exposure));
                        }
                    }
                }
            }
        }
        let bin_start = variances.len();
        variances.extend((0..slots).map(|slot| {
            if robust_samples[slot].len() < options.minimum_samples {
                0.0
            } else {
                options.algorithm.variance(&robust_samples[slot])
            }
        }));
        if combine {
            variances.resize(bin_start + correlations, variances[bin_start]);
        }
    }
    variances
}
