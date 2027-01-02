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
pub(super) enum SampleBatch<'a> {
    PackedRef {
        shape: [usize; 2],
        values: &'a [Complex32],
        flags: &'a [bool],
    },
    PackedOwned {
        shape: [usize; 2],
        values: Vec<Complex32>,
        flags: Vec<bool>,
    },
    PerRow(Vec<Samples>),
}

impl SampleBatch<'_> {
    fn slice(&self, rows: Range<usize>) -> GroupSamples<'_> {
        match self {
            Self::PackedRef {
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
            Self::PackedOwned {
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

    fn packed_shape(&self) -> Option<[usize; 2]> {
        match self {
            Self::PackedRef { shape, .. } | Self::PackedOwned { shape, .. } => Some(*shape),
            Self::PerRow(_) => None,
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

/// Flat packed weight and flag updates emitted directly by `evaluate_batch`
/// without per-row `ArrayD` allocations.
pub(super) struct PackedUpdates {
    pub(super) shape: [usize; 2],
    pub(super) rows: Vec<usize>,
    /// `[row][corr]` when `output.has_weight() || output.has_sigma()`.
    pub(super) scalar_weights: Vec<f32>,
    /// `[row][chan][corr]` when `output.spectral`.
    pub(super) spectra: Vec<f32>,
    /// Table row indices whose `FLAG` cell changed to reject samples.
    pub(super) flag_rows: Vec<usize>,
    /// Packed `[changed_idx][chan][corr]` flags aligned with `flag_rows`.
    pub(super) flag_data: Vec<bool>,
    /// `(row, new_flag_row)` pairs where `FLAG_ROW` changed from persisted state.
    pub(super) changed_flag_rows: Vec<(usize, bool)>,
}

impl PackedUpdates {
    pub(super) fn empty(shape: [usize; 2]) -> Self {
        Self {
            shape,
            rows: Vec::new(),
            scalar_weights: Vec::new(),
            spectra: Vec::new(),
            flag_rows: Vec::new(),
            flag_data: Vec::new(),
            changed_flag_rows: Vec::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(super) fn byte_len(&self) -> usize {
        self.rows.len() * size_of::<usize>()
            + self.scalar_weights.len() * size_of::<f32>()
            + self.spectra.len() * size_of::<f32>()
            + self.flag_rows.len() * size_of::<usize>()
            + self.flag_data.len() * size_of::<bool>()
    }

    pub(super) fn extend_from(&mut self, mut other: Self) {
        debug_assert_eq!(self.shape, other.shape);
        self.rows.append(&mut other.rows);
        self.scalar_weights.append(&mut other.scalar_weights);
        self.spectra.append(&mut other.spectra);
        self.flag_rows.append(&mut other.flag_rows);
        self.flag_data.append(&mut other.flag_data);
        self.changed_flag_rows.append(&mut other.changed_flag_rows);
    }

    /// Sort and drain all rows whose row tile is strictly below `frontier_tile`
    /// (or all rows when `frontier_tile` is `None`). Caller must have drained
    /// `changed_flag_rows` separately.
    pub(super) fn drain_sorted_before(
        &mut self,
        frontier_tile: Option<usize>,
        row_tile: usize,
    ) -> Self {
        self.drain_sorted_before_min(frontier_tile, row_tile, 0)
    }

    /// Like [`Self::drain_sorted_before`], but defers partial flushes with
    /// fewer than `min_rows` rows so `TileRunWriter` writes large aligned runs
    /// and `gather_indices` does not repeatedly copy a large tail.
    pub(super) fn drain_sorted_before_min(
        &mut self,
        frontier_tile: Option<usize>,
        row_tile: usize,
        min_rows: usize,
    ) -> Self {
        if self.rows.is_empty() {
            return Self::empty(self.shape);
        }
        let sorted = self.rows.windows(2).all(|pair| pair[0] < pair[1]);
        if frontier_tile.is_none() && sorted {
            return std::mem::replace(self, Self::empty(self.shape));
        }
        if let Some(frontier) = frontier_tile
            && row_tile > 1
            && !self.rows.iter().any(|&row| row / row_tile < frontier)
        {
            return Self::empty(self.shape);
        }
        let mut order: Vec<usize> = (0..self.rows.len()).collect();
        if !sorted {
            order.sort_unstable_by_key(|&idx| self.rows[idx]);
        }
        let split = match frontier_tile {
            Some(frontier) if row_tile > 1 => {
                order.partition_point(|&idx| self.rows[idx] / row_tile < frontier)
            }
            _ => order.len(),
        };
        if split == 0 || (split < order.len() && split < min_rows) {
            return Self::empty(self.shape);
        }
        if split == order.len() && sorted {
            return std::mem::replace(self, Self::empty(self.shape));
        }
        let flag_slots = self.build_flag_slots();
        let flushed = self.gather_indices(&order[..split], flag_slots.as_deref());
        let kept = self.gather_indices(&order[split..], flag_slots.as_deref());
        *self = kept;
        flushed
    }

    fn build_flag_slots(&self) -> Option<Vec<u32>> {
        if self.flag_rows.is_empty() {
            return None;
        }
        let mut slots = vec![u32::MAX; self.rows.len()];
        let mut cursor = 0usize;
        for (flag_idx, &flag_row) in self.flag_rows.iter().enumerate() {
            while cursor < self.rows.len() && self.rows[cursor] != flag_row {
                cursor += 1;
            }
            if cursor < self.rows.len() {
                slots[cursor] = flag_idx as u32;
                cursor += 1;
            }
        }
        Some(slots)
    }

    fn gather_indices(&self, indices: &[usize], flag_slots: Option<&[u32]>) -> Self {
        let corr = self.shape[0];
        let cell_len = corr * self.shape[1];
        let has_scalars = !self.scalar_weights.is_empty();
        let has_spectra = !self.spectra.is_empty();
        let mut out = Self {
            shape: self.shape,
            rows: Vec::with_capacity(indices.len()),
            scalar_weights: Vec::with_capacity(if has_scalars { indices.len() * corr } else { 0 }),
            spectra: Vec::with_capacity(if has_spectra {
                indices.len() * cell_len
            } else {
                0
            }),
            flag_rows: Vec::new(),
            flag_data: Vec::new(),
            changed_flag_rows: Vec::new(),
        };
        for &idx in indices {
            out.rows.push(self.rows[idx]);
            if has_scalars {
                let start = idx * corr;
                out.scalar_weights
                    .extend_from_slice(&self.scalar_weights[start..start + corr]);
            }
            if has_spectra {
                let start = idx * cell_len;
                out.spectra
                    .extend_from_slice(&self.spectra[start..start + cell_len]);
            }
            if let Some(slots) = flag_slots {
                let flag_idx = slots[idx];
                if flag_idx != u32::MAX {
                    let flag_idx = flag_idx as usize;
                    out.flag_rows.push(self.rows[idx]);
                    let start = flag_idx * cell_len;
                    out.flag_data
                        .extend_from_slice(&self.flag_data[start..start + cell_len]);
                }
            }
        }
        out
    }
}

pub(super) enum GroupUpdates {
    None,
    Packed(PackedUpdates),
    PerRow(Vec<RowUpdate>),
}

/// Weight estimates of one group, ready to fold and persist in order.
pub(super) struct GroupOutcome {
    /// `(weight, unflagged count)` contributions to the weight summary,
    /// eight bytes each. A count never exceeds the channels in one bin.
    pub(super) terms: Vec<(f32, u32)>,
    /// Row writes, present only when the caller persists the results.
    pub(super) updates: GroupUpdates,
}

#[derive(Default)]
struct GroupScratch {
    variances: Vec<f64>,
    weights: Vec<f32>,
    estimates: Vec<VisibilityMoments>,
    fit_counts: Vec<usize>,
    summary_seen: Vec<bool>,
    summary_counts: Vec<usize>,
    median_values: Vec<f32>,
    scalar_weights: Vec<f32>,
}

/// Evaluate the groups of one read batch in parallel. `samples` holds the
/// rows of `batch` in group order. Outcomes are returned in group order.
pub(super) fn evaluate_batch(
    batch: &[Group<'_>],
    samples: &SampleBatch<'_>,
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
    let packed_shape = samples.packed_shape();
    batch
        .par_iter()
        .zip(offsets)
        .map(|(group, start)| {
            let channels = &channel_plans[&group.rows[0].spectral_window_id];
            let group_samples = samples.slice(start..start + group.rows.len());
            evaluate_group(
                group,
                group_samples,
                channels,
                output,
                options,
                persist,
                packed_shape,
            )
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
    packed_shape: Option<[usize; 2]>,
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
    let terms = Vec::with_capacity(group.rows.len() * channel_plan.bins.len() * correlations);
    let mut packed = packed_shape.filter(|_| persist).map(|shape| {
        let n = group.rows.len();
        let cell_len = shape[0] * shape[1];
        PackedUpdates {
            shape,
            rows: Vec::with_capacity(n),
            scalar_weights: Vec::with_capacity(if output.has_weight() || output.has_sigma() {
                n * shape[0]
            } else {
                0
            }),
            spectra: Vec::with_capacity(if output.spectral { n * cell_len } else { 0 }),
            flag_rows: Vec::new(),
            flag_data: Vec::new(),
            changed_flag_rows: Vec::new(),
        }
    });
    let mut per_row = if persist && packed.is_none() {
        Vec::with_capacity(group.rows.len())
    } else {
        Vec::new()
    };
    let mut outcome_terms = terms;
    let mut previous_window = 0..0;
    let mut scratch = GroupScratch::default();
    for (index, &row) in group.rows.iter().enumerate() {
        let sample = samples.get(index);
        let window = group.window(index, options.time_bin, options.sliding);
        if window != previous_window {
            estimate_variances_into(
                samples.slice(window.clone()),
                &group.exposures[window.clone()],
                channel_plan,
                options,
                &mut scratch,
            );
            previous_window = window;
        }
        let exposure = group.exposures[index];
        scratch.weights.clear();
        scratch.weights.extend(
            scratch
                .variances
                .iter()
                .map(|&variance| variance_to_weight(exposure, variance)),
        );
        add_summary_with_scratch(
            &mut |weight, count| {
                let count = u32::try_from(count).expect("channel bin count fits u32");
                outcome_terms.push((weight, count));
            },
            sample,
            &scratch.weights,
            channel_plan,
            output.spectral,
            options.combine.correlations,
            &mut scratch.summary_seen,
            &mut scratch.summary_counts,
        );
        if let Some(packed) = packed.as_mut() {
            append_packed_row(
                packed,
                row.row_index,
                group.flag_rows[index],
                sample,
                &scratch.weights,
                channel_plan,
                output,
                options,
                use_duration_scalar.then_some((scratch.variances.as_slice(), exposure)),
                &mut scratch.median_values,
                &mut scratch.scalar_weights,
            );
        } else if persist {
            per_row.push(RowUpdate::new(
                row.row_index,
                group.flag_rows[index],
                sample,
                &scratch.weights,
                channel_plan,
                output,
                options,
                use_duration_scalar.then_some((scratch.variances.as_slice(), exposure)),
            ));
        }
    }
    let updates = if let Some(packed) = packed {
        GroupUpdates::Packed(packed)
    } else if persist {
        GroupUpdates::PerRow(per_row)
    } else {
        GroupUpdates::None
    };
    Ok(GroupOutcome {
        terms: outcome_terms,
        updates,
    })
}

pub(super) fn variance_to_weight(exposure: f64, variance: f64) -> f32 {
    if variance == 0.0 {
        0.0
    } else {
        (exposure / variance) as f32
    }
}

pub(super) fn is_weight_rejected(weight: f32, weight_range: Option<[f64; 2]>) -> bool {
    weight == 0.0
        || weight_range.is_some_and(|[low, high]| !(low..=high).contains(&f64::from(weight)))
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
    let mut seen = Vec::new();
    let mut counts = Vec::new();
    add_summary_with_scratch(
        summary,
        sample,
        weights,
        channels,
        spectral,
        combine,
        &mut seen,
        &mut counts,
    );
}

#[allow(clippy::too_many_arguments)]
fn add_summary_with_scratch(
    summary: &mut impl FnMut(f32, usize),
    sample: SampleRef<'_>,
    weights: &[f32],
    channels: &Channels,
    spectral: bool,
    combine: bool,
    seen: &mut Vec<bool>,
    counts: &mut Vec<usize>,
) {
    let correlations = sample.correlations();
    if correlations == 0 {
        return;
    }
    if !spectral {
        seen.resize(correlations, false);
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
            for (&weight, &found) in weights.iter().zip(seen.iter()) {
                if found {
                    summary(weight, 1);
                }
            }
        }
        return;
    }
    counts.resize(correlations, 0);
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
        for (&weight, &count) in weights.iter().zip(counts.iter()) {
            if count != 0 {
                summary(weight, count);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn append_packed_row(
    packed: &mut PackedUpdates,
    row: usize,
    existing_flag_row: bool,
    sample: SampleRef<'_>,
    weights: &[f32],
    channels: &Channels,
    output: &Output,
    options: &StatWtOptions,
    duration_scalar: Option<(&[f64], f64)>,
    median_values: &mut Vec<f32>,
    scalar_scratch: &mut Vec<f32>,
) {
    let correlations = sample.correlations();
    let cell_len = sample.flags.len();
    let is_rejected = |weight: f32| is_weight_rejected(weight, options.weight_range);
    let flag_changed =
        any_flag_rejected(sample.flags, weights, channels, correlations, is_rejected);
    let flag_start = if flag_changed {
        let start = packed.flag_data.len();
        packed.flag_rows.push(row);
        packed.flag_data.extend_from_slice(sample.flags);
        Some(start)
    } else {
        None
    };
    let spec_start = if output.spectral {
        let start = packed.spectra.len();
        packed.spectra.resize(start + cell_len, 0.0);
        Some(start)
    } else {
        None
    };
    if flag_start.is_some() || spec_start.is_some() {
        for (bin, bounds) in channels.bins.iter().enumerate() {
            for correlation in 0..correlations {
                let weight = weights[bin * correlations + correlation];
                let rejected = is_rejected(weight);
                let value = if rejected { 0.0 } else { weight };
                for channel in bounds.clone() {
                    let index = channel * correlations + correlation;
                    if let Some(start) = flag_start
                        && rejected
                    {
                        packed.flag_data[start + index] = true;
                    }
                    if let Some(start) = spec_start {
                        packed.spectra[start + index] = value;
                    }
                }
            }
        }
    }
    let effective_flags = flag_start.map_or(sample.flags, |start| {
        &packed.flag_data[start..start + cell_len]
    });
    if output.has_weight() || output.has_sigma() {
        if let Some(start) = spec_start {
            spectral_scalar_weights_into(
                &packed.spectra[start..start + cell_len],
                effective_flags,
                weights,
                channels,
                correlations,
                options.combine.correlations,
                median_values,
                scalar_scratch,
            );
            packed.scalar_weights.extend_from_slice(scalar_scratch);
        } else if let Some((variances, exposure)) = duration_scalar {
            packed
                .scalar_weights
                .extend(variances.iter().map(|value| (exposure / value) as f32));
        } else {
            packed.scalar_weights.extend_from_slice(weights);
        }
    }
    packed.rows.push(row);
    let new_flag_row = effective_flags.iter().all(|&flag| flag);
    if new_flag_row != existing_flag_row {
        packed.changed_flag_rows.push((row, new_flag_row));
    }
}

fn any_flag_rejected(
    flags: &[bool],
    weights: &[f32],
    channels: &Channels,
    correlations: usize,
    is_rejected: impl Fn(f32) -> bool,
) -> bool {
    for (bin, bounds) in channels.bins.iter().enumerate() {
        for correlation in 0..correlations {
            if is_rejected(weights[bin * correlations + correlation])
                && bounds
                    .clone()
                    .any(|channel| !flags[channel * correlations + correlation])
            {
                return true;
            }
        }
    }
    false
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
        let is_rejected = |weight: f32| is_weight_rejected(weight, options.weight_range);
        let flag_changed =
            any_flag_rejected(sample.flags, weights, channels, correlations, is_rejected);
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
    let mut median_values = Vec::new();
    let mut out = Vec::new();
    spectral_scalar_weights_into(
        spectrum,
        flags,
        weights,
        channels,
        correlations,
        combine,
        &mut median_values,
        &mut out,
    );
    out
}

#[allow(clippy::too_many_arguments)]
fn spectral_scalar_weights_into(
    spectrum: &[f32],
    flags: &[bool],
    weights: &[f32],
    channels: &Channels,
    correlations: usize,
    combine: bool,
    median_values: &mut Vec<f32>,
    out: &mut Vec<f32>,
) {
    out.clear();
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
                out.resize(correlations, value);
                return;
            }
        } else {
            out.extend((0..correlations).map(|correlation| {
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
            }));
            return;
        }
    }
    spectral_medians_into(spectrum, flags, correlations, combine, median_values, out);
}

fn spectral_medians_into(
    spectrum: &[f32],
    flags: &[bool],
    correlations: usize,
    combine: bool,
    values: &mut Vec<f32>,
    out: &mut Vec<f32>,
) {
    values.reserve(flags.len() / correlations.max(1));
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
        let even = values.len().is_multiple_of(2);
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
        out.resize(correlations, median(0..correlations));
    } else {
        out.extend((0..correlations).map(|correlation| median(correlation..correlation + 1)));
    }
}

/// Estimate one variance per channel bin and correlation over a time window.
pub(super) fn estimate_variances(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    options: &StatWtOptions,
) -> Vec<f64> {
    let mut scratch = GroupScratch::default();
    estimate_variances_into(samples, exposures, channels, options, &mut scratch);
    scratch.variances
}

fn estimate_variances_into(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    options: &StatWtOptions,
    scratch: &mut GroupScratch,
) {
    scratch.variances.clear();
    let correlations = samples.get(0).correlations();
    if correlations == 0 {
        return;
    }
    let combine = options.combine.correlations;
    if options.algorithm.uses_classical_moments() {
        estimate_classical_variances_into(
            samples,
            exposures,
            channels,
            correlations,
            combine,
            options,
            scratch,
        );
    } else {
        scratch.variances =
            estimate_robust_variances(samples, exposures, channels, correlations, combine, options);
    }
}

fn estimate_classical_variances_into(
    samples: GroupSamples<'_>,
    exposures: &[f64],
    channels: &Channels,
    correlations: usize,
    combine: bool,
    options: &StatWtOptions,
    scratch: &mut GroupScratch,
) {
    scratch
        .variances
        .reserve(channels.bins.len() * correlations);
    let slots = if combine { 1 } else { correlations };
    scratch
        .estimates
        .resize(slots, VisibilityMoments::default());
    scratch.fit_counts.resize(slots, 0);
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
            scratch.variances.push(if c0 < options.minimum_samples {
                0.0
            } else {
                e0.variance()
            });
            scratch.variances.push(if c1 < options.minimum_samples {
                0.0
            } else {
                e1.variance()
            });
            continue;
        }
        scratch.estimates.fill(VisibilityMoments::default());
        scratch.fit_counts.fill(0);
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
                            scratch.fit_counts[bin] += 1;
                            scratch.estimates[bin].add(visibility, exposure);
                        }
                    }
                }
            }
        }
        let bin_start = scratch.variances.len();
        scratch.variances.extend((0..slots).map(|slot| {
            if scratch.fit_counts[slot] < options.minimum_samples {
                0.0
            } else {
                scratch.estimates[slot].variance()
            }
        }));
        if combine {
            scratch
                .variances
                .resize(bin_start + correlations, scratch.variances[bin_start]);
        }
    }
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

#[cfg(test)]
mod packed_tests {
    use super::PackedUpdates;

    #[test]
    fn drain_sorted_before_splits_at_row_tile_frontier_and_preserves_flags() {
        let shape = [2, 2];
        let mut packed = PackedUpdates::empty(shape);
        let rows = [5_usize, 2, 7, 1, 4];
        for (idx, &row) in rows.iter().enumerate() {
            let base = (idx + 1) as f32;
            packed.rows.push(row);
            packed.scalar_weights.extend_from_slice(&[base, base + 0.5]);
            packed
                .spectra
                .extend_from_slice(&[base, base + 1.0, base + 2.0, base + 3.0]);
            if row == 2 || row == 5 {
                packed.flag_rows.push(row);
                packed
                    .flag_data
                    .extend_from_slice(&[row == 2, row == 5, false, true]);
            }
        }
        let flushed = packed.drain_sorted_before(Some(1), 4);
        assert_eq!(flushed.rows, vec![1, 2]);
        assert_eq!(flushed.scalar_weights, vec![4.0, 4.5, 2.0, 2.5]);
        assert_eq!(flushed.flag_rows, vec![2]);
        assert_eq!(flushed.flag_data, vec![true, false, false, true]);

        let rest = packed.drain_sorted_before(None, 4);
        assert_eq!(rest.rows, vec![4, 5, 7]);
        assert_eq!(rest.flag_rows, vec![5]);
        assert_eq!(rest.flag_data, vec![false, true, false, true]);
        assert!(packed.is_empty());
    }

    #[test]
    fn weight_range_rejects_nan_while_preserving_unconstrained_nan() {
        assert!(!super::is_weight_rejected(f32::NAN, None));
        assert!(super::is_weight_rejected(f32::NAN, Some([0.1, 10.0])));
        assert!(super::is_weight_rejected(f32::INFINITY, Some([0.1, 10.0])));
        assert!(!super::is_weight_rejected(
            f32::INFINITY,
            Some([0.1, f64::INFINITY])
        ));
        assert!(super::is_weight_rejected(0.0, None));
        assert!(!super::is_weight_rejected(1.0, Some([1.0, 2.0])));
    }
}
