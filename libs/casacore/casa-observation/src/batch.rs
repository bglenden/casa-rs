// SPDX-License-Identifier: LGPL-3.0-or-later
//! The visibility batch: whole times of one partition's time × baseline
//! grid, with their coordinates and the borrowed payload of one data group.

use std::ops::Range;
use std::sync::Arc;

use casa_core::Correlation;
use casa_core::measures::{EpochView, FrequencyView, UvwView};
use ndarray::{ArrayView1, ArrayView3, s};
use num_complex::Complex32;

use crate::ObservationError;
use crate::catalogue::{Catalogue, DataGroupEntry, FieldId, OrderedBaseline, PartitionId, ScanId};
use crate::grouping::GroupFragment;
use crate::request::{CorrelationAxis, WeightRule};

/// One sample's coordinates, assembled on the stack.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SampleCoordinate {
    /// Time offset in seconds from the batch's [`EpochView::origin`].
    pub time_offset_s: f64,
    /// The baseline.
    pub baseline: OrderedBaseline,
    /// The field.
    pub field: FieldId,
}

/// A per-sample quantity in the form the store shares it: one value per
/// sample, one per time shared by its baselines, or one for the whole batch.
/// [`Self::get`] resolves any of them for a sample, so a consumer needs no
/// rule of either format.
#[derive(Clone, Copy, Debug)]
pub enum Shared<'a, T> {
    /// One value per sample (MSv2 rows; MSv4 `[time, baseline]` variables).
    PerSample(ArrayView1<'a, T>),
    /// One value per time, shared by its baselines.
    PerTime(ArrayView1<'a, T>),
    /// One value for every sample (MSv4 `time.integration_time`).
    Constant(T),
}

impl<'a, T: Copy> Shared<'a, T> {
    /// The value of `sample`, in a batch with `samples_per_time` samples
    /// per time ([`VisibilityBatch::samples_per_time`]).
    ///
    /// # Panics
    ///
    /// If `sample` is out of range.
    #[must_use]
    pub fn get(&self, sample: usize, samples_per_time: usize) -> T {
        match self {
            Self::PerSample(values) => values[sample],
            Self::PerTime(values) => values[sample / samples_per_time],
            Self::Constant(value) => *value,
        }
    }

    fn window(&self, samples: Range<usize>, times: Range<usize>) -> Self {
        match self {
            Self::PerSample(values) => Self::PerSample(values.slice_move(s![samples])),
            Self::PerTime(values) => Self::PerTime(values.slice_move(s![times])),
            Self::Constant(value) => Self::Constant(*value),
        }
    }
}

/// The samples' time auxiliaries, each present when the request asked for
/// it. Times are in the batch's time scale and origin.
#[derive(Clone, Copy, Debug, Default)]
pub struct SampleTiming<'a> {
    /// Time centroid of each sample: one entry per sample, same scale and
    /// origin as [`VisibilityBatch::time`].
    pub centroid: Option<EpochView<'a>>,
    /// Integration interval in seconds.
    pub interval_s: Option<Shared<'a, f64>>,
    /// Effective integration time in seconds.
    pub exposure_s: Option<Shared<'a, f64>>,
}

impl SampleTiming<'_> {
    fn window(&self, samples: Range<usize>, times: Range<usize>) -> Self {
        Self {
            centroid: self
                .centroid
                .map(|centroid| centroid.slice(samples.clone())),
            interval_s: self
                .interval_s
                .map(|interval| interval.window(samples.clone(), times.clone())),
            exposure_s: self
                .exposure_s
                .map(|exposure| exposure.window(samples, times)),
        }
    }
}

/// The borrowed payload of one data group.
///
/// A role is `None` only when the request did not ask for it; a role the
/// request needs but the store lacks fails binding. Every array is
/// `[sample, channel, correlation]` over the delivered correlations. The
/// weights of a store that holds one weight per correlation (MSv2 `WEIGHT`)
/// are the same view with a zero stride along the channel axis: no copy,
/// and `as_slice()` is `None` on it. `flags` is the stored flag state with
/// absent acquisitions folded in (MSv2 `FLAG_ROW` and padding; in MSv4 a
/// non-finite stored weight); [`VisibilityBatch::validity`] is the one rule
/// that decides whether a value is used.
#[derive(Clone, Copy, Debug)]
pub struct DataGroupView<'a> {
    /// The group's catalogue entry: name, units, UVW frame.
    pub entry: &'a DataGroupEntry,
    /// Visibilities.
    pub values: Option<ArrayView3<'a, Complex32>>,
    /// Flags, absent acquisitions folded in; true excludes the value.
    pub flags: Option<ArrayView3<'a, bool>>,
    /// Weights.
    pub weights: Option<ArrayView3<'a, f32>>,
    /// What the weights are: the stored weights, or weights made from the
    /// stored sigmas ([`WeightRequest`](crate::WeightRequest)). An updater
    /// writes weights only from stored ones.
    pub weight_rule: WeightRule,
    /// UVW per sample, in the data group's effective frame
    /// ([`UvwFrame`](crate::UvwFrame)).
    pub uvw: Option<UvwView<'a>>,
}

impl DataGroupView<'_> {
    fn window(&self, samples: Range<usize>, channels: Range<usize>) -> Self {
        Self {
            entry: self.entry,
            values: self
                .values
                .map(|values| values.slice_move(s![samples.clone(), channels.clone(), ..])),
            flags: self
                .flags
                .map(|flags| flags.slice_move(s![samples.clone(), channels.clone(), ..])),
            weights: self
                .weights
                .map(|weights| weights.slice_move(s![samples.clone(), channels, ..])),
            weight_rule: self.weight_rule,
            uvw: self.uvw.map(|uvw| uvw.slice(samples)),
        }
    }
}

/// Whether each value of a batch is used: the contract's single validity
/// rule, the same for every store.
///
/// A value `(sample, channel, correlation)` is excluded when its delivered
/// flag is set or, among the roles read, its visibility or weight is not
/// finite. A delivered flag already marks every absent acquisition, in
/// every store: MSv2 `FLAG_ROW` and the cells the MSv2 adapter pads (no row
/// filled them: flagged, values and weights NaN) are flagged, and the MSv4 adapter
/// folds a non-finite stored weight into the flag, because XRADIO pads a
/// cell no row filled with NaN and leaves its `FLAG` false. So the rule
/// gives one answer for one observation whichever store holds it and
/// whichever roles are read, a flags-only read included, and a consumer
/// applies no format-specific rule; the values and weights catch corrupt
/// values besides.
#[derive(Clone, Copy, Debug)]
pub struct Validity<'a> {
    flags: Option<ArrayView3<'a, bool>>,
    values: Option<ArrayView3<'a, Complex32>>,
    weights: Option<ArrayView3<'a, f32>>,
}

impl Validity<'_> {
    /// Whether `(sample, channel, correlation)` is excluded.
    ///
    /// # Panics
    ///
    /// If an index is out of range.
    #[must_use]
    pub fn excluded(&self, sample: usize, channel: usize, correlation: usize) -> bool {
        let at = [sample, channel, correlation];
        self.flags.is_some_and(|flags| flags[at])
            || self.values.is_some_and(|values| !values[at].is_finite())
            || self.weights.is_some_and(|weights| !weights[at].is_finite())
    }

    /// The rule evaluated for every element into `mask`, replacing its
    /// contents: `[sample, channel, correlation]` in standard order, true
    /// where excluded. For a consumer that reads the batch more than once
    /// and would otherwise evaluate the rule each time.
    ///
    /// # Panics
    ///
    /// If `shape`'s element count overflows `usize`, or disagrees with the
    /// shape of any present payload view.
    pub fn mask_into(&self, mask: &mut Vec<bool>, shape: [usize; 3]) {
        let len = shape[0]
            .checked_mul(shape[1])
            .and_then(|n| n.checked_mul(shape[2]))
            .expect("validity mask size overflows");
        mask.clear();
        mask.resize(len, false);
        if let Some(flags) = self.flags {
            assert_eq!(
                flags.shape(),
                shape,
                "flags shape disagrees with mask shape"
            );
            for (slot, flag) in mask.iter_mut().zip(flags.iter()) {
                *slot = *flag;
            }
        }
        if let Some(values) = self.values {
            assert_eq!(
                values.shape(),
                shape,
                "values shape disagrees with mask shape"
            );
            for (slot, value) in mask.iter_mut().zip(values.iter()) {
                *slot |= !value.is_finite();
            }
        }
        if let Some(weights) = self.weights {
            assert_eq!(
                weights.shape(),
                shape,
                "weights shape disagrees with mask shape"
            );
            for (slot, weight) in mask.iter_mut().zip(weights.iter()) {
                *slot |= !weight.is_finite();
            }
        }
    }
}

/// Whole times of one partition's time × baseline grid, their coordinates
/// and one data group's payload, borrowed from the caller's
/// [`BatchBuffers`] and the observation's [`Catalogue`].
///
/// Sample `t × B + b` is time `t` of the batch and baseline `b` of the
/// partition's table ([`Self::baselines`]); the coordinates cost `T + B`
/// entries, not `T × B`. Both stores deliver this shape: MSv4 holds it, the
/// MSv2 adapter places rows on it at opening and pads the cells no row
/// filled (flag true, values and weights NaN). Field and scan are per time.
///
/// Every view is filled and checked before the batch is delivered: reading
/// an element performs no I/O or decoding. The borrow keeps the buffers
/// from being refilled while any view of them is alive.
///
/// [`BatchBuffers`]: crate::BatchBuffers
/// [`Catalogue`]: crate::Catalogue
#[derive(Clone, Copy, Debug)]
pub struct VisibilityBatch<'a> {
    /// The observation's catalogue, which the batch was checked against:
    /// every identity in the batch (partition, field, scan, antenna) names
    /// an entry of it.
    pub catalogue: &'a Arc<Catalogue>,
    /// The partition the samples belong to.
    pub partition: PartitionId,
    /// The batch's times, in the partition's scale and origin.
    pub time: EpochView<'a>,
    /// The partition's baseline table, from the catalogue.
    pub baselines: &'a [OrderedBaseline],
    /// The field at each time.
    pub field: ArrayView1<'a, FieldId>,
    /// The scan at each time, when requested.
    pub scan: Option<ArrayView1<'a, ScanId>>,
    /// The samples' time auxiliaries.
    pub timing: SampleTiming<'a>,
    /// The partition's native channel of this batch's first channel.
    pub first_channel: usize,
    /// The channels' frequencies: a window of the catalogue's.
    pub frequency: FrequencyView<'a>,
    /// The correlation products along the last axis: the delivered ones, in
    /// the partition's order.
    pub correlations: &'a [Correlation],
    /// The traversal's correlation axis these are: what a packed piece
    /// shares rather than copies.
    pub(crate) axis: &'a CorrelationAxis,
    /// The requested data group.
    pub group: DataGroupView<'a>,
    /// The scientific-group fragments in this batch, in sample order. Only
    /// a delivered batch has them; its compute windows have none.
    pub fragments: &'a [GroupFragment],
}

impl<'a> VisibilityBatch<'a> {
    /// Number of times.
    #[must_use]
    pub fn times(&self) -> usize {
        self.time.len()
    }

    /// Samples per time: the partition's baselines.
    #[must_use]
    pub fn samples_per_time(&self) -> usize {
        self.baselines.len()
    }

    /// Number of samples.
    #[must_use]
    pub fn samples(&self) -> usize {
        self.times() * self.samples_per_time()
    }

    /// Number of channels.
    #[must_use]
    pub fn channel_count(&self) -> usize {
        self.frequency.len()
    }

    /// The partition's native channels this batch holds.
    #[must_use]
    pub fn channels(&self) -> Range<usize> {
        self.first_channel..self.first_channel + self.channel_count()
    }

    /// The shape of every payload array: `[samples, channels, correlations]`.
    #[must_use]
    pub fn shape(&self) -> [usize; 3] {
        [
            self.samples(),
            self.channel_count(),
            self.correlations.len(),
        ]
    }

    /// Sample `sample`'s coordinates.
    ///
    /// # Panics
    ///
    /// If `sample` is out of range.
    #[must_use]
    pub fn sample(&self, sample: usize) -> SampleCoordinate {
        let per_time = self.samples_per_time();
        let (time, baseline) = (sample / per_time, sample % per_time);
        SampleCoordinate {
            time_offset_s: self.time.offsets_s()[time],
            baseline: self.baselines[baseline],
            field: self.field[time],
        }
    }

    /// Sample `sample`'s integration interval in seconds, if requested.
    #[must_use]
    pub fn interval_s(&self, sample: usize) -> Option<f64> {
        self.timing
            .interval_s
            .map(|interval| interval.get(sample, self.samples_per_time()))
    }

    /// Sample `sample`'s effective integration time in seconds, if
    /// requested.
    #[must_use]
    pub fn exposure_s(&self, sample: usize) -> Option<f64> {
        self.timing
            .exposure_s
            .map(|exposure| exposure.get(sample, self.samples_per_time()))
    }

    /// Sample `sample`'s scan, if requested.
    #[must_use]
    pub fn scan(&self, sample: usize) -> Option<ScanId> {
        self.scan.map(|scan| scan[sample / self.samples_per_time()])
    }

    /// The batch's validity rule ([`Validity`]).
    #[must_use]
    pub fn validity(&self) -> Validity<'a> {
        Validity {
            flags: self.group.flags,
            values: self.group.values,
            weights: self.group.weights,
        }
    }

    /// A compute window of channels `range` (relative to this batch's
    /// channels) of every sample: views of the same buffers, nothing copied.
    /// The window carries no fragments: group completion stays with the
    /// delivered batch, so splitting a batch among work units cannot
    /// announce a group's end more than once.
    ///
    /// # Errors
    ///
    /// If `range` is outside the batch's channels.
    pub fn channel_window(&self, range: Range<usize>) -> Result<Self, ObservationError> {
        if range.start > range.end || range.end > self.channel_count() {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "channel window {range:?} outside the batch's {} channels",
                    self.channel_count()
                ),
            });
        }
        Ok(Self {
            first_channel: self.first_channel + range.start,
            frequency: self.frequency.slice(range.clone()),
            group: self.group.window(0..self.samples(), range),
            fragments: &[],
            ..*self
        })
    }

    /// A compute window of times `range` (relative to this batch's times),
    /// every channel. Like a channel window it carries no fragments.
    ///
    /// # Errors
    ///
    /// If `range` is outside the batch's times.
    pub fn time_window(&self, range: Range<usize>) -> Result<Self, ObservationError> {
        if range.start > range.end || range.end > self.times() {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "time window {range:?} outside the batch's {} times",
                    self.times()
                ),
            });
        }
        let per_time = self.samples_per_time();
        let samples = range.start * per_time..range.end * per_time;
        Ok(Self {
            time: self.time.slice(range.clone()),
            field: self.field.slice_move(s![range.clone()]),
            scan: self.scan.map(|scan| scan.slice_move(s![range.clone()])),
            timing: self.timing.window(samples.clone(), range),
            group: self.group.window(samples, 0..self.channel_count()),
            fragments: &[],
            ..*self
        })
    }

    /// A compute window of samples `range`, which must be whole times (as a
    /// [`GroupFragment`]'s samples are): [`Self::time_window`] in sample
    /// units.
    ///
    /// # Errors
    ///
    /// If `range` is outside the batch or splits a time.
    pub fn sample_window(&self, range: Range<usize>) -> Result<Self, ObservationError> {
        let per_time = self.samples_per_time();
        if per_time == 0 {
            if range.start == 0 && range.end == 0 {
                return self.time_window(0..0);
            }
            return Err(ObservationError::InvalidRequest {
                reason: format!("sample window {range:?} outside the batch's 0 samples"),
            });
        }
        if !range.start.is_multiple_of(per_time) || !range.end.is_multiple_of(per_time) {
            return Err(ObservationError::InvalidRequest {
                reason: format!("sample window {range:?} splits a time of {per_time} samples"),
            });
        }
        self.time_window(range.start / per_time..range.end / per_time)
    }
}

#[cfg(test)]
mod tests {
    use ndarray::Array3;

    use super::*;
    use crate::BatchBuffers;
    use crate::buffers::tests::fill;
    use crate::catalogue::AntennaId;
    use crate::request::Roles;

    #[test]
    fn shared_and_validity_evaluate_broadcast_and_nonfinite_cells() {
        let mut buffers = BatchBuffers::default();
        fill(&mut buffers, |header, arrays| {
            header.roles = Roles::ALL;
            arrays.values = vec![Complex32::new(1.0, 0.0); 8];
            arrays.values[1] = Complex32::new(f32::NAN, 0.0);
            arrays.flags[0] = true;
            arrays.weights[2] = f32::INFINITY;
            arrays.uvw = vec![0.0; 12];
        })
        .expect("fill");
        let batch = buffers.batch().expect("batch");
        assert_eq!(batch.channels(), 0..2);
        assert_eq!(
            batch.sample(3),
            SampleCoordinate {
                time_offset_s: 10.0,
                baseline: OrderedBaseline {
                    antenna1: AntennaId(1),
                    antenna2: AntennaId(2),
                },
                field: FieldId(0),
            }
        );
        assert_eq!(batch.interval_s(2), Some(10.0));
        assert_eq!(batch.exposure_s(2), Some(10.0));
        assert_eq!(batch.scan(2), Some(ScanId(0)));

        let validity = batch.validity();
        let mut mask = vec![true; 99];
        validity.mask_into(&mut mask, batch.shape());
        // Sample 0 ch 0 flagged, sample 0 ch 1 NaN value, sample 2 ch 0 & 1 Inf broadcast weight.
        assert_eq!(
            mask,
            vec![true, true, false, false, true, true, false, false]
        );
        for s in 0..4 {
            for c in 0..2 {
                assert_eq!(validity.excluded(s, c, 0), mask[s * 2 + c]);
            }
        }
    }

    #[test]
    #[should_panic(expected = "flags shape disagrees with mask shape")]
    fn mask_into_panics_on_shape_mismatch() {
        let flags = Array3::from_elem([2, 2, 1], true);
        let validity = Validity {
            flags: Some(flags.view()),
            values: None,
            weights: None,
        };
        let mut mask = Vec::new();
        validity.mask_into(&mut mask, [4, 2, 1]);
    }

    #[test]
    fn windows_validate_bounds_and_zero_baseline_edges() {
        let mut buffers = BatchBuffers::default();
        fill(&mut buffers, |_, _| {}).expect("fill");
        let batch = buffers.batch().expect("batch");
        let inverted = Range { start: 2, end: 1 };
        assert!(batch.channel_window(inverted.clone()).is_err());
        assert!(batch.channel_window(0..3).is_err());
        assert!(batch.time_window(inverted).is_err());
        assert!(batch.time_window(0..3).is_err());
        assert!(batch.sample_window(1..3).is_err());
        let empty_ch = batch.channel_window(1..1).expect("empty channel window");
        assert_eq!(empty_ch.channels(), 1..1);
        assert!(empty_ch.fragments.is_empty());
        let empty_t = batch.sample_window(0..0).expect("empty sample window");
        assert_eq!(empty_t.samples(), 0);

        let zero_baselines = VisibilityBatch {
            baselines: &[],
            ..batch
        };
        assert!(zero_baselines.sample_window(0..1).is_err());
        assert_eq!(
            zero_baselines.sample_window(0..0).expect("0..0").samples(),
            0
        );
    }
}
