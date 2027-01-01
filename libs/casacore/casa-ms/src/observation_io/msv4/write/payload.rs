// SPDX-License-Identifier: LGPL-3.0-or-later
//! The writer's payload: each batch checked against the declaration before
//! any byte is written, encoded from its views where they are already in
//! the stored layout and in whole chunks (`chunks`).

use std::ops::Range;

use casa_core::measures::{EpochView, MjdHighPrec, UvwView};
use casa_observation::{ObservationError, ScanId, Shared, VisibilityBatch};
use ndarray::{ArrayView1, ArrayView3};
use num_complex::Complex32;
use zarrs::array::{Array, ArraySubset, CodecOptions, Element};
use zarrs::filesystem::FilesystemStore;

use super::chunks::{self, Columns, Held, PerTime, Step};
use super::{Msv4WriteCounters, Msv4Writer, Payload, canonical_time_bits, request_error};
use crate::observation_io::msv4::metadata::{UNIX_EPOCH_MJD, invalid, storage};

/// Reusable working storage for what is not encoded straight from a view:
/// the time centroids re-expressed from the Unix epoch, the exposures per
/// sample, and a weight shared by every channel written for each channel.
#[derive(Default)]
pub struct Msv4WriteScratch {
    weights: Vec<f32>,
    centroid: Vec<f64>,
    exposure: Vec<f64>,
}

/// Where a batch goes: its first time in the dataset and how many times it
/// holds.
struct Placement {
    first_time: usize,
    times: usize,
}

/// A batch the declaration admits: the views a write encodes, each proven
/// present, and where its times go.
struct Checked<'b> {
    /// Each declared group's visibilities, in declaration order.
    values: Vec<ArrayView3<'b, Complex32>>,
    flags: ArrayView3<'b, bool>,
    weights: ArrayView3<'b, f32>,
    uvw: UvwView<'b>,
    centroid: EpochView<'b>,
    exposure: Shared<'b, f64>,
    samples_per_time: usize,
    placement: Placement,
}

/// `view`'s elements as the one slice they occupy in standard layout.
fn contiguous<'a, T>(
    view: ndarray::ArrayView3<'a, T>,
    name: &str,
) -> Result<&'a [T], ObservationError> {
    view.to_slice()
        .ok_or_else(|| request_error(format!("the batch's {name} are not contiguous")))
}

fn mismatch(what: &str) -> ObservationError {
    request_error(format!(
        "the batch's {what} is not the declared dataset's; the writer converts nothing"
    ))
}

fn check_shared_len<T>(
    shared: Shared<'_, T>,
    times: usize,
    samples: usize,
    name: &str,
) -> Result<(), ObservationError> {
    let ok = match shared {
        Shared::PerSample(values) => values.len() == samples,
        Shared::PerTime(values) => values.len() == times,
        Shared::Constant(_) => true,
    };
    if ok {
        Ok(())
    } else {
        Err(request_error(format!(
            "the batch's {name} length does not match its samples"
        )))
    }
}

impl Msv4Writer {
    /// Write `batch` to a dataset of one data group: [`Self::write_groups`]
    /// with that batch alone.
    ///
    /// # Errors
    ///
    /// As [`Self::write_groups`].
    pub fn write_batch(&mut self, batch: &VisibilityBatch<'_>) -> Result<(), ObservationError> {
        self.write_groups(&[*batch])
    }

    /// Write one batch per declared data group, in declaration order, all
    /// of the same times: whole times of the declared grid, every channel
    /// and every product. The first group's batch carries every role; a
    /// further group's needs only its visibilities.
    ///
    /// Before any byte is written each batch is checked against the
    /// declaration: its group, partition, baseline table, channel
    /// frequencies and frame, correlation products, visibility units and
    /// UVW frame must be the declared ones (not merely the same counts);
    /// each time's instant, field, scan and interval must be the grid's,
    /// and every batch's times the first's. The batches' grid is the
    /// dataset's, so their visibilities and flags are encoded straight from
    /// their views; a weight shared by every channel is written for each
    /// channel (counted as packed).
    ///
    /// The chunks the batches cover whole are stored at once. Their times
    /// in a chunk they cover only partly are held (copied) until the
    /// chunk's other times arrive, and the chunk is then stored whole, so
    /// batches in time order encode every chunk once whatever their size;
    /// at most one chunk of times is held ([`Self::buffer_bytes`]). Held
    /// times that the next batches do not continue are stored as they are,
    /// and that chunk is decoded and re-encoded when its other times come
    /// ([`Msv4WriteCounters::partial_chunks`]).
    ///
    /// # Errors
    ///
    /// When a check fails, a time is written twice, or a batch is a channel
    /// window: nothing of the batches is then written or held. A storage
    /// error leaves the dataset incomplete; drop the writer.
    pub fn write_groups(
        &mut self,
        batches: &[VisibilityBatch<'_>],
    ) -> Result<(), ObservationError> {
        let mut scratch = std::mem::take(&mut self.scratch);
        let result = self.write_groups_reusing(batches, &mut scratch);
        self.scratch = scratch;
        result
    }

    /// Write the checked batches with caller-owned packing buffers. A
    /// producer writing several datasets in turn can pass the same
    /// scratch to all of them. Each writer still owns any unfinished chunk.
    ///
    /// # Errors
    /// As [`Self::write_groups`].
    pub fn write_groups_reusing(
        &mut self,
        batches: &[VisibilityBatch<'_>],
        scratch: &mut Msv4WriteScratch,
    ) -> Result<(), ObservationError> {
        if self.failed {
            return Err(invalid("the dataset writer failed on an earlier write"));
        }
        let Checked {
            values,
            flags,
            weights,
            uvw,
            centroid,
            exposure,
            samples_per_time,
            placement,
        } = self.check(batches)?;
        let values = values
            .into_iter()
            .map(|values| contiguous(values, "visibilities"))
            .collect::<Result<Vec<_>, _>>()?;
        let flags = contiguous(flags, "flags")?;
        let in_place_timing = gather_times(
            centroid,
            exposure,
            samples_per_time,
            scratch,
            &mut self.counters,
        );
        if !weights.is_standard_layout() {
            scratch.weights.clear();
            scratch.weights.extend(weights.iter());
            self.counters.packed_elements += scratch.weights.len();
        }
        let (centroid_slice, exposure_slice) =
            in_place_timing.unwrap_or((scratch.centroid.as_slice(), scratch.exposure.as_slice()));
        let metres = uvw.metres();
        let metres = metres.as_standard_layout();
        let columns = Columns {
            values,
            flags,
            weights: weights.to_slice().unwrap_or(scratch.weights.as_slice()),
            uvw: metres.as_slice().expect("standard"),
            centroid: centroid_slice,
            exposure: exposure_slice,
        };
        let per = self.per_time();
        let total = self.written.len();
        let times = placement.first_time..placement.first_time + placement.times;
        let in_batch =
            |dataset: &Range<usize>| dataset.start - times.start..dataset.end - times.start;
        let payload = self.payload.as_ref().expect("created");
        for step in chunks::plan(self.held.times(), times.clone(), self.chunk_times, total) {
            match step {
                Step::Hold(held) => {
                    self.counters.held_elements += held.len() * per.elements();
                    let part = columns.times(&in_batch(&held), per);
                    self.held
                        .hold(held, &part, per, self.chunk_times.min(total));
                }
                Step::Store(run) => {
                    if let Err(error) = store(
                        payload,
                        &run,
                        &columns.times(&in_batch(&run), per),
                        &self.options,
                    ) {
                        self.failed = true;
                        return Err(error);
                    }
                    self.counters.region_writes += 5 + per.groups;
                }
                Step::Release => {
                    if let Err(error) = release(
                        &mut self.held,
                        payload,
                        &self.options,
                        &mut self.counters,
                        self.chunk_times,
                        total,
                    ) {
                        self.failed = true;
                        return Err(error);
                    }
                }
            }
        }
        self.counters.elements += times.len() * per.elements();
        self.written[times].iter_mut().for_each(|done| *done = true);
        Ok(())
    }

    /// The elements one time holds in each payload variable.
    fn per_time(&self) -> PerTime {
        let [_, baselines, channels, correlations] = self.shape;
        PerTime {
            baselines,
            cube: baselines * channels * correlations,
            groups: self.target.groups.len(),
        }
    }

    /// The most the writer holds between batches: one chunk of times
    /// ([`Self::chunk_times`]) of every payload variable, over every
    /// baseline, channel and product. It is reserved when a batch first
    /// covers a chunk only partly; batches that cover whole chunks hold
    /// nothing.
    #[must_use]
    pub fn buffer_bytes(&self) -> usize {
        self.chunk_times
            .min(self.written.len())
            .saturating_mul(self.per_time().bytes())
    }

    /// Everything the write needs of `batch`, checked against the
    /// declaration before any byte is written.
    fn check<'b>(&self, batches: &[VisibilityBatch<'b>]) -> Result<Checked<'b>, ObservationError> {
        if batches.len() != self.target.groups.len() {
            return Err(request_error(format!(
                "the dataset declares {} data groups and {} batches were given",
                self.target.groups.len(),
                batches.len()
            )));
        }
        let batch = &batches[0];
        for (index, each) in batches.iter().enumerate() {
            self.check_context(each, index)?;
        }
        let times = batch.times();
        let samples = times
            .checked_mul(batch.samples_per_time())
            .ok_or_else(|| request_error("the batch's sample count overflows usize"))?;
        let expected_cube = [samples, self.shape[2], self.shape[3]];
        if batch.field.len() != times {
            return Err(request_error(
                "the batch's field coordinate length does not match its times",
            ));
        }
        let unix = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
        let mut values = Vec::with_capacity(batches.len());
        for other in batches {
            if other.times() != times
                || (0..times).any(|t| {
                    canonical_time_bits(other.time.seconds_since(t, unix))
                        != canonical_time_bits(batch.time.seconds_since(t, unix))
                })
            {
                return Err(mismatch("times of a further group's batch"));
            }
            if other.field != batch.field {
                return Err(mismatch("fields of a further group's batch"));
            }
            let vis = other
                .group
                .values
                .ok_or_else(|| request_error("a written batch carries its visibilities"))?;
            if vis.shape() != expected_cube {
                return Err(request_error(
                    "the batch's visibilities shape does not match its coordinates",
                ));
            }
            values.push(vis);
        }
        let timing = &batch.timing;
        let (Some(centroid), Some(exposure), Some(interval), Some(scan)) = (
            timing.centroid,
            timing.exposure_s,
            timing.interval_s,
            batch.scan,
        ) else {
            return Err(request_error(
                "a written batch carries its time centroid, interval, exposure and scan",
            ));
        };
        if centroid.reference() != self.target.grid.time_scale {
            return Err(mismatch("time centroid scale"));
        }
        if centroid.len() != samples || scan.len() != times {
            return Err(request_error(
                "the batch's timing or scan length does not match its coordinates",
            ));
        }
        check_shared_len(exposure, times, samples, "exposure")?;
        check_shared_len(interval, times, samples, "interval")?;
        let group = &batch.group;
        let (Some(flags), Some(weights), Some(uvw)) = (group.flags, group.weights, group.uvw)
        else {
            return Err(request_error("the first group's batch carries every role"));
        };
        if flags.shape() != expected_cube
            || weights.shape() != expected_cube
            || uvw.metres().shape() != [samples, 3]
        {
            return Err(request_error(
                "the batch's payload shapes do not match its coordinates",
            ));
        }
        Ok(Checked {
            values,
            flags,
            weights,
            uvw,
            centroid,
            exposure,
            samples_per_time: batch.samples_per_time(),
            placement: self.place(batch, scan, interval)?,
        })
    }

    /// The context of `batch`, of declared group `group`, against the
    /// declaration's, before any sample.
    fn check_context(
        &self,
        batch: &VisibilityBatch<'_>,
        group: usize,
    ) -> Result<(), ObservationError> {
        let target = &self.target;
        let entry = &target.entry;
        let declared = &target.groups[group];
        if batch.group.entry.name != declared.name {
            return Err(mismatch("data group"));
        }
        if batch.partition != target.partition {
            return Err(mismatch("partition"));
        }
        if batch.baselines != target.grid.baselines.as_slice() {
            return Err(mismatch("baseline table"));
        }
        if batch.first_channel != 0 || batch.channel_count() != entry.frequencies_hz.len() {
            return Err(ObservationError::Unsupported {
                what: "writing a channel window",
            });
        }
        if batch.frequency.reference() != entry.frequency_frame
            || batch
                .frequency
                .hz()
                .iter()
                .zip(&entry.frequencies_hz)
                .any(|(a, b)| a.to_bits() != b.to_bits())
        {
            return Err(mismatch("channel frequencies or spectral frame"));
        }
        if batch.correlations != entry.correlations.as_slice() {
            return Err(mismatch("correlation products"));
        }
        let group = &batch.group;
        if group.entry.units != declared.units {
            return Err(mismatch("visibility units"));
        }
        if group
            .uvw
            .is_some_and(|uvw| uvw.reference() != declared.uvw_frame.effective)
        {
            return Err(mismatch("UVW frame"));
        }
        if batch.time.reference() != target.grid.time_scale {
            return Err(mismatch("time scale"));
        }
        Ok(())
    }

    /// The batch's times in the dataset, with each time's field, scan and
    /// interval checked against the grid: contiguous and not yet written.
    fn place(
        &self,
        batch: &VisibilityBatch<'_>,
        scan: ArrayView1<'_, ScanId>,
        interval: Shared<'_, f64>,
    ) -> Result<Placement, ObservationError> {
        let target = &self.target;
        let grid = &target.grid;
        let unix = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
        let times = batch.times();
        if times == 0 {
            return Err(request_error("an empty batch"));
        }
        // An absent acquisition (padding) has no interval: NaN.
        let bad_interval = |value: f64| !value.is_nan() && value != grid.interval_s;
        if let Shared::Constant(value) = interval
            && bad_interval(value)
        {
            return Err(mismatch("integration interval"));
        }
        let per_time = batch.samples_per_time();
        let index_of = |t: usize| {
            let seconds = batch.time.seconds_since(t, unix);
            target
                .times
                .get(&canonical_time_bits(seconds))
                .copied()
                .ok_or_else(|| invalid(format!("time {seconds} is not in the dataset")))
        };
        let first_time = index_of(0)?;
        for t in 0..times {
            let index = index_of(t)?;
            if batch.field[t] != grid.field_per_time[index] {
                return Err(mismatch("field at a time"));
            }
            if scan[t] != grid.scan_per_time[index] {
                return Err(mismatch("scan at a time"));
            }
            let interval_mismatch = match interval {
                Shared::Constant(_) => false,
                Shared::PerTime(values) => bad_interval(values[t]),
                Shared::PerSample(values) => {
                    (t * per_time..(t + 1) * per_time).any(|sample| bad_interval(values[sample]))
                }
            };
            if interval_mismatch {
                return Err(mismatch("integration interval"));
            }
            if index != first_time + t {
                return Err(invalid("a batch's times are not contiguous in the dataset"));
            }
        }
        if first_time + times > self.written.len()
            || self.written[first_time..first_time + times]
                .iter()
                .any(|done| *done)
        {
            return Err(invalid("a time is written twice or beyond the dataset"));
        }
        Ok(Placement { first_time, times })
    }

    /// Check every time was written and store any times still held; the
    /// dataset is then complete, and its processing set may be published
    /// ([`Msv4ProcessingSetWriter::finish`](super::Msv4ProcessingSetWriter::finish)).
    /// Returns what the writer did.
    ///
    /// # Errors
    ///
    /// When a time was not written, an earlier write failed, or the held
    /// times cannot be stored: the dataset stays incomplete and its
    /// processing set cannot be published.
    pub fn finish(mut self) -> Result<Msv4WriteCounters, ObservationError> {
        if self.failed {
            return Err(invalid("the dataset writer failed on an earlier write"));
        }
        if let Some(time) = self.written.iter().position(|done| !done) {
            return Err(invalid(format!("time {time} was never written")));
        }
        if !self.held.times().is_empty() {
            release(
                &mut self.held,
                self.payload.as_ref().expect("created"),
                &self.options,
                &mut self.counters,
                self.chunk_times,
                self.written.len(),
            )?;
        }
        self.registry.finished(&self.dataset);
        Ok(self.counters)
    }
}

/// The time centroids (in Unix seconds) and exposures per sample, borrowed
/// straight from the batch when already contiguous in Unix seconds, and
/// counted as packed otherwise.
fn gather_times<'b>(
    centroid: EpochView<'b>,
    exposure: Shared<'b, f64>,
    samples_per_time: usize,
    scratch: &mut Msv4WriteScratch,
    counters: &mut Msv4WriteCounters,
) -> Option<(&'b [f64], &'b [f64])> {
    let unix = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
    let in_place = centroid.origin() == unix && matches!(exposure, Shared::PerSample(_));
    if in_place
        && let (Some(c), Shared::PerSample(e)) = (centroid.offsets_s().to_slice(), exposure)
        && let Some(e) = e.to_slice()
    {
        return Some((c, e));
    }
    let samples = centroid.len();
    scratch.centroid.clear();
    scratch.exposure.clear();
    scratch.centroid.reserve(samples);
    scratch.exposure.reserve(samples);
    for sample in 0..samples {
        scratch.centroid.push(centroid.seconds_since(sample, unix));
        scratch
            .exposure
            .push(exposure.get(sample, samples_per_time));
    }
    if !in_place {
        counters.packed_elements += 2 * samples;
    }
    None
}

/// Store `columns`, the elements of dataset times `times`, into every
/// payload variable.
fn store(
    payload: &Payload,
    times: &Range<usize>,
    columns: &Columns<'_>,
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let times = times.start as u64..times.end as u64;
    for (array, values) in payload.values.iter().zip(&columns.values) {
        store_times(array, &times, values, options)?;
    }
    store_times(&payload.flags, &times, columns.flags, options)?;
    store_times(&payload.weights, &times, columns.weights, options)?;
    store_times(&payload.uvw, &times, columns.uvw, options)?;
    store_times(&payload.centroid, &times, columns.centroid, options)?;
    store_times(&payload.exposure, &times, columns.exposure, options)
}

/// Store `data` at `times` of `array`, over the whole of its other axes.
fn store_times<T: Element>(
    array: &Array<FilesystemStore>,
    times: &Range<u64>,
    data: &[T],
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let ranges: Vec<Range<u64>> = std::iter::once(times.clone())
        .chain(array.shape()[1..].iter().map(|&extent| 0..extent))
        .collect();
    array
        .store_array_subset_opt(&ArraySubset::new_with_ranges(&ranges), data, options)
        .map_err(storage)
}

/// Store the held times and hold none, counting their chunk as partly
/// covered unless they are all of it.
fn release(
    held: &mut Held,
    payload: &Payload,
    options: &CodecOptions,
    counters: &mut Msv4WriteCounters,
    chunk: usize,
    total: usize,
) -> Result<(), ObservationError> {
    let times = held.times();
    store(payload, &times, &held.columns(), options)?;
    let variables = 5 + payload.values.len();
    counters.region_writes += variables;
    if times != chunks::chunk_of(times.start, chunk, total) {
        counters.partial_chunks += variables;
    }
    held.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::position::MPosition;
    use casa_core::measures::{EpochRef, MEpoch, MjdHighPrec};
    use casa_core::quanta::Quantity;
    use casa_observation::{
        AntennaEntry, AntennaId, BatchArrays, BatchBuffers, BatchHeader, Catalogue, Correlation,
        CorrelationAxis, DataGroupEntry, FieldEntry, FieldId, ObservationEntry, ObservationId,
        OrderedBaseline, PartitionEntry, PartitionId, PointingSeries, Roles, ScanEntry, ScanId,
        Sharing, TimeBaselineGrid, UvwFrame, VisibilityUnits, WeightRule, WindowEntry, WindowId,
    };

    use super::*;
    use crate::observation_io::msv4::write::{
        Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions, release_date,
    };

    fn synthetic_catalogue() -> (Arc<Catalogue>, TimeBaselineGrid) {
        let antenna = |name: &str| AntennaEntry {
            name: name.to_string(),
            station: "S0".to_string(),
            position: MPosition::new_itrf(1.0, 2.0, 3.0),
            mount: "ALT-AZ".to_string(),
            dish_diameter: Quantity::new(12.0, "m").expect("m"),
            flagged: None,
        };
        let baseline = OrderedBaseline {
            antenna1: AntennaId(0),
            antenna2: AntennaId(1),
        };
        let group = DataGroupEntry {
            name: "base".into(),
            visibilities: "DATA".into(),
            flags: "FLAG".into(),
            weights: "WEIGHT".into(),
            uvw: "UVW".into(),
            units: VisibilityUnits::Jansky,
            uvw_frame: UvwFrame {
                effective: DirectionRef::J2000,
                stored_label: Some(DirectionRef::J2000),
            },
        };
        let catalogue = Arc::new(Catalogue {
            antennas: vec![antenna("A0"), antenna("A1")],
            fields: vec![FieldEntry {
                name: "F0".into(),
                phase_centre: MDirection::from_angles(0.1, 0.2, DirectionRef::J2000),
                reference_epoch: None,
                source_name: None,
                source: None,
                code: None,
                delay_centre: None,
                reference_centre: None,
                flagged: None,
                ephemeris: None,
            }],
            scans: vec![ScanEntry {
                name: "1".into(),
                number: Some(1),
                intents: vec!["TARGET".into()],
            }],
            observations: vec![ObservationEntry {
                telescope: "VLA".into(),
                ..ObservationEntry::default()
            }],
            windows: vec![WindowEntry {
                name: "spw0".into(),
                ..WindowEntry::default()
            }],
            partitions: vec![PartitionEntry {
                spectral_window: "spw0".into(),
                window: WindowId(0),
                frequencies_hz: vec![1.0e9, 1.1e9],
                frequency_frame: FrequencyRef::LSRK,
                channel_widths_hz: vec![1.0e8, 1.0e8],
                correlations: vec![Correlation::XX, Correlation::YY],
                intents: vec!["TARGET".into()],
                observation: ObservationId(0),
                feeds: None,
                fields: vec![FieldId(0)],
                scans: vec![ScanId(0)],
                baselines: vec![baseline],
                time_scale: EpochRef::UTC,
                time_origin: MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0),
                data_groups: vec![group],
                receptors: BTreeMap::new(),
                states: Vec::new(),
                processor: None,
            }],
            ..Catalogue::default()
        });
        let grid = TimeBaselineGrid {
            baselines: vec![baseline],
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0),
            times_s: vec![0.0, 10.0],
            field_per_time: vec![FieldId(0), FieldId(0)],
            scan_per_time: vec![ScanId(0), ScanId(0)],
            interval_s: 10.0,
        };
        (catalogue, grid)
    }

    fn storage_opts(name: &str) -> Msv4StorageOptions {
        Msv4StorageOptions {
            dataset_name: name.into(),
            creator: "test".into(),
            creation_date: "2026-01-01T00:00:00+00:00".into(),
            chunks: [1, 1, 2, 2],
            codec: Msv4Codec::None,
        }
    }

    fn one_time_buffers(catalogue: &Arc<Catalogue>, time_s: f64) -> BatchBuffers {
        let header = BatchHeader {
            partition: PartitionId(0),
            data_group: 0,
            times: 1,
            first_channel: 0,
            channels: 2,
            correlations: CorrelationAxis::All,
            roles: Roles::ALL,
            weights_per_channel: true,
            weight_rule: WeightRule::Stored,
            interval: Sharing::Constant(10.0),
            exposure: Sharing::PerSample,
        };
        let arrays = BatchArrays {
            values: vec![Complex32::new(1.0, 0.0); 4],
            flags: vec![false; 4],
            weights: vec![1.0; 4],
            uvw: vec![1.0, 2.0, 3.0],
            time_offsets_s: vec![time_s],
            field: vec![FieldId(0)],
            scan: vec![ScanId(0)],
            centroid_offsets_s: vec![time_s],
            exposure_s: vec![10.0],
            ..BatchArrays::default()
        };
        BatchBuffers::from_arrays(header, catalogue, arrays).expect("buffers")
    }

    #[test]
    fn writer_rejects_bad_centroid_scale_bad_shapes_bad_pointing_cat_and_accepts_neg_zero() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("ps.zarr");
        let (catalogue, grid) = synthetic_catalogue();
        let set = Msv4ProcessingSetWriter::create(&out).expect("create");
        let mut writer = set
            .dataset(
                &catalogue,
                PartitionId(0),
                &["base"],
                &grid,
                &storage_opts("ds0"),
            )
            .expect("dataset");

        // Mismatched pointing catalogue must fail without panicking.
        let empty_cat = Catalogue::default();
        assert!(matches!(
            writer.write_pointing(&empty_cat, &PointingSeries::empty(DirectionRef::J2000)),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let neg_zero = one_time_buffers(&catalogue, -0.0);
        let mut bad_batch = neg_zero.batch().expect("batch");
        let tai_centroid = EpochView::new(
            EpochRef::TAI,
            bad_batch.timing.centroid.expect("centroid").origin(),
            bad_batch.timing.centroid.expect("centroid").offsets_s(),
        );
        bad_batch.timing.centroid = Some(tai_centroid);
        assert!(matches!(
            writer.write_batch(&bad_batch),
            Err(ObservationError::InvalidRequest { .. })
        ));
        assert_eq!(writer.counters().region_writes, 0);

        // Wrong payload array shape must return InvalidRequest rather than panicking.
        let mut wrong_shape = neg_zero.batch().expect("batch");
        let short_flags = ndarray::Array3::from_elem([1, 1, 1], false);
        wrong_shape.group.flags = Some(short_flags.view());
        assert!(matches!(
            writer.write_batch(&wrong_shape),
            Err(ObservationError::InvalidRequest { .. })
        ));

        // -0.0 at the Unix epoch matches declared +0.0 and borrows in-place.
        writer
            .write_batch(&neg_zero.batch().expect("batch"))
            .expect("negative zero accepted");
        assert_eq!(writer.counters().packed_elements, 0);

        let t1 = one_time_buffers(&catalogue, 10.0);
        writer
            .write_batch(&t1.batch().expect("batch"))
            .expect("t=10 accepted");
        writer.finish().expect("finish");
        set.finish().expect("publish");
    }

    #[test]
    fn poisoned_writer_refuses_further_writes_and_finish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = dir.path().join("poison.zarr");
        let (catalogue, grid) = synthetic_catalogue();
        let set = Msv4ProcessingSetWriter::create(&out).expect("create");
        let mut writer = set
            .dataset(
                &catalogue,
                PartitionId(0),
                &["base"],
                &grid,
                &storage_opts("ds0"),
            )
            .expect("dataset");
        let t0 = one_time_buffers(&catalogue, 0.0);
        writer.failed = true;
        assert!(matches!(
            writer.write_batch(&t0.batch().expect("batch")),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            writer.finish(),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(set.finish().is_err());
    }

    #[test]
    fn declaration_rejects_unsafe_names_empty_axes_zero_chunks_nonfinite_and_duplicates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (catalogue, grid) = synthetic_catalogue();

        for bad_name in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
            let out = dir.path().join(format!("bad-{}.zarr", bad_name.len()));
            let set = Msv4ProcessingSetWriter::create(&out).expect("create");
            assert!(
                set.dataset(
                    &catalogue,
                    PartitionId(0),
                    &["base"],
                    &grid,
                    &storage_opts(bad_name)
                )
                .is_err(),
                "{bad_name:?}"
            );
            assert!(set.finish().is_err());
        }

        // Zero chunk axis refused upfront.
        let out = dir.path().join("zero-chunk.zarr");
        let set = Msv4ProcessingSetWriter::create(&out).expect("create");
        let mut opts = storage_opts("ds0");
        opts.chunks = [1, 0, 2, 2];
        assert!(matches!(
            set.dataset(&catalogue, PartitionId(0), &["base"], &grid, &opts),
            Err(ObservationError::InvalidRequest { .. })
        ));

        // Empty frequencies / mismatched widths / empty correlations / bad observation id.
        for edit in [
            Box::new(|c: &mut Catalogue, _g: &mut TimeBaselineGrid| {
                c.partitions[0].frequencies_hz.clear();
                c.partitions[0].channel_widths_hz.clear();
            }) as Box<dyn FnOnce(&mut Catalogue, &mut TimeBaselineGrid)>,
            Box::new(|c, _| {
                let _ = c.partitions[0].channel_widths_hz.pop();
            }),
            Box::new(|c, _| c.partitions[0].correlations.clear()),
            Box::new(|c, _| c.partitions[0].observation = ObservationId(99)),
            Box::new(|c, _| c.antennas[1].name = "A0".into()),
            Box::new(|_, g| {
                g.times_s = vec![f64::NAN];
                g.field_per_time = vec![FieldId(0)];
                g.scan_per_time = vec![ScanId(0)];
            }),
            Box::new(|_, g| g.interval_s = f64::INFINITY),
        ] {
            let mut cat = (*catalogue).clone();
            let mut g = grid.clone();
            edit(&mut cat, &mut g);
            let set = Msv4ProcessingSetWriter::create(&dir.path().join("case.zarr")).expect("set");
            assert!(matches!(
                set.dataset(&cat, PartitionId(0), &["base"], &g, &storage_opts("ds0")),
                Err(ObservationError::InvalidRequest { .. })
            ));
        }
    }

    #[test]
    fn memory_estimators_and_release_date_handle_extremes() {
        assert_eq!(
            Msv4Writer::payload_per_time_bytes(usize::MAX, 1, 1, 1),
            usize::MAX
        );

        // Oversized chunk reports full physical chunk size rather than clamping to extent.
        assert_eq!(
            Msv4Writer::write_workspace_bytes([1000, 1, 2, 2], [10, 1, 2, 2], Msv4Codec::None, 10),
            1000 * 2 * 2 * size_of::<Complex32>()
        );
        let small =
            Msv4Writer::write_workspace_bytes([10, 1, 2, 2], [10, 1, 2, 2], Msv4Codec::Zstd, 10);
        let oversized = Msv4Writer::write_workspace_bytes(
            [100_000, 1, 2, 2],
            [10, 1, 2, 2],
            Msv4Codec::Zstd,
            10,
        );
        assert!(oversized > small * 10);

        // Large pointing timestamp count accounts for time_pointing Zstd buffer.
        let pt_ws = Msv4Writer::pointing_write_workspace_bytes(100_000, 1);
        assert!(pt_ws >= 100_000 * 3 * size_of::<f64>());

        // Non-integer MjdHighPrec::day preserves fractional day in release_date.
        let half_day = MEpoch::new(MjdHighPrec::new(60_000.5, 0.0), EpochRef::UTC);
        let formatted = release_date(&half_day).expect("half day");
        assert!(formatted.ends_with("T12:00:00.000000000"), "{formatted}");

        // Upper boundary 9999-12-31T23:59:59.999999999 stays in range.
        let end_of_9999 = MEpoch::new(
            MjdHighPrec::new(2_973_483.0, 86_399_999_999_999.0 / 86_400e9),
            EpochRef::UTC,
        );
        assert_eq!(
            release_date(&end_of_9999).expect("end of 9999"),
            "9999-12-31T23:59:59.999999999"
        );
    }
}
