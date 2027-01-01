// SPDX-License-Identifier: LGPL-3.0-or-later
//! Traversals of one MSv2 partition: whole times of its grid per batch,
//! the rows read by cell, the cells no row fills padded.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use casa_observation::{
    AccessRequest, BatchArrays, BatchBuffers, BatchHeader, Catalogue, DataGroupEntry, IoCounters,
    ObservationError, PartitionEstimate, PartitionId, ReadExecutor, ResolvedRequest, Roles,
    Sharing, Step, VisibilityCursor, WeightRule, WeightSource, inverse_sigma_squared,
};
use casa_tables::{
    RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, RowChannelSliceMut,
    SelectedArray1DCellsMut, SelectedArray2DCellsMut, SelectedArray2DShape, Table, TileReadSession,
};
use num_complex::Complex32;

use super::index::{Grid, NO_ROW};
use super::{Msv2Observation, invalid, table_error};
use crate::observation_io::grouping::GroupIndex;

mod mixed_weights;
mod packed_flags;
#[cfg(test)]
mod tests;

use packed_flags::finalize_packed_flags;

/// Minimum present rows per parallel slab when splitting a 2-D tiled column
/// across `decode_lanes` (rounded up to tile rows when available).
const MIN_SLAB_ROWS: usize = 256;
/// Minimum total byte payload for a 2-D column before splitting across slabs.
const MIN_SLAB_BYTES: usize = 512 << 10;

/// Reusable working storage: the present rows of a batch, their scalar
/// columns and, for a correlation subset, their cells before the delivered
/// products are gathered.
#[derive(Default)]
struct Scratch {
    /// MAIN rows of the batch's present cells, in cell order.
    rows: Vec<usize>,
    /// The sample of each present row.
    present: Vec<usize>,
    row_flags: Vec<bool>,
    centroid: Vec<f64>,
    interval: Vec<f64>,
    exposure: Vec<f64>,
    values: Vec<Complex32>,
    real_values: Vec<f32>,
    flags: Vec<bool>,
    packed_flags: Vec<u8>,
    weights: Vec<f32>,
    mixed_rows: Vec<usize>,
    mixed_scalar: Vec<f32>,
}

/// A bound traversal of one MSv2 partition: whole times of its grid in
/// time order, as many per batch as the byte budget admits.
pub struct Msv2Cursor<'o> {
    observation: &'o Msv2Observation,
    partition: PartitionId,
    roles: Roles,
    channels: Range<usize>,
    resolved: ResolvedRequest,
    /// The next grid time to deliver, within `resolved.times`.
    next_time: usize,
    groups: Option<GroupIndex>,
    estimate: PartitionEstimate,
    counters: IoCounters,
    scratch: Scratch,
    /// Persistent tiled read sessions, bounded to the concurrency seen
    /// (`1` when sequential; up to `lanes` when `fill_with` runs in parallel).
    sessions: Vec<TileReadSession>,
    /// Whether `FLAG` may use the 1-bit packed channel-range reader; cleared
    /// once if the table layout declines packed reads.
    packed_flags_ok: bool,
}

impl<'o> Msv2Cursor<'o> {
    pub(super) fn bind(
        observation: &'o Msv2Observation,
        request: &AccessRequest,
        estimate: PartitionEstimate,
        resolved: ResolvedRequest,
    ) -> Result<Self, ObservationError> {
        let (partition, _) = observation.partition(estimate.partition)?;
        let grid = &partition.grid;
        let groups = GroupIndex::new(
            estimate.partition,
            request,
            observation.options.group_closure,
            &grid.times_s,
            &grid.field_per_time,
            Some(&grid.scan_per_time),
            &resolved.times,
        )?;
        Ok(Self {
            observation,
            partition: estimate.partition,
            roles: request.roles,
            channels: request.channels.clone(),
            next_time: resolved.times.first().unwrap_or(0),
            resolved,
            groups,
            estimate,
            counters: IoCounters::default(),
            scratch: Scratch::default(),
            sessions: Vec::new(),
            packed_flags_ok: true,
        })
    }

    fn grid(&self) -> &'o Grid {
        &self.observation.partitions[self.partition.0 as usize].grid
    }

    /// Whether the delivered weights hold one value per channel: their
    /// source's, when the weights are read.
    fn weights_per_channel(&self) -> bool {
        self.estimate
            .weights
            .as_ref()
            .is_some_and(|source| source.per_channel)
    }

    fn header(&self, times: usize) -> BatchHeader {
        BatchHeader {
            partition: self.partition,
            data_group: self.resolved.data_group,
            times,
            first_channel: self.channels.start,
            channels: self.channels.len(),
            correlations: self.resolved.correlations.clone(),
            roles: self.roles,
            weights_per_channel: self.weights_per_channel(),
            weight_rule: self
                .estimate
                .weights
                .as_ref()
                .map_or(WeightRule::Stored, |source| source.rule),
            interval: Sharing::PerSample,
            exposure: Sharing::PerSample,
        }
    }

    fn fill_batch(
        &mut self,
        buffers: &mut BatchBuffers,
        times: Range<usize>,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let observation = self.observation;
        let main = observation.ms.main_table();
        let entry = observation.catalogue.partition(self.partition);
        let grid = self.grid();
        let header = self.header(times.len());
        let roles = self.roles;
        let channels = self.channels.clone();
        let capacity = buffers.capacity_bytes();
        let tile_rows = self
            .estimate
            .natural_blocks
            .times
            .saturating_mul(self.estimate.baselines)
            .max(1);
        let Self {
            scratch,
            counters,
            groups,
            resolved,
            estimate,
            sessions,
            packed_flags_ok,
            ..
        } = self;
        let cells = grid.cells(times.clone());
        let selection = observation.partitions[self.partition.0 as usize]
            .selected_weights
            .as_deref()
            .filter(|_| {
                estimate
                    .weights
                    .as_ref()
                    .is_some_and(|w| w.rule == WeightRule::Stored)
            });
        scratch.rows.clear();
        scratch.present.clear();
        for (sample, &row) in cells.iter().enumerate() {
            if row != NO_ROW && selection.is_none_or(|s| s.present(times.start, sample)) {
                scratch.rows.push(row as usize);
                scratch.present.push(sample);
            }
        }
        let samples = cells.len();
        let mut fill = buffers.begin(header, &observation.catalogue)?;
        let arrays = fill.arrays();
        arrays
            .time_offsets_s
            .extend_from_slice(&grid.times_s[times.clone()]);
        arrays
            .field
            .extend_from_slice(&grid.field_per_time[times.clone()]);
        if roles.scan {
            arrays
                .scan
                .extend_from_slice(&grid.scan_per_time[times.clone()]);
        }
        let payload = Payload {
            main,
            group: &entry.data_groups[resolved.data_group],
            channels: &channels,
            roles,
            weights: estimate.weights.as_ref(),
            mixed: selection.filter(|s| s.mixed).map(|s| (s, times.start)),
            stored: entry.correlations.len(),
            resolved,
            samples,
            tile_rows,
        };
        let lanes = executor.map_or(1, ReadExecutor::concurrency).max(1);
        let used_parallel = lanes > 1 && payload.can_parallelize(scratch.rows.len());
        if scratch.rows.is_empty() {
            // A completely excluded time range is padding. Do not ask
            // typed readers to infer array shapes from an empty row set.
            let keep = resolved.correlations.indices();
            let stored = payload.stored;
            payload.finalize_roles(
                RoleBuffers {
                    present: &[],
                    row_flags: &[],
                    values: &[],
                    flags: &[],
                    packed_flags: None,
                    weights: &[],
                },
                arrays,
                counters,
                (keep, keep.map_or(stored, <[usize]>::len), stored, true),
            )?;
            scratch.centroid.clear();
            scratch.interval.clear();
            scratch.exposure.clear();
        } else if used_parallel {
            payload.fill_parallel(
                scratch,
                arrays,
                counters,
                sessions,
                packed_flags_ok,
                executor.expect("checked lanes > 1"),
            )?;
        } else {
            if has_scalar_role(roles) {
                read_scalars(main, roles, scratch)?;
                counters.read_calls += 1;
            }
            if sessions.is_empty() {
                sessions.push(TileReadSession::new());
            }
            payload.fill_sequential(
                scratch,
                arrays,
                counters,
                &mut sessions[0],
                packed_flags_ok,
            )?;
        }
        let unpadded = scratch.present.len() == samples;
        for (wanted, source, target) in [
            (
                roles.time_centroid,
                &scratch.centroid,
                &mut arrays.centroid_offsets_s,
            ),
            (roles.interval, &scratch.interval, &mut arrays.interval_s),
            (roles.exposure, &scratch.exposure, &mut arrays.exposure_s),
        ] {
            if wanted {
                if unpadded {
                    target.clear();
                    target.extend_from_slice(source);
                } else {
                    place(source, &scratch.present, samples, 1, f64::NAN, target);
                }
                counters.copied_elements += source.len();
            }
        }
        if let Some(groups) = groups.as_mut() {
            groups.fragments(times, grid.baselines.len(), &mut arrays.fragments);
        }
        let delivered_bytes = arrays
            .values
            .len()
            .saturating_mul(size_of::<Complex32>())
            .saturating_add(arrays.flags.len())
            .saturating_add(arrays.weights.len().saturating_mul(size_of::<f32>()))
            .saturating_add(
                arrays
                    .uvw
                    .len()
                    .saturating_add(arrays.centroid_offsets_s.len())
                    .saturating_add(arrays.interval_s.len())
                    .saturating_add(arrays.exposure_s.len())
                    .saturating_mul(size_of::<f64>()),
            );
        fill.finish()?;
        counters.delivered_bytes = counters.delivered_bytes.saturating_add(delivered_bytes);
        if buffers.capacity_bytes() > capacity {
            counters.buffer_growths += 1;
        }
        Ok(())
    }
}

/// MAIN's scalar columns for the present rows, in one call: `FLAG_ROW`
/// (folded into the flags afterwards) and the requested time auxiliaries.
fn read_scalars(main: &Table, roles: Roles, scratch: &mut Scratch) -> Result<(), ObservationError> {
    let mut scalar_scratch = ScalarScratch {
        row_flags: &mut scratch.row_flags,
        centroid: &mut scratch.centroid,
        interval: &mut scratch.interval,
        exposure: &mut scratch.exposure,
    };
    read_scalars_into(main, roles, &scratch.rows, &mut scalar_scratch)
}

struct ScalarScratch<'a> {
    row_flags: &'a mut Vec<bool>,
    centroid: &'a mut Vec<f64>,
    interval: &'a mut Vec<f64>,
    exposure: &'a mut Vec<f64>,
}

fn read_scalars_into(
    main: &Table,
    roles: Roles,
    rows: &[usize],
    scalar: &mut ScalarScratch<'_>,
) -> Result<(), ObservationError> {
    let mut destinations = Vec::with_capacity(4);
    for (wanted, column, values) in [
        (roles.time_centroid, "TIME_CENTROID", &mut *scalar.centroid),
        (roles.interval, "INTERVAL", &mut *scalar.interval),
        (roles.exposure, "EXPOSURE", &mut *scalar.exposure),
    ] {
        values.clear();
        if wanted {
            destinations.push(RequiredScalarColumnDestination::new(
                column,
                RequiredScalarColumnValuesMut::Float64(values),
            ));
        }
    }
    scalar.row_flags.clear();
    if roles.flags {
        destinations.push(RequiredScalarColumnDestination::new(
            "FLAG_ROW",
            RequiredScalarColumnValuesMut::Bool(scalar.row_flags),
        ));
    }
    if destinations.is_empty() {
        return Ok(());
    }
    main.required_scalar_columns_for_rows_into(rows, &mut destinations)
        .map_err(table_error)?;
    let expected = rows.len();
    for (wanted, column, len) in [
        (roles.time_centroid, "TIME_CENTROID", scalar.centroid.len()),
        (roles.interval, "INTERVAL", scalar.interval.len()),
        (roles.exposure, "EXPOSURE", scalar.exposure.len()),
        (roles.flags, "FLAG_ROW", scalar.row_flags.len()),
    ] {
        if wanted && len != expected {
            return Err(invalid(format!(
                "{column} returned {len} rows, expected {expected}"
            )));
        }
    }
    Ok(())
}

fn has_scalar_role(roles: Roles) -> bool {
    roles.flags || roles.time_centroid || roles.interval || roles.exposure
}

fn check_2d_shape(
    column: &str,
    shape: SelectedArray2DShape,
    expected_rows: usize,
    expected_stored: usize,
    expected_channels: usize,
) -> Result<(), ObservationError> {
    if shape.row_count != expected_rows
        || shape.axis0_count != expected_stored
        || shape.channel_count != expected_channels
    {
        return Err(invalid(format!(
            "{column} cell shape [{}, {}] × {} disagrees with expected [{expected_stored}, \
             {expected_channels}] × {expected_rows}",
            shape.axis0_count, shape.channel_count, shape.row_count
        )));
    }
    Ok(())
}

fn read_1d_vec(
    main: &Table,
    column: &str,
    rows: &[usize],
    expected_axis0: usize,
    destination: SelectedArray1DCellsMut<'_>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    let shape = main
        .column_accessor(column)
        .map_err(table_error)?
        .fill_array_cells_1d_typed_uncached_with_session(rows, destination, session)
        .map_err(table_error)?;
    if shape.row_count != rows.len() || shape.axis0_count != expected_axis0 {
        return Err(invalid(format!(
            "{column} cell shape [{}] × {} disagrees with expected [{expected_axis0}] × {}",
            shape.axis0_count,
            shape.row_count,
            rows.len()
        )));
    }
    Ok(())
}

/// Computes row ranges for splitting `row_count` present rows into at most
/// `max_slabs` contiguous slabs aligned to `tile_rows` where possible.
pub(super) fn slab_ranges(
    row_count: usize,
    tile_rows: usize,
    elem_bytes: usize,
    max_slabs: usize,
) -> Vec<Range<usize>> {
    let total_bytes = row_count.saturating_mul(elem_bytes);
    let unit = tile_rows.max(MIN_SLAB_ROWS);
    if max_slabs <= 1 || total_bytes < MIN_SLAB_BYTES || row_count / 2 < unit {
        return std::iter::once(0..row_count).collect();
    }
    let slabs = max_slabs.min(row_count / unit).max(1);
    if slabs <= 1 {
        return std::iter::once(0..row_count).collect();
    }
    let mut ranges = Vec::with_capacity(slabs);
    let step = if tile_rows > 1 && row_count >= slabs.saturating_mul(tile_rows) {
        let total_tiles = row_count.div_ceil(tile_rows);
        total_tiles.div_ceil(slabs).saturating_mul(tile_rows).max(1)
    } else {
        row_count.div_ceil(slabs).max(1)
    };
    let mut start = 0usize;
    while start < row_count {
        let end = start.saturating_add(step).min(row_count);
        ranges.push(start..end);
        start = end;
    }
    ranges
}

#[allow(clippy::too_many_arguments)]
fn enqueue_2d_slabs<'a, T: Copy>(
    rows: &'a [usize],
    target: &'a mut Vec<T>,
    row_elems: usize,
    tile_rows: usize,
    lanes: usize,
    fill: T,
    jobs: &mut Vec<ReadJob<'a>>,
    mut make_job: impl FnMut(&'a [usize], &'a mut [T]) -> ReadJob<'a>,
) -> Result<(), ObservationError> {
    let total = rows
        .len()
        .checked_mul(row_elems)
        .ok_or_else(|| invalid("2-D slab buffer size overflow"))?;
    let ranges = slab_ranges(
        rows.len(),
        tile_rows,
        row_elems.saturating_mul(size_of::<T>()),
        lanes,
    );
    target.resize(total, fill);
    let mut rest = target.as_mut_slice();
    for range in ranges {
        let slice_len = range
            .len()
            .checked_mul(row_elems)
            .ok_or_else(|| invalid("2-D slab slice length overflow"))?;
        let (head, tail) = rest.split_at_mut(slice_len);
        rest = tail;
        jobs.push(make_job(&rows[range], head));
    }
    Ok(())
}

struct RoleBuffers<'a> {
    present: &'a [usize],
    row_flags: &'a [bool],
    values: &'a [Complex32],
    flags: &'a [bool],
    packed_flags: Option<(&'a [u8], usize)>,
    weights: &'a [f32],
}

enum ReadJob<'a> {
    Slab2D {
        column: &'a str,
        rows: &'a [usize],
        dst: RowChannelSliceMut<'a>,
    },
    FloatValues {
        rows: &'a [usize],
        real_values: &'a mut Vec<f32>,
        dst: &'a mut Vec<Complex32>,
    },
    FlagsPackedSlab {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut [u8],
        fallback: &'a AtomicBool,
    },
    Vec1D {
        column: &'a str,
        rows: &'a [usize],
        axis0: usize,
        dst: SelectedArray1DCellsMut<'a>,
    },
    Scalars {
        roles: Roles,
        rows: &'a [usize],
        scalar: ScalarScratch<'a>,
    },
}

/// The payload roles of one batch and how to read them.
struct Payload<'a> {
    main: &'a Table,
    group: &'a DataGroupEntry,
    channels: &'a Range<usize>,
    roles: Roles,
    /// What the weights role reads, when it is read.
    weights: Option<&'a WeightSource>,
    /// A mixed partition and the grid time at which this batch begins.
    mixed: Option<(&'a super::Msv2WeightSelection, usize)>,
    /// Correlation products the store holds.
    stored: usize,
    resolved: &'a ResolvedRequest,
    samples: usize,
    /// Approximate physical tile length in rows (for slab alignment).
    tile_rows: usize,
}

impl Payload<'_> {
    fn can_parallelize(&self, present_rows: usize) -> bool {
        if present_rows == 0 {
            return false;
        }
        let active_roles = usize::from(self.roles.values)
            + usize::from(self.roles.flags)
            + usize::from(self.roles.weights && self.weights.is_some())
            + usize::from(self.roles.uvw)
            + usize::from(has_scalar_role(self.roles));
        let unit = self.tile_rows.max(MIN_SLAB_ROWS);
        active_roles >= 2
            || (self.roles.values
                && self.group.visibilities != "FLOAT_DATA"
                && present_rows / 2 >= unit)
            || (self.roles.weights
                && self.weights.is_some_and(|w| w.per_channel)
                && (self.mixed.is_some() || present_rows / 2 >= unit))
    }

    fn packed_flags_row_bytes(&self) -> Option<usize> {
        let start_bits = self.stored.checked_mul(self.channels.start)?;
        let row_bits = self.stored.checked_mul(self.channels.len())?;
        if row_bits > 0 && start_bits.is_multiple_of(8) && row_bits.is_multiple_of(8) {
            Some(row_bits / 8)
        } else {
            None
        }
    }

    fn read_2d_vec(
        &self,
        column: &str,
        rows: &[usize],
        destination: SelectedArray2DCellsMut<'_>,
        real_values: &mut Vec<f32>,
        session: &mut TileReadSession,
    ) -> Result<(), ObservationError> {
        let channels = self.channels.len();
        if column == "FLOAT_DATA" {
            let SelectedArray2DCellsMut::RowChannelComplex32(complex) = destination else {
                return Err(invalid("FLOAT_DATA must be read as visibility values"));
            };
            return read_float_data(
                self.main,
                rows,
                (self.channels.start, channels, self.stored),
                real_values,
                complex,
                session,
            );
        }
        let shape = self
            .main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                rows,
                self.channels.start,
                channels,
                destination,
                session,
            )
            .map_err(table_error)?
            .ok_or_else(|| invalid(format!("undefined {column} cells")))?;
        check_2d_shape(column, shape, rows.len(), self.stored, channels)
    }

    /// Read the payload roles sequentially, reusing `session`.
    fn fill_sequential(
        &self,
        scratch: &mut Scratch,
        arrays: &mut BatchArrays,
        counters: &mut IoCounters,
        session: &mut TileReadSession,
        packed_flags_ok: &mut bool,
    ) -> Result<(), ObservationError> {
        let Scratch {
            rows,
            present,
            row_flags,
            values,
            real_values,
            flags,
            packed_flags,
            weights,
            mixed_rows,
            mixed_scalar,
            ..
        } = scratch;
        let (main, roles, samples) = (self.main, self.roles, self.samples);
        let (channels, stored) = (self.channels.len(), self.stored);
        let keep = self.resolved.correlations.indices();
        let delivered = keep.map_or(stored, <[usize]>::len);
        let padded = rows.len() < samples;
        if roles.values {
            counters.read_calls += 1;
            let dst = if keep.is_some() {
                values.clear();
                &mut *values
            } else {
                &mut arrays.values
            };
            self.read_2d_vec(
                &self.group.visibilities,
                rows,
                SelectedArray2DCellsMut::RowChannelComplex32(dst),
                real_values,
                session,
            )?;
        }
        let mut used_packed_flags: Option<usize> = None;
        if roles.flags {
            counters.read_calls += 1;
            if *packed_flags_ok && let Some(row_bytes) = self.packed_flags_row_bytes() {
                let total_bytes = rows
                    .len()
                    .checked_mul(row_bytes)
                    .ok_or_else(|| invalid("packed FLAG buffer size overflow"))?;
                packed_flags.resize(total_bytes, 0);
                let filled = main
                    .column_accessor(&self.group.flags)
                    .map_err(table_error)?
                    .fill_packed_bool_bits_channel_range_uncached_with_session(
                        rows,
                        self.channels.start,
                        channels,
                        packed_flags,
                        session,
                    )
                    .map_err(table_error)?;
                if let Some(shape) = filled {
                    check_2d_shape(&self.group.flags, shape, rows.len(), stored, channels)?;
                    used_packed_flags = Some(row_bytes);
                } else {
                    *packed_flags_ok = false;
                    *packed_flags = Vec::new();
                }
            }
            if used_packed_flags.is_none() {
                let dst = if keep.is_some() {
                    flags.clear();
                    &mut *flags
                } else {
                    &mut arrays.flags
                };
                self.read_2d_vec(
                    &self.group.flags,
                    rows,
                    SelectedArray2DCellsMut::RowChannelBool(dst),
                    real_values,
                    session,
                )?;
            }
        }
        if let Some(source) = self.weights.filter(|_| roles.weights) {
            counters.read_calls += 1;
            let target = if keep.is_some() {
                weights.clear();
                &mut *weights
            } else {
                &mut arrays.weights
            };
            if let Some(layout) = self.mixed {
                let mut split = mixed_weights::Split::new(
                    layout,
                    rows,
                    present,
                    stored,
                    channels,
                    mixed_rows,
                    mixed_scalar,
                )?;
                let mut jobs = Vec::with_capacity(2);
                split.enqueue_jobs(target, self.tile_rows, 1, counters, &mut jobs)?;
                for job in jobs {
                    run_job(main, (self.channels.start, channels, stored), job, session)?;
                }
                split.expand(target, counters)?;
            } else if source.per_channel {
                self.read_2d_vec(
                    &source.variable,
                    rows,
                    SelectedArray2DCellsMut::RowChannelFloat32(target),
                    real_values,
                    session,
                )?;
            } else {
                read_1d_vec(
                    main,
                    &source.variable,
                    rows,
                    stored,
                    SelectedArray1DCellsMut::Float32(target),
                    session,
                )?;
            }
        }
        if roles.uvw {
            counters.read_calls += 1;
            read_1d_vec(
                main,
                &self.group.uvw,
                rows,
                3,
                SelectedArray1DCellsMut::Float64(&mut arrays.uvw),
                session,
            )?;
        }
        self.finalize_roles(
            RoleBuffers {
                present,
                row_flags,
                values,
                flags,
                packed_flags: used_packed_flags.map(|rb| (packed_flags.as_slice(), rb)),
                weights,
            },
            arrays,
            counters,
            (keep, delivered, stored, padded),
        )
    }

    /// Read independent columns and/or tile-aligned disjoint row slabs
    /// concurrently via `executor`, keeping at most `lanes` persistent
    /// [`TileReadSession`]s alive.
    fn fill_parallel(
        &self,
        scratch: &mut Scratch,
        arrays: &mut BatchArrays,
        counters: &mut IoCounters,
        sessions: &mut Vec<TileReadSession>,
        packed_flags_ok: &mut bool,
        executor: &dyn ReadExecutor,
    ) -> Result<(), ObservationError> {
        let lanes = executor.concurrency().max(1);
        while sessions.len() < lanes {
            sessions.push(TileReadSession::new());
        }
        let (channels, stored) = (self.channels.len(), self.stored);
        let row_elems = channels
            .checked_mul(stored)
            .ok_or_else(|| invalid("row element count overflow"))?;
        let keep = self.resolved.correlations.indices();
        let delivered = keep.map_or(stored, <[usize]>::len);
        let padded = scratch.rows.len() < self.samples;
        let roles = self.roles;
        let packed_row_bytes = (*packed_flags_ok)
            .then(|| self.packed_flags_row_bytes())
            .flatten();
        let packed_fallback = AtomicBool::new(false);

        let Scratch {
            rows,
            present,
            row_flags,
            centroid,
            interval,
            exposure,
            values,
            real_values,
            flags,
            packed_flags,
            weights,
            mixed_rows,
            mixed_scalar,
        } = scratch;
        let values_target = if keep.is_some() {
            values.clear();
            &mut *values
        } else {
            &mut arrays.values
        };
        let weights_target = if keep.is_some() {
            weights.clear();
            &mut *weights
        } else {
            &mut arrays.weights
        };
        let rows: &[usize] = rows;
        let mut jobs: Vec<ReadJob<'_>> = Vec::with_capacity(lanes * 3 + 3);

        // Enqueue heaviest 2-D columns first (longest-job-first scheduling).
        if roles.values {
            counters.read_calls += 1;
            if self.group.visibilities == "FLOAT_DATA" {
                jobs.push(ReadJob::FloatValues {
                    rows,
                    real_values,
                    dst: values_target,
                });
            } else {
                enqueue_2d_slabs(
                    rows,
                    values_target,
                    row_elems,
                    self.tile_rows,
                    lanes,
                    Complex32::new(0.0, 0.0),
                    &mut jobs,
                    |slab_rows, dst| ReadJob::Slab2D {
                        column: &self.group.visibilities,
                        rows: slab_rows,
                        dst: RowChannelSliceMut::Complex32(dst),
                    },
                )?;
            }
        }
        let mut mixed = self
            .mixed
            .map(|layout| {
                mixed_weights::Split::new(
                    layout,
                    rows,
                    present,
                    stored,
                    channels,
                    mixed_rows,
                    mixed_scalar,
                )
            })
            .transpose()?;
        if let Some(source) = self.weights.filter(|_| roles.weights) {
            counters.read_calls += 1;
            if let Some(split) = &mut mixed {
                split.enqueue_jobs(weights_target, self.tile_rows, lanes, counters, &mut jobs)?;
            } else if source.per_channel {
                enqueue_2d_slabs(
                    rows,
                    weights_target,
                    row_elems,
                    self.tile_rows,
                    lanes,
                    0.0,
                    &mut jobs,
                    |slab_rows, dst| ReadJob::Slab2D {
                        column: &source.variable,
                        rows: slab_rows,
                        dst: RowChannelSliceMut::Float32(dst),
                    },
                )?;
            } else {
                jobs.push(ReadJob::Vec1D {
                    column: &source.variable,
                    rows,
                    axis0: stored,
                    dst: SelectedArray1DCellsMut::Float32(weights_target),
                });
            }
        }
        if roles.flags {
            counters.read_calls += 1;
            self.enqueue_flag_jobs(
                rows,
                lanes,
                row_elems,
                packed_row_bytes,
                &packed_fallback,
                keep.is_some(),
                packed_flags,
                flags,
                &mut arrays.flags,
                &mut jobs,
            )?;
        }
        if roles.uvw {
            counters.read_calls += 1;
            jobs.push(ReadJob::Vec1D {
                column: &self.group.uvw,
                rows,
                axis0: 3,
                dst: SelectedArray1DCellsMut::Float64(&mut arrays.uvw),
            });
        }
        if has_scalar_role(roles) {
            counters.read_calls += 1;
            jobs.push(ReadJob::Scalars {
                roles,
                rows,
                scalar: ScalarScratch {
                    row_flags,
                    centroid,
                    interval,
                    exposure,
                },
            });
        }

        let axes = (self.channels.start, channels, stored);
        run_jobs_parallel(self.main, axes, jobs, sessions, lanes, executor)?;
        if let Some(split) = mixed {
            split.expand(weights_target, counters)?;
        }

        let mut used_packed_flags = roles.flags.then_some(packed_row_bytes).flatten();
        if used_packed_flags.is_some() && packed_fallback.load(Ordering::Acquire) {
            *packed_flags_ok = false;
            used_packed_flags = None;
            *packed_flags = Vec::new();
            let flags_target = if keep.is_some() {
                flags.clear();
                &mut *flags
            } else {
                &mut arrays.flags
            };
            self.read_2d_vec(
                &self.group.flags,
                rows,
                SelectedArray2DCellsMut::RowChannelBool(flags_target),
                real_values,
                &mut sessions[0],
            )?;
        }

        self.finalize_roles(
            RoleBuffers {
                present,
                row_flags,
                values,
                flags,
                packed_flags: used_packed_flags.map(|rb| (packed_flags.as_slice(), rb)),
                weights,
            },
            arrays,
            counters,
            (keep, delivered, stored, padded),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_flag_jobs<'a>(
        &'a self,
        rows: &'a [usize],
        lanes: usize,
        row_elems: usize,
        packed_row_bytes: Option<usize>,
        packed_fallback: &'a AtomicBool,
        has_keep: bool,
        packed_flags: &'a mut Vec<u8>,
        scratch_flags: &'a mut Vec<bool>,
        array_flags: &'a mut Vec<bool>,
        jobs: &mut Vec<ReadJob<'a>>,
    ) -> Result<(), ObservationError> {
        if let Some(row_bytes) = packed_row_bytes {
            return enqueue_2d_slabs(
                rows,
                packed_flags,
                row_bytes,
                self.tile_rows,
                lanes,
                0u8,
                jobs,
                |slab_rows, dst| ReadJob::FlagsPackedSlab {
                    column: &self.group.flags,
                    rows: slab_rows,
                    dst,
                    fallback: packed_fallback,
                },
            );
        }
        let flags_target = if has_keep {
            scratch_flags.clear();
            scratch_flags
        } else {
            array_flags
        };
        enqueue_2d_slabs(
            rows,
            flags_target,
            row_elems,
            self.tile_rows,
            lanes,
            false,
            jobs,
            |slab_rows, dst| ReadJob::Slab2D {
                column: &self.group.flags,
                rows: slab_rows,
                dst: RowChannelSliceMut::Bool(dst),
            },
        )
    }

    fn finalize_roles(
        &self,
        bufs: RoleBuffers<'_>,
        arrays: &mut BatchArrays,
        counters: &mut IoCounters,
        (keep, delivered, stored, padded): (Option<&[usize]>, usize, usize, bool),
    ) -> Result<(), ObservationError> {
        let RoleBuffers {
            present,
            row_flags,
            values,
            flags,
            packed_flags,
            weights,
        } = bufs;
        let (channels, samples) = (self.channels.len(), self.samples);
        let nan = Complex32::new(f32::NAN, f32::NAN);
        if self.roles.values {
            if let Some(keep) = keep {
                gather_with(
                    values,
                    present,
                    [samples, channels, stored],
                    keep,
                    nan,
                    &mut arrays.values,
                    |v| v,
                );
                counters.copied_elements += arrays.values.len();
            } else if padded {
                spread(&mut arrays.values, present, samples, channels * stored, nan);
                counters.copied_elements += arrays.values.len();
            }
        }
        if self.roles.flags {
            if let Some((packed, row_bytes)) = packed_flags {
                finalize_packed_flags(
                    packed,
                    row_bytes,
                    present,
                    row_flags,
                    [samples, channels, stored],
                    keep,
                    self.resolved.flags_from_all,
                    delivered,
                    padded,
                    &mut arrays.flags,
                )?;
                if keep.is_some() || padded {
                    counters.copied_elements += arrays.flags.len();
                }
            } else {
                if let Some(keep) = keep {
                    if self.resolved.flags_from_all {
                        gather_any(
                            flags,
                            present,
                            [samples, channels, stored],
                            delivered,
                            &mut arrays.flags,
                        );
                    } else {
                        gather_with(
                            flags,
                            present,
                            [samples, channels, stored],
                            keep,
                            true,
                            &mut arrays.flags,
                            |v| v,
                        );
                    }
                    counters.copied_elements += arrays.flags.len();
                } else if padded {
                    spread(&mut arrays.flags, present, samples, channels * stored, true);
                    counters.copied_elements += arrays.flags.len();
                }
                // FLAG_ROW: the row's every value is flagged.
                let cell = channels * delivered;
                for (i, &sample) in present.iter().enumerate() {
                    if row_flags[i] {
                        arrays.flags[sample * cell..(sample + 1) * cell].fill(true);
                    }
                }
            }
        }
        if let Some(source) = self.weights.filter(|_| self.roles.weights) {
            let weight_channels = if source.per_channel { channels } else { 1 };
            if let Some(keep) = keep {
                let transform = if source.rule == WeightRule::InverseSigmaSquared {
                    inverse_sigma_squared
                } else {
                    |value| value
                };
                gather_with(
                    weights,
                    present,
                    [samples, weight_channels, stored],
                    keep,
                    f32::NAN,
                    &mut arrays.weights,
                    transform,
                );
                counters.copied_elements += arrays.weights.len();
            } else {
                if source.rule == WeightRule::InverseSigmaSquared {
                    for value in arrays.weights.iter_mut() {
                        *value = inverse_sigma_squared(*value);
                    }
                }
                if padded {
                    spread(
                        &mut arrays.weights,
                        present,
                        samples,
                        weight_channels * stored,
                        f32::NAN,
                    );
                    counters.copied_elements += arrays.weights.len();
                }
            }
        }
        if self.roles.uvw && padded {
            spread(&mut arrays.uvw, present, samples, 3, f64::NAN);
            counters.copied_elements += arrays.uvw.len();
        }
        Ok(())
    }
}

fn run_jobs_parallel(
    main: &Table,
    axes: (usize, usize, usize),
    jobs: Vec<ReadJob<'_>>,
    sessions: &mut Vec<TileReadSession>,
    lanes: usize,
    executor: &dyn ReadExecutor,
) -> Result<(), ObservationError> {
    // Convert `&mut [ReadJob]` to per-job mutex slots so `run_indexed`
    // can hand out disjoint mutable jobs without `unsafe`.
    let job_slots: Vec<Mutex<Option<ReadJob<'_>>>> =
        jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
    let session_slots: Vec<Mutex<TileReadSession>> =
        sessions.drain(..lanes).map(Mutex::new).collect();
    let result = executor.run_indexed(job_slots.len(), &|job_idx| {
        let Some(job) = job_slots[job_idx]
            .lock()
            .expect("read job lock poisoned")
            .take()
        else {
            return Ok(());
        };
        let mut guard = acquire_session(&session_slots, job_idx);
        run_job(main, axes, job, &mut guard)
    });
    sessions.extend(
        session_slots
            .into_iter()
            .map(|slot| slot.into_inner().expect("session slot lock poisoned")),
    );
    result
}

fn acquire_session<'a>(
    slots: &'a [Mutex<TileReadSession>],
    preferred: usize,
) -> std::sync::MutexGuard<'a, TileReadSession> {
    let n = slots.len();
    for step in 0..n {
        if let Ok(guard) = slots[(preferred + step) % n].try_lock() {
            return guard;
        }
    }
    slots[preferred % n]
        .lock()
        .expect("session slot lock poisoned")
}

fn read_float_data(
    main: &Table,
    rows: &[usize],
    (channel_start, channels, stored): (usize, usize, usize),
    real_values: &mut Vec<f32>,
    complex: &mut Vec<Complex32>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    real_values.clear();
    let shape = main
        .column_accessor("FLOAT_DATA")
        .map_err(table_error)?
        .fill_array_cells_2d_channel_range_typed_uncached_with_session(
            rows,
            channel_start,
            channels,
            SelectedArray2DCellsMut::RowChannelFloat32(real_values),
            session,
        )
        .map_err(table_error)?
        .ok_or_else(|| invalid("undefined FLOAT_DATA cells"))?;
    check_2d_shape("FLOAT_DATA", shape, rows.len(), stored, channels)?;
    complex.clear();
    complex.extend(real_values.iter().map(|&value| Complex32::new(value, 0.)));
    Ok(())
}

fn run_job(
    main: &Table,
    (channel_start, channels, stored): (usize, usize, usize),
    job: ReadJob<'_>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    match job {
        ReadJob::Slab2D { column, rows, dst } => {
            let shape = main
                .column_accessor(column)
                .map_err(table_error)?
                .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                    rows,
                    channel_start,
                    channels,
                    dst,
                    session,
                )
                .map_err(table_error)?
                .ok_or_else(|| invalid(format!("undefined {column} cells")))?;
            check_2d_shape(column, shape, rows.len(), stored, channels)
        }
        ReadJob::FloatValues {
            rows,
            real_values,
            dst,
        } => read_float_data(
            main,
            rows,
            (channel_start, channels, stored),
            real_values,
            dst,
            session,
        ),
        ReadJob::FlagsPackedSlab {
            column,
            rows,
            dst,
            fallback,
        } => {
            if fallback.load(Ordering::Acquire) {
                return Ok(());
            }
            let filled = main
                .column_accessor(column)
                .map_err(table_error)?
                .fill_packed_bool_bits_channel_range_uncached_with_session(
                    rows,
                    channel_start,
                    channels,
                    dst,
                    session,
                )
                .map_err(table_error)?;
            if let Some(shape) = filled {
                check_2d_shape(column, shape, rows.len(), stored, channels)
            } else {
                fallback.store(true, Ordering::Release);
                Ok(())
            }
        }
        ReadJob::Vec1D {
            column,
            rows,
            axis0,
            dst,
        } => read_1d_vec(main, column, rows, axis0, dst, session),
        ReadJob::Scalars {
            roles,
            rows,
            mut scalar,
        } => read_scalars_into(main, roles, rows, &mut scalar),
    }
}

/// `target` is `samples` cells of `cell` elements, `pad` where no row is,
/// and the present rows' cells of `source` at their samples.
fn place<T: Copy>(
    source: &[T],
    present: &[usize],
    samples: usize,
    cell: usize,
    pad: T,
    target: &mut Vec<T>,
) {
    target.clear();
    target.resize(samples * cell, pad);
    for (i, &sample) in present.iter().enumerate() {
        target[sample * cell..(sample + 1) * cell]
            .copy_from_slice(&source[i * cell..(i + 1) * cell]);
    }
}

/// Spread the cells of `present`'s rows, read in order to the front of
/// `target` (`cell` elements each), to their samples of `samples`, with
/// `pad` in every other: in place, the last run first, each run of
/// consecutive samples moved as one block. One move of the data at most,
/// and no copy of it elsewhere.
fn spread<T: Copy>(target: &mut Vec<T>, present: &[usize], samples: usize, cell: usize, pad: T) {
    target.resize(samples * cell, pad);
    // Cells at and after `end` are placed.
    let mut end = samples;
    let mut run_end = present.len();
    while run_end > 0 {
        let mut start = run_end - 1;
        while start > 0 && present[start - 1].checked_add(1) == Some(present[start]) {
            start -= 1;
        }
        let first = present[start];
        // Rows before `run_end` lie before `run_end * cell <= last * cell`.
        let last = first + (run_end - start);
        target[last * cell..end * cell].fill(pad);
        if first != start {
            target.copy_within(start * cell..run_end * cell, first * cell);
        }
        end = first;
        run_end = start;
    }
    target[..end * cell].fill(pad);
}

/// [`place`] for cells of `[channels, stored]`, keeping products `keep` of
/// each and applying `map` only to kept elements of present samples, leaving
/// padded cells at `pad`.
fn gather_with<T: Copy>(
    source: &[T],
    present: &[usize],
    [samples, channels, stored]: [usize; 3],
    keep: &[usize],
    pad: T,
    target: &mut Vec<T>,
    map: impl Fn(T) -> T,
) {
    target.clear();
    target.resize(samples * channels * keep.len(), pad);
    for (i, &sample) in present.iter().enumerate() {
        for channel in 0..channels {
            let from = (i * channels + channel) * stored;
            let to = (sample * channels + channel) * keep.len();
            for (k, &product) in keep.iter().enumerate() {
                target[to + k] = map(source[from + product]);
            }
        }
    }
}

/// [`gather`] for flags under [`FlagsFrom::All`]: each delivered flag is
/// the OR over every stored product of its cell.
///
/// [`FlagsFrom::All`]: casa_observation::FlagsFrom::All
fn gather_any(
    source: &[bool],
    present: &[usize],
    [samples, channels, stored]: [usize; 3],
    delivered: usize,
    target: &mut Vec<bool>,
) {
    target.clear();
    target.resize(samples * channels * delivered, true);
    for (i, &sample) in present.iter().enumerate() {
        for channel in 0..channels {
            let from = (i * channels + channel) * stored;
            let any = source[from..from + stored].iter().any(|flag| *flag);
            let to = (sample * channels + channel) * delivered;
            target[to..to + delivered].fill(any);
        }
    }
}

impl VisibilityCursor for Msv2Cursor<'_> {
    fn catalogue(&self) -> &Arc<Catalogue> {
        &self.observation.catalogue
    }

    fn estimate(&self) -> &PartitionEstimate {
        &self.estimate
    }

    fn step(&mut self) -> Step {
        if let Some(key) = self.groups.as_mut().and_then(GroupIndex::pop_end) {
            return Step::GroupEnd(key);
        }
        if self.resolved.times.next_from(self.next_time).is_none() {
            Step::End
        } else {
            Step::Batch
        }
    }

    fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError> {
        self.fill_with(buffers, None)
    }

    fn fill_with(
        &mut self,
        buffers: &mut BatchBuffers,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let Some(block) = self
            .resolved
            .times
            .block_at(self.next_time, self.estimate.times_per_batch)
        else {
            return Err(ObservationError::InvalidRequest {
                reason: "fill after the end of the traversal".to_string(),
            });
        };
        self.fill_batch(buffers, block.clone(), executor)?;
        self.counters.batches += 1;
        self.counters.decode_units += self.scratch.rows.len();
        self.next_time = block.end;
        Ok(())
    }

    fn counters(&self) -> IoCounters {
        self.counters
    }
}
