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
    SelectedArray1DCellsMut, SelectedArray2DCellsMut, Table, TileReadSession,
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
                    weights: &mut [],
                },
                arrays,
                counters,
                (keep, keep.map_or(stored, <[usize]>::len), stored, true),
            );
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
            read_scalars(main, roles, scratch)?;
            counters.read_calls += 1;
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
                place(source, &scratch.present, samples, 1, f64::NAN, target);
                counters.copied_elements += source.len();
            }
        }
        if let Some(groups) = groups.as_mut() {
            groups.fragments(times, grid.baselines.len(), &mut arrays.fragments);
        }
        counters.delivered_bytes += arrays.values.len() * size_of::<Complex32>()
            + arrays.flags.len()
            + arrays.weights.len() * size_of::<f32>()
            + (arrays.uvw.len()
                + arrays.centroid_offsets_s.len()
                + arrays.interval_s.len()
                + arrays.exposure_s.len())
                * size_of::<f64>();
        fill.finish()?;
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
    let mut destinations = Vec::new();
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
        .map_err(table_error)
}

fn has_scalar_role(roles: Roles) -> bool {
    roles.flags || roles.time_centroid || roles.interval || roles.exposure
}

/// Computes row ranges for splitting `row_count` present rows into at most
/// `max_slabs` contiguous slabs aligned to `tile_rows` where possible.
fn slab_ranges(
    row_count: usize,
    tile_rows: usize,
    elem_bytes: usize,
    max_slabs: usize,
) -> Vec<Range<usize>> {
    let total_bytes = row_count.saturating_mul(elem_bytes);
    let unit = tile_rows.max(MIN_SLAB_ROWS);
    if max_slabs <= 1 || total_bytes < MIN_SLAB_BYTES || row_count < 2 * unit {
        return std::iter::once(0..row_count).collect();
    }
    let slabs = max_slabs.min(row_count / unit).max(1);
    if slabs <= 1 {
        return std::iter::once(0..row_count).collect();
    }
    let mut ranges = Vec::with_capacity(slabs);
    if tile_rows > 1 && row_count >= slabs * tile_rows {
        let total_tiles = row_count.div_ceil(tile_rows);
        let tiles_per_slab = total_tiles.div_ceil(slabs);
        let mut start = 0usize;
        while start < row_count {
            let end = (start + tiles_per_slab * tile_rows).min(row_count);
            ranges.push(start..end);
            start = end;
        }
    } else {
        let per_slab = row_count.div_ceil(slabs);
        let mut start = 0usize;
        while start < row_count {
            let end = (start + per_slab).min(row_count);
            ranges.push(start..end);
            start = end;
        }
    }
    ranges
}

struct RoleBuffers<'a> {
    present: &'a [usize],
    row_flags: &'a [bool],
    values: &'a [Complex32],
    flags: &'a [bool],
    packed_flags: Option<(&'a [u8], usize)>,
    weights: &'a mut [f32],
}

enum ReadJob<'a> {
    ValuesSlab {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut [Complex32],
    },
    FloatValues {
        rows: &'a [usize],
        real_values: &'a mut Vec<f32>,
        dst: &'a mut Vec<Complex32>,
    },
    FlagsSlab {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut [bool],
    },
    FlagsPackedSlab {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut [u8],
        stored: usize,
        fallback: &'a AtomicBool,
    },
    Weights2DSlab {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut [f32],
    },
    Weights1D {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut Vec<f32>,
    },
    Uvw {
        column: &'a str,
        rows: &'a [usize],
        dst: &'a mut Vec<f64>,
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
        active_roles >= 2
            || (self.roles.values
                && self.group.visibilities != "FLOAT_DATA"
                && present_rows >= 2 * self.tile_rows.max(MIN_SLAB_ROWS))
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
            ..
        } = scratch;
        let (main, roles, samples) = (self.main, self.roles, self.samples);
        let channels = self.channels.len();
        let keep = self.resolved.correlations.indices();
        let delivered = keep.map_or(self.stored, <[usize]>::len);
        let padded = rows.len() < samples;
        let cube = |column: &str,
                    destination: SelectedArray2DCellsMut<'_>,
                    real_values: &mut Vec<f32>,
                    session: &mut TileReadSession| {
            if column == "FLOAT_DATA" {
                let SelectedArray2DCellsMut::RowChannelComplex32(complex) = destination else {
                    return Err(invalid("FLOAT_DATA must be read as visibility values"));
                };
                return read_float_data(
                    main,
                    rows,
                    self.channels.start,
                    channels,
                    real_values,
                    complex,
                    session,
                );
            }
            main.column_accessor(column)
                .map_err(table_error)?
                .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                    rows,
                    self.channels.start,
                    channels,
                    destination,
                    session,
                )
                .map_err(table_error)?
                .ok_or_else(|| invalid(format!("undefined {column} cells")))
                .map(|_| ())
        };
        let per_row = |column: &str,
                       destination: SelectedArray1DCellsMut<'_>,
                       session: &mut TileReadSession| {
            main.column_accessor(column)
                .map_err(table_error)?
                .fill_array_cells_1d_typed_uncached_with_session(rows, destination, session)
                .map_err(table_error)
        };
        let stored = self.stored;
        if roles.values {
            counters.read_calls += 1;
            if keep.is_some() {
                values.clear();
                cube(
                    &self.group.visibilities,
                    SelectedArray2DCellsMut::RowChannelComplex32(values),
                    real_values,
                    session,
                )?;
            } else {
                cube(
                    &self.group.visibilities,
                    SelectedArray2DCellsMut::RowChannelComplex32(&mut arrays.values),
                    real_values,
                    session,
                )?;
            }
        }
        let mut used_packed_flags: Option<usize> = None;
        if roles.flags {
            counters.read_calls += 1;
            if *packed_flags_ok && let Some(row_bytes) = self.packed_flags_row_bytes() {
                if rows.is_empty() {
                    packed_flags.clear();
                    used_packed_flags = Some(row_bytes);
                } else {
                    packed_flags.resize(rows.len().saturating_mul(row_bytes), 0);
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
                    if filled
                        .is_some_and(|s| s.axis0_count == stored && s.channel_count == channels)
                    {
                        used_packed_flags = Some(row_bytes);
                    } else {
                        *packed_flags_ok = false;
                    }
                }
            }
            if used_packed_flags.is_none() {
                if keep.is_some() {
                    flags.clear();
                    cube(
                        &self.group.flags,
                        SelectedArray2DCellsMut::RowChannelBool(flags),
                        real_values,
                        session,
                    )?;
                } else {
                    cube(
                        &self.group.flags,
                        SelectedArray2DCellsMut::RowChannelBool(&mut arrays.flags),
                        real_values,
                        session,
                    )?;
                }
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
                let mut split =
                    mixed_weights::Split::new(layout, rows, present, self.stored, channels);
                for job in split.jobs(target, counters) {
                    run_job(main, self.channels.start, channels, job, session)?;
                }
                split.expand(target, counters)?;
            } else if source.per_channel {
                cube(
                    &source.variable,
                    SelectedArray2DCellsMut::RowChannelFloat32(target),
                    real_values,
                    session,
                )?;
            } else {
                per_row(
                    &source.variable,
                    SelectedArray1DCellsMut::Float32(target),
                    session,
                )?;
            }
        }
        if roles.uvw {
            counters.read_calls += 1;
            per_row(
                &self.group.uvw,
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
        );
        Ok(())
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
        let channels = self.channels.len();
        let stored = self.stored;
        let row_elems = channels.saturating_mul(stored);
        let keep = self.resolved.correlations.indices();
        let delivered = keep.map_or(stored, <[usize]>::len);
        let present_rows = scratch.rows.len();
        let padded = present_rows < self.samples;
        let roles = self.roles;
        let packed_row_bytes = (*packed_flags_ok)
            .then(|| self.packed_flags_row_bytes())
            .flatten();
        let packed_fallback = AtomicBool::new(false);

        let values_target = if keep.is_some() {
            scratch.values.clear();
            &mut scratch.values
        } else {
            &mut arrays.values
        };
        let weights_target = if keep.is_some() {
            scratch.weights.clear();
            &mut scratch.weights
        } else {
            &mut arrays.weights
        };
        let rows: &[usize] = &scratch.rows;
        let mut jobs: Vec<ReadJob<'_>> = Vec::with_capacity(lanes * 3 + 3);

        // Enqueue heaviest 2-D columns first (longest-job-first scheduling).
        if roles.values {
            counters.read_calls += 1;
            if self.group.visibilities == "FLOAT_DATA" {
                jobs.push(ReadJob::FloatValues {
                    rows,
                    real_values: &mut scratch.real_values,
                    dst: values_target,
                });
            } else {
                let ranges = slab_ranges(
                    present_rows,
                    self.tile_rows,
                    row_elems.saturating_mul(size_of::<Complex32>()),
                    lanes,
                );
                values_target.resize(
                    present_rows.saturating_mul(row_elems),
                    Complex32::new(0.0, 0.0),
                );
                let mut rest: &mut [Complex32] = values_target.as_mut_slice();
                for range in ranges {
                    let (head, tail) = rest.split_at_mut(range.len() * row_elems);
                    rest = tail;
                    jobs.push(ReadJob::ValuesSlab {
                        column: &self.group.visibilities,
                        rows: &rows[range],
                        dst: head,
                    });
                }
            }
        }
        let mut mixed = self.mixed.map(|layout| {
            mixed_weights::Split::new(layout, rows, &scratch.present, stored, channels)
        });
        if let Some(source) = self.weights.filter(|_| roles.weights) {
            counters.read_calls += 1;
            if let Some(split) = &mut mixed {
                jobs.extend(split.jobs(weights_target, counters));
            } else if source.per_channel {
                let ranges = slab_ranges(
                    present_rows,
                    self.tile_rows,
                    row_elems.saturating_mul(size_of::<f32>()),
                    lanes,
                );
                weights_target.resize(present_rows.saturating_mul(row_elems), 0.0);
                let mut rest: &mut [f32] = weights_target.as_mut_slice();
                for range in ranges {
                    let (head, tail) = rest.split_at_mut(range.len() * row_elems);
                    rest = tail;
                    jobs.push(ReadJob::Weights2DSlab {
                        column: &source.variable,
                        rows: &rows[range],
                        dst: head,
                    });
                }
            } else {
                jobs.push(ReadJob::Weights1D {
                    column: &source.variable,
                    rows,
                    dst: weights_target,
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
                &mut scratch.packed_flags,
                &mut scratch.flags,
                &mut arrays.flags,
                &mut jobs,
            );
        }
        if roles.uvw {
            counters.read_calls += 1;
            jobs.push(ReadJob::Uvw {
                column: &self.group.uvw,
                rows,
                dst: &mut arrays.uvw,
            });
        }
        if has_scalar_role(roles) {
            counters.read_calls += 1;
            jobs.push(ReadJob::Scalars {
                roles,
                rows,
                scalar: ScalarScratch {
                    row_flags: &mut scratch.row_flags,
                    centroid: &mut scratch.centroid,
                    interval: &mut scratch.interval,
                    exposure: &mut scratch.exposure,
                },
            });
        }

        // Convert `&mut [ReadJob]` to per-job mutex slots so `run_indexed`
        // can hand out disjoint mutable jobs without `unsafe`.
        let job_slots: Vec<Mutex<Option<ReadJob<'_>>>> =
            jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
        let session_slots: Vec<Mutex<TileReadSession>> =
            sessions.drain(..lanes).map(Mutex::new).collect();
        let channel_start = self.channels.start;
        let main = self.main;
        let result = executor.run_indexed(job_slots.len(), &|job_idx| {
            let Some(job) = job_slots[job_idx]
                .lock()
                .expect("read job lock poisoned")
                .take()
            else {
                return Ok(());
            };
            let mut guard = acquire_session(&session_slots, job_idx);
            run_job(main, channel_start, channels, job, &mut guard)
        });
        sessions.extend(
            session_slots
                .into_iter()
                .map(|slot| slot.into_inner().expect("session slot lock poisoned")),
        );
        result?;
        if let Some(split) = mixed {
            split.expand(weights_target, counters)?;
        }

        let mut used_packed_flags = roles.flags.then_some(packed_row_bytes).flatten();
        if used_packed_flags.is_some() && packed_fallback.load(Ordering::Relaxed) {
            *packed_flags_ok = false;
            used_packed_flags = None;
            let flags_target = if keep.is_some() {
                scratch.flags.clear();
                &mut scratch.flags
            } else {
                &mut arrays.flags
            };
            self.read_flags_bool_fallback(&scratch.rows, flags_target, &mut sessions[0])?;
        }

        self.finalize_roles(
            RoleBuffers {
                present: &scratch.present,
                row_flags: &scratch.row_flags,
                values: &scratch.values,
                flags: &scratch.flags,
                packed_flags: used_packed_flags.map(|rb| (scratch.packed_flags.as_slice(), rb)),
                weights: &mut scratch.weights,
            },
            arrays,
            counters,
            (keep, delivered, stored, padded),
        );
        Ok(())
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
    ) {
        let present_rows = rows.len();
        if let Some(row_bytes) = packed_row_bytes {
            let ranges = slab_ranges(present_rows, self.tile_rows, row_bytes, lanes);
            packed_flags.resize(present_rows.saturating_mul(row_bytes), 0);
            let mut rest: &mut [u8] = packed_flags.as_mut_slice();
            for range in ranges {
                let (head, tail) = rest.split_at_mut(range.len() * row_bytes);
                rest = tail;
                jobs.push(ReadJob::FlagsPackedSlab {
                    column: &self.group.flags,
                    rows: &rows[range],
                    dst: head,
                    stored: self.stored,
                    fallback: packed_fallback,
                });
            }
            return;
        }
        let flags_target = if has_keep {
            scratch_flags.clear();
            scratch_flags
        } else {
            array_flags
        };
        let ranges = slab_ranges(present_rows, self.tile_rows, row_elems, lanes);
        flags_target.resize(present_rows.saturating_mul(row_elems), false);
        let mut rest: &mut [bool] = flags_target.as_mut_slice();
        for range in ranges {
            let (head, tail) = rest.split_at_mut(range.len() * row_elems);
            rest = tail;
            jobs.push(ReadJob::FlagsSlab {
                column: &self.group.flags,
                rows: &rows[range],
                dst: head,
            });
        }
    }

    fn read_flags_bool_fallback(
        &self,
        rows: &[usize],
        target: &mut Vec<bool>,
        session: &mut TileReadSession,
    ) -> Result<(), ObservationError> {
        self.main
            .column_accessor(&self.group.flags)
            .map_err(table_error)?
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                rows,
                self.channels.start,
                self.channels.len(),
                SelectedArray2DCellsMut::RowChannelBool(target),
                session,
            )
            .map_err(table_error)?
            .ok_or_else(|| invalid(format!("undefined {} cells", self.group.flags)))
            .map(|_| ())
    }

    fn finalize_roles(
        &self,
        bufs: RoleBuffers<'_>,
        arrays: &mut BatchArrays,
        counters: &mut IoCounters,
        (keep, delivered, stored, padded): (Option<&[usize]>, usize, usize, bool),
    ) {
        let RoleBuffers {
            present,
            row_flags,
            values,
            flags,
            packed_flags,
            weights,
        } = bufs;
        let channels = self.channels.len();
        let samples = self.samples;
        let nan = Complex32::new(f32::NAN, f32::NAN);
        if self.roles.values {
            if let Some(keep) = keep {
                gather(
                    values,
                    present,
                    [samples, channels, stored],
                    keep,
                    nan,
                    &mut arrays.values,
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
                );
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
                        gather(
                            flags,
                            present,
                            [samples, channels, stored],
                            keep,
                            true,
                            &mut arrays.flags,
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
                if source.rule == WeightRule::InverseSigmaSquared {
                    for value in weights.iter_mut() {
                        *value = inverse_sigma_squared(*value);
                    }
                }
                gather(
                    weights,
                    present,
                    [samples, weight_channels, stored],
                    keep,
                    f32::NAN,
                    &mut arrays.weights,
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
    }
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
    channel_start: usize,
    channels: usize,
    real_values: &mut Vec<f32>,
    complex: &mut Vec<Complex32>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    real_values.clear();
    main.column_accessor("FLOAT_DATA")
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
    complex.clear();
    complex.extend(real_values.iter().map(|&value| Complex32::new(value, 0.)));
    Ok(())
}

fn run_job(
    main: &Table,
    channel_start: usize,
    channels: usize,
    job: ReadJob<'_>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    match job {
        ReadJob::ValuesSlab { column, rows, dst } => main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                rows,
                channel_start,
                channels,
                RowChannelSliceMut::Complex32(dst),
                session,
            )
            .map_err(table_error)?
            .ok_or_else(|| invalid(format!("undefined {column} cells")))
            .map(|_| ()),
        ReadJob::FloatValues {
            rows,
            real_values,
            dst,
        } => read_float_data(
            main,
            rows,
            channel_start,
            channels,
            real_values,
            dst,
            session,
        ),
        ReadJob::FlagsSlab { column, rows, dst } => main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                rows,
                channel_start,
                channels,
                RowChannelSliceMut::Bool(dst),
                session,
            )
            .map_err(table_error)?
            .ok_or_else(|| invalid(format!("undefined {column} cells")))
            .map(|_| ()),
        ReadJob::FlagsPackedSlab {
            column,
            rows,
            dst,
            stored,
            fallback,
        } => {
            if fallback.load(Ordering::Relaxed) {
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
            if !filled.is_some_and(|s| s.axis0_count == stored && s.channel_count == channels) {
                fallback.store(true, Ordering::Relaxed);
            }
            Ok(())
        }
        ReadJob::Weights2DSlab { column, rows, dst } => main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                rows,
                channel_start,
                channels,
                RowChannelSliceMut::Float32(dst),
                session,
            )
            .map_err(table_error)?
            .ok_or_else(|| invalid(format!("undefined {column} cells")))
            .map(|_| ()),
        ReadJob::Weights1D { column, rows, dst } => main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_1d_typed_uncached_with_session(
                rows,
                SelectedArray1DCellsMut::Float32(dst),
                session,
            )
            .map_err(table_error)
            .map(|_| ()),
        ReadJob::Uvw { column, rows, dst } => main
            .column_accessor(column)
            .map_err(table_error)?
            .fill_array_cells_1d_typed_uncached_with_session(
                rows,
                SelectedArray1DCellsMut::Float64(dst),
                session,
            )
            .map_err(table_error)
            .map(|_| ()),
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
        while start > 0 && present[start - 1] + 1 == present[start] {
            start -= 1;
        }
        let first = present[start];
        // Rows before `run_end` lie before `run_end * cell <= last * cell`.
        let last = first + (run_end - start);
        target[last * cell..end * cell].fill(pad);
        target.copy_within(start * cell..run_end * cell, first * cell);
        end = first;
        run_end = start;
    }
    target[..end * cell].fill(pad);
}

/// [`place`] for cells of `[channels, stored]`, keeping products `keep` of
/// each.
fn gather<T: Copy>(
    source: &[T],
    present: &[usize],
    [samples, channels, stored]: [usize; 3],
    keep: &[usize],
    pad: T,
    target: &mut Vec<T>,
) {
    target.clear();
    target.resize(samples * channels * keep.len(), pad);
    for (i, &sample) in present.iter().enumerate() {
        for channel in 0..channels {
            let from = (i * channels + channel) * stored;
            let to = (sample * channels + channel) * keep.len();
            for (k, &product) in keep.iter().enumerate() {
                target[to + k] = source[from + product];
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
