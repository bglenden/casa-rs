// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a conversion carries of the source's pointing, decided with the
//! losses that implies before anything is written ([`plan`]), as the reads
//! through the boundary ([`Observation::pointing`]) that carry it:
//! - into an MSv4, one per partition over its own times, as XRADIO's
//!   converter takes the `POINTING` rows within each dataset's times (the
//!   boundary adds each antenna's nearest sample either side);
//! - into an MSv2, reads that gather every sample once: an MSv2 source's
//!   rows of every named antenna, its antennas grouped so that each read
//!   fits the budget, or an MSv4 source's datasets whole.
//!
//! An MSv2 source's `POINTING` is scanned once (`pointing_scan`) for what
//! those reads cannot carry: rows nothing reads, rows a partition reads at
//! the antenna and time of another (an MSv4 holds one sample there),
//! polynomial terms beyond the direction (an MSv4 holds one term), and the
//! columns neither destination holds. Pointing a read would refuse or the
//! destination cannot hold at all (directions in several frames, a frame
//! MSv4 has no name for, rows beyond the reader's bound) is lost whole, as
//! a reported loss, rather than refused part way through writing. Each read
//! is checked against the budget with the catalog's own bound, and an MSv2
//! destination's gathered rows with the writer's. Both compact gathered
//! samples and preserved MSv2 `POINTING` tables stream through column
//! overrides during save rather than retaining row records in memory.

use std::path::Path;
use std::slice;

use casa_core::ScalarValue;
use casa_core::measures::direction::DirectionRef;
use casa_observation::{
    AntennaId, Observation, ObservationError, PartitionId, PointingDirection, PointingRequest,
};
use casa_tables::Table;

use super::Loss;
use super::lockstep::{Sizing, WEIGHTS};
use super::losses::Store;
use super::memory::grid_bytes;
use super::msv2_pointing::{
    ARRAY_BLOCK_BYTES, ARRAY_BLOCK_ROWS, GENERATED_TABLE_WORKSPACE_BYTES, SCALAR_BLOCK_ROWS,
    gathered_bytes,
};
use super::pointing_scan::{self, Partition, Scan};
use crate::observation_io::msv2::{
    POLYNOMIAL_TERMS, scan_rows, storage_bytes, table_opening_bytes,
};
use crate::observation_io::update::{request_error, storage};
use crate::schema::SubtableId;
use crate::selected_pointing::catalog_peak_bytes;

#[derive(Clone, Copy, Debug)]
struct PreservedPlan {
    retained_bytes: usize,
    stream_read_bytes: usize,
}

/// What a conversion carries of the source's pointing: the reads that
/// carry it, each in the time system of its partition.
#[derive(Debug, Default)]
pub struct PointingPlan {
    /// An MSv2-to-MSv2 copy preserves every required pointing column and
    /// row via streaming overrides, including those outside MAIN's time
    /// span or unused antennas.
    preserved: Option<PreservedPlan>,
    /// The first MSv2's empty table can carry its optional column schema.
    empty_optional_schema: bool,
    reads: Vec<PointingRequest>,
    /// An MSv2 destination: the most samples the reads gather, and their
    /// coefficients.
    gathered: (usize, usize),
    /// An MSv2 destination: the most its gathering holds, the gathered
    /// samples beside the largest read.
    peak: usize,
    /// The one frame of the directions an MSv2 destination's reads carry,
    /// when they carry any.
    frame: Option<DirectionRef>,
}

impl PointingPlan {
    pub(super) fn preserve_msv2(
        observation: &crate::observation_io::Msv2Observation,
        first: bool,
        copy: bool,
    ) -> Result<Self, ObservationError> {
        let Some(table) = observation.measurement_set().subtable(SubtableId::Pointing) else {
            return Ok(Self::default());
        };
        let optional_columns = table.schema().is_some_and(|schema| {
            schema.columns().iter().any(|column| {
                !crate::schema::pointing::REQUIRED_COLUMNS
                    .iter()
                    .any(|known| known.name == column.name())
            })
        });
        let empty_optional_schema = first && optional_columns;
        if !copy && !empty_optional_schema {
            return Ok(Self::default());
        }
        let rows = if copy { table.row_count() } else { 0 };
        if optional_columns && rows > 0 {
            return Err(request_error(
                "concat preserving optional POINTING columns is outside #939",
            ));
        }
        let frame = if rows == 0 {
            None
        } else {
            let descriptor =
                casa_measures::table_measures::TableMeasDesc::reconstruct(table, "DIRECTION")
                    .ok_or_else(|| request_error("POINTING DIRECTION has no measure descriptor"))?;
            match descriptor.ref_desc() {
                casa_measures::table_measures::MeasRefDesc::Fixed { refer } => {
                    Some(refer.parse().map_err(|_| {
                        request_error("POINTING direction frame is unsupported (#939)")
                    })?)
                }
                _ => {
                    return Err(request_error(
                        "variable POINTING direction frames are outside #939",
                    ));
                }
            }
        };
        let preserved = if empty_optional_schema {
            // The output clones the first input's empty description and
            // keywords, so also charge that metadata to the write.
            let meta = table
                .retained_read_metadata_bytes()
                .ok_or_else(|| request_error("cannot account for empty MSv2 POINTING metadata"))?;
            let retained_bytes = table.path().map_or(meta, table_opening_bytes);
            PreservedPlan {
                retained_bytes,
                stream_read_bytes: 0,
            }
        } else if rows == 0 {
            PreservedPlan {
                retained_bytes: 0,
                stream_read_bytes: 0,
            }
        } else {
            Self::preserved_plan(observation, table)
        };
        Ok(Self {
            preserved: Some(preserved),
            empty_optional_schema,
            gathered: (rows, 0),
            frame,
            ..Self::default()
        })
    }

    fn preserved_plan(
        observation: &crate::observation_io::Msv2Observation,
        table: &Table,
    ) -> PreservedPlan {
        let dir_bytes = table.path().map_or(0, storage_bytes);
        let retained_bytes = if table.retained_read_metadata_bytes().is_some() {
            table
                .path()
                .map_or(0, table_opening_bytes)
                .saturating_add(dir_bytes / 1024)
                .saturating_add(
                    observation
                        .catalogue()
                        .antennas
                        .len()
                        .saturating_mul(size_of::<i32>()),
                )
        } else {
            observation.pointing_loaded_bytes()
        };
        let scalar_fixed = SCALAR_BLOCK_ROWS
            .saturating_mul(size_of::<Option<ScalarValue>>() + 24)
            .saturating_add(128 << 10);
        let ssm_strings = table
            .column_accessor("NAME")
            .ok()
            .and_then(|column| column.standard_string_bucket_bytes());
        let string_bound = if let Some(bucket_bytes) = ssm_strings {
            let fixed_str = table
                .schema()
                .and_then(|schema| schema.column("NAME"))
                .map_or(0, |column| column.max_length() as usize)
                .saturating_mul(SCALAR_BLOCK_ROWS);
            bucket_bytes.saturating_add(fixed_str)
        } else {
            dir_bytes.saturating_mul(2)
        };
        let dm_info = table.data_manager_info();
        let array_cols: Vec<_> = ["DIRECTION", "TARGET"]
            .into_iter()
            .filter(|&col| table.schema().is_some_and(|s| s.contains_column(col)))
            .collect();
        let ssm_ws = array_cols
            .iter()
            .filter_map(|col| {
                table
                    .column_accessor(col)
                    .ok()
                    .and_then(|accessor| accessor.checked_array_workspace_bytes().ok())
            })
            .max()
            .unwrap_or(160 << 10);
        let scalar_read = scalar_fixed
            .saturating_add(ssm_ws)
            .saturating_add(string_bound);
        let tile_ws = array_cols
            .iter()
            .filter_map(|col| table.array_column_tile_bytes(col).ok().flatten())
            .max()
            .unwrap_or(0)
            .saturating_mul(2);
        let all_ssm = array_cols.iter().all(|col| {
            dm_info
                .iter()
                .any(|dm| dm.dm_type == "StandardStMan" && dm.columns.iter().any(|c| c == col))
        });
        let array_payload = if all_ssm {
            ARRAY_BLOCK_BYTES
        } else {
            ARRAY_BLOCK_BYTES.max(dir_bytes)
        };
        let array_read = ssm_ws
            .saturating_add(tile_ws)
            .saturating_add(array_payload)
            .saturating_add(ARRAY_BLOCK_ROWS.saturating_mul(128));
        PreservedPlan {
            retained_bytes,
            stream_read_bytes: scalar_read.max(array_read),
        }
    }

    pub(super) fn empty_optional_schema(&self) -> bool {
        self.empty_optional_schema
    }

    pub(super) fn preserved(&self) -> bool {
        self.preserved.is_some()
    }

    /// Empty table description copied from an empty MSv2 with optional columns.
    pub(super) fn empty_schema_bytes(&self) -> usize {
        if self.empty_optional_schema {
            self.preserved
                .map_or(0, |preserved| preserved.retained_bytes)
        } else {
            0
        }
    }

    /// Bytes retained between `msv2_pointing::write` and save for this input.
    pub(super) fn retained_bytes(&self) -> usize {
        if self.empty_optional_schema {
            0
        } else if let Some(preserved) = self.preserved {
            preserved.retained_bytes
        } else {
            gathered_bytes(self.gathered.0, self.gathered.1)
        }
    }

    /// Transient peak while preparing this input's pointing stream.
    pub(super) fn gather_peak(&self) -> usize {
        if self.empty_optional_schema {
            0
        } else if let Some(preserved) = self.preserved {
            preserved.retained_bytes
        } else {
            self.peak
        }
    }

    /// Workspace held while saving this input's streamed `POINTING` columns.
    pub(super) fn save_workspace_bytes(&self) -> usize {
        if self.empty_optional_schema || self.gathered.0 == 0 {
            return 0;
        }
        if let Some(preserved) = self.preserved {
            return GENERATED_TABLE_WORKSPACE_BYTES.saturating_add(preserved.stream_read_bytes);
        }
        let (rows, coefficients) = self.gathered;
        // The plan allocates the maximum coefficient count for every row.
        let cell_coefficients = coefficients.div_ceil(rows);
        GENERATED_TABLE_WORKSPACE_BYTES.saturating_add(
            cell_coefficients
                .saturating_mul(2)
                .saturating_mul(size_of::<f64>()),
        )
    }
    /// The one frame of the directions an MSv2 destination's reads carry.
    pub(super) fn frame(&self) -> Option<DirectionRef> {
        self.frame
    }

    /// An MSv4 destination's read for `partition`'s dataset, if its
    /// pointing is carried.
    #[cfg(feature = "msv4")]
    pub fn read_for(&self, partition: PartitionId) -> Option<&PointingRequest> {
        self.reads.iter().find(|read| read.partition == partition)
    }

    /// An MSv2 destination's reads, which gather every carried sample.
    pub(super) fn reads(&self) -> &[PointingRequest] {
        &self.reads
    }

    /// The most samples an MSv2 destination's reads gather, and their
    /// coefficients.
    pub(super) fn gathered(&self) -> (usize, usize) {
        self.gathered
    }
}

/// The most [`plan`] holds for `observation` (at `source`) within
/// `budget`: a partition's grid at a time beside every partition's
/// antennas, then an MSv2's scan of `POINTING`, or an MSv4's reads, each
/// within `budget`.
///
/// # Errors
///
/// Any error estimating a partition's reads.
pub(super) fn planning_bytes(
    source: &Path,
    observation: &dyn Observation,
    budget: usize,
) -> Result<usize, ObservationError> {
    planning_bytes_for(source, observation, None, budget)
}

/// As `planning_bytes`, optionally capping MSv2 `POINTING` scan scratch to
/// `pointing_rows` from an already-open handle.
///
/// # Errors
///
/// Any error estimating a partition's reads.
pub fn planning_bytes_for(
    source: &Path,
    observation: &dyn Observation,
    pointing_rows: Option<usize>,
    budget: usize,
) -> Result<usize, ObservationError> {
    let catalogue = observation.catalogue();
    let (mut grid, mut antennas) = (0usize, 0usize);
    for id in catalogue.partition_ids() {
        let entry = catalogue.partition(id);
        let Some(group) = entry.data_groups.first() else {
            continue;
        };
        let times = Sizing::of(observation, id, slice::from_ref(&group.name), WEIGHTS)?.times;
        grid = grid.max(grid_bytes(times, entry.baselines.len()));
        let pair_antennas = entry
            .baselines
            .len()
            .checked_mul(2)
            .ok_or_else(|| request_error("pointing antenna count overflows usize"))?;
        antennas = antennas
            .checked_add(pair_antennas)
            .ok_or_else(|| request_error("pointing antenna count overflows usize"))?;
    }
    let reading = if source.join("zarr.json").is_file() {
        budget
    } else {
        pointing_scan::scan_bytes(antennas, pointing_rows)
    };
    antennas
        .checked_mul(size_of::<AntennaId>())
        .and_then(|bytes| bytes.checked_add(grid.max(reading)))
        .ok_or_else(|| request_error("pointing planning byte count overflows usize"))
}

/// A conversion that carries no pointing, as XRADIO's
/// `with_pointing=False` converts: nothing read, and the source's pointing,
/// if it holds any, the loss.
///
/// # Errors
///
/// Any error opening an MSv2 source.
#[cfg(feature = "msv4")]
pub fn omitted(source: &Path) -> Result<(PointingPlan, Vec<Loss>), ObservationError> {
    let held = if source.join("zarr.json").is_file() {
        let mut found = false;
        for entry in std::fs::read_dir(source).map_err(storage)? {
            if entry
                .map_err(storage)?
                .path()
                .join("pointing_xds/zarr.json")
                .is_file()
            {
                found = true;
                break;
            }
        }
        found
    } else {
        let ms = crate::MeasurementSet::open_retained_read(source).map_err(storage)?;
        return Ok(omitted_msv2(&ms));
    };
    Ok(if held {
        lost_whole("POINTING", "not converted")
    } else {
        (PointingPlan::default(), Vec::new())
    })
}

/// As [`omitted`], reusing an already-open MSv2 handle.
#[cfg(feature = "msv4")]
#[must_use]
pub fn omitted_msv2(ms: &crate::MeasurementSet) -> (PointingPlan, Vec<Loss>) {
    if ms
        .subtable(SubtableId::Pointing)
        .is_some_and(|table| table.row_count() > 0)
    {
        lost_whole("POINTING", "not converted")
    } else {
        (PointingPlan::default(), Vec::new())
    }
}

/// What converting `observation` (at `source`) into `destination` carries
/// of its pointing, each read within `budget` bytes, and the losses that
/// implies.
///
/// # Errors
///
/// [`ObservationError::InvalidRequest`] when a read, or an MSv2
/// destination's gathered rows, would hold more than `budget`; any error
/// reading the source.
pub fn plan(
    source: &Path,
    observation: &dyn Observation,
    destination: Store,
    budget: usize,
) -> Result<(PointingPlan, Vec<Loss>), ObservationError> {
    plan_on(source, observation, None, destination, budget)
}

/// As [`plan`], reusing an already-open MSv2 handle when provided.
///
/// # Errors
///
/// As [`plan`].
pub fn plan_on(
    source: &Path,
    observation: &dyn Observation,
    open_msv2: Option<&crate::MeasurementSet>,
    destination: Store,
    budget: usize,
) -> Result<(PointingPlan, Vec<Loss>), ObservationError> {
    let partitions = partitions(observation)?;
    if source.join("zarr.json").is_file() {
        return msv4(observation, &partitions, destination, budget);
    }
    let reopened = if open_msv2.is_none() {
        Some(crate::MeasurementSet::open_retained_read(source).map_err(storage)?)
    } else {
        None
    };
    let ms = open_msv2
        .or(reopened.as_ref())
        .expect("reopened when no open handle was provided");
    let Some(table) = ms.subtable(SubtableId::Pointing) else {
        return Ok((PointingPlan::default(), Vec::new()));
    };
    if table.row_count() == 0 {
        return Ok((PointingPlan::default(), Vec::new()));
    }
    msv2(table, &partitions, destination, budget)
}

/// Each partition's antennas (those its baselines name) and times.
fn partitions(observation: &dyn Observation) -> Result<Vec<Partition>, ObservationError> {
    let catalogue = observation.catalogue();
    catalogue
        .partition_ids()
        .into_iter()
        .map(|id| {
            let Some(group) = catalogue.partition(id).data_groups.first() else {
                return Ok(Partition {
                    antennas: Vec::new(),
                    times: None,
                });
            };
            let grid = observation.grid(id, &group.name)?;
            let mut antennas: Vec<AntennaId> = grid
                .baselines
                .iter()
                .flat_map(|baseline| [baseline.antenna1, baseline.antenna2])
                .collect();
            antennas.sort_unstable();
            antennas.dedup();
            let times = if grid.times_s.is_empty() {
                None
            } else {
                let mut first = f64::INFINITY;
                let mut last = f64::NEG_INFINITY;
                for &time in &grid.times_s {
                    if !time.is_finite() {
                        return Err(request_error("partition grid timestamp is not finite"));
                    }
                    first = first.min(time);
                    last = last.max(time);
                }
                Some(first..=last)
            };
            Ok(Partition { antennas, times })
        })
        .collect()
}

/// The plan that carries nothing, losing the pointing whole for `reason`.
fn lost_whole(table: &str, reason: &str) -> (PointingPlan, Vec<Loss>) {
    let loss = Loss::Table(format!("{table} ({reason})"));
    (PointingPlan::default(), vec![loss])
}

/// The budget left for each read once an MSv2 destination's writer holds
/// `samples` gathered samples of `coefficients` coefficients, refused when
/// none is left. The destination table then holds its rows in memory until
/// it is saved, as MSv2 creation holds every subtable (#950).
fn read_budget(
    samples: usize,
    coefficients: usize,
    budget: usize,
) -> Result<usize, ObservationError> {
    let bytes = gathered_bytes(samples, coefficients);
    budget
        .checked_sub(bytes)
        .filter(|left| *left > 0)
        .ok_or_else(|| {
            request_error(format!(
                "the pointing gathered for the MSv2 holds about {bytes} bytes, beyond the batch \
             budget of {budget}"
            ))
        })
}

/// An MSv4 source: each dataset's pointing whole, read once here to find
/// what the destination cannot hold.
fn msv4(
    observation: &dyn Observation,
    partitions: &[Partition],
    destination: Store,
    budget: usize,
) -> Result<(PointingPlan, Vec<Loss>), ObservationError> {
    let mut reads = Vec::new();
    let mut frames = Vec::new();
    let mut samples = 0_usize;
    let mut coefficients = 0_usize;
    let mut repeated = 0_usize;
    for (index, partition) in partitions.iter().enumerate() {
        let partition_id = u32::try_from(index)
            .map_err(|_| request_error("pointing partition index overflows u32"))?;
        let request = PointingRequest {
            partition: PartitionId(partition_id),
            direction: PointingDirection::Beam,
            antennas: partition.antennas.clone(),
            times: f64::MIN..=f64::MAX,
            budget_bytes: budget,
        };
        let series = match observation.pointing(&request) {
            Ok(series) => series,
            Err(ObservationError::Unsupported { what }) => {
                return Ok(lost_whole("pointing_xds", what));
            }
            Err(error) => return Err(error),
        };
        if series.antennas.is_empty()
            || series.antennas.values().all(|own| own.times_s().is_empty())
        {
            continue;
        }
        if destination == Store::Msv4 {
            // The writer keeps the first sample at each antenna and time.
            // Count on each antenna's sorted series, after removing NaN gaps.
            for own in series.antennas.values() {
                let dups = own
                    .times_s()
                    .windows(2)
                    .filter(|pair| pair[0] == pair[1])
                    .count();
                repeated = repeated
                    .checked_add(dups)
                    .ok_or_else(|| request_error("pointing repeat count overflows usize"))?;
            }
        } else {
            if !frames.contains(&series.frame) {
                frames.push(series.frame);
            }
            for own in series.antennas.values() {
                samples = samples
                    .checked_add(own.times_s().len())
                    .ok_or_else(|| request_error("pointing sample count overflows usize"))?;
                coefficients = coefficients
                    .checked_add(own.coefficients().len())
                    .ok_or_else(|| request_error("pointing coefficient count overflows usize"))?;
            }
        }
        reads.push(request);
    }
    if destination == Store::Msv4 {
        let plan = PointingPlan {
            reads,
            ..PointingPlan::default()
        };
        let losses = repeated_loss(repeated).into_iter().collect();
        return Ok((plan, losses));
    }
    // An MSv4 holds a frame per dataset, an MSv2 one for its `POINTING`.
    if frames.len() > 1 {
        return Ok(lost_whole("pointing_xds", "directions in several frames"));
    }
    if reads.is_empty() || samples == 0 {
        return Ok((PointingPlan::default(), Vec::new()));
    }
    // Each read beside the gathered samples: read again within what they leave.
    let left = read_budget(samples, coefficients, budget)?;
    for read in &mut reads {
        read.budget_bytes = left;
        observation.pointing(read)?;
    }
    let plan = PointingPlan {
        reads,
        gathered: (samples, coefficients),
        peak: budget,
        frame: frames.first().copied(),
        ..PointingPlan::default()
    };
    Ok((plan, Vec::new()))
}

/// An MSv2 source: scan `POINTING` once, then plan its reads.
fn msv2(
    table: &Table,
    partitions: &[Partition],
    destination: Store,
    budget: usize,
) -> Result<(PointingPlan, Vec<Loss>), ObservationError> {
    let scan = pointing_scan::scan(table, partitions, destination)?;
    if let Some(reason) = scan.refused {
        return Ok(lost_whole("POINTING", reason));
    }
    if scan.frames.iter().any(|frames| frames.len() > 1) {
        return Ok(lost_whole("POINTING", "directions in several frames"));
    }
    let mut frames: Vec<_> = scan.frames.iter().flatten().copied().collect();
    frames.sort_by_key(|frame| frame.as_str());
    frames.dedup();
    if destination == Store::Msv2 && frames.len() > 1 {
        return Ok(lost_whole("POINTING", "directions in several frames"));
    }
    if let Some(frame) = frames
        .iter()
        .find(|frame| !msv4_names(**frame))
        .filter(|_| destination == Store::Msv4)
    {
        let reason = format!("directions in {}, which MSv4 does not name", frame.as_str());
        return Ok(lost_whole("POINTING", &reason));
    }
    let losses = losses(table, &scan, destination);
    let plan = match destination {
        Store::Msv4 => PointingPlan {
            reads: partition_reads(&scan, partitions, budget)?,
            ..PointingPlan::default()
        },
        Store::Msv2 => {
            let samples = scan
                .antenna_rows
                .values()
                .try_fold(0usize, |acc, &rows| acc.checked_add(rows))
                .ok_or_else(|| request_error("pointing sample count overflows usize"))?;
            if samples == 0 {
                PointingPlan::default()
            } else {
                let coefficients = samples
                    .checked_mul(2)
                    .and_then(|n| n.checked_mul(scan.most_terms.max(1)))
                    .ok_or_else(|| request_error("pointing coefficient count overflows usize"))?;
                let left = read_budget(samples, coefficients, budget)?;
                let (reads, largest) = antenna_reads(&scan, partitions, left)?;
                let peak = gathered_bytes(samples, coefficients)
                    .checked_add(largest)
                    .ok_or_else(|| request_error("pointing peak byte count overflows usize"))?;
                PointingPlan {
                    frame: (!reads.is_empty())
                        .then(|| frames.first().copied())
                        .flatten(),
                    reads,
                    gathered: (samples, coefficients),
                    peak,
                    ..PointingPlan::default()
                }
            }
        }
    };
    Ok((plan, losses))
}

/// Whether MSv4 names pointing directions in `frame`, which only an MSv4
/// destination asks.
#[cfg(feature = "msv4")]
fn msv4_names(frame: casa_core::measures::direction::DirectionRef) -> bool {
    crate::observation_io::msv4::POINTING_FRAMES
        .iter()
        .any(|(_, known)| *known == frame)
}

/// Without the `msv4` feature nothing is written as MSv4, so nothing asks.
#[cfg(not(feature = "msv4"))]
fn msv4_names(_frame: casa_core::measures::direction::DirectionRef) -> bool {
    true
}

/// An MSv4 destination holds one beam per antenna and time.
fn repeated_loss(repeated: usize) -> Option<Loss> {
    (repeated > 0).then(|| {
        Loss::Table(format!(
            "POINTING rows at the antenna and time of an earlier one ({repeated})"
        ))
    })
}

/// What the reads of an MSv2's `POINTING` do not carry into `destination`.
fn losses(table: &Table, scan: &Scan, destination: Store) -> Vec<Loss> {
    let mut losses = lost_columns(table, destination);
    if destination == Store::Msv4 && scan.most_terms > 1 {
        losses.push(Loss::Table(
            "POINTING polynomial terms (each row's direction at its own time is kept)".to_string(),
        ));
    }
    if destination == Store::Msv4 {
        losses.extend(repeated_loss(scan.repeated));
    }
    if scan.outside > 0 {
        losses.push(Loss::Table(match destination {
            Store::Msv4 => format!(
                "POINTING rows beyond every partition's times and each antenna's nearest either \
                 side ({})",
                scan.outside
            ),
            Store::Msv2 => format!(
                "POINTING rows of antennas no partition names ({})",
                scan.outside
            ),
        }));
    }
    losses
}

/// An MSv4 destination's reads: each partition's antennas over its times,
/// refused when the catalog the read prepares would exceed `budget`.
fn partition_reads(
    scan: &Scan,
    partitions: &[Partition],
    budget: usize,
) -> Result<Vec<PointingRequest>, ObservationError> {
    if scan.within.len() != partitions.len() {
        return Err(request_error(
            "pointing scan partition count does not match partitions",
        ));
    }
    let mut reads = Vec::new();
    for (index, partition) in partitions.iter().enumerate() {
        let Some(times) = partition.times.clone() else {
            continue;
        };
        if partition.antennas.is_empty() {
            continue;
        }
        let partition_id = u32::try_from(index)
            .map_err(|_| request_error("pointing partition index overflows u32"))?;
        let bytes = catalog_peak_bytes(
            scan.within[index],
            partition.antennas.len(),
            scan_rows(budget),
            POLYNOMIAL_TERMS,
        )
        .unwrap_or(usize::MAX);
        if bytes > budget {
            return Err(request_error(format!(
                "reading the pointing of partition {index} needs up to {bytes} bytes, beyond the \
                 batch budget of {budget}"
            )));
        }
        reads.push(PointingRequest {
            partition: PartitionId(partition_id),
            direction: PointingDirection::Beam,
            antennas: partition.antennas.clone(),
            times,
            budget_bytes: budget,
        });
    }
    Ok(reads)
}

/// An MSv2 destination's reads from an MSv2 source: each named antenna's
/// rows once, over every row's time, the antennas in ascending groups each
/// read within `budget`; and the most one read holds. An MSv2's partitions
/// share its `POINTING` and its time system, so a group's read is in any
/// partition naming an antenna.
fn antenna_reads(
    scan: &Scan,
    partitions: &[Partition],
    budget: usize,
) -> Result<(Vec<PointingRequest>, usize), ObservationError> {
    let Some((first, last)) = scan.times else {
        return Ok((Vec::new(), 0));
    };
    if !(first.is_finite() && last.is_finite() && first <= last) {
        return Err(request_error("scanned POINTING time span is invalid"));
    }
    let bytes = |rows: usize, antennas: usize| {
        catalog_peak_bytes(rows, antennas, scan_rows(budget), POLYNOMIAL_TERMS)
            .unwrap_or(usize::MAX)
    };
    let mut reads: Vec<PointingRequest> = Vec::new();
    let (mut held, mut largest) = (0usize, 0usize);
    for (antenna, &rows) in &scan.antenna_rows {
        let grows = reads.last().is_some_and(|read| {
            held.checked_add(rows)
                .zip(read.antennas.len().checked_add(1))
                .is_some_and(|(next_rows, next_ants)| bytes(next_rows, next_ants) <= budget)
        });
        if grows {
            held = held
                .checked_add(rows)
                .ok_or_else(|| request_error("pointing row count overflows usize"))?;
            let read = reads.last_mut().expect("a read");
            read.antennas.push(*antenna);
            largest = largest.max(bytes(held, read.antennas.len()));
            continue;
        }
        let own_bytes = bytes(rows, 1);
        if own_bytes > budget {
            return Err(request_error(format!(
                "reading the pointing of {antenna:?} needs up to {own_bytes} bytes, beyond the \
                 batch budget of {budget}"
            )));
        }
        let partition = partitions
            .iter()
            .position(|partition| partition.antennas.binary_search(antenna).is_ok())
            .ok_or_else(|| {
                request_error(format!(
                    "scanned pointing antenna {antenna:?} is not named by any partition"
                ))
            })?;
        let partition_id = u32::try_from(partition)
            .map_err(|_| request_error("pointing partition index overflows u32"))?;
        held = rows;
        largest = largest.max(own_bytes);
        reads.push(PointingRequest {
            partition: PartitionId(partition_id),
            direction: PointingDirection::Beam,
            antennas: vec![*antenna],
            times: first..=last,
            budget_bytes: budget,
        });
    }
    Ok((reads, largest))
}

/// `POINTING`'s columns the destination does not hold, as one table loss:
/// both hold each row's antenna, time and direction (its polynomial in
/// time and the origin of it), and an MSv2 its interval; MSv4 states no
/// interval and no target.
fn lost_columns(table: &Table, destination: Store) -> Vec<Loss> {
    let mut carried = vec!["ANTENNA_ID", "TIME", "DIRECTION", "NUM_POLY", "TIME_ORIGIN"];
    if destination == Store::Msv2 {
        carried.push("INTERVAL");
    }
    let lost: Vec<String> = table
        .schema()
        .map(|schema| {
            schema
                .columns()
                .iter()
                .map(|column| column.name().to_string())
                .filter(|name| !carried.contains(&name.as_str()))
                .collect()
        })
        .unwrap_or_default();
    if lost.is_empty() {
        Vec::new()
    } else {
        vec![Loss::Table(format!("POINTING {}", lost.join(", ")))]
    }
}

#[cfg(test)]
mod tests {
    use casa_observation::AntennaId;

    use super::{Partition, Scan, antenna_reads, partition_reads};
    use crate::observation_io::msv2::{POLYNOMIAL_TERMS, scan_rows};
    use crate::selected_pointing::catalog_peak_bytes;

    /// Ordinary MSv2 samples fit a tight MSv4 conversion budget without
    /// the rows and indices the A/W imaging query would reserve.
    #[test]
    fn partition_reads_charge_only_ordinary_pointing() {
        let partitions = [Partition {
            antennas: vec![AntennaId(0), AntennaId(1)],
            times: Some(0.0..=100.0),
        }];
        let mut scan = Scan::default();
        scan.within.push(100);
        let reads = partition_reads(&scan, &partitions, 76_000).expect("ordinary pointing fits");
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].antennas, [AntennaId(0), AntennaId(1)]);
        assert!(partition_reads(&scan, &partitions, 60_000).is_err());
    }

    /// An MSv2 destination reads each antenna once, its antennas grouped in
    /// ascending order so that each read's catalog fits the budget, the
    /// group's read in a partition naming its first antenna; an antenna
    /// alone beyond the budget refuses the conversion.
    #[test]
    fn antenna_reads_group_antennas_within_the_budget() {
        let partitions = [
            Partition {
                antennas: vec![AntennaId(0), AntennaId(1)],
                times: Some(0.0..=10.0),
            },
            Partition {
                antennas: vec![AntennaId(1), AntennaId(2)],
                times: Some(0.0..=10.0),
            },
        ];
        let mut scan = Scan::default();
        scan.times = Some((-5.0, 15.0));
        for antenna in 0..3 {
            scan.antenna_rows.insert(AntennaId(antenna), 100);
        }
        let fits = |rows: usize, antennas: usize, budget: usize| {
            catalog_peak_bytes(rows, antennas, scan_rows(budget), POLYNOMIAL_TERMS)
                .is_some_and(|bytes| bytes <= budget)
        };
        let budget = 1 << 20;
        assert!(fits(300, 3, budget));
        let (one_read, largest) = antenna_reads(&scan, &partitions, budget).unwrap();
        assert_eq!(
            largest,
            catalog_peak_bytes(300, 3, scan_rows(budget), POLYNOMIAL_TERMS).unwrap(),
            "the one read holds the most"
        );
        assert_eq!(one_read.len(), 1);
        assert_eq!(
            one_read[0].antennas,
            [AntennaId(0), AntennaId(1), AntennaId(2)]
        );
        assert_eq!(one_read[0].times, -5.0..=15.0);

        // Room for two antennas' rows, not three.
        let tight = (1024..budget)
            .step_by(64)
            .find(|budget| fits(200, 2, *budget) && !fits(300, 3, *budget))
            .expect("a budget for two antennas");
        let (reads, _) = antenna_reads(&scan, &partitions, tight).unwrap();
        let groups: Vec<_> = reads
            .iter()
            .map(|read| (read.partition.0, read.antennas.clone()))
            .collect();
        assert_eq!(
            groups,
            [
                (0, vec![AntennaId(0), AntennaId(1)]),
                (1, vec![AntennaId(2)])
            ]
        );
        assert!(antenna_reads(&scan, &partitions, 1024).is_err());
    }

    #[test]
    fn antenna_reads_and_partition_reads_reject_invalid_spans_and_mismatches() {
        let partitions = [Partition {
            antennas: vec![AntennaId(0)],
            times: Some(0.0..=10.0),
        }];
        // Mismatched scan.within length is rejected rather than panicking.
        assert!(partition_reads(&Scan::default(), &partitions, 1 << 20).is_err());

        // Inverted or non-finite scan.times is rejected.
        for bad_times in [(10.0, 0.0), (f64::NAN, 10.0), (0.0, f64::INFINITY)] {
            let mut scan = Scan::default();
            scan.times = Some(bad_times);
            scan.antenna_rows.insert(AntennaId(0), 1);
            assert!(antenna_reads(&scan, &partitions, 1 << 20).is_err());
        }

        // Scanned antenna absent from partitions returns an error rather than panicking.
        let mut scan = Scan::default();
        scan.times = Some((0.0, 10.0));
        scan.antenna_rows.insert(AntennaId(99), 1);
        assert!(antenna_reads(&scan, &partitions, 1 << 20).is_err());

        // Overflowing coefficients in save_workspace_bytes saturate cleanly.
        let huge = super::PointingPlan {
            gathered: (1, usize::MAX),
            ..super::PointingPlan::default()
        };
        assert_eq!(huge.save_workspace_bytes(), usize::MAX);
    }
}
