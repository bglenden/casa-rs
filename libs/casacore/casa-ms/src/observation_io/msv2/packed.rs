// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed access to existing MeasurementSet rows without assembling a grid.

use std::collections::HashMap;
use std::ops::Range;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use super::integrations::Msv2Acquisitions;
use casa_core::Complex32;
use casa_observation::{AntennaId, OrderedBaseline};
use casa_tables::{
    RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, SelectedArray1DCellsMut,
    SelectedArray2DCellsMut, Table, TableError, TableOptions, TableUseLock, TableWriteLock,
};

use crate::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWriteError,
    MeasurementSetWritePlan, MeasurementSetWriteResources, MeasurementSetWriteSession,
    MeasurementSetWriteTelemetry, MsError, SubtableId,
};

/// A batch of existing acquisition rows under the mutation's MAIN lock.
/// The write session retains the inverse mapping to physical MAIN rows.
pub struct Msv2PackedRows<'a> {
    ms: &'a MeasurementSet,
    rows: &'a [usize],
}

impl Msv2PackedRows<'_> {
    /// Row positions within the native archive order. Older algorithms use
    /// these to select raw ranges and to seed their per-acquisition noise.
    #[must_use]
    pub fn acquisition_ordinals(&self) -> Range<usize> {
        let Some(&first) = self.rows.first() else {
            return 0..0;
        };
        first..first.saturating_add(self.rows.len())
    }

    /// Read scalar headers in the batch's acquisition order.
    ///
    /// # Errors
    /// A column is unavailable or its type does not match the destination.
    pub fn read_scalars(
        &self,
        dest: &mut [RequiredScalarColumnDestination<'_>],
    ) -> Result<(), TableError> {
        self.ms
            .main_table()
            .required_scalar_columns_for_rows_into(self.rows, dest)
    }

    /// Read packed UVW triples in the batch's acquisition order.
    ///
    /// # Errors
    /// MAIN's UVW column cannot be read as a Float64 vector.
    pub fn read_uvw(&self, values: &mut Vec<f64>) -> Result<(), TableError> {
        self.ms
            .main_table()
            .column_accessor("UVW")?
            .fill_array_cells_1d_typed_uncached(
                self.rows,
                SelectedArray1DCellsMut::Float64(values),
            )?;
        Ok(())
    }

    /// Read packed flags in `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// MAIN's FLAG column cannot be read with the requested bounds.
    pub fn read_flags(&self, channels: usize, values: &mut Vec<bool>) -> Result<(), TableError> {
        self.read_flags_channel_range(0, channels, values)
    }

    /// Read packed flags for channels `channel_start..channel_start + channels`
    /// in `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// MAIN's FLAG column cannot be read with the requested bounds.
    pub fn read_flags_channel_range(
        &self,
        channel_start: usize,
        channels: usize,
        values: &mut Vec<bool>,
    ) -> Result<(), TableError> {
        self.read_cells(
            "FLAG",
            channel_start,
            channels,
            SelectedArray2DCellsMut::RowChannelBool(values),
        )
    }

    /// Read packed visibility values in `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// The visibility column cannot be read with the requested bounds.
    pub fn read_visibilities(
        &self,
        column: &str,
        channels: usize,
        values: &mut Vec<Complex32>,
    ) -> Result<(), TableError> {
        self.read_visibilities_channel_range(column, 0, channels, values)
    }

    /// Read packed visibility values for channels
    /// `channel_start..channel_start + channels` in
    /// `[row][channel][correlation]` order.
    ///
    /// # Errors
    /// The visibility column cannot be read with the requested bounds.
    pub fn read_visibilities_channel_range(
        &self,
        column: &str,
        channel_start: usize,
        channels: usize,
        values: &mut Vec<Complex32>,
    ) -> Result<(), TableError> {
        self.read_cells(
            column,
            channel_start,
            channels,
            SelectedArray2DCellsMut::RowChannelComplex32(values),
        )
    }

    fn read_cells(
        &self,
        column: &str,
        channel_start: usize,
        channels: usize,
        values: SelectedArray2DCellsMut<'_>,
    ) -> Result<(), TableError> {
        self.ms
            .main_table()
            .column_accessor(column)?
            .fill_array_cells_2d_channel_range_typed_uncached(
                self.rows,
                channel_start,
                channels,
                values,
            )?;
        Ok(())
    }
}

/// Identity of MAIN when the caller read its scan and layout metadata.
#[derive(Debug)]
pub struct Msv2PackedGeneration {
    main: TableGeneration,
    subtables: Vec<(SubtableId, TableGeneration)>,
}

/// Read view of the FEED and STATE metadata used to plan an existing
/// simulator append. Its leases also cover the physical MAIN rows.
pub struct Msv2AppendMetadata {
    ms: MeasurementSet,
    _guards: Vec<TableUseLock>,
}

impl Msv2AppendMetadata {
    /// The MeasurementSet backed by these held metadata tables.
    pub fn measurement_set(&self) -> &MeasurementSet {
        &self.ms
    }
}

#[derive(Debug)]
struct TableGeneration {
    path: std::path::PathBuf,
    #[cfg(unix)]
    directory: std::fs::File,
    counter: Option<u32>,
}

impl TableGeneration {
    fn capture(path: &Path) -> Result<Self, Msv2PackedError> {
        let mut generation = Self::capture_at(path, None)?;
        let counter = TableWriteLock::read_modify_counter(path)?;
        generation.counter = counter;
        if !generation.matches(path, counter)? {
            return Err(Msv2PackedError::Changed);
        }
        Ok(generation)
    }

    fn capture_at(path: &Path, counter: Option<u32>) -> Result<Self, Msv2PackedError> {
        Ok(Self {
            path: path.to_path_buf(),
            #[cfg(unix)]
            directory: casa_tables::publication::open_directory_identity(path)?,
            counter,
        })
    }

    fn matches(&self, path: &Path, counter: Option<u32>) -> Result<bool, Msv2PackedError> {
        #[cfg(unix)]
        {
            let captured = self.directory.metadata()?;
            let current = std::fs::metadata(path)?;
            if (captured.dev(), captured.ino()) != (current.dev(), current.ino()) {
                return Ok(false);
            }
        }
        #[cfg(not(unix))]
        let _ = path;
        Ok(self.counter == counter)
    }
}

impl Msv2PackedGeneration {
    /// Capture the source directory and published casacore write generation.
    ///
    /// # Errors
    /// The directory or synchronization state cannot be read.
    pub fn capture(path: &Path) -> Result<Self, Msv2PackedError> {
        Ok(Self {
            main: TableGeneration::capture(path)?,
            subtables: Vec::new(),
        })
    }

    /// Retain the identities of the subtables that describe the stored
    /// antenna/field positions, channel axes and correlation products.
    /// Call before decoding those descriptors from `ms`.
    ///
    /// # Errors
    /// Any required subtable is missing or its directory or synchronization
    /// state is unreadable.
    pub fn with_prediction_geometry(
        mut self,
        ms: &MeasurementSet,
    ) -> Result<Self, Msv2PackedError> {
        // Same order as MAIN's canonical subtable acquisition order.
        let mut captured = Vec::new();
        for &id in SubtableId::ALL_REQUIRED {
            if !matches!(
                id,
                SubtableId::Antenna
                    | SubtableId::DataDescription
                    | SubtableId::Field
                    | SubtableId::Observation
                    | SubtableId::Polarization
                    | SubtableId::SpectralWindow
            ) {
                continue;
            }
            let path = ms
                .subtable(id)
                .and_then(Table::path)
                .ok_or(Msv2PackedError::GeometryChanged(id))?;
            let generation = TableGeneration::capture(path).map_err(|error| match error {
                Msv2PackedError::Changed => Msv2PackedError::GeometryChanged(id),
                other => other,
            })?;
            captured.push((id, generation));
        }
        // Preserve any previously tracked subtables (e.g. Feed/State) without
        // duplicating entries already captured above.
        for (id, existing) in self.subtables {
            if !captured.iter().any(|(seen, _)| *seen == id) {
                captured.push((id, existing));
            }
        }
        self.subtables = captured;
        Ok(self)
    }

    /// Hold MAIN and the append's FEED and STATE before opening their
    /// descriptors, and retain the generation of the exact geometry read.
    ///
    /// # Errors
    /// MAIN changed since openfromms, or a required table cannot be held.
    pub fn open_append_metadata(
        path: &Path,
        generation: Option<&mut Self>,
    ) -> Result<Msv2AppendMetadata, Msv2PackedError> {
        let main = TableUseLock::hold_read(path)?;
        if !main.matches_directory(path) {
            return Err(Msv2PackedError::Changed);
        }
        if let Some(generation) = generation.as_ref()
            && !generation.main.matches(path, main.modify_counter(path)?)?
        {
            return Err(Msv2PackedError::Changed);
        }
        let table = Table::open(TableOptions::new(path))?;
        let mut links = HashMap::new();
        let mut snapshots = Vec::new();
        let mut guards = vec![main];
        for id in [SubtableId::Feed, SubtableId::State] {
            let subtable = crate::ms::subtable_path_from_main(&table, path, id)
                .ok_or(Msv2PackedError::GeometryChanged(id))?;
            let held = TableUseLock::hold_read(&subtable)?;
            if !held.matches_directory(&subtable) {
                return Err(Msv2PackedError::GeometryChanged(id));
            }
            let snapshot = TableGeneration::capture_at(&subtable, held.modify_counter(&subtable)?)?;
            links.insert(id, subtable);
            snapshots.push((id, snapshot));
            guards.push(held);
        }
        let ms = MeasurementSet::with_open_main(table, path.to_path_buf(), &links)?;
        if !guards[0].matches_directory(path) {
            return Err(Msv2PackedError::Changed);
        }
        if let Some(generation) = generation.as_ref()
            && !generation
                .main
                .matches(path, guards[0].modify_counter(path)?)?
        {
            return Err(Msv2PackedError::Changed);
        }
        for ((id, snapshot), guard) in snapshots.iter().zip(&guards[1..]) {
            let counter = guard.modify_counter(&snapshot.path)?;
            if !guard.matches_directory(&snapshot.path)
                || !snapshot.matches(&snapshot.path, counter)?
            {
                return Err(Msv2PackedError::GeometryChanged(*id));
            }
            if let Some(generation) = generation.as_ref()
                && let Some((_, prior)) = generation
                    .subtables
                    .iter()
                    .find(|(tracked, _)| tracked == id)
                && (!guard.matches_directory(&prior.path)
                    || !prior.matches(&snapshot.path, counter)?)
            {
                return Err(Msv2PackedError::GeometryChanged(*id));
            }
        }
        if let Some(generation) = generation {
            for (id, snapshot) in snapshots {
                if !generation
                    .subtables
                    .iter()
                    .any(|(tracked, _)| *tracked == id)
                {
                    generation.subtables.push((id, snapshot));
                }
            }
        }
        Ok(Msv2AppendMetadata {
            ms,
            _guards: guards,
        })
    }

    pub(in crate::observation_io) fn lock_main(
        lock: &TableWriteLock,
        rows: usize,
        generation: Option<&Self>,
    ) -> Result<(Table, Vec<TableUseLock>), Msv2PackedError> {
        let path = lock.path();
        if !lock.matches_table_path(path) {
            return Err(Msv2PackedError::Changed);
        }
        if let Some(generation) = generation
            && !generation.main.matches(path, lock.modify_counter()?)?
        {
            return Err(Msv2PackedError::Changed);
        }
        let main = Table::open(TableOptions::new(path))?;
        if !lock.matches_table_path(path) {
            return Err(Msv2PackedError::Changed);
        }
        if main.row_count() != rows {
            return Err(Msv2PackedError::RowCount {
                observed: main.row_count(),
                expected: rows,
            });
        }
        let geometry = generation.map_or_else(
            || Ok(Vec::new()),
            |snapshot| snapshot.hold_geometry(&main, path),
        )?;
        Ok((main, geometry))
    }

    fn hold_geometry(
        &self,
        main: &Table,
        path: &Path,
    ) -> Result<Vec<TableUseLock>, Msv2PackedError> {
        self.subtables
            .iter()
            .map(|(id, generation)| {
                let current = crate::ms::subtable_path_from_main(main, path, *id)
                    .ok_or(Msv2PackedError::GeometryChanged(*id))?;
                let guard = TableUseLock::hold_read(&current)?;
                if !guard.matches_directory(&current)
                    || !guard.matches_directory(&generation.path)
                    || !generation.matches(&current, guard.modify_counter(&current)?)?
                {
                    return Err(Msv2PackedError::GeometryChanged(*id));
                }
                Ok(guard)
            })
            .collect()
    }
}

/// A packed MAIN patch could not bind its original storage generation.
#[derive(Debug, thiserror::Error)]
pub enum Msv2PackedError {
    /// Opening or reading the directory identity failed.
    #[error("MAIN directory identity: {0}")]
    Identity(#[from] std::io::Error),
    /// Taking the lock or opening MAIN failed.
    #[error("MAIN table: {0}")]
    Main(#[from] TableError),
    /// Constructing the update handle on the locked MAIN failed.
    #[error("open MAIN for update: {0}")]
    MeasurementSet(#[from] MsError),
    /// The lock and the scan metadata refer to different generations.
    #[error("MAIN changed since the stored scans were read")]
    Changed,
    /// A table describing the selected visibility operation's geometry changed.
    #[error("{0:?} changed since the stored prediction geometry was read")]
    GeometryChanged(SubtableId),
    /// The old scan layout refers to a different number of acquisitions.
    #[error("MAIN has {observed} rows, where openfromms read {expected}")]
    RowCount {
        /// Number of rows under the lock.
        observed: usize,
        /// Number of rows originally read by the caller.
        expected: usize,
    },
}

/// The coordinates and existing visibilities of one packed acquisition batch.
/// The inverse row mapping stays behind the adapter.
pub struct Msv2VisibilityBatch<'a> {
    /// Acquisition offset within this selected span.
    pub offset: usize,
    /// Acquisition ordinal used by row-seeded noise.
    pub first_acquisition: u64,
    /// UVW triples in metres and acquisition order.
    pub uvw_m: &'a [[f64; 3]],
    /// Epoch seconds in acquisition order, empty when the model is untimed.
    pub time_s: &'a [f64],
    /// Integration exposure in seconds, present when both `noise_antennas`
    /// and `timed` are set (Tsys noise).
    pub exposure_s: &'a [f64],
    /// Physical antenna pairs in acquisition order, present for thermal noise.
    pub baselines: &'a [OrderedBaseline],
    /// Existing base visibility values for incremental operations.
    pub stored: Option<&'a [Complex32]>,
}

/// Shape and roles of a selected visibility update.
#[derive(Clone, Copy)]
pub struct Msv2VisibilityLayout {
    /// Cell axes in native `[correlation, channel]` order.
    pub cell: (usize, usize),
    /// Read existing base visibility values.
    pub incremental: bool,
    /// Read the acquisition epoch coordinates.
    pub timed: bool,
    /// Read antenna pairs for thermal noise to distinguish autos and crosses.
    /// The value is the number of antennas in the held catalogue.
    pub noise_antennas: Option<usize>,
    /// Update an existing corrected visibility group.
    pub corrected: bool,
    /// Update an existing model visibility group to unity.
    pub model: bool,
}

impl Msv2VisibilityLayout {
    fn columns(self) -> impl Iterator<Item = &'static str> {
        [
            ("DATA", true),
            ("CORRECTED_DATA", self.corrected),
            ("MODEL_DATA", self.model),
        ]
        .into_iter()
        .filter_map(|(column, present)| present.then_some(column))
    }
}

/// A held MAIN generation for packed read-modify-write operations.
/// Batches and their writes share the same locked MeasurementSet.
pub struct Msv2PackedPatch {
    ms: MeasurementSet,
    lock: TableWriteLock,
    _geometry: Vec<TableUseLock>,
}

impl Msv2PackedPatch {
    /// Bytes for the MAIN descriptor and storage managers opened by a patch.
    #[must_use]
    pub fn opening_bytes(path: &Path) -> usize {
        super::held::table_opening_bytes(path)
    }

    /// Open an existing MeasurementSet's MAIN under its write lock.
    ///
    /// # Errors
    /// MAIN cannot be held or opened, has changed generation, or has a
    /// different row count.
    pub fn open(
        path: &Path,
        rows: usize,
        generation: Option<&Msv2PackedGeneration>,
    ) -> Result<Self, Msv2PackedError> {
        let lock = TableWriteLock::acquire(path, 1)?;
        let (main, geometry) = Msv2PackedGeneration::lock_main(&lock, rows, generation)?;
        // Update access consumes only MAIN. Keep the existing subtable links
        // in the descriptor without opening any of their tables again.
        let ms = MeasurementSet::with_open_main(main, path.to_path_buf(), &HashMap::new())?;
        Ok(Self {
            ms,
            lock,
            _geometry: geometry,
        })
    }

    /// Stored tile shape `[correlation, channel, row]` of MAIN `column`, if tiled.
    ///
    /// # Errors
    /// Inspecting the table descriptor or data manager header fails.
    pub fn column_tile_shape(&self, column: &str) -> Result<Option<Vec<usize>>, TableError> {
        self.ms.main_table().array_column_tile_shape(column)
    }

    /// Single-tile buffer size in bytes for MAIN `column`, if tiled.
    ///
    /// # Errors
    /// Inspecting the table descriptor or data manager header fails.
    pub fn column_tile_bytes(&self, column: &str) -> Result<Option<usize>, TableError> {
        self.ms.main_table().array_column_tile_bytes(column)
    }

    /// Plan a bounded mutation of a selection whose native inverse is owned
    /// by the adapter. The caller has already reserved the span's indices.
    ///
    /// # Errors
    /// The selected rows or the destination's batch budget are invalid.
    pub fn plan_visibilities(
        &self,
        rows: &Msv2Acquisitions,
        layout: Msv2VisibilityLayout,
        available_bytes: usize,
    ) -> Result<MeasurementSetWritePlan, MeasurementSetWriteError> {
        let (correlations, channels) = layout.cell;
        let bytes_per_row = correlations
            .checked_mul(channels)
            .and_then(|elems| elems.checked_mul(size_of::<Complex32>()))
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(
                    "visibility cell byte size overflows usize".to_string(),
                )
            })?;
        let mut tiled_column_buffer_bytes = 0usize;
        let columns = layout
            .columns()
            .map(|column| {
                let tile_shape = self.column_tile_shape(column).ok().flatten();
                if let Some(tile_bytes) = self.column_tile_bytes(column).ok().flatten() {
                    tiled_column_buffer_bytes = tiled_column_buffer_bytes.max(tile_bytes);
                }
                MeasurementSetWriteColumnPlan {
                    name: column.into(),
                    bytes_per_row,
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape,
                    create_source_column: None,
                }
            })
            .collect();
        MeasurementSetWritePlan::selected_row_mutation(
            rows.0.clone().collect(),
            columns,
            MeasurementSetWriteResources {
                available_bytes,
                maximum_live_batches: 1,
                tiled_column_buffer_bytes,
            },
        )
    }

    /// Update the exact acquisitions of a visibility plan with packed
    /// domain coordinates. The callback writes base values in the buffer's
    /// `[acquisition][channel][correlation]` order. The adapter binds and
    /// maintains the matching corrected and model values when present.
    ///
    /// # Errors
    /// A batch cannot be read, processed or written. Earlier batches remain
    /// published according to the selected mutation's guarantees.
    pub fn apply_visibilities<E>(
        &mut self,
        plan: MeasurementSetWritePlan,
        layout: Msv2VisibilityLayout,
        error: impl Fn(MeasurementSetWriteError) -> E,
        mut process: impl FnMut(Msv2VisibilityBatch<'_>, &mut [Complex32]) -> Result<(), E>,
    ) -> Result<MeasurementSetWriteTelemetry, E> {
        let mut scratch = VisibilityScratch::default();
        self.apply(plan, &error, |native| {
            scratch.read(&native, layout).map_err(&error)?;
            let batch = Msv2VisibilityBatch {
                offset: scratch.offset,
                first_acquisition: native.rows[0] as u64,
                uvw_m: scratch.uvw.as_chunks::<3>().0,
                time_s: &scratch.time,
                exposure_s: &scratch.exposure,
                baselines: &scratch.baselines,
                stored: layout.incremental.then_some(scratch.stored.as_slice()),
            };
            process(batch, &mut scratch.predicted)?;
            let rows = native.rows.len();
            scratch.offset += rows;
            let predicted = std::mem::take(&mut scratch.predicted);
            Ok(visibility_cells(predicted, rows, layout))
        })
    }

    /// Read and replace the same native rows under the retained MAIN lock.
    /// Each batch uses the exact row set validated by the selected mutation
    /// plan. The caller returns only replacement columns in batch order.
    ///
    /// # Errors
    /// A batch cannot be read, processed or written, or the plan contains
    /// nonconsecutive rows. Earlier successful batches remain published.
    pub fn apply<E>(
        &mut self,
        plan: MeasurementSetWritePlan,
        error: impl Fn(MeasurementSetWriteError) -> E,
        mut process: impl FnMut(Msv2PackedRows<'_>) -> Result<Vec<MeasurementSetMutationColumnBatch>, E>,
    ) -> Result<MeasurementSetWriteTelemetry, E> {
        if plan
            .selected_rows()
            .windows(2)
            .any(|pair| pair[0].checked_add(1) != Some(pair[1]))
        {
            return Err(error(MeasurementSetWriteError::InvalidPlan(
                "packed mutation needs consecutive acquisition rows".to_string(),
            )));
        }
        let (_, telemetry) = MeasurementSetWriteSession::mutate_selected_rows(
            &mut self.ms,
            plan,
            Some(&mut self.lock),
            &error,
            |writer, ms| {
                loop {
                    let rows = writer.next_mutation_rows().map_err(&error)?;
                    if rows.is_empty() {
                        return Ok(());
                    }
                    let columns = process(Msv2PackedRows { ms, rows })?;
                    let batch = MeasurementSetMutationBatch {
                        row_indices: rows.to_vec(),
                        columns,
                    };
                    writer.write_mutation_batch(ms, batch).map_err(&error)?;
                }
            },
        )?;
        Ok(telemetry)
    }

    /// View `rows` under MAIN's retained lock for batched column and
    /// channel-range reads.
    #[must_use]
    pub fn rows_view<'a>(&'a self, rows: &'a [usize]) -> Msv2PackedRows<'a> {
        Msv2PackedRows { ms: &self.ms, rows }
    }

    /// Directly patch a contiguous 2-D channel window in a single-column tiled
    /// `Complex32` MAIN column (`DATA`, `CORRECTED_DATA`, or `MODEL_DATA`) under
    /// MAIN's retained lock.
    ///
    /// Returns `Ok(false)` when the column storage cannot be patched directly.
    ///
    /// # Errors
    /// Validation or tiled storage I/O fails.
    pub fn patch_complex32_window(
        &mut self,
        column: &str,
        patch: &casa_tables::TiledComplex32WindowPatch<'_>,
    ) -> Result<bool, TableError> {
        let applied = self
            .ms
            .main_table_mut()
            .prepare_patch()?
            .using_write_lock(Some(&self.lock))
            .patch_tiled_complex32_window(column, patch)?;
        if applied {
            self.lock.record_write();
        }
        Ok(applied)
    }

    /// Release MAIN's lock after the last packed mutation.
    ///
    /// # Errors
    /// Publication of the lock's synchronization state fails.
    pub fn finish(self) -> Result<(), TableError> {
        self.lock.release()
    }
}

#[derive(Default)]
struct VisibilityScratch {
    offset: usize,
    uvw: Vec<f64>,
    time: Vec<f64>,
    exposure: Vec<f64>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    baselines: Vec<OrderedBaseline>,
    stored: Vec<Complex32>,
    predicted: Vec<Complex32>,
}

impl VisibilityScratch {
    fn read(
        &mut self,
        rows: &Msv2PackedRows<'_>,
        layout: Msv2VisibilityLayout,
    ) -> Result<(), MeasurementSetWriteError> {
        let (corr, chan) = layout.cell;
        let elements = rows
            .rows
            .len()
            .checked_mul(corr)
            .and_then(|count| count.checked_mul(chan))
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(
                    "visibility batch element count overflows usize".to_string(),
                )
            })?;
        self.uvw.clear();
        self.time.clear();
        self.exposure.clear();
        self.stored.clear();
        let error = |error: TableError| MeasurementSetWriteError::Column(error.to_string());
        rows.read_uvw(&mut self.uvw).map_err(error)?;
        let (uvw, remainder) = self.uvw.as_chunks::<3>();
        if !remainder.is_empty() || uvw.len() != rows.rows.len() {
            return Err(MeasurementSetWriteError::Column(
                "UVW must contain one triple per acquisition".into(),
            ));
        }
        if let Some(antennas) = layout.noise_antennas {
            self.read_thermal_geometry(rows, antennas, layout.timed)?;
        } else if layout.timed {
            rows.read_scalars(&mut [RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(&mut self.time),
            )])
            .map_err(error)?;
            if self.time.len() != rows.rows.len() {
                return Err(MeasurementSetWriteError::Column(
                    "TIME row count disagrees with selected acquisitions".into(),
                ));
            }
        }
        if layout.incremental {
            rows.read_visibilities("DATA", chan, &mut self.stored)
                .map_err(error)?;
            if self.stored.len() != elements {
                return Err(MeasurementSetWriteError::Column(
                    "DATA cells do not match the selected spectral and correlation axes".into(),
                ));
            }
        }
        self.predicted.clear();
        self.predicted.resize(elements, Complex32::new(0., 0.));
        Ok(())
    }

    fn read_thermal_geometry(
        &mut self,
        rows: &Msv2PackedRows<'_>,
        antennas: usize,
        timed: bool,
    ) -> Result<(), MeasurementSetWriteError> {
        self.antenna1.clear();
        self.antenna2.clear();
        self.exposure.clear();
        self.baselines.clear();
        let error = |error: TableError| MeasurementSetWriteError::Column(error.to_string());
        let mut pairs = [
            RequiredScalarColumnDestination::new(
                "ANTENNA1",
                RequiredScalarColumnValuesMut::Int32(&mut self.antenna1),
            ),
            RequiredScalarColumnDestination::new(
                "ANTENNA2",
                RequiredScalarColumnValuesMut::Int32(&mut self.antenna2),
            ),
        ];
        if timed {
            let [first, second] = pairs;
            rows.read_scalars(&mut [
                first,
                second,
                RequiredScalarColumnDestination::new(
                    "TIME",
                    RequiredScalarColumnValuesMut::Float64(&mut self.time),
                ),
                RequiredScalarColumnDestination::new(
                    "EXPOSURE",
                    RequiredScalarColumnValuesMut::Float64(&mut self.exposure),
                ),
            ])
            .map_err(error)?;
        } else {
            rows.read_scalars(&mut pairs).map_err(error)?;
        }
        let expected = rows.rows.len();
        if self.antenna1.len() != expected
            || self.antenna2.len() != expected
            || (timed && (self.time.len() != expected || self.exposure.len() != expected))
        {
            return Err(MeasurementSetWriteError::Column(
                "thermal geometry scalar count disagrees with selected acquisitions".into(),
            ));
        }
        let antenna = |value: i32| {
            u32::try_from(value)
                .ok()
                .filter(|&antenna| (antenna as usize) < antennas)
                .map(AntennaId)
                .ok_or_else(|| {
                    MeasurementSetWriteError::Column(format!(
                        "MAIN names antenna {value}, which ANTENNA does not have"
                    ))
                })
        };
        self.baselines.reserve_exact(expected);
        for (&first, &second) in self.antenna1.iter().zip(&self.antenna2) {
            self.baselines.push(OrderedBaseline {
                antenna1: antenna(first)?,
                antenna2: antenna(second)?,
            });
        }
        Ok(())
    }
}

fn visibility_cells(
    values: Vec<Complex32>,
    rows: usize,
    layout: Msv2VisibilityLayout,
) -> Vec<MeasurementSetMutationColumnBatch> {
    let (correlations, channels) = layout.cell;
    let cell_shape = [correlations, channels];
    let shared = Arc::new(values);
    let mut columns =
        Vec::with_capacity(1 + usize::from(layout.corrected) + usize::from(layout.model));
    columns.push(MeasurementSetMutationColumnBatch {
        name: "DATA".into(),
        values: MeasurementSetMutationColumnValues::Complex32Grid {
            cell_shape,
            values: Arc::clone(&shared),
        },
    });
    if layout.corrected {
        columns.push(MeasurementSetMutationColumnBatch {
            name: "CORRECTED_DATA".into(),
            values: MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape,
                values: shared,
            },
        });
    }
    if layout.model {
        columns.push(MeasurementSetMutationColumnBatch {
            name: "MODEL_DATA".into(),
            values: MeasurementSetMutationColumnValues::Complex32Constant {
                cell_shape,
                value: Complex32::new(1., 0.),
                row_count: rows,
            },
        });
    }
    columns
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_simulation::synthetic::{
        ObservationRequest, generate_unflagged, tutorial_vla_a_antennas,
    };
    use tempfile::tempdir;

    #[test]
    fn packed_plan_visibilities_aligns_to_data_tiles_and_charges_tile_buffer() {
        let root = tempdir().expect("tempdir");
        let path = root.path().join("packed_plan.ms");
        let mut request = ObservationRequest::vla_ppdisk(
            root.path().join("unused.fits"),
            &path,
            tutorial_vla_a_antennas(),
        );
        request.duration_seconds = 12.0;
        request.integration_seconds = 1.0;
        request.spectral_windows[0].channel_count = 64;
        request.predict_model = false;
        generate_unflagged(&request).expect("generate MS");

        let rows = MeasurementSet::open(&path).expect("open").row_count();
        let packed = Msv2PackedPatch::open(&path, rows, None).expect("open packed");
        let tile_shape = packed
            .column_tile_shape("DATA")
            .expect("tile shape")
            .expect("DATA is tiled");
        let tile_bytes = packed
            .column_tile_bytes("DATA")
            .expect("tile bytes")
            .expect("DATA tile bytes");
        let tile_rows = tile_shape[2];
        assert!(rows > tile_rows, "need > 1 tile row for alignment check");

        let layout = Msv2VisibilityLayout {
            cell: (tile_shape[0], tile_shape[1]),
            incremental: false,
            timed: false,
            noise_antennas: None,
            corrected: false,
            model: false,
        };
        let row_bytes = tile_shape[0] * tile_shape[1] * size_of::<Complex32>();
        let budget = tile_bytes + (tile_rows + 3) * row_bytes;
        let plan = packed
            .plan_visibilities(&Msv2Acquisitions(0..rows), layout, budget)
            .expect("plan_visibilities");
        assert_eq!(plan.tiled_column_buffer_bytes(), tile_bytes);
        assert_eq!(plan.batch_rows(), tile_rows);
        assert!(plan.maximum_resident_bytes() <= budget);
    }

    #[test]
    fn packed_rows_empty_view_and_overflow_guards_do_not_panic() {
        let root = tempdir().expect("tempdir");
        let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).expect("archive"),
        ))
        .unpack(root.path())
        .expect("unpack");
        let path = root.path().join("ms_trial.ms");
        let rows = MeasurementSet::open(&path).expect("open").row_count();
        let mut packed = Msv2PackedPatch::open(&path, rows, None).expect("open packed");

        // Empty rows_view must not panic in acquisition_ordinals.
        assert_eq!(packed.rows_view(&[]).acquisition_ordinals(), 0..0);

        // Overflowing cell dimensions must return Err(InvalidPlan) instead of panicking.
        let overflow_layout = Msv2VisibilityLayout {
            cell: (usize::MAX, 2),
            incremental: false,
            timed: false,
            noise_antennas: None,
            corrected: false,
            model: false,
        };
        assert!(matches!(
            packed.plan_visibilities(&Msv2Acquisitions(0..1), overflow_layout, 1 << 20),
            Err(MeasurementSetWriteError::InvalidPlan(_))
        ));

        // Non-consecutive rows including usize::MAX must return InvalidPlan without overflow panic.
        let non_consec = MeasurementSetWritePlan::selected_row_mutation(
            vec![usize::MAX, 0],
            vec![MeasurementSetWriteColumnPlan {
                name: "DATA".into(),
                bytes_per_row: 16,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources {
                available_bytes: 1 << 20,
                maximum_live_batches: 1,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("plan");
        let err = packed
            .apply(non_consec, |e| e, |_| Ok(Vec::new()))
            .expect_err("usize::MAX -> 0 is not consecutive");
        assert!(matches!(err, MeasurementSetWriteError::InvalidPlan(_)));
    }

    #[cfg(unix)]
    #[test]
    fn open_append_metadata_deduplicates_and_detects_subtable_change() {
        let root = tempdir().expect("tempdir");
        let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).expect("archive"),
        ))
        .unpack(root.path())
        .expect("unpack");
        let path = root.path().join("ms_trial.ms");

        let ms = MeasurementSet::open(&path).expect("open");
        let mut generation = Msv2PackedGeneration::capture(&path)
            .expect("capture")
            .with_prediction_geometry(&ms)
            .expect("geometry");
        drop(ms);
        let initial_len = generation.subtables.len();
        assert_eq!(initial_len, 6);

        {
            let _held1 = Msv2PackedGeneration::open_append_metadata(&path, Some(&mut generation))
                .expect("first open_append_metadata");
        }
        assert_eq!(
            generation.subtables.len(),
            initial_len + 2,
            "first call tracks Feed and State"
        );
        {
            let _held2 = Msv2PackedGeneration::open_append_metadata(&path, Some(&mut generation))
                .expect("second open_append_metadata");
        }
        assert_eq!(
            generation.subtables.len(),
            initial_len + 2,
            "repeated call must not duplicate Feed/State snapshots"
        );

        // Mutate STATE on disk so its modify counter changes; a subsequent call must fail.
        let state_path = path.join("STATE");
        let mut state_lock = TableWriteLock::acquire(&state_path, 1).expect("lock STATE");
        state_lock.record_write();
        state_lock.release().expect("release STATE");
        let err = match Msv2PackedGeneration::open_append_metadata(&path, Some(&mut generation)) {
            Ok(_) => panic!("changed STATE must be detected"),
            Err(err) => err,
        };
        assert!(
            matches!(err, Msv2PackedError::GeometryChanged(SubtableId::State)),
            "expected GeometryChanged(State), got {err:?}"
        );
    }
}
