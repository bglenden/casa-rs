// SPDX-License-Identifier: LGPL-3.0-or-later
//! Create independently tiled scratch visibilities for untiled DATA.

use std::collections::BTreeMap;

use casa_core::{ArrayValue, PrimitiveType};
use casa_observation::{ObservationError, PartitionEntry, ResolvedTarget};
use casa_tables::streamed_tiled::{
    StreamedTiledShapeColumn, StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType,
    StreamingTiledShapeWriter,
};
use casa_tables::{SelectedReadFootprint, Table, TableWriteLock};
use num_complex::Complex32;

use super::Msv2Observation;
use crate::MeasurementSetArrayShapePlan;
use crate::observation_io::update::{request_error, storage};
use crate::schema::main_table::initial_model_visibility;

const CORRECTED_BATCH_ROWS: usize = 256;

// Bound the variable part of a corrected-data read by the normal MS
// batch target, or one row when a single cell exceeds it. Admission and
// execution use the same largest cell even for interleaved partitions.
fn corrected_batch_rows(row_count: usize, cell_bytes: usize) -> usize {
    let per_row = SelectedReadFootprint::WholeCells
        .staging_bytes_per_row(cell_bytes)
        .unwrap_or(usize::MAX)
        .saturating_add(size_of::<usize>());
    row_count.min((crate::TARGET_BATCH_BYTES / per_row).clamp(1, CORRECTED_BATCH_ROWS))
}

enum Seed {
    Model,
    Corrected { read_workspace: usize },
}

pub(super) struct StandardScratch<'a> {
    column: &'static str,
    observation: &'a Msv2Observation,
    seed: Seed,
    shapes: Vec<MeasurementSetArrayShapePlan>,
    rows: usize,
    mixed: bool,
    writer_bytes: usize,
    writer_layout_bytes: usize,
}

/// The initial model depends only on the correlations and channel count.
/// Corrected visibilities also need a bounded reader for the DATA manager.
fn supports_seed(table: &Table) -> bool {
    table.data_manager_info().iter().any(|manager| {
        matches!(
            manager.dm_type.as_str(),
            "StandardStMan" | "IncrementalStMan" | "StManAipsIO"
        ) && manager.columns.iter().any(|name| name == "DATA")
    })
}

impl<'a> StandardScratch<'a> {
    /// Seed a scratch column in physical row order without cloning DATA's manager.
    pub(super) fn for_target(
        table: &Table,
        observation: &'a Msv2Observation,
        target: &ResolvedTarget,
        created: bool,
    ) -> Result<Option<Self>, ObservationError> {
        let column = match (created, target.variable.as_str()) {
            (true, "MODEL_DATA") => "MODEL_DATA",
            (true, "CORRECTED_DATA") => "CORRECTED_DATA",
            _ => return Ok(None),
        };
        if !supports_seed(table) || !table.can_add_tiled_shape_column(column).map_err(storage)? {
            return Ok(None);
        }
        if column == "CORRECTED_DATA"
            && table
                .schema()
                .and_then(|schema| schema.column("DATA"))
                .and_then(|column| column.data_type())
                != Some(PrimitiveType::Complex32)
        {
            return Err(request_error(
                "cannot seed CORRECTED_DATA from non-Complex32 DATA",
            ));
        }
        let catalogue = observation.catalogue();
        let Some(first) = catalogue.partitions.first() else {
            return Ok(None);
        };
        let rows = table.row_count();
        let mixed = catalogue.partitions.iter().skip(1).any(|entry| {
            cell_shape(entry) != cell_shape(first)
                || (column == "MODEL_DATA" && entry.correlations != first.correlations)
        });
        let shapes = if mixed {
            mixed_shapes(observation, rows)?
        } else {
            let telescope = &catalogue.observations[first.observation.0 as usize].telescope;
            let [correlations, channels] = cell_shape(first);
            vec![MeasurementSetArrayShapePlan::visibility(
                correlations,
                channels,
                rows,
                telescope,
            )]
        };
        let layouts: Vec<_> = shapes.iter().map(layout).collect();
        let (writer_bytes, _) = StreamingTiledShapeWriter::resident_bytes(
            StreamedTiledShapeValueType::Complex32,
            &layouts,
            if layouts.len() == 1 { 1 } else { rows },
        )
        .map_err(storage)?;
        // Leave room for the staging directory suffix and the cube filename.
        let path_bytes = table.path().map_or(0, |path| path.as_os_str().len()) + 64;
        let writer_layout_bytes = StreamingTiledShapeWriter::layout_workspace_bytes(
            StreamedTiledShapeValueType::Complex32,
            &layouts,
            path_bytes,
        )
        .map_err(storage)?;
        let seed = if column == "MODEL_DATA" {
            Seed::Model
        } else {
            Seed::Corrected {
                read_workspace: table
                    .column_accessor("DATA")
                    .map_err(storage)?
                    .checked_array_workspace_bytes()
                    .map_err(storage)?,
            }
        };
        Ok(Some(Self {
            column,
            observation,
            seed,
            shapes,
            rows,
            mixed,
            writer_bytes,
            writer_layout_bytes,
        }))
    }

    pub(super) fn seeding_bytes(&self) -> usize {
        let cell = self.max_samples().saturating_mul(size_of::<Complex32>());
        let extra = match self.seed {
            Seed::Model => cell,
            Seed::Corrected { read_workspace } => {
                let footprint = SelectedReadFootprint::WholeCells;
                let rows = corrected_batch_rows(self.rows, cell);
                let row = footprint.staging_bytes_per_row(cell).unwrap_or(usize::MAX);
                let per_read = footprint.staging_fixed_bytes(cell).unwrap_or(usize::MAX);
                // A fallback packing buffer may survive into the next batch read.
                read_workspace
                    .saturating_add(per_read)
                    .saturating_add(rows.saturating_mul(row.saturating_add(size_of::<usize>())))
                    .saturating_add(cell)
            }
        };
        // Physical row order may alternate between cubes. Account for the
        // index of each row's partition and capacity growth in the writer's
        // three row-map vectors beyond the map length that it charges.
        let order_and_capacity =
            usize::from(self.mixed) + if self.shapes.len() == 1 { 0 } else { 4 };
        self.writer_bytes
            .saturating_add(self.writer_layout_bytes)
            .saturating_add(extra)
            .saturating_add(
                self.rows
                    .saturating_mul(order_and_capacity * size_of::<u32>()),
            )
    }

    pub(super) fn tile_bytes(&self) -> usize {
        self.shapes
            .iter()
            .map(|shape| shape.tile_shape.iter().product::<usize>() * size_of::<Complex32>())
            .max()
            .unwrap_or(0)
    }

    pub(super) fn retained_output_bytes(&self) -> usize {
        let map_entries = if self.shapes.len() == 1 {
            1
        } else {
            self.rows.saturating_mul(2)
        };
        self.writer_layout_bytes
            .saturating_add(map_entries.saturating_mul(3 * size_of::<u32>()))
    }

    /// Mixed row maps can coexist in the open table, during metadata refresh,
    /// and with the header a selected-row save opens for its own write.
    pub(super) fn installed_header_bytes(&self) -> usize {
        if self.shapes.len() == 1 {
            0
        } else {
            self.retained_output_bytes().saturating_mul(4)
        }
    }

    pub(super) fn stored_header_bytes(
        table: &Table,
        observation: &Msv2Observation,
    ) -> Result<usize, ObservationError> {
        if !supports_seed(table) {
            return Ok(0);
        }
        let entries = &observation.catalogue().partitions;
        let Some(first) = entries.first() else {
            return Ok(0);
        };
        if !entries
            .iter()
            .skip(1)
            .any(|entry| cell_shape(entry) != cell_shape(first))
        {
            return Ok(0);
        }
        let path = table
            .path()
            .ok_or_else(|| request_error("MAIN is not on disk"))?;
        let mut bytes = 0usize;
        for manager in table.data_manager_info().iter().filter(|manager| {
            manager.dm_type == "TiledShapeStMan"
                && manager
                    .columns
                    .iter()
                    .any(|name| matches!(name.as_str(), "MODEL_DATA" | "CORRECTED_DATA"))
        }) {
            // MAIN reopen refreshes its headers even when the current batch
            // writes another column. Keep the open and decoded copies charged.
            let header = path.join(format!("table.f{}", manager.seq_nr));
            let size = match std::fs::metadata(header) {
                Ok(metadata) => usize::try_from(metadata.len()).unwrap_or(usize::MAX),
                // New independent scratch columns have separate manager files.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(storage(error)),
            };
            bytes = bytes.saturating_add(size.saturating_mul(8));
        }
        Ok(bytes)
    }

    fn max_samples(&self) -> usize {
        self.shapes
            .iter()
            .map(|shape| shape.cell_shape.iter().product())
            .max()
            .unwrap_or(0)
    }

    pub(super) fn stage(self, table: &Table) -> Result<StagedScratch, ObservationError> {
        let path = table
            .path()
            .ok_or_else(|| request_error("MAIN is not on disk"))?;
        let work = tempfile::Builder::new()
            .prefix(".scratch-column-")
            .tempdir_in(path)
            .map_err(storage)?;
        let big_endian = table
            .stored_endian_format()
            .map_err(storage)?
            .ok_or_else(|| request_error("MAIN byte order is unavailable"))?
            .is_big_endian();
        let row_order = self.row_order()?;
        let entry_for_row = |row| {
            let partition = row_order.as_ref().map_or(0, |order| order[row] as usize);
            &self.observation.catalogue().partitions[partition]
        };
        let mut writer = StreamingTiledShapeWriter::create(
            work.path().join("seed"),
            StreamedTiledShapeValueType::Complex32,
            self.shapes.iter().map(layout).collect(),
            self.writer_bytes,
            big_endian,
        )
        .map_err(storage)?;
        match self.seed {
            Seed::Model => seed_model(self.rows, self.max_samples(), entry_for_row, &mut writer)?,
            Seed::Corrected { .. } => {
                seed_corrected(
                    self.rows,
                    self.max_samples(),
                    table,
                    entry_for_row,
                    &mut writer,
                )?;
            }
        }
        Ok(StagedScratch {
            column: self.column,
            seeded: writer.finish().map_err(storage)?,
            _work: work,
        })
    }

    fn row_order(&self) -> Result<Option<Vec<u32>>, ObservationError> {
        if !self.mixed {
            return Ok(None);
        }
        // Msv2Observation retains read locks on MAIN and its subtables.
        // Scratch writes under the session's MAIN lock keep those row keys.
        let mut order = vec![u32::MAX; self.rows];
        for (index, partition) in self.observation.partitions.iter().enumerate() {
            let index = u32::try_from(index)
                .map_err(|_| request_error("too many scratch column partitions"))?;
            for row in partition
                .grid
                .cells
                .iter()
                .copied()
                .filter(|&row| row != super::index::NO_ROW)
            {
                let slot = order.get_mut(row as usize).ok_or_else(|| {
                    request_error(format!("scratch column grid has invalid MAIN row {row}"))
                })?;
                if *slot != u32::MAX {
                    return Err(request_error(format!(
                        "scratch column grid repeats MAIN row {row}"
                    )));
                }
                *slot = index;
            }
        }
        if order.contains(&u32::MAX) {
            return Err(request_error(
                "not every MAIN row has a scratch column partition",
            ));
        }
        Ok(Some(order))
    }
}

pub(super) struct StagedScratch {
    column: &'static str,
    seeded: StreamedTiledShapeColumn,
    _work: tempfile::TempDir,
}

impl StagedScratch {
    pub(super) fn install(
        self,
        table: &mut Table,
        lock: &mut TableWriteLock,
    ) -> Result<usize, ObservationError> {
        let seeded_rows = if self.column == "MODEL_DATA" {
            self.seeded.row_count()
        } else {
            0
        };
        lock.record_write();
        table
            .prepare_patch()
            .and_then(|patch| {
                patch
                    .using_write_lock(Some(lock))
                    .add_streamed_tiled_shape_column(self.column, self.seeded)
            })
            .map_err(storage)?;
        Ok(seeded_rows)
    }
}

fn cell_shape(entry: &PartitionEntry) -> [usize; 2] {
    [entry.correlations.len(), entry.frequencies_hz.len()]
}

fn mixed_shapes(
    observation: &Msv2Observation,
    rows: usize,
) -> Result<Vec<MeasurementSetArrayShapePlan>, ObservationError> {
    let catalogue = observation.catalogue();
    let mut by_shape = BTreeMap::new();
    for (entry, partition) in catalogue.partitions.iter().zip(&observation.partitions) {
        let shape = by_shape.entry(cell_shape(entry)).or_insert_with(|| {
            let telescope = &catalogue.observations[entry.observation.0 as usize].telescope;
            let [correlations, channels] = cell_shape(entry);
            MeasurementSetArrayShapePlan::visibility(correlations, channels, 0, telescope)
        });
        shape.row_count += partition.grid.rows;
    }
    if by_shape
        .values()
        .map(|shape| shape.row_count)
        .sum::<usize>()
        != rows
    {
        return Err(request_error(
            "not every MAIN row has a scratch column shape",
        ));
    }
    Ok(by_shape.into_values().collect())
}

fn seed_model<'a>(
    row_count: usize,
    max_samples: usize,
    entry_for_row: impl Fn(usize) -> &'a PartitionEntry,
    writer: &mut StreamingTiledShapeWriter,
) -> Result<(), ObservationError> {
    let mut seed = Vec::with_capacity(max_samples);
    let mut previous: Option<&PartitionEntry> = None;
    for row in 0..row_count {
        let entry = entry_for_row(row);
        let shape = cell_shape(entry);
        if !previous
            .is_some_and(|old| cell_shape(old) == shape && old.correlations == entry.correlations)
        {
            seed.clear();
            seed.extend((0..shape[1]).flat_map(|_| {
                entry
                    .correlations
                    .iter()
                    .map(|correlation| initial_model_visibility(correlation.casacore_code()))
            }));
            previous = Some(entry);
        }
        writer.push_complex32_row(&shape, &seed).map_err(storage)?;
    }
    Ok(())
}

fn seed_corrected<'a>(
    row_count: usize,
    max_samples: usize,
    table: &Table,
    entry_for_row: impl Fn(usize) -> &'a PartitionEntry,
    writer: &mut StreamingTiledShapeWriter,
) -> Result<(), ObservationError> {
    let source = table.column_accessor("DATA").map_err(storage)?;
    let batch_rows = corrected_batch_rows(
        row_count,
        max_samples.saturating_mul(size_of::<Complex32>()),
    );
    let mut rows = Vec::with_capacity(batch_rows);
    let mut packed = Vec::new();
    let mut start = 0;
    while start < row_count {
        let shape = cell_shape(entry_for_row(start));
        let limit = start.saturating_add(batch_rows).min(row_count);
        let end = (start + 1..limit)
            .find(|&row| cell_shape(entry_for_row(row)) != shape)
            .unwrap_or(limit);
        rows.clear();
        rows.extend(start..end);
        let cells = source
            .read_checked_array_cells_with_shape(&rows, &shape)
            .map_err(storage)?;
        for (row, cell) in rows.iter().zip(cells) {
            let Some(ArrayValue::Complex32(cell)) = cell else {
                return Err(request_error(format!(
                    "cannot seed CORRECTED_DATA: MAIN DATA row {row} is undefined or not complex"
                )));
            };
            let samples = visibility_samples(&cell, &mut packed, max_samples);
            writer
                .push_complex32_row(&shape, samples)
                .map_err(storage)?;
        }
        start = end;
    }
    Ok(())
}

fn layout(shape: &MeasurementSetArrayShapePlan) -> StreamedTiledShapeCubeLayout {
    StreamedTiledShapeCubeLayout::new(
        shape.cell_shape.clone(),
        shape.row_count,
        shape.tile_shape.clone(),
    )
}

/// The writer expects correlations to vary fastest. Borrow casacore-order
/// cells directly and keep at most one reusable buffer for other layouts.
fn visibility_samples<'a>(
    cell: &'a ndarray::ArrayD<Complex32>,
    packed: &'a mut Vec<Complex32>,
    max_samples: usize,
) -> &'a [Complex32] {
    let channels = cell.t();
    if let Some(samples) = channels.to_slice() {
        return samples;
    }
    packed.clear();
    packed.reserve_exact(max_samples);
    packed.extend(channels.iter().copied());
    packed
}

#[cfg(test)]
mod tests {
    use super::*;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn corrected_batches_respect_row_and_byte_limits() {
        assert_eq!(corrected_batch_rows(0, 1), 0);
        assert_eq!(corrected_batch_rows(3, 256), 3);
        assert_eq!(corrected_batch_rows(500, 256), CORRECTED_BATCH_ROWS);
        assert_eq!(corrected_batch_rows(500, usize::MAX), 1);
        let cell = 4 * 65536 * size_of::<Complex32>();
        let rows = corrected_batch_rows(500, cell);
        let per_row = SelectedReadFootprint::WholeCells
            .staging_bytes_per_row(cell)
            .unwrap()
            + size_of::<usize>();
        assert!(rows * per_row <= crate::TARGET_BATCH_BYTES);
        assert!((rows + 1) * per_row > crate::TARGET_BATCH_BYTES);
    }

    #[test]
    fn visibility_samples_borrow_fortran_order_and_pack_other_layouts() {
        let value = |idx: IxDyn| Complex32::new(idx[0] as f32, idx[1] as f32);
        let stored = ArrayD::from_shape_fn(IxDyn(&[2, 3]).f(), value);
        let ordinary = ArrayD::from_shape_fn(IxDyn(&[2, 3]), value);
        let mut packed = Vec::new();
        let expected = stored.as_slice_memory_order().unwrap();
        let direct = visibility_samples(&stored, &mut packed, 6);
        assert_eq!(direct.as_ptr(), stored.as_ptr());
        assert_eq!(packed.capacity(), 0);
        assert_eq!(visibility_samples(&ordinary, &mut packed, 6), expected);
    }
}
