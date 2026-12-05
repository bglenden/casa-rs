// SPDX-License-Identifier: LGPL-3.0-or-later
//! Create independently tiled scratch visibilities when DATA uses StandardStMan.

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

enum Seed<'a> {
    Model(&'a PartitionEntry),
    Corrected { read_workspace: usize },
}

pub(super) struct StandardScratch<'a> {
    column: &'static str,
    seed: Seed<'a>,
    shape: MeasurementSetArrayShapePlan,
    writer_bytes: usize,
}

impl<'a> StandardScratch<'a> {
    /// A uniform MAIN can seed a scratch column in physical row order
    /// without cloning its storage manager.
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
        if !table.data_manager_info().iter().any(|manager| {
            manager.dm_type == "StandardStMan" && manager.columns.iter().any(|name| name == "DATA")
        }) || !table.can_add_tiled_shape_column(column).map_err(storage)?
        {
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
        if catalogue.partitions.iter().any(|entry| {
            entry.frequencies_hz.len() != first.frequencies_hz.len()
                || entry.correlations != first.correlations
        }) {
            return Ok(None);
        }
        let telescope = &catalogue.observations[first.observation.0 as usize].telescope;
        let shape = MeasurementSetArrayShapePlan::visibility(
            first.correlations.len(),
            first.frequencies_hz.len(),
            table.row_count(),
            telescope,
        );
        let layout = layout(&shape);
        let (writer_bytes, _) = StreamingTiledShapeWriter::resident_bytes(
            StreamedTiledShapeValueType::Complex32,
            &[layout],
            1,
        )
        .map_err(storage)?;
        let seed = if column == "MODEL_DATA" {
            Seed::Model(first)
        } else {
            Seed::Corrected {
                read_workspace: table
                    .column_accessor("DATA")
                    .map_err(storage)?
                    .standard_array_workspace_bytes()
                    .map_err(storage)?,
            }
        };
        Ok(Some(Self {
            column,
            seed,
            shape,
            writer_bytes,
        }))
    }

    pub(super) fn seeding_bytes(&self) -> usize {
        let cell = self.shape.cell_shape.iter().product::<usize>() * size_of::<Complex32>();
        let extra = match self.seed {
            Seed::Model(_) => cell,
            Seed::Corrected { read_workspace } => {
                let footprint = SelectedReadFootprint::WholeCells;
                let rows = self.shape.row_count.min(CORRECTED_BATCH_ROWS);
                let row = footprint.staging_bytes_per_row(cell).unwrap_or(usize::MAX);
                let per_read = footprint.staging_fixed_bytes(cell).unwrap_or(usize::MAX);
                // One row-order packing buffer also survives during the next batch's read.
                read_workspace
                    .saturating_add(per_read)
                    .saturating_add(rows.saturating_mul(row.saturating_add(size_of::<usize>())))
                    .saturating_add(cell)
            }
        };
        self.writer_bytes.saturating_add(extra)
    }

    pub(super) fn tile_bytes(&self) -> usize {
        self.shape.tile_shape.iter().product::<usize>() * size_of::<Complex32>()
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
        let mut writer = StreamingTiledShapeWriter::create(
            work.path().join("seed"),
            StreamedTiledShapeValueType::Complex32,
            vec![layout(&self.shape)],
            self.writer_bytes,
            big_endian,
        )
        .map_err(storage)?;
        match self.seed {
            Seed::Model(entry) => seed_model(&self.shape, entry, &mut writer)?,
            Seed::Corrected { .. } => seed_corrected(&self.shape, table, &mut writer)?,
        }
        Ok(StagedScratch {
            column: self.column,
            seeded: writer.finish().map_err(storage)?,
            _work: work,
        })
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
            .prepare_write()
            .using_write_lock(Some(lock))
            .add_streamed_tiled_shape_column(self.column, self.seeded)
            .map_err(storage)?;
        Ok(seeded_rows)
    }
}

fn seed_model(
    shape: &MeasurementSetArrayShapePlan,
    entry: &PartitionEntry,
    writer: &mut StreamingTiledShapeWriter,
) -> Result<(), ObservationError> {
    let seed: Vec<_> = (0..entry.frequencies_hz.len())
        .flat_map(|_| {
            entry
                .correlations
                .iter()
                .map(|correlation| initial_model_visibility(correlation.casacore_code()))
        })
        .collect();
    for _ in 0..shape.row_count {
        writer
            .push_complex32_row(&shape.cell_shape, &seed)
            .map_err(storage)?;
    }
    Ok(())
}

fn seed_corrected(
    shape: &MeasurementSetArrayShapePlan,
    table: &Table,
    writer: &mut StreamingTiledShapeWriter,
) -> Result<(), ObservationError> {
    let source = table.column_accessor("DATA").map_err(storage)?;
    let [correlations, channels] = shape.cell_shape.as_slice() else {
        unreachable!("visibility cells have two axes");
    };
    let mut rows = Vec::with_capacity(CORRECTED_BATCH_ROWS);
    let mut packed = Vec::with_capacity(correlations * channels);
    for start in (0..shape.row_count).step_by(CORRECTED_BATCH_ROWS) {
        rows.clear();
        rows.extend(start..(start + CORRECTED_BATCH_ROWS).min(shape.row_count));
        let cells = source
            .read_standard_array_cells_with_shape(&rows, &shape.cell_shape)
            .map_err(storage)?;
        for (row, cell) in rows.iter().zip(cells) {
            let Some(ArrayValue::Complex32(cell)) = cell else {
                return Err(request_error(format!(
                    "cannot seed CORRECTED_DATA: MAIN DATA row {row} is undefined or not complex"
                )));
            };
            packed.clear();
            for channel in 0..*channels {
                packed.extend((0..*correlations).map(|correlation| cell[[correlation, channel]]));
            }
            writer
                .push_complex32_row(&shape.cell_shape, &packed)
                .map_err(storage)?;
        }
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
