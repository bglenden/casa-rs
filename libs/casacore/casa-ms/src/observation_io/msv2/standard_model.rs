// SPDX-License-Identifier: LGPL-3.0-or-later
//! Create an independently tiled MODEL_DATA when DATA uses StandardStMan.

use casa_observation::{ObservationError, PartitionEntry, ResolvedTarget};
use casa_tables::streamed_tiled::{
    StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType, StreamingTiledShapeWriter,
};
use casa_tables::{Table, TableWriteLock};
use num_complex::Complex32;

use super::Msv2Observation;
use crate::MeasurementSetArrayShapePlan;
use crate::observation_io::update::{request_error, storage};
use crate::schema::main_table::initial_model_visibility;

pub(super) struct StandardModel<'a> {
    entry: &'a PartitionEntry,
    shape: MeasurementSetArrayShapePlan,
    writer_bytes: usize,
}

impl<'a> StandardModel<'a> {
    /// A uniform MAIN can seed its new model in physical row order using
    /// one visibility shape and correlation order, without reading DATA or
    /// copying its storage manager. Other layouts keep the usual rule.
    pub(super) fn for_target(
        table: &Table,
        observation: &'a Msv2Observation,
        target: &ResolvedTarget,
        created: bool,
    ) -> Result<Option<Self>, ObservationError> {
        if !created
            || target.variable != "MODEL_DATA"
            || !table.data_manager_info().iter().any(|manager| {
                manager.dm_type == "StandardStMan"
                    && manager.columns.iter().any(|name| name == "DATA")
            })
            || !table
                .can_add_tiled_shape_column("MODEL_DATA")
                .map_err(storage)?
        {
            return Ok(None);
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
        Ok(Some(Self {
            entry: first,
            shape,
            writer_bytes,
        }))
    }

    pub(super) fn seeding_bytes(&self) -> usize {
        self.writer_bytes
            + self.entry.correlations.len()
                * self.entry.frequencies_hz.len()
                * size_of::<Complex32>()
    }

    pub(super) fn tile_bytes(&self) -> usize {
        self.shape.tile_shape.iter().product::<usize>() * size_of::<Complex32>()
    }

    pub(super) fn install(
        self,
        table: &mut Table,
        lock: &mut TableWriteLock,
    ) -> Result<usize, ObservationError> {
        let path = table
            .path()
            .ok_or_else(|| request_error("MAIN is not on disk"))?;
        let work = tempfile::Builder::new()
            .prefix(".model-column-")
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
        let seed: Vec<_> = (0..self.entry.frequencies_hz.len())
            .flat_map(|_| {
                self.entry
                    .correlations
                    .iter()
                    .map(|correlation| initial_model_visibility(correlation.casacore_code()))
            })
            .collect();
        for _ in 0..self.shape.row_count {
            writer
                .push_complex32_row(&self.shape.cell_shape, &seed)
                .map_err(storage)?;
        }
        let seeded = writer.finish().map_err(storage)?;
        lock.record_write();
        table
            .prepare_write()
            .using_write_lock(Some(lock))
            .add_streamed_tiled_shape_column("MODEL_DATA", seeded)
            .map_err(storage)?;
        Ok(self.shape.row_count)
    }
}

fn layout(shape: &MeasurementSetArrayShapePlan) -> StreamedTiledShapeCubeLayout {
    StreamedTiledShapeCubeLayout::new(
        shape.cell_shape.clone(),
        shape.row_count,
        shape.tile_shape.clone(),
    )
}
