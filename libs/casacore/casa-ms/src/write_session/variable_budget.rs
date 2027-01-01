// SPDX-License-Identifier: LGPL-3.0-or-later
//! What a variable-shape creation's writers need, for a caller that admits
//! its memory before it plans ([`MeasurementSetWritePlan::variable_array_creation`]):
//! each array column's writer works in its largest row and tile row, and
//! assembles its bands in memory when its share holds them
//! ([`StreamingTiledShapeWriter::resident_bytes`]).

use casa_tables::streamed_scalar_columns_resident_bytes;
use casa_tables::streamed_tiled::{
    STREAMING_TILED_COLUMN_BUFFER_BYTES, StreamedTiledShapeCubeLayout, StreamingTiledShapeWriter,
};

use super::{
    MeasurementSetArrayColumnPlan, MeasurementSetWriteError, MeasurementSetWritePlan,
    MeasurementSetWriteResources,
};

impl MeasurementSetArrayColumnPlan {
    /// The column's hypercubes, one per cell shape, as its writer lays
    /// them out.
    pub(super) fn layouts(&self) -> Vec<StreamedTiledShapeCubeLayout> {
        self.shapes
            .iter()
            .map(|shape| {
                StreamedTiledShapeCubeLayout::new(
                    shape.cell_shape.clone(),
                    shape.row_count,
                    shape.tile_shape.clone(),
                )
            })
            .collect()
    }
}

impl MeasurementSetWritePlan {
    /// The share each array column of a variable-shape creation of
    /// `array_columns` needs, its rows pushed as at most `runs` runs of one
    /// cell shape: the least its writer writes them in, and the share from
    /// which it assembles its bands in memory, the largest of any column's
    /// (every column gets one share).
    ///
    /// # Errors
    ///
    /// A column's layout its writer refuses.
    pub fn variable_array_column_bytes(
        array_columns: &[MeasurementSetArrayColumnPlan],
        runs: usize,
    ) -> Result<(usize, usize), MeasurementSetWriteError> {
        array_columns
            .iter()
            .try_fold((0, 0), |(least, buffered), column| {
                let (working, banded) = StreamingTiledShapeWriter::resident_bytes(
                    column.value_type,
                    &column.layouts(),
                    runs,
                )
                .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                Ok((least.max(working), buffered.max(banded)))
            })
    }

    /// The resources under which [`Self::variable_array_creation`] gives
    /// each of `array_columns` array columns a share of at least
    /// `column_bytes` beside the buffers of `scalar_columns` scalar columns:
    /// it plans writer-owned batches of up to half its streaming budget,
    /// which a creation that pushes its rows to the column writers does not
    /// fill, and splits the rest among the array columns. Also reserves one
    /// worst-case row of `scalar_columns` so small-cell or scalar-only plans
    /// admit at least one row. `None` when the bytes overflow.
    #[must_use]
    pub fn variable_array_creation_resources(
        array_columns: usize,
        scalar_columns: usize,
        column_bytes: usize,
    ) -> Option<MeasurementSetWriteResources> {
        const MAX_SCALAR_RECORD_BYTES: usize = 1 + std::mem::size_of::<f64>();
        let live = 2usize;
        let array_share = if array_columns == 0 {
            0
        } else {
            column_bytes.max(1).checked_mul(array_columns)?
        };
        let scalar_row_max = scalar_columns.checked_mul(MAX_SCALAR_RECORD_BYTES)?;
        let streaming = array_share.checked_add(scalar_row_max)?.checked_mul(live)?;
        Some(MeasurementSetWriteResources {
            available_bytes: streamed_scalar_columns_resident_bytes(scalar_columns)?
                .checked_add(streaming)?,
            maximum_live_batches: live,
            tiled_column_buffer_bytes: STREAMING_TILED_COLUMN_BUFFER_BYTES,
        })
    }
}

#[cfg(test)]
mod review_tests {
    use casa_tables::streamed_tiled::StreamedTiledShapeValueType;

    use super::*;
    use crate::write_session::{
        MeasurementSetArrayShapePlan, MeasurementSetColumnStorage,
        standard_main_scalar_column_plans,
    };

    #[test]
    fn resources_admit_small_array_column_with_standard_scalars() {
        let arrays = vec![MeasurementSetArrayColumnPlan {
            name: "FLAG".to_string(),
            value_type: StreamedTiledShapeValueType::Bool,
            shapes: vec![MeasurementSetArrayShapePlan {
                cell_shape: vec![1, 1],
                row_count: 8,
                tile_shape: vec![1, 1, 8],
            }],
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        }];
        let scalars = standard_main_scalar_column_plans();
        let (least, _buffered) =
            MeasurementSetWritePlan::variable_array_column_bytes(&arrays, 1).expect("column bytes");
        let resources = MeasurementSetWritePlan::variable_array_creation_resources(
            arrays.len(),
            scalars.len(),
            least,
        )
        .expect("resources");
        let plan = MeasurementSetWritePlan::variable_array_creation(8, arrays, scalars, resources)
            .expect("plan must succeed for small-cell array + 16 scalars");
        assert!(plan.array_column_memory_budget_bytes >= least);
        assert!(plan.batch_rows() >= 1);
    }

    #[test]
    fn resources_admit_scalar_only_and_zero_row_array_creations() {
        let scalars = standard_main_scalar_column_plans();
        let resources =
            MeasurementSetWritePlan::variable_array_creation_resources(0, scalars.len(), 0)
                .expect("scalar-only resources");
        let plan =
            MeasurementSetWritePlan::variable_array_creation(4, Vec::new(), scalars, resources)
                .expect("scalar-only plan");
        assert!(plan.batch_rows() >= 1);

        let empty_arrays = vec![MeasurementSetArrayColumnPlan {
            name: "DATA".to_string(),
            value_type: StreamedTiledShapeValueType::Complex32,
            shapes: Vec::new(),
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        }];
        let (least, _) = MeasurementSetWritePlan::variable_array_column_bytes(&empty_arrays, 0)
            .expect("empty column bytes");
        assert_eq!(least, 0);
        let resources = MeasurementSetWritePlan::variable_array_creation_resources(1, 0, least)
            .expect("zero-row array resources");
        let plan = MeasurementSetWritePlan::variable_array_creation(
            0,
            empty_arrays,
            Vec::new(),
            resources,
        )
        .expect("zero-row array plan");
        assert!(plan.array_column_memory_budget_bytes >= 1);
        assert!(
            MeasurementSetWritePlan::variable_array_creation_resources(1, 0, usize::MAX).is_none()
        );
    }
}
