// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical writes for direct and CompressComplex visibility columns.

use std::ops::Range;

use casa_core::{ArrayValue, Complex32, RecordField, ScalarValue, Value};
use casa_tables::{ComplexCompression, ComplexScale, Table};

use super::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan,
};
use crate::{MsError, MsResult};

/// Physical write destination for a logical visibility column, including the
/// packed data and scale columns when casacore uses a CompressComplex engine.
pub struct VisibilityWriteDestination<'a> {
    name: &'a str,
    compression: Option<ComplexCompression>,
}

impl<'a> VisibilityWriteDestination<'a> {
    /// Resolve the on-disk codec and check that the engine supports writes.
    pub fn new(table: &Table, name: &'a str) -> MsResult<Self> {
        let compression = table.complex_compression(name)?;
        if let Some(compression) = &compression {
            compression.check_writable()?;
        }
        Ok(Self { name, compression })
    }

    /// Prepare to append visibility cells using the destination column’s existing storage manager.
    pub fn for_append(table: &Table, name: &'a str) -> MsResult<Self> {
        let destination = Self::new(table, name)?;
        if table.is_virtual_column(name) && destination.compression.is_none() {
            return Err(invalid(format!(
                "cannot append through virtual column {name:?}"
            )));
        }
        Ok(destination)
    }

    /// Append a visibility cell through the prepared destination and report a shape or storage error.
    pub fn append_cell(&self, value: ArrayValue, fields: &mut Vec<RecordField>) -> MsResult<()> {
        let Some(compression) = &self.compression else {
            fields.push(RecordField::new(self.name, Value::Array(value)));
            return Ok(());
        };
        let ArrayValue::Complex32(value) = value else {
            return Err(invalid("compressed visibility append expects Complex32"));
        };
        let (packed, (new_scale, new_offset)) = compression.encode_new_visibility_cell(&value)?;
        fields.push(RecordField::new(
            &compression.stored,
            Value::Array(ArrayValue::Int32(packed)),
        ));
        if let ComplexScale::PerRow { scale, offset, .. } = &compression.scale {
            fields.extend(
                [(scale, new_scale), (offset, new_offset)].map(|(name, value)| {
                    RecordField::new(name, Value::Scalar(ScalarValue::Float32(value)))
                }),
            );
        }
        Ok(())
    }

    /// Name of the logical visibility column.
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// Columns needed by a selected-row mutation of this destination.
    pub fn plans(&self, elements: usize, create: bool) -> Vec<MeasurementSetWriteColumnPlan> {
        let mut columns = match &self.compression {
            None => vec![column_plan(self.name, elements, create)],
            Some(compression) => vec![column_plan(&compression.stored, elements, false)],
        };
        if let Some((scale, offset)) = self.automatic_scale_columns() {
            columns.extend([column_plan(scale, 1, false), column_plan(offset, 1, false)]);
        }
        columns
    }

    /// Encode one batch of complete visibility cells for physical writes.
    ///
    /// An optional channel range per row limits the encoded changes. The
    /// caller supplies each final full cell, with values outside a range
    /// already preserved.
    pub fn batch(
        &self,
        table: &Table,
        rows: &[usize],
        values: Vec<ArrayValue>,
        channels: Option<&[Option<Range<usize>>]>,
    ) -> MsResult<Vec<MeasurementSetMutationColumnBatch>> {
        if rows.len() != values.len() || channels.is_some_and(|ranges| ranges.len() != rows.len()) {
            return Err(invalid(
                "visibility batch rows, values and ranges do not agree",
            ));
        }
        let Some(compression) = &self.compression else {
            return Ok(vec![column_batch(
                self.name,
                MeasurementSetMutationColumnValues::Arrays(values),
            )]);
        };
        if rows.is_empty() {
            let mut columns = vec![column_batch(
                &compression.stored,
                MeasurementSetMutationColumnValues::Arrays(Vec::new()),
            )];
            if let Some((scale, offset)) = self.automatic_scale_columns() {
                columns.extend([
                    column_batch(
                        scale,
                        MeasurementSetMutationColumnValues::Scalars(Vec::new()),
                    ),
                    column_batch(
                        offset,
                        MeasurementSetMutationColumnValues::Scalars(Vec::new()),
                    ),
                ]);
            }
            return Ok(columns);
        }
        let partial_indices: Vec<usize> = match channels {
            Some(ranges) => ranges
                .iter()
                .enumerate()
                .filter_map(|(idx, range)| range.is_some().then_some(idx))
                .collect(),
            None => Vec::new(),
        };
        let packed = read_partial_packed(table, &compression.stored, rows, &partial_indices)?;
        let (scales, offsets) =
            read_previous_scales(table, &compression.scale, rows, &partial_indices)?;
        let auto_columns = self.automatic_scale_columns();
        let mut encoded = Vec::with_capacity(rows.len());
        let mut new_scale = auto_columns.map(|_| Vec::with_capacity(rows.len()));
        let mut new_offset = auto_columns.map(|_| Vec::with_capacity(rows.len()));
        for (index, ((value, original), previous)) in values
            .into_iter()
            .zip(packed)
            .zip(scales.into_iter().zip(offsets))
            .enumerate()
        {
            let ArrayValue::Complex32(value) = value else {
                return Err(invalid("compressed visibility write expects Complex32"));
            };
            let original = match original {
                Some(ArrayValue::Int32(original)) => Some(original),
                Some(_) => return Err(invalid("compressed visibility backing is not Int32")),
                None => None,
            };
            let range = channels.and_then(|ranges| ranges[index].clone());
            let (packed, (scale, offset)) =
                compression.encode_visibility_cell(&value, original, previous, range)?;
            encoded.push(ArrayValue::Int32(packed));
            if let (Some(scales_out), Some(offsets_out)) = (new_scale.as_mut(), new_offset.as_mut())
            {
                scales_out.push(ScalarValue::Float32(scale));
                offsets_out.push(ScalarValue::Float32(offset));
            }
        }
        let mut columns = vec![column_batch(
            &compression.stored,
            MeasurementSetMutationColumnValues::Arrays(encoded),
        )];
        if let (Some((scale, offset)), Some(new_scale), Some(new_offset)) =
            (auto_columns, new_scale, new_offset)
        {
            columns.extend([
                column_batch(
                    scale,
                    MeasurementSetMutationColumnValues::Scalars(new_scale),
                ),
                column_batch(
                    offset,
                    MeasurementSetMutationColumnValues::Scalars(new_offset),
                ),
            ]);
        }
        Ok(columns)
    }

    fn automatic_scale_columns(&self) -> Option<(&str, &str)> {
        match &self.compression.as_ref()?.scale {
            ComplexScale::PerRow {
                scale,
                offset,
                automatic: true,
            } => Some((scale, offset)),
            _ => None,
        }
    }
}

fn read_partial_packed(
    table: &Table,
    stored: &str,
    rows: &[usize],
    partial_indices: &[usize],
) -> MsResult<Vec<Option<ArrayValue>>> {
    if partial_indices.is_empty() {
        return Ok(vec![None; rows.len()]);
    }
    if partial_indices.len() == rows.len() {
        return Ok(table
            .column_accessor(stored)?
            .array_cells_owned_uncached(rows)?);
    }
    let partial_rows: Vec<usize> = partial_indices.iter().map(|&idx| rows[idx]).collect();
    let partial_cells = table
        .column_accessor(stored)?
        .array_cells_owned_uncached(&partial_rows)?;
    let mut out = vec![None; rows.len()];
    for (&idx, cell) in partial_indices.iter().zip(partial_cells) {
        out[idx] = cell;
    }
    Ok(out)
}

fn read_previous_scales(
    table: &Table,
    scale: &ComplexScale,
    rows: &[usize],
    partial_indices: &[usize],
) -> MsResult<(Vec<f32>, Vec<f32>)> {
    match scale {
        ComplexScale::Fixed { scale, offset } => {
            Ok((vec![*scale; rows.len()], vec![*offset; rows.len()]))
        }
        ComplexScale::PerRow {
            scale,
            offset,
            automatic: true,
        } if partial_indices.is_empty() => Ok((vec![0.0; rows.len()], vec![0.0; rows.len()])),
        ComplexScale::PerRow {
            scale,
            offset,
            automatic: true,
        } if partial_indices.len() < rows.len() => {
            let partial_rows: Vec<usize> = partial_indices.iter().map(|&idx| rows[idx]).collect();
            let partial_scales = scalar_column(table, scale, &partial_rows)?;
            let partial_offsets = scalar_column(table, offset, &partial_rows)?;
            let mut scales = vec![0.0; rows.len()];
            let mut offsets = vec![0.0; rows.len()];
            for ((&idx, s), o) in partial_indices
                .iter()
                .zip(partial_scales)
                .zip(partial_offsets)
            {
                scales[idx] = s;
                offsets[idx] = o;
            }
            Ok((scales, offsets))
        }
        ComplexScale::PerRow { scale, offset, .. } => Ok((
            scalar_column(table, scale, rows)?,
            scalar_column(table, offset, rows)?,
        )),
    }
}

fn column_plan(name: &str, elements: usize, create: bool) -> MeasurementSetWriteColumnPlan {
    let (mode, storage_manager) = if create {
        (
            MeasurementSetColumnWriteMode::Create,
            MeasurementSetColumnStorage::TiledShape,
        )
    } else {
        (
            MeasurementSetColumnWriteMode::Replace,
            MeasurementSetColumnStorage::Persisted,
        )
    };
    MeasurementSetWriteColumnPlan {
        name: name.to_owned(),
        bytes_per_row: elements.saturating_mul(std::mem::size_of::<Complex32>()),
        mode,
        storage_manager,
        tile_shape: None,
        create_source_column: None,
    }
}

fn scalar_column(table: &Table, name: &str, rows: &[usize]) -> MsResult<Vec<f32>> {
    table
        .column_accessor(name)?
        .scalar_cells_owned_for_rows(rows)?
        .into_iter()
        .map(|value| match value {
            Some(ScalarValue::Float32(value)) => Ok(value),
            _ => Err(invalid(format!(
                "visibility scale column {name:?} is not Float32"
            ))),
        })
        .collect()
}

fn column_batch(
    name: &str,
    values: MeasurementSetMutationColumnValues,
) -> MeasurementSetMutationColumnBatch {
    MeasurementSetMutationColumnBatch {
        name: name.to_owned(),
        values,
    }
}

fn invalid(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}

#[cfg(test)]
mod review_tests {
    use casa_core::{PrimitiveType, RecordValue};
    use casa_tables::streamed_tiled::{
        StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType, StreamingTiledShapeWriter,
    };
    use casa_tables::{
        ColumnSchema, ComplexCompression, CompressedComplexArray, DataManagerKind, TableOptions,
        TableSchema,
    };
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    use super::*;

    fn compressed_table_with_undefined_row0() -> (tempfile::TempDir, Table) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("compressed.tab");
        let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)])
            .expect("schema");
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(0)),
            )]))
            .expect("row 0");
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .expect("row 1");
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save");
        let mut table = Table::open(TableOptions::new(&path)).expect("open");

        let comp = ComplexCompression::automatic_standard("DATA");
        let cell1 = ArrayD::from_shape_vec(
            IxDyn(&[1, 4]).f(),
            vec![
                Complex32::new(1.0, 2.0),
                Complex32::new(3.0, 4.0),
                Complex32::new(5.0, 6.0),
                Complex32::new(7.0, 8.0),
            ],
        )
        .expect("cell1");
        let (packed1, (scale1, offset1)) = comp.encode_new_visibility_cell(&cell1).expect("encode");
        let mut writer = StreamingTiledShapeWriter::create(
            dir.path().join("packed.tmp"),
            StreamedTiledShapeValueType::Int32,
            vec![StreamedTiledShapeCubeLayout::new(
                vec![1, 4],
                2,
                vec![1, 4, 2],
            )],
            1024 * 1024,
            false,
        )
        .expect("packed writer");
        writer.push_undefined_row().expect("row 0 undefined");
        writer
            .push_i32_row(
                &[1, 4],
                packed1.as_slice_memory_order().expect("contiguous"),
            )
            .expect("row 1 packed");
        let packed = writer.finish().expect("finish packed");
        table
            .add_compressed_complex_arrays_in_place(&[CompressedComplexArray {
                schema: ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
                scalar_manager: "DataScale",
                tiled_manager: "TiledDataCompressed",
                packed,
                // Row 0 intentionally leaves DATA_SCALE/DATA_OFFSET undefined.
                scales: vec![None, Some(ScalarValue::Float32(scale1))],
                offsets: vec![None, Some(ScalarValue::Float32(offset1))],
            }])
            .expect("install compressed column");
        let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
        (dir, reopened)
    }

    #[test]
    fn automatic_full_and_mixed_batch_skips_undefined_full_overwrite_scales() {
        let (_dir, table) = compressed_table_with_undefined_row0();
        let dest = VisibilityWriteDestination::new(&table, "DATA").expect("dest");

        // Empty batch must short-circuit without touching scale columns.
        let empty = dest.batch(&table, &[], Vec::new(), None).expect("empty");
        assert_eq!(empty.len(), 3);

        // Full-cell overwrite of row 0 succeeds even though row 0's DATA_SCALE/DATA_OFFSET are undefined.
        let cell0 = ArrayD::from_shape_vec(IxDyn(&[1, 4]).f(), vec![Complex32::new(10.0, -5.0); 4])
            .expect("cell0");
        let full = dest
            .batch(
                &table,
                &[0],
                vec![ArrayValue::Complex32(cell0.clone())],
                None,
            )
            .expect("full overwrite");
        assert_eq!(full.len(), 3);

        // Mixed batch: row 0 full overwrite (None range, undefined scale), row 1 partial [1..3].
        let cell1_updated = ArrayD::from_shape_vec(
            IxDyn(&[1, 4]).f(),
            vec![
                Complex32::new(1.0, 2.0),
                Complex32::new(30.0, 40.0),
                Complex32::new(50.0, 60.0),
                Complex32::new(7.0, 8.0),
            ],
        )
        .expect("cell1");
        let mixed = dest
            .batch(
                &table,
                &[0, 1],
                vec![
                    ArrayValue::Complex32(cell0),
                    ArrayValue::Complex32(cell1_updated),
                ],
                Some(&[None, Some(1..3)]),
            )
            .expect("mixed batch");
        assert_eq!(mixed.len(), 3);
        let MeasurementSetMutationColumnValues::Arrays(packed) = &mixed[0].values else {
            panic!("expected Arrays");
        };
        assert_eq!(packed.len(), 2);
    }
}
