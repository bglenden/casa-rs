// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded on-disk flag snapshots.

use super::version_storage::flag_version_schema;
use super::{
    FLAG_COLUMN, FLAG_ROW_COLUMN, FlaggingError, append_flag_version_entry,
    ensure_flagversions_dir, flag_version_table_path, ms_path,
};
use casa_core::{ArrayValue, ScalarValue};
use casa_ms::MeasurementSet;
use casa_ms::{
    ArrayColumnId, MeasurementSetArrayColumnPlan, MeasurementSetArrayShapePlan,
    MeasurementSetColumnStorage, MeasurementSetScalarColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, ScalarColumnId,
};
use casa_tables::streamed_tiled::StreamedTiledShapeValueType;
use casa_tables::{
    ColumnBinding, ColumnOverrides, DataManagerKind, RequiredScalarColumnDestination,
    RequiredScalarColumnValuesMut, StreamedScalarType, StreamedScalarValues,
    StreamingScalarColumnWriter, Table, TableColumn, TableError, TableOptions,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

const FLAG_ROW_CHUNK_ROWS: usize = 65_536;

const BOOL_UNPACK_LUT: [[bool; 8]; 256] = {
    let mut table = [[false; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = ((byte >> bit) & 1) != 0;
            bit += 1;
        }
        byte += 1;
    }
    table
};

/// Snapshot flags in physical row order for a new, private staging MS.
/// `shapes` is the same FLAG layout used when writing the source table.
#[doc(hidden)]
pub fn save_initial_flag_version(
    ms: &MeasurementSet,
    shapes: Vec<MeasurementSetArrayShapePlan>,
) -> Result<(), FlaggingError> {
    let path = ms_path(ms)?;
    ensure_flagversions_dir(path)?;
    let output = flag_version_table_path(path, "Original");
    write_flag_snapshot(ms, &output, Some(shapes), true)?;
    append_flag_version_entry(path, "Original", "Original flags at import into CASA")
}

pub(super) fn write_flag_snapshot(
    ms: &MeasurementSet,
    output: &Path,
    shapes: Option<Vec<MeasurementSetArrayShapePlan>>,
    row_flags: bool,
) -> Result<(), FlaggingError> {
    let path = ms_path(ms)?;
    let error = |reason| FlaggingError::FlagVersion {
        path: path.display().to_string(),
        reason,
    };
    let source = ms.main_table();
    if try_write_fast_flag_snapshot(source, output, row_flags).map_err(error)? {
        return Ok(());
    }
    let shapes = match shapes {
        Some(shapes) => shapes,
        None => {
            let mut histogram = BTreeMap::new();
            count_shapes(source, &mut histogram).map_err(error)?;
            shape_plans(histogram)
        }
    };
    let Some((mut writer, batch_rows)) =
        start_snapshot(output, ms.row_count(), shapes, row_flags).map_err(error)?
    else {
        return Ok(());
    };
    write_snapshot_table(source, &mut writer, batch_rows, row_flags).map_err(error)?;
    finish_snapshot(output, ms.row_count(), writer).map_err(error)
}

pub(super) fn write_partition_flag_snapshot(
    path: &Path,
    partitions: &[std::path::PathBuf],
    output: &Path,
) -> Result<(), FlaggingError> {
    let error = |reason| FlaggingError::FlagVersion {
        path: path.display().to_string(),
        reason,
    };
    let open = |part: &std::path::PathBuf| {
        MeasurementSet::open(part).map_err(|source| FlaggingError::OpenMeasurementSet {
            path: part.display().to_string(),
            source,
        })
    };
    let mut histogram = BTreeMap::new();
    let mut rows = 0;
    for part in partitions {
        let ms = open(part)?;
        rows += ms.row_count();
        count_shapes(ms.main_table(), &mut histogram).map_err(error)?;
    }
    let Some((mut writer, batch_rows)) =
        start_snapshot(output, rows, shape_plans(histogram), true).map_err(error)?
    else {
        return Ok(());
    };
    for part in partitions {
        let ms = open(part)?;
        write_snapshot_table(ms.main_table(), &mut writer, batch_rows, true).map_err(error)?;
    }
    finish_snapshot(output, rows, writer).map_err(error)
}

struct TempFileCleanup(Option<PathBuf>);

impl Drop for TempFileCleanup {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Zero-unpack raw `.tsm` clone fast path for standalone single-column tiled
/// `FLAG` columns: avoids O(rows) shape scans, 1-bit -> `ArrayD<bool>` unpack,
/// and row-by-row repack.
fn try_write_fast_flag_snapshot(
    source: &Table,
    output: &Path,
    row_flags: bool,
) -> Result<bool, String> {
    let row_count = source.row_count();
    if row_count == 0
        || !source
            .can_clone_tiled_bool_column(FLAG_COLUMN)
            .map_err(|error| error.to_string())?
    {
        return Ok(false);
    }
    let options = TableOptions::new(output).with_data_manager(DataManagerKind::StandardStMan);
    let schema = flag_version_schema(row_flags).map_err(|error| error.to_string())?;
    Table::with_schema(schema)
        .save(options.clone())
        .map_err(|error| error.to_string())?;

    let mut overrides = ColumnOverrides::for_row_count(row_count);
    overrides.insert_deferred(FLAG_COLUMN);
    let mut scalar_cleanup = TempFileCleanup(None);
    if row_flags {
        let scalar_path = output.join(".casa-rs.FLAG_ROW.scalar.tmp");
        let mut scalar_writer =
            StreamingScalarColumnWriter::create(&scalar_path, row_count, StreamedScalarType::Bool)
                .map_err(|error| error.to_string())?;
        scalar_cleanup.0 = Some(scalar_path);
        let flag_row_col = source
            .column_accessor(FLAG_ROW_COLUMN)
            .map_err(|error| error.to_string())?;
        let mut flag_row_buf = Vec::new();
        for start in (0..row_count).step_by(FLAG_ROW_CHUNK_ROWS) {
            let end = (start + FLAG_ROW_CHUNK_ROWS).min(row_count);
            let rows: Vec<usize> = (start..end).collect();
            read_flag_row_chunk(source, &flag_row_col, &rows, &mut flag_row_buf)?;
            scalar_writer
                .push_values(StreamedScalarValues::Bool(&flag_row_buf))
                .map_err(|error| error.to_string())?;
        }
        let streamed = scalar_writer.finish().map_err(|error| error.to_string())?;
        overrides.insert_streamed_scalar(FLAG_ROW_COLUMN, streamed);
    }

    let mut table = Table::open_metadata_for_construction(options.clone(), row_count)
        .map_err(|error| error.to_string())?;
    let bindings = HashMap::from([(
        FLAG_COLUMN.into(),
        ColumnBinding {
            data_manager: DataManagerKind::TiledShapeStMan,
            tile_shape: None,
        },
    )]);
    table
        .prepare_write()
        .save_with_column_overrides(options, &bindings, &overrides)
        .map_err(|error| error.to_string())?;
    drop(scalar_cleanup);

    let cloned = source
        .clone_tiled_bool_column_to_deferred(FLAG_COLUMN, output, FLAG_COLUMN)
        .map_err(|error| error.to_string())?;
    if !cloned {
        return Err("source FLAG tiled manager became ineligible during snapshot".to_string());
    }
    Ok(true)
}

fn read_flag_row_chunk(
    source: &Table,
    flag_row_col: &TableColumn<'_>,
    rows: &[usize],
    out: &mut Vec<bool>,
) -> Result<(), String> {
    out.clear();
    let mut dest = [RequiredScalarColumnDestination::new(
        FLAG_ROW_COLUMN,
        RequiredScalarColumnValuesMut::Bool(out),
    )];
    if source
        .required_scalar_columns_for_rows_into(rows, &mut dest)
        .is_ok()
    {
        return Ok(());
    }
    out.clear();
    let scalars = flag_row_col
        .scalar_cells_owned_for_rows(rows)
        .map_err(|source| source.to_string())?;
    out.reserve(rows.len());
    for (&row, scalar) in rows.iter().zip(scalars) {
        let Some(ScalarValue::Bool(flag)) = scalar else {
            return Err(format!("missing Boolean FLAG_ROW in row {row}"));
        };
        out.push(flag);
    }
    Ok(())
}

fn start_snapshot(
    output: &Path,
    row_count: usize,
    shapes: Vec<MeasurementSetArrayShapePlan>,
    row_flags: bool,
) -> Result<Option<(MeasurementSetWriteSession<'static>, usize)>, String> {
    let options = TableOptions::new(output).with_data_manager(DataManagerKind::StandardStMan);
    let schema = flag_version_schema(row_flags).map_err(|source| source.to_string())?;
    Table::with_schema(schema)
        .save(options)
        .map_err(|source| source.to_string())?;
    if row_count == 0 {
        return Ok(None);
    }
    let tile_rows = shapes
        .iter()
        .filter_map(|shape| shape.tile_shape.last().copied())
        .max()
        .unwrap_or(1);
    let resources =
        MeasurementSetWriteResources::from_system_memory(2).map_err(|source| source.to_string())?;
    let plan = MeasurementSetWritePlan::variable_array_creation(
        row_count,
        vec![MeasurementSetArrayColumnPlan {
            name: FLAG_COLUMN.into(),
            value_type: StreamedTiledShapeValueType::Bool,
            shapes,
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        }],
        row_flags
            .then(|| MeasurementSetScalarColumnPlan {
                name: FLAG_ROW_COLUMN.into(),
                value_type: StreamedScalarType::Bool,
            })
            .into_iter()
            .collect(),
        resources,
    )
    .map_err(|source| source.to_string())?;
    // Keep the owned row views bounded while avoiding excessive tiny I/O batches.
    let batch_rows = plan.batch_rows().min(tile_rows.max(4096));
    let writer =
        MeasurementSetWriteSession::start(output, plan).map_err(|source| source.to_string())?;
    Ok(Some((writer, batch_rows)))
}

fn write_snapshot_table(
    source: &Table,
    writer: &mut MeasurementSetWriteSession,
    batch_rows: usize,
    row_flags: bool,
) -> Result<(), String> {
    let flags = source
        .column_accessor(FLAG_COLUMN)
        .map_err(|source| source.to_string())?;
    let flag_col_id = writer
        .array_column(FLAG_COLUMN)
        .map_err(|source| source.to_string())?;
    let row_flag_state: Option<(TableColumn<'_>, ScalarColumnId)> = if row_flags {
        let col = source
            .column_accessor(FLAG_ROW_COLUMN)
            .map_err(|source| source.to_string())?;
        let id = writer
            .scalar_column(FLAG_ROW_COLUMN)
            .map_err(|source| source.to_string())?;
        Some((col, id))
    } else {
        None
    };
    let row_count = source.row_count();
    let mut unpack_buf = Vec::new();
    let mut flag_row_buf = Vec::new();
    for start in (0..row_count).step_by(batch_rows) {
        let rows: Vec<_> = (start..(start + batch_rows).min(row_count)).collect();
        write_snapshot_flags(&flags, flag_col_id, &rows, writer, &mut unpack_buf)?;
        if let Some((row_flags_col, row_flag_id)) = &row_flag_state {
            read_flag_row_chunk(source, row_flags_col, &rows, &mut flag_row_buf)?;
            writer
                .push_scalar_column(*row_flag_id, StreamedScalarValues::Bool(&flag_row_buf))
                .map_err(|source| source.to_string())?;
        }
    }
    Ok(())
}

fn finish_snapshot(
    output: &Path,
    row_count: usize,
    writer: MeasurementSetWriteSession<'static>,
) -> Result<(), String> {
    let options = TableOptions::new(output).with_data_manager(DataManagerKind::StandardStMan);
    let mut table = Table::open_metadata_for_construction(options.clone(), row_count)
        .map_err(|source| source.to_string())?;
    let mut overrides = ColumnOverrides::for_row_count(row_count);
    overrides.insert_deferred(FLAG_COLUMN);
    let bindings = HashMap::from([(
        FLAG_COLUMN.into(),
        ColumnBinding {
            data_manager: DataManagerKind::TiledShapeStMan,
            tile_shape: None,
        },
    )]);
    writer
        .save_table_and_finish(&mut table, options, &bindings, &overrides)
        .map_err(|source| source.to_string())?;
    Ok(())
}

fn unpack_packed_bool_row_into(row_bytes: &[u8], elems: usize, dst: &mut [bool]) {
    let full = elems / 8;
    let (chunks, tail) = dst[..elems].split_at_mut(full * 8);
    for (out, &byte) in chunks
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(&row_bytes[..full])
    {
        *out = BOOL_UNPACK_LUT[byte as usize];
    }
    if !tail.is_empty() {
        tail.copy_from_slice(&BOOL_UNPACK_LUT[row_bytes[full] as usize][..tail.len()]);
    }
}

fn write_snapshot_flags(
    flags: &TableColumn<'_>,
    flag_col_id: ArrayColumnId,
    rows: &[usize],
    writer: &mut MeasurementSetWriteSession,
    unpack_buf: &mut Vec<bool>,
) -> Result<(), String> {
    if let Some(packed) = flags
        .read_packed_bool_bits_uncached(rows)
        .map_err(|error| error.to_string())?
    {
        let [n_corr, n_chan, n_rows] = packed.shape();
        let cell_elems = n_corr * n_chan;
        let total_elems = cell_elems * n_rows;
        unpack_buf.resize(total_elems, false);
        for slot in 0..n_rows {
            let dst = &mut unpack_buf[slot * cell_elems..(slot + 1) * cell_elems];
            unpack_packed_bool_row_into(packed.row(slot), cell_elems, dst);
        }
        writer
            .push_bool_rows(flag_col_id, &[n_corr, n_chan], n_rows, unpack_buf)
            .map_err(|error| error.to_string())?;
        return Ok(());
    }

    if let Some(ArrayValue::Bool(block)) = flags
        .packed_2d_cells_uncached(rows)
        .map_err(|error| error.to_string())?
    {
        let shape = &block.shape()[..2];
        let values = block
            .as_slice_memory_order()
            .expect("packed column is contiguous");
        writer
            .push_bool_rows(flag_col_id, shape, rows.len(), values)
            .map_err(|error| error.to_string())?;
        return Ok(());
    }

    let arrays = flags
        .array_cells_owned_uncached(rows)
        .map_err(|error| error.to_string())?;
    for (&row, array) in rows.iter().zip(arrays) {
        let Some(ArrayValue::Bool(array)) = array else {
            return Err(format!("missing Boolean FLAG in row {row}"));
        };
        let casa_order = array.t();
        let values = match casa_order.to_slice() {
            Some(values) => Cow::Borrowed(values),
            None => Cow::Owned(casa_order.iter().copied().collect()),
        };
        writer
            .push_bool_row(FLAG_COLUMN, array.shape(), &values)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn count_shapes(
    table: &Table,
    histogram: &mut BTreeMap<(usize, usize), usize>,
) -> Result<(), String> {
    if let Some(col) = table.schema().and_then(|s| s.column(FLAG_COLUMN))
        && let casa_tables::ColumnType::Array(casa_tables::ArrayShapeContract::Fixed { shape }) =
            col.column_type()
        && let [correlations, channels] = shape.as_slice()
    {
        *histogram.entry((*correlations, *channels)).or_insert(0) += table.row_count();
        return Ok(());
    }
    if let Some(tiled_hist) = table
        .tiled_2d_shape_histogram(FLAG_COLUMN)
        .map_err(|source| source.to_string())?
    {
        for ([correlations, channels], rows) in tiled_hist {
            *histogram.entry((correlations, channels)).or_insert(0) += rows;
        }
        return Ok(());
    }
    for start in (0..table.row_count()).step_by(8192) {
        let rows: Vec<_> = (start..(start + 8192).min(table.row_count())).collect();
        let shapes = read_flag_shapes(table, &rows).map_err(|source| source.to_string())?;
        for (row, shape) in rows.into_iter().zip(shapes) {
            let Some([correlations, channels]) = shape.as_deref() else {
                return Err(format!("missing two-dimensional FLAG in row {row}"));
            };
            *histogram.entry((*correlations, *channels)).or_insert(0) += 1;
        }
    }
    Ok(())
}

fn shape_plans(histogram: BTreeMap<(usize, usize), usize>) -> Vec<MeasurementSetArrayShapePlan> {
    histogram
        .into_iter()
        .map(|((correlations, channels), rows)| {
            MeasurementSetArrayShapePlan::visibility(correlations, channels, rows, "")
        })
        .collect()
}

pub(super) fn read_flag_shapes(
    table: &Table,
    rows: &[usize],
) -> Result<Vec<Option<Vec<usize>>>, TableError> {
    let column = table.column_accessor(FLAG_COLUMN)?;
    column.array_shapes_uncached(rows).or_else(|_| {
        Ok(column
            .array_cells_owned_uncached(rows)?
            .into_iter()
            .map(|cell| cell.map(|array| array.shape().to_vec()))
            .collect())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    fn build_flag_source_table(
        path: &Path,
        dm: DataManagerKind,
        row_shapes: &[[usize; 2]],
        row_flags: bool,
    ) -> Vec<(ArrayD<bool>, bool)> {
        let mut cols = vec![match dm {
            DataManagerKind::TiledColumnStMan => {
                ColumnSchema::array_fixed(FLAG_COLUMN, PrimitiveType::Bool, row_shapes[0].to_vec())
            }
            _ => ColumnSchema::array_variable(FLAG_COLUMN, PrimitiveType::Bool, Some(2)),
        }];
        if row_flags {
            cols.push(ColumnSchema::scalar(FLAG_ROW_COLUMN, PrimitiveType::Bool));
        }
        let schema = TableSchema::new(cols).unwrap();
        let mut table = Table::with_schema(schema);
        let mut expected = Vec::with_capacity(row_shapes.len());
        for (r, &shape) in row_shapes.iter().enumerate() {
            let elems = shape[0] * shape[1];
            let vals: Vec<bool> = (0..elems).map(|k| (r * 17 + k * 5) % 7 == 0).collect();
            let arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), vals).unwrap();
            let fr = r % 3 == 1;
            expected.push((arr.clone(), fr));
            let mut fields = vec![RecordField::new(
                FLAG_COLUMN,
                Value::Array(ArrayValue::Bool(arr)),
            )];
            if row_flags {
                fields.push(RecordField::new(
                    FLAG_ROW_COLUMN,
                    Value::Scalar(ScalarValue::Bool(fr)),
                ));
            }
            table.add_row(RecordValue::new(fields)).unwrap();
        }
        let bindings = HashMap::from([(
            FLAG_COLUMN.to_string(),
            ColumnBinding {
                data_manager: dm,
                tile_shape: Some(vec![row_shapes[0][0], row_shapes[0][1].min(8), 4]),
            },
        )]);
        table
            .save_with_bindings(
                TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan),
                &bindings,
            )
            .unwrap();
        expected
    }

    fn verify_snapshot(snapshot_path: &Path, expected: &[(ArrayD<bool>, bool)], row_flags: bool) {
        let reopened = Table::open(TableOptions::new(snapshot_path)).unwrap();
        assert_eq!(reopened.row_count(), expected.len());
        for (r, (exp_flag, exp_fr)) in expected.iter().enumerate() {
            let cell = reopened
                .cell_accessor(r, FLAG_COLUMN)
                .unwrap()
                .array()
                .unwrap();
            assert_eq!(cell, &ArrayValue::Bool(exp_flag.clone()), "FLAG row {r}");
            if row_flags {
                let fr = reopened
                    .cell_accessor(r, FLAG_ROW_COLUMN)
                    .unwrap()
                    .scalar()
                    .unwrap();
                assert_eq!(fr, &ScalarValue::Bool(*exp_fr), "FLAG_ROW row {r}");
            }
        }
    }

    #[test]
    fn fast_flagbackup_roundtrips_single_and_heterogeneous_tiled_shape_and_tiled_column() {
        let dir = tempfile::tempdir().unwrap();
        // 1. Heterogeneous multi-cube TiledShapeStMan with FLAG_ROW.
        let het_src = dir.path().join("het_src");
        let het_shapes: Vec<[usize; 2]> = (0..18)
            .map(|r| if r % 6 < 3 { [4, 16] } else { [2, 12] })
            .collect();
        let het_exp = build_flag_source_table(
            &het_src,
            DataManagerKind::TiledShapeStMan,
            &het_shapes,
            true,
        );
        let source = Table::open(TableOptions::new(&het_src)).unwrap();
        assert!(source.can_clone_tiled_bool_column(FLAG_COLUMN).unwrap());
        let hist = source
            .tiled_2d_shape_histogram(FLAG_COLUMN)
            .unwrap()
            .unwrap();
        assert_eq!(hist, vec![([2, 12], 9), ([4, 16], 9)]);
        let het_snap = dir.path().join("het_snap");
        assert!(try_write_fast_flag_snapshot(&source, &het_snap, true).unwrap());
        verify_snapshot(&het_snap, &het_exp, true);

        // 2. Fixed-shape TiledColumnStMan converted to TiledShapeStMan snapshot.
        let col_src = dir.path().join("col_src");
        let col_shapes = vec![[4, 8]; 10];
        let col_exp = build_flag_source_table(
            &col_src,
            DataManagerKind::TiledColumnStMan,
            &col_shapes,
            true,
        );
        let source = Table::open(TableOptions::new(&col_src)).unwrap();
        assert!(source.can_clone_tiled_bool_column(FLAG_COLUMN).unwrap());
        let col_snap = dir.path().join("col_snap");
        assert!(try_write_fast_flag_snapshot(&source, &col_snap, true).unwrap());
        verify_snapshot(&col_snap, &col_exp, true);

        // 3. Calibration-style table without FLAG_ROW.
        let cal_src = dir.path().join("cal_src");
        let cal_exp = build_flag_source_table(
            &cal_src,
            DataManagerKind::TiledShapeStMan,
            &[[2, 8]; 7],
            false,
        );
        let source = Table::open(TableOptions::new(&cal_src)).unwrap();
        let cal_snap = dir.path().join("cal_snap");
        assert!(try_write_fast_flag_snapshot(&source, &cal_snap, false).unwrap());
        verify_snapshot(&cal_snap, &cal_exp, false);

        // 4. In-memory pending edit disables raw .tsm clone so edits are preserved via fallback.
        let mut edited = Table::open(TableOptions::new(&het_src)).unwrap();
        let mut flipped = het_exp[0].0.clone();
        flipped[[0, 0]] = !flipped[[0, 0]];
        edited
            .cell_accessor_mut(0, FLAG_COLUMN)
            .unwrap()
            .set(Value::Array(ArrayValue::Bool(flipped)))
            .unwrap();
        assert!(!edited.can_clone_tiled_bool_column(FLAG_COLUMN).unwrap());
    }
}
