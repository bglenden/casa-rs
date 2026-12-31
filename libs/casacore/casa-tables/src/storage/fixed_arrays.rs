// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed whole-cell I/O for uniform array columns.

use std::ops::Range;

use super::data_type::CasacoreDataType;
use super::*;
use crate::table::SelectedArray2DCells;
use tiled_stman::packed_update::PackedArrayUpdate;

impl CompositeStorage {
    pub(crate) fn load_uniform_2d_from_plain(
        &self,
        path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        rows: &[usize],
        widen_complex: bool,
    ) -> Result<Option<ArrayValue>, StorageError> {
        let table = &metadata.table_dat;
        let Some((dm_seq_nr, bound, bound_index)) =
            Self::resolve_tiled_shape_column(table, column, rows)
        else {
            return Ok(None);
        };
        metadata.tiled.load_uniform_2d(
            path,
            dm_seq_nr,
            &bound,
            &table.table_desc,
            bound_index,
            tiled_stman::Packed2DSelection {
                rows,
                widen_complex,
            },
        )
    }

    fn resolve_tiled_shape_column<'a>(
        table: &'a TableDatContents,
        column: &str,
        rows: &[usize],
    ) -> Option<(u32, Vec<&'a table_control::ColumnDescContents>, usize)> {
        let entry = table
            .column_set
            .columns
            .iter()
            .find(|entry| entry.original_name == column)?;
        if !entry.is_array
            || rows.is_empty()
            || !table
                .column_set
                .data_managers
                .iter()
                .any(|dm| dm.seq_nr == entry.dm_seq_nr && dm.type_name == "TiledShapeStMan")
            || table
                .column_set
                .data_managers
                .iter()
                .any(|dm| is_virtual_engine(&dm.type_name))
        {
            return None;
        }
        let bound = table
            .column_set
            .columns
            .iter()
            .enumerate()
            .filter(|(_, candidate)| candidate.dm_seq_nr == entry.dm_seq_nr)
            .map(|(index, _)| table.table_desc.columns.get(index))
            .collect::<Option<Vec<_>>>()?;
        let bound_index = bound.iter().position(|desc| desc.col_name == column)?;
        Some((entry.dm_seq_nr, bound, bound_index))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packed_bool_bits_2d_from_plain(
        &self,
        path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
        session: &mut TileReadSession,
    ) -> Result<Option<crate::table::PackedBoolBits2D>, StorageError> {
        let table = &metadata.table_dat;
        let Some((dm_seq_nr, bound, bound_index)) =
            Self::resolve_tiled_shape_column(table, column, rows)
        else {
            return Ok(None);
        };
        metadata.tiled.load_packed_bool_bits_2d_with_session(
            path,
            dm_seq_nr,
            &bound,
            &table.table_desc,
            bound_index,
            rows,
            channel_range,
            session,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_packed_bool_bits_2d_from_plain(
        &self,
        path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
        destination: &mut [u8],
        session: &mut TileReadSession,
    ) -> Result<Option<crate::table::SelectedArray2DShape>, StorageError> {
        let table = &metadata.table_dat;
        let Some((dm_seq_nr, bound, bound_index)) =
            Self::resolve_tiled_shape_column(table, column, rows)
        else {
            return Ok(None);
        };
        metadata.tiled.fill_packed_bool_bits_2d_with_session(
            path,
            dm_seq_nr,
            &bound,
            &table.table_desc,
            bound_index,
            rows,
            channel_range,
            destination,
            session,
        )
    }

    pub(crate) fn prepare_packed_array_update(
        &self,
        path: &Path,
        table: &TableDatContents,
        column: &str,
        rows: Range<usize>,
        cell_shape: [usize; 2],
        data_type: CasacoreDataType,
    ) -> Result<Option<PackedArrayUpdate>, StorageError> {
        if table.uses_multifile() {
            return Ok(None);
        }
        let set = &table.column_set;
        let Some(entry) = set
            .columns
            .iter()
            .find(|entry| entry.original_name == column)
        else {
            return Ok(None);
        };
        if !entry.is_array
            || set
                .data_managers
                .iter()
                .any(|dm| is_virtual_engine(&dm.type_name))
            || !set
                .data_managers
                .iter()
                .any(|dm| dm.seq_nr == entry.dm_seq_nr && dm.type_name == "TiledShapeStMan")
            || set
                .columns
                .iter()
                .filter(|other| other.dm_seq_nr == entry.dm_seq_nr)
                .count()
                != 1
        {
            return Ok(None);
        }
        tiled_stman::packed_update::prepare_packed_array_update(
            path,
            entry.dm_seq_nr,
            rows,
            cell_shape,
            data_type,
        )
    }

    pub(crate) fn load_fixed_2d_from_plain(
        &self,
        path: &Path,
        table: &TableDatContents,
        column: &str,
        rows: &[usize],
        shape: [usize; 2],
    ) -> Result<Option<SelectedArray2DCells>, StorageError> {
        if rows.is_empty()
            || shape.contains(&0)
            || rows
                .len()
                .checked_mul(shape[0])
                .and_then(|count| count.checked_mul(shape[1]))
                .is_none()
        {
            return Ok(None);
        }
        let entry = table
            .column_set
            .columns
            .iter()
            .find(|entry| entry.original_name == column)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!("column {column} has no storage binding"))
            })?;
        let dm = table
            .column_set
            .data_managers
            .iter()
            .find(|dm| dm.seq_nr == entry.dm_seq_nr)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!("column {column} has no data manager"))
            })?;
        if table
            .column_set
            .data_managers
            .iter()
            .any(|dm| is_virtual_engine(&dm.type_name))
        {
            return Ok(None);
        }
        if dm.type_name == "StandardStMan" {
            let descs = table
                .column_set
                .columns
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry.dm_seq_nr == dm.seq_nr)
                .map(|(index, entry)| {
                    table.table_desc.columns.get(index).ok_or_else(|| {
                        StorageError::FormatMismatch(format!(
                            "column {} has no descriptor at index {index}",
                            entry.original_name
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let index = descs
                .iter()
                .position(|desc| desc.col_name == column)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(format!("column {column} has no descriptor"))
                })?;
            if let Some(values) = standard_stman::read_fixed_2d_cells(
                &path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr)),
                &dm.data,
                &descs,
                index,
                rows,
                shape,
            )? {
                return Ok(Some(values));
            }
        }
        self.whole_cell_read(path, table, column, rows)
            .load_fixed_2d(shape)
    }
}

#[cfg(test)]
mod tests {
    use casa_core::PrimitiveType;

    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use crate::storage::table_control::{ColumnSetStorage, PlainColumnEntry};

    fn make_table_dat(dm_type: &str) -> TableDatContents {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            4,
            dm_type,
            &[],
            true,
        )
    }

    #[test]
    fn prepare_packed_array_update_declines_multifile_tables() {
        let mut table = make_table_dat("TiledShapeStMan");
        table.column_set.storage = Some(ColumnSetStorage {
            kind: ColumnSetStorage::MULTI_FILE,
            block_size: 4096,
        });
        let update = CompositeStorage
            .prepare_packed_array_update(
                Path::new("/nonexistent"),
                &table,
                "DATA",
                0..2,
                [2, 4],
                CasacoreDataType::TpFloat,
            )
            .expect("multifile table must cleanly decline packed update");
        assert!(update.is_none());
    }

    #[test]
    fn resolve_tiled_shape_column_guards_non_array_and_misaligned_descriptors() {
        let mut table = make_table_dat("TiledShapeStMan");
        table.column_set.columns[0].is_array = false;
        assert!(CompositeStorage::resolve_tiled_shape_column(&table, "DATA", &[0]).is_none());

        table.column_set.columns[0].is_array = true;
        table.column_set.columns.push(PlainColumnEntry {
            original_name: "EXTRA".into(),
            dm_seq_nr: 0,
            is_array: true,
        });
        assert!(CompositeStorage::resolve_tiled_shape_column(&table, "DATA", &[0]).is_none());
    }

    #[test]
    fn load_fixed_2d_guards_shape_overflow_and_misaligned_descriptors() {
        let mut table = make_table_dat("StandardStMan");
        let overflow = CompositeStorage
            .load_fixed_2d_from_plain(
                Path::new("/nonexistent"),
                &table,
                "DATA",
                &[0, 1],
                [usize::MAX / 2, 4],
            )
            .expect("overflowing shape product must return None");
        assert!(overflow.is_none());

        table.column_set.columns.push(PlainColumnEntry {
            original_name: "EXTRA".into(),
            dm_seq_nr: 0,
            is_array: true,
        });
        let err = CompositeStorage
            .load_fixed_2d_from_plain(Path::new("/nonexistent"), &table, "DATA", &[0], [2, 2])
            .expect_err("misaligned column_set must return FormatMismatch");
        assert!(err.to_string().contains("no descriptor at index"));
    }
}
