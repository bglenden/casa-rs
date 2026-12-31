// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed whole-cell access without retaining per-cell ndarray values.

use std::path::Path;

use super::*;
use crate::table::PackedBoolBits2D;

impl TableImpl {
    fn retained_plain_array_source(
        &self,
        column: &str,
    ) -> Option<(&LazyRowsSource, &RetainedTableReadMetadata)> {
        if self.loaded_rows.get().is_some()
            || self.rows_reshaped()
            || self.has_pending_array_cells(column)
        {
            return None;
        }
        let source = self.lazy_rows.as_ref()?;
        let metadata = source.read_metadata.get()?;
        Some((source, metadata))
    }

    pub(crate) fn packed_2d_cells_uncached(
        &self,
        column: &str,
        rows: &[usize],
        widen_complex: bool,
    ) -> Result<Option<ArrayValue>, TableError> {
        let Some((source, metadata)) = self.retained_plain_array_source(column) else {
            return Ok(None);
        };
        CompositeStorage
            .load_uniform_2d_from_plain(&source.path, metadata, column, rows, widen_complex)
            .map_err(TableError::from)
    }

    pub(crate) fn read_packed_bool_bits_uncached(
        &self,
        column: &str,
        rows: &[usize],
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        let mut session = crate::TileReadSession::new();
        self.read_packed_bool_bits_uncached_with_session(column, rows, &mut session)
    }

    pub(crate) fn read_packed_bool_bits_uncached_with_session(
        &self,
        column: &str,
        rows: &[usize],
        session: &mut crate::TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        self.read_packed_bool_bits_impl(column, rows, None, session)
    }

    pub(crate) fn read_packed_bool_bits_channel_range_uncached_with_session(
        &self,
        column: &str,
        rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        self.read_packed_bool_bits_impl(column, rows, Some((channel_start, channel_count)), session)
    }

    pub(crate) fn fill_packed_bool_bits_channel_range_uncached_with_session(
        &self,
        column: &str,
        rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: &mut [u8],
        session: &mut crate::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let Some((source, metadata)) = self.retained_plain_array_source(column) else {
            return Ok(None);
        };
        CompositeStorage
            .fill_packed_bool_bits_2d_from_plain(
                &source.path,
                metadata,
                column,
                rows,
                Some((channel_start, channel_count)),
                destination,
                session,
            )
            .map_err(TableError::from)
    }

    fn read_packed_bool_bits_impl(
        &self,
        column: &str,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        let Some((source, metadata)) = self.retained_plain_array_source(column) else {
            return Ok(None);
        };
        CompositeStorage
            .load_packed_bool_bits_2d_from_plain(
                &source.path,
                metadata,
                column,
                rows,
                channel_range,
                session,
            )
            .map_err(TableError::from)
    }

    pub(crate) fn can_save_packed_array_rows(&self, path: &Path, column: &str) -> bool {
        !self.rows_are_loaded()
            && !self.rows_reshaped()
            && !self.has_pending_array_cells(column)
            && self
                .lazy_rows
                .as_ref()
                .is_some_and(|source| source.path == path)
    }

    pub(crate) fn fixed_2d_cells_uncached(
        &self,
        column: &str,
        rows: &[usize],
        shape: [usize; 2],
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        if self.loaded_rows.get().is_some()
            || self.rows_reshaped()
            || self.has_pending_array_cells(column)
        {
            return Ok(None);
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let Some(metadata) = source.try_read_plain_metadata()? else {
            return Ok(None);
        };
        CompositeStorage
            .load_fixed_2d_from_plain(&source.path, &metadata.table_dat, column, rows, shape)
            .map_err(|error| {
                TableError::Storage(format!(
                    "failed to read fixed-shape column {column}: {error}"
                ))
            })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::ArrayD;

    use crate::{
        ColumnSchema, ConcatTable, DataManagerKind, Table, TableOptions, TableSchema,
        storage::{RetainedTableReadMetadata, table_control},
        table_impl::TableImpl,
    };

    #[test]
    fn fixed_2d_cells_uncached_returns_none_for_ref_and_concat_tables() {
        let dir = tempfile::tempdir().unwrap();
        let plain_path = dir.path().join("plain");
        let ref_path = dir.path().join("ref_table");
        let concat_path = dir.path().join("concat_table");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "vis",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "vis",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![2, 3], vec![1.0; 6]).unwrap(),
            )),
        )]))
        .unwrap();
        src.save(TableOptions::new(&plain_path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let plain = Table::open(TableOptions::new(&plain_path)).unwrap();
        let ref_view = plain.select_rows(&[0]).unwrap();
        ref_view.save(TableOptions::new(&ref_path)).unwrap();
        let reopened_ref = Table::open(TableOptions::new(&ref_path)).unwrap();
        assert_eq!(
            reopened_ref
                .column_accessor("vis")
                .unwrap()
                .array_cells_fixed_2d_typed_uncached(&[0], [2, 3])
                .unwrap(),
            None
        );

        let concat =
            ConcatTable::new(vec![Table::open(TableOptions::new(&plain_path)).unwrap()]).unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();
        let reopened_concat = Table::open(TableOptions::new(&concat_path)).unwrap();
        assert_eq!(
            reopened_concat
                .column_accessor("vis")
                .unwrap()
                .array_cells_fixed_2d_typed_uncached(&[0], [2, 3])
                .unwrap(),
            None
        );
    }

    #[test]
    fn reserve_array_updates_does_not_disable_packed_reads_or_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tiled_reserve");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "vis",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let mut src = Table::with_schema(schema.clone());
        src.add_row(RecordValue::new(vec![RecordField::new(
            "vis",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(vec![2, 3], vec![2.0; 6]).unwrap(),
            )),
        )]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledShapeStMan))
            .unwrap();

        let mut reopened = Table::open(TableOptions::new(&path)).unwrap();
        reopened.reserve_array_cell_updates("vis", 8);
        assert!(
            reopened
                .column_accessor("vis")
                .unwrap()
                .packed_2d_cells_uncached(&[0])
                .unwrap()
                .is_some()
        );

        let table_dat = table_control::read_table_dat(&path.join("table.dat")).unwrap();
        let retained = RetainedTableReadMetadata::open(&path, table_dat).unwrap();
        let mut inner = TableImpl::with_lazy_rows_keywords_and_schema(
            1,
            RecordValue::default(),
            HashMap::new(),
            Some(schema),
            path.clone(),
            Some(retained),
        );
        inner.reserve_pending_array_cells("vis", 8);
        assert!(inner.can_save_packed_array_rows(&path, "vis"));
    }
}
