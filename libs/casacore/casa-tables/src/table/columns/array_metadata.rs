// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded header-only array inspection through a column capability.
use std::borrow::Cow;

use super::*;

impl TableColumn<'_> {
    /// Storage workspace for a shape-checked StandardStMan, IncrementalStMan or StManAipsIO array read,
    /// beyond the selected cells and their row/cell slots.
    #[doc(hidden)]
    pub fn checked_array_workspace_bytes(&self) -> Result<usize, TableError> {
        self.table.inner.checked_array_workspace_bytes(&self.column)
    }

    /// Temporary StandardStMan metadata and selected-row workspace for a
    /// sparse array write, excluding array payloads. `None` indicates a
    /// layout that would require a group rewrite.
    #[doc(hidden)]
    pub fn standard_array_write_workspace_bytes(
        &self,
        selected_rows: usize,
    ) -> Result<Option<usize>, TableError> {
        self.table
            .inner
            .standard_array_write_workspace_bytes(&self.column, selected_rows)
    }

    /// Bytes held by StandardStMan's string payload buckets for this
    /// column's manager, if retained.
    #[doc(hidden)]
    pub fn standard_string_bucket_bytes(&self) -> Option<usize> {
        self.table.inner.standard_string_bucket_bytes(&self.column)
    }

    /// Read persisted StandardStMan, IncrementalStMan or StManAipsIO cells with an admitted shape. A
    /// defined cell with a different shape is refused before payload reads.
    /// The table's caller must hold its write or read lock.
    #[doc(hidden)]
    pub fn read_checked_array_cells_with_shape(
        &self,
        rows: &[usize],
        shape: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        self.table.require_rows(rows)?;
        self.table
            .inner
            .checked_array_cells_with_shape(&self.column, rows, shape)
    }

    /// Upper bound on tiled I/O scratch for one uncached array-cell read,
    /// apart from the cell and its decoded output. Inspects storage headers
    /// only, including the physical column of a compressed complex array.
    /// Returns zero for in-memory columns and non-tiled managers.
    ///
    /// The bound includes decoded tiles, transient shared-tile copies and
    /// file read-ahead; it does not include table metadata or process caches.
    pub fn array_cell_read_buffer_bytes(&self) -> Result<usize, TableError> {
        let Some(path) = self.table.path() else {
            return Ok(0);
        };
        crate::storage::CompositeStorage
            .array_cell_read_buffer_bytes(path, &self.shape_column()?)
            .map_err(TableError::from)
    }

    /// Column-wide bound on fixed tiled I/O scratch for a batch of distinct
    /// physical rows. This excludes decoded output cells, row selection
    /// metadata and shared table caches. Reads storage headers only.
    /// Non-tiled and in-memory columns return zero.
    ///
    /// # Errors
    /// The backing column or its storage metadata could not be resolved.
    pub fn array_batch_read_buffer_bytes(&self) -> Result<usize, TableError> {
        self.table
            .inner
            .array_batch_read_buffer_bytes(&self.shape_column()?)
    }

    /// Returns whether an array cell is defined without reading its payload or
    /// populating the table-level row cache.
    ///
    /// The metadata-only probe uses the backing column for compressed
    /// arrays and requires a supported lazy, disk-backed manager.
    pub fn array_cell_is_defined_uncached(&self, row_index: usize) -> Result<bool, TableError> {
        self.table.require_row(row_index)?;
        let column = self.uncached_metadata_column()?;
        self.table
            .inner
            .array_cell_is_defined_uncached(row_index, &column)
    }

    /// Reports whether a cell holds a nonempty array without loading its payload.
    ///
    /// A cell has content when it is defined, has a rank, and every axis has
    /// positive length. The inspection uses resident values, pending cell edits,
    /// or the backing storage manager's shape metadata.
    ///
    /// # Errors
    /// The row is out of bounds or the storage manager cannot provide a shape
    /// without reading the array payload.
    pub fn array_cell_has_content_uncached(&self, row_index: usize) -> Result<bool, TableError> {
        self.table.require_row(row_index)?;
        let column = if self.table.inner.rows_are_loaded()
            || self.table.inner.pending_array_cells(&self.column).is_some()
        {
            Cow::Borrowed(self.column.as_str())
        } else {
            self.shape_column()?
        };
        self.table
            .inner
            .array_cell_has_content_uncached(row_index, &column)
    }

    /// Retry an unavailable metadata-only TaQL content probe, admitting
    /// temporary storage before reading a Boolean operand. The caller holds
    /// a read lock. Each grant covers one selected read and is reusable.
    /// Returns `None` when this bounded path cannot resolve the expression.
    ///
    /// # Errors
    /// Distinguishes a refused admission from a failed read. Neither should
    /// be retried by materializing the whole table.
    #[doc(hidden)]
    pub fn probe_taql_array_content<E>(
        &self,
        row: usize,
        grant: &mut dyn FnMut(usize) -> Result<(), E>,
    ) -> Result<Option<bool>, ArrayProbeError<E>> {
        if row >= self.table.row_count() || !self.table.inner.can_probe_persisted_expression() {
            return Ok(None);
        }
        let Some((path, metadata)) = self.table.path().zip(
            self.table
                .inner
                .retained_read_metadata()
                .map_err(ArrayProbeError::Read)?,
        ) else {
            return Ok(None);
        };
        let mut refusal = None;
        let content = crate::storage::taql_shapes::probe_content(
            path,
            metadata,
            &self.column,
            row,
            &mut |bytes| {
                if refusal.is_some() {
                    return false;
                }
                refusal = grant(bytes).err();
                refusal.is_none()
            },
        );
        match refusal {
            Some(error) => Err(ArrayProbeError::Refused(error)),
            None => content.map_err(|error| ArrayProbeError::Read(error.into())),
        }
    }

    /// Returns the selected cells' shapes without reading array payloads.
    ///
    /// The result preserves row order and duplicates, and has `None` for
    /// undefined cells. This metadata-only operation requires an unmodified,
    /// lazy disk-backed column in a supported storage manager. It never
    /// falls back to materializing numerical cells or the whole table.
    ///
    /// # Errors
    /// A row is out of bounds, the column is not an array, its manager
    /// lacks metadata-only shapes, or the table has pending cell/row edits.
    ///
    /// # C++ equivalent
    /// `TableColumn::shape(row)` / `ArrayColumn::shape(row)`, using each
    /// manager's shape headers rather than its array-data getter.
    pub fn array_shapes_uncached(
        &self,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, TableError> {
        self.table.require_rows(rows)?;
        let column = self.uncached_metadata_column()?;
        self.table.inner.array_cell_shapes_uncached(&column, rows)
    }

    fn uncached_metadata_column(&self) -> Result<Cow<'_, str>, TableError> {
        if self.table.inner.pending_array_cells(&self.column).is_some() {
            return Ok(Cow::Borrowed(&self.column));
        }
        self.shape_column()
    }

    fn shape_column(&self) -> Result<Cow<'_, str>, TableError> {
        if self.table.is_mapped_visibility(&self.column) {
            let backing = self
                .table
                .mapped_columns()?
                .into_iter()
                .find(|(name, _)| *name == self.column)
                .ok_or_else(|| {
                    TableError::Storage(format!("missing backing column for {}", self.column))
                })?;
            return Ok(Cow::Borrowed(backing.1));
        }
        Ok(match self.table.complex_compression(&self.column)? {
            Some(compression) => Cow::Owned(compression.stored),
            None => Cow::Borrowed(&self.column),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnSchema, DataManagerKind, TableOptions, TableSchema};
    use casa_core::{ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::{ArrayD, IxDyn};

    fn compressed_complex_table(path: &std::path::Path) {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("DATA_COMP", PrimitiveType::Int32, Some(2)),
            ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        // Row 0: undefined compressed cell; Row 1: populated 2x2 cell.
        table.add_row(RecordValue::default()).unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "DATA_COMP",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 2])))),
                ),
                RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                        IxDyn(&[2, 2]),
                        Complex32::new(1.0, -1.0),
                    ))),
                ),
            ]))
            .unwrap();
        table
            .bind_compress_complex_column("DATA", "DATA_COMP", 1.0, 0.0, false)
            .unwrap();
        table
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
    }

    #[test]
    fn compressed_complex_uncached_metadata_sees_pending_and_resident_edits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("compressed_meta");
        compressed_complex_table(&path);

        let populated =
            ArrayValue::Complex32(ArrayD::from_elem(IxDyn(&[2, 2]), Complex32::new(2.0, 3.0)));

        // 1. Lazy pending edit on virtual CompressComplex column DATA.
        let mut lazy = Table::open(TableOptions::new(&path)).unwrap();
        assert!(
            !lazy
                .column_accessor("DATA")
                .unwrap()
                .array_cell_has_content_uncached(0)
                .unwrap()
        );
        {
            let mut row = lazy.row_accessor_mut().prepare(&["DATA"]).unwrap();
            row.seek(0).unwrap();
            row.set_value_at(0, Value::Array(populated.clone()))
                .unwrap();
            row.flush().unwrap();
        }
        let col = lazy.column_accessor("DATA").unwrap();
        assert!(col.array_cell_has_content_uncached(0).unwrap());
        assert!(col.array_cell_is_defined_uncached(0).is_err());
        assert!(col.array_shapes_uncached(&[0]).is_err());

        // 2. Resident edit on virtual CompressComplex column DATA.
        let mut resident = Table::open(TableOptions::new(&path)).unwrap();
        let _ = resident.rows().unwrap();
        resident
            .cell_accessor_mut(0, "DATA")
            .unwrap()
            .set(Value::Array(populated))
            .unwrap();
        assert!(
            resident
                .column_accessor("DATA")
                .unwrap()
                .array_cell_has_content_uncached(0)
                .unwrap()
        );
    }

    #[test]
    fn probe_taql_array_content_checks_bounds_and_residency_before_metadata_read() {
        let dir = tempfile::tempdir().unwrap();
        let plain_path = dir.path().join("plain");
        let ref_path = dir.path().join("ref_tbl");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(1),
        )])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "DATA",
            Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0])),
        )]))
        .unwrap();
        src.save(TableOptions::new(&plain_path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let plain = Table::open(TableOptions::new(&plain_path)).unwrap();
        plain
            .select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();

        // Remove table.dat after opening the RefTable so any unneeded disk read would error.
        let reopened = Table::open(TableOptions::new(&ref_path)).unwrap();
        std::fs::remove_file(ref_path.join("table.dat")).unwrap();
        let col = reopened.column_accessor("DATA").unwrap();
        assert_eq!(
            col.probe_taql_array_content(99, &mut |_| Ok::<_, ()>(()))
                .unwrap(),
            None
        );

        let loaded = Table::open(TableOptions::new(&plain_path)).unwrap();
        let _ = loaded.rows().unwrap();
        assert_eq!(
            loaded
                .column_accessor("DATA")
                .unwrap()
                .probe_taql_array_content(0, &mut |_| Ok::<_, ()>(()))
                .unwrap(),
            None
        );
    }
}
