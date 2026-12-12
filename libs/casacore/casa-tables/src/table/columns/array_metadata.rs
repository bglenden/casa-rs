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
        for &row in rows {
            self.table.require_row(row)?;
        }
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
        self.table
            .inner
            .array_cell_is_defined_uncached(row_index, &self.shape_column()?)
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
        self.table
            .inner
            .array_cell_has_content_uncached(row_index, &self.shape_column()?)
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
        let Some((path, metadata)) = self.table.path().zip(
            self.table
                .inner
                .retained_read_metadata()
                .map_err(ArrayProbeError::Read)?,
        ) else {
            return Ok(None);
        };
        if row >= self.table.row_count() || !self.table.inner.can_probe_persisted_expression() {
            return Ok(None);
        }
        let mut refusal = None;
        let content = crate::storage::taql_shapes::probe_content(
            path,
            metadata,
            &self.column,
            row,
            &mut |bytes| {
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
        for &row in rows {
            self.table.require_row(row)?;
        }
        self.table
            .inner
            .array_cell_shapes_uncached(&self.shape_column()?, rows)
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
