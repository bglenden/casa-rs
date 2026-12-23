// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed whole-cell access without retaining per-cell ndarray values.

use std::path::Path;

use super::*;
use crate::table::PackedBoolBits2D;

impl TableImpl {
    pub(crate) fn packed_2d_cells_uncached(
        &self,
        column: &str,
        rows: &[usize],
        widen_complex: bool,
    ) -> Result<Option<ArrayValue>, TableError> {
        if self.loaded_rows.get().is_some()
            || self.rows_reshaped()
            || self.pending_array_cells.by_column.contains_key(column)
        {
            return Ok(None);
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let Some(metadata) = source.read_metadata.get() else {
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
        if self.loaded_rows.get().is_some()
            || self.rows_reshaped()
            || self.pending_array_cells.by_column.contains_key(column)
        {
            return Ok(None);
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let Some(metadata) = source.read_metadata.get() else {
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
        if self.loaded_rows.get().is_some()
            || self.rows_reshaped()
            || self.pending_array_cells.by_column.contains_key(column)
        {
            return Ok(None);
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let Some(metadata) = source.read_metadata.get() else {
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
            && !self.pending_array_cells.by_column.contains_key(column)
            // A loaded array column can contain edits outside the selection.
            && !self.loaded_array_columns.get(column).is_some_and(|cache| cache.get().is_some())
            && self.lazy_rows.as_ref().is_some_and(|source| source.path == path)
    }

    pub(crate) fn fixed_2d_cells_uncached(
        &self,
        column: &str,
        rows: &[usize],
        shape: [usize; 2],
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        if self.loaded_rows.get().is_some()
            || self.pending_array_cells.by_column.contains_key(column)
        {
            return Ok(None);
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let metadata = source.read_metadata()?;
        CompositeStorage
            .load_fixed_2d_from_plain(&source.path, &metadata.table_dat, column, rows, shape)
            .map_err(|error| {
                TableError::Storage(format!(
                    "failed to read fixed-shape column {column}: {error}"
                ))
            })
    }
}
