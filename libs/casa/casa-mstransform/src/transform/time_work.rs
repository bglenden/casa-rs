// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cooperative boundaries for reading and computing a time-averaged transform.

use casa_core::cancellation::Cancellation;
use casa_ms::TARGET_BATCH_BYTES;
use casa_tables::{Table, TableError};

use super::{MsTransformError, scalar_i32};

pub(super) const COMPUTE_ROWS: usize = 256;
pub(super) const METADATA_ROWS: usize = 4096;

#[derive(Clone, Copy)]
pub(super) struct TimeWork<'a>(pub(super) Option<&'a Cancellation>);

impl TimeWork<'_> {
    pub(super) fn check(self) -> Result<(), MsTransformError> {
        if self.0.is_some_and(Cancellation::is_cancelled) {
            return Err(MsTransformError::Interrupted);
        }
        Ok(())
    }

    pub(super) fn read_rows(self, planned: usize, bytes_per_row: usize) -> usize {
        if self.0.is_none() {
            return planned.max(1);
        }
        // Keep the existing resource limit and admit one wide row when it
        // exceeds the target. The target bounds reads of whole selected cells.
        let rows = (TARGET_BATCH_BYTES / bytes_per_row.max(1))
            .clamp(1, METADATA_ROWS)
            .min(planned.max(1));
        #[cfg(feature = "transform-test-hooks")]
        let rows = super::test_hooks::limit_time_rows(rows);
        rows
    }

    pub(super) fn visit_output_keys(
        self,
        table: &Table,
        name: &'static str,
        rows: &[usize],
        error: impl Fn(TableError) -> MsTransformError,
        mut visit: impl FnMut(usize, i32),
    ) -> Result<(), MsTransformError> {
        let column = table.column_accessor(name).map_err(&error)?;
        let mut index = 0;
        for block in rows.chunks(self.read_rows(rows.len(), size_of::<i32>())) {
            self.check()?;
            #[cfg(feature = "transform-test-hooks")]
            super::test_hooks::notify(super::test_hooks::Checkpoint::OutputMetadataStarted(
                name,
                block.len(),
            ));
            let values = column.scalar_cells_owned_for_rows(block).map_err(&error)?;
            for (value, &row) in values.into_iter().zip(block) {
                visit(index, scalar_i32(value.as_ref(), name, row)?);
                index += 1;
            }
            #[cfg(feature = "transform-test-hooks")]
            super::test_hooks::notify(super::test_hooks::Checkpoint::OutputMetadataFinished(
                name,
                block.len(),
            ));
        }
        self.check()
    }
}
