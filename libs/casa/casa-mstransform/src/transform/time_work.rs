// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cooperative boundaries for reading and computing a time-averaged transform.

use casa_core::cancellation::Cancellation;
use casa_ms::TARGET_BATCH_BYTES;

use super::MsTransformError;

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
}
