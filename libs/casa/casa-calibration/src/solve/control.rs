// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cooperative control for calculation and private calibration-table staging.

use std::path::Path;

use casa_core::cancellation::Cancellation;

use super::GainSolveError;

/// Host runtime controls for one calibration solve.
#[derive(Clone, Copy, Debug, Default)]
pub struct SolveExecutionOptions<'a> {
    /// Cooperative cancellation token.
    pub cancellation: Option<&'a Cancellation>,
    /// Optional worker-thread limit (for example from `RAYON_NUM_THREADS`).
    /// When `None`, the solver uses host parallelism.
    pub max_workers: Option<usize>,
    /// Optional JSONL path for gain-solver parity traces (for example from
    /// `CASA_RS_GAIN_TRACE`).
    pub trace_path: Option<&'a Path>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SolveControl<'a> {
    pub(crate) cancellation: Option<&'a Cancellation>,
    pub(crate) max_workers: Option<usize>,
    pub(crate) trace_path: Option<&'a Path>,
}

impl<'a> SolveControl<'a> {
    pub(crate) fn from_options(options: SolveExecutionOptions<'a>) -> Self {
        Self {
            cancellation: options.cancellation,
            max_workers: options.max_workers,
            trace_path: options.trace_path,
        }
    }

    pub(crate) fn with_cancellation(cancellation: Option<&'a Cancellation>) -> Self {
        Self {
            cancellation,
            max_workers: None,
            trace_path: None,
        }
    }

    pub(crate) fn is_cancelled(self) -> bool {
        self.cancellation.is_some_and(Cancellation::is_cancelled)
    }

    pub(crate) fn check(self) -> Result<(), GainSolveError> {
        if self.is_cancelled() {
            return Err(GainSolveError::Interrupted);
        }
        Ok(())
    }

    #[cfg(feature = "solve-test-hooks")]
    pub(crate) fn observe(self, checkpoint: crate::solve_test_hooks::Checkpoint) {
        if self.cancellation.is_some() {
            crate::solve_test_hooks::observe(checkpoint);
        }
    }
}
