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

    /// Whether independent solution intervals may be solved on the rayon
    /// pool: not under a one-worker limit, while a parity trace is written in
    /// interval order, or while a test observer (thread-local) watches.
    pub(crate) fn parallel_groups(self) -> bool {
        #[cfg(feature = "solve-test-hooks")]
        let observing = crate::solve_test_hooks::is_observing();
        #[cfg(not(feature = "solve-test-hooks"))]
        let observing = false;
        self.max_workers != Some(1) && self.trace_path.is_none() && !observing
    }

    /// Solve independent solution intervals with one implementation for
    /// the serial and parallel schedules. `init` makes per-worker scratch
    /// state (for example FFT plans); `solve` must depend only on its item and
    /// that reusable scratch, so both schedules give identical results.
    /// Results keep the order of `items`; any error ends the run.
    pub(crate) fn map_groups<T, S, R, E>(
        self,
        items: Vec<T>,
        init: impl Fn() -> S + Sync + Send,
        solve: impl Fn(&mut S, T) -> Result<R, E> + Sync + Send,
    ) -> Result<Vec<R>, E>
    where
        T: Send,
        R: Send,
        E: Send + From<GainSolveError>,
    {
        if items.len() >= 2 && self.parallel_groups() {
            use rayon::prelude::*;
            items
                .into_par_iter()
                .map_init(&init, |state, item| {
                    self.check()?;
                    solve(state, item)
                })
                .collect()
        } else {
            let mut state = init();
            items
                .into_iter()
                .map(|item| {
                    self.check()?;
                    solve(&mut state, item)
                })
                .collect()
        }
    }

    #[cfg(feature = "solve-test-hooks")]
    pub(crate) fn observe(self, checkpoint: crate::solve_test_hooks::Checkpoint) {
        if self.cancellation.is_some() {
            crate::solve_test_hooks::observe(checkpoint);
        }
    }
}
