// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded parallel task execution trait decoupled from runtime thread pools.

/// Executes independent mutable work items on caller-provided workers.
pub trait TaskRunner {
    /// Run `op` on every item of `items`, returning the first error in item order.
    ///
    /// # Errors
    ///
    /// Returns the first `Err` produced by `op` across items.
    fn run_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E>;

    /// Maximum concurrent workers this runner uses (at least `1`).
    #[must_use]
    fn parallelism(&self) -> usize {
        1
    }
}

/// Sequential [`TaskRunner`] running inline on the calling thread.
pub(crate) struct SerialRunner;

impl TaskRunner for SerialRunner {
    fn run_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        items
            .iter_mut()
            .enumerate()
            .try_for_each(|(index, item)| op(index, item))
    }
}
