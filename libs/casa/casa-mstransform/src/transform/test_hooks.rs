// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in test checkpoints for transform staging.

use std::cell::RefCell;

type Observer = Box<dyn Fn(Checkpoint)>;

thread_local! {
    static CONTROLS: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

/// A boundary reached while operating on the transform's private staging.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checkpoint {
    /// A bounded chunk of a streamed MAIN scalar column was staged.
    ScalarChunkStaged,
    /// Starting a visibility batch at the given zero-based output row.
    VisibilityBatchStarted(usize),
    /// The visibility batch starting at this output row was staged.
    VisibilityBatchStaged(usize),
    /// Finished projecting a block of selected MAIN row facts.
    SelectionFactsFinished(usize),
    /// Finished scanning a block for the timerange default epoch.
    TimeDefaultFinished(usize),
    /// Starting bounded key projection after a bulk ordering-column read.
    OrderKeysStarted(&'static str, usize),
    /// Finished projecting this many row ordering keys.
    OrderKeysProjected(&'static str, usize),
    /// Starting a FLAG filter read of this many selected input rows.
    FlagReadStarted(usize),
    /// Finished reading and checking this many input rows' flags.
    FlagReadFinished(usize),
    /// Starting a time-group metadata read of this many rows.
    TimeMetadataStarted(usize),
    /// The grouping keys for this block have been read.
    TimeMetadataFinished(usize),
    /// Starting to read a grouping column for this many output representatives.
    OutputMetadataStarted(&'static str, usize),
    /// Finished reading a grouping column for this many output representatives.
    OutputMetadataFinished(&'static str, usize),
    /// Starting a read of the inputs to a time accumulator.
    TimeInputStarted(usize),
    /// Visibility and scalar input cells for this block have been read.
    TimeInputRead(usize),
    /// This many input rows have contributed to the time accumulator.
    TimeInputAccumulated(usize),
    /// All writes to private staging finished, before the final rename.
    BeforePublication,
    /// Read a block of scan keys when planning new Multi-MS partitions.
    MultiMsPartitionScanRead(usize),
    /// Finished a block in the first member's spectral-window inventory.
    MultiMsInventoryRead,
    /// Starting a bulk column read for a retained Multi-MS scan-span check.
    MultiMsSpanStarted(&'static str),
    /// Read and projected one member's scan-number column.
    MultiMsSpanScansRead,
    /// Tool staging and private HISTORY are complete, before replacing its destination.
    BeforeToolPublication,
}

struct Restore(Option<Observer>);

impl Drop for Restore {
    fn drop(&mut self) {
        CONTROLS.set(self.0.take());
    }
}

/// Run a transform with single-row batches and a thread-local test observer.
pub fn with_single_row_batches<T>(
    observe: impl Fn(Checkpoint) + 'static,
    run: impl FnOnce() -> T,
) -> T {
    let _restore = Restore(CONTROLS.replace(Some(Box::new(observe))));
    run()
}

pub(super) fn limit_batch_rows(planned: usize) -> usize {
    CONTROLS.with_borrow(|observer| if observer.is_some() { 1 } else { planned })
}

pub(super) fn limit_time_rows(planned: usize) -> usize {
    CONTROLS.with_borrow(|observer| {
        if observer.is_some() {
            planned.min(2)
        } else {
            planned
        }
    })
}

pub(super) fn notify(checkpoint: Checkpoint) {
    CONTROLS.with_borrow(|observer| {
        if let Some(observe) = observer {
            observe(checkpoint);
        }
    });
}

/// Observe legacy tool publication from a lock-free test invocation.
pub fn before_tool_publication() {
    notify(Checkpoint::BeforeToolPublication);
}
