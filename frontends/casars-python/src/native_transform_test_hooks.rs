// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private signal harness for the opt-in transform test build.

use std::cell::Cell;
use std::sync::mpsc::Sender;

use casa_mstransform::test_hooks::{Checkpoint, with_single_row_batches};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::native_tasks::{WorkerMessage, signal_test_worker};

#[derive(Clone, Copy)]
pub(super) enum Control {
    Observe,
    Interrupt(Checkpoint),
}

thread_local! {
    static NEXT_TRANSFORM: Cell<Option<Control>> = const { Cell::new(None) };
}

#[pyfunction]
pub(crate) fn _arm_transform_test(mode: &str) -> PyResult<()> {
    let control = match mode {
        "observe" => Control::Observe,
        "selection-facts" => Control::Interrupt(Checkpoint::SelectionFactsFinished(2)),
        "timerange-scan" => Control::Interrupt(Checkpoint::TimeDefaultFinished(2)),
        "timerange-flags" => Control::Interrupt(Checkpoint::TimeDefaultFinished(1)),
        "ordinary-order" => Control::Interrupt(Checkpoint::OrderKeysProjected("OBSERVATION_ID", 2)),
        "mms-partition-scan" => Control::Interrupt(Checkpoint::MultiMsPartitionScanRead(2)),
        "mms-inventory" => Control::Interrupt(Checkpoint::MultiMsInventoryRead),
        "mms-scan-span" => Control::Interrupt(Checkpoint::MultiMsSpanScansRead),
        "scalar" => Control::Interrupt(Checkpoint::ScalarChunkStaged),
        "visibility" => Control::Interrupt(Checkpoint::VisibilityBatchStaged(0)),
        "time-flags" => Control::Interrupt(Checkpoint::FlagReadFinished(2)),
        "time-metadata" => Control::Interrupt(Checkpoint::TimeMetadataFinished(2)),
        "time-output-metadata" => {
            Control::Interrupt(Checkpoint::OutputMetadataFinished("FIELD_ID", 2))
        }
        "time-input" => Control::Interrupt(Checkpoint::TimeInputAccumulated(2)),
        "before-publication" => Control::Interrupt(Checkpoint::BeforePublication),
        "before-tool-publication" => Control::Interrupt(Checkpoint::BeforeToolPublication),
        _ => return Err(PyValueError::new_err("unknown transform test checkpoint")),
    };
    NEXT_TRANSFORM.set(Some(control));
    Ok(())
}

pub(super) fn take(surface: &str) -> Option<Control> {
    if matches!(surface, "mstransform" | "split") {
        NEXT_TRANSFORM.take()
    } else {
        None
    }
}

pub(super) fn run<T>(
    control: Option<Control>,
    sender: &Sender<WorkerMessage>,
    run: impl FnOnce() -> T,
) -> T {
    let Some(control) = control else {
        return run();
    };
    let sender = sender.clone();
    let sent = Cell::new(false);
    with_single_row_batches(
        move |checkpoint| {
            tracing::debug!("transform test checkpoint {checkpoint:?}");
            if matches!(control, Control::Interrupt(target) if target == checkpoint)
                && !sent.replace(true)
            {
                signal_test_worker(&sender);
            }
        },
        run,
    )
}
