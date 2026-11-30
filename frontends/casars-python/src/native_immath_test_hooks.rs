// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in SIGINT injection at native immath checkpoints.

use std::cell::Cell;
use std::sync::mpsc::Sender;

use casa_imageanalysis::immath_test_hooks::{Checkpoint, ExpressionCheckpoint, with_observer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::native_tasks::{WorkerMessage, signal_test_worker};

thread_local! {
    static NEXT_IMMATH: Cell<Option<Checkpoint>> = const { Cell::new(None) };
}

#[pyfunction]
pub(crate) fn _arm_immath_test(stage: &str) -> PyResult<()> {
    NEXT_IMMATH.set(Some(match stage {
        "expression-tile" => Checkpoint::Expression(ExpressionCheckpoint::ExpressionTile),
        "reduction-tile" => Checkpoint::Expression(ExpressionCheckpoint::ReductionTile),
        "conversion-tile" => Checkpoint::ConversionTile,
        "polarization-tile" => Checkpoint::PolarizationTile,
        "before-publication" => Checkpoint::BeforePublication,
        "publication-accepted" => Checkpoint::PublicationAccepted,
        _ => return Err(PyValueError::new_err("unknown immath test checkpoint")),
    }));
    Ok(())
}

pub(super) fn take(surface: &str) -> Option<Checkpoint> {
    if surface == "immath" {
        NEXT_IMMATH.take()
    } else {
        None
    }
}

pub(super) fn run<T>(
    interruption: Option<Checkpoint>,
    sender: &Sender<WorkerMessage>,
    run: impl FnOnce() -> T,
) -> T {
    let Some(interruption) = interruption else {
        return run();
    };
    let sender = sender.clone();
    let signalled = Cell::new(false);
    with_observer(
        move |checkpoint| {
            tracing::debug!("immath test checkpoint {checkpoint:?}");
            if checkpoint == interruption && !signalled.replace(true) {
                signal_test_worker(&sender);
            }
        },
        run,
    )
}
