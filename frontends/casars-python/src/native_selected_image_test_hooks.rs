// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in SIGINT injection at native selected-image checkpoints.

use std::cell::Cell;
use std::sync::mpsc::Sender;

use casa_imageanalysis::selected_image_test_hooks::{Checkpoint, with_observer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::native_tasks::{WorkerMessage, signal_test_worker};

thread_local! {
    static NEXT_SELECTED: Cell<Option<(&'static str, Checkpoint)>> = const { Cell::new(None) };
}

#[pyfunction]
pub(crate) fn _arm_selected_image_test(surface: &str, stage: &str) -> PyResult<()> {
    let surface = match surface {
        "impbcor" => "impbcor",
        "imsubimage" => "imsubimage",
        "impv" => "impv",
        "feather" => "feather",
        _ => return Err(PyValueError::new_err("unknown selected-image task")),
    };
    let checkpoint = match (surface, stage) {
        ("impbcor", "tile") => Checkpoint::PbcorTile,
        ("imsubimage", "mask-tile") => Checkpoint::SubimageMaskTile,
        ("imsubimage", "pixel-tile") => Checkpoint::SubimagePixelTile,
        ("impv", "offset-batch") => Checkpoint::PvOffsetBatch,
        ("feather", "aligned-direction-block") => Checkpoint::AlignedDirectionBlock,
        ("feather", "filter-block") => Checkpoint::FeatherFilterBlock,
        ("feather", "combine-block") => Checkpoint::FeatherCombineBlock,
        (_, "before-publication") => Checkpoint::BeforePublication,
        (_, "publication-accepted") => Checkpoint::PublicationAccepted,
        _ => {
            return Err(PyValueError::new_err(
                "unknown selected-image test checkpoint",
            ));
        }
    };
    NEXT_SELECTED.set(Some((surface, checkpoint)));
    Ok(())
}

pub(super) fn take(surface: &str) -> Option<Checkpoint> {
    let (armed, checkpoint) = NEXT_SELECTED.get()?;
    if armed == surface {
        NEXT_SELECTED.take();
        Some(checkpoint)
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
            tracing::debug!("selected image test checkpoint {checkpoint:?}");
            if checkpoint == interruption && !signalled.replace(true) {
                signal_test_worker(&sender);
            }
        },
        run,
    )
}
