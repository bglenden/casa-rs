// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ring slots, arenas, command wrapper, and usage counters for
//! [`super::MetalBackend`].

use std::ops::Range;

use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_metal::MTLCommandBuffer;

use crate::RING;
use crate::device::Buffer;

/// What a backend was asked to dispatch over its life, logged once when it
/// drops if it was made with stage timing: the work is counted before it is
/// dispatched, so after a failure the counts include work the device never
/// did, and `failed` says so. `predicted` counts the samples of
/// `Work::Predict` dispatches among `samples`. Also the host's
/// preparation time and its waits for the device, and the device's time.
#[derive(Default)]
pub(super) struct Usage {
    pub(super) applies: u64,
    pub(super) samples: u64,
    pub(super) predicted: u64,
    pub(super) sub_blocks: u64,
    pub(super) prepare: std::time::Duration,
    pub(super) wait: std::time::Duration,
    /// Seconds the device spent on this backend's commands
    /// (`GPUEndTime − GPUStartTime`, summed), and the host-time span from
    /// the first command's start to the last one's end. Commands of
    /// several backends can run at once, so their sums can exceed the
    /// wall time.
    pub(super) gpu: f64,
    /// Subset of device command time spent on compensated grid folds.
    fold_gpu: f64,
    /// Subset of host preparation spent copying gridding inputs into shared memory.
    pub(super) copy: std::time::Duration,
    /// Complex cells the device visits in fold commands.
    pub(super) fold_cells: u64,
    pub(super) gpu_span: Option<(f64, f64)>,
    pub(super) uploaded_cells: u64,
    pub(super) failed: bool,
}

impl Usage {
    pub(super) fn log(&self) {
        let Usage {
            applies,
            samples,
            predicted,
            sub_blocks,
            prepare,
            wait,
            gpu,
            gpu_span,
            uploaded_cells,
            failed,
            fold_gpu,
            copy,
            fold_cells,
        } = *self;
        if applies > 0 {
            tracing::info!(
                target: crate::METAL_STAGE_TIMING,
                completed = !failed && !std::thread::panicking(),
                applies,
                samples,
                predicted,
                sub_blocks,
                kernel_cells = uploaded_cells,
                prepare_seconds = prepare.as_secs_f64(),
                wait_seconds = wait.as_secs_f64(),
                copy_seconds = copy.as_secs_f64(),
                gpu_seconds = gpu,
                gpu_work_seconds = gpu - fold_gpu,
                gpu_fold_seconds = fold_gpu,
                fold_cells,
                gpu_span_seconds = gpu_span.map_or(0.0, |(first, last)| last - first),
                "metal backend"
            );
        }
    }

    /// Count a completed command's device time.
    pub(super) fn completed(
        &mut self,
        command: &ProtocolObject<dyn MTLCommandBuffer>,
        is_fold: bool,
    ) {
        let (start, end) = (command.GPUStartTime(), command.GPUEndTime());
        if start > 0.0 && end >= start {
            self.gpu += end - start;
            if is_fold {
                self.fold_gpu += end - start;
            }
            self.gpu_span = Some(self.gpu_span.map_or((start, end), |(first, last)| {
                (first.min(start), last.max(end))
            }));
        }
    }
}

/// One ring slot: the buffers of one sub-block and the command using them.
pub(super) struct Slot {
    pub(super) command: Option<Command>,
    pub(super) fold_command: Option<Command>,
    /// Whether the command's output is read back; a grid-only command,
    /// perhaps left running by an earlier `apply`, is only waited for.
    pub(super) reads_back: bool,
    pub(super) range: Range<usize>,
    pub(super) capacity: usize,
    pub(super) npol: usize,
    pub(super) records: Buffer,
    pub(super) values: Buffer,
    pub(super) weights: Buffer,
    pub(super) norms: Buffer,
    pub(super) out: Buffer,
    /// Native endpoints of a residual at native channels, or the native
    /// terms of a native model.
    pub(super) sources: Buffer,
}

/// The ring's host allocation, separate from the device buffers it owns.
pub(crate) const fn ring_host_bytes() -> u64 {
    (RING * size_of::<Slot>()) as u64
}

/// A committed command buffer.
#[derive(Clone)]
pub(crate) struct Command(pub(super) Retained<ProtocolObject<dyn MTLCommandBuffer>>);

// SAFETY: a committed command buffer is only waited on and queried, which
// Metal allows from any thread; the backend that owns it is used by one
// thread at a time (`GridBackend` is `Send`, not `Sync`), and a clone handed
// to `DeviceCells::defer` is only waited on.
unsafe impl Send for Command {}

impl Command {
    pub(super) fn wait_until_completed(&self) {
        self.0.waitUntilCompleted();
    }
}
