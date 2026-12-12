// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]
//!
//! <details>
//! <summary>API details</summary>
//!
//! Imaging execution: host resources and per-phase
//! admission, the process allocator that keeps the footprint to what is
//! admitted, the major-cycle pass on the bounded worker team, cooperative
//! cancellation, the paged cube state, the minor-cycle adapter and the run
//! summary.
//!
//! </details>

mod allocator;
mod cube_state;
mod managed_cube_blocks;
mod managed_model;
mod managed_normal;
mod minor;
pub mod pass;
mod resources;
mod source_access;
mod summary;

pub use allocator::{RETURNED_BLOCK_BYTES, ReturningAllocator};
pub use cube_state::CubeState;
pub use minor::{
    EndResidualPlane, MinorCycleOutcome, MinorCycleRunError, MinorCycleSetup, MinorCycleSummary,
    MinorLayout, PlaneCycleRow, PreparedMinorCycle, PsfCache, RESULT_TERM_BYTES, TracedComponent,
    dense_plane_bytes, dense_window_bytes, mask_bytes, prepare_bytes, prepare_bytes_for,
    prepare_minor_cycle, prepare_minor_cycle_with_residual_masks, psf_cache_bytes, result_bytes,
    run_bytes, run_bytes_for, run_minor_cycle,
};
pub use resources::{
    Admission, Admitted, CoreAllocation, Demand, HostError, HostResources, OwnerBytes, Reservation,
    ReservationWindow, ResourcePolicy, STREAM_PRODUCERS, admit, admit_owned, admit_with_extra,
    charge_process_caches, free_memory, process_cache_bytes, reserved_memory,
};
pub use source_access::{BOOTSTRAP_SOURCE_BYTES, FRAME_MARGIN, row_layout};
pub use summary::{
    Cancelled, Diagnostics, Phase, RunStatus, RunSummary, SCIENCE_TRACE, STAGE_TIMING,
    SummaryTarget, run_phase,
};
