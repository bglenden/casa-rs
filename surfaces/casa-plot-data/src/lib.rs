// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
//! Feature-gated renderer-neutral plot documents and MeasurementSet plot builders.
//!
//! Import shared types such as [`PlotFigure`] and [`PlotBinaryArray`] directly
//! from `casa_plot_data`, including when `ms` is disabled. With `ms`, use
//! `plot_document` for MeasurementSet document builders and `msexplore` for
//! visibility payloads. The former `MeasurementSetPlot*` aliases for listobs
//! are now `plot::ListObsPlot*`, with builders under `plot::build_listobs_*`.
//! Other feature-specific exports live in `plot_data`, `plotants` and
//! `calibration::plots`.

mod document;
#[cfg(all(test, feature = "ms"))]
mod ms_fixture;

#[cfg(feature = "calibration")]
pub mod calibration;
#[cfg(feature = "ms")]
pub mod msexplore;
#[cfg(feature = "ms")]
pub mod plot;
#[cfg(feature = "ms")]
pub mod plot_data;
#[cfg(feature = "ms")]
pub mod plot_document;
#[cfg(feature = "ms")]
pub(crate) mod plot_visibility;
#[cfg(feature = "ms")]
pub mod plotants;
#[cfg(feature = "simulation")]
pub mod simulation;

pub use document::*;
