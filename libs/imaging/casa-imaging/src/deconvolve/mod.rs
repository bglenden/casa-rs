// SPDX-License-Identifier: LGPL-3.0-or-later

//! Image-domain deconvolution (`deconvolve` task, #2698).
//!
//! Runs minor-cycle deconvolution and optional restoration on existing
//! `.psf` and `.residual` images (`.psf.tt0..` / `.residual.tt0..` for
//! `mtmfs`) without MeasurementSet visibilities or major cycles, reusing
//! `casa-imaging-model`, `casa-imaging-deconvolution`, `casa-imaging-runtime`,
//! and `casa-imaging-products`.

mod inspect;
mod memory;
mod request;
mod run;
#[cfg(test)]
mod tests;

pub use request::{DeconvolveRequest, default_deconvolve_parameters};
pub use run::{DeconvolveError, DeconvolveOutcome, execute_deconvolve};
