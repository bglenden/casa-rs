// SPDX-License-Identifier: LGPL-3.0-or-later

//! Wideband multi-term primary-beam correction and spectral-index calculation
//! (`widebandpbcor` task, #2699).
//!
//! Computes frequency-dependent primary beams at selected spectral windows and
//! channels, fits per-pixel Taylor polynomial approximations to the primary beam
//! spectrum, divides the multi-term Taylor sky images by the primary-beam
//! polynomial, and calculates spectral index (`alpha`), spectral index error
//! (`alpha.error`), and spectral curvature (`beta`).

mod pb_cube;
mod request;
mod run;
#[cfg(test)]
mod tests;

pub use request::{WidebandPbcorAction, WidebandPbcorRequest, default_widebandpbcor_parameters};
pub use run::{
    WidebandPbcorError, WidebandPbcorOutcome, wideband_pbcor, wideband_pbcor_with_context,
};
