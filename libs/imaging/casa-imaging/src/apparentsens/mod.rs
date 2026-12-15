// SPDX-License-Identifier: LGPL-3.0-or-later

//! Apparent point-source sensitivity estimation (`apparentsens` task, #2699).
//!
//! Computes the effective RMS point-source sensitivity and its ratio relative
//! to natural weighting from MeasurementSet weights, flags, UVW coordinates,
//! and the requested gridding weight function (`natural`, `uniform`,
//! `superuniform`, `radial`, or `briggs`), without writing image products.

mod request;
pub(crate) mod run;
#[cfg(test)]
mod tests;

pub use request::{ApparentSensRequest, default_apparentsens_parameters};
pub use run::{
    ApparentSensError, ApparentSensOutcome, apparent_sensitivity, apparent_sensitivity_with_context,
};
