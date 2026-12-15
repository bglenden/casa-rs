// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level spectral image analysis task engines (`imreframe`, `imbaseline`, `specfit`,
//! `spxfit`, `specsmooth`, `specflux`).

mod blparam;
pub mod imbaseline;
pub mod imreframe;
mod sp_smoothing;
pub mod specfit;
pub mod specflux;
pub mod specsmooth;
pub mod spxfit;

pub use crate::spatial::common::TaskRegion;
pub use imbaseline::{ImbaselineOutcome, ImbaselineRequest, imbaseline};
pub use imreframe::{ImreframeOutcome, ImreframeRequest, imreframe};
pub use specfit::{ProfileSigmaSource, SpecfitRequest, specfit};
pub use specflux::{SpecfluxOutcome, SpecfluxRequest, specflux};
pub use specsmooth::{SpecsmoothRequest, specsmooth};
pub use spxfit::{SpxDivisor, SpxfitRequest, spxfit};
