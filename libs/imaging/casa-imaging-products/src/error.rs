// SPDX-License-Identifier: LGPL-3.0-or-later

//! Exact failure reasons for continuum product construction and output.

use std::path::PathBuf;

use casa_imaging_model::{ProductRole, ProductTerm};
use thiserror::Error;

/// Why product planning, generation or writing failed.
#[derive(Debug, Error)]
pub enum ProductsError {
    /// A product image could not be created, written or saved.
    #[error("writing {}: {source}", path.display())]
    Image {
        /// The image's published path.
        path: PathBuf,
        /// What the image layer reported.
        #[source]
        source: casa_images::ImageError,
    },
    /// Staging or replacing a product image failed.
    #[error("{operation} {}: {source}", path.display())]
    Io {
        /// What the writer was doing.
        operation: &'static str,
        /// The directory or image it was doing it to.
        path: PathBuf,
        /// What the system reported.
        #[source]
        source: std::io::Error,
    },
    /// An existing product image or one of its subtables is held open and
    /// cannot be replaced.
    #[error("cannot replace {} while {} is open ({reason})", path.display(), table.display())]
    ImageInUse {
        /// The product image target path.
        path: PathBuf,
        /// The image or subtable (`mask0`, `logtable`, ...) held open.
        table: PathBuf,
        /// Why replacement was refused.
        reason: String,
    },
    /// A product window exceeded its shape or admitted capacity.
    #[error("product window exceeds its admitted shape or capacity")]
    InvalidWindow,
    /// Ordered product coverage was missing, repeated, or reordered.
    #[error("product window coverage requires channel {expected}, found {actual}")]
    WindowCoverage {
        /// Next required channel, or complete channel count at output finish.
        expected: usize,
        /// Actual start or completed channel count.
        actual: usize,
    },
    /// An authoritative Normal State window could not be read.
    #[error(transparent)]
    NormalAccess(#[from] casa_imaging_deconvolution::NormalStateError),
    /// An authoritative model plane could not be read for product generation.
    #[error(transparent)]
    ModelAccess(#[from] casa_imaging_deconvolution::ModelLifecycleError),
    /// A direction-dependent sensitivity plane has no positive value: no
    /// weighted sample reached it.
    #[error("the sensitivity plane has no positive support")]
    UnsupportedSensitivity,
    /// Direction-dependent image units need flat-noise or flat-sky
    /// normalization.
    #[error("direction-dependent image units need flat-noise or flat-sky normalization")]
    UnsupportedNormalization,
    /// Production controls were outside their validated ranges.
    #[error("continuum production controls are invalid")]
    InvalidControls,
    /// The compiled problem asks for a product rule these products do not
    /// implement.
    #[error("the compiled problem asks for a product rule the products do not implement")]
    UnsupportedProblem,
    /// A supplied Taylor primary beam is invalid or does not belong to a Taylor family.
    #[error(
        "a supplied Taylor primary beam must be finite, non-negative, and belong to a Taylor family"
    )]
    InvalidTaylorPrimaryBeam,
    /// The supplied cube correction beam or its normal state is invalid.
    #[error(
        "a cube Taylor primary beam needs a finite non-negative plane and a single-domain, single-polarization cube"
    )]
    InvalidCubeTaylorPrimaryBeam,
    /// The saved primary beam contains an invalid value.
    #[error("the saved mosaic primary beam contains a negative or non-finite value")]
    InvalidSavedMosaicBeam,
    /// The saved mosaic PB does not match the dimensions of the normal state.
    #[error("saved mosaic PB shape {saved:?} does not match the image grid {expected:?}")]
    SavedMosaicBeamShape {
        /// Saved CASA image axes.
        saved: [usize; 4],
        /// Expected CASA image axes.
        expected: [usize; 4],
    },
    /// The saved primary beam image or its default mask could not be read.
    #[error("reading saved mosaic primary beam {}: {source}", path.display())]
    SavedMosaicBeam {
        /// Path to the saved CASA image.
        path: PathBuf,
        /// Image or mask read error.
        #[source]
        source: casa_images::ImageError,
    },
    /// A supplied Taylor residual normalization divisor is invalid.
    #[error("Taylor residual normalization needs a positive finite divisor and a Taylor family")]
    InvalidTaylorResidualSumWeight,
    /// A cube-to-Taylor image reduction received invalid data.
    #[error(
        "Taylor moment reduction needs valid matching planes, frequencies, weights and positive support"
    )]
    InvalidTaylorMomentReduction,
    /// A cube-to-Taylor primary-beam reduction received invalid data.
    #[error(
        "Taylor primary-beam reduction needs matching finite non-negative planes and weights and a positive finite total"
    )]
    InvalidTaylorBeamReduction,
    /// A PB product or PB-masked member was planned without a primary-beam
    /// model in the controls.
    #[error("a primary-beam product or mask needs a primary-beam model")]
    MissingPrimaryBeamModel,
    /// Restoring beams that do not form the channel × Stokes grid casacore
    /// requires of an image's beam set (`ImageInfo::checkBeamSet`).
    #[error("{beams} restoring beams do not form a grid of {channels} channels")]
    BeamGrid {
        /// Beams given for the image's planes.
        beams: usize,
        /// The image's channels.
        channels: usize,
    },
    /// The selected beam law cannot represent an output channel's frequency.
    #[error(
        "primary-beam model {model:?} does not support output channel {output_channel} at {frequency_hz} Hz"
    )]
    UnsupportedPrimaryBeamFrequency {
        /// Explicitly selected primary-beam law.
        model: crate::AnalyticPrimaryBeamModel,
        /// Zero-based output channel, after spectral coordinate conversion.
        output_channel: usize,
        /// Output channel centre, in Hz.
        frequency_hz: f64,
    },
    /// The product list publishes a role the products cannot produce.
    #[error("product role {role:?} cannot be produced")]
    UnsupportedProductRole {
        /// The first unsupported role encountered.
        role: ProductRole,
    },
    /// A Taylor term other than the zeroth coefficient was requested.
    #[error("Taylor term {term:?} exceeds the nterms=1 continuum algorithm catalog")]
    UnsupportedTaylorTerm {
        /// The offending Taylor term.
        term: ProductTerm,
    },
    /// A Taylor run can normalize its products only with finite positive
    /// principal sums of weights.
    #[error(
        "Taylor products require finite positive principal sums of weights. Received {sum_weight}."
    )]
    PrincipalSumWeight {
        /// The principal sum of weights.
        sum_weight: f64,
    },
    /// A produced payload length disagreed with its declared shape.
    #[error("member payload requires {expected} values but carries {actual}")]
    PayloadLengthMismatch {
        /// Shape-derived value count.
        expected: usize,
        /// Actual payload length.
        actual: usize,
    },
    /// Beam fitting failed for products that carry fitted beam metadata.
    #[error("restoring-beam fitting failed: {0}")]
    BeamFitFailed(String),
    /// Solver arithmetic produced a non-finite product value.
    #[error("product arithmetic generated a non-finite value")]
    GeneratedNonfinite,
    /// Checked product-generation resource arithmetic exceeded `u64`.
    #[error("continuum generation demand overflowed while calculating {0}")]
    ResourceDemandOverflow(&'static str),
}
