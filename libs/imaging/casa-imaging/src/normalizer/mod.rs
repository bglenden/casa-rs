// SPDX-License-Identifier: LGPL-3.0-or-later
//! Saved synthesis products for modular CLEAN (`synthesisnormalizer`).
//!
//! Each operation acquires image locks only for the duration of the call and
//! drops them on return.
//!
//! # Retained memory counting law
//!
//! Let $P = n_x \cdot n_y$ be one 2D spatial plane ($4P$ bytes in `f32`, $8P$
//! bytes in `f64`). Every operation streams one 2D plane (or one facet sub-plane
//! of $P / F^2$ pixels for $F \times F$ facets) at a time, so retained heap
//! scratch stays $O(P)$ independent of channel count $C$, polarization count
//! $S$, Taylor term count $T$, density map count $M$, and partition count $K$:
//!
//! - **Single-grid fast path** ($T=1, F=1, S=1, C=1$, 4D `.gridwt`): retains at
//!   most 2 `f32` planes ($8P$ bytes) for gather/scatter, or 2 `f32` planes plus
//!   one temporary `f64` weight vector ($16P$ bytes) for weighted normalization,
//!   plus open image tile caches.
//! - **Cube, multi-polarization, multi-term, and faceted gather/scatter**:
//!   retains at most 2 `f32` spatial planes ($8P$ bytes), $O(M)$ `f64` Briggs
//!   squared-norm accumulators ($16M$ bytes), and $O(1)$ open partition handles
//!   at a time.
//! - **Cube, multi-term, and faceted normalization**: retains at most 2 spatial
//!   planes (or 2 facet sub-planes of $4P / F^2$ bytes each) plus one `f64`
//!   weight slice ($8P / F^2$ bytes), `sumwt` ($4 F^2 S C$ bytes), and $O(S C)$
//!   fitted restoring beams (`ensure_beam_set`). Generated `mask0` updates stream
//!   one `[nx, ny, 1, 1]` boolean slice ($P$ bytes) at a time.

mod gather;
mod io;
mod ops;
#[cfg(test)]
mod tests;

use casa_images::ImageError;
use casa_imaging_model::ProductNormalization;
use std::path::PathBuf;

/// Image-store term layout for modular synthesis normalization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StoreKind {
    /// Single-term image store (`SIImageStore`: `.psf`, `.residual`, …).
    #[default]
    Single,
    /// Multi-term Taylor image store (`SIImageStoreMultiTerm`: `.psf.tt0`, …).
    MultiTerm {
        /// Number of Taylor coefficients (`nterms >= 1`).
        terms: usize,
    },
}

/// Persistent image-store identity. Handles share paths, never borrowed image locks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Store {
    /// Product name without suffix.
    pub prefix: PathBuf,
    /// Existing partition stores, in addition order.
    pub parts: Vec<PathBuf>,
    /// Single-term or multi-term (`mtmfs`) store layout.
    pub kind: StoreKind,
    /// Facets per side (`facets × facets` spatial sub-images; `1` for unfaceted).
    pub facets: usize,
    /// Whether this store is configured for single-dish products.
    pub single_dish: bool,
}

impl Store {
    /// Construct an unfaceted, single-term store with no input partitions.
    #[must_use]
    pub fn single(prefix: PathBuf) -> Self {
        Self {
            prefix,
            parts: Vec::new(),
            kind: StoreKind::Single,
            facets: 1,
            single_dish: false,
        }
    }

    /// Combine full-size images from the specified input partitions.
    pub fn gather(&self, what: Gather) -> Result<(), ImageError> {
        gather::gather(self, what)
    }

    /// Copy the model or density to every partition after checking each shape.
    pub fn scatter(&self, density: bool) -> Result<String, ImageError> {
        gather::scatter(self, density)
    }

    /// Fit the PSF beam set after a separate gathering or normalization step.
    pub fn fit(&self, cutoff: f32) -> Result<(), ImageError> {
        ops::fit_psf_beamset(self, cutoff)
    }

    /// Normalize one saved synthesis product family in place.
    pub fn normalize(&self, p: Parameters, op: Operation) -> Result<(), ImageError> {
        ops::normalize(self, p, op)
    }
}

/// Parameters of a normalization pass.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Parameters {
    /// Signed primary-beam threshold.
    pub limit: f32,
    /// PSF main-lobe fit cutoff.
    pub cutoff: f32,
    /// Requested residual units.
    pub mode: ProductNormalization,
}

/// Operation on a saved synthesis product.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    /// Normalize a PSF by its peak and update its beam set.
    Psf,
    /// Divide the sensitivity image by the sum of weights.
    Weight,
    /// Compute the primary beam.
    Beam,
    /// Convert a residual, optionally in single-dish units.
    Residual(bool),
    /// Convert a model to physical units.
    Divide,
    /// Convert a model to apparent units.
    Multiply,
}

/// Product family to sum over existing part images.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gather {
    /// PSF and weights.
    Psf,
    /// Residuals only.
    Residual,
    /// Gridded weights.
    Density,
}
