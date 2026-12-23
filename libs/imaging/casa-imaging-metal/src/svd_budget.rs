// SPDX-License-Identifier: LGPL-3.0-or-later
//! Platform-independent byte counting laws for Metal `M = 22` Spheroidal SVD
//! accumulation (`svd_lo + 32 MiB hi_hash`) and pre-convolved forward models
//! (`FC_SVD22_MODEL`), parameterized by [`DeviceCapabilities`] and
//! [`DeviceTuning`].

use casa_imaging_operator::{
    AccumulatorLayout, ConvolutionFunctionSet, DeviceCapabilities, DeviceTuning, GridEdge,
    HermitianSymmetry, KernelNormalisation, Mode, SPHEROIDAL_SUPPORT, SPHEROIDAL_SVD_EY21_MODES,
};

/// Number of symmetric Eckart–Young Spheroidal SVD modes (`EY21` plus `(4, 2)`).
pub(crate) const SVD22_MODES: usize = SPHEROIDAL_SVD_EY21_MODES + 1;
/// Slot count of the sparse atomic `hi` hash table (must match `kernels/svd22.metal`).
pub(crate) const SVD22_HI_HASH_SLOTS: usize = 1 << 22;
/// Total device bytes of `(hi_keys, hi_vals, hi_meta)` (`32 MiB + 16 B`).
pub(crate) const SVD22_HI_HASH_BYTES: u64 =
    (SVD22_HI_HASH_SLOTS * 2 * size_of::<u32>() + 16) as u64;
/// Exact byte size of `struct SvdTables` uploaded once per process (`2,448 B`).
pub(crate) const SVD22_TABLES_BYTES: u64 = 2448;
/// Metal `dispatchThreadgroups` grid Z limit.
pub(crate) const SVD22_MODEL_MAX_GRID_Z: usize = 65_535;

fn svd22_ncomp_for_layout(layout: &AccumulatorLayout) -> Option<u32> {
    if layout.term_range(Mode::Weight).is_some() {
        return None;
    }
    let data_terms = layout.term_range(Mode::Data).map_or(0, |r| r.len());
    let psf_terms = layout.term_range(Mode::Psf).map_or(0, |r| r.len());
    if data_terms == 2 && psf_terms == 3 && layout.terms() == 5 {
        Some(28)
    } else if psf_terms == 0 && data_terms > 0 && layout.terms() == data_terms {
        u32::try_from(data_terms)
            .ok()
            .and_then(|t| t.checked_mul(8))
    } else {
        None
    }
}

/// Actual initial extra device bytes (`svd_lo + 32 MiB hi_hash + constant table`)
/// that [`crate::MetalBackend`] allocates for `svd22` accumulation on `(cf, layout)`
/// under `(capabilities, tuning)`, or `0` when ineligible or over capability caps.
#[must_use]
pub fn svd22_extra_bytes_for(
    cf: &dyn ConvolutionFunctionSet,
    layout: &AccumulatorLayout,
    capabilities: DeviceCapabilities,
    tuning: DeviceTuning,
) -> u64 {
    let taps = usize::from(SPHEROIDAL_SUPPORT);
    let equiv_cells = layout
        .tile()
        .cells()
        .saturating_mul(if layout.is_half_plane() { 2 } else { 1 });
    if !capabilities.supports_svd22
        || !tuning.enable_svd_spheroidal
        || !cf.is_canonical_spheroidal()
        || cf.grid_edge() != GridEdge::Whole
        || cf.normalisation() != KernelNormalisation::UnitSum
        || cf.hermitian_symmetry() != HermitianSymmetry::Even
        || !layout.is_full_grid()
        || layout.pols() != 4
        || layout.planes().is_empty()
        || layout.tile().shape[0] < taps
        || layout.tile().shape[1] < taps
        || equiv_cells < tuning.svd_min_cells
    {
        return 0;
    }
    let Some(ncomp) = svd22_ncomp_for_layout(layout) else {
        return 0;
    };
    let dense_single_term = ncomp == 8;
    if tuning.svd_min_cells > 0 && !dense_single_term && layout.planes().len() != 1 {
        return 0;
    }
    let planes = layout.planes().len() as u64;
    let cells = layout.tile().cells() as u64;
    let Some(elems) = planes
        .checked_mul(cells)
        .and_then(|v| v.checked_mul(u64::from(ncomp)))
        .and_then(|v| v.checked_mul(SVD22_MODES as u64))
    else {
        return 0;
    };
    let Some(lo_bytes) = elems.checked_mul(size_of::<i32>() as u64) else {
        return 0;
    };
    let caps = capabilities.svd_memory_caps();
    let lo_cap = if dense_single_term {
        caps.cube_grid_cap
    } else {
        caps.lo_cap
    };
    let total_bytes = lo_bytes.saturating_add(SVD22_HI_HASH_BYTES);
    if lo_bytes > lo_cap || total_bytes > caps.total_cap || elems >= u32::MAX as u64 {
        return 0;
    }
    total_bytes.saturating_add(SVD22_TABLES_BYTES)
}

/// Actual initial extra device bytes (`svd_lo + 32 MiB hi_hash + constant table`)
/// under the host Metal device's capabilities (or
/// [`DeviceCapabilities::APPLE_M4_REFERENCE`] when no device is present).
#[must_use]
pub fn svd22_extra_bytes(
    cf: &dyn ConvolutionFunctionSet,
    layout: &AccumulatorLayout,
    tuning: DeviceTuning,
) -> u64 {
    let capabilities = crate::capabilities().unwrap_or(DeviceCapabilities::APPLE_M4_REFERENCE);
    svd22_extra_bytes_for(cf, layout, capabilities, tuning)
}

/// Actual extra device bytes that [`crate::MetalBackend`] allocates for the
/// pre-convolved `M = 22` forward model (`FC_SVD22_MODEL`) on `(cf, acc_layout,
/// model_layout)` under `(capabilities, tuning)`, or `0` when ineligible or
/// over capability caps.
#[must_use]
pub fn svd22_model_extra_bytes_for(
    cf: &dyn ConvolutionFunctionSet,
    acc_layout: &AccumulatorLayout,
    model_layout: &AccumulatorLayout,
    capabilities: DeviceCapabilities,
    tuning: DeviceTuning,
) -> u64 {
    if svd22_extra_bytes_for(cf, acc_layout, capabilities, tuning) == 0 {
        return 0;
    }
    let taps = usize::from(SPHEROIDAL_SUPPORT);
    let data_terms = acc_layout.term_range(Mode::Data).map_or(0, |r| r.len());
    if !model_layout.is_full_grid()
        || model_layout.pols() != 4
        || model_layout.terms() == 0
        || model_layout.terms() != data_terms
        || model_layout.tile().shape[0] < taps
        || model_layout.tile().shape[1] < taps
    {
        return 0;
    }
    let Ok(planes) = u32::try_from(model_layout.planes().len()) else {
        return 0;
    };
    let Ok(model_terms) = u32::try_from(model_layout.terms()) else {
        return 0;
    };
    let Some(ncomp) = 4_u32.checked_mul(model_terms) else {
        return 0;
    };
    let Some(slices_z) = planes
        .checked_mul(ncomp)
        .and_then(|v| usize::try_from(v).ok())
    else {
        return 0;
    };
    if planes == 0 || slices_z > SVD22_MODEL_MAX_GRID_Z {
        return 0;
    }
    let Some(bytes) = u64::from(planes)
        .checked_mul(model_layout.tile().cells() as u64)
        .and_then(|v| v.checked_mul(u64::from(ncomp)))
        .and_then(|v| v.checked_mul(SVD22_MODES as u64))
        .and_then(|v| v.checked_mul(size_of::<[f32; 2]>() as u64))
    else {
        return 0;
    };
    if bytes > capabilities.svd_memory_caps().model_cap {
        return 0;
    }
    bytes
}

/// Actual extra device bytes for `FC_SVD22_MODEL` under the host Metal
/// device's capabilities (or [`DeviceCapabilities::APPLE_M4_REFERENCE`] when
/// no device is present).
#[must_use]
pub fn svd22_model_extra_bytes(
    cf: &dyn ConvolutionFunctionSet,
    acc_layout: &AccumulatorLayout,
    model_layout: &AccumulatorLayout,
    tuning: DeviceTuning,
) -> u64 {
    let capabilities = crate::capabilities().unwrap_or(DeviceCapabilities::APPLE_M4_REFERENCE);
    svd22_model_extra_bytes_for(cf, acc_layout, model_layout, capabilities, tuning)
}
