// SPDX-License-Identifier: LGPL-3.0-or-later
//! Low-level `synthesisimager` convolution-function cache operations
//! (`drygridding`, `fillcfcache`, `reloadcfcache`) over the shared Rust AW
//! operator and resource admission runtime (#2793).
//!
//! # Memory counting law
//!
//! - **Retained on [`crate::synthesis_imager::Imager`] across Python calls:**
//!   only [`CfCacheSummary`] (`size_of::<CfCacheSummary>()` bytes of scalar
//!   counts and [`CacheCharge`] fields; zero pixel buffers and zero held table
//!   locks).
//! - **During `dry_gridding`:** observation survey scratch (admitted inside
//!   `compile::aw_cfcache::prepare_dry_grid`) plus
//!   [`AwCatalog::dry_grid_bytes`] (`2 × nx × ny × npol × nchan × 8 B + 32 KiB`)
//!   for writing `uvgrid.im` and each `[2, 2, 1, 1]` blank CF stub; released
//!   before returning.
//! - **During [`fill_cf_cache_with_context`]:**
//!   [`CfFillPlan::generation_bytes`](casa_imaging_operator::CfFillPlan::generation_bytes) covering `workers` parallel
//!   [`casa_imaging_operator::EvlaAwWorkspace`] instances, staged cell-image
//!   write buffers, shared FFT planning scratch, and validated entry metadata;
//!   admitted before any workspace allocation and released before returning.
//! - **During `reload_cf_cache`:** observation survey scratch plus
//!   `cache_charge.opening.max(max_single_cell_bytes) + cache_charge.kept` while
//!   streaming single-plane pixel checks; released before returning.

use std::path::Path;

use casa_imaging_operator::{AwCatalog, CacheCharge, CfCacheValidation, DryGridSpec};
use casa_imaging_runtime::{Demand, OwnerBytes, ResourcePolicy, admit, free_memory};

use crate::compile::aw_cfcache::{prepare_dry_grid, prepare_reload_validation};
use crate::compile::native_aw::read_dish_surface;
use crate::{Cancel, ImagingRequest, RunContext, detect_host};

/// O(1) verified CF-cache summary retained on an imager after `reloadcfcache`.
/// Holds no pixel buffers and no filesystem locks.
#[derive(Clone, Debug)]
pub struct CfCacheSummary {
    /// Number of paired `CFS_`/`WTCFS_` cells verified on disk.
    pub cell_count: usize,
    /// Number of unique parallactic-angle buffers.
    pub pa_count: usize,
    /// Number of unique frequency slots.
    pub frequency_count: usize,
    /// Number of unique W planes.
    pub w_count: usize,
    /// Number of unique Mueller elements.
    pub mueller_count: usize,
    /// Common oversampling factor.
    pub oversampling: u16,
    /// Catalog memory charge breakdown for subsequent imaging passes.
    pub cache_charge: CacheCharge,
}

impl From<CfCacheValidation> for CfCacheSummary {
    fn from(value: CfCacheValidation) -> Self {
        Self {
            cell_count: value.cell_count,
            pa_count: value.pa_count,
            frequency_count: value.frequency_count,
            w_count: value.w_count,
            mueller_count: value.mueller_count,
            oversampling: value.oversampling,
            cache_charge: value.cache_charge,
        }
    }
}

/// Write CASA-compatible blank `[2, 2, 1, 1]` CF stubs and `uvgrid.im` for an
/// AW-projection request (`SynthesisImagerVi2::dryGridding`).
pub(crate) fn dry_gridding(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<Vec<String>, String> {
    casa_imaging_runtime::charge_process_caches(&context.host, &context.policy)
        .map_err(|error| error.to_string())?;
    let _measures = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )
    .map_err(|error| error.to_string())?;
    let prepared = prepare_dry_grid(request, context).map_err(|error| error.to_string())?;
    let _dry_charge = OwnerBytes {
        cf_cells: AwCatalog::dry_grid_bytes(prepared.uvgrid_shape),
        ..Default::default()
    }
    .admit(&context.host, &context.policy, "AW dry-gridding")
    .map_err(|error| error.to_string())?;
    let spec = DryGridSpec {
        uvgrid_shape: prepared.uvgrid_shape,
        uvgrid_coordinates: &prepared.uvgrid_coordinates,
        request: &prepared.request,
        telescope: &prepared.telescope,
        band_names: &prepared.band_names,
    };
    AwCatalog::write_dry_grid_cache(&prepared.cfcache, &spec).map_err(|error| error.to_string())
}

/// Fill the listed blank `CFS_*`/`WTCFS_*` entries in `cfcpath` using the
/// default host and balanced resource policy (`SynthesisImagerVi2::fillCFCache`).
///
/// # Errors
///
/// Rejects unsupported HPG gridders, missing/corrupt `uvgrid.im` or blank CF
/// entries, missing dish surface when `atermon` is true, admission failure, or
/// I/O errors without partially mutating unlisted cache entries.
pub fn fill_cf_cache(
    cflist: &[String],
    ftmname: &str,
    cfcpath: &str,
    pstermon: bool,
    atermon: bool,
    conjbeams: bool,
    surface_path: Option<&Path>,
) -> Result<(), String> {
    let context = RunContext {
        host: detect_host().map_err(|error| error.to_string())?,
        policy: ResourcePolicy::Balanced,
        cancel: Cancel::new(),
        summary: None,
    };
    fill_cf_cache_with_context(
        cflist,
        ftmname,
        cfcpath,
        pstermon,
        atermon,
        conjbeams,
        surface_path,
        &context,
    )
}

/// As [`fill_cf_cache`], admitting workspaces against an explicit [`RunContext`].
///
/// # Errors
///
/// As [`fill_cf_cache`].
#[allow(clippy::too_many_arguments)]
pub fn fill_cf_cache_with_context(
    cflist: &[String],
    ftmname: &str,
    cfcpath: &str,
    pstermon: bool,
    atermon: bool,
    conjbeams: bool,
    surface_path: Option<&Path>,
    context: &RunContext,
) -> Result<(), String> {
    let ftm = ftmname.trim().to_ascii_lowercase();
    if ftm == "awphpg" {
        return Err("HPG gridding is not supported (#2793)".into());
    }
    if !(ftm.starts_with("awp") || ftm.contains("multitermftnew")) {
        return Ok(());
    }
    if cflist.is_empty() {
        return Ok(());
    }
    casa_imaging_runtime::charge_process_caches(&context.host, &context.policy)
        .map_err(|error| error.to_string())?;
    let plan =
        AwCatalog::plan_fill_cf_cache(Path::new(cfcpath), cflist, pstermon, atermon, conjbeams)
            .map_err(|error| error.to_string())?;
    if plan.is_empty() {
        return Ok(());
    }
    let surface = if plan.needs_surface() {
        let path = surface_path.ok_or_else(|| {
            "aterm=True requires VLA.surface (set CASARS_EP_VLA_SURFACE or install CASA measures data)"
                .to_string()
        })?;
        Some(read_dish_surface(path).map_err(|error| error.to_string())?)
    } else {
        None
    };
    let cap = context.policy.workers(&context.host).clamp(1, plan.len());
    let available = free_memory(&context.host, &context.policy);
    let workers = (1..=cap)
        .rev()
        .find(|&count| plan.generation_bytes(count) <= available)
        .unwrap_or(1);
    let _charge = OwnerBytes {
        cf_cells: plan.generation_bytes(workers)
            + surface
                .as_ref()
                .map_or(0, |dish| dish.resident_bytes() as u64),
        ..Default::default()
    }
    .admit(&context.host, &context.policy, "AW CF cache fill")
    .map_err(|error| error.to_string())?;
    AwCatalog::fill_cf_cache(&plan, surface.as_ref(), workers).map_err(|error| error.to_string())
}

/// Reload and strictly validate an AW CF cache against the defined image and
/// observation (`SynthesisImagerVi2::reloadCFCache`), releasing all transient
/// cell buffers before returning [`CfCacheSummary`].
pub(crate) fn reload_cf_cache(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<CfCacheSummary, String> {
    casa_imaging_runtime::charge_process_caches(&context.host, &context.policy)
        .map_err(|error| error.to_string())?;
    let _measures = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )
    .map_err(|error| error.to_string())?;
    let prepared =
        prepare_reload_validation(request, context).map_err(|error| error.to_string())?;
    let validation = AwCatalog::validate_cf_cache(
        &prepared.cfcache,
        prepared.indexing,
        &prepared.geometry,
        &prepared.polarization,
        prepared.resident_bytes,
        &prepared.observed_pa_rad,
    )
    .map_err(|error| error.to_string())?;
    let _admit = OwnerBytes {
        cf_cells: validation.reload_peak_bytes,
        ..Default::default()
    }
    .admit(&context.host, &context.policy, "AW CF cache reload")
    .map_err(|error| error.to_string())?;
    Ok(validation.into())
}
