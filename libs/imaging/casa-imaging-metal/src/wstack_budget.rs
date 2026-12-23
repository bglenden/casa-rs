// SPDX-License-Identifier: LGPL-3.0-or-later
//! Exact `OwnerBytes` memory accounting for [`crate::MetalWStacker`], compiled
//! unconditionally so admission and `MetalDriver` evaluate GPU W-stacking
//! working-set sizes on every platform.

use casa_imaging_operator::{ModeSet, WStackPlan};

/// Strict cap on GPU per-layer sample staging (`WStackSample` + optional
/// `WStackExtraPol`), in bytes (`128 MiB`).
pub const WSTACK_STAGE_BUDGET_BYTES: u64 = 128 << 20;

/// Conservative budget for `WStackTileWorkGpu` descriptors (`24 MiB`, up to
/// ~350k `8×8` tile work items per `128 MiB` staged batch).
pub const WSTACK_TILE_WORK_BUDGET_BYTES: u64 = 24 << 20;

/// Maximum Taylor terms gridded/degridded in one zero-atomic cell-owned tile
/// pass (`3` terms in private registers / `6 KiB` degrid TG SRAM).
pub const WSTACK_MAX_TERMS_PER_PASS: usize = 3;

/// Number of terms batched together in `layer_grids` for `modes`.
#[must_use]
pub fn wstack_terms_per_batch(plan: &WStackPlan, modes: ModeSet) -> usize {
    let data_terms = if modes.data {
        plan.basis().data_terms()
    } else {
        0
    };
    let psf_terms = if modes.psf {
        plan.basis().psf_terms()
    } else {
        0
    };
    data_terms
        .max(psf_terms)
        .clamp(1, WSTACK_MAX_TERMS_PER_PASS)
}

/// Exact peak device + host working-set bytes held by a Metal W-stacker while
/// streaming one `w`-layer at a time for `plan` and `modes`.
///
/// Accounts for:
/// - `layer_grids`: `terms_per_batch × grid_cells × 8 B`
/// - `fft_tmp`: `1 × grid_cells × 8 B` (shared across all terms and polarizations)
/// - `sky_accum`: `total_terms × gpols × img_cells × (4 B real | 8 B complex)`
/// - `model_gpu`: `data_terms × gpols × img_cells × (4 B real | 8 B complex)`
/// - `sample_stage`: capped at [`WSTACK_STAGE_BUDGET_BYTES`] (`128 MiB`)
/// - `tile_work` (`8 MiB`) + 1D `corr` LUTs (`~64 KiB`)
/// - output `NormalImages` (`total_terms × req_pols × img_cells × 4 B`)
#[must_use]
pub fn wstack_layer_bytes(plan: &WStackPlan, modes: ModeSet) -> u64 {
    let grid_cells = plan.geometry().cells() as u64;
    let [img_nx, img_ny] = plan.geometry().image().shape;
    let img_cells = (img_nx as u64).saturating_mul(img_ny as u64);
    let gpols = plan.polarization().grid_pols() as u64;
    let req_pols = plan.polarization().requested().len() as u64;
    let data_terms = if modes.data {
        plan.basis().data_terms() as u64
    } else {
        0
    };
    let psf_terms = if modes.psf {
        plan.basis().psf_terms() as u64
    } else {
        0
    };
    let total_terms = data_terms + psf_terms;
    let batch_terms = wstack_terms_per_batch(plan, modes) as u64;

    let layer_grids = batch_terms.saturating_mul(grid_cells).saturating_mul(8);
    let fft_tmp = grid_cells.saturating_mul(8);
    let sky_elem = if plan.polarization().is_hermitian_real() {
        4_u64
    } else {
        8_u64
    };
    let sky_accum = total_terms
        .saturating_mul(gpols)
        .saturating_mul(img_cells)
        .saturating_mul(sky_elem);
    let model_gpu = (plan.basis().data_terms() as u64)
        .saturating_mul(gpols)
        .saturating_mul(img_cells)
        .saturating_mul(sky_elem);
    let out_images = total_terms
        .saturating_mul(req_pols)
        .saturating_mul(img_cells)
        .saturating_mul(4);
    let corr_luts = ((img_nx + img_ny + plan.corr_w_lut().len()) * size_of::<f32>()) as u64;

    layer_grids
        .saturating_add(fft_tmp)
        .saturating_add(sky_accum)
        .saturating_add(model_gpu)
        .saturating_add(out_images)
        .saturating_add(WSTACK_STAGE_BUDGET_BYTES)
        .saturating_add(WSTACK_TILE_WORK_BUDGET_BYTES)
        .saturating_add(corr_luts)
}
