// SPDX-License-Identifier: LGPL-3.0-or-later
//! Symmetric `M = 22` Eckart–Young Spheroidal SVD SIMD-group cell-major
//! accumulation, budget gating, GPU `2d` post-convolution, rescale, TwoSum
//! exit, and deferred CPU publish fallback for [`super::MetalBackend`].

use std::collections::HashMap;
use std::sync::Arc;

use casa_imaging_operator::{
    DeviceFailure, EY21_MODES, OperatorError, SPHEROIDAL_OVERSAMPLING, SPHEROIDAL_SUPPORT,
    SPHEROIDAL_SVD_EY21_MODES, SPHEROIDAL_SVD_RANK, SpheroidalSvd,
};
use objc2_metal::{
    MTLBlitCommandEncoder, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder,
    MTLCommandQueue, MTLComputeCommandEncoder, MTLDevice, MTLSize,
};

use super::fixed::{BlockMode, FixedMeta, GridDims, MetalGrid, inv_scale_for_exp};
use super::state::Command;
use super::svd_hi::{
    CpuHi, SVD22_HI_HASH_BYTES, SVD22_HI_HASH_SLOTS, SVD22_HI_PROMOTE_SLOTS, SvdHiBuffers,
    apply_sparse_hi_to_pub, drain_hi_log, plan_sparse_rescale_fixups, svd_hi_overflow_err,
    try_promote_to_dense,
};
use super::{Kernel, MetalBackend};
use crate::device::Buffer;
use crate::records::{DirtyBatch, Params};
pub(super) use crate::svd_budget::{
    SVD22_GRID_BYTES_CAP, SVD22_LO_BYTES_CAP, SVD22_MODES, SVD22_TABLES_BYTES,
    SVD22_TOTAL_BYTES_CAP,
};

const ROWS: usize = SPHEROIDAL_OVERSAMPLING as usize + 1;
const TAPS: usize = SPHEROIDAL_SUPPORT as usize;
const RANK: usize = SPHEROIDAL_SVD_RANK;

/// Layout code stored in `Params::ilv28` for `gpols = 4, terms = 5` (`2c + 3r`).
pub(super) const SVD22_CODE_ILV28: u32 = 3;
/// Layout code stored in `Params::ilv28` for `gpols = 4, terms = T` (`2T` floats).
pub(super) const SVD22_CODE_DENSE: u32 = 4;
/// Output tile dimensions of `post_convolve_svd22` in `kernels.metal`.
const POST_TILE_W: u32 = 64;
const POST_TILE_H: u32 = 32;
const POST_TG_THREADS: usize = 64;

/// Exact x/y-symmetric `M = 22` mode set: `EY21_MODES` plus `(4, 2)` (tying
/// `(2, 4)` at `σ_2 · σ_4 = 2.51595590e-4`, achieving `2D nRMS = 1.8683e-4`
/// with zero x/y ellipticity bias).
pub(super) const M22_MODES: [(u8, u8); SVD22_MODES] = build_m22_modes();

const fn build_m22_modes() -> [(u8, u8); SVD22_MODES] {
    let mut out = [(0_u8, 0_u8); SVD22_MODES];
    let mut m = 0;
    while m < SPHEROIDAL_SVD_EY21_MODES {
        out[m] = (EY21_MODES[m].0 as u8, EY21_MODES[m].1 as u8);
        m += 1;
    }
    out[SPHEROIDAL_SVD_EY21_MODES] = (4, 2);
    out
}

const fn build_m22_map() -> [i32; RANK * RANK] {
    let mut map = [-1_i32; RANK * RANK];
    let mut m = 0;
    while m < SVD22_MODES {
        let (r, c) = M22_MODES[m];
        map[(r as usize) * RANK + (c as usize)] = m as i32;
        m += 1;
    }
    map
}

const M22_MAP: [i32; RANK * RANK] = build_m22_map();

/// Constant-memory table matching `struct SvdTables` in `kernels.metal` (`2,448 B`).
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct SvdTablesGpu {
    a: [f32; ROWS * RANK],
    b: [f32; RANK * TAPS],
    mode_r: [u32; SVD22_MODES],
    mode_c: [u32; SVD22_MODES],
    map: [i32; RANK * RANK],
    _pad: [u32; 3],
}

const _: () = assert!(size_of::<SvdTablesGpu>() == SVD22_TABLES_BYTES as usize);

/// Matches `struct SvdRescaleParams` in `kernels.metal` (`56 B`).
#[repr(C)]
#[derive(Clone, Copy)]
struct SvdRescaleParams {
    tile_cells: u64,
    nx: u32,
    ncomp: u32,
    x0: u32,
    y0: u32,
    width: u32,
    height: u32,
    slot_base: u32,
    slot_count: u32,
    plane: u32,
    delta: u32,
    has_hi: u32,
    _pad: u32,
}

const _: () = assert!(size_of::<SvdRescaleParams>() == 56);

/// Matches `struct SvdPostParams` in `kernels.metal` (`64 B`).
#[repr(C)]
#[derive(Clone, Copy)]
struct SvdPostParams {
    comp_floats: u64,
    tile_cells: u64,
    nx: u32,
    ny: u32,
    gpols: u32,
    terms: u32,
    ncomp: u32,
    layout_code: u32,
    plane: u32,
    x0: u32,
    y0: u32,
    x1: u32,
    y1: u32,
    has_hi: u32,
}

const _: () = assert!(size_of::<SvdPostParams>() == 64);

/// Build GPU `M = 22` tables directly from [`SpheroidalSvd::u_f32`],
/// [`SpheroidalSvd::singular_values`], and [`SpheroidalSvd::basis_taps`], plus
/// the sound bound multiplier scaling standard `7×7` `max_tap_abs` to cover
/// every `M = 22` mode weight `σ_r · U[oy][r] · σ_c · U[ox][c]`.
pub(crate) fn build_svd_tables_and_ratio() -> (SvdTablesGpu, f32) {
    let svd = SpheroidalSvd::compute();
    let u = svd.u_f32();
    let sigma = svd.singular_values();
    let basis = svd.basis_taps();
    let mw64 = svd.mode_weights_f64();
    let bt64 = svd.basis_taps_f64();

    let mut a = [0.0_f32; ROWS * RANK];
    let mut max_a = [0.0_f32; RANK];
    for o in 0..ROWS {
        for r in 0..RANK {
            let val = u[o][r] * (sigma[r] as f32);
            a[o * RANK + r] = val;
            if val.abs() > max_a[r] {
                max_a[r] = val.abs();
            }
        }
    }
    let mut b = [0.0_f32; RANK * TAPS];
    for r in 0..RANK {
        b[r * TAPS..(r + 1) * TAPS].copy_from_slice(&basis[r]);
    }
    let mut mode_r = [0_u32; SVD22_MODES];
    let mut mode_c = [0_u32; SVD22_MODES];
    let mut max_svd_w = 0.0_f32;
    for (m, &(r, c)) in M22_MODES.iter().enumerate() {
        mode_r[m] = u32::from(r);
        mode_c[m] = u32::from(c);
        max_svd_w = max_svd_w.max(max_a[r as usize] * max_a[c as usize]);
    }
    // Reconstruct peak 1D separable tap from the rank-5 factors with a tiny
    // margin so `ratio * known_max_tap_abs` soundly bounds every M=22 mode.
    let mut max_row = 0.0_f64;
    for row in mw64 {
        for t in 0..TAPS {
            let mut sum = 0.0_f64;
            for (r, &bt_row) in bt64.iter().enumerate() {
                sum += row[r] * bt_row[t];
            }
            if sum.abs() > max_row {
                max_row = sum.abs();
            }
        }
    }
    let sph_tap_abs = (max_row * max_row * 0.99) as f32;
    let ratio = (max_svd_w / sph_tap_abs.max(1.0e-6)).max(1.0) * 1.02;
    let tables = SvdTablesGpu {
        a,
        b,
        mode_r,
        mode_c,
        map: M22_MAP,
        _pad: [0; 3],
    };
    (tables, ratio)
}

/// Active component packing inside the `[plane, cell, ncomp, 22]` `lo`/`hi` buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SvdLayout {
    /// `gpols = 4, terms = 5` (`2` complex data terms + `3` real PSF terms = `28` components).
    Ilv28,
    /// `gpols = 4, terms = T` (`T` complex terms = `8 * T` components).
    Dense { terms: u32 },
}

impl SvdLayout {
    pub(super) const fn layout_code(self) -> u32 {
        match self {
            Self::Ilv28 => SVD22_CODE_ILV28,
            Self::Dense { .. } => SVD22_CODE_DENSE,
        }
    }

    pub(super) const fn comp_per_gpol(self) -> u32 {
        match self {
            Self::Ilv28 => 7,
            Self::Dense { terms } => 2 * terms,
        }
    }

    pub(super) const fn ncomp(self) -> u32 {
        4 * self.comp_per_gpol()
    }

    pub(super) const fn slots_for_term(self, gpol: usize, term: usize) -> (u32, u32) {
        let base = (gpol as u32) * self.comp_per_gpol();
        match self {
            Self::Ilv28 => match term {
                0 => (base, 2),
                1 => (base + 2, 2),
                _ => (base + (term as u32) + 2, 1),
            },
            Self::Dense { .. } => (base + 2 * (term as u32), 2),
        }
    }
}

/// Device buffers holding the cell-major `M = 22` fixed-point accumulators.
pub(super) struct SvdBuffers {
    pub(super) lo: Arc<Buffer>,
    pub(super) hi: SvdHiBuffers,
}

impl SvdBuffers {
    pub(super) const fn has_dense_hi(&self) -> bool {
        matches!(self.hi, SvdHiBuffers::Dense { .. })
    }

    pub(super) fn hi_or_dummy(&self) -> &Buffer {
        match &self.hi {
            SvdHiBuffers::Sparse { meta, .. } => meta,
            SvdHiBuffers::Dense { hi } => hi,
        }
    }
}

/// Per-accumulator `M = 22` SVD accumulator state attached to [`FixedMeta`].
pub(super) struct SvdGridState {
    pub(super) buffers: Arc<SvdBuffers>,
    pub(super) kind: SvdLayout,
    pub(super) lo_elems: usize,
    /// Per-plane flag set when a rescale bumps `exp`, so the next publish
    /// refreshes `ever_low..ever_high` across the whole plane.
    pub(super) rescaled_planes: Vec<bool>,
    /// Coalesced host map of distinct non-zero `hi` carries in `Sparse` mode.
    pub(super) sparse_hi: HashMap<u32, i64>,
    /// Sticky flag set if `hi_hash` ever overflows before draining.
    pub(super) hi_overflowed: bool,
}

impl SvdGridState {
    pub(super) fn device_bytes(&self) -> u64 {
        let lo = self.buffers.lo.bytes as u64;
        let hi = match &self.buffers.hi {
            SvdHiBuffers::Sparse { .. } => SVD22_HI_HASH_BYTES,
            SvdHiBuffers::Dense { hi } => hi.bytes as u64,
        };
        lo.saturating_add(hi).saturating_add(SVD22_TABLES_BYTES)
    }
}

/// Snapshot kept inside `MetalBackend::pending_publish` so `lo`/`hi` outlive
/// an in-flight `post_convolve_svd22` command buffer and sparse `hi` deltas
/// can be applied after completion.
pub(super) struct SvdPublishInfo {
    pub(super) guard: Arc<SvdBuffers>,
    pub(super) inv_scales: Vec<f32>,
    pub(super) bboxes: Vec<(u32, u32, u32, u32, u32)>,
    pub(super) used_dense_hi: bool,
}

/// Compute `(lo_bytes, hi_bytes, lo_elems)` for `dims` and `kind` using sparse `hi_hash`.
pub(super) fn svd22_bytes_for(dims: GridDims, kind: SvdLayout) -> Option<(u64, u64, usize)> {
    let planes = u64::try_from(dims.planes).ok()?;
    let cells = u64::try_from(dims.tile_cells()).ok()?;
    let ncomp = u64::from(kind.ncomp());
    let modes = SVD22_MODES as u64;
    let elems = planes
        .checked_mul(cells)?
        .checked_mul(ncomp)?
        .checked_mul(modes)?;
    let lo_bytes = elems.checked_mul(size_of::<i32>() as u64)?;
    let lo_elems = usize::try_from(elems).ok()?;
    Some((lo_bytes, SVD22_HI_HASH_BYTES, lo_elems))
}

/// Decide whether `kernel` and `params` qualify for symmetric `M = 22` SVD
/// accumulation, returning the target [`SvdLayout`] when eligible.
#[allow(clippy::too_many_arguments)]
pub(super) fn svd22_eligible(
    dims: GridDims,
    kernel: Kernel,
    params: &Params,
    enable: bool,
    min_cells: usize,
    all_spheroidal7: bool,
    tiled: bool,
    existing: Option<SvdLayout>,
) -> Option<SvdLayout> {
    if !enable
        || !all_spheroidal7
        || !dims.is_full_grid
        || tiled
        || dims.gpols != 4
        || dims.planes == 0
        || params.weighted != 0
        || params.write_residual != 0
        || dims.tile_shape[0] < TAPS as u32
        || dims.tile_shape[1] < TAPS as u32
        || dims.equiv_tile_cells() < min_cells
    {
        return None;
    }
    if !matches!(
        kernel,
        Kernel::Spread
            | Kernel::SpreadDataPsf
            | Kernel::Residual
            | Kernel::PredictAndGridResidual
            | Kernel::LinearCubeResidual
    ) {
        return None;
    }
    let layout = match kernel {
        Kernel::SpreadDataPsf => {
            let ok = dims.terms == 5
                && params.term_base == 0
                && params.term_count == 2
                && params.psf_term_base == 2
                && params.psf_term_count == 3;
            if !ok {
                return None;
            }
            match existing {
                None | Some(SvdLayout::Ilv28) => Some(SvdLayout::Ilv28),
                Some(SvdLayout::Dense { .. }) => None,
            }
        }
        Kernel::LinearCubeResidual => {
            if dims.terms != 1
                || params.term_base != 0
                || params.term_count != 1
                || params.psf_term_count != 0
            {
                return None;
            }
            let target = SvdLayout::Dense { terms: 1 };
            match existing {
                None | Some(SvdLayout::Dense { terms: 1 }) => Some(target),
                Some(_) => None,
            }
        }
        Kernel::Spread | Kernel::Residual | Kernel::PredictAndGridResidual => {
            if params.term_base != 0 || params.psf_term_count != 0 || params.term_count == 0 {
                return None;
            }
            match existing {
                Some(SvdLayout::Ilv28) => {
                    (dims.terms == 5 && params.term_count == 2).then_some(SvdLayout::Ilv28)
                }
                Some(SvdLayout::Dense { terms }) => (dims.terms == terms as usize
                    && params.term_count == terms)
                    .then_some(SvdLayout::Dense { terms }),
                None => (dims.terms == params.term_count as usize).then_some(SvdLayout::Dense {
                    terms: params.term_count,
                }),
            }
        }
        _ => None,
    }?;
    // Automatic activation (`min_cells > 0`) keeps multi-term layouts (`Ilv28`,
    // `Dense { terms >= 2 }`) on single-plane grids and admits `Dense { terms: 1 }`
    // across `dims.planes >= 1` bounded by `SVD22_GRID_BYTES_CAP` (`2 GiB`).
    if matches!(layout, SvdLayout::Dense { terms: 1 }) {
        if svd22_bytes_for(dims, layout).is_none_or(|(lo, _, _)| lo > SVD22_GRID_BYTES_CAP) {
            return None;
        }
    } else if min_cells > 0 && dims.planes != 1 {
        return None;
    }
    Some(layout)
}

/// Attempt to allocate `(svd_lo, sparse hi_hash)` within explicit byte,
/// admitted `ResourcePolicy`, and device working-set caps, logging one `INFO`
/// line on activation or skip.
pub(super) fn try_allocate_svd_state(
    device: &crate::device::Device,
    dims: GridDims,
    kind: SvdLayout,
    svd_budget: Option<u64>,
) -> Option<SvdGridState> {
    let Some((lo_bytes, hi_bytes, lo_elems)) = svd22_bytes_for(dims, kind) else {
        tracing::info!(
            kind = ?kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            reason = "byte_overflow",
            "metal svd22 skipped"
        );
        return None;
    };
    let total_bytes = lo_bytes.saturating_add(hi_bytes);
    let required_budget = total_bytes.saturating_add(SVD22_TABLES_BYTES);
    let keys_bytes = (SVD22_HI_HASH_SLOTS * size_of::<u32>()) as u64;
    let working_set = device.device.recommendedMaxWorkingSetSize();
    let allocated = device.device.currentAllocatedSize() as u64;
    let max_buf = device.device.maxBufferLength() as u64;
    let over_ws = working_set > 0 && allocated.saturating_add(total_bytes) > (working_set * 3) / 4;
    let over_admitted = svd_budget.is_some_and(|budget| required_budget > budget);
    let lo_cap = if matches!(kind, SvdLayout::Dense { terms: 1 }) {
        SVD22_GRID_BYTES_CAP
    } else {
        SVD22_LO_BYTES_CAP
    };
    if lo_bytes > lo_cap
        || total_bytes > SVD22_TOTAL_BYTES_CAP
        || over_ws
        || over_admitted
        || lo_bytes > max_buf
        || keys_bytes > max_buf
        || lo_elems >= u32::MAX as usize
    {
        tracing::info!(
            kind = ?kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            lo_bytes,
            hi_bytes,
            total_bytes,
            allocated,
            working_set,
            max_buf,
            admitted_svd_budget = svd_budget,
            reason = if over_admitted {
                "admitted_budget"
            } else {
                "memory_budget"
            },
            "metal svd22 skipped"
        );
        return None;
    }
    let Ok(lo) = device.buffer(lo_bytes as usize) else {
        tracing::info!(
            kind = ?kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            lo_bytes,
            total_bytes,
            reason = "lo_alloc_failed",
            "metal svd22 skipped"
        );
        return None;
    };
    let (Ok(keys), Ok(vals), Ok(meta)) = (
        device.buffer(keys_bytes as usize),
        device.buffer(keys_bytes as usize),
        device.buffer(16),
    ) else {
        drop(lo);
        tracing::info!(
            kind = ?kind,
            planes = dims.planes,
            tile_shape = ?dims.tile_shape,
            lo_bytes,
            hi_bytes,
            total_bytes,
            reason = "hi_hash_alloc_failed",
            "metal svd22 skipped"
        );
        return None;
    };
    tracing::info!(
        kind = ?kind,
        planes = dims.planes,
        tile_shape = ?dims.tile_shape,
        ncomp = kind.ncomp(),
        modes = SVD22_MODES,
        hi_mode = "sparse",
        lo_bytes,
        hi_bytes,
        total_bytes,
        allocated,
        working_set,
        "metal svd22 activated"
    );
    Some(SvdGridState {
        buffers: Arc::new(SvdBuffers {
            lo: Arc::new(lo),
            hi: SvdHiBuffers::Sparse { keys, vals, meta },
        }),
        kind,
        lo_elems,
        rescaled_planes: vec![false; dims.planes],
        sparse_hi: HashMap::new(),
        hi_overflowed: false,
    })
}

/// CPU fallback for `MetalGrid::publish_cpu_if_needed` when a caller reads a
/// deferred `svd22` accumulator directly without calling `MetalBackend::complete`.
pub(super) fn publish_svd_cpu(
    buffer: &Buffer,
    dims: GridDims,
    meta: &mut FixedMeta,
) -> Result<(), OperatorError> {
    let Some(svd_state) = meta.svd.as_mut() else {
        return Ok(());
    };
    if !svd_state.buffers.has_dense_hi() {
        drain_hi_log(svd_state)?;
    } else if svd_state.hi_overflowed {
        return Err(svd_hi_overflow_err());
    }
    let Some(svd_state) = meta.svd.as_ref() else {
        return Ok(());
    };
    let kind = svd_state.kind;
    let ncomp = kind.ncomp() as usize;
    let nx = dims.tile_shape[0] as usize;
    let ny = dims.tile_shape[1] as usize;
    let tile_cells = dims.tile_cells();
    let comp_floats = dims.comp_floats();
    let lo_slice = svd_state.buffers.lo.slice::<i32>(svd_state.lo_elems);
    let hi_source = match &svd_state.buffers.hi {
        SvdHiBuffers::Dense { hi } => CpuHi::Dense(hi.slice::<i32>(svd_state.lo_elems)),
        SvdHiBuffers::Sparse { .. } => CpuHi::Sparse(&svd_state.sparse_hi),
    };
    let svd_basis = SpheroidalSvd::compute();
    let basis = svd_basis.basis_taps();

    // SAFETY: `DeviceCells::defer` waits for the latest GPU command before
    // invoking `publish_cpu_if_needed`, and `meta`'s mutex serializes access.
    let pub_ptr = buffer.contents().cast::<f32>().as_ptr();
    let pub_slice = unsafe { std::slice::from_raw_parts_mut(pub_ptr, comp_floats) };
    let mut ring = vec![[0.0_f32; RANK]; TAPS * nx];
    let mut in_row = vec![[0.0_f32; SVD22_MODES]; nx];

    for plane in 0..dims.planes {
        let mut bbox = meta.plane_dirty_bbox(plane);
        if svd_state.rescaled_planes[plane] {
            for gpol in 0..dims.gpols {
                for term in 0..dims.terms {
                    let b = (plane * dims.gpols + gpol) * dims.terms + term;
                    let st = meta.blocks[b];
                    if matches!(st.mode, BlockMode::Fixed { .. }) && st.has_ever_dirty() {
                        bbox = union_bbox(bbox, st.ever_low, st.ever_high);
                    }
                }
            }
        }
        let Some((x0, y0, x1, y1)) = bbox else {
            continue;
        };
        let x0 = x0 as usize;
        let y0 = y0 as usize;
        let x1 = (x1 as usize).min(nx);
        let y1 = (y1 as usize).min(ny);
        if x0 >= x1 || y0 >= y1 {
            continue;
        }
        for gpol in 0..dims.gpols {
            for term in 0..dims.terms {
                let block = (plane * dims.gpols + gpol) * dims.terms + term;
                let BlockMode::Fixed { exp } = meta.blocks[block].mode else {
                    continue;
                };
                if !meta.blocks[block].pending_publish && !svd_state.rescaled_planes[plane] {
                    continue;
                }
                let inv_scale = inv_scale_for_exp(exp);
                let (slot_base, slot_count) = kind.slots_for_term(gpol, term);
                for s_off in 0..slot_count {
                    let comp = (slot_base + s_off) as usize;
                    convolve_component_cpu(
                        lo_slice,
                        &hi_source,
                        basis,
                        plane,
                        comp,
                        ncomp,
                        tile_cells,
                        nx,
                        ny,
                        (x0, y0, x1, y1),
                        inv_scale,
                        &mut in_row,
                        &mut ring,
                        pub_slice,
                        block,
                        s_off as usize,
                        matches!(kind, SvdLayout::Ilv28) && term >= 2,
                    );
                }
            }
        }
    }
    if let Some(svd_state) = meta.svd.as_mut() {
        svd_state.rescaled_planes.fill(false);
    }
    meta.clear_dirty_planes();
    for state in &mut meta.blocks {
        if matches!(state.mode, BlockMode::Fixed { .. }) {
            state.pending_publish = false;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn convolve_component_cpu(
    lo_slice: &[i32],
    hi_source: &CpuHi<'_>,
    basis: &[[f32; TAPS]; RANK],
    plane: usize,
    comp: usize,
    ncomp: usize,
    tile_cells: usize,
    nx: usize,
    ny: usize,
    (x0, y0, x1, y1): (usize, usize, usize, usize),
    inv_scale: f32,
    in_row: &mut [[f32; SVD22_MODES]],
    ring: &mut [[f32; RANK]],
    pub_slice: &mut [f32],
    block: usize,
    imag_slot: usize,
    zero_imag: bool,
) {
    let rows_out = y1 - y0;
    let total_steps = rows_out + 6;
    let block_base = 2 * block * tile_cells;
    for step in 0..total_steps {
        let ay = y0 as isize - 3 + step as isize;
        let slot = step % TAPS;
        if ay >= 0 && ay < ny as isize {
            let ay_u = ay as usize;
            let ax_lo = x0.saturating_sub(3);
            let ax_hi = (x1 + 3).min(nx);
            for cell in &mut in_row[ax_lo..ax_hi] {
                *cell = [0.0; SVD22_MODES];
            }
            for (ax, dst) in in_row.iter_mut().enumerate().take(ax_hi).skip(ax_lo) {
                let base = ((plane * tile_cells + ay_u * nx + ax) * ncomp + comp) * SVD22_MODES;
                for (m, out) in dst.iter_mut().enumerate() {
                    let lo = i128::from(lo_slice[base + m]);
                    let hi = hi_source.get(base + m);
                    let total = (hi << 32) + lo;
                    *out = (total as f32) * inv_scale;
                }
            }
            for x in x0..x1 {
                let mut xr = [0.0_f32; RANK];
                for k in 0..TAPS {
                    let ax = x as isize - 3 + k as isize;
                    if ax >= 0 && ax < nx as isize {
                        let vals = &in_row[ax as usize];
                        let tx = 6 - k;
                        for (r, xr_r) in xr.iter_mut().enumerate() {
                            let mut s = 0.0_f32;
                            for c in 0..RANK {
                                let m = M22_MAP[r * RANK + c];
                                if m >= 0 {
                                    s += vals[m as usize] * basis[c][tx];
                                }
                            }
                            *xr_r += s;
                        }
                    }
                }
                ring[slot * nx + x] = xr;
            }
        } else {
            for x in x0..x1 {
                ring[slot * nx + x] = [0.0; RANK];
            }
        }
        if step >= 6 {
            let y = y0 + (step - 6);
            let row_base = block_base + y * 2 * nx;
            for x in x0..x1 {
                let mut sum = 0.0_f32;
                for k in 0..TAPS {
                    let s = (step - 6 + k) % TAPS;
                    let ty = 6 - k;
                    let xr = &ring[s * nx + x];
                    for (r, &xr_r) in xr.iter().enumerate() {
                        sum += xr_r * basis[r][ty];
                    }
                }
                let out_idx = row_base + 2 * x + imag_slot;
                pub_slice[out_idx] = sum;
                if zero_imag {
                    pub_slice[out_idx + 1] = 0.0;
                }
            }
        }
    }
}

fn union_bbox(
    cur: Option<(u32, u32, u32, u32)>,
    low: [u32; 2],
    high: [u32; 2],
) -> Option<(u32, u32, u32, u32)> {
    if low[0] >= high[0] || low[1] >= high[1] {
        return cur;
    }
    Some(match cur {
        Some((x0, y0, x1, y1)) => (
            x0.min(low[0]),
            y0.min(low[1]),
            x1.max(high[0]),
            y1.max(high[1]),
        ),
        None => (low[0], low[1], high[0], high[1]),
    })
}

fn collect_plane_bboxes(
    dims: GridDims,
    meta: &mut FixedMeta,
    force_all_fixed: bool,
) -> Vec<(u32, u32, u32, u32, u32)> {
    let Some(svd_state) = meta.svd.as_ref() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for plane in 0..dims.planes {
        let mut bbox = if force_all_fixed {
            None
        } else {
            meta.plane_dirty_bbox(plane)
        };
        if force_all_fixed || svd_state.rescaled_planes[plane] {
            for gpol in 0..dims.gpols {
                for term in 0..dims.terms {
                    let b = (plane * dims.gpols + gpol) * dims.terms + term;
                    let st = meta.blocks[b];
                    if matches!(st.mode, BlockMode::Fixed { .. }) && st.has_ever_dirty() {
                        bbox = union_bbox(bbox, st.ever_low, st.ever_high);
                    }
                }
            }
        }
        if let Some((x0, y0, x1, y1)) = bbox {
            let x1 = x1.min(dims.tile_shape[0]);
            let y1 = y1.min(dims.tile_shape[1]);
            if x0 < x1 && y0 < y1 {
                out.push((plane as u32, x0, y0, x1, y1));
            }
        }
    }
    out
}

impl MetalBackend {
    /// Dispatch `rescale_svd22_block` over dirty `128×128` tiles of `jobs` on
    /// `grid`'s `M = 22` buffers, preserving exact `hi * 2^32 + lo` carries
    /// across `Sparse` or `Dense` high-word storage.
    pub(super) fn dispatch_svd_rescale(
        &mut self,
        grid: &Arc<MetalGrid>,
        jobs: &[(usize, [u32; 2], [u32; 2], u32)],
    ) -> Result<(), OperatorError> {
        let dims = grid.dims;
        let tile_cells = dims.tile_cells() as u64;
        let nx = dims.tile_shape[0];
        let is_sparse = !grid
            .lock_meta()
            .svd
            .as_ref()
            .expect("svd state present")
            .buffers
            .has_dense_hi();
        if is_sparse {
            if let Some(last) = self.last_committed.clone() {
                let started = std::time::Instant::now();
                last.wait_until_completed();
                self.usage.wait += started.elapsed();
                if last.0.status() == MTLCommandBufferStatus::Error {
                    let code = last.0.error().map_or(-1, |e| e.code() as i64);
                    let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
                    grid.poison(err.clone());
                    return Err(err);
                }
            }
            let mut meta = grid.lock_meta();
            let svd_state = meta.svd.as_mut().expect("svd state present");
            if let Err(err) = drain_hi_log(svd_state) {
                meta.poisoned = Some(err.clone());
                return Err(err);
            }
            if svd_state.sparse_hi.len() >= SVD22_HI_PROMOTE_SLOTS
                && let Err(err) = try_promote_to_dense(
                    self.device,
                    dims,
                    svd_state,
                    self.svd_budget,
                    self.active_svd_model_bytes,
                )
            {
                meta.poisoned = Some(err.clone());
                return Err(err);
            }
        }
        let (buffers, kind, fixups, removals) = {
            let meta = grid.lock_meta();
            let svd_state = meta.svd.as_ref().expect("svd state present");
            let buffers = Arc::clone(&svd_state.buffers);
            let kind = svd_state.kind;
            let (fixups, removals) = if !buffers.has_dense_hi() && !svd_state.sparse_hi.is_empty() {
                let lo_slice = buffers.lo.slice::<i32>(svd_state.lo_elems);
                plan_sparse_rescale_fixups(dims, kind, &svd_state.sparse_hi, lo_slice, jobs)
            } else {
                (Vec::new(), Vec::new())
            };
            (buffers, kind, fixups, removals)
        };
        let ncomp = kind.ncomp();
        let has_hi = u32::from(buffers.has_dense_hi());
        let pipeline = &self.device.svd_rescale;
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let command = objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: command retains `buffers.lo` and `buffers.hi_or_dummy()`;
            // indices match `rescale_svd22_block` in `kernels.metal`.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(&buffers.lo.raw), 0, 0);
                encoder.setBuffer_offset_atIndex(Some(&buffers.hi_or_dummy().raw), 0, 1);
            }
            for &(block, low, high, delta) in jobs {
                let width = high[0] - low[0];
                let height = high[1] - low[1];
                if width == 0 || height == 0 || delta == 0 {
                    continue;
                }
                let plane = block / (dims.gpols * dims.terms);
                let rem = block % (dims.gpols * dims.terms);
                let gpol = rem / dims.terms;
                let term = rem % dims.terms;
                let (slot_base, slot_count) = kind.slots_for_term(gpol, term);
                let params = SvdRescaleParams {
                    tile_cells,
                    nx,
                    ncomp,
                    x0: low[0],
                    y0: low[1],
                    width,
                    height,
                    slot_base,
                    slot_count,
                    plane: plane as u32,
                    delta,
                    has_hi,
                    _pad: 0,
                };
                // SAFETY: Metal copies `params` bytes during the call.
                unsafe {
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::from(&params).cast(),
                        size_of::<SvdRescaleParams>(),
                        2,
                    );
                }
                let elems_x = (width as usize) * SVD22_MODES;
                encoder.dispatchThreadgroups_threadsPerThreadgroup(
                    MTLSize {
                        width: elems_x.div_ceil(pipeline.threads),
                        height: height as usize,
                        depth: 1,
                    },
                    MTLSize {
                        width: pipeline.threads,
                        height: 1,
                        depth: 1,
                    },
                );
            }
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        if !fixups.is_empty() || !removals.is_empty() {
            let started = std::time::Instant::now();
            command.wait_until_completed();
            self.usage.wait += started.elapsed();
            if self.stage_timing {
                self.usage.completed(&command.0, true);
            }
            if command.0.status() == MTLCommandBufferStatus::Error {
                let code = command.0.error().map_or(-1, |e| e.code() as i64);
                let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
                grid.poison(err.clone());
                return Err(err);
            }
            let mut meta = grid.lock_meta();
            let svd_state = meta.svd.as_mut().expect("svd state present");
            // SAFETY: `command` has completed so no GPU command writes `lo`.
            let lo_slice = unsafe {
                std::slice::from_raw_parts_mut(
                    svd_state.buffers.lo.contents().cast::<i32>().as_ptr(),
                    svd_state.lo_elems,
                )
            };
            for idx in removals {
                svd_state.sparse_hi.remove(&idx);
            }
            for (idx, new_lo, new_hi) in fixups {
                lo_slice[idx as usize] = new_lo;
                if new_hi == 0 {
                    svd_state.sparse_hi.remove(&idx);
                } else {
                    svd_state.sparse_hi.insert(idx, new_hi);
                }
            }
        } else {
            self.last_committed = Some(command.clone());
            self.fold_commands.push(command);
        }
        Ok(())
    }

    /// Encode `post_convolve_svd22` for all dirty planes of an `svd22` grid
    /// into `grid.buffer`'s published `f32` section.
    pub(super) fn flush_svd_publish(&mut self, grid: Arc<MetalGrid>) -> Result<(), OperatorError> {
        let dims = grid.dims;
        let num_blocks = dims.num_blocks();
        let (target_gen, inv_scales, bboxes, kind, guard) = {
            let mut meta = grid.lock_meta();
            if meta.svd.is_none() {
                return Ok(());
            }
            let bboxes = collect_plane_bboxes(dims, &mut meta, false);
            if bboxes.is_empty() {
                meta.clear_dirty_planes();
                if let Some(svd_state) = meta.svd.as_mut() {
                    svd_state.rescaled_planes.fill(false);
                }
                return Ok(());
            }
            let rescaled_any = meta
                .svd
                .as_ref()
                .is_some_and(|s| s.rescaled_planes.iter().any(|&v| v));
            let inv_scales: Vec<f32> = meta
                .blocks
                .iter()
                .enumerate()
                .map(|(b, s)| {
                    let plane = b / (dims.gpols * dims.terms);
                    let force = meta
                        .svd
                        .as_ref()
                        .is_some_and(|sv| sv.rescaled_planes[plane]);
                    match s.mode {
                        BlockMode::Fixed { exp } if s.pending_publish || force => {
                            inv_scale_for_exp(exp)
                        }
                        _ => 0.0,
                    }
                })
                .collect();
            if inv_scales.iter().all(|&v| v == 0.0) && !rescaled_any {
                meta.clear_dirty_planes();
                return Ok(());
            }
            meta.clear_dirty_planes();
            for s in &mut meta.blocks {
                if matches!(s.mode, BlockMode::Fixed { .. }) {
                    s.pending_publish = false;
                }
            }
            let write_gen = meta.write_gen;
            let svd_state = meta.svd.as_mut().expect("checked above");
            svd_state.rescaled_planes.fill(false);
            (
                write_gen,
                inv_scales,
                bboxes,
                svd_state.kind,
                Arc::clone(&svd_state.buffers),
            )
        };
        if inv_scales.iter().all(|&v| v == 0.0) {
            return Ok(());
        }
        self.wait_publish()?;
        let (table_buf, _) = self.device.svd_tables()?;
        let needed_bytes = num_blocks * size_of::<f32>();
        if self.publish_scales.bytes < needed_bytes {
            self.publish_scales = self.device.buffer(needed_bytes)?;
        }
        self.publish_scales
            .slice_mut::<f32>(num_blocks)
            .copy_from_slice(&inv_scales);

        let used_dense_hi = guard.has_dense_hi();
        let command = self.encode_svd_post_convolve(
            &grid,
            &guard,
            kind,
            table_buf,
            &self.publish_scales,
            &bboxes,
        )?;
        let active_blocks = inv_scales.iter().filter(|&&v| v != 0.0).count() as u64;
        let area: u64 = bboxes
            .iter()
            .map(|&(_, x0, y0, x1, y1)| u64::from(x1 - x0) * u64::from(y1 - y0))
            .sum();
        self.usage.fold_cells += area * active_blocks;
        self.last_committed = Some(command.clone());
        let publish_info = SvdPublishInfo {
            guard,
            inv_scales,
            bboxes,
            used_dense_hi,
        };
        self.pending_publish = Some((command, grid, Some(publish_info), target_gen));
        Ok(())
    }

    fn encode_svd_post_convolve(
        &self,
        grid: &Arc<MetalGrid>,
        guard: &Arc<SvdBuffers>,
        kind: SvdLayout,
        table_buf: &Buffer,
        scales_buf: &Buffer,
        bboxes: &[(u32, u32, u32, u32, u32)],
    ) -> Result<Command, OperatorError> {
        let dims = grid.dims;
        let comp_floats = dims.comp_floats() as u64;
        let tile_cells = dims.tile_cells() as u64;
        let ncomp = kind.ncomp();
        let layout_code = kind.layout_code();
        let has_hi = u32::from(guard.has_dense_hi());
        let pipeline = &self.device.svd_post_convolve;
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: command retains `grid.buffer`, `guard.lo`, `guard.hi_or_dummy()`,
            // `scales_buf`, and `table_buf`; indices match `post_convolve_svd22` in `kernels.metal`.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 0, 0);
                encoder.setBuffer_offset_atIndex(Some(&guard.lo.raw), 0, 1);
                encoder.setBuffer_offset_atIndex(Some(&guard.hi_or_dummy().raw), 0, 2);
                encoder.setBuffer_offset_atIndex(Some(&scales_buf.raw), 0, 3);
                encoder.setBuffer_offset_atIndex(Some(&table_buf.raw), 0, 4);
            }
            for &(plane, x0, y0, x1, y1) in bboxes {
                let params = SvdPostParams {
                    comp_floats,
                    tile_cells,
                    nx: dims.tile_shape[0],
                    ny: dims.tile_shape[1],
                    gpols: dims.gpols as u32,
                    terms: dims.terms as u32,
                    ncomp,
                    layout_code,
                    plane,
                    x0,
                    y0,
                    x1,
                    y1,
                    has_hi,
                };
                // SAFETY: Metal copies `params` bytes during the call.
                unsafe {
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::from(&params).cast(),
                        size_of::<SvdPostParams>(),
                        5,
                    );
                }
                let tg_x = (x1 - x0).div_ceil(POST_TILE_W) as usize;
                let tg_y = (y1 - y0).div_ceil(POST_TILE_H) as usize;
                encoder.dispatchThreadgroups_threadsPerThreadgroup(
                    MTLSize {
                        width: tg_x,
                        height: tg_y,
                        depth: ncomp as usize,
                    },
                    MTLSize {
                        width: POST_TG_THREADS,
                        height: 1,
                        depth: 1,
                    },
                );
            }
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })
    }

    /// Exit `svd22` cleanly into standard TwoSum `[pub | 0 | 0]` after
    /// post-convolving all accumulated `Fixed` blocks into `pub`, then drop
    /// `(svd_lo, svd_hi)` immediately.
    pub(super) fn exit_svd_to_twosum(
        &mut self,
        grid: &Arc<MetalGrid>,
        mut meta: std::sync::MutexGuard<'_, FixedMeta>,
        dirty: &DirtyBatch,
        active_data: std::ops::Range<usize>,
        active_psf: Option<std::ops::Range<usize>>,
    ) -> Result<(bool, u32), OperatorError> {
        let dims = grid.dims;
        let inv_scales: Vec<f32> = meta
            .blocks
            .iter()
            .map(|s| match s.mode {
                BlockMode::Fixed { exp } => inv_scale_for_exp(exp),
                BlockMode::Empty | BlockMode::TwoSum => 0.0,
            })
            .collect();
        let bboxes = collect_plane_bboxes(dims, &mut meta, true);
        let mut svd_state = meta.svd.take().expect("caller verified meta.svd.is_some()");
        for s in &mut meta.blocks {
            if matches!(s.mode, BlockMode::Fixed { .. }) {
                s.mode = BlockMode::TwoSum;
                s.pending_publish = false;
            }
        }
        meta.clear_dirty_planes();
        for &plane_u32 in &dirty.touched {
            let p = plane_u32 as usize;
            for gpol in 0..dims.gpols {
                let base = (p * dims.gpols + gpol) * dims.terms;
                for t in active_data
                    .clone()
                    .chain(active_psf.clone().unwrap_or(0..0))
                {
                    meta.blocks[base + t].mode = BlockMode::TwoSum;
                    meta.blocks[base + t].pending_publish = false;
                }
            }
        }
        drop(meta);
        self.wait_publish()?;
        let (table_buf, _) = self.device.svd_tables()?;
        let mut scales_buf = self.device.buffer(size_of_val(inv_scales.as_slice()))?;
        scales_buf
            .slice_mut::<f32>(inv_scales.len())
            .copy_from_slice(&inv_scales);
        let comp_bytes = dims.comp_floats() * size_of::<f32>();
        if !bboxes.is_empty() && inv_scales.iter().any(|&v| v != 0.0) {
            let post_cmd = self.encode_svd_post_convolve(
                grid,
                &svd_state.buffers,
                svd_state.kind,
                table_buf,
                &scales_buf,
                &bboxes,
            )?;
            let started = std::time::Instant::now();
            post_cmd.wait_until_completed();
            self.usage.wait += started.elapsed();
            if self.stage_timing {
                self.usage.completed(&post_cmd.0, true);
            }
            if post_cmd.0.status() == MTLCommandBufferStatus::Error {
                let code = post_cmd.0.error().map_or(-1, |e| e.code() as i64);
                let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
                grid.poison(err.clone());
                return Err(err);
            }
            if !svd_state.buffers.has_dense_hi() {
                if let Err(err) = drain_hi_log(&mut svd_state) {
                    grid.poison(err.clone());
                    return Err(err);
                }
                if !svd_state.sparse_hi.is_empty() {
                    apply_sparse_hi_to_pub(
                        &grid.buffer,
                        dims,
                        svd_state.kind,
                        &svd_state.sparse_hi,
                        &inv_scales,
                        &bboxes,
                    );
                }
            } else if svd_state.hi_overflowed {
                let err = svd_hi_overflow_err();
                grid.poison(err.clone());
                return Err(err);
            }
        }
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let zero_cmd = objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let blit = command.blitCommandEncoder().ok_or(failed)?;
            blit.fillBuffer_range_value(
                &grid.buffer.raw,
                objc2_foundation::NSRange::new(comp_bytes, 2 * comp_bytes),
                0,
            );
            blit.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(command)
        })?;
        let started = std::time::Instant::now();
        zero_cmd.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&zero_cmd, true);
        }
        if zero_cmd.status() == MTLCommandBufferStatus::Error {
            let code = zero_cmd.error().map_or(-1, |e| e.code() as i64);
            let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
            grid.poison(err.clone());
            return Err(err);
        }
        drop(svd_state);
        Ok((false, 0))
    }
}

/// Compute power-of-two block exponents scaled by `mult`, returning `None` when
/// any bound is non-finite/subnormal/extreme or exceeds the `2^52` safety cap.
pub(super) fn compute_needed_exps(
    bounds: &super::fixed::BlockBounds,
    mult: f32,
) -> Option<Vec<(usize, i32)>> {
    let mut needed = Vec::new();
    for (block, bound) in bounds.storage.iter_nonzero() {
        match super::fixed::exp_for_bound(bound * mult) {
            Some(e) if e != i32::MIN => needed.push((block, e)),
            Some(_) => {}
            None => return None,
        }
    }
    let max_safe_scaled = 1_u64.wrapping_shl(52) as f32;
    for (block, sv) in bounds.safety.iter_nonzero() {
        if let Some(&(_, exp)) = needed.iter().find(|&&(b, _)| b == block) {
            let scaled = (sv * mult) * super::fixed::scale_for_exp(exp);
            if !scaled.is_finite() || scaled >= max_safe_scaled {
                return None;
            }
        }
    }
    Some(needed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::svd_budget::SVD22_MIN_CELLS;

    #[test]
    fn m22_symmetry_real_device_allocation_and_budget_gate() {
        assert_eq!(M22_MODES.len(), 22);
        for (i, &(r, c)) in M22_MODES.iter().enumerate() {
            assert!(M22_MODES.contains(&(c, r)), "missing twin ({c}, {r})");
            assert!(
                !M22_MODES[i + 1..].contains(&(r, c)),
                "duplicate ({r}, {c})"
            );
        }
        let Ok(device) = crate::device::Device::shared() else {
            return;
        };
        let d = GridDims {
            cells: 32 * 32 * 4 * 5,
            planes: 1,
            gpols: 4,
            terms: 5,
            tile_shape: [32, 32],
            is_full_grid: true,
            is_half_plane: false,
        };
        let (lo_bytes, hi_bytes, _) = svd22_bytes_for(d, SvdLayout::Ilv28).unwrap();
        let exact_budget = lo_bytes + hi_bytes + SVD22_TABLES_BYTES;
        // Budget 1 byte short cleanly declines with zero device allocation.
        let before_decline = crate::device_bytes();
        assert!(
            try_allocate_svd_state(device, d, SvdLayout::Ilv28, Some(exact_budget - 1)).is_none()
        );
        assert_eq!(crate::device_bytes(), before_decline);
        // Exact budget allocates exactly `lo_bytes + hi_bytes` in `device_bytes()`.
        let before_alloc = crate::device_bytes();
        let state = try_allocate_svd_state(device, d, SvdLayout::Ilv28, Some(exact_budget))
            .expect("exact budget must activate svd22");
        assert_eq!(crate::device_bytes() - before_alloc, lo_bytes + hi_bytes);
        assert_eq!(state.device_bytes(), exact_budget);
        drop(state);
        assert_eq!(crate::device_bytes(), before_alloc);
    }

    #[test]
    fn svd22_min_cells_and_full_grid_gates() {
        let mk_dims = |w: usize, h: usize, terms: usize, is_full_grid: bool| GridDims {
            cells: w * h * 4 * terms,
            planes: 1,
            gpols: 4,
            terms,
            tile_shape: [w as u32, h as u32],
            is_full_grid,
            is_half_plane: false,
        };
        let params = Params {
            term_base: 0,
            term_count: 1,
            psf_term_count: 0,
            weighted: 0,
            write_residual: 0,
            ..Params::default()
        };
        assert_eq!(
            svd22_eligible(
                mk_dims(300, 300, 1, true),
                Kernel::Spread,
                &params,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            None
        );
        // 576^2 HP ([292, 577] = 168,484 -> full-equiv 336,968 >= 230,400) keeps svd22.
        let hp_576 = GridDims {
            cells: 292 * 577 * 4,
            planes: 1,
            gpols: 4,
            terms: 1,
            tile_shape: [292, 577],
            is_full_grid: true,
            is_half_plane: true,
        };
        assert_eq!(
            svd22_eligible(
                hp_576,
                Kernel::Spread,
                &params,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            Some(SvdLayout::Dense { terms: 1 })
        );
        // 8ch x 960^2 HP (2.44 GiB > 2 GiB cap) is rejected; 4ch x 960^2 HP (1.22 GiB) activates.
        let hp_8ch_60 = GridDims {
            cells: 8 * 484 * 961 * 4,
            planes: 8,
            gpols: 4,
            terms: 1,
            tile_shape: [484, 961],
            is_full_grid: true,
            is_half_plane: true,
        };
        assert_eq!(
            svd22_eligible(
                hp_8ch_60,
                Kernel::LinearCubeResidual,
                &params,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            None
        );
        let hp_4ch_60 = GridDims {
            cells: 4 * 484 * 961 * 4,
            planes: 4,
            ..hp_8ch_60
        };
        assert_eq!(
            svd22_eligible(
                hp_4ch_60,
                Kernel::LinearCubeResidual,
                &params,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            Some(SvdLayout::Dense { terms: 1 })
        );
        assert_eq!(
            svd22_eligible(
                mk_dims(960, 960, 1, true),
                Kernel::LinearCubeResidual,
                &params,
                true,
                0,
                true,
                false,
                None,
            ),
            Some(SvdLayout::Dense { terms: 1 })
        );
        let taylor2_data = Params {
            term_base: 0,
            term_count: 2,
            psf_term_count: 0,
            weighted: 0,
            write_residual: 0,
            ..Params::default()
        };
        assert_eq!(
            svd22_eligible(
                mk_dims(576, 576, 2, true),
                Kernel::PredictAndGridResidual,
                &taylor2_data,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            Some(SvdLayout::Dense { terms: 2 })
        );
        // Sub-tile region >= 480^2 is NOT svd22-eligible.
        assert_eq!(
            svd22_eligible(
                mk_dims(576, 576, 2, false),
                Kernel::PredictAndGridResidual,
                &taylor2_data,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            None
        );
        let taylor2_psf = Params {
            term_base: 0,
            term_count: 2,
            psf_term_base: 2,
            psf_term_count: 3,
            weighted: 0,
            write_residual: 0,
            ..Params::default()
        };
        assert_eq!(
            svd22_eligible(
                mk_dims(576, 576, 5, true),
                Kernel::SpreadDataPsf,
                &taylor2_psf,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            Some(SvdLayout::Ilv28)
        );
        assert_eq!(
            svd22_eligible(
                mk_dims(576, 576, 5, false),
                Kernel::SpreadDataPsf,
                &taylor2_psf,
                true,
                SVD22_MIN_CELLS,
                true,
                false,
                None,
            ),
            None
        );
    }
}
