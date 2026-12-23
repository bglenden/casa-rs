// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zero-atomic `2×2`-anchor-binned `8×8` cell-owned `Spheroidal7` planner,
//! unique model-leg deduplicator, and Metal encoder dispatch (#2837 Wave 2).

use casa_imaging_operator::OperatorError;
use num_complex::Complex32;
use objc2::runtime::ProtocolObject;
use objc2_metal::{MTLComputeCommandEncoder, MTLSize};

use super::Kernel;
use super::fixed::GridDims;
use super::state::Slot;
use crate::MAX_SUB;
use crate::device::{Buffer, Device, KernelKind, PsoKey};
use crate::records::{LinearPairRecord, Params, SampleRecord};

/// Maximum `BinChunk` descriptors held per ring slot (`4096 × 24 B = 96 KiB`).
pub(crate) const MAX_BIN_CHUNKS_PER_SLOT: usize = 4096;
/// Maximum deduplicated forward model legs held per ring slot (`8192 × 24 B = 192 KiB`).
pub(crate) const MAX_UNIQUE_LEGS_PER_SLOT: usize = 8192;
/// Maximum samples accumulated by one threadgroup chunk before flushing to
/// global 64-bit fixed-point `(lo, hi)`.
const MAX_CHUNK_SAMPLES: u32 = 256;
/// Minimum average samples per `2×2` anchor bin required to activate cell-owned
/// `bin_tile` dispatch (below this, sparse atomic fallback has lower overhead).
const MIN_AVG_SAMPLES_PER_BIN: usize = 16;
/// Flat open-addressed hash table capacity per worker slice (`4096` entries,
/// `40 KiB` L1-resident; caps per-slice distinct bins at `MAX_SLICE_BINS`).
const HASH_SLOTS: usize = 4096;
const HASH_MASK: usize = HASH_SLOTS - 1;
const MAX_SLICE_BINS: usize = 1024;
/// Sentinel indicating no deduplicated unique leg (or leg overflow -> inline gather).
pub(super) const NO_UNIQUE_LEG: u16 = u16::MAX;

/// Matches `struct BinChunk` in `kernels/bin_tile.metal` (`24 B`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct BinChunk {
    pub(super) start: u32,
    pub(super) count: u32,
    pub(super) tile_origin: [i32; 2],
    pub(super) plane: u32,
    pub(super) leg_base: u32,
}

const _: () = assert!(size_of::<BinChunk>() == 24);

/// Matches `struct UniqueModelLeg` in `kernels/bin_tile.metal` (`24 B`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct UniqueModelLeg {
    pub(super) model_origin: [i32; 2],
    pub(super) model_plane: u32,
    pub(super) table: u32,
    pub(super) fine: [u16; 2],
    /// Bit 0: `w_positive`, bit 1: `conj_predicted`.
    pub(super) flags: u32,
}

const _: () = assert!(size_of::<UniqueModelLeg>() == 24);

/// Matches `struct BinTileParams` in `kernels/bin_tile.metal` (`16 B`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
struct BinTileParams {
    chunks: u32,
    unique_legs: u32,
    unit_norm: u32,
    _pad1: u32,
}

const _: () = assert!(size_of::<BinTileParams>() == 16);

const _: () = assert!(
    MAX_BIN_CHUNKS_PER_SLOT * size_of::<BinChunk>()
        + MAX_UNIQUE_LEGS_PER_SLOT * size_of::<UniqueModelLeg>()
        + MAX_SUB * size_of::<u32>()
        == crate::BIN_TILE_SLOT_FIXED_BYTES
);
const _: () = assert!(
    MAX_UNIQUE_LEGS_PER_SLOT * size_of::<Complex32>() == crate::BIN_TILE_SLOT_PER_POL_BYTES
);

/// Active `bin_tile` dispatch plan attached to one ring [`Slot`].
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct BinPlan {
    pub(super) active: bool,
    pub(super) chunks: usize,
    pub(super) unique_legs: usize,
    pub(super) model_aligned: bool,
    pub(super) unit_norm: bool,
    pub(super) direct_fill: bool,
    pub(super) overflowed_legs: u64,
}

impl BinPlan {
    pub(super) fn clear(&mut self) {
        self.active = false;
        self.chunks = 0;
        self.unique_legs = 0;
        self.model_aligned = false;
        self.unit_norm = false;
        self.direct_fill = false;
        self.overflowed_legs = 0;
    }
}

/// Reusable per-slice O(N) `2×2` anchor binner + consecutive `UniqueModelLeg`
/// deduplicator (zero heap allocations after warmup).
pub(super) struct SliceBinner {
    keys: Vec<u64>,
    vals: Vec<u16>,
    touched: Vec<u16>,
    counts: Vec<u32>,
    bin_coords: Vec<(u32, i32, i32)>,
    sample_bin: Vec<u16>,
    offsets: Vec<u32>,
    pub(super) chunks: Vec<BinChunk>,
    pub(super) unique_legs: Vec<UniqueModelLeg>,
    last_leg: [Option<(UniqueModelLeg, u16)>; 2],
    last_key: u64,
    last_bin: u16,
    leg_cap: usize,
    tile_shape: [i32; 2],
    enabled: bool,
    overflowed: bool,
    pub(super) overflowed_legs: u64,
    pub(super) active: bool,
}

impl SliceBinner {
    pub(super) fn new() -> Self {
        Self {
            keys: Vec::new(),
            vals: Vec::new(),
            touched: Vec::new(),
            counts: Vec::new(),
            bin_coords: Vec::new(),
            sample_bin: Vec::new(),
            offsets: Vec::new(),
            chunks: Vec::new(),
            unique_legs: Vec::new(),
            last_leg: [None; 2],
            last_key: u64::MAX,
            last_bin: 0,
            leg_cap: 0,
            tile_shape: [0; 2],
            enabled: false,
            overflowed: false,
            overflowed_legs: 0,
            active: false,
        }
    }

    #[inline]
    pub(super) const fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub(super) fn reset(
        &mut self,
        enabled: bool,
        tile_shape: [u32; 2],
        leg_cap: usize,
        track_legs: bool,
    ) {
        for &h in &self.touched {
            self.keys[h as usize] = u64::MAX;
        }
        self.touched.clear();
        self.counts.clear();
        self.bin_coords.clear();
        self.sample_bin.clear();
        self.chunks.clear();
        self.unique_legs.clear();
        self.last_leg = [None; 2];
        self.last_key = u64::MAX;
        self.last_bin = 0;
        self.leg_cap = if track_legs { leg_cap } else { 0 };
        self.tile_shape = [tile_shape[0] as i32, tile_shape[1] as i32];
        self.enabled = enabled;
        self.overflowed = false;
        self.overflowed_legs = 0;
        self.active = false;
        if enabled && self.keys.is_empty() {
            self.keys.resize(HASH_SLOTS, u64::MAX);
            self.vals.resize(HASH_SLOTS, 0);
        }
    }

    /// Record one sample's `(plane, origin)` into its `2×2` anchor bin.
    #[inline]
    pub(super) fn record_sample(&mut self, plane: u32, origin: [i32; 2]) {
        if !self.enabled || self.overflowed {
            return;
        }
        if origin[0] < 0
            || origin[1] < 0
            || origin[0] + 7 > self.tile_shape[0]
            || origin[1] + 7 > self.tile_shape[1]
        {
            self.overflowed = true;
            return;
        }
        let bx = origin[0] & !1;
        let by = origin[1] & !1;
        let key = (u64::from(plane) << 32) | (u64::from(bx as u32) << 16) | u64::from(by as u32);
        let bin = if key == self.last_key {
            self.counts[self.last_bin as usize] += 1;
            self.last_bin
        } else {
            let mut h = ((key.wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 52) as usize & HASH_MASK;
            let found = loop {
                let k = self.keys[h];
                if k == key {
                    let b = self.vals[h];
                    self.counts[b as usize] += 1;
                    break b;
                }
                if k == u64::MAX {
                    let next = self.counts.len();
                    if next >= MAX_SLICE_BINS {
                        self.overflowed = true;
                        return;
                    }
                    let b = next as u16;
                    self.keys[h] = key;
                    self.vals[h] = b;
                    self.touched.push(h as u16);
                    self.counts.push(1);
                    self.bin_coords.push((plane, bx, by));
                    break b;
                }
                h = (h + 1) & HASH_MASK;
            };
            self.last_key = key;
            self.last_bin = found;
            found
        };
        self.sample_bin.push(bin);
    }

    /// Deduplicate one forward model leg for `LinearCubeResidual`, returning
    /// its slice-local leg index or [`NO_UNIQUE_LEG`] if capped.
    #[inline]
    pub(super) fn intern_leg(&mut self, slot: usize, leg: UniqueModelLeg) -> u16 {
        if !self.enabled || self.leg_cap == 0 {
            return NO_UNIQUE_LEG;
        }
        if let Some((prev, idx)) = self.last_leg[slot]
            && prev == leg
        {
            return idx;
        }
        let other = slot ^ 1;
        if let Some((prev, idx)) = self.last_leg[other]
            && prev == leg
        {
            self.last_leg[slot] = Some((leg, idx));
            return idx;
        }
        let next = self.unique_legs.len();
        if next >= self.leg_cap {
            self.overflowed_legs += 1;
            return NO_UNIQUE_LEG;
        }
        let idx = next as u16;
        self.unique_legs.push(leg);
        self.last_leg[slot] = Some((leg, idx));
        idx
    }

    /// Build `self.chunks` and scatter slice-global sample indices into
    /// `order_slice[..written]` when bin density meets `MIN_AVG_SAMPLES_PER_BIN`.
    pub(super) fn finalize(
        &mut self,
        slice_offset: usize,
        written: usize,
        order_slice: &mut [u32],
    ) {
        if !self.enabled
            || self.overflowed
            || written == 0
            || self.counts.is_empty()
            || self.sample_bin.len() != written
            || written < self.counts.len() * MIN_AVG_SAMPLES_PER_BIN
        {
            self.active = false;
            return;
        }
        self.offsets.clear();
        self.offsets.reserve(self.counts.len());
        let mut local_off = 0_u32;
        let base_u32 = slice_offset as u32;
        for (bin_idx, &cnt) in self.counts.iter().enumerate() {
            self.offsets.push(local_off);
            let (plane, bx, by) = self.bin_coords[bin_idx];
            let mut rem = cnt;
            let mut cur = base_u32 + local_off;
            while rem > 0 {
                let take = rem.min(MAX_CHUNK_SAMPLES);
                self.chunks.push(BinChunk {
                    start: cur,
                    count: take,
                    tile_origin: [bx, by],
                    plane,
                    leg_base: 0,
                });
                cur += take;
                rem -= take;
            }
            local_off += cnt;
        }
        for (local_idx, &b) in self.sample_bin.iter().enumerate() {
            let dst = self.offsets[b as usize] as usize;
            self.offsets[b as usize] = (dst + 1) as u32;
            order_slice[dst] = base_u32 + local_idx as u32;
        }
        self.active = true;
    }
}

/// Whether `kernel` + `params` + `dims` can execute on a `bin_tile` kernel
/// when planar fixed-point (`layout_code == 0`) is active.
#[inline]
pub(super) fn bin_tile_kernel_eligible(
    kernel: Kernel,
    dims: GridDims,
    params: &Params,
    all_spheroidal7: bool,
    enable_bin_tile: bool,
    model_aligned: bool,
) -> bool {
    if !enable_bin_tile
        || !all_spheroidal7
        || !dims.is_full_grid
        || params.gpols == 0
        || params.gpols > 4
        || params.npol == 0
        || params.npol > 4
        || params.write_residual != 0
        || params.native != 0
    {
        return false;
    }
    match kernel {
        Kernel::LinearCubeResidual => params.term_count == 1 && params.model_terms == 1,
        Kernel::Spread => matches!(params.term_count, 1 | 2),
        Kernel::SpreadDataPsf => {
            (params.term_count == 1 && params.psf_term_count == 1)
                || (params.term_count == 2 && params.psf_term_count == 3)
        }
        Kernel::Residual => {
            model_aligned
                && matches!(params.term_count, 1 | 2)
                && params.model_terms == params.term_count
        }
        _ => false,
    }
}

/// Lazily ensure `slot`'s `bin_tile` device buffers cover `chunks`, `legs`,
/// `npol`, and `leg_ref_len` within the compile-time admitted cap.
pub(super) fn ensure_bin_slot_buffers(
    device: &Device,
    slot: &mut Slot,
    chunks: usize,
    legs: usize,
    npol: usize,
    leg_ref_len: usize,
) -> Result<(), OperatorError> {
    let chunk_bytes = chunks.min(MAX_BIN_CHUNKS_PER_SLOT) * size_of::<BinChunk>();
    if chunk_bytes > 0 && slot.bin_chunks.bytes < chunk_bytes {
        slot.bin_chunks = device.buffer(MAX_BIN_CHUNKS_PER_SLOT * size_of::<BinChunk>())?;
    }
    if legs > 0 {
        let leg_bytes = legs.min(MAX_UNIQUE_LEGS_PER_SLOT) * size_of::<UniqueModelLeg>();
        if slot.unique_legs.bytes < leg_bytes {
            slot.unique_legs =
                device.buffer(MAX_UNIQUE_LEGS_PER_SLOT * size_of::<UniqueModelLeg>())?;
        }
        let sum_bytes = legs.min(MAX_UNIQUE_LEGS_PER_SLOT) * npol * size_of::<Complex32>();
        if slot.leg_sums.bytes < sum_bytes {
            slot.leg_sums =
                device.buffer(MAX_UNIQUE_LEGS_PER_SLOT * npol * size_of::<Complex32>())?;
        }
    }
    if leg_ref_len > 0 {
        let ref_bytes = leg_ref_len.min(MAX_SUB) * size_of::<u32>();
        if slot.leg_refs.bytes < ref_bytes {
            slot.leg_refs = device.buffer(MAX_SUB * size_of::<u32>())?;
        }
    }
    Ok(())
}

/// Lazily ensure `slot.leg_refs` covers `capacity` entries so worker threads
/// can write per-sample leg pairs directly into mapped Metal memory.
pub(super) fn ensure_bin_leg_refs(
    device: &Device,
    slot: &mut Slot,
    capacity: usize,
) -> Result<(), OperatorError> {
    let ref_bytes = capacity.min(MAX_SUB) * size_of::<u32>();
    if ref_bytes > 0 && slot.leg_refs.bytes < ref_bytes {
        slot.leg_refs = device.buffer(MAX_SUB * size_of::<u32>())?;
    }
    Ok(())
}

/// Merge finalized per-slice `SliceBinner` plans into `slot`'s device buffers
/// for `DirectRingFiller::commit` with zero main-thread `leg_refs` copying
/// (each `BinChunk` carries its slice's `leg_base` offset).
#[allow(clippy::too_many_arguments)]
pub(super) fn merge_direct_bin_plans(
    device: &Device,
    slot: &mut Slot,
    kernel: Kernel,
    npol: usize,
    model_aligned: bool,
    slice_written: &[usize],
    binners: &[&SliceBinner],
) -> Result<(), OperatorError> {
    slot.bin_plan.clear();
    slot.bin_plan.direct_fill = true;
    let mut total_chunks = 0_usize;
    let mut total_legs = 0_usize;
    let mut overflowed_legs = 0_u64;
    let mut non_empty = 0_usize;
    for (&written, binner) in slice_written.iter().zip(binners) {
        if written == 0 {
            continue;
        }
        non_empty += 1;
        if !binner.active {
            return Ok(());
        }
        total_chunks += binner.chunks.len();
        total_legs += binner.unique_legs.len();
        overflowed_legs += binner.overflowed_legs;
    }
    if non_empty == 0 || total_chunks == 0 || total_chunks > MAX_BIN_CHUNKS_PER_SLOT {
        return Ok(());
    }
    let use_legs = kernel == Kernel::LinearCubeResidual
        && total_legs > 0
        && total_legs <= MAX_UNIQUE_LEGS_PER_SLOT
        && slot.leg_refs.bytes >= MAX_SUB * size_of::<u32>();
    ensure_bin_slot_buffers(
        device,
        slot,
        total_chunks,
        if use_legs { total_legs } else { 0 },
        npol,
        0,
    )?;

    let dst_chunks = slot.bin_chunks.slice_mut::<BinChunk>(total_chunks);
    let mut c_cursor = 0_usize;
    let mut merged_legs = 0_usize;
    if use_legs {
        let dst_legs = slot.unique_legs.slice_mut::<UniqueModelLeg>(total_legs);
        for (&written, binner) in slice_written.iter().zip(binners) {
            if written == 0 {
                continue;
            }
            let leg_base = merged_legs as u32;
            let nlegs = binner.unique_legs.len();
            dst_legs[merged_legs..merged_legs + nlegs].copy_from_slice(&binner.unique_legs);
            merged_legs += nlegs;
            for &ch in &binner.chunks {
                let mut stamped = ch;
                stamped.leg_base = leg_base;
                dst_chunks[c_cursor] = stamped;
                c_cursor += 1;
            }
        }
    } else {
        for (&written, binner) in slice_written.iter().zip(binners) {
            if written == 0 {
                continue;
            }
            let n = binner.chunks.len();
            dst_chunks[c_cursor..c_cursor + n].copy_from_slice(&binner.chunks);
            c_cursor += n;
        }
    }

    slot.bin_plan = BinPlan {
        active: true,
        chunks: total_chunks,
        unique_legs: merged_legs,
        model_aligned,
        unit_norm: true,
        direct_fill: true,
        overflowed_legs,
    };
    Ok(())
}

/// Build a `bin_tile` plan over a `SampleBuffer`-filled ring slot (used by
/// `MetalBackend::apply` and `apply_data_and_psf_parts` so direct unit/T1 tests
/// exercise the exact same `bin_tile` kernels as `DirectRingFiller`).
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_sample_buffer_bins(
    device: &Device,
    slot: &mut Slot,
    binner: &mut SliceBinner,
    kernel: Kernel,
    count: usize,
    npol: usize,
    tile_shape: [u32; 2],
    model_aligned: bool,
) -> Result<(), OperatorError> {
    slot.bin_plan.clear();
    if count < MIN_AVG_SAMPLES_PER_BIN {
        return Ok(());
    }
    let track_legs = kernel == Kernel::LinearCubeResidual;
    binner.reset(true, tile_shape, MAX_UNIQUE_LEGS_PER_SLOT, track_legs);
    let mut leg_refs_local = if track_legs {
        Vec::with_capacity(count)
    } else {
        Vec::new()
    };
    {
        let records = slot.records.slice::<SampleRecord>(count);
        let pairs = track_legs.then(|| slot.sources.slice::<LinearPairRecord>(count));
        for (i, rec) in records.iter().enumerate() {
            if rec.clip_low[0] >= rec.clip_high[0] || rec.clip_low[1] >= rec.clip_high[1] {
                binner.overflowed = true;
                return Ok(());
            }
            binner.record_sample(rec.plane, rec.origin);
            if binner.overflowed {
                return Ok(());
            }
            if let Some(ps) = pairs {
                let lp = ps[i];
                let leg0 = if (rec.flags & 4) != 0 {
                    let f = ((rec.flags >> 1) & 1) | (((rec.flags >> 8) & 1) << 1);
                    binner.intern_leg(
                        0,
                        UniqueModelLeg {
                            model_origin: lp.p0_origin,
                            model_plane: rec.model_plane,
                            table: rec.prediction_table,
                            fine: rec.prediction_fine,
                            flags: f,
                        },
                    )
                } else {
                    NO_UNIQUE_LEG
                };
                let leg1 = if (rec.flags & 4096) != 0 {
                    let f = ((rec.flags >> 11) & 1) | (((rec.flags >> 14) & 1) << 1);
                    binner.intern_leg(
                        1,
                        UniqueModelLeg {
                            model_origin: lp.p1_origin,
                            model_plane: lp.p1_plane,
                            table: rec.spectral.to_bits(),
                            fine: lp.p1_fine,
                            flags: f,
                        },
                    )
                } else {
                    NO_UNIQUE_LEG
                };
                leg_refs_local.push(u32::from(leg0) | (u32::from(leg1) << 16));
            }
        }
    }
    let order = slot.order.slice_mut::<u32>(count);
    binner.finalize(0, count, order);
    if !binner.active || binner.chunks.is_empty() || binner.chunks.len() > MAX_BIN_CHUNKS_PER_SLOT {
        return Ok(());
    }
    let total_chunks = binner.chunks.len();
    let total_legs = if track_legs {
        binner.unique_legs.len()
    } else {
        0
    };
    ensure_bin_slot_buffers(
        device,
        slot,
        total_chunks,
        total_legs,
        npol,
        if total_legs > 0 { count } else { 0 },
    )?;
    slot.bin_chunks
        .slice_mut::<BinChunk>(total_chunks)
        .copy_from_slice(&binner.chunks);
    if total_legs > 0 {
        slot.unique_legs
            .slice_mut::<UniqueModelLeg>(total_legs)
            .copy_from_slice(&binner.unique_legs);
        slot.leg_refs
            .slice_mut::<u32>(count)
            .copy_from_slice(&leg_refs_local);
    }
    slot.bin_plan = BinPlan {
        active: true,
        chunks: total_chunks,
        unique_legs: total_legs,
        model_aligned,
        unit_norm: false,
        direct_fill: false,
        overflowed_legs: binner.overflowed_legs,
    };
    Ok(())
}

/// Encode the `bin_tile` compute dispatch(es) for `slot` on `encoder`.
#[allow(clippy::too_many_arguments)]
pub(super) fn encode_bin_tile(
    device: &Device,
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    kernel: Kernel,
    slot: &Slot,
    params: Params,
    half_plane: bool,
    single_route: bool,
    uint_addr: bool,
) -> Result<(), OperatorError> {
    let plan = slot.bin_plan;
    let bp = BinTileParams {
        chunks: plan.chunks as u32,
        unique_legs: plan.unique_legs as u32,
        unit_norm: u32::from(plan.unit_norm),
        _pad1: 0,
    };
    bind_buf(encoder, &slot.bin_chunks, 18);
    if kernel == Kernel::LinearCubeResidual {
        bind_buf(encoder, &slot.unique_legs, 19);
        bind_buf(encoder, &slot.leg_sums, 20);
        bind_buf(encoder, &slot.leg_refs, 21);
    }
    // SAFETY: Metal copies the 16-byte `BinTileParams` during the call.
    unsafe {
        encoder.setBytes_length_atIndex(
            std::ptr::NonNull::from(&bp).cast(),
            size_of::<BinTileParams>(),
            22,
        );
        encoder.setBytes_length_atIndex(
            std::ptr::NonNull::from(&params).cast(),
            size_of::<Params>(),
            7,
        );
    }

    if kernel == Kernel::LinearCubeResidual && plan.unique_legs > 0 {
        let gkey = PsoKey::new(
            KernelKind::BinGatherUniqueLegs,
            params.gpols,
            1,
            false,
            half_plane,
            single_route,
            true,
            false,
            false,
            false,
            uint_addr,
            false,
            false,
            false,
            false,
            false,
        );
        let gpipe = device.pipeline(gkey);
        encoder.setComputePipelineState(&gpipe.state);
        encoder.dispatchThreadgroups_threadsPerThreadgroup(
            MTLSize {
                width: plan.unique_legs.div_ceil(gpipe.threads),
                height: 1,
                depth: 1,
            },
            MTLSize {
                width: gpipe.threads,
                height: 1,
                depth: 1,
            },
        );
    }

    let kind = match (kernel, params.term_count) {
        (Kernel::LinearCubeResidual, 1) => KernelKind::Bin2x2LinearCubeResidual,
        (Kernel::Spread, 1) => KernelKind::Bin2x2SpreadT1,
        (Kernel::Spread, 2) => KernelKind::Bin2x2SpreadT2,
        (Kernel::SpreadDataPsf, 1) => KernelKind::Bin2x2DataPsfT1,
        (Kernel::SpreadDataPsf, 2) => KernelKind::Bin2x2DataPsfT2,
        (Kernel::Residual, 1) => KernelKind::Bin2x2ResidualT1,
        (Kernel::Residual, 2) => KernelKind::Bin2x2ResidualT2,
        _ => unreachable!("bin_tile_kernel_eligible gated kernel and term_count"),
    };
    let tg_threads = 64usize;
    let key = PsoKey::new(
        kind,
        params.gpols,
        params.term_count,
        false,
        half_plane,
        single_route,
        true,
        false,
        false,
        false,
        uint_addr,
        false,
        false,
        false,
        false,
        false,
    );
    let pipe = device.pipeline(key);
    encoder.setComputePipelineState(&pipe.state);
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: plan.chunks,
            height: 1,
            depth: 1,
        },
        MTLSize {
            width: tg_threads,
            height: 1,
            depth: 1,
        },
    );
    Ok(())
}

#[inline]
fn bind_buf(encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>, buffer: &Buffer, index: usize) {
    // SAFETY: the command buffer retains every buffer it binds.
    unsafe { encoder.setBuffer_offset_atIndex(Some(&buffer.raw), 0, index) };
}
