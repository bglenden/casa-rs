// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared device-side convolution kernel tables and arenas
//! ([`DeviceKernels`]), reused across every gridding owner and predictor
//! serving one kernel set in a pass (#794).

use std::ops::Range;
use std::sync::{Arc, RwLock, RwLockReadGuard};

use casa_imaging_operator::{
    CellHold, ConvolutionFunctionSet, Mode, OperatorError, SampleBlock, TapLayout, TapUse,
};
use num_complex::Complex32;

use crate::device::{Buffer, Device};
use crate::records::{KnownTable, KnownTables, TableRecord, Targets};

/// A growing device array of kernel values.
pub(super) struct Arena {
    pub(super) buffer: Buffer,
    pub(super) used: usize,
}

impl Arena {
    /// Append `values`, growing the device array when full; returns their
    /// first index. The first growth takes `reserve` bytes, the set's
    /// declared footprint, so an honest set's arena never grows again; a
    /// set that lends more than it declared doubles from there. Commands
    /// still running read only values appended before them, which this
    /// never rewrites: a grown array is a new buffer, and they keep the
    /// old one.
    fn append<T: Copy>(
        &mut self,
        device: &Device,
        values: &[T],
        reserve: usize,
    ) -> Result<u32, OperatorError> {
        self.append_with(device, values.len(), reserve, |dst| {
            dst.copy_from_slice(values);
        })
    }

    fn append_with<T: Copy>(
        &mut self,
        device: &Device,
        len: usize,
        reserve: usize,
        fill: impl FnOnce(&mut [T]),
    ) -> Result<u32, OperatorError> {
        let needed = (self.used + len) * size_of::<T>();
        if self.buffer.bytes < needed {
            let mut grown = device.buffer(needed.max(2 * self.buffer.bytes).max(reserve))?;
            grown
                .slice_mut::<T>(self.used)
                .copy_from_slice(self.buffer.slice::<T>(self.used));
            self.buffer = grown;
        }
        let offset = self.used;
        fill(&mut self.buffer.slice_mut::<T>(self.used + len)[offset..]);
        self.used += len;
        Ok(u32::try_from(offset).expect("kernel arenas fit u32 indices"))
    }
}

/// What a shared kernel store reserves for its kernel copies at their first
/// upload, from the set's declared footprint: the taps of every cell in one
/// arena (a set lends one tap layout), and a table record per cell.
#[derive(Clone, Copy)]
struct Reserve {
    taps: usize,
    tables: usize,
}

pub(super) struct KernelState {
    pub(super) known: KnownTables,
    pub(super) tables: Vec<TableRecord>,
    pub(super) widest: usize,
    pub(super) ramp_stride: usize,
    pub(super) table_buffer: Buffer,
    pub(super) rows: Arena,
    pub(super) dense: Arena,
}

struct SharedKernels {
    device: &'static Device,
    /// Heap address of the [`ConvolutionFunctionSet`] this store was built
    /// for, used to verify callers pass the same set across major cycles.
    cf_addr: usize,
    /// True only when the underlying set is the canonical CASA `Spheroidal` CF.
    is_canonical_spheroidal: bool,
    /// True when every dense cell in this store is packed as de-interleaved
    /// `16 × (hx + 1) × (hy + 1)` quarter-planes (`FC_QUADRANT_CF`).
    all_quadrant_cf: bool,
    reserve: Reserve,
    state: RwLock<KernelState>,
}

/// Shared Metal device buffers and lookup tables for one
/// [`ConvolutionFunctionSet`].
///
/// Constructing one [`DeviceKernels`] per domain and passing it to
/// [`super::MetalBackend::with_kernels`] lets every gridding owner and
/// prediction backend share a single device copy of every uploaded kernel
/// cell across passes and major cycles, bounded together by
/// [`crate::kernel_bytes`] (#794).
#[derive(Clone)]
pub struct DeviceKernels {
    inner: Arc<SharedKernels>,
}

impl DeviceKernels {
    /// Allocate an empty shared kernel store for `kernels` on the system
    /// Metal device.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] when no qualifying Metal device is available
    /// or initial buffer allocation fails.
    pub fn new(kernels: &dyn ConvolutionFunctionSet) -> Result<Self, OperatorError> {
        let device = Device::shared()?;
        let cf_addr = std::ptr::from_ref(kernels).cast::<()>() as usize;
        let is_canonical_spheroidal = kernels.is_canonical_spheroidal();
        let all_quadrant_cf = kernels.is_quadrant_symmetric_os4();
        let footprint = kernels.tap_footprint();
        let tap_bytes = if all_quadrant_cf {
            kernels
                .quadrant_os4_tap_bytes()
                .unwrap_or(footprint.tap_bytes)
        } else {
            footprint.tap_bytes
        };
        let reserve = Reserve {
            taps: usize::try_from(tap_bytes).expect("a kernel set's taps fit usize"),
            tables: footprint.cells * size_of::<TableRecord>(),
        };
        let state = KernelState {
            known: KnownTables::new(),
            tables: Vec::new(),
            widest: 0,
            ramp_stride: 0,
            table_buffer: device.buffer(0)?,
            rows: Arena {
                buffer: device.buffer(0)?,
                used: 0,
            },
            dense: Arena {
                buffer: device.buffer(0)?,
                used: 0,
            },
        };
        Ok(Self {
            inner: Arc::new(SharedKernels {
                device,
                cf_addr,
                is_canonical_spheroidal,
                all_quadrant_cf,
                reserve,
                state: RwLock::new(state),
            }),
        })
    }

    /// Bytes this store holds on the device and host for uploaded kernel
    /// copies: the device arenas and table buffer, and the host's table
    /// records, norm tables, and lookup map.
    #[must_use]
    pub fn bytes_held(&self) -> u64 {
        let state = self.read_state();
        let device = state.rows.buffer.bytes + state.dense.buffer.bytes + state.table_buffer.bytes;
        let norms = state
            .known
            .values()
            .map(KnownTable::norm_bytes)
            .sum::<usize>();
        let map = state.known.capacity()
            * (size_of::<((casa_imaging_operator::CfKey, TapUse), KnownTable)>() + 1);
        let records = state.tables.capacity() * size_of::<TableRecord>();
        (device + norms + map + records) as u64
    }

    pub(super) fn matches_cf(&self, cf: &dyn ConvolutionFunctionSet) -> bool {
        std::ptr::from_ref(cf).cast::<()>() as usize == self.inner.cf_addr
    }

    pub(super) fn is_canonical_spheroidal(&self) -> bool {
        self.inner.is_canonical_spheroidal
    }

    pub(super) fn all_quadrant_cf(&self) -> bool {
        self.inner.all_quadrant_cf
    }

    pub(super) fn device(&self) -> &'static Device {
        self.inner.device
    }

    pub(super) fn read_state(&self) -> RwLockReadGuard<'_, KernelState> {
        self.inner
            .state
            .read()
            .expect("metal kernel store lock poisoned")
    }

    pub(super) fn with_known<R>(&self, f: impl FnOnce(&KnownTables) -> R) -> R {
        let state = self.read_state();
        f(&state.known)
    }

    /// Upload all distinct cells the dispatch reads from this sample range
    /// that the store does not hold yet; returns the number of cells this call
    /// uploaded.
    pub(super) fn learn(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        block: &SampleBlock<'_>,
        range: Range<usize>,
        targets: &Targets<'_>,
    ) -> Result<u64, OperatorError> {
        if range.is_empty() {
            return Ok(0);
        }
        if let Some(key) = cf.uniform_key() {
            {
                let state = self.read_state();
                if targets
                    .uses()
                    .all(|usage| state.known.contains_key(&cf.tap_id(key, usage)))
                {
                    return Ok(0);
                }
            }
            let mut state = self
                .inner
                .state
                .write()
                .expect("metal kernel store lock poisoned");
            let known_before = state.tables.len();
            let device = self.inner.device;
            let reserve = self.inner.reserve;
            let quadrant_cf = self.inner.all_quadrant_cf;
            for usage in targets.uses() {
                let id = cf.tap_id(key, usage);
                if state.known.contains_key(&id) {
                    continue;
                }
                let mut hold = CellHold::new();
                upload_cell(
                    &mut state,
                    device,
                    reserve,
                    quadrant_cf,
                    cf,
                    key,
                    usage,
                    &mut hold,
                )?;
            }
            let uploaded = (state.tables.len() - known_before) as u64;
            if uploaded > 0 {
                flush_new_tables(&mut state, device, reserve, known_before)?;
            }
            return Ok(uploaded);
        }
        {
            let state = self.read_state();
            let mut last = None;
            let missing = block.placements[range.clone()].iter().any(|placement| {
                let key = placement.cf;
                if last == Some(key) {
                    return false;
                }
                last = Some(key);
                targets
                    .uses()
                    .any(|usage| !state.known.contains_key(&cf.tap_id(key, usage)))
            });
            if !missing {
                return Ok(0);
            }
        }

        let mut state = self
            .inner
            .state
            .write()
            .expect("metal kernel store lock poisoned");
        let known_before = state.tables.len();
        let mut last = None;
        let device = self.inner.device;
        let reserve = self.inner.reserve;
        let quadrant_cf = self.inner.all_quadrant_cf;
        for placement in &block.placements[range] {
            let key = placement.cf;
            if last == Some(key) {
                continue;
            }
            last = Some(key);
            for usage in targets.uses() {
                let id = cf.tap_id(key, usage);
                if state.known.contains_key(&id) {
                    continue;
                }
                let mut hold = CellHold::new();
                upload_cell(
                    &mut state,
                    device,
                    reserve,
                    quadrant_cf,
                    cf,
                    key,
                    usage,
                    &mut hold,
                )?;
            }
        }
        let uploaded = (state.tables.len() - known_before) as u64;
        if uploaded > 0 {
            flush_new_tables(&mut state, device, reserve, known_before)?;
        }
        Ok(uploaded)
    }

    /// Learn every `TapUse::Predict` cell referenced by `pairs` in `range`
    /// that is not yet uploaded (a linear-cube leg's `cf` can cross a W-plane
    /// boundary relative to the adjoint sample's `cf`).
    pub(super) fn learn_linear_pairs(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        pairs: &[crate::LinearCubePair],
        range: Range<usize>,
    ) -> Result<u64, OperatorError> {
        if range.is_empty() {
            return Ok(0);
        }
        let missing = {
            let state = self.read_state();
            let single_key = cf.uniform_key().or_else(|| {
                (self.inner.reserve.tables == size_of::<TableRecord>())
                    .then(casa_imaging_operator::CfKey::default)
            });
            if let Some(key) = single_key
                && state.known.contains_key(&cf.tap_id(key, TapUse::Predict))
            {
                return Ok(0);
            }
            let mut last = None;
            pairs[range.clone()].iter().any(|pair| {
                (0..2).any(|leg| {
                    if pair.plane[leg] == crate::LinearCubePair::UNUSED_PLANE {
                        return false;
                    }
                    let key = pair.cf_key(leg);
                    if last == Some(key) {
                        return false;
                    }
                    last = Some(key);
                    !state.known.contains_key(&cf.tap_id(key, TapUse::Predict))
                })
            })
        };
        if !missing {
            return Ok(0);
        }
        let mut state = self
            .inner
            .state
            .write()
            .expect("metal kernel store lock poisoned");
        let known_before = state.tables.len();
        let mut last = None;
        let device = self.inner.device;
        let reserve = self.inner.reserve;
        let quadrant_cf = self.inner.all_quadrant_cf;
        for pair in &pairs[range] {
            for leg in 0..2 {
                if pair.plane[leg] == crate::LinearCubePair::UNUSED_PLANE {
                    continue;
                }
                let key = pair.cf_key(leg);
                if last == Some(key) {
                    continue;
                }
                last = Some(key);
                let usage = TapUse::Predict;
                if state.known.contains_key(&cf.tap_id(key, usage)) {
                    continue;
                }
                let mut hold = CellHold::new();
                upload_cell(
                    &mut state,
                    device,
                    reserve,
                    quadrant_cf,
                    cf,
                    key,
                    usage,
                    &mut hold,
                )?;
            }
        }
        let uploaded = (state.tables.len() - known_before) as u64;
        if uploaded > 0 {
            flush_new_tables(&mut state, device, reserve, known_before)?;
        }
        Ok(uploaded)
    }

    /// Learn every cell referenced by `parts` for `targets` and report whether
    /// every distinct cell can run through fused Data+PSF kernels
    /// (`spread_single_data_psf`, `spread_single_dense_data_psf`, or
    /// `spread_simd_data_psf`).
    pub(super) fn can_fuse_data_and_psf(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        targets: &Targets<'_>,
    ) -> Result<(bool, u64), OperatorError> {
        let mut uploaded = 0_u64;
        for block in parts {
            if !block.is_empty() {
                uploaded += self.learn(cf, block, 0..block.len(), targets)?;
            }
        }
        let state = self.read_state();
        if let Some(key) = cf.uniform_key() {
            let data_id = cf.tap_id(key, TapUse::Grid(Mode::Data));
            let ok = data_id == cf.tap_id(key, TapUse::Grid(Mode::Psf))
                && cf.adjoint_conjugates(key, Mode::Data, false)
                    == cf.adjoint_conjugates(key, Mode::Psf, false)
                && cf.adjoint_conjugates(key, Mode::Data, true)
                    == cf.adjoint_conjugates(key, Mode::Psf, true)
                && cf.pointing_origin_shift(key, false) == cf.pointing_origin_shift(key, true)
                && state.known.contains_key(&data_id);
            return Ok((ok, uploaded));
        }
        let mut last = None;
        for block in parts {
            for placement in block.placements {
                let key = placement.cf;
                if last == Some(key) {
                    continue;
                }
                last = Some(key);
                let data_id = cf.tap_id(key, TapUse::Grid(Mode::Data));
                if data_id != cf.tap_id(key, TapUse::Grid(Mode::Psf)) {
                    return Ok((false, uploaded));
                }
                if cf.adjoint_conjugates(key, Mode::Data, false)
                    != cf.adjoint_conjugates(key, Mode::Psf, false)
                    || cf.adjoint_conjugates(key, Mode::Data, true)
                        != cf.adjoint_conjugates(key, Mode::Psf, true)
                    || cf.pointing_origin_shift(key, false) != cf.pointing_origin_shift(key, true)
                {
                    return Ok((false, uploaded));
                }
                if !state.known.contains_key(&data_id) {
                    return Ok((false, uploaded));
                }
            }
        }
        Ok((true, uploaded))
    }
}

/// Pack one scalar (`mueller_planes == 1`), oversampling-4, odd-support dense
/// complex cell into de-interleaved `16 × (hx + 1) × (hy + 1)` quarter-planes:
/// quarter-plane `qp = (ay & 3) * 4 + (ax & 3)` holds `Q(4*qx + rx_mod, 4*qy + ry_mod)`
/// at index `qp * (hx + 1) * (hy + 1) + qy * (hx + 1) + qx`.
///
/// Unused boundary slots `(ax = 4*hx + 3)` and `(ay = 4*hy + 3)` are zeroed.
fn pack_quadrant_os4_into(data: &[Complex32], support: [u16; 2], dst: &mut [Complex32]) {
    let sx = usize::from(support[0]);
    let sy = usize::from(support[1]);
    assert!(
        sx % 2 == 1 && sy % 2 == 1,
        "quadrant-os4 packing requires odd support, got {support:?}"
    );
    let hx = sx / 2;
    let hy = sy / 2;
    let qx_len = hx + 1;
    let qy_len = hy + 1;
    let qstride = qx_len * qy_len;
    assert_eq!(
        data.len(),
        25 * sx * sy,
        "quadrant-os4 source must hold 25 × sx × sy taps"
    );
    assert_eq!(
        dst.len(),
        16 * qstride,
        "quadrant-os4 destination must hold 16 × (hx + 1) × (hy + 1) taps"
    );
    dst.fill(Complex32::default());

    let y_sources = [
        (2usize, hy, qy_len),
        (3, hy, qy_len),
        (4, hy, qy_len),
        (1, hy + 1, hy),
    ];
    let x_sources = [
        (2usize, hx, qx_len),
        (3, hx, qx_len),
        (4, hx, qx_len),
        (1, hx + 1, hx),
    ];

    for (ry_mod, &(oy, iy_base, qy_max)) in y_sources.iter().enumerate() {
        for (rx_mod, &(ox, ix_base, qx_max)) in x_sources.iter().enumerate() {
            let qp = ry_mod * 4 + rx_mod;
            let tile_base = (oy * 5 + ox) * sy * sx;
            let qp_base = qp * qstride;
            for qy in 0..qy_max {
                let src_row = tile_base + (iy_base + qy) * sx + ix_base;
                let dst_row = qp_base + qy * qx_len;
                dst[dst_row..dst_row + qx_max].copy_from_slice(&data[src_row..src_row + qx_max]);
            }
        }
    }

    #[cfg(debug_assertions)]
    debug_assert_quadrant_symmetry_os4(data, support, dst);
}

#[cfg(debug_assertions)]
fn debug_assert_quadrant_symmetry_os4(data: &[Complex32], support: [u16; 2], packed: &[Complex32]) {
    let sx = usize::from(support[0]);
    let sy = usize::from(support[1]);
    let hx = sx / 2;
    let hy = sy / 2;
    let qx_len = hx + 1;
    let qstride = qx_len * (hy + 1);
    let sample_ix = [0, 1.min(sx - 1), hx, (hx + 1).min(sx - 1), sx - 1];
    let sample_iy = [0, 1.min(sy - 1), hy, (hy + 1).min(sy - 1), sy - 1];
    for oy in 0..5usize {
        for ox in 0..5usize {
            let tile_base = (oy * 5 + ox) * sy * sx;
            for &iy in &sample_iy {
                let py = (iy as isize - hy as isize) * 4 + (oy as isize - 2);
                let ay = py.unsigned_abs();
                for &ix in &sample_ix {
                    let px = (ix as isize - hx as isize) * 4 + (ox as isize - 2);
                    let ax = px.unsigned_abs();
                    let qp = (ay & 3) * 4 + (ax & 3);
                    let got = packed[qp * qstride + (ay >> 2) * qx_len + (ax >> 2)];
                    let want = data[tile_base + iy * sx + ix];
                    debug_assert_eq!(
                        (got.re.to_bits(), got.im.to_bits()),
                        (want.re.to_bits(), want.im.to_bits()),
                        "quadrant-os4 symmetry violated at ox={ox} oy={oy} ix={ix} iy={iy}: got={got:?} want={want:?}"
                    );
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn upload_cell(
    state: &mut KernelState,
    device: &Device,
    reserve: Reserve,
    quadrant_cf: bool,
    cf: &dyn ConvolutionFunctionSet,
    key: casa_imaging_operator::CfKey,
    usage: TapUse,
    hold: &mut CellHold,
) -> Result<(), OperatorError> {
    let id = cf.tap_id(key, usage);
    let taps = usage
        .taps(cf, key, hold)
        .ok_or(OperatorError::WeightKernelUnavailable { key })?;
    let index = u32::try_from(state.tables.len()).expect("kernel tables fit u32");
    let table = match taps {
        TapLayout::SeparableReal {
            rows,
            support,
            oversampling,
        } => {
            assert!(
                !quadrant_cf,
                "is_quadrant_symmetric_os4() set lent separable taps for {key:?}"
            );
            TableRecord {
                offset: state.rows.append(device, rows, reserve.taps)?,
                support: [support, support],
                oversampling,
                mueller_planes: 1,
                dense: 0,
            }
        }
        TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } => {
            let offset = if quadrant_cf {
                assert!(
                    oversampling == 4
                        && mueller_planes == 1
                        && support[0] % 2 == 1
                        && support[1] % 2 == 1,
                    "is_quadrant_symmetric_os4() set lent incompatible dense cell: \
                     support={support:?}, oversampling={oversampling}, mueller_planes={mueller_planes}"
                );
                let packed_len =
                    16 * (usize::from(support[0] / 2) + 1) * (usize::from(support[1] / 2) + 1);
                state
                    .dense
                    .append_with(device, packed_len, reserve.taps, |dst| {
                        pack_quadrant_os4_into(data, support, dst);
                    })?
            } else {
                state.dense.append(device, data, reserve.taps)?
            };
            TableRecord {
                offset,
                support,
                oversampling,
                mueller_planes: u16::from(mueller_planes),
                dense: 1,
            }
        }
    };
    state.widest = state
        .widest
        .max(usize::from(table.support[0]) * usize::from(table.support[1]));
    if table.dense != 0 {
        state.ramp_stride = state
            .ramp_stride
            .max(usize::from(table.support[0]) + usize::from(table.support[1]));
    }
    state.tables.push(table);
    state.known.insert(id, KnownTable::new(index, &taps));
    Ok(())
}

fn flush_new_tables(
    state: &mut KernelState,
    device: &Device,
    reserve: Reserve,
    known_before: usize,
) -> Result<(), OperatorError> {
    // Commands still running read only the records before `known_before`: a
    // grown buffer is new (they keep the old one), and the current one gains
    // records only after them.
    let bytes = state.tables.len() * size_of::<TableRecord>();
    let from = if state.table_buffer.bytes < bytes {
        state.table_buffer = device.buffer(bytes.max(reserve.tables))?;
        0
    } else {
        known_before
    };
    let len = state.tables.len();
    let new_records = &state.tables[from..];
    state.table_buffer.slice_mut::<TableRecord>(len)[from..].copy_from_slice(new_records);
    Ok(())
}

const _: fn() = || {
    fn assert_sync<T: Send + Sync + 'static>() {}
    assert_sync::<DeviceKernels>();
};

#[cfg(test)]
mod tests {
    use super::*;

    fn eval_quadrant_os4(
        packed: &[Complex32],
        support: [u16; 2],
        ox: u16,
        oy: u16,
        ix: u16,
        iy: u16,
    ) -> Complex32 {
        let hx = i32::from(support[0] / 2);
        let hy = i32::from(support[1] / 2);
        let px = (i32::from(ix) - hx) * 4 + (i32::from(ox) - 2);
        let py = (i32::from(iy) - hy) * 4 + (i32::from(oy) - 2);
        let ax = px.unsigned_abs() as usize;
        let ay = py.unsigned_abs() as usize;
        let qx_len = (hx + 1) as usize;
        let qstride = qx_len * (hy + 1) as usize;
        let qp = (ay & 3) * 4 + (ax & 3);
        packed[qp * qstride + (ay >> 2) * qx_len + (ax >> 2)]
    }

    fn build_even_os4_dense(hx: u16, hy: u16) -> Vec<Complex32> {
        let sx = usize::from(2 * hx + 1);
        let sy = usize::from(2 * hy + 1);
        let mut data = Vec::with_capacity(25 * sx * sy);
        for oy in 0..5usize {
            let off_y = oy as isize - 2;
            for ox in 0..5usize {
                let off_x = ox as isize - 2;
                for iy in 0..sy {
                    let py = (iy as isize - hy as isize) * 4 + off_y;
                    let ay = py.unsigned_abs();
                    for ix in 0..sx {
                        let px = (ix as isize - hx as isize) * 4 + off_x;
                        let ax = px.unsigned_abs();
                        // Distinct non-symmetric Q(ax, ay) (note ax != ay yields distinct values,
                        // confirming zero ox<->oy transpose in the quarter-plane layout).
                        let re = (ax as f32) * 1.125 - (ay as f32) * 0.375 + 0.0625;
                        let im = -(ax as f32) * 0.25 + (ay as f32) * 1.5 - 0.125;
                        data.push(Complex32::new(re, im));
                    }
                }
            }
        }
        data
    }

    #[test]
    fn pack_quadrant_os4_is_bit_exact_across_all_offsets_and_supports() {
        for [hx, hy] in [
            [0u16, 0],
            [1, 1],
            [4, 4],
            [7, 3],
            [3, 9],
            [15, 15],
            [87, 87],
        ] {
            let support = [2 * hx + 1, 2 * hy + 1];
            let sx = usize::from(support[0]);
            let sy = usize::from(support[1]);
            let dense = build_even_os4_dense(hx, hy);
            let packed_len = 16 * (usize::from(hx) + 1) * (usize::from(hy) + 1);
            let mut packed = vec![Complex32::new(99.0, -99.0); packed_len];
            pack_quadrant_os4_into(&dense, support, &mut packed);

            for oy in 0..5u16 {
                for ox in 0..5u16 {
                    let tile_base = (usize::from(oy) * 5 + usize::from(ox)) * sy * sx;
                    for iy in 0..support[1] {
                        for ix in 0..support[0] {
                            let want = dense[tile_base + usize::from(iy) * sx + usize::from(ix)];
                            let got = eval_quadrant_os4(&packed, support, ox, oy, ix, iy);
                            assert_eq!(
                                (got.re.to_bits(), got.im.to_bits()),
                                (want.re.to_bits(), want.im.to_bits()),
                                "mismatch for support={support:?} ox={ox} oy={oy} ix={ix} iy={iy}: \
                                 got={got:?} want={want:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}
