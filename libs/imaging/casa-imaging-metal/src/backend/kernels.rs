// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared device-side convolution kernel tables and arenas
//! ([`DeviceKernels`]), reused across every gridding owner and predictor
//! serving one kernel set in a pass (#794).

use std::ops::Range;
use std::sync::{Arc, RwLock, RwLockReadGuard};

use casa_imaging_operator::{
    CellHold, ConvolutionFunctionSet, Mode, OperatorError, SampleBlock, TapLayout, TapUse,
};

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
        let needed = (self.used + values.len()) * size_of::<T>();
        if self.buffer.bytes < needed {
            let mut grown = device.buffer(needed.max(2 * self.buffer.bytes).max(reserve))?;
            grown
                .slice_mut::<T>(self.used)
                .copy_from_slice(self.buffer.slice::<T>(self.used));
            self.buffer = grown;
        }
        let offset = self.used;
        self.buffer.slice_mut::<T>(self.used + values.len())[offset..].copy_from_slice(values);
        self.used += values.len();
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
        let footprint = kernels.tap_footprint();
        let reserve = Reserve {
            taps: usize::try_from(footprint.tap_bytes).expect("a kernel set's taps fit usize"),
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
            for usage in targets.uses() {
                let id = cf.tap_id(key, usage);
                if state.known.contains_key(&id) {
                    continue;
                }
                let mut hold = CellHold::new();
                upload_cell(&mut state, device, reserve, cf, key, usage, &mut hold)?;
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
                upload_cell(&mut state, device, reserve, cf, key, usage, &mut hold)?;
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
                upload_cell(&mut state, device, reserve, cf, key, usage, &mut hold)?;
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

fn upload_cell(
    state: &mut KernelState,
    device: &Device,
    reserve: Reserve,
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
        } => TableRecord {
            offset: state.rows.append(device, rows, reserve.taps)?,
            support: [support, support],
            oversampling,
            mueller_planes: 1,
            dense: 0,
        },
        TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } => {
            if let Some(sym8) = try_pack_sym8_dense(data, support, oversampling, mueller_planes) {
                TableRecord {
                    offset: state.dense.append(device, &sym8, reserve.taps)?,
                    support,
                    oversampling,
                    mueller_planes: 1,
                    dense: 2,
                }
            } else {
                TableRecord {
                    offset: state.dense.append(device, data, reserve.taps)?,
                    support,
                    oversampling,
                    mueller_planes: u16::from(mueller_planes),
                    dense: 1,
                }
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

/// Losslessly fold a square, single-Mueller, even-oversampled dense kernel
/// (`support >= 45`) into its `(half + 1)(half + 2) / 2` canonical 8-fold
/// symmetric tiles (`TableRecord::dense == 2`) when every entry matches bitwise.
fn try_pack_sym8_dense(
    data: &[num_complex::Complex32],
    support: [u16; 2],
    oversampling: u16,
    mueller_planes: u8,
) -> Option<Vec<num_complex::Complex32>> {
    let sx = usize::from(support[0]);
    if mueller_planes != 1
        || support[0] != support[1]
        || sx < 45
        || oversampling < 2
        || !oversampling.is_multiple_of(2)
    {
        return None;
    }
    let os = usize::from(oversampling);
    let half = os / 2;
    let fine_rows = os + 1;
    let tile_elems = sx * sx;
    if data.len() != fine_rows * fine_rows * tile_elems {
        return None;
    }
    for oy in 0..fine_rows {
        for ox in 0..fine_rows {
            let src_tile = (oy * fine_rows + ox) * tile_elems;
            let (mut mx, mut my, flip_x, flip_y) = if ox > half {
                (os - ox, oy, true, false)
            } else {
                (ox, oy, false, false)
            };
            let flip_y = if my > half {
                my = os - my;
                true
            } else {
                flip_y
            };
            let swap = mx > my;
            if swap {
                std::mem::swap(&mut mx, &mut my);
            }
            if mx == ox && my == oy && !flip_x && !flip_y && !swap {
                continue;
            }
            let ref_tile = (my * fine_rows + mx) * tile_elems;
            for iy in 0..sx {
                let ry0 = if flip_y { sx - 1 - iy } else { iy };
                for ix in 0..sx {
                    let rx0 = if flip_x { sx - 1 - ix } else { ix };
                    let (rx, ry) = if swap { (ry0, rx0) } else { (rx0, ry0) };
                    let a = data[src_tile + iy * sx + ix];
                    let b = data[ref_tile + ry * sx + rx];
                    if a.re.to_bits() != b.re.to_bits() || a.im.to_bits() != b.im.to_bits() {
                        return None;
                    }
                }
            }
        }
    }
    let sym_tiles = (half + 1) * (half + 2) / 2;
    let mut out = Vec::with_capacity(sym_tiles * tile_elems);
    for my in 0..=half {
        for mx in 0..=my {
            let src = (my * fine_rows + mx) * tile_elems;
            out.extend_from_slice(&data[src..src + tile_elems]);
        }
    }
    Some(out)
}

const _: fn() = || {
    fn assert_sync<T: Send + Sync + 'static>() {}
    assert_sync::<DeviceKernels>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use num_complex::Complex32;

    #[test]
    fn sym8_packs_square_symmetric_dense_kernel_losslessly_and_rejects_asymmetric() {
        let sx = 45_usize;
        let os = 4_usize;
        let half = os / 2;
        let fine_rows = os + 1;
        let tile = sx * sx;
        let mut data = vec![Complex32::default(); fine_rows * fine_rows * tile];
        for oy in 0..fine_rows {
            let off_y = oy as i64 - half as i64;
            for ox in 0..fine_rows {
                let off_x = ox as i64 - half as i64;
                for iy in 0..sx {
                    let y = ((iy as i64 - (sx / 2) as i64) * os as i64 + off_y).unsigned_abs();
                    for ix in 0..sx {
                        let x = ((ix as i64 - (sx / 2) as i64) * os as i64 + off_x).unsigned_abs();
                        let a = x.min(y) as f32;
                        let b = x.max(y) as f32;
                        data[(oy * fine_rows + ox) * tile + iy * sx + ix] =
                            Complex32::new(a * 0.01 + b * 0.001, a * 0.002 - b * 0.0005);
                    }
                }
            }
        }
        let packed = try_pack_sym8_dense(&data, [sx as u16, sx as u16], os as u16, 1)
            .expect("exact 8-fold symmetric kernel packs");
        assert_eq!(packed.len(), ((half + 1) * (half + 2) / 2) * tile);
        for oy in 0..fine_rows {
            for ox in 0..fine_rows {
                for iy in 0..sx {
                    for ix in 0..sx {
                        let (mut mx, mut my, mut rx, mut ry) = (ox, oy, ix, iy);
                        if mx > half {
                            mx = os - mx;
                            rx = sx - 1 - rx;
                        }
                        if my > half {
                            my = os - my;
                            ry = sx - 1 - ry;
                        }
                        if mx > my {
                            std::mem::swap(&mut mx, &mut my);
                            std::mem::swap(&mut rx, &mut ry);
                        }
                        let st = my * (my + 1) / 2 + mx;
                        let got = packed[st * tile + ry * sx + rx];
                        let want = data[(oy * fine_rows + ox) * tile + iy * sx + ix];
                        assert_eq!(got.re.to_bits(), want.re.to_bits());
                        assert_eq!(got.im.to_bits(), want.im.to_bits());
                    }
                }
            }
        }
        data[7] += Complex32::new(1.0e-3, 0.0);
        assert!(try_pack_sym8_dense(&data, [sx as u16, sx as u16], os as u16, 1).is_none());
    }
}
