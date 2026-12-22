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
    /// True only when the underlying set is the canonical CASA `Spheroidal` CF.
    is_canonical_spheroidal: bool,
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
                is_canonical_spheroidal,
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
        } => TableRecord {
            offset: state.dense.append(device, data, reserve.taps)?,
            support,
            oversampling,
            mueller_planes: u16::from(mueller_planes),
            dense: 1,
        },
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
