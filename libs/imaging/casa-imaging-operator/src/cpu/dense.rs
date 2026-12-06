// SPDX-License-Identifier: LGPL-3.0-or-later
//! Dense tap loops (`TapLayout::Dense`): cached pointing-ramp setup, fixed-width
//! small-support paths (`S ∈ {7, 9, 11, 13, 15}`), single-segment (`S <= 32`)
//! and multi-segment loops, and fused two-term MT-MFS spread and gather.

use num_complex::{Complex, Complex32, Complex64};

use crate::accumulator::GridScalar;
use crate::convolution::TapLayout;
use crate::geometry::CellLocation;

/// Taps per row segment, over which the ramp's x factors are tabulated.
pub(super) const RAMP_SEGMENT: usize = 32;

const UNIT_FACTORS: [Complex64; RAMP_SEGMENT] = [Complex64::new(1.0, 0.0); RAMP_SEGMENT];

/// One sample's dense taps and the block cells they cover.
pub(super) struct DenseBlock<'t> {
    /// Cells per block row.
    pub(super) nx: usize,
    /// Block-local `[x0, y0]` of the first tap.
    pub(super) origin: [usize; 2],
    /// Taps per axis `[sx, sy]`.
    pub(super) support: [usize; 2],
    /// The `sy × sx` taps at the sample's fine offset.
    pub(super) taps: &'t [Complex32],
    /// Whether the taps are conjugated.
    pub(super) conjugate: bool,
}

/// Grid element scalar supporting zero-copy inspection as a slice of
/// [`Complex64`] cells for SIMD dense tap kernels (`#798`).
pub(super) trait DenseGridScalar: GridScalar {
    fn as_f64_slice(slice: &[Complex<Self>]) -> Option<&[Complex64]>;
    fn as_f64_slice_mut(slice: &mut [Complex<Self>]) -> Option<&mut [Complex64]>;
}

impl DenseGridScalar for f64 {
    #[inline(always)]
    fn as_f64_slice(slice: &[Complex<Self>]) -> Option<&[Complex64]> {
        Some(slice)
    }

    #[inline(always)]
    fn as_f64_slice_mut(slice: &mut [Complex<Self>]) -> Option<&mut [Complex64]> {
        Some(slice)
    }
}

impl DenseGridScalar for f32 {
    #[inline(always)]
    fn as_f64_slice(_slice: &[Complex<Self>]) -> Option<&[Complex64]> {
        None
    }

    #[inline(always)]
    fn as_f64_slice_mut(_slice: &mut [Complex<Self>]) -> Option<&mut [Complex64]> {
        None
    }
}

/// Heap bytes allocated lazily per backend when a ramped dense kernel runs.
pub(super) const RAMP_CACHE_BYTES: u64 = std::mem::size_of::<RampCacheInner>() as u64;

/// Cached pointing-ramp step phasors and x-factor tables for a gradient `[gx, gy]`.
#[derive(Clone, Copy, Debug)]
pub(super) struct RampCacheInner {
    key: Option<[u32; 2]>,
    step: [Complex64; 2],
    segment: Option<Complex64>,
    filled: usize,
    next_power: Complex64,
    factors: [Complex64; RAMP_SEGMENT],
    conj_factors: [Complex64; RAMP_SEGMENT],
}

impl Default for RampCacheInner {
    fn default() -> Self {
        Self {
            key: None,
            step: [Complex64::new(1.0, 0.0); 2],
            segment: None,
            filled: 1,
            next_power: Complex64::new(1.0, 0.0),
            factors: UNIT_FACTORS,
            conj_factors: UNIT_FACTORS,
        }
    }
}

/// Reusable scratch for [`PreparedRamp`] across samples and Taylor terms.
///
/// Allocated lazily on the first non-zero dense pointing gradient so unramped
/// and separable passes retain zero heap bytes and keep [`super::CpuBackend`]
/// compact.
#[derive(Debug, Default)]
pub(super) struct RampCache(Option<Box<RampCacheInner>>);

/// Per-sample ramp parameters referencing [`RampCache`]'s tabulated x factors.
#[derive(Clone, Copy)]
pub(super) struct PreparedRamp<'a> {
    pub(super) row_start: Complex64,
    pub(super) step_y: Complex64,
    pub(super) segment: Complex64,
    pub(super) factors: &'a [Complex64; RAMP_SEGMENT],
    pub(super) conj_factors: &'a [Complex64; RAMP_SEGMENT],
}

impl PreparedRamp<'static> {
    pub(super) const NONE: Self = Self {
        row_start: Complex64::new(1.0, 0.0),
        step_y: Complex64::new(1.0, 0.0),
        segment: Complex64::new(1.0, 0.0),
        factors: &UNIT_FACTORS,
        conj_factors: &UNIT_FACTORS,
    };
}

impl RampCache {
    /// Prepare the ramp of `gradient` at `location` for `taps`, reusing cached
    /// step phasors and x-factor tables whenever `gradient` matches.
    pub(super) fn prepare(
        &mut self,
        gradient: [f32; 2],
        location: CellLocation,
        taps: &TapLayout<'_>,
        origin_shift: u8,
    ) -> Option<PreparedRamp<'_>> {
        self.prepare_with_sign(gradient, location, taps, origin_shift, false)
    }

    /// Prepare a conjugate-reflected ramp across `(nx / 2, ny / 2)` for
    /// mirrored `(sx - 1 - ix, sy - 1 - iy)` taps by negating `fine_fraction`.
    pub(super) fn prepare_reflected(
        &mut self,
        gradient: [f32; 2],
        location: CellLocation,
        taps: &TapLayout<'_>,
        origin_shift: u8,
    ) -> Option<PreparedRamp<'_>> {
        self.prepare_with_sign(gradient, location, taps, origin_shift, true)
    }

    fn prepare_with_sign(
        &mut self,
        gradient: [f32; 2],
        location: CellLocation,
        taps: &TapLayout<'_>,
        origin_shift: u8,
        reflected: bool,
    ) -> Option<PreparedRamp<'_>> {
        if gradient == [0.0, 0.0] {
            return None;
        }
        let TapLayout::Dense {
            support,
            oversampling,
            ..
        } = *taps
        else {
            return None;
        };
        let inner = self.0.get_or_insert_with(Default::default);
        let [gx, gy] = gradient.map(f64::from);
        let key = [gradient[0].to_bits(), gradient[1].to_bits()];
        if inner.key != Some(key) {
            inner.step = [
                Complex64::from_polar(1.0, gx),
                Complex64::from_polar(1.0, gy),
            ];
            inner.segment = None;
            inner.filled = 1;
            inner.next_power = inner.step[0];
            inner.key = Some(key);
        }
        let [sx, sy] = support.map(usize::from);
        let need = sx.min(RAMP_SEGMENT).next_power_of_two().min(RAMP_SEGMENT);
        while inner.filled < need {
            let more = inner.filled;
            for j in 0..more {
                let factor = inner.factors[j] * inner.next_power;
                inner.factors[inner.filled + j] = factor;
                inner.conj_factors[inner.filled + j] = factor.conj();
            }
            inner.filled += more;
            inner.next_power *= inner.next_power;
        }
        let segment = if sx > RAMP_SEGMENT {
            *inner
                .segment
                .get_or_insert_with(|| Complex64::from_polar(1.0, gx * RAMP_SEGMENT as f64))
        } else {
            Complex64::new(1.0, 0.0)
        };
        let fraction = fine_fraction(location, oversampling, origin_shift);
        let (fx, fy) = if reflected {
            (-fraction[0], -fraction[1])
        } else {
            (fraction[0], fraction[1])
        };
        let kx = fx - (sx / 2) as f64;
        let ky = fy - (sy / 2) as f64;
        Some(PreparedRamp {
            row_start: Complex64::from_polar(1.0, kx * gx + ky * gy),
            step_y: inner.step[1],
            segment,
            factors: &inner.factors,
            conj_factors: &inner.conj_factors,
        })
    }
}

/// The `sy × sx` tile of one Mueller plane at the sample's fine offset.
pub(super) fn dense_tile(
    data: &[Complex32],
    support: [u16; 2],
    oversampling: u16,
    mueller_planes: u8,
    location: CellLocation,
    mueller: u8,
) -> &[Complex32] {
    let taps = usize::from(support[0]) * usize::from(support[1]);
    let offset = dense_tile_index(oversampling, mueller_planes, location, mueller);
    &data[offset * taps..][..taps]
}

/// The index of the tile of Mueller plane `mueller` at the sample's fine
/// offset among a dense cell's tiles, and of its sum among the cell's norms.
pub(super) fn dense_tile_index(
    oversampling: u16,
    mueller_planes: u8,
    location: CellLocation,
    mueller: u8,
) -> usize {
    debug_assert!(mueller < mueller_planes, "Mueller plane outside the cell");
    let rows = CellLocation::fine_rows(oversampling);
    (usize::from(location.oy) * rows + usize::from(location.ox)) * usize::from(mueller_planes)
        + usize::from(mueller)
}

/// The ramp's fine fraction `(off − ceil(s/2) − origin_shift)/s` per axis.
pub(super) fn fine_fraction(
    location: CellLocation,
    oversampling: u16,
    origin_shift: u8,
) -> [f64; 2] {
    let half = f64::from(CellLocation::fine_centre(oversampling));
    let fraction = |offset: u16| {
        (f64::from(offset) - half - f64::from(origin_shift)) / f64::from(oversampling)
    };
    [fraction(location.ox), fraction(location.oy)]
}

/// A dense tap as stored, conjugated when `conjugate`, in `f64`.
#[inline(always)]
pub(super) fn oriented(tap: Complex32, conjugate: bool) -> Complex64 {
    let tap = Complex64::new(f64::from(tap.re), f64::from(tap.im));
    if conjugate { tap.conj() } else { tap }
}

#[inline(always)]
pub(super) fn oriented_const<const CONJ: bool>(tap: Complex32) -> Complex64 {
    let tap = Complex64::new(f64::from(tap.re), f64::from(tap.im));
    if CONJ { tap.conj() } else { tap }
}

/// `conj(oriented_const::<CONJ>(tap))`: conjugates when `!CONJ`.
#[inline(always)]
pub(super) fn oriented_conj_const<const CONJ: bool>(tap: Complex32) -> Complex64 {
    let tap = Complex64::new(f64::from(tap.re), f64::from(tap.im));
    if CONJ { tap } else { tap.conj() }
}

#[inline(always)]
pub(super) fn spread_dense<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
) {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            spread_dense_mode::<T, true, false, COMPENSATED>(grid, correction, block, ramp, value);
        }
        (Some(ramp), true) => {
            spread_dense_mode::<T, true, true, COMPENSATED>(grid, correction, block, ramp, value);
        }
        (None, false) => spread_dense_mode::<T, false, false, COMPENSATED>(
            grid,
            correction,
            block,
            PreparedRamp::NONE,
            value,
        ),
        (None, true) => spread_dense_mode::<T, false, true, COMPENSATED>(
            grid,
            correction,
            block,
            PreparedRamp::NONE,
            value,
        ),
    }
}

#[cfg(test)]
pub(super) fn spread_dense_scalar<T: GridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
) {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            spread_dense_scalar_mode::<T, true, false, COMPENSATED>(
                grid, correction, block, ramp, value,
            );
        }
        (Some(ramp), true) => {
            spread_dense_scalar_mode::<T, true, true, COMPENSATED>(
                grid, correction, block, ramp, value,
            );
        }
        (None, false) => spread_dense_scalar_mode::<T, false, false, COMPENSATED>(
            grid,
            correction,
            block,
            PreparedRamp::NONE,
            value,
        ),
        (None, true) => spread_dense_scalar_mode::<T, false, true, COMPENSATED>(
            grid,
            correction,
            block,
            PreparedRamp::NONE,
            value,
        ),
    }
}

#[inline(always)]
fn spread_dense_mode<
    T: DenseGridScalar,
    const RAMPED: bool,
    const CONJ: bool,
    const COMPENSATED: bool,
>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex<T>,
) {
    if !COMPENSATED
        && let Some(grid_f64) = T::as_f64_slice_mut(grid)
        && super::simd::try_spread_f64::<RAMPED, CONJ>(
            grid_f64,
            block,
            ramp,
            Complex64::new(value.re.into_f64(), value.im.into_f64()),
        )
    {
        return;
    }
    spread_dense_scalar_mode::<T, RAMPED, CONJ, COMPENSATED>(grid, correction, block, ramp, value);
}

#[inline(always)]
fn spread_dense_scalar_mode<
    T: GridScalar,
    const RAMPED: bool,
    const CONJ: bool,
    const COMPENSATED: bool,
>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex<T>,
) {
    match block.support[0] {
        7 => spread_dense_fixed::<T, 7, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
        9 => spread_dense_fixed::<T, 9, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
        11 => spread_dense_fixed::<T, 11, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
        13 => spread_dense_fixed::<T, 13, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
        15 => spread_dense_fixed::<T, 15, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
        sx if sx <= RAMP_SEGMENT => {
            spread_dense_single_segment::<T, RAMPED, CONJ, COMPENSATED>(
                grid, correction, block, ramp, value,
            );
        }
        _ => spread_dense_multi_segment::<T, RAMPED, CONJ, COMPENSATED>(
            grid, correction, block, ramp, value,
        ),
    }
}

fn spread_dense_fixed<
    T: GridScalar,
    const S: usize,
    const RAMPED: bool,
    const CONJ: bool,
    const COMPENSATED: bool,
>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex<T>,
) {
    let ([x0, y0], [_, sy]) = (block.origin, block.support);
    let factors: &[Complex64; S] = (&ramp.factors[..S])
        .try_into()
        .expect("factor segment covers S");
    let wide = Complex64::new(value.re.into_f64(), value.im.into_f64());
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row: &mut [Complex<T>; S] = (&mut grid[base..base + S])
            .try_into()
            .expect("row has S cells");
        let taps: &[Complex32; S] = (&block.taps[iy * S..iy * S + S])
            .try_into()
            .expect("taps has S entries");
        if !RAMPED {
            for ix in 0..S {
                let tap = oriented_const::<CONJ>(taps[ix]);
                crate::compensation::add::<T, COMPENSATED>(
                    &mut row[ix],
                    correction,
                    base + ix,
                    value * Complex::new(T::from_f64(tap.re), T::from_f64(tap.im)),
                );
            }
            continue;
        }
        let start = wide * row_phasor;
        for ix in 0..S {
            let added = start * (oriented_const::<CONJ>(taps[ix]) * factors[ix]);
            crate::compensation::add::<T, COMPENSATED>(
                &mut row[ix],
                correction,
                base + ix,
                Complex::new(T::from_f64(added.re), T::from_f64(added.im)),
            );
        }
        row_phasor *= ramp.step_y;
    }
}

fn spread_dense_single_segment<
    T: GridScalar,
    const RAMPED: bool,
    const CONJ: bool,
    const COMPENSATED: bool,
>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex<T>,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let wide = Complex64::new(value.re.into_f64(), value.im.into_f64());
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &mut grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for (ix, (cell, tap)) in row.iter_mut().zip(taps).enumerate() {
                let tap = oriented_const::<CONJ>(*tap);
                crate::compensation::add::<T, COMPENSATED>(
                    cell,
                    correction,
                    base + ix,
                    value * Complex::new(T::from_f64(tap.re), T::from_f64(tap.im)),
                );
            }
            continue;
        }
        let start = wide * row_phasor;
        for (ix, ((cell, tap), factor)) in row
            .iter_mut()
            .zip(taps)
            .zip(&ramp.factors[..sx])
            .enumerate()
        {
            let added = start * (oriented_const::<CONJ>(*tap) * *factor);
            crate::compensation::add::<T, COMPENSATED>(
                cell,
                correction,
                base + ix,
                Complex::new(T::from_f64(added.re), T::from_f64(added.im)),
            );
        }
        row_phasor *= ramp.step_y;
    }
}

fn spread_dense_multi_segment<
    T: GridScalar,
    const RAMPED: bool,
    const CONJ: bool,
    const COMPENSATED: bool,
>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex<T>,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let wide = Complex64::new(value.re.into_f64(), value.im.into_f64());
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &mut grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for (ix, (cell, tap)) in row.iter_mut().zip(taps).enumerate() {
                let tap = oriented_const::<CONJ>(*tap);
                crate::compensation::add::<T, COMPENSATED>(
                    cell,
                    correction,
                    base + ix,
                    value * Complex::new(T::from_f64(tap.re), T::from_f64(tap.im)),
                );
            }
            continue;
        }
        let mut start = wide * row_phasor;
        for (segment, (cells, taps)) in row
            .chunks_mut(RAMP_SEGMENT)
            .zip(taps.chunks(RAMP_SEGMENT))
            .enumerate()
        {
            for (ix, ((cell, tap), factor)) in cells
                .iter_mut()
                .zip(taps)
                .zip(ramp.factors.iter())
                .enumerate()
            {
                let added = start * (oriented_const::<CONJ>(*tap) * *factor);
                crate::compensation::add::<T, COMPENSATED>(
                    cell,
                    correction,
                    base + segment * RAMP_SEGMENT + ix,
                    Complex::new(T::from_f64(added.re), T::from_f64(added.im)),
                );
            }
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

/// Spread two Taylor-term planes `(grid0, grid1)` in one pass over the dense
/// taps when compensation is disabled (`GridPrecision::F64`).
#[inline(always)]
pub(super) fn spread_dense_pair<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scale1: f64,
) {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            spread_dense_pair_mode::<T, true, false>(grid0, grid1, block, ramp, value0, scale1);
        }
        (Some(ramp), true) => {
            spread_dense_pair_mode::<T, true, true>(grid0, grid1, block, ramp, value0, scale1);
        }
        (None, false) => spread_dense_pair_mode::<T, false, false>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            value0,
            scale1,
        ),
        (None, true) => spread_dense_pair_mode::<T, false, true>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            value0,
            scale1,
        ),
    }
}

#[cfg(test)]
pub(super) fn spread_dense_pair_scalar<T: GridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scale1: f64,
) {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            spread_dense_pair_scalar_mode::<T, true, false>(
                grid0, grid1, block, ramp, value0, scale1,
            );
        }
        (Some(ramp), true) => {
            spread_dense_pair_scalar_mode::<T, true, true>(
                grid0, grid1, block, ramp, value0, scale1,
            );
        }
        (None, false) => spread_dense_pair_scalar_mode::<T, false, false>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            value0,
            scale1,
        ),
        (None, true) => spread_dense_pair_scalar_mode::<T, false, true>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            value0,
            scale1,
        ),
    }
}

#[inline(always)]
fn spread_dense_pair_mode<T: DenseGridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    if let (Some(g0), Some(g1)) = (T::as_f64_slice_mut(grid0), T::as_f64_slice_mut(grid1))
        && super::simd::try_spread_pair_f64::<RAMPED, CONJ>(g0, g1, block, ramp, value0, scale1)
    {
        return;
    }
    spread_dense_pair_scalar_mode::<T, RAMPED, CONJ>(grid0, grid1, block, ramp, value0, scale1);
}

#[inline(always)]
fn spread_dense_pair_scalar_mode<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    match block.support[0] {
        7 => {
            spread_dense_pair_fixed::<T, 7, RAMPED, CONJ>(grid0, grid1, block, ramp, value0, scale1)
        }
        9 => {
            spread_dense_pair_fixed::<T, 9, RAMPED, CONJ>(grid0, grid1, block, ramp, value0, scale1)
        }
        11 => spread_dense_pair_fixed::<T, 11, RAMPED, CONJ>(
            grid0, grid1, block, ramp, value0, scale1,
        ),
        13 => spread_dense_pair_fixed::<T, 13, RAMPED, CONJ>(
            grid0, grid1, block, ramp, value0, scale1,
        ),
        15 => spread_dense_pair_fixed::<T, 15, RAMPED, CONJ>(
            grid0, grid1, block, ramp, value0, scale1,
        ),
        sx if sx <= RAMP_SEGMENT => {
            spread_dense_pair_single_segment::<T, RAMPED, CONJ>(
                grid0, grid1, block, ramp, value0, scale1,
            );
        }
        _ => spread_dense_pair_multi_segment::<T, RAMPED, CONJ>(
            grid0, grid1, block, ramp, value0, scale1,
        ),
    }
}

fn spread_dense_pair_fixed<T: GridScalar, const S: usize, const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    let ([x0, y0], [_, sy]) = (block.origin, block.support);
    let factors: &[Complex64; S] = (&ramp.factors[..S])
        .try_into()
        .expect("factor segment covers S");
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0: &mut [Complex<T>; S] = (&mut grid0[base..base + S])
            .try_into()
            .expect("row0 has S cells");
        let row1: &mut [Complex<T>; S] = (&mut grid1[base..base + S])
            .try_into()
            .expect("row1 has S cells");
        let taps: &[Complex32; S] = (&block.taps[iy * S..iy * S + S])
            .try_into()
            .expect("taps has S entries");
        let start = if RAMPED { value0 * row_phasor } else { value0 };
        for ix in 0..S {
            let weight = if RAMPED {
                oriented_const::<CONJ>(taps[ix]) * factors[ix]
            } else {
                oriented_const::<CONJ>(taps[ix])
            };
            let added0 = start * weight;
            let added1 = added0 * scale1;
            row0[ix] = row0[ix] + Complex::new(T::from_f64(added0.re), T::from_f64(added0.im));
            row1[ix] = row1[ix] + Complex::new(T::from_f64(added1.re), T::from_f64(added1.im));
        }
        if RAMPED {
            row_phasor *= ramp.step_y;
        }
    }
}

fn spread_dense_pair_single_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &mut grid0[base..base + sx];
        let row1 = &mut grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let start = if RAMPED { value0 * row_phasor } else { value0 };
        for ((cell0, cell1), (tap, factor)) in row0
            .iter_mut()
            .zip(row1.iter_mut())
            .zip(taps.iter().zip(&ramp.factors[..sx]))
        {
            let weight = if RAMPED {
                oriented_const::<CONJ>(*tap) * *factor
            } else {
                oriented_const::<CONJ>(*tap)
            };
            let added0 = start * weight;
            let added1 = added0 * scale1;
            *cell0 = *cell0 + Complex::new(T::from_f64(added0.re), T::from_f64(added0.im));
            *cell1 = *cell1 + Complex::new(T::from_f64(added1.re), T::from_f64(added1.im));
        }
        if RAMPED {
            row_phasor *= ramp.step_y;
        }
    }
}

fn spread_dense_pair_multi_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &mut grid0[base..base + sx];
        let row1 = &mut grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for ((cell0, cell1), tap) in row0.iter_mut().zip(row1.iter_mut()).zip(taps) {
                let added0 = value0 * oriented_const::<CONJ>(*tap);
                let added1 = added0 * scale1;
                *cell0 = *cell0 + Complex::new(T::from_f64(added0.re), T::from_f64(added0.im));
                *cell1 = *cell1 + Complex::new(T::from_f64(added1.re), T::from_f64(added1.im));
            }
            continue;
        }
        let mut start = value0 * row_phasor;
        for ((cells0, cells1), taps) in row0
            .chunks_mut(RAMP_SEGMENT)
            .zip(row1.chunks_mut(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            for ((cell0, cell1), (tap, factor)) in cells0
                .iter_mut()
                .zip(cells1.iter_mut())
                .zip(taps.iter().zip(ramp.factors.iter()))
            {
                let added0 = start * (oriented_const::<CONJ>(*tap) * *factor);
                let added1 = added0 * scale1;
                *cell0 = *cell0 + Complex::new(T::from_f64(added0.re), T::from_f64(added0.im));
                *cell1 = *cell1 + Complex::new(T::from_f64(added1.re), T::from_f64(added1.im));
            }
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

#[inline(always)]
pub(super) fn gather_dense<T: DenseGridScalar>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
) -> Complex64 {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => gather_dense_mode::<T, true, false>(grid, block, ramp),
        (Some(ramp), true) => gather_dense_mode::<T, true, true>(grid, block, ramp),
        (None, false) => gather_dense_mode::<T, false, false>(grid, block, PreparedRamp::NONE),
        (None, true) => gather_dense_mode::<T, false, true>(grid, block, PreparedRamp::NONE),
    }
}

#[cfg(test)]
pub(super) fn gather_dense_scalar<T: GridScalar>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
) -> Complex64 {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => gather_dense_scalar_mode::<T, true, false>(grid, block, ramp),
        (Some(ramp), true) => gather_dense_scalar_mode::<T, true, true>(grid, block, ramp),
        (None, false) => {
            gather_dense_scalar_mode::<T, false, false>(grid, block, PreparedRamp::NONE)
        }
        (None, true) => gather_dense_scalar_mode::<T, false, true>(grid, block, PreparedRamp::NONE),
    }
}

#[inline(always)]
fn gather_dense_mode<T: DenseGridScalar, const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    if let Some(grid_f64) = T::as_f64_slice(grid)
        && let Some(sum) = super::simd::try_gather_f64::<RAMPED, CONJ>(grid_f64, block, ramp)
    {
        return sum;
    }
    gather_dense_scalar_mode::<T, RAMPED, CONJ>(grid, block, ramp)
}

#[inline(always)]
fn gather_dense_scalar_mode<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    match block.support[0] {
        7 => gather_dense_fixed::<T, 7, RAMPED, CONJ>(grid, block, ramp),
        9 => gather_dense_fixed::<T, 9, RAMPED, CONJ>(grid, block, ramp),
        11 => gather_dense_fixed::<T, 11, RAMPED, CONJ>(grid, block, ramp),
        13 => gather_dense_fixed::<T, 13, RAMPED, CONJ>(grid, block, ramp),
        15 => gather_dense_fixed::<T, 15, RAMPED, CONJ>(grid, block, ramp),
        sx if sx <= RAMP_SEGMENT => {
            gather_dense_single_segment::<T, RAMPED, CONJ>(grid, block, ramp)
        }
        _ => gather_dense_multi_segment::<T, RAMPED, CONJ>(grid, block, ramp),
    }
}

fn gather_dense_fixed<T: GridScalar, const S: usize, const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    let ([x0, y0], [_, sy]) = (block.origin, block.support);
    let conj_factors: &[Complex64; S] = (&ramp.conj_factors[..S])
        .try_into()
        .expect("factor segment covers S");
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row: &[Complex<T>; S] = (&grid[base..base + S]).try_into().expect("row has S cells");
        let taps: &[Complex32; S] = (&block.taps[iy * S..iy * S + S])
            .try_into()
            .expect("taps has S entries");
        if !RAMPED {
            for ix in 0..S {
                let cell = row[ix];
                sum += oriented_conj_const::<CONJ>(taps[ix])
                    * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
            }
            continue;
        }
        let mut row_sum = Complex64::default();
        for ix in 0..S {
            let cell = row[ix];
            let weight = oriented_conj_const::<CONJ>(taps[ix]) * conj_factors[ix];
            row_sum += weight * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
        }
        sum += row_conj * row_sum;
        row_conj *= step_y_conj;
    }
    sum
}

fn gather_dense_single_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for (cell, tap) in row.iter().zip(taps) {
                sum += oriented_conj_const::<CONJ>(*tap)
                    * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
            }
            continue;
        }
        let mut row_sum = Complex64::default();
        for ((cell, tap), conj_factor) in row.iter().zip(taps).zip(&ramp.conj_factors[..sx]) {
            let weight = oriented_conj_const::<CONJ>(*tap) * *conj_factor;
            row_sum += weight * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
        }
        sum += row_conj * row_sum;
        row_conj *= step_y_conj;
    }
    sum
}

fn gather_dense_multi_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    let segment_conj = ramp.segment.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for (cell, tap) in row.iter().zip(taps) {
                sum += oriented_conj_const::<CONJ>(*tap)
                    * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
            }
            continue;
        }
        let mut start_conj = row_conj;
        for (cells, taps) in row.chunks(RAMP_SEGMENT).zip(taps.chunks(RAMP_SEGMENT)) {
            let mut segment = Complex64::default();
            for ((cell, tap), conj_factor) in cells.iter().zip(taps).zip(ramp.conj_factors.iter()) {
                let weight = oriented_conj_const::<CONJ>(*tap) * *conj_factor;
                segment += weight * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
            }
            sum += start_conj * segment;
            start_conj *= segment_conj;
        }
        row_conj *= step_y_conj;
    }
    sum
}

/// Gather and combine two Taylor-term model planes `(grid0, grid1)` in a
/// single pass over the dense taps.
#[inline(always)]
pub(super) fn gather_dense_pair<T: DenseGridScalar>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    powers: [f64; 2],
) -> Complex64 {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            gather_dense_pair_mode::<T, true, false>(grid0, grid1, block, ramp, powers)
        }
        (Some(ramp), true) => {
            gather_dense_pair_mode::<T, true, true>(grid0, grid1, block, ramp, powers)
        }
        (None, false) => gather_dense_pair_mode::<T, false, false>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            powers,
        ),
        (None, true) => gather_dense_pair_mode::<T, false, true>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            powers,
        ),
    }
}

#[cfg(test)]
pub(super) fn gather_dense_pair_scalar<T: GridScalar>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    powers: [f64; 2],
) -> Complex64 {
    match (ramp, block.conjugate) {
        (Some(ramp), false) => {
            gather_dense_pair_scalar_mode::<T, true, false>(grid0, grid1, block, ramp, powers)
        }
        (Some(ramp), true) => {
            gather_dense_pair_scalar_mode::<T, true, true>(grid0, grid1, block, ramp, powers)
        }
        (None, false) => gather_dense_pair_scalar_mode::<T, false, false>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            powers,
        ),
        (None, true) => gather_dense_pair_scalar_mode::<T, false, true>(
            grid0,
            grid1,
            block,
            PreparedRamp::NONE,
            powers,
        ),
    }
}

#[inline(always)]
fn gather_dense_pair_mode<T: DenseGridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    powers: [f64; 2],
) -> Complex64 {
    if let (Some(g0), Some(g1)) = (T::as_f64_slice(grid0), T::as_f64_slice(grid1))
        && let Some(sum) =
            super::simd::try_gather_pair_f64::<RAMPED, CONJ>(g0, g1, block, ramp, powers)
    {
        return sum;
    }
    gather_dense_pair_scalar_mode::<T, RAMPED, CONJ>(grid0, grid1, block, ramp, powers)
}

#[inline(always)]
fn gather_dense_pair_scalar_mode<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    powers: [f64; 2],
) -> Complex64 {
    match block.support[0] {
        7 => gather_dense_pair_fixed::<T, 7, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
        9 => gather_dense_pair_fixed::<T, 9, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
        11 => gather_dense_pair_fixed::<T, 11, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
        13 => gather_dense_pair_fixed::<T, 13, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
        15 => gather_dense_pair_fixed::<T, 15, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
        sx if sx <= RAMP_SEGMENT => {
            gather_dense_pair_single_segment::<T, RAMPED, CONJ>(grid0, grid1, block, ramp, powers)
        }
        _ => gather_dense_pair_multi_segment::<T, RAMPED, CONJ>(grid0, grid1, block, ramp, powers),
    }
}

fn gather_dense_pair_fixed<T: GridScalar, const S: usize, const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let ([x0, y0], [_, sy]) = (block.origin, block.support);
    let conj_factors: &[Complex64; S] = (&ramp.conj_factors[..S])
        .try_into()
        .expect("factor segment covers S");
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0: &[Complex<T>; S] = (&grid0[base..base + S])
            .try_into()
            .expect("row0 has S cells");
        let row1: &[Complex<T>; S] = (&grid1[base..base + S])
            .try_into()
            .expect("row1 has S cells");
        let taps: &[Complex32; S] = (&block.taps[iy * S..iy * S + S])
            .try_into()
            .expect("taps has S entries");
        if !RAMPED {
            for ix in 0..S {
                let (c0, c1) = (row0[ix], row1[ix]);
                let cell = Complex64::new(
                    c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                    c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
                );
                sum += oriented_conj_const::<CONJ>(taps[ix]) * cell;
            }
            continue;
        }
        let mut row_sum = Complex64::default();
        for ix in 0..S {
            let (c0, c1) = (row0[ix], row1[ix]);
            let cell = Complex64::new(
                c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
            );
            let weight = oriented_conj_const::<CONJ>(taps[ix]) * conj_factors[ix];
            row_sum += weight * cell;
        }
        sum += row_conj * row_sum;
        row_conj *= step_y_conj;
    }
    sum
}

fn gather_dense_pair_single_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &grid0[base..base + sx];
        let row1 = &grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for ((c0, c1), tap) in row0.iter().zip(row1.iter()).zip(taps) {
                let cell = Complex64::new(
                    c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                    c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
                );
                sum += oriented_conj_const::<CONJ>(*tap) * cell;
            }
            continue;
        }
        let mut row_sum = Complex64::default();
        for ((c0, c1), (tap, conj_factor)) in row0
            .iter()
            .zip(row1.iter())
            .zip(taps.iter().zip(&ramp.conj_factors[..sx]))
        {
            let cell = Complex64::new(
                c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
            );
            let weight = oriented_conj_const::<CONJ>(*tap) * *conj_factor;
            row_sum += weight * cell;
        }
        sum += row_conj * row_sum;
        row_conj *= step_y_conj;
    }
    sum
}

fn gather_dense_pair_multi_segment<T: GridScalar, const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    let segment_conj = ramp.segment.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &grid0[base..base + sx];
        let row1 = &grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            for ((c0, c1), tap) in row0.iter().zip(row1.iter()).zip(taps) {
                let cell = Complex64::new(
                    c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                    c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
                );
                sum += oriented_conj_const::<CONJ>(*tap) * cell;
            }
            continue;
        }
        let mut start_conj = row_conj;
        for ((cells0, cells1), taps) in row0
            .chunks(RAMP_SEGMENT)
            .zip(row1.chunks(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            let mut segment = Complex64::default();
            for ((c0, c1), (tap, conj_factor)) in cells0
                .iter()
                .zip(cells1.iter())
                .zip(taps.iter().zip(ramp.conj_factors.iter()))
            {
                let cell = Complex64::new(
                    c0.re.into_f64() * p0 + c1.re.into_f64() * p1,
                    c0.im.into_f64() * p0 + c1.im.into_f64() * p1,
                );
                let weight = oriented_conj_const::<CONJ>(*tap) * *conj_factor;
                segment += weight * cell;
            }
            sum += start_conj * segment;
            start_conj *= segment_conj;
        }
        row_conj *= step_y_conj;
    }
    sum
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::convolution::DenseCell;

    fn noise(i: usize) -> f64 {
        let mixed = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (mixed >> 11) as f64 / (1_u64 << 52) as f64 - 1.0
    }

    #[test]
    fn ramp_cache_reuses_and_extends_factors_across_widths_and_gradients() {
        let mut cache = RampCache::default();
        let oversampling = 2_u16;
        let fine = CellLocation::fine_rows(oversampling);
        let make_layout = |sx: u16| {
            let len = usize::from(sx) * usize::from(sx) * fine * fine;
            DenseCell::new(
                vec![Complex32::new(1.0, 0.0); len].into_boxed_slice(),
                [sx, sx],
                oversampling,
                1,
            )
        };
        let loc = CellLocation {
            x: 10,
            y: 12,
            ox: 1,
            oy: 2,
        };
        assert!(
            cache
                .prepare([0.0, 0.0], loc, &make_layout(7).layout(), 0)
                .is_none()
        );
        assert!(
            cache
                .prepare([-0.0, 0.0], loc, &make_layout(7).layout(), 0)
                .is_none()
        );

        for (gradient, widths) in [
            ([0.37_f32, -0.21], &[7_u16, 15, 9, 31, 33, 65, 11][..]),
            ([-0.91_f32, 0.44], &[65_u16, 7, 13, 35][..]),
        ] {
            let [gx, gy] = gradient.map(f64::from);
            for &sx in widths {
                let cell = make_layout(sx);
                let layout = cell.layout();
                let ramp = cache
                    .prepare(gradient, loc, &layout, 1)
                    .expect("non-zero gradient prepares ramp");
                let frac = fine_fraction(loc, oversampling, 1);
                let kx0 = frac[0] - (usize::from(sx) / 2) as f64;
                let ky0 = frac[1] - (usize::from(sx) / 2) as f64;
                let expected_start = Complex64::from_polar(1.0, kx0 * gx + ky0 * gy);
                assert!((ramp.row_start - expected_start).norm() < 1e-14);
                let limit = usize::from(sx).min(RAMP_SEGMENT);
                for j in 0..limit {
                    let expected_f = Complex64::from_polar(1.0, (j as f64) * gx);
                    assert!(
                        (ramp.factors[j] - expected_f).norm() < 1e-13,
                        "width {sx} j={j}"
                    );
                    assert!(
                        (ramp.conj_factors[j] - expected_f.conj()).norm() < 1e-13,
                        "width {sx} conj j={j}"
                    );
                }
            }
        }
    }

    #[test]
    fn fused_two_term_spread_and_gather_match_single_term_across_all_widths() {
        let mut cache = RampCache::default();
        for sx in [7usize, 9, 11, 13, 15, 31, 33, 65] {
            let sy = sx;
            let taps_data = (0..sx * sy)
                .map(|i| Complex32::new(noise(3 * i) as f32, noise(3 * i + 1) as f32))
                .collect::<Vec<_>>();
            let dense = DenseCell::new(
                taps_data.clone().into_boxed_slice(),
                [sx as u16, sy as u16],
                1,
                1,
            );
            let layout = dense.layout();
            let nx = sx + 4;
            let cells_per_plane = nx * (sy + 4);
            let loc = CellLocation {
                x: (sx / 2 + 1) as i64,
                y: (sy / 2 + 2) as i64,
                ox: 0,
                oy: 0,
            };
            for (gradient, conjugate) in [
                ([0.0_f32, 0.0], false),
                ([0.31_f32, -0.17], false),
                ([0.31_f32, -0.17], true),
            ] {
                let ramp = cache.prepare(gradient, loc, &layout, 0);
                let block = DenseBlock {
                    nx,
                    origin: [1, 2],
                    support: [sx, sy],
                    taps: &taps_data,
                    conjugate,
                };
                let value0 = Complex64::new(0.75, -0.45);
                let scale1 = -0.18;
                let mut ref0 = vec![Complex64::default(); cells_per_plane];
                let mut ref1 = vec![Complex64::default(); cells_per_plane];
                spread_dense::<f64, false>(&mut ref0, &mut [], &block, ramp, value0);
                spread_dense::<f64, false>(&mut ref1, &mut [], &block, ramp, value0 * scale1);

                let mut fused0 = vec![Complex64::default(); cells_per_plane];
                let mut fused1 = vec![Complex64::default(); cells_per_plane];
                spread_dense_pair::<f64>(&mut fused0, &mut fused1, &block, ramp, value0, scale1);

                for ((a, b), (c, d)) in ref0.iter().zip(&fused0).zip(ref1.iter().zip(&fused1)) {
                    assert!(
                        (a - b).norm() < 1e-13,
                        "sx={sx} term0 diff {}",
                        (a - b).norm()
                    );
                    assert!(
                        (c - d).norm() < 1e-13,
                        "sx={sx} term1 diff {}",
                        (c - d).norm()
                    );
                }

                let grid0 = (0..cells_per_plane)
                    .map(|i| Complex64::new(noise(7 * i), noise(7 * i + 1)))
                    .collect::<Vec<_>>();
                let grid1 = (0..cells_per_plane)
                    .map(|i| Complex64::new(noise(11 * i), noise(11 * i + 1)))
                    .collect::<Vec<_>>();
                let p0 = 1.0_f64;
                let p1 = 0.23_f64;
                let ref_gather = gather_dense::<f64>(&grid0, &block, ramp) * p0
                    + gather_dense::<f64>(&grid1, &block, ramp) * p1;
                let fused_gather = gather_dense_pair::<f64>(&grid0, &grid1, &block, ramp, [p0, p1]);
                let tol = 1e-12 * (sx * sy) as f64;
                assert!(
                    (ref_gather - fused_gather).norm() <= tol,
                    "sx={sx} gather diff {}",
                    (ref_gather - fused_gather).norm()
                );
            }
        }
    }
}
