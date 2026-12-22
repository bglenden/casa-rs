// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host preparation of the records the device kernels read.
//!
//! Every sample is located on the host with the operator's one rounding rule
//! ([`GridGeometry::locate`](casa_imaging_operator::GridGeometry::locate), in
//! `f64`), the cells its taps may land on are fixed by its set's grid edge
//! ([`Reach`]), Hermitian half-plane reflection (`Even` and `General`) is
//! resolved per sample, a support it predicts with is checked against the
//! target tile, and its kernel norms come from [`TapLayout::norm`]; `sumwt` is
//! accumulated here in `f64` exactly as the CPU backend does, and the device
//! receives only what the tap loops need. The layouts below match
//! `kernels.metal`.

use std::collections::HashMap;
use std::ops::Range;

use casa_imaging_operator::{
    AccumulatorLayout, CellBox, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, GridEdge,
    GridGeometry, HermitianSymmetry, KernelNormalisation, Mode, Placement, Reach, SampleBlock,
    TapLayout, TapUse, clipped_kernel_sum,
};
use num_complex::{Complex32, Complex64};

use crate::backend::BoundsTracker;
pub(crate) use crate::dirty::{DirtyBatch, PlaneDirty, PlaneDirtyRun, SingleSumwtRun, SumwtRun};

/// Terms one dispatch may spread or gather (`MAX_TERMS` in the kernels).
pub(crate) const MAX_TERMS: usize = 16;
/// Grid or visibility polarizations of one sample (`MAX_POLS`).
pub(crate) const MAX_POLS: usize = 4;

/// Term routing table for one `w` sign (`RouteTable` in `kernels.metal`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RouteTable {
    pub count: u32,
    pub gpol: [u8; MAX_POLS * MAX_POLS],
    pub mueller: [u8; MAX_POLS * MAX_POLS],
    pub vpols: [u8; MAX_POLS * MAX_POLS],
}

impl RouteTable {
    pub(crate) fn of(table: &[Vec<Option<u8>>]) -> Self {
        let mut out = Self::default();
        for (gpol, row) in table.iter().enumerate() {
            for (vpol, plane) in row.iter().enumerate() {
                let Some(mueller) = *plane else {
                    continue;
                };
                let count = out.count as usize;
                let found = (0..count)
                    .find(|&i| out.gpol[i] == gpol as u8 && out.mueller[i] == mueller)
                    .unwrap_or(count);
                if found == count {
                    out.gpol[found] = gpol as u8;
                    out.mueller[found] = mueller;
                    out.vpols[found] = 0;
                    out.count += 1;
                }
                out.vpols[found] |= 1_u8 << vpol;
            }
        }
        out
    }
}

/// Target native cell and de-phasing phasor `e^{-iφ}` for single-pass
/// `predict_and_grid_residual`, stored in `slot.sources`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct PredictOutRecord {
    pub cell: u32,
    pub _pad: u32,
    pub phasor: [f32; 2],
}

/// Two output-plane forward gathers for `linear_cube_residual`, stored in
/// `slot.sources`. Leg 1's table index rides in `SampleRecord::spectral` as
/// raw bits, and its flags in bits 11..15 of `SampleRecord::flags`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct LinearPairRecord {
    pub p0_origin: [i32; 2],
    pub p1_origin: [i32; 2],
    pub p1_plane: u32,
    pub p1_fine: [u16; 2],
    pub p0_alpha: [f32; 2],
    pub p1_alpha: [f32; 2],
}

// The host and kernel layouts must agree byte for byte.
const _: () = {
    assert!(size_of::<SampleRecord>() == crate::SAMPLE_BYTES);
    assert!(size_of::<TableRecord>() == 16);
    assert!(size_of::<RouteTable>() == 52);
    assert!(size_of::<Params>() == 360);
    assert!(size_of::<PredictOutRecord>() == 16);
    assert!(size_of::<PredictOutRecord>() <= crate::SOURCE_BYTES);
    assert!(size_of::<LinearPairRecord>() == crate::SOURCE_BYTES);
    assert!(size_of::<casa_imaging_operator::NativeTerm>() == crate::SOURCE_BYTES);
    assert!(size_of::<casa_imaging_operator::NativeSource>() == crate::SOURCE_BYTES);
};

/// One located sample (`Sample` in the kernels).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct SampleRecord {
    /// First tap, relative to the accumulator tile; negative where a
    /// clipped support starts before it.
    pub origin: [i32; 2],
    /// Fine-offset rows.
    pub fine: [u16; 2],
    /// Accumulator-local plane.
    pub plane: u32,
    /// Model-local plane.
    pub model_plane: u32,
    /// Kernel table.
    pub table: u32,
    /// Taylor variable.
    pub spectral: f32,
    /// Bit 0: gridding `w > 0`; bit 1: prediction `w > 0`; bit 2: [`PREDICTS`];
    /// bit 3: [`SHIFT_POINTING_ORIGIN`]; bits 4-5: tap conjugation; bits 6-10:
    /// half-plane value conjugation, tap reversal, and anchor reflection.
    pub flags: u32,
    /// Pointing phase gradient.
    pub gradient: [f32; 2],
    /// The first tile cell a spread may write, `[x, y]` ([`Reach`]).
    pub clip_low: [i32; 2],
    /// One past the last tile cell a spread may write.
    pub clip_high: [i32; 2],
    /// The forward cell in a fused residual. Its support can differ
    /// from the gridding cell around the same integral uv anchor.
    pub prediction_table: u32,
    /// Forward fine offsets for the prediction cell's sampling.
    pub prediction_fine: [u16; 2],
}

/// [`SampleRecord::flags`] of a sample whose support lies wholly on the
/// grid, which a prediction gathers; a mosaic predicts zero for a sample
/// whose support overruns it (`fmosaic.f`'s `omos`).
pub(crate) const PREDICTS: u32 = 1 << 2;
/// CASA's odd AW phase-gradient array starts one fine pixel later.
pub(crate) const SHIFT_POINTING_ORIGIN: u32 = 1 << 3;
pub(crate) const CONJUGATE_ADJOINT: u32 = 1 << 4;
pub(crate) const CONJUGATE_FORWARD: u32 = 1 << 5;
/// Adjoint half-plane reflection: conjugate the carried visibility value.
pub(crate) const CONJUGATE_VALUE: u32 = 1 << 6;
/// Adjoint half-plane `General` reflection: reverse dense taps & negate fine offset.
pub(crate) const REVERSE_TAPS_ADJOINT: u32 = 1 << 7;
/// Forward half-plane reflection: conjugate gathered sum before inverse norm.
pub(crate) const CONJUGATE_PREDICTED: u32 = 1 << 8;
/// Forward half-plane `General` reflection: reverse dense taps & negate fine offset.
pub(crate) const REVERSE_TAPS_FORWARD: u32 = 1 << 9;
/// Fused residual where adjoint and model differ in half-plane reflection state.
pub(crate) const REFLECT_PREDICTION_ANCHOR: u32 = 1 << 10;
/// Leg-1 flags for `linear_cube_residual` (mirroring leg-0 bits 1, 2, 5, 8, 9).
pub(crate) const P1_W_POSITIVE: u32 = 1 << 11;
pub(crate) const P1_PREDICTS: u32 = 1 << 12;
pub(crate) const P1_CONJUGATE_FORWARD: u32 = 1 << 13;
pub(crate) const P1_CONJUGATE_PREDICTED: u32 = 1 << 14;
pub(crate) const P1_REVERSE_TAPS_FORWARD: u32 = 1 << 15;

/// Where one kernel cell's taps sit in the device arenas (`Table`);
/// [`crate::kernel_bytes`] charges its size per cell.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TableRecord {
    /// First value in the separable (`f32`) or dense (`float2`) arena.
    pub offset: u32,
    /// Taps per axis.
    pub support: [u16; 2],
    /// Fine offsets per cell.
    pub oversampling: u16,
    /// Mueller planes per tile.
    pub mueller_planes: u16,
    /// 0: separable real rows; 1: dense complex tiles.
    pub dense: u32,
}

/// Per-dispatch constants (`Params`).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Params {
    pub samples: u32,
    pub npol: u32,
    pub gpols: u32,
    pub terms: u32,
    pub term_base: u32,
    pub term_count: u32,
    pub model_terms: u32,
    pub weighted: u32,
    pub write_residual: u32,
    /// Threads serving one sample: 1, or a SIMD group's width.
    pub lanes: u32,
    /// Batch index of a native prediction's first sample.
    pub batch_offset: u32,
    /// 1: a prediction stays in the batch buffer, phasor applied; a spread
    /// subtracts the model at native cells.
    pub native: u32,
    /// 1: the native model adds to the cells instead of writing them.
    pub add: u32,
    /// Sample slot `k` serves sample `k · stride mod samples`
    /// ([`permutation_stride`]); 0 serves sample `k`.
    pub stride: u32,
    pub tile_shape: [u32; 2],
    pub tile_origin: [u32; 2],
    pub grid_shape: [u32; 2],
    pub model_shape: [u32; 2],
    pub model_origin: [u32; 2],
    pub adjoint: [RouteTable; 2],
    pub forward: [RouteTable; 2],
    /// Float offset of the compensated rounding-loss grid; zero otherwise.
    pub compensation: u64,
    /// `float2` axis-ramp slots per SIMD group in `threadgroup(0)`.
    pub ramp_stride: u32,
    /// First term of the PSF mode for a fused data+PSF spread.
    pub psf_term_base: u32,
    /// Term count of the PSF mode for a fused data+PSF spread (0 otherwise).
    pub psf_term_count: u32,
    /// First index in `slot.order` for the active W-plane support bucket.
    pub bucket_offset: u32,
    /// 1: indirect sample index through `order[bucket_offset + pos]`.
    pub use_order: u32,
    /// Fixed-point layout: `0` planar SoA, `1` `ilv28` (4-pol, 2+3 terms),
    /// `2` `ilv46` (1-pol, `ilv4` data + `ilv6` PSF).
    pub ilv28: u32,
    /// Inclusive low `[x, y]` UV-tile clip corner when `FC_TILED` is true.
    pub uv_clip_low: [u32; 2],
    /// Exclusive high `[x, y]` UV-tile clip corner when `FC_TILED` is true.
    pub uv_clip_high: [u32; 2],
    /// Per-SIMD-group `float2` tap-cache stride when `FC_CACHE_TAP` is true.
    pub tap_cache_stride: u32,
    /// Conjugate-partner grid polarization under half-plane reflection (`u < 0`),
    /// packed into the trailing 4-byte slot (`Params` stays 360 bytes).
    pub conj_gpol: [u8; 4],
}

impl Default for Params {
    fn default() -> Self {
        Self {
            samples: 0,
            npol: 0,
            gpols: 0,
            terms: 0,
            term_base: 0,
            term_count: 0,
            model_terms: 0,
            weighted: 0,
            write_residual: 0,
            lanes: 0,
            batch_offset: 0,
            native: 0,
            add: 0,
            stride: 0,
            tile_shape: [0; 2],
            tile_origin: [0; 2],
            grid_shape: [0; 2],
            model_shape: [0; 2],
            model_origin: [0; 2],
            adjoint: [RouteTable::default(); 2],
            forward: [RouteTable::default(); 2],
            compensation: 0,
            ramp_stride: 0,
            psf_term_base: 0,
            psf_term_count: 0,
            bucket_offset: 0,
            use_order: 0,
            ilv28: 0,
            uv_clip_low: [0; 2],
            uv_clip_high: [0; 2],
            tap_cache_stride: 0,
            conj_gpol: [0, 1, 2, 3],
        }
    }
}

/// The [`Params::stride`] that spreads an accumulating dispatch of
/// `samples` samples over its threads: the integer coprime to `samples`
/// nearest `samples / φ`, so `k ↦ k · stride mod samples` is a bijection and,
/// by the three-gap property of golden-ratio steps, any run of neighbouring
/// sample slots serves samples spread over the whole dispatch (#716).
/// Zero, sample `k` in slot `k`, below two samples.
pub(crate) fn permutation_stride(samples: usize) -> u32 {
    if samples < 2 {
        return 0;
    }
    let gcd = |mut a: usize, mut b: usize| {
        while b != 0 {
            (a, b) = (b, a % b);
        }
        a
    };
    let target = ((samples as f64) * 0.618_033_988_749_894_9).round() as usize;
    let coprime = |stride: usize| (1..samples).contains(&stride) && gcd(stride, samples) == 1;
    let stride = (0..samples)
        .flat_map(|distance| [target + distance, target.wrapping_sub(distance)])
        .find(|&stride| coprime(stride))
        .expect("1 is coprime to every count");
    u32::try_from(stride).expect("a dispatch's samples fit u32")
}

/// One kernel cell known to the device: its table index, its shape and the
/// norm of every fine offset and Mueller plane, so record preparation
/// can reuse the cell without paging in its taps again.
#[derive(Debug)]
pub(crate) struct KnownTable {
    /// Index into the device's table list.
    pub index: u32,
    /// Fine offsets per cell.
    pub oversampling: u16,
    /// Half the support along each axis.
    pub half_support: [u16; 2],
    /// Whether this cell uses dense complex tiles.
    pub dense: bool,
    /// Upper bound on any single tap component magnitude (`|wx*wy|` for
    /// separable real rows, `max(|re|, |im|)` for dense complex tiles).
    pub max_tap_abs: f32,
    /// Upper bound on the L1 sum of a single fine-offset/Mueller tile
    /// (`max_fine(sum|wx|)^2` for separable real rows, `max(sum(|re|+|im|))`
    /// for dense complex tiles).
    pub max_tap_l1: f32,
    /// `norm[(oy · fine_rows + ox) · mueller_planes + m]`, unconjugated.
    norms: Vec<Complex64>,
    fine_rows: usize,
    mueller_planes: usize,
}

impl KnownTable {
    /// [`TapLayout::norm`] for every fine offset and Mueller plane of `taps`.
    pub(crate) fn new(index: u32, taps: &TapLayout<'_>) -> Self {
        let fine_rows = CellLocation::fine_rows(taps.oversampling());
        let mueller_planes = usize::from(taps.mueller_planes());
        let mut norms = Vec::with_capacity(fine_rows * fine_rows * mueller_planes);
        for oy in 0..fine_rows {
            for ox in 0..fine_rows {
                let location = CellLocation {
                    x: 0,
                    y: 0,
                    ox: ox as u16,
                    oy: oy as u16,
                };
                for mueller in 0..mueller_planes {
                    norms.push(taps.norm(location, mueller as u8, false));
                }
            }
        }
        let (max_tap_abs, max_tap_l1) = tap_bounds(taps);
        Self {
            index,
            oversampling: taps.oversampling(),
            half_support: taps.half_support(),
            dense: matches!(taps, TapLayout::Dense { .. }),
            max_tap_abs,
            max_tap_l1,
            norms,
            fine_rows,
            mueller_planes,
        }
    }

    /// The norm of Mueller plane `mueller` at `location`'s fine offsets,
    /// conjugated for `w ≤ 0` as [`TapLayout::norm`] does.
    fn norm(&self, location: CellLocation, mueller: u8, conjugate: bool) -> Complex64 {
        let row = usize::from(location.oy) * self.fine_rows + usize::from(location.ox);
        let norm = self.norms[row * self.mueller_planes + usize::from(mueller)];
        if conjugate { norm.conj() } else { norm }
    }

    /// Host bytes of the norms ([`TapLayout::norm_bytes`] of the cell).
    pub(crate) fn norm_bytes(&self) -> usize {
        self.norms.capacity() * size_of::<Complex64>()
    }
}

/// The kernel cells a backend has given the device, by cell and kind.
pub(crate) type KnownTables = HashMap<(CfKey, TapUse), KnownTable>;

/// Compute sound single-tap magnitude and per-tile L1 bounds once at upload.
fn tap_bounds(taps: &TapLayout<'_>) -> (f32, f32) {
    match *taps {
        TapLayout::SeparableReal { rows, support, .. } => {
            let sup = usize::from(support);
            let mut max_row = 0.0_f32;
            let mut max_l1 = 0.0_f32;
            for row in rows.chunks_exact(sup) {
                let mut sum = 0.0_f32;
                for &v in row {
                    let a = v.abs();
                    if a.is_finite() {
                        max_row = max_row.max(a);
                        sum += a;
                    } else {
                        return (f32::INFINITY, f32::INFINITY);
                    }
                }
                max_l1 = max_l1.max(sum);
            }
            (max_row * max_row, max_l1 * max_l1)
        }
        TapLayout::Dense { data, support, .. } => {
            let mut max_abs = 0.0_f32;
            let mut max_l1 = 0.0_f32;
            let stride = usize::from(support[0]) * usize::from(support[1]);
            for tile in data.chunks_exact(stride) {
                let mut sum = 0.0_f32;
                for c in tile {
                    let ar = c.re.abs();
                    let ai = c.im.abs();
                    if ar.is_finite() && ai.is_finite() {
                        max_abs = max_abs.max(ar).max(ai);
                        sum += ar + ai;
                    } else {
                        return (f32::INFINITY, f32::INFINITY);
                    }
                }
                max_l1 = max_l1.max(sum);
            }
            (max_abs, max_l1)
        }
    }
}

const _: () = assert!(
    size_of::<TableRecord>() as u64 == crate::TABLE_RECORD_BYTES,
    "kernel_bytes charges one table record per cell"
);

/// A Mueller route: the plane that joins a grid and a visibility
/// polarization.
#[derive(Clone, Copy, Default)]
pub(crate) struct Route {
    pub gpol: usize,
    pub vpol: usize,
    pub plane: u8,
}

/// The routes of one Mueller table in its order (grid polarization, then
/// visibility polarization), flat, so record preparation walks them per
/// sample without the table's nested vectors.
pub(crate) struct Routes {
    routes: [Route; MAX_POLS * MAX_POLS],
    len: usize,
}

impl Routes {
    pub(crate) fn of(table: &[Vec<Option<u8>>]) -> Self {
        let mut routes = Self {
            routes: [Route::default(); MAX_POLS * MAX_POLS],
            len: 0,
        };
        for (gpol, row) in table.iter().enumerate() {
            for (vpol, plane) in row.iter().enumerate() {
                if let Some(plane) = *plane {
                    routes.routes[routes.len] = Route { gpol, vpol, plane };
                    routes.len += 1;
                }
            }
        }
        routes
    }

    pub(crate) fn iter(&self) -> std::slice::Iter<'_, Route> {
        self.routes[..self.len].iter()
    }
}

/// What one dispatch reads and writes, for record preparation.
pub(crate) struct Targets<'a> {
    /// Gridding mode. A standalone prediction uses the sample coordinates.
    pub mode: Mode,
    /// The accumulator the adjoint spreads into, with the mode's terms.
    pub adjoint: Option<(&'a AccumulatorLayout, Range<usize>)>,
    /// Additional PSF term range accumulated alongside `adjoint` in a fused
    /// data+PSF dispatch.
    pub psf_terms: Option<Range<usize>>,
    /// The model grids the forward transform gathers from.
    pub model: Option<&'a AccumulatorLayout>,
}

impl Targets<'_> {
    pub(crate) fn uses(&self) -> impl Iterator<Item = TapUse> {
        self.adjoint
            .as_ref()
            .map(|_| TapUse::Grid(self.mode))
            .into_iter()
            .chain(self.model.map(|_| TapUse::Predict))
    }

    fn tables<'a>(
        &self,
        key: CfKey,
        cf: &dyn ConvolutionFunctionSet,
        known: &'a KnownTables,
    ) -> (&'a KnownTable, &'a KnownTable) {
        let mut tables = self.uses().map(|usage| &known[&cf.tap_id(key, usage)]);
        let first = tables.next().expect("a dispatch has a target");
        (first, tables.next().unwrap_or(first))
    }

    fn geometry(&self) -> &GridGeometry {
        self.adjoint
            .as_ref()
            .map(|(layout, _)| layout.geometry())
            .or(self.model.map(AccumulatorLayout::geometry))
            .expect("a dispatch has a target")
    }
}

/// Half-plane reflection of an even-symmetric sample location `(x, y, ox, oy)`
/// across `(nx / 2, ny / 2)`.
#[inline]
pub(crate) fn reflect_even_location(
    location: CellLocation,
    [nx, ny]: [usize; 2],
    oversampling: u16,
) -> CellLocation {
    let two_fc = 2 * CellLocation::fine_centre(oversampling);
    CellLocation {
        x: nx as i64 - location.x,
        y: ny as i64 - location.y,
        ox: two_fc - location.ox,
        oy: two_fc - location.oy,
    }
}

/// Reflect only the integer anchor `(x, y) -> (nx - x, ny - y)`, keeping `(ox, oy)`
/// for asymmetric dense kernels (`HermitianSymmetry::General`).
#[inline]
pub(crate) const fn reflect_anchor(location: CellLocation, [nx, ny]: [usize; 2]) -> CellLocation {
    CellLocation {
        x: nx as i64 - location.x,
        y: ny as i64 - location.y,
        ox: location.ox,
        oy: location.oy,
    }
}

/// Reflect a clipped half-open cell box under `(x, y) -> (nx - x, ny - y)`.
#[inline]
pub(crate) const fn reflect_cell_box(cells: CellBox, [nx, ny]: [usize; 2]) -> CellBox {
    let nx = nx as i64;
    let ny = ny as i64;
    [
        [nx - cells[0][1] + 1, nx - cells[0][0] + 1],
        [ny - cells[1][1] + 1, ny - cells[1][0] + 1],
    ]
}

/// Inline equivalent of [`Reach::of`] using a hoisted [`GridEdge`], eliminating
/// the virtual `cf.grid_edge()` call per sample.
#[inline]
pub(crate) fn reach_for_edge(
    edge: GridEdge,
    geometry: &GridGeometry,
    mode: Mode,
    placement: &Placement,
    location: CellLocation,
    (half, oversampling): ([u16; 2], u16),
) -> Reach {
    if edge == GridEdge::Whole {
        return if geometry.fits(location, half) {
            Reach::Whole
        } else {
            Reach::Off
        };
    }
    let [nx, ny] = geometry.grid_shape().map(|n| n as i64);
    let support_box = |loc: CellLocation| {
        let [hx, hy] = half.map(i64::from);
        [[loc.x - hx, loc.x + hx + 1], [loc.y - hy, loc.y + hy + 1]]
    };
    let overlap = |a: CellBox, b: CellBox| -> Option<CellBox> {
        let cells = [0, 1].map(|axis| [a[axis][0].max(b[axis][0]), a[axis][1].min(b[axis][1])]);
        cells.iter().all(|[low, high]| low < high).then_some(cells)
    };
    match mode {
        Mode::Data | Mode::Psf => {
            let extent = [[0, nx - 1], [0, ny - 1]];
            let support = support_box(location);
            match overlap(support, extent) {
                None => Reach::Off,
                Some(cells) if cells == support => Reach::Whole,
                Some(cells) => Reach::Clipped {
                    cells,
                    weighs: edge == GridEdge::Sectioned
                        || ((extent[0][0]..extent[0][1]).contains(&location.x)
                            && (extent[1][0]..extent[1][1]).contains(&location.y)),
                },
            }
        }
        Mode::Weight => {
            let sample = geometry.locate(placement.u, placement.v, oversampling);
            let support = support_box(sample);
            match overlap(support, [[0, nx], [0, ny]]) {
                None => Reach::Off,
                Some(cells) if cells == support => Reach::Whole,
                Some(cells) => {
                    let shift = [location.x - sample.x, location.y - sample.y];
                    Reach::Clipped {
                        cells: [0, 1].map(|axis| cells[axis].map(|e| e + shift[axis])),
                        weighs: true,
                    }
                }
            }
        }
    }
}

/// Cached per-`CfKey` invariants so `prepare()` makes zero virtual calls on
/// `cf` inside the hot per-sample loop.
#[derive(Clone, Copy)]
struct CachedKey<'a> {
    key: CfKey,
    table: &'a KnownTable,
    forward: &'a KnownTable,
    adj_conj: [bool; 2],
    pred_conj: [bool; 2],
    pointing_shift: bool,
}

impl<'a> CachedKey<'a> {
    fn resolve(
        key: CfKey,
        cf: &dyn ConvolutionFunctionSet,
        known: &'a KnownTables,
        targets: &Targets<'_>,
    ) -> Self {
        let (table, forward) = targets.tables(key, cf, known);
        let adj_conj = if targets.adjoint.is_some() {
            [
                cf.adjoint_conjugates(key, targets.mode, false),
                cf.adjoint_conjugates(key, targets.mode, true),
            ]
        } else {
            [false, false]
        };
        let pred_conj = if targets.model.is_some() {
            [
                cf.prediction_conjugates(key, false),
                cf.prediction_conjugates(key, true),
            ]
        } else {
            [false, false]
        };
        let pointing_shift = cf.pointing_origin_shift(key, targets.mode != Mode::Data);
        Self {
            key,
            table,
            forward,
            adj_conj,
            pred_conj,
            pointing_shift,
        }
    }
}

/// Fill `records[j]` for samples `range` of `block` and, for a forward
/// transform, `inverse_norms`; add the adjoint's `W·s^t·n` to `sumwt` in `f64`,
/// update `dirty`, and record fixed-point bounds inline through `bounds`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    range: Range<usize>,
    targets: &Targets<'_>,
    sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    inverse_norms: Option<&mut [Complex32]>,
    dirty: &mut DirtyBatch,
    bounds: Option<&mut BoundsTracker<'_>>,
) {
    let grid_edge = cf.grid_edge();
    let symmetry = cf.hermitian_symmetry();
    let rule = cf.normalisation();
    let mode = targets.mode;
    let adjoint_hp = targets
        .adjoint
        .as_ref()
        .is_some_and(|(layout, _)| layout.is_half_plane());
    let model_hp = targets.model.is_some_and(AccumulatorLayout::is_half_plane);
    assert!(
        !(adjoint_hp || model_hp) || symmetry != HermitianSymmetry::None,
        "half-plane Metal grids require Hermitian symmetry"
    );

    if grid_edge == GridEdge::Whole
        && rule == KernelNormalisation::UnitSum
        && mode != Mode::Weight
        && symmetry == HermitianSymmetry::Even
    {
        prepare_standard(
            cf,
            known,
            block,
            range,
            targets,
            sumwt,
            records,
            inverse_norms,
            dirty,
            bounds,
            adjoint_hp,
            model_hp,
        );
        return;
    }

    prepare_general(
        cf,
        known,
        block,
        range,
        targets,
        sumwt,
        records,
        inverse_norms,
        dirty,
        bounds,
        grid_edge,
        symmetry,
        rule,
        adjoint_hp,
        model_hp,
    );
}

/// Cached per-table invariants for [`prepare_standard_one`], eliminating
/// `HashMap` lookups and virtual calls when filling from a uniform kernel set.
#[derive(Clone, Copy)]
pub(crate) struct StandardTableInfo {
    pub index: u32,
    pub oversampling: u16,
    pub half_support: [u16; 2],
    pub dense: bool,
    pub adj_conj: [bool; 2],
    pub pred_conj: [bool; 2],
}

/// Build one `Standard` (`GridEdge::Whole`, `UnitSum`,
/// `HermitianSymmetry::Even`, `Mode::Data | Mode::Psf`) [`SampleRecord`],
/// reusing `located` when supplied instead of re-running
/// [`GridGeometry::locate`].
///
/// Returns `(record, whole, predicts, has_ramp)`.
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_standard_one(
    geometry: &GridGeometry,
    shape: [usize; 2],
    cx: i64,
    origin_layout: &AccumulatorLayout,
    tile_full_clip: [[i32; 2]; 2],
    adjoint_hp: bool,
    model_hp: bool,
    has_adjoint: bool,
    has_model: bool,
    plane: u32,
    model_plane: u32,
    placement: &Placement,
    located: Option<CellLocation>,
    table: StandardTableInfo,
    forward_index: u32,
    forward_oversampling: u16,
    forward_half_support: [u16; 2],
    forward_dense: bool,
) -> (SampleRecord, bool, bool, bool) {
    let has_ramp = placement.gradient != [0.0; 2] && (table.dense || forward_dense);
    let location =
        located.unwrap_or_else(|| geometry.locate(placement.u, placement.v, table.oversampling));
    let prediction = if table.oversampling == forward_oversampling {
        location
    } else {
        geometry.locate(placement.u, placement.v, forward_oversampling)
    };
    let w_positive = placement.w > 0.0;
    let prediction_w_positive = placement.prediction_w_positive;
    let whole = geometry.fits(location, table.half_support);
    let predicts = has_model && geometry.fits(prediction, forward_half_support);

    let adj_reflect = adjoint_hp && location.x < cx;
    let pred_reflect = model_hp && prediction.x < cx;
    let origin_reflect = if has_adjoint {
        adj_reflect
    } else {
        pred_reflect
    };
    let loc_use = if origin_reflect {
        reflect_even_location(location, shape, table.oversampling)
    } else {
        location
    };
    let pred_loc_use = if pred_reflect {
        reflect_even_location(prediction, shape, forward_oversampling)
    } else {
        prediction
    };
    let adj_conj = table.adj_conj[usize::from(w_positive)] ^ adj_reflect;
    let pred_conj = table.pred_conj[usize::from(prediction_w_positive)] ^ pred_reflect;
    let origin = tile_origin(origin_layout, loc_use, table.half_support, whole);
    let [clip_low, clip_high] = if whole { tile_full_clip } else { [[0; 2]; 2] };
    let flags = u32::from(w_positive)
        | (u32::from(prediction_w_positive) << 1)
        | if predicts { PREDICTS } else { 0 }
        | if adj_conj { CONJUGATE_ADJOINT } else { 0 }
        | if pred_conj { CONJUGATE_FORWARD } else { 0 }
        | if adj_reflect { CONJUGATE_VALUE } else { 0 }
        | if pred_reflect { CONJUGATE_PREDICTED } else { 0 }
        | if has_adjoint && has_model && (adj_reflect != pred_reflect) {
            REFLECT_PREDICTION_ANCHOR
        } else {
            0
        };
    let record = SampleRecord {
        origin,
        fine: [loc_use.ox, loc_use.oy],
        plane,
        model_plane,
        table: table.index,
        prediction_table: forward_index,
        prediction_fine: [pred_loc_use.ox, pred_loc_use.oy],
        spectral: placement.spectral,
        flags,
        gradient: placement.gradient,
        clip_low,
        clip_high,
    };
    (record, whole, predicts, has_ramp)
}

/// Fast monomorphized path for `Standard` (`GridEdge::Whole`, `UnitSum`,
/// `HermitianSymmetry::Even`, `Mode::Data | Mode::Psf`): zero virtual calls
/// per sample, no norm lookups, no clipped-kernel recomputation.
#[allow(clippy::too_many_arguments)]
fn prepare_standard(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    range: Range<usize>,
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    inverse_norms: Option<&mut [Complex32]>,
    dirty: &mut DirtyBatch,
    mut bounds: Option<&mut BoundsTracker<'_>>,
    adjoint_hp: bool,
    model_hp: bool,
) {
    let npol = block.npol;
    let has_inverse_norms = inverse_norms.is_some();
    if let Some(inverse) = inverse_norms {
        inverse[..range.len() * npol].fill(Complex32::new(1.0, 0.0));
    }
    let mueller = cf.mueller();
    let geometry = targets.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let origin_layout = match &targets.adjoint {
        Some((layout, _)) => *layout,
        None => targets.model.expect("a prediction has model grids"),
    };
    let tile = origin_layout.tile();
    let tile_full_clip = [[0; 2], tile.shape.map(tile_extent)];
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let (data_terms, psf_term_len) = targets.adjoint.as_ref().map_or((0, 0), |(_, terms)| {
        (
            terms.len(),
            targets.psf_terms.as_ref().map_or(0, Range::len),
        )
    });
    let mut dirty_run = PlaneDirtyRun::new(dirty);
    let mut sumwt_run = SumwtRun::new(mueller.grid_pols(), data_terms, psf_term_len);
    let mut last: Option<CachedKey<'_>> = None;
    let has_adjoint = targets.adjoint.is_some();
    let has_model = targets.model.is_some();

    for (local, index) in range.enumerate() {
        let placement = &block.placements[index];
        let cached = match last {
            Some(c) if c.key == placement.cf => c,
            _ => {
                let c = CachedKey::resolve(placement.cf, cf, known, targets);
                last = Some(c);
                c
            }
        };
        let table = cached.table;
        let forward = cached.forward;
        let w_positive = placement.w > 0.0;
        let plane = targets.adjoint.as_ref().map_or(0, |(layout, _)| {
            layout.planes().local(placement.plane) as u32
        });
        let model_plane = targets
            .model
            .map_or(0, |layout| layout.planes().local(placement.plane) as u32);
        let (record_val, whole, predicts, has_ramp) = prepare_standard_one(
            geometry,
            shape,
            cx,
            origin_layout,
            tile_full_clip,
            adjoint_hp,
            model_hp,
            has_adjoint,
            has_model,
            plane,
            model_plane,
            placement,
            None,
            StandardTableInfo {
                index: table.index,
                oversampling: table.oversampling,
                half_support: table.half_support,
                dense: table.dense,
                adj_conj: cached.adj_conj,
                pred_conj: cached.pred_conj,
            },
            forward.index,
            forward.oversampling,
            forward.half_support,
            forward.dense,
        );
        if has_ramp {
            dirty.has_ramp = true;
        }
        let origin = record_val.origin;
        records[local] = record_val;
        if has_adjoint && whole {
            let lo_x = origin[0] as u32;
            let lo_y = origin[1] as u32;
            let hi_x = lo_x + 2 * u32::from(table.half_support[0]) + 1;
            let hi_y = lo_y + 2 * u32::from(table.half_support[1]) + 1;
            dirty_run.include_rect(dirty, plane, lo_x, lo_y, hi_x, hi_y);
            let weights = block.weights_of(index);
            if let (Some((layout, terms)), Some(sw)) = (&targets.adjoint, sumwt.as_deref_mut()) {
                sumwt_run.add(
                    plane as usize,
                    w_positive,
                    placement.spectral,
                    weights,
                    &adjoint_routes,
                    layout,
                    terms,
                    targets.psf_terms.as_ref(),
                    sw,
                );
            }
            if let Some(tracker) = bounds.as_deref_mut()
                && tracker.is_active()
            {
                tracker.record_sample(
                    plane as usize,
                    w_positive,
                    table.index,
                    forward.index,
                    predicts,
                    placement.gradient,
                    placement.spectral,
                    has_inverse_norms,
                    None,
                    block.values_of(index),
                    weights,
                );
            }
        }
    }
    dirty_run.flush(dirty);
    if let (Some((layout, terms)), Some(sw)) = (&targets.adjoint, sumwt) {
        sumwt_run.flush(layout, terms, targets.psf_terms.as_ref(), sw);
    }
}

/// General preparation path supporting `Whole`, `Clipped`, and `Sectioned`
/// edges, all normalization rules, pointing gradients, and both `Even` and
/// `General` Hermitian half-plane reflection.
#[allow(clippy::too_many_arguments)]
fn prepare_general(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    range: Range<usize>,
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    inverse_norms: Option<&mut [Complex32]>,
    dirty: &mut DirtyBatch,
    mut bounds: Option<&mut BoundsTracker<'_>>,
    grid_edge: GridEdge,
    symmetry: HermitianSymmetry,
    rule: KernelNormalisation,
    adjoint_hp: bool,
    model_hp: bool,
) {
    let npol = block.npol;
    let mueller = cf.mueller();
    let geometry = targets.geometry();
    let shape = geometry.grid_shape();
    let cx = (shape[0] / 2) as i64;
    let mut powers = [0.0_f64; MAX_TERMS];
    let origin_layout = match &targets.adjoint {
        Some((layout, _)) => *layout,
        None => targets.model.expect("a prediction has model grids"),
    };
    let tile = origin_layout.tile();
    let tile_full_clip = [[0; 2], tile.shape.map(tile_extent)];
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let forward_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, true)));
    let has_inverse_norms = inverse_norms.is_some();
    let mut inverse_norms = inverse_norms.map(|inverse| {
        let inverse = &mut inverse[..range.len() * npol];
        inverse.fill(if rule == KernelNormalisation::KernelSum {
            Complex32::default()
        } else {
            Complex32::new(1.0, 0.0)
        });
        inverse
    });
    let mut dirty_run = PlaneDirtyRun::new(dirty);
    let (data_terms, psf_term_len) = targets.adjoint.as_ref().map_or((0, 0), |(_, terms)| {
        (
            terms.len(),
            targets.psf_terms.as_ref().map_or(0, Range::len),
        )
    });
    let mut sumwt_run = (rule == KernelNormalisation::UnitSum)
        .then(|| SumwtRun::new(mueller.grid_pols(), data_terms, psf_term_len));
    let mut last: Option<CachedKey<'_>> = None;
    let mode = targets.mode;
    let has_adjoint = targets.adjoint.is_some();
    let is_general = symmetry == HermitianSymmetry::General;
    let unit_inverse = rule != KernelNormalisation::KernelSum;

    for (local, index) in range.enumerate() {
        let placement = &block.placements[index];
        let cached = match last {
            Some(c) if c.key == placement.cf => c,
            _ => {
                let c = CachedKey::resolve(placement.cf, cf, known, targets);
                last = Some(c);
                c
            }
        };
        let table = cached.table;
        let forward = cached.forward;
        if placement.gradient != [0.0; 2] && (table.dense || forward.dense) {
            dirty.has_ramp = true;
        }
        let (u, v) = match mode {
            Mode::Data | Mode::Psf => (placement.u, placement.v),
            Mode::Weight => (0.0, 0.0),
        };
        let location = geometry.locate(u, v, table.oversampling);
        let prediction = if table.oversampling == forward.oversampling {
            location
        } else {
            geometry.locate(u, v, forward.oversampling)
        };
        let w_positive = placement.w > 0.0;
        let prediction_w_positive = placement.prediction_w_positive;
        let conjugate = cached.adj_conj[usize::from(w_positive)];
        let prediction_conjugate = cached.pred_conj[usize::from(prediction_w_positive)];
        let (record_val, kept, weighs) = build_general_record(
            placement,
            location,
            prediction,
            cached,
            mode,
            grid_edge,
            geometry,
            origin_layout,
            tile_full_clip,
            targets,
            adjoint_hp,
            model_hp,
            is_general,
            cx,
            shape,
        );
        let plane = record_val.plane as usize;
        records[local] = record_val;
        if has_adjoint {
            dirty_run.include_record(dirty, &record_val, table.half_support);
        }
        if let (Some((layout, terms)), Some(sumwt), true) =
            (&targets.adjoint, sumwt.as_deref_mut(), weighs)
        {
            if let Some(run) = sumwt_run.as_mut()
                && kept.is_none()
            {
                run.add(
                    plane,
                    w_positive,
                    placement.spectral,
                    block.weights_of(index),
                    &adjoint_routes,
                    layout,
                    terms,
                    targets.psf_terms.as_ref(),
                    sumwt,
                );
            } else {
                if let Some(run) = sumwt_run.as_mut() {
                    run.flush(layout, terms, targets.psf_terms.as_ref(), sumwt);
                }
                accumulate_sumwt(
                    cf,
                    placement,
                    mode,
                    location,
                    table,
                    kept,
                    conjugate,
                    rule,
                    &adjoint_routes[usize::from(w_positive)],
                    block.weights_of(index),
                    layout,
                    plane,
                    terms,
                    targets.psf_terms.as_ref(),
                    &mut powers,
                    sumwt,
                );
            }
        }
        let mut norm_slice = None;
        if rule == KernelNormalisation::KernelSum
            && let Some(inverse) = inverse_norms.as_deref_mut()
        {
            let slice = &mut inverse[local * npol..(local + 1) * npol];
            fill_inverse_norms(
                slice,
                &forward_routes[usize::from(prediction_w_positive)],
                forward,
                prediction,
                prediction_conjugate,
            );
            norm_slice = Some(&*slice);
        }
        if let Some(tracker) = bounds.as_deref_mut()
            && tracker.is_active()
            && record_val.clip_low[0] < record_val.clip_high[0]
            && record_val.clip_low[1] < record_val.clip_high[1]
        {
            let has_unit_norm = unit_inverse && has_inverse_norms;
            tracker.record_sample(
                plane,
                w_positive,
                table.index,
                forward.index,
                (record_val.flags & PREDICTS) != 0,
                placement.gradient,
                placement.spectral,
                has_unit_norm,
                norm_slice,
                block.values_of(index),
                block.weights_of(index),
            );
        }
    }
    dirty_run.flush(dirty);
    if let (Some(mut run), Some((layout, terms)), Some(sumwt)) =
        (sumwt_run, &targets.adjoint, sumwt)
    {
        run.flush(layout, terms, targets.psf_terms.as_ref(), sumwt);
    }
}

#[allow(clippy::too_many_arguments)]
fn build_general_record(
    placement: &Placement,
    location: CellLocation,
    prediction: CellLocation,
    cached: CachedKey<'_>,
    mode: Mode,
    grid_edge: GridEdge,
    geometry: &GridGeometry,
    origin_layout: &AccumulatorLayout,
    tile_full_clip: [[i32; 2]; 2],
    targets: &Targets<'_>,
    adjoint_hp: bool,
    model_hp: bool,
    is_general: bool,
    cx: i64,
    shape: [usize; 2],
) -> (SampleRecord, Option<CellBox>, bool) {
    let table = cached.table;
    let forward = cached.forward;
    let tile = origin_layout.tile();
    let has_adjoint = targets.adjoint.is_some();
    let has_model = targets.model.is_some();
    let w_positive = placement.w > 0.0;
    let prediction_w_positive = placement.prediction_w_positive;
    let conjugate = cached.adj_conj[usize::from(w_positive)];
    let prediction_conjugate = cached.pred_conj[usize::from(prediction_w_positive)];
    let predicts = has_model && geometry.fits(prediction, forward.half_support);
    let reach = reach_for_edge(
        grid_edge,
        geometry,
        mode,
        placement,
        location,
        (table.half_support, table.oversampling),
    );
    let adj_reflect = adjoint_hp && location.x < cx;
    let pred_reflect = model_hp && prediction.x < cx;
    let origin_reflect = if has_adjoint {
        adj_reflect
    } else {
        pred_reflect
    };
    let reflect_loc = |loc: CellLocation, ov: u16, do_reflect: bool| {
        if !do_reflect {
            loc
        } else if is_general {
            reflect_anchor(loc, shape)
        } else {
            reflect_even_location(loc, shape, ov)
        }
    };
    let loc_use = reflect_loc(location, table.oversampling, origin_reflect);
    let pred_loc_use = reflect_loc(prediction, forward.oversampling, pred_reflect);
    let origin = tile_origin(
        origin_layout,
        loc_use,
        table.half_support,
        reach == Reach::Whole,
    );
    let kept = match reach {
        Reach::Clipped { cells, .. } if grid_edge == GridEdge::Sectioned => Some(cells),
        _ => None,
    };
    let ([clip_low, clip_high], weighs) = match reach {
        Reach::Whole => (tile_full_clip, true),
        Reach::Clipped { cells, weighs } => {
            let cells = if adj_reflect {
                reflect_cell_box(cells, shape)
            } else {
                cells
            };
            let bound = |axis: usize, edge: usize| {
                let cell = cells[axis][edge] - tile.origin[axis] as i64;
                tile_extent(cell.clamp(0, tile.shape[axis] as i64) as usize)
            };
            (
                [[bound(0, 0), bound(1, 0)], [bound(0, 1), bound(1, 1)]],
                weighs,
            )
        }
        Reach::Off => ([[0; 2]; 2], false),
    };
    let plane = targets.adjoint.as_ref().map_or(0, |(layout, _)| {
        layout.planes().local(placement.plane) as u32
    });
    let model_plane = targets
        .model
        .map_or(0, |layout| layout.planes().local(placement.plane) as u32);
    let flags = u32::from(w_positive)
        | (u32::from(prediction_w_positive) << 1)
        | if predicts { PREDICTS } else { 0 }
        | if conjugate ^ adj_reflect {
            CONJUGATE_ADJOINT
        } else {
            0
        }
        | if prediction_conjugate ^ pred_reflect {
            CONJUGATE_FORWARD
        } else {
            0
        }
        | if placement.gradient != [0.0; 2] && cached.pointing_shift {
            SHIFT_POINTING_ORIGIN
        } else {
            0
        }
        | if adj_reflect { CONJUGATE_VALUE } else { 0 }
        | if adj_reflect && is_general {
            REVERSE_TAPS_ADJOINT
        } else {
            0
        }
        | if pred_reflect { CONJUGATE_PREDICTED } else { 0 }
        | if pred_reflect && is_general {
            REVERSE_TAPS_FORWARD
        } else {
            0
        }
        | if has_adjoint && has_model && (adj_reflect != pred_reflect) {
            REFLECT_PREDICTION_ANCHOR
        } else {
            0
        };
    let record = SampleRecord {
        origin,
        fine: [loc_use.ox, loc_use.oy],
        plane,
        model_plane,
        table: table.index,
        prediction_table: forward.index,
        prediction_fine: [pred_loc_use.ox, pred_loc_use.oy],
        spectral: placement.spectral,
        flags,
        gradient: placement.gradient,
        clip_low,
        clip_high,
    };
    (record, kept, weighs)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn accumulate_sumwt(
    cf: &dyn ConvolutionFunctionSet,
    placement: &Placement,
    mode: Mode,
    location: CellLocation,
    table: &KnownTable,
    kept: Option<CellBox>,
    conjugate: bool,
    rule: KernelNormalisation,
    routes: &Routes,
    weights: &[f32],
    layout: &AccumulatorLayout,
    plane: usize,
    terms: &Range<usize>,
    psf_terms: Option<&Range<usize>>,
    powers: &mut [f64; MAX_TERMS],
    sumwt: &mut [f64],
) {
    let max_terms = terms.len().max(psf_terms.map_or(0, Range::len));
    spectral_powers(powers, placement.spectral, max_terms);
    let mut hold = CellHold::new();
    let clipped_taps = if kept.is_some() && routes.iter().any(|r| weights[r.vpol] != 0.0) {
        Some(
            TapUse::Grid(mode)
                .taps(cf, placement.cf, &mut hold)
                .expect("a sectioned set lends the taps it grids with"),
        )
    } else {
        None
    };
    let mut last_clipped_sum: Option<(u8, Complex64)> = None;
    for &Route {
        gpol,
        vpol,
        plane: m,
    } in routes.iter()
    {
        let weight = weights[vpol];
        if weight == 0.0 {
            continue;
        }
        let sum = match kept {
            Some(cells) => match last_clipped_sum {
                Some((prev_m, prev_sum)) if prev_m == m => prev_sum,
                _ => {
                    let taps = clipped_taps.as_ref().expect("fetched for nonzero weight");
                    let s = clipped_kernel_sum(taps, location, cells, m, conjugate);
                    last_clipped_sum = Some((m, s));
                    s
                }
            },
            None => table.norm(location, m, conjugate),
        };
        let norm = match rule {
            KernelNormalisation::UnitSum => 1.0,
            KernelNormalisation::RealSum => sum.re,
            KernelNormalisation::KernelSum => sum.norm(),
        };
        let first = layout.block_index(plane, gpol, 0);
        for (power, term) in powers.iter().zip(terms.clone()) {
            sumwt[first + term] += f64::from(weight) * power * norm;
        }
        if let Some(psf_terms) = psf_terms {
            for (power, term) in powers.iter().zip(psf_terms.clone()) {
                sumwt[first + term] += f64::from(weight) * power * norm;
            }
        }
    }
}

fn fill_inverse_norms(
    inverse: &mut [Complex32],
    routes: &Routes,
    forward: &KnownTable,
    prediction: CellLocation,
    prediction_conjugate: bool,
) {
    let mut norms = [Complex64::default(); MAX_POLS];
    for &Route { vpol, plane: m, .. } in routes.iter() {
        norms[vpol] += forward.norm(prediction, m, !prediction_conjugate);
    }
    for (target, norm) in inverse.iter_mut().zip(&norms) {
        if *norm != Complex64::default() {
            let reciprocal = norm.inv();
            *target = Complex32::new(reciprocal.re as f32, reciprocal.im as f32);
        }
    }
}

/// `powers[t] = spectral^t` in `f64`, as the CPU backend forms them.
fn spectral_powers(powers: &mut [f64; MAX_TERMS], spectral: f32, count: usize) {
    let spectral = f64::from(spectral);
    let mut power = 1.0;
    for target in &mut powers[..count] {
        *target = power;
        power *= spectral;
    }
}

/// A tile extent as the device's signed cell bounds.
pub(crate) fn tile_extent(cells: usize) -> i32 {
    i32::try_from(cells).expect("a tile extent fits i32")
}

/// Tile-relative first tap of a support of `half` taps each side of
/// `location`, which lies inside the tile when the support is `whole`.
pub(crate) fn tile_origin(
    layout: &AccumulatorLayout,
    location: CellLocation,
    half: [u16; 2],
    whole: bool,
) -> [i32; 2] {
    let tile = layout.tile();
    let x0 = location.x - i64::from(half[0]) - tile.origin[0] as i64;
    let y0 = location.y - i64::from(half[1]) - tile.origin[1] as i64;
    assert!(
        !whole
            || (x0 >= 0
                && y0 >= 0
                && x0 as usize + 2 * usize::from(half[0]) < tile.shape[0]
                && y0 as usize + 2 * usize::from(half[1]) < tile.shape[1]),
        "sample support lies outside the accumulator tile"
    );
    [x0, y0].map(|first| i32::try_from(first).expect("a tile-relative tap fits i32"))
}

#[cfg(test)]
mod tests {
    use super::permutation_stride;

    #[test]
    fn the_stride_permutes_every_dispatch_size() {
        for samples in (0..=1500).chain([4095, 4096, 10_923, 32_767, 65_536]) {
            let stride = permutation_stride(samples) as usize;
            if samples < 2 {
                assert_eq!(stride, 0, "{samples} samples keep their order");
                continue;
            }
            let mut seen = vec![false; samples];
            for slot in 0..samples {
                let sample = slot * stride % samples;
                assert!(!seen[sample], "{samples} samples: {sample} served twice");
                seen[sample] = true;
            }
        }
    }

    #[test]
    fn neighbouring_slots_serve_samples_far_apart() {
        for samples in [64, 100, 512, 4096, 10_923, 32_768, 65_536] {
            let stride = permutation_stride(samples) as usize;
            let gap = stride.min(samples - stride);
            assert!(
                4 * gap >= samples,
                "{samples} samples: neighbouring slots only {gap} apart"
            );
        }
    }
}
