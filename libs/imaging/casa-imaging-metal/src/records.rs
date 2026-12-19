// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host preparation of the records the device kernels read.
//!
//! Every sample is located on the host with the operator's one rounding rule
//! ([`GridGeometry::locate`](casa_imaging_operator::GridGeometry::locate), in
//! `f64`), the cells its taps may land on are fixed by its set's grid edge
//! ([`Reach`]), a support it predicts with is checked against the target
//! tile, and its kernel
//! norms come from [`TapLayout::norm`]; `sumwt` is accumulated here in `f64`
//! exactly as the CPU backend does, and the device receives only what the
//! tap loops need. The layouts below match `kernels.metal`.

use std::collections::HashMap;
use std::ops::Range;

use casa_imaging_operator::{
    AccumulatorLayout, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, GridEdge,
    KernelNormalisation, Mode, Reach, SampleBlock, TapLayout, TapUse, clipped_kernel_sum,
};
use num_complex::{Complex32, Complex64};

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

// The host and kernel layouts must agree byte for byte.
const _: () = {
    assert!(size_of::<SampleRecord>() == crate::SAMPLE_BYTES);
    assert!(size_of::<TableRecord>() == 16);
    assert!(size_of::<RouteTable>() == 52);
    assert!(size_of::<Params>() == 312);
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
    /// Bit 0: gridding `w > 0`; bit 1: prediction `w > 0`; bit 2: the
    /// sample is predicted ([`PREDICTS`]); bit 3 shifts an odd AW
    /// pointing-gradient origin ([`SHIFT_POINTING_ORIGIN`]). Bits 4 and 5
    /// select tap conjugation independently of Mueller routing.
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
const CONJUGATE_ADJOINT: u32 = 1 << 4;
const CONJUGATE_FORWARD: u32 = 1 << 5;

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
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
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
    pub adjoint: [RouteTable; 2],
    pub forward: [RouteTable; 2],
    /// Float offset of the experimental rounding-loss grid; zero otherwise.
    pub compensation: u64,
    /// `float2` axis-ramp slots per SIMD group in `threadgroup(0)`.
    pub ramp_stride: u32,
    /// First term of the PSF mode for a fused data+PSF spread.
    pub psf_term_base: u32,
    /// Term count of the PSF mode for a fused data+PSF spread (0 otherwise).
    pub psf_term_count: u32,
    pub _pad: u32,
}

/// The [`Params::stride`] that spreads an accumulating dispatch of
/// `samples` samples over its threads: the integer coprime to `samples`
/// nearest `samples / φ`, so `k ↦ k · stride mod samples` is a bijection and,
/// by the three-gap property of golden-ratio steps, any run of neighbouring
/// sample slots serves samples spread over the whole dispatch. Neighbouring
/// samples (adjacent channels and integrations of one baseline) spread
/// nearly the same cells; on GPUs whose float atomics retry under contention
/// (Apple M1/M2), slots that hit the same cells at once serialize (#716).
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
    /// `norm[(oy · fine_rows + ox) · mueller_planes + m]`,
    /// unconjugated.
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
        Self {
            index,
            oversampling: taps.oversampling(),
            half_support: taps.half_support(),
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

const _: () = assert!(
    size_of::<TableRecord>() as u64 == crate::TABLE_RECORD_BYTES,
    "kernel_bytes charges one table record per cell"
);

/// A Mueller route: the plane that joins a grid and a visibility
/// polarization.
#[derive(Clone, Copy, Default)]
struct Route {
    gpol: usize,
    vpol: usize,
    plane: u8,
}

/// The routes of one Mueller table in its order (grid polarization, then
/// visibility polarization), flat, so record preparation walks them per
/// sample without the table's nested vectors.
struct Routes {
    routes: [Route; MAX_POLS * MAX_POLS],
    len: usize,
}

impl Routes {
    fn of(table: &[Vec<Option<u8>>]) -> Self {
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

    fn iter(&self) -> std::slice::Iter<'_, Route> {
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

    fn geometry(&self) -> &casa_imaging_operator::GridGeometry {
        self.adjoint
            .as_ref()
            .map(|(layout, _)| layout.geometry())
            .or(self.model.map(AccumulatorLayout::geometry))
            .expect("a dispatch has a target")
    }
}

/// Bounding box of all taps that can write the tile during one apply.
/// Merging across samples, sub-blocks, planes and polarizations costs
/// constant storage. Half-open intervals match the spread kernels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Footprint {
    pub low: [u32; 2],
    pub high: [u32; 2],
}

impl Footprint {
    pub const EMPTY: Self = Self {
        low: [u32::MAX; 2],
        high: [0; 2],
    };

    pub(crate) fn merge(&mut self, other: Self) {
        for axis in 0..2 {
            self.low[axis] = self.low[axis].min(other.low[axis]);
            self.high[axis] = self.high[axis].max(other.high[axis]);
        }
    }

    fn include(&mut self, record: &SampleRecord, half: [u16; 2]) {
        let mut bounds = Self::EMPTY;
        for (axis, radius) in half.into_iter().enumerate() {
            let start = record.origin[axis];
            let lo = start.max(record.clip_low[axis]);
            let hi = start
                .saturating_add(2 * i32::from(radius) + 1)
                .min(record.clip_high[axis]);
            if hi <= lo {
                return;
            }
            bounds.low[axis] = lo as u32;
            bounds.high[axis] = hi as u32;
        }
        self.merge(bounds);
    }
}

/// Fill `records[j]` for samples `range` of `block` and, for a forward
/// transform, `inverse_norms` (`1/N` per visibility polarization under
/// [`KernelNormalisation::KernelSum`], zero for a zero norm, one under the
/// other rules); add the adjoint's `W·s^t·n` to `sumwt` with `n` the
/// set's rule: one, `Re N` or `|N|`, as the CPU backend does.
///
/// Each record bounds the cells a spread writes by the sample's [`Reach`]
/// under its set's grid edge, as the CPU backend's spread does, and adds
/// its weight to `sumwt` only where the reach weighs it; a prediction
/// gathers only a sample whose support lies wholly on the grid
/// ([`PREDICTS`]).
///
/// Panics when a predicted or wholly gridded sample's support leaves the
/// accumulator tile (the model's grid for a prediction) or its plane lies
/// outside a target: the placement invariant the CPU backend asserts,
/// checked here because the device trusts those records.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare(
    cf: &dyn ConvolutionFunctionSet,
    known: &KnownTables,
    block: &SampleBlock<'_>,
    range: Range<usize>,
    targets: &Targets<'_>,
    mut sumwt: Option<&mut [f64]>,
    records: &mut [SampleRecord],
    inverse_norms: Option<&mut [Complex32]>,
) -> Footprint {
    let mut footprint = Footprint::EMPTY;
    let npol = block.npol;
    let mueller = cf.mueller();
    let rule = cf.normalisation();
    let geometry = targets.geometry();
    let mut powers = [0.0_f64; MAX_TERMS];
    // The records address the adjoint's tile, or the model's grid for a
    // prediction; fixed for the dispatch, as are the Mueller routes of
    // each sign of w.
    let origin_layout = match &targets.adjoint {
        Some((layout, _)) => *layout,
        None => targets.model.expect("a prediction has model grids"),
    };
    let adjoint_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, false)));
    let forward_routes =
        [false, true].map(|w_positive| Routes::of(mueller.table(w_positive, true)));
    let mut inverse_norms = inverse_norms.map(|inverse| {
        let inverse = &mut inverse[..range.len() * npol];
        inverse.fill(if rule == KernelNormalisation::KernelSum {
            Complex32::default()
        } else {
            Complex32::new(1.0, 0.0)
        });
        inverse
    });
    // Successive samples share a kernel cell almost always (rows run by
    // baseline), so the table found for one serves the next.
    let mut last = None;
    let mode = targets.mode;
    for (local, index) in range.enumerate() {
        let record = &mut records[local];
        let placement = &block.placements[index];
        let (table, forward) = match last {
            Some((key, tables)) if key == placement.cf => tables,
            _ => {
                let tables = targets.tables(placement.cf, cf, known);
                last = Some((placement.cf, tables));
                tables
            }
        };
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
        let conjugate =
            targets.adjoint.is_some() && cf.adjoint_conjugates(placement.cf, mode, w_positive);
        let prediction_conjugate = targets.model.is_some()
            && cf.prediction_conjugates(placement.cf, prediction_w_positive);
        let predicts = targets.model.is_some() && geometry.fits(prediction, forward.half_support);
        let reach = Reach::of(
            cf,
            geometry,
            (mode, placement),
            location,
            (table.half_support, table.oversampling),
        );
        let origin = tile_origin(
            origin_layout,
            location,
            table.half_support,
            reach == Reach::Whole,
        );
        let tile = origin_layout.tile();
        // A sectioned set weighs a clipped support by the taps it keeps,
        // which the table's norms do not hold: the rare such sample reads
        // its taps from the set.
        let kept = match reach {
            Reach::Clipped { cells, .. } if cf.grid_edge() == GridEdge::Sectioned => Some(cells),
            _ => None,
        };
        let ([clip_low, clip_high], weighs) = match reach {
            Reach::Whole => ([[0; 2], tile.shape.map(tile_extent)], true),
            Reach::Clipped { cells, weighs } => {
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
        *record = SampleRecord {
            origin,
            fine: [location.ox, location.oy],
            plane,
            model_plane,
            table: table.index,
            prediction_table: forward.index,
            prediction_fine: [prediction.ox, prediction.oy],
            spectral: placement.spectral,
            flags: u32::from(w_positive)
                | (u32::from(prediction_w_positive) << 1)
                | if predicts { PREDICTS } else { 0 }
                | if conjugate { CONJUGATE_ADJOINT } else { 0 }
                | if prediction_conjugate {
                    CONJUGATE_FORWARD
                } else {
                    0
                }
                | if placement.gradient != [0.0; 2]
                    && cf.pointing_origin_shift(placement.cf, mode != Mode::Data)
                {
                    SHIFT_POINTING_ORIGIN
                } else {
                    0
                },
            gradient: placement.gradient,
            clip_low,
            clip_high,
        };
        if targets.adjoint.is_some() {
            footprint.include(record, table.half_support);
        }
        if let (Some((layout, terms)), Some(sumwt), true) =
            (&targets.adjoint, sumwt.as_deref_mut(), weighs)
        {
            let max_terms = terms
                .len()
                .max(targets.psf_terms.as_ref().map_or(0, Range::len));
            spectral_powers(&mut powers, placement.spectral, max_terms);
            let weights = block.weights_of(index);
            for &Route {
                gpol,
                vpol,
                plane: m,
            } in adjoint_routes[usize::from(w_positive)].iter()
            {
                let weight = weights[vpol];
                if weight == 0.0 {
                    continue;
                }
                let sum = match kept {
                    Some(cells) => {
                        let mut hold = CellHold::new();
                        let taps = TapUse::Grid(mode)
                            .taps(cf, placement.cf, &mut hold)
                            .expect("a sectioned set lends the taps it grids with");
                        clipped_kernel_sum(&taps, location, cells, m, conjugate)
                    }
                    None => table.norm(location, m, conjugate),
                };
                let norm = match rule {
                    KernelNormalisation::UnitSum => 1.0,
                    KernelNormalisation::RealSum => sum.re,
                    KernelNormalisation::KernelSum => sum.norm(),
                };
                let first = layout.block_index(plane as usize, gpol, 0);
                for (power, term) in powers.iter().zip(terms.clone()) {
                    sumwt[first + term] += f64::from(weight) * power * norm;
                }
                if let Some(psf_terms) = &targets.psf_terms {
                    for (power, term) in powers.iter().zip(psf_terms.clone()) {
                        sumwt[first + term] += f64::from(weight) * power * norm;
                    }
                }
            }
        }
        if rule != KernelNormalisation::KernelSum {
            continue;
        }
        if let Some(inverse) = inverse_norms.as_deref_mut() {
            let inverse = &mut inverse[local * npol..(local + 1) * npol];
            let mut norms = [Complex64::default(); MAX_POLS];
            // The gather takes the adjoint of the selected forward taps.
            // Their conjugation need not follow the sign used for routing.
            for &Route { vpol, plane: m, .. } in
                forward_routes[usize::from(prediction_w_positive)].iter()
            {
                norms[vpol] += forward.norm(prediction, m, !prediction_conjugate);
            }
            for (target, norm) in inverse.iter_mut().zip(&norms) {
                if *norm != Complex64::default() {
                    let reciprocal = norm.inv();
                    *target = Complex32::new(reciprocal.re as f32, reciprocal.im as f32);
                }
            }
        }
    }
    footprint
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
fn tile_extent(cells: usize) -> i32 {
    i32::try_from(cells).expect("a tile extent fits i32")
}

/// Tile-relative first tap of a support of `half` taps each side of
/// `location`, which lies inside the tile when the support is `whole`.
fn tile_origin(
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
    use super::{Footprint, SampleRecord, permutation_stride};

    #[test]
    fn fold_bounds_cover_every_clipped_tap_and_merge_sub_blocks() {
        let mut footprint = Footprint::EMPTY;
        // Negative origins and empty support occur along tile boundaries.
        let mut record = SampleRecord {
            origin: [-2, 11],
            clip_low: [0, 12],
            clip_high: [18, 19],
            ..SampleRecord::default()
        };
        footprint.include(&record, [3, 1]);
        assert_eq!(
            footprint,
            Footprint {
                low: [0, 12],
                high: [5, 14]
            }
        );
        record.origin = [11, 2];
        footprint.include(&record, [3, 1]);
        assert_eq!(
            footprint,
            Footprint {
                low: [0, 12],
                high: [5, 14]
            }
        );
        let mut second = Footprint::EMPTY;
        record.origin = [16, 1];
        record.clip_low = [0, 0];
        second.include(&record, [4, 5]);
        footprint.merge(second);
        footprint.merge(Footprint::EMPTY);
        assert_eq!(
            footprint,
            Footprint {
                low: [0, 1],
                high: [18, 14]
            }
        );
    }

    #[test]
    fn the_stride_permutes_every_dispatch_size() {
        for samples in (0..=1500).chain([4095, 4096, 10_923, 32_767, 32_768]) {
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
        for samples in [64, 100, 512, 4096, 10_923, 32_768] {
            let stride = permutation_stride(samples) as usize;
            let gap = stride.min(samples - stride);
            assert!(
                4 * gap >= samples,
                "{samples} samples: neighbouring slots only {gap} apart"
            );
        }
    }
}
