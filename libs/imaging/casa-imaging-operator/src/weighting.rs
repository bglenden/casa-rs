// SPDX-License-Identifier: LGPL-3.0-or-later
//! Global visibility weighting: natural and radial weights, and uniform,
//! superuniform and Briggs (normalized, absolute and bandwidth-tapered)
//! density weights, with an optional Gaussian taper, pinned to CASA
//! (`VisImagingWeight`, `BriggsCubeWeightor`).

use crate::error::OperatorError;
use crate::sample::{Placement, SampleBlock};

/// Gaussian uv taper in baseline half-widths at half maximum.
pub type Taper = casa_imaging_model::UvTaper;

pub use casa_imaging_model::DensityFieldKeys;

/// Which CASA cell arithmetic a density grid uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DensityCellRule {
    /// `VisImagingWeight`: single-precision coordinates truncated toward
    /// zero, `v` not mirrored.
    Standard,
    /// `BriggsCubeWeightor`: rounded coordinates of the negated `u` and `v`,
    /// built in double and looked up in single precision.
    Cube,
}

/// A sample's density-cell coordinates in wavelengths, rounded the way CASA
/// forms them before it picks a density cell (`VisImagingWeight::weightUniform`
/// and its accumulation loop, `BriggsCubeWeightor::getWeightUniform`):
/// `Float f = ν/c`, then `Float u = uvw_u·f` and `Float v = uvw_v·f`. At
/// large image sizes one single-precision ulp is a visible fraction of a
/// cell, so the rounding order decides which cell a boundary sample uses.
/// Gridding and the uv taper keep the double coordinates of the
/// [`Placement`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DensityUv {
    /// u in wavelengths.
    pub u: f32,
    /// v in wavelengths.
    pub v: f32,
    /// CASA's `Float f = ν/c`, in wavelengths per metre.
    pub wavelengths_per_m: f32,
    /// The baseline's u and v in metres.
    pub uv_m: [f64; 2],
}

impl DensityUv {
    /// CASA's single-precision coordinates of baseline `uvw_m` at
    /// `frequency_hz`.
    #[must_use]
    pub fn casa(uvw_m: [f64; 3], frequency_hz: f64) -> Self {
        let per_m = (frequency_hz / SPEED_OF_LIGHT_M_PER_S) as f32;
        let wavelengths_per_m = f64::from(per_m);
        Self {
            u: (uvw_m[0] * wavelengths_per_m) as f32,
            v: (uvw_m[1] * wavelengths_per_m) as f32,
            wavelengths_per_m: per_m,
            uv_m: [uvw_m[0], uvw_m[1]],
        }
    }

    /// The uv distance in wavelengths that CASA's radial weighting scales a
    /// weight by (`VisImagingWeight::weightRadial`):
    /// `f·sqrt(square(u) + square(v))`, the metre coordinates in double and
    /// `f` the single-precision `ν/c`.
    #[must_use]
    pub fn radial_distance(self) -> f64 {
        let [u, v] = self.uv_m;
        f64::from(self.wavelengths_per_m) * (u * u + v * v).sqrt()
    }
}

/// CASA `C::c`.
pub(crate) const SPEED_OF_LIGHT_M_PER_S: f64 = 299_792_458.0;

/// Shape of a density grid: image-sized cells per plane.
#[derive(Clone, Debug, PartialEq)]
pub struct DensityGridShape {
    /// Cells along u (the image width).
    pub width: usize,
    /// Cells along v (the image height).
    pub height: usize,
    /// Density planes of one generation: 1 for a continuum density; for a
    /// per-channel generation the output channel count plus `padding` on
    /// each side. A per-field generation holds them for each of its
    /// [`Self::fields`] ([`Self::total_planes`]).
    pub planes: usize,
    /// Per-channel generation: density planes on each side of the output
    /// axis (CASA `BriggsCubeWeightor::estimateSwingChanPad`), so native
    /// channels just beyond the image still find their own plane. 0 for a
    /// global generation.
    pub padding: u32,
    /// Half-width `b` of the box of `(2b + 1)²` cells about its own that
    /// each sample adds to: CASA `superuniform`'s `uBox = vBox`
    /// (`VisImagingWeight`) and a cube density's `superUniformBox`
    /// (`BriggsCubeWeightor`), both from `npixels`. 0 adds to one cell.
    pub box_half_width: usize,
    /// Signed cell increments `[Δx, Δy]` in radians: the image's, or for
    /// a square `npixels` grid CASA's `(n·Δ)/n` (`SynthesisImagerVi2::weight`).
    pub increment_rad: [f64; 2],
    /// Cell arithmetic.
    pub rule: DensityCellRule,
    /// A per-field generation (tclean's `mosweight`: the `multiField` of
    /// `VisImagingWeight` on [`DensityCellRule::Standard`] cells and of
    /// `BriggsCubeWeightor` on [`DensityCellRule::Cube`] cells): each field
    /// key has the [`Self::planes`] after those of the keys before it,
    /// gridded from its samples alone, each plane with its own Briggs
    /// factors, and a sample reads its own field's planes. `None` when one
    /// generation covers every field.
    pub fields: Option<DensityFieldKeys>,
}

impl DensityGridShape {
    /// Density planes over every field: [`Self::planes`] for each of
    /// [`Self::fields`], or [`Self::planes`] without them.
    #[must_use]
    pub fn total_planes(&self) -> usize {
        match &self.fields {
            Some(fields) => self.planes * fields.count(),
            None => self.planes,
        }
    }

    /// Cells over every plane.
    #[must_use]
    pub fn cells(&self) -> usize {
        self.width * self.height * self.total_planes()
    }

    /// Bytes a [`DensityGrid`] of this shape holds: an `f64` per cell and a
    /// weight sum per plane, over every field's planes. A weighting
    /// generation keeps its grid for the whole run, so a per-field cube
    /// density (`mosweight`) holds every field's `f64` cube at once,
    /// `8·(nx·ny + 1)·F·(C + 2·padding)` bytes for `F` selected fields and
    /// `C` channels, where CASA holds one field's `Float` cube at a time
    /// (`BriggsCubeWeightor::fillImgWeightCol`): 20 fields of 480 channels
    /// at 800² hold about 50 GB, which admission refuses on most hosts
    /// (#1085).
    #[must_use]
    pub fn bytes(&self) -> u64 {
        ((self.cells() + self.total_planes()) * size_of::<f64>()) as u64
    }

    /// The cell increment CASA gives `VisImagingWeight` for a uniform or
    /// Briggs density of `cells` cells along an image axis of increment
    /// `increment_rad`: `SynthesisImagerVi2::weight` forms the field of view
    /// `cells·Δ` and divides it by `cells` again, in double, whether `cells`
    /// is `npixels` or the image's own size.
    #[must_use]
    pub fn visimagingweight_increment(cells: usize, increment_rad: f64) -> f64 {
        (cells as f64 * increment_rad) / cells as f64
    }

    /// This shape for a single field (`fields: None`), used when weighing a
    /// per-field cube density one field at a time (#1085).
    #[must_use]
    pub fn single_field(&self) -> Self {
        Self {
            fields: None,
            ..self.clone()
        }
    }

    /// The density plane a sample on plane `plane` of one generation, from
    /// field key `field`, grids into and reads: under a per-field generation
    /// `plane` of its field's planes (`None` for a field without densities
    /// or past the planes), a continuum density's one plane whatever `plane`
    /// is; else
    /// `plane`, which `plane_of` resolves.
    #[must_use]
    pub fn density_plane(&self, plane: u32, field: u32) -> Option<u32> {
        let Some(fields) = &self.fields else {
            return Some(plane);
        };
        let index = fields.index_of(field)?;
        let plane = if self.planes == 1 { 0 } else { plane };
        let planes = u32::try_from(self.planes).ok()?;
        if plane >= planes {
            return None;
        }
        index.checked_mul(planes)?.checked_add(plane)
    }

    /// Density plane of a placement: plane 0 for a global generation.
    fn plane_of(&self, placement_plane: u32) -> Option<usize> {
        let planes = self.total_planes();
        if planes == 1 {
            Some(0)
        } else {
            let plane = placement_plane as usize;
            (plane < planes).then_some(plane)
        }
    }

    /// CASA's integer cell origin `[nx/2, ny/2]` (`uorigin_p`, `vorigin_p`;
    /// `GridFT`'s `offset_p` likewise): integer division, so an odd size
    /// puts the origin on the lower of the two middle cells.
    fn origin(&self) -> [usize; 2] {
        [self.width / 2, self.height / 2]
    }

    /// CASA's `Float` cell scales `uscale_p = nx·Δx`, `vscale_p = ny·Δy`,
    /// each rounded once from the double product
    /// (`VisImagingWeight::VisImagingWeight`, `BriggsCubeWeightor::init`).
    fn scale(&self) -> [f32; 2] {
        [
            (self.width as f64 * self.increment_rad[0]) as f32,
            (self.height as f64 * self.increment_rad[1]) as f32,
        ]
    }

    /// The first cell of the box a density placement adds to, the
    /// `(2b + 1)²` cells about its own cell, when the whole box is accepted
    /// (`VisImagingWeight`: `(ucell − uBox) > 0 && (ucell + uBox) < nx`, and
    /// likewise in v; `GridFT`'s `onmygrid` likewise keeps a sample only
    /// when its whole support lies on the grid). Standard placements carry
    /// [`DensityUv`] coordinates; cube placements carry the double
    /// coordinates CASA grids its weight density with (`GridFT::put`'s
    /// `locuvw`: `nint(scale·u + offset + 1)` in Fortran indexing, of the
    /// `u` and `v` that `FTMachine::negateUV` negated).
    fn build_box(&self, plane: usize, u: f64, v: f64) -> Option<usize> {
        let [x, y] = match self.rule {
            DensityCellRule::Standard => self.standard_xy(u as f32, v as f32),
            DensityCellRule::Cube => {
                let [origin_x, origin_y] = self.origin().map(|origin| origin as f64);
                let x = (-u * self.width as f64 * self.increment_rad[0] + origin_x + 1.0).round()
                    as isize
                    - 1;
                let y = (-v * self.height as f64 * self.increment_rad[1] + origin_y + 1.0).round()
                    as isize
                    - 1;
                [x, y]
            }
        };
        let half = isize::try_from(self.box_half_width).unwrap_or(isize::MAX);
        self.cell_index(plane, x.saturating_add(half), y.saturating_add(half))?;
        self.cell_index(plane, x.saturating_sub(half), y.saturating_sub(half))
    }

    /// The share of a sample's weight each cell of its box takes.
    /// `VisImagingWeight` adds the whole weight to every cell of the box;
    /// `BriggsCubeWeightor` grids through `GridFT` with a convolution
    /// function of ones over the box, which `sectggridd` divides by its sum
    /// `(2b + 1)²`.
    fn box_share(&self) -> f64 {
        match self.rule {
            DensityCellRule::Standard => 1.0,
            DensityCellRule::Cube => {
                let side = (2 * self.box_half_width + 1) as f64;
                1.0 / (side * side)
            }
        }
    }

    /// The cell a lookup reads: `BriggsCubeWeightor::getWeightUniform`
    /// rounds `uscale·u + uorigin` in `Float` with `u = −uvw_u·f` and
    /// `v = −uvw_v·f`, as its grid was built. Evaluated in a mirrored
    /// orientation, an interior cell differs only at an exact `Float` tie
    /// (`k + ½`), where rounding half away from zero is not mirror-symmetric;
    /// and on an odd width the accepted cells `0 < x < width` are not
    /// mirror-symmetric about the origin `width / 2`, so the outermost
    /// column would be read where CASA reads none, or the reverse.
    fn lookup_cell(&self, plane: usize, uv: DensityUv) -> Option<usize> {
        match self.rule {
            DensityCellRule::Standard => self.standard_cell(plane, uv.u, uv.v),
            DensityCellRule::Cube => {
                let [scale_x, scale_y] = self.scale();
                let [origin_x, origin_y] = self.origin().map(|origin| origin as f32);
                let x = (scale_x * -uv.u + origin_x).round();
                let y = (scale_y * -uv.v + origin_y).round();
                self.cell_index(plane, x as isize, y as isize)
            }
        }
    }

    /// `VisImagingWeight`'s cell.
    fn standard_cell(&self, plane: usize, u: f32, v: f32) -> Option<usize> {
        let [x, y] = self.standard_xy(u, v);
        self.cell_index(plane, x, y)
    }

    /// `VisImagingWeight`: `Int(uscale·u + uorigin)` in `Float`, truncated
    /// toward zero.
    fn standard_xy(&self, u: f32, v: f32) -> [isize; 2] {
        let [scale_x, scale_y] = self.scale();
        let [origin_x, origin_y] = self.origin().map(|origin| origin as f32);
        [
            (scale_x * u + origin_x) as isize,
            (scale_y * v + origin_y) as isize,
        ]
    }

    /// CASA accepts `0 < cell < extent` only.
    fn cell_index(&self, plane: usize, x: isize, y: isize) -> Option<usize> {
        if x <= 0 || y <= 0 || x >= self.width as isize || y >= self.height as isize {
            return None;
        }
        Some((plane * self.height + y as usize) * self.width + x as usize)
    }
}

/// Gridded weight density per plane, the input to uniform and Briggs
/// weights.
#[derive(Clone, Debug, PartialEq)]
pub struct DensityGrid {
    shape: DensityGridShape,
    cells: Vec<f64>,
    sum_weights: Vec<f64>,
    observed_max_abs_w_lambda: Option<f64>,
}

impl DensityGrid {
    /// An empty grid of `shape`, ready to [`DensityGrid::accumulate`] blocks.
    #[must_use]
    pub fn new(shape: DensityGridShape) -> Self {
        Self {
            cells: vec![0.0; shape.cells()],
            sum_weights: vec![0.0; shape.total_planes()],
            shape,
            observed_max_abs_w_lambda: None,
        }
    }

    /// Zero every cell and plane weight sum so this grid's allocation can be
    /// reused for another field's cube density (#1085).
    pub fn clear(&mut self) {
        self.cells.fill(0.0);
        self.sum_weights.fill(0.0);
        self.observed_max_abs_w_lambda = None;
    }

    /// Add one block of density samples.
    ///
    /// Blocks carry one polarization whose weight is CASA's unpolarized input
    /// weight; each sample adds its weight's box share
    /// ([`DensityGridShape::box_half_width`]) to every cell of the box about
    /// its cell and of the box about the conjugate cell, each when that whole
    /// box lies inside the grid (CASA tests the two independently), and its
    /// weight once to the plane's weight sum when its own box does.
    pub fn accumulate(&mut self, block: &SampleBlock<'_>) {
        assert_eq!(block.npol, 1, "density blocks carry one unpolarized weight");
        let share = self.shape.box_share();
        let side = 2 * self.shape.box_half_width + 1;
        for (placement, weight) in block.placements.iter().zip(block.weights) {
            if *weight <= 0.0 {
                continue;
            }
            let Some(plane) = self.shape.plane_of(placement.plane) else {
                continue;
            };
            let w_abs = placement.w.abs();
            if w_abs.is_finite() {
                self.observed_max_abs_w_lambda =
                    Some(self.observed_max_abs_w_lambda.unwrap_or(0.0).max(w_abs));
            }
            let weight = f64::from(*weight);
            let primary = self.shape.build_box(plane, placement.u, placement.v);
            let conjugate = self.shape.build_box(plane, -placement.u, -placement.v);
            for first in primary.into_iter().chain(conjugate) {
                // CASA's loops: v outer, u inner.
                for row in 0..side {
                    let start = first + row * self.shape.width;
                    for cell in &mut self.cells[start..start + side] {
                        *cell += weight * share;
                    }
                }
            }
            if primary.is_some() {
                self.sum_weights[plane] += weight;
            }
        }
    }

    /// The shape.
    #[must_use]
    pub const fn shape(&self) -> &DensityGridShape {
        &self.shape
    }

    /// Every cell, plane-major then `[y][x]`.
    #[must_use]
    pub fn cells(&self) -> &[f64] {
        &self.cells
    }

    /// Cells of one plane.
    #[must_use]
    pub fn plane(&self, plane: usize) -> &[f64] {
        let cells = self.shape.width * self.shape.height;
        &self.cells[plane * cells..(plane + 1) * cells]
    }

    /// Input weight summed once per sample whose own box lies inside the
    /// grid, per plane.
    #[must_use]
    pub fn sum_weights(&self) -> &[f64] {
        &self.sum_weights
    }

    /// Maximum `|w|` in wavelengths observed across accumulated unflagged
    /// samples, or `None` if no visibility blocks were accumulated (e.g. from
    /// a saved density plane).
    #[must_use]
    pub const fn observed_max_abs_w_lambda(&self) -> Option<f64> {
        self.observed_max_abs_w_lambda
    }

    /// Density at the lookup cell of `uv` on `plane`; `None` outside the
    /// grid.
    #[must_use]
    pub fn lookup(&self, plane: usize, uv: DensityUv) -> Option<f64> {
        self.shape
            .lookup_cell(plane, uv)
            .map(|cell| self.cells[cell])
    }

    /// Briggs factors `f² = (5·10^{−robust})² / (Σd² / Σd)` per plane, with
    /// `Σd` the density sum (standard) or twice the input weight sum (cube),
    /// and `d² = 1` (`rmode = "norm"`). A cube plane with no input weight
    /// sum uses `f² = 1` and `d² = 0`, as in `BriggsCubeWeightor`.
    #[must_use]
    pub fn robust_factors(&self, robust: f64) -> RobustFactors {
        self.robust_factors_parallel(robust, 1)
    }

    /// As [`Self::robust_factors`], evaluating independent planes across up to
    /// `workers` threads when the grid has enough planes and cells to amortise
    /// scoped-thread launch.
    #[must_use]
    pub fn robust_factors_parallel(&self, robust: f64, workers: usize) -> RobustFactors {
        let total_planes = self.shape.total_planes();
        let cells = self.shape.width * self.shape.height;
        let numerator = (5.0 * 10_f64.powf(-robust)).powi(2);
        let rule = self.shape.rule;
        let threads = if workers > 1 && total_planes >= 4 && self.cells.len() >= 65_536 {
            workers.min(total_planes)
        } else {
            1
        };
        let f2 = if threads <= 1 {
            (0..total_planes)
                .map(|plane| {
                    robust_factor_plane(
                        &self.cells[plane * cells..(plane + 1) * cells],
                        self.sum_weights[plane],
                        rule,
                        numerator,
                    )
                })
                .collect()
        } else {
            let mut f2 = vec![0.0; total_planes];
            let chunk_planes = total_planes.div_ceil(threads);
            std::thread::scope(|scope| {
                let mut rest = f2.as_mut_slice();
                let mut start = 0;
                let mut handles = Vec::with_capacity(threads - 1);
                while !rest.is_empty() {
                    let take = chunk_planes.min(rest.len());
                    let (chunk, tail) = rest.split_at_mut(take);
                    let chunk_start = start;
                    start += take;
                    rest = tail;
                    let mut compute = move || {
                        for (offset, slot) in chunk.iter_mut().enumerate() {
                            let plane = chunk_start + offset;
                            *slot = robust_factor_plane(
                                &self.cells[plane * cells..(plane + 1) * cells],
                                self.sum_weights[plane],
                                rule,
                                numerator,
                            );
                        }
                    };
                    if rest.is_empty() {
                        compute();
                    } else {
                        handles.push(scope.spawn(compute));
                    }
                }
                for handle in handles {
                    handle
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
                }
            });
            f2
        };
        RobustFactors {
            robust,
            f2,
            d2: 1.0,
            cube_zero_sum: rule == DensityCellRule::Cube,
        }
    }

    /// Absolute Briggs factors (CASA `briggsabs`, `rmode = "abs"`):
    /// `f² = robust²` and `d² = 2·noise²` on every plane, each held in
    /// `Float` (`VisImagingWeight`'s `f2_p` and `d2_p`; `BriggsCubeWeightor`
    /// likewise).
    #[must_use]
    pub fn absolute_factors(&self, robust: f64, noise_jy: f64) -> RobustFactors {
        let f2 = f64::from((robust * robust) as f32);
        RobustFactors {
            robust,
            f2: vec![f2; self.shape.total_planes()],
            d2: f64::from((2.0 * (noise_jy * noise_jy)) as f32),
            cube_zero_sum: false,
        }
    }
}

/// CASA's Briggs factors for one robustness, with `f²` and `d²` applied
/// per plane so that a sample whose cell has density `D` weighs
/// `w / (D·f² + d²)`.
#[derive(Clone, Debug, PartialEq)]
pub struct RobustFactors {
    robust: f64,
    f2: Vec<f64>,
    d2: f64,
    cube_zero_sum: bool,
}

impl RobustFactors {
    /// The robustness parameter.
    #[must_use]
    pub const fn robust(&self) -> f64 {
        self.robust
    }

    /// `f²` of `plane`.
    #[must_use]
    pub fn factor(&self, plane: usize) -> f64 {
        self.f2[plane]
    }

    /// The regular `d²` offset, 1 for normalized Briggs or `2·noise²` for
    /// absolute Briggs. Use [`Self::offset_for_weight_sum`] for a specific
    /// density plane.
    #[must_use]
    pub const fn offset(&self) -> f64 {
        self.d2
    }

    /// The effective `d²` offset of a density plane. Pass its input weight
    /// sum from [`DensityGrid::sum_weights`].
    #[must_use]
    pub fn offset_for_weight_sum(&self, sum_weight: f64) -> f64 {
        if self.cube_zero_sum && sum_weight <= 0.0 {
            0.0
        } else {
            self.offset()
        }
    }
}

/// The density grid of every block from `source` (see
/// [`DensityGrid::accumulate`]).
pub fn build_density_grid<'a>(
    source: impl Iterator<Item = SampleBlock<'a>>,
    shape: DensityGridShape,
) -> DensityGrid {
    let mut grid = DensityGrid::new(shape);
    for block in source {
        grid.accumulate(&block);
    }
    grid
}

/// CASA `briggsbwtaper` (CAS-13021): the fractional bandwidth
/// `2(ν_last − ν_first)/(ν_last + ν_first)` of the image's spectral axis,
/// which turns each sample's uv distance in cells into a divisor of the
/// Briggs density term so every cube channel is weighted as if its uv
/// coverage had the continuum's radial smearing.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BandwidthTaper {
    fractional_bandwidth: f64,
}

impl BandwidthTaper {
    /// From the first and last channel centres of the image's spectral axis
    /// (`SynthesisImagerVi2::weight`); the two must be finite, positive and
    /// distinct.
    pub fn from_frequency_range(first_hz: f64, last_hz: f64) -> Result<Self, OperatorError> {
        let low = first_hz.min(last_hz);
        let high = first_hz.max(last_hz);
        if !(low.is_finite() && high.is_finite()) || low <= 0.0 || high <= low {
            return Err(OperatorError::Weighting {
                reason: "the bandwidth taper needs two distinct positive frequencies",
            });
        }
        Ok(Self {
            fractional_bandwidth: 2.0 * (high - low) / (high + low),
        })
    }

    /// `2(ν_last − ν_first)/(ν_last + ν_first)`.
    #[must_use]
    pub const fn fractional_bandwidth(self) -> f64 {
        self.fractional_bandwidth
    }

    /// CASA `uvDistanceFactor`: `n + 0.5`, or `(4 − n)/(4 − 2n)` when that is
    /// below 1.5, with `n` the fractional bandwidth times the sample's
    /// distance from the uv origin in grid cells.
    fn uv_distance_factor(self, shape: &DensityGridShape, u: f64, v: f64) -> f64 {
        let u_cells = u * shape.width as f64 * shape.increment_rad[0];
        let v_cells = v * shape.height as f64 * shape.increment_rad[1];
        let cells = self.fractional_bandwidth * u_cells.hypot(v_cells);
        let factor = cells + 0.5;
        if factor < 1.5 {
            (4.0 - cells) / (4.0 - 2.0 * cells)
        } else {
            factor
        }
    }
}

/// The imaging-weight rule of one run.
#[derive(Clone, Debug, PartialEq)]
pub enum WeightingGeneration {
    /// Input weight, optionally tapered.
    Natural {
        /// Gaussian uv taper.
        taper: Option<Taper>,
    },
    /// Input weight times the sample's uv distance in wavelengths
    /// ([`DensityUv::radial_distance`], CASA `radial`), optionally tapered.
    Radial {
        /// Gaussian uv taper.
        taper: Option<Taper>,
    },
    /// Uniform (`robust` absent), Briggs, absolute Briggs or Briggs
    /// bandwidth-taper density weighting.
    Density {
        /// Gridded weight density.
        grid: DensityGrid,
        /// Briggs factors; `None` for uniform weighting.
        robust: Option<RobustFactors>,
        /// CASA `briggsbwtaper`; needs `robust`.
        bandwidth: Option<BandwidthTaper>,
        /// Gaussian uv taper.
        taper: Option<Taper>,
    },
    /// Per-(row, native channel) cube imaging weights evaluated in field order
    /// from one field's density cube at a time (#1085), read via
    /// [`crate::WeightSlots::StoredCube`].
    StoredCube,
}

impl WeightingGeneration {
    /// Restore one global CASA density plane in x-fastest order and the
    /// exact saved denominator coefficients, including uniform (1, 0).
    ///
    /// # Errors
    /// Refuses mismatched dimensions, nonfinite or negative weights and
    /// invalid coefficients.
    pub fn from_saved_density(
        shape: DensityGridShape,
        pixels: &[f32],
        f2: f64,
        d2: f64,
    ) -> Result<Self, OperatorError> {
        if shape.total_planes() != 1
            || pixels.len() != shape.cells()
            || pixels.iter().any(|v| !v.is_finite() || *v < 0.0)
            || !f2.is_finite()
            || !d2.is_finite()
            || f2 < 0.0
            || d2 < 0.0
            || (f2 == 0.0 && d2 == 0.0)
        {
            return Err(OperatorError::Weighting {
                reason: "invalid saved density plane",
            });
        }
        let mut grid = DensityGrid::new(shape);
        for (dest, src) in grid.cells.iter_mut().zip(pixels) {
            *dest = f64::from(*src);
        }
        grid.sum_weights[0] = grid.cells.iter().sum();
        Ok(Self::Density {
            grid,
            robust: Some(RobustFactors {
                robust: 0.0,
                f2: vec![f2],
                d2,
                cube_zero_sum: false,
            }),
            bandwidth: None,
            taper: None,
        })
    }

    /// Uniform, Briggs or Briggs bandwidth-taper weighting over `grid`.
    pub fn density(
        grid: DensityGrid,
        robust: Option<f64>,
        bandwidth: Option<BandwidthTaper>,
        taper: Option<Taper>,
    ) -> Result<Self, OperatorError> {
        Self::density_parallel(grid, robust, bandwidth, taper, 1)
    }

    /// As [`Self::density`], computing per-plane Briggs factors on up to
    /// `workers` threads.
    pub fn density_parallel(
        grid: DensityGrid,
        robust: Option<f64>,
        bandwidth: Option<BandwidthTaper>,
        taper: Option<Taper>,
        workers: usize,
    ) -> Result<Self, OperatorError> {
        let robust = match robust {
            Some(robust) if !robust.is_finite() => {
                return Err(OperatorError::Weighting {
                    reason: "robustness is not finite",
                });
            }
            Some(robust) => Some(grid.robust_factors_parallel(robust, workers)),
            None => None,
        };
        if bandwidth.is_some() && robust.is_none() {
            return Err(OperatorError::Weighting {
                reason: "the bandwidth taper is a Briggs mode and needs a robustness",
            });
        }
        Ok(Self::Density {
            grid,
            robust,
            bandwidth,
            taper,
        })
    }

    /// CASA `briggsabs` over `grid`: `w / (D·robust² + 2·noise²)`
    /// ([`DensityGrid::absolute_factors`]). Refused when both terms vanish,
    /// as `SynthesisImagerVi2::weight` refuses `robust = 0` with `noise = 0`.
    pub fn absolute_density(
        grid: DensityGrid,
        robust: f64,
        noise_jy: f64,
        taper: Option<Taper>,
    ) -> Result<Self, OperatorError> {
        if !(robust.is_finite() && noise_jy.is_finite()) {
            return Err(OperatorError::Weighting {
                reason: "absolute Briggs robustness and noise must be finite",
            });
        }
        let factors = grid.absolute_factors(robust, noise_jy);
        if factors.d2 == 0.0 && factors.f2.iter().all(|f2| *f2 == 0.0) {
            return Err(OperatorError::Weighting {
                reason: "absolute Briggs with robust and noise both zero divides by zero",
            });
        }
        Ok(Self::Density {
            grid,
            robust: Some(factors),
            bandwidth: None,
            taper,
        })
    }

    /// Maximum `|w|` in wavelengths observed while building this weighting
    /// generation's density grid, or `None` when no density traversal occurred.
    #[must_use]
    pub const fn observed_max_abs_w_lambda(&self) -> Option<f64> {
        match self {
            Self::Density { grid, .. } => grid.observed_max_abs_w_lambda(),
            Self::Natural { .. } | Self::Radial { .. } | Self::StoredCube => None,
        }
    }

    /// Take back the underlying [`DensityGrid`] so its allocation can be
    /// reused for the next field (#1085).
    #[must_use]
    pub fn into_density_grid(self) -> Option<DensityGrid> {
        match self {
            Self::Density { grid, .. } => Some(grid),
            Self::Natural { .. } | Self::Radial { .. } | Self::StoredCube => None,
        }
    }

    /// The padding of a per-channel density generation (CASA
    /// `BriggsCubeWeightor`), whose output samples take the nearest native
    /// channel's weight; `None` when native weights are interpolated
    /// linearly (`VisImagingWeight`) or read from [`Self::StoredCube`].
    pub(crate) fn cube_padding(&self) -> Option<u32> {
        match self {
            Self::Density { grid, .. } if grid.shape.rule == DensityCellRule::Cube => {
                Some(grid.shape.padding)
            }
            Self::Natural { .. }
            | Self::Radial { .. }
            | Self::Density { .. }
            | Self::StoredCube => None,
        }
    }

    /// The density plane a sample on plane `plane` of one generation (its
    /// output plane, or a per-channel generation's padded density channel)
    /// from field key `field` reads ([`DensityGridShape::density_plane`]);
    /// `plane` for a weighting without a density.
    #[must_use]
    pub fn density_plane(&self, plane: u32, field: u32) -> Option<u32> {
        match self {
            Self::Density { grid, .. } => grid.shape.density_plane(plane, field),
            Self::Natural { .. } | Self::Radial { .. } | Self::StoredCube => Some(plane),
        }
    }

    /// Imaging weight of one placement from its unpolarized input weight;
    /// `density_uv` picks the density cell on the density plane
    /// `placement.plane` (ignored by a global generation; one of a field's
    /// planes for a per-field one, [`Self::density_plane`]) and gives radial
    /// weighting its uv distance. Pure; CASA's cell rules live in
    /// [`DensityGrid::lookup`].
    #[must_use]
    pub fn imaging_weight(
        &self,
        placement: &Placement,
        density_uv: DensityUv,
        input_weight: f32,
    ) -> f32 {
        if input_weight <= 0.0 {
            return 0.0;
        }
        let input = f64::from(input_weight);
        let (weighted, taper) = match self {
            Self::Natural { taper } => (input, *taper),
            Self::Radial { taper } => (density_uv.radial_distance() * input, *taper),
            Self::StoredCube => return 0.0,
            Self::Density {
                grid,
                robust,
                bandwidth,
                taper,
            } => {
                let Some(plane) = grid.shape.plane_of(placement.plane) else {
                    return 0.0;
                };
                // CASA weighs a sample whose density cell is empty or off
                // the grid at zero, under uniform and Briggs alike
                // (`VisImagingWeight::weightUniform` requires `a_gwt > 0`;
                // `BriggsCubeWeightor::getWeightUniform` likewise).
                let Some(density) = grid
                    .lookup(plane, density_uv)
                    .filter(|density| *density > 0.0)
                else {
                    return 0.0;
                };
                let weighted = match robust {
                    None => input / density,
                    Some(factors) => {
                        let distance = bandwidth.map_or(1.0, |bandwidth| {
                            bandwidth.uv_distance_factor(&grid.shape, placement.u, placement.v)
                        });
                        input
                            / (density * factors.factor(plane) / distance
                                + factors.offset_for_weight_sum(grid.sum_weights[plane]))
                    }
                };
                (weighted, *taper)
            }
        };
        (weighted * gaussian_taper(taper, placement.u, placement.v)) as f32
    }
}

/// CASA `VisImagingWeight::filter`: an elliptical Gaussian in the uv plane.
fn gaussian_taper(taper: Option<Taper>, u: f64, v: f64) -> f64 {
    let Some(taper) = taper else {
        return 1.0;
    };
    let sine = taper.position_angle_rad().sin();
    let cosine = taper.position_angle_rad().cos();
    let rotated_u = sine * u + cosine * v;
    let rotated_v = -cosine * u + sine * v;
    let major = std::f64::consts::LN_2 / taper.major_lambda().powi(2);
    let minor = std::f64::consts::LN_2 / taper.minor_lambda().powi(2);
    (-major * rotated_u.powi(2) - minor * rotated_v.powi(2)).exp()
}

/// Briggs `f²` factor for one density plane.
fn robust_factor_plane(
    density: &[f64],
    sum_weight: f64,
    rule: DensityCellRule,
    numerator: f64,
) -> f64 {
    let (square_sum, sum) = match rule {
        DensityCellRule::Standard => density.iter().fold((0.0_f64, 0.0_f64), |(sq, s), &value| {
            (sq + value * value, s + value)
        }),
        DensityCellRule::Cube => (
            density.iter().map(|value| value * value).sum::<f64>(),
            2.0 * sum_weight,
        ),
    };
    if sum > 0.0 && square_sum > 0.0 {
        numerator / (square_sum / sum)
    } else if rule == DensityCellRule::Cube && sum <= 0.0 {
        1.0
    } else {
        0.0
    }
}
