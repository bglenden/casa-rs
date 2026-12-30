// SPDX-License-Identifier: LGPL-3.0-or-later
//! Improved W-stacking (`wgridder`) plan, dispatch predicate, image-domain
//! de-apodization tables, and `OwnerBytes` memory formulas.

use std::f64::consts::TAU;

use crate::accumulator::{GridPrecision, ModeSet};
use crate::geometry::GridGeometry;
use crate::operator::Basis;
use crate::polarization::PolarizationRouting;

use super::es::EsKernel;

/// Maximum UV kernel support width supported by register/threadgroup loops.
pub const MAX_W_UV: u32 = 8;
/// Maximum `w`-axis kernel support width supported by tile spans.
pub const MAX_W_W: u32 = 8;
/// Default UV tile side length in complex grid cells for zero-atomic
/// cell-owned Metal accumulation (`TILE_SIDE + MAX_W_UV = 16`, 256 threads =
/// 1 thread per padded cell in private registers).
pub const WSTACK_TILE_SIDE: u32 = 8;
/// Number of entries in the 1D `corr_w` lookup table over `[0, Δn]`.
const CORR_W_LUT_LEN: usize = 1024;
/// Default `w`-axis oversampling factor (`σ_w = 1.35`, `W_w = 6` gives
/// `N_w = 34` for 3C129 and `<= 1.5e-4` NRMS across the full image square).
const DEFAULT_SIGMA_W: f64 = 1.35;
/// Default `w`-axis kernel support width `W_w`.
const DEFAULT_W_W: u32 = 6;
/// Minimum padded grid side before `gridder='wproject'` auto-dispatches to
/// W-stacking instead of single-FFT `WPlanes`.
pub const WSTACK_MIN_GRID_SIDE: usize = 1024;
/// Minimum widefield Fresnel turn product `w_max · Δn` before `wproject`
/// auto-dispatches to W-stacking (corresponds to `WPlanes` max half-support
/// `> ~25` cells; below `4.0` turns, single-FFT `WPlanes` runs within a few
/// percent of W-stacking wall time while matching CASA `WProjectFT`'s
/// `convSampling = 4` / `1e-3`-truncated kernel behavior).
pub const WSTACK_MIN_FRESNEL_TURNS: f64 = 4.0;

/// Configuration for building a [`WStackPlan`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WStackConfig {
    /// UV gridding kernel width (`6..=8`; chosen automatically from `σ_uv`
    /// when `None`).
    pub w_uv: Option<u32>,
    /// `w`-axis oversampling factor (`σ_w > 1.0`; default `1.35`).
    pub sigma_w: f64,
    /// `w`-axis kernel width (`4..=8`; default `6`).
    pub w_w: u32,
    /// Square UV-tile side in grid cells for TG-tiled Metal accumulation.
    pub tile_side: u32,
}

impl Default for WStackConfig {
    fn default() -> Self {
        Self {
            w_uv: None,
            sigma_w: DEFAULT_SIGMA_W,
            w_w: DEFAULT_W_W,
            tile_side: WSTACK_TILE_SIDE,
        }
    }
}

/// CASA `WProjectFT` visibility `|w|` admission rule (`owp`: drops samples
/// whose quadratic plane index `nint(√(w_scale · |w|)) >= planes`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WAdmitRule {
    /// CASA `wScale = (planes - 1)² / max_uvw`.
    pub w_scale: f64,
    /// Number of configured `wprojplanes`.
    pub planes: usize,
}

impl WAdmitRule {
    /// Construct CASA's fixed-`wprojplanes` admission rule (`max_uvw = 0.25 / |Δx|`).
    #[must_use]
    pub fn fixed(increment_x_rad: f64, planes: usize) -> Self {
        let max_uvw = 0.25 / increment_x_rad.abs();
        let w_scale = if planes > 1 {
            f64::from(((planes - 1) * (planes - 1)) as f32) / max_uvw
        } else {
            0.0
        };
        Self { w_scale, planes }
    }

    /// Construct CASA `WProjectFT`'s exact admission rule matching
    /// [`crate::WPlaneCount`] (`Fixed`, `Restored`, or `Auto`).
    #[must_use]
    pub fn from_w_plane_count(geometry: &GridGeometry, count: crate::WPlaneCount) -> Self {
        let image = geometry.image();
        let [nx, ny] = image.shape;
        let dx = image.increment_rad[0].abs();
        let (planes, max_uvw) = match count {
            crate::WPlaneCount::Fixed(planes) => (planes as usize, 0.25 / dx),
            crate::WPlaneCount::Restored { planes, max_w } => (planes as usize, 1.05 * max_w),
            crate::WPlaneCount::Auto {
                min_w,
                max_w,
                rms_w,
            } => {
                let mean = 0.5 * (min_w + max_w);
                let max_uvw = if rms_w < mean || mean <= 0.0 {
                    1.05 * max_w
                } else {
                    (rms_w / mean) * 1.05 * max_w
                };
                let half_fov = dx * nx.max(ny) as f64 / 2.0;
                let planes = (max_uvw * half_fov.sin().abs()) as usize;
                (planes.max(1), max_uvw)
            }
        };
        let w_scale = if planes > 1 && max_uvw > 0.0 {
            f64::from(((planes - 1) * (planes - 1)) as f32) / max_uvw
        } else {
            0.0
        };
        Self { w_scale, planes }
    }

    /// Maximum `|w|` in wavelengths that [`Self::admits`] can accept, or
    /// `f64::INFINITY` when unbounded (`planes <= 1` or `w_scale == 0`).
    #[must_use]
    pub fn max_admitted_w(self) -> f64 {
        if self.planes <= 1 || self.w_scale <= 0.0 {
            return f64::INFINITY;
        }
        let upper = self.planes as f64 - 0.5;
        (upper * upper) / self.w_scale
    }

    /// Whether `w_lambda` is admitted under CASA `WProjectFT`'s `owp` rule.
    #[inline]
    #[must_use]
    pub fn admits(self, w_lambda: f64) -> bool {
        if self.planes <= 1 {
            return true;
        }
        ((self.w_scale * w_lambda.abs()).sqrt().round() as usize) < self.planes
    }
}

/// Complete improved W-stacking (`wgridder`) plan for one widefield domain.
///
/// Uses 3D Hermitian folding (`w < 0 -> (-u, -v, -w), V -> V*`, swapping
/// conjugate cross-hand partners) and shifted `n_mid = 0.5 · (n_min + 1)`
/// (factored out via a per-sample scalar phasor `exp(±2πi w · (n_mid - 1))`),
/// cutting the required `w`-layer count by `4×` relative to unshifted
/// `[-w_max, +w_max]` stacking.
#[derive(Clone, Debug)]
pub struct WStackPlan {
    geometry: GridGeometry,
    basis: Basis,
    polarization: PolarizationRouting,
    uv_kernel: EsKernel,
    w_kernel: EsKernel,
    /// Minimum `n(l, m) - 1 <= 0` over the image extent (typically at corners).
    n_minus_1_min: f64,
    /// `Δn = 1 - n_min >= 0`.
    delta_n: f64,
    /// Midpoint `n_mid - 1 = 0.5 · n_minus_1_min <= 0`.
    n_mid_minus_1: f64,
    /// Layer spacing `Δw = 1 / (σ_w · Δn)` in wavelengths.
    dw: f64,
    /// Coordinate of layer `0` in wavelengths (slightly negative to cover
    /// `W_w` boundary taps at `w = 0`).
    w0: f64,
    /// Total number of `w`-layers (`k = 0..n_w`).
    n_w: usize,
    /// Number of valid `i0_w` buckets (`n_w + 1 - W_w`).
    n_buckets: usize,
    /// UV tile side in complex grid cells.
    tile_side: u32,
    /// Optional CASA `WProjectFT` `|w|` admission ceiling.
    admit_rule: Option<WAdmitRule>,
    /// 1D UV de-apodization `1 / Ψ_uv(f_x)` over the image width.
    corr_x: Vec<f64>,
    /// 1D UV de-apodization `1 / Ψ_uv(f_y)` over the image height.
    corr_y: Vec<f64>,
    /// 1D `w` de-apodization LUT `1 / Ψ_w((n - n_mid) · Δw)` indexed uniformly
    /// by `(n - 1 - n_minus_1_min) / Δn ∈ [0, 1]`.
    corr_w_lut: Vec<f64>,
}

impl WStackPlan {
    /// Build a [`WStackPlan`] for `geometry`, `basis`, `polarization`, and
    /// observed folded `|w|` range `[0, max_abs_w_lambda]`.
    #[must_use]
    pub fn new(
        geometry: GridGeometry,
        basis: Basis,
        polarization: PolarizationRouting,
        max_abs_w_lambda: f64,
        admit_rule: Option<WAdmitRule>,
        config: WStackConfig,
    ) -> Self {
        let [img_nx, img_ny] = geometry.image().shape;
        let [grid_nx, grid_ny] = geometry.grid_shape();
        let sigma_x = grid_nx as f64 / img_nx.max(1) as f64;
        let sigma_y = grid_ny as f64 / img_ny.max(1) as f64;
        let sigma_uv = sigma_x.min(sigma_y).max(1.05);

        let w_uv = config
            .w_uv
            .unwrap_or(if sigma_uv >= 1.48 {
                6
            } else if sigma_uv >= 1.32 {
                7
            } else {
                8
            })
            .clamp(4, MAX_W_UV);
        let w_w = config.w_w.clamp(4, MAX_W_W);
        let sigma_w = config.sigma_w.max(1.1);

        let uv_kernel = EsKernel::optimal(sigma_uv, w_uv);
        let w_kernel = EsKernel::optimal(sigma_w, w_w);

        let n_minus_1_min = image_min_n_minus_1(&geometry);
        let delta_n = (-n_minus_1_min).max(1.0e-12);
        let n_mid_minus_1 = 0.5 * n_minus_1_min;

        let dw = 1.0 / (sigma_w * delta_n);
        let w_max = max_abs_w_lambda.max(0.0);
        // Ensure `i0_w = ceil((w - w0) / dw - W_w / 2) >= 0` for `w = 0`, and
        // `i0_w + W_w <= n_w` for `w = w_max`.
        let half_w = 0.5 * f64::from(w_w);
        let mut w0 = -(half_w - 0.5) * dw;
        let min_i0 = ((0.0 - w0) / dw - half_w).ceil() as i64;
        if min_i0 < 0 {
            w0 += (min_i0 as f64) * dw;
        }
        let max_i0 = (((w_max - w0) / dw - half_w).ceil() as i64).max(0) as usize;
        let n_w = max_i0 + w_w as usize;
        let n_buckets = max_i0 + 1;

        let [ref_x, ref_y] = geometry.image().reference_pixel;
        let corr_x: Vec<f64> = (0..img_nx)
            .map(|x| {
                let f = (x as f64 - ref_x as f64) / grid_nx as f64;
                1.0 / uv_kernel.fourier_transform(f)
            })
            .collect();
        let corr_y: Vec<f64> = (0..img_ny)
            .map(|y| {
                let f = (y as f64 - ref_y as f64) / grid_ny as f64;
                1.0 / uv_kernel.fourier_transform(f)
            })
            .collect();
        let corr_w_lut: Vec<f64> = (0..CORR_W_LUT_LEN)
            .map(|i| {
                let frac = i as f64 / (CORR_W_LUT_LEN - 1) as f64;
                // `n_sh = (n - 1) - n_mid_minus_1 ∈ [-Δn/2, +Δn/2]`.
                let n_sh = (frac - 0.5) * delta_n;
                1.0 / w_kernel.fourier_transform(n_sh * dw)
            })
            .collect();

        Self {
            geometry,
            basis,
            polarization,
            uv_kernel,
            w_kernel,
            n_minus_1_min,
            delta_n,
            n_mid_minus_1,
            dw,
            w0,
            n_w,
            n_buckets,
            tile_side: config.tile_side.max(8),
            admit_rule,
            corr_x,
            corr_y,
            corr_w_lut,
        }
    }

    /// Grid geometry.
    #[must_use]
    pub const fn geometry(&self) -> &GridGeometry {
        &self.geometry
    }

    /// Spectral basis (`Constant` or `Taylor`).
    #[must_use]
    pub const fn basis(&self) -> Basis {
        self.basis
    }

    /// Polarization routing.
    #[must_use]
    pub const fn polarization(&self) -> &PolarizationRouting {
        &self.polarization
    }

    /// 1D UV ES gridding kernel.
    #[must_use]
    pub const fn uv_kernel(&self) -> EsKernel {
        self.uv_kernel
    }

    /// 1D `w`-axis ES gridding kernel.
    #[must_use]
    pub const fn w_kernel(&self) -> EsKernel {
        self.w_kernel
    }

    /// Midpoint `n_mid - 1 <= 0` factored into per-sample scalar phasors.
    #[must_use]
    pub const fn n_mid_minus_1(&self) -> f64 {
        self.n_mid_minus_1
    }

    /// `Δn = 1 - n_min > 0`.
    #[must_use]
    pub const fn delta_n(&self) -> f64 {
        self.delta_n
    }

    /// Minimum `n(l, m) - 1 <= 0` over the image.
    #[must_use]
    pub const fn n_minus_1_min(&self) -> f64 {
        self.n_minus_1_min
    }

    /// Layer spacing `Δw` in wavelengths.
    #[must_use]
    pub const fn dw(&self) -> f64 {
        self.dw
    }

    /// Coordinate of layer 0 in wavelengths.
    #[must_use]
    pub const fn w0(&self) -> f64 {
        self.w0
    }

    /// Number of `w`-layers (`0..n_w`).
    #[must_use]
    pub const fn n_w(&self) -> usize {
        self.n_w
    }

    /// Number of `i0_w` sample buckets (`n_w + 1 - W_w`).
    #[must_use]
    pub const fn n_buckets(&self) -> usize {
        self.n_buckets
    }

    /// Square UV-tile side in grid cells.
    #[must_use]
    pub const fn tile_side(&self) -> u32 {
        self.tile_side
    }

    /// Number of UV tiles along `[x, y]`.
    #[must_use]
    pub const fn tile_grid_dims(&self) -> [usize; 2] {
        let [nx, ny] = self.geometry.grid_shape();
        let ts = self.tile_side as usize;
        [nx.div_ceil(ts), ny.div_ceil(ts)]
    }

    /// `w` coordinate in wavelengths of layer `k`.
    #[inline]
    #[must_use]
    pub fn layer_w(&self, k: usize) -> f64 {
        self.w0 + (k as f64) * self.dw
    }

    /// Whether `w_lambda` is admitted under the CASA `wproject` rule.
    #[inline]
    #[must_use]
    pub fn admits(&self, w_lambda: f64) -> bool {
        self.admit_rule.is_none_or(|rule| rule.admits(w_lambda))
    }

    /// Whether a sample at `(u, v, w)` wavelengths is finite, admitted by
    /// [`Self::admits`], and falls inside the padded grid's UV support margin
    /// after 3D Hermitian folding (`w < 0 -> (-u, -v, -w)`).
    #[inline]
    #[must_use]
    pub fn accepts_uvw(&self, u: f64, v: f64, w: f64) -> bool {
        if !(u.is_finite() && v.is_finite() && w.is_finite()) || !self.admits(w) {
            return false;
        }
        let (fu, fv) = if w < 0.0 { (-u, -v) } else { (u, v) };
        let [nx, ny] = self.geometry.grid_shape();
        let scale = self.geometry.scale();
        let margin = 0.5 * f64::from(self.uv_kernel.width) + 1.0;
        let gx = fu * scale[0] + (nx / 2) as f64;
        let gy = fv * scale[1] + (ny / 2) as f64;
        gx >= margin && gx < nx as f64 - margin && gy >= margin && gy < ny as f64 - margin
    }

    /// Convert folded `w_abs >= 0` (wavelengths) to continuous layer coordinate
    /// `(w_abs - w0) / dw` and starting bucket index `i0_w ∈ 0..n_buckets`.
    #[inline]
    #[must_use]
    pub fn w_layer_and_bucket(&self, w_abs: f64) -> (f64, usize) {
        let w_coord = (w_abs - self.w0) / self.dw;
        let i0 = (w_coord - 0.5 * f64::from(self.w_kernel.width)).ceil() as i64;
        let bucket = i0.clamp(0, (self.n_buckets - 1) as i64) as usize;
        (w_coord, bucket)
    }

    /// Image-domain UV de-apodization along `x` (`len == image.shape[0]`).
    #[must_use]
    pub fn corr_x(&self) -> &[f64] {
        &self.corr_x
    }

    /// Image-domain UV de-apodization along `y` (`len == image.shape[1]`).
    #[must_use]
    pub fn corr_y(&self) -> &[f64] {
        &self.corr_y
    }

    /// 1D `w` de-apodization LUT over `[0, Δn]`.
    #[must_use]
    pub fn corr_w_lut(&self) -> &[f64] {
        &self.corr_w_lut
    }

    /// Compute shifted direction cosine `n(l, m) - 1 - n_mid_minus_1` and
    /// total de-apodization factor `corr_x[x] * corr_y[y] * corr_w(n_sh)` for
    /// image pixel `(x, y)`.
    #[inline]
    #[must_use]
    pub fn pixel_n_shifted_and_corr(&self, x: usize, y: usize) -> (f64, f64) {
        let image = self.geometry.image();
        let l = (x as f64 - image.reference_pixel[0] as f64) * image.increment_rad[0];
        let m = (y as f64 - image.reference_pixel[1] as f64) * image.increment_rad[1];
        let r_sq = (l * l + m * m).min(0.999_999);
        let nm1 = (1.0 - r_sq).sqrt() - 1.0;
        let n_sh = nm1 - self.n_mid_minus_1;
        let corr_w = self.lookup_corr_w(nm1);
        (n_sh, self.corr_x[x] * self.corr_y[y] * corr_w)
    }

    /// Linearly interpolate `1 / Ψ_w` from `corr_w_lut` at `nm1 = n(l,m) - 1`.
    #[inline]
    #[must_use]
    pub fn lookup_corr_w(&self, nm1: f64) -> f64 {
        let u = ((nm1 - self.n_minus_1_min) / self.delta_n).clamp(0.0, 1.0)
            * ((CORR_W_LUT_LEN - 1) as f64);
        let idx = (u as usize).min(CORR_W_LUT_LEN - 2);
        let frac = u - idx as f64;
        self.corr_w_lut[idx] * (1.0 - frac) + self.corr_w_lut[idx + 1] * frac
    }

    /// Scalar forward shift phasor `exp(+2πi · w_abs · (n_mid - 1))`.
    #[inline]
    #[must_use]
    pub fn shift_phasor(&self, w_abs: f64) -> num_complex::Complex64 {
        let angle = TAU * w_abs * self.n_mid_minus_1;
        let (s, c) = angle.sin_cos();
        num_complex::Complex64::new(c, s)
    }

    /// Bytes of one `w`-layer's active grids, pixel geometry, FFT scratch, and
    /// output image accumulators for `modes` at `precision` (CPU path).
    #[must_use]
    pub fn cpu_layer_bytes(&self, modes: ModeSet, precision: GridPrecision) -> u64 {
        let grid_cells = self.geometry.cells() as u64;
        let [img_nx, img_ny] = self.geometry.image().shape;
        let img_cells = (img_nx * img_ny) as u64;
        let gpols = self.polarization.grid_pols() as u64;
        let req_pols = self.polarization.requested().len() as u64;
        let data_terms = if modes.data {
            self.basis.data_terms() as u64
        } else {
            0
        };
        let psf_terms = if modes.psf {
            self.basis.psf_terms() as u64
        } else {
            0
        };
        let total_terms = data_terms.saturating_add(psf_terms);
        let complex_bytes: u64 = match precision {
            GridPrecision::F32 => 8,
            GridPrecision::F64 => 16,
        };
        let pixel_geom = 2_u64
            .saturating_mul(img_cells)
            .saturating_mul(size_of::<f64>() as u64);
        let fft_scratch = if total_terms > 0 {
            grid_cells.saturating_mul(complex_bytes)
        } else {
            0
        };
        let layer_grid = total_terms
            .saturating_mul(gpols)
            .saturating_mul(grid_cells)
            .saturating_mul(complex_bytes);
        let sky_accum = total_terms
            .saturating_mul(gpols)
            .saturating_mul(img_cells)
            .saturating_mul(size_of::<num_complex::Complex64>() as u64);
        let out_images = total_terms
            .saturating_mul(req_pols)
            .saturating_mul(img_cells)
            .saturating_mul(size_of::<f32>() as u64);
        // `layer_grids` and FFT scratch drop before `finalize_normal_images` allocates `out_images`.
        let adjoint_peak =
            sky_accum.saturating_add(layer_grid.saturating_add(fft_scratch).max(out_images));
        let forward_peak = if data_terms > 0 {
            data_terms
                .saturating_mul(gpols)
                .saturating_mul(
                    img_cells
                        .saturating_mul(size_of::<num_complex::Complex64>() as u64)
                        .saturating_add(grid_cells.saturating_mul(complex_bytes)),
                )
                .saturating_add(grid_cells.saturating_mul(complex_bytes))
        } else {
            0
        };
        let planning = crate::grid_planning_bytes(self.geometry.cells());
        pixel_geom
            .saturating_add(adjoint_peak.max(forward_peak))
            .saturating_add(planning)
    }

    /// Bytes of the per-sample prediction vector `predicted[n_samples * gpols]`
    /// held during Pass A (Forward) + Pass B (Residual) of a residual pass.
    #[must_use]
    pub fn predicted_bytes(&self, n_samples: usize) -> u64 {
        (n_samples as u64)
            .saturating_mul(self.polarization.grid_pols() as u64)
            .saturating_mul(size_of::<num_complex::Complex32>() as u64)
    }

    /// Bytes of the 1D image de-apodization tables retained in [`Self`].
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        ((self.corr_x.capacity() + self.corr_y.capacity() + self.corr_w_lut.capacity())
            * size_of::<f64>()) as u64
    }
}

/// Minimum `n(l, m) - 1 = √(1 − l² − m²) − 1 <= 0` over all four corners of
/// `geometry`'s image extent.
#[must_use]
pub fn image_min_n_minus_1(geometry: &GridGeometry) -> f64 {
    let image = geometry.image();
    let [nx, ny] = image.shape;
    let [rx, ry] = image.reference_pixel;
    let [dx, dy] = image.increment_rad;
    let mut min_nm1 = 0.0_f64;
    for x in [0_usize, nx.saturating_sub(1)] {
        let l = (x as f64 - rx as f64) * dx;
        for y in [0_usize, ny.saturating_sub(1)] {
            let m = (y as f64 - ry as f64) * dy;
            let r_sq = (l * l + m * m).min(0.999_999);
            min_nm1 = min_nm1.min((1.0 - r_sq).sqrt() - 1.0);
        }
    }
    min_nm1
}

/// Decide whether a `gridder='wproject'` domain should execute through improved
/// W-stacking (`wgridder`) instead of single-FFT `WPlanes`.
///
/// Selects W-stacking only for genuine widefield single-domain `Constant` /
/// `Taylor` runs with Hermitian-closed polarization routing where `WPlanes`'
/// Fresnel support exceeds `~25` cells (`grid_side >= 1024 && w_max · Δn > 4.0`),
/// leaving moderate-`w` runs (matching CASA `WProjectFT`'s `convSampling = 4`
/// / `1e-3`-truncated kernels at near-parity wall time) and small-grid `T0`/`T1`
/// tests on exact `WPlanes`.
#[must_use]
pub fn should_use_wstack(
    geometry: &GridGeometry,
    basis: Basis,
    polarization: &PolarizationRouting,
    w_planes: Option<usize>,
    w_max_lambda_estimate: f64,
    single_domain: bool,
) -> bool {
    if !single_domain || w_planes == Some(1) {
        return false;
    }
    if !matches!(basis, Basis::Constant | Basis::Taylor { .. }) {
        return false;
    }
    if polarization.conj_partner().is_none() {
        return false;
    }
    let [gx, gy] = geometry.grid_shape();
    if gx.max(gy) < WSTACK_MIN_GRID_SIDE {
        return false;
    }
    let delta_n = -image_min_n_minus_1(geometry);
    w_max_lambda_estimate.abs() * delta_n > WSTACK_MIN_FRESNEL_TURNS
}
