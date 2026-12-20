// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hermitian half-plane helpers: conjugate fold, real FFT transforms and
//! sample coordinate reflection across `(nx / 2, ny / 2)`.

use casa_fft::RealFft2;
use num_complex::Complex;

use crate::accumulator::GridScalar;
use crate::convolution::ImageCorrection;
use crate::edge::CellBox;
use crate::error::OperatorError;
use crate::geometry::{CellLocation, GridGeometry};

/// Half-plane reflection of an even-symmetric sample location `(x, y, ox, oy)`
/// across `(nx / 2, ny / 2)`: `(nx - x, ny - y, 2 * fine_centre - ox, 2 * fine_centre - oy)`.
#[must_use]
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
/// for asymmetric dense kernels whose taps and pointing ramp are negated
/// explicitly.
#[must_use]
pub(crate) const fn reflect_anchor(location: CellLocation, [nx, ny]: [usize; 2]) -> CellLocation {
    CellLocation {
        x: nx as i64 - location.x,
        y: ny as i64 - location.y,
        ox: location.ox,
        oy: location.oy,
    }
}

/// Reflect a clipped half-open cell box `[[x0, x1], [y0, y1]]` under
/// `(x, y) -> (nx - x, ny - y)` to `[[nx - x1 + 1, nx - x0 + 1], [ny - y1 + 1, ny - y0 + 1]]`.
#[must_use]
pub(crate) const fn reflect_cell_box(cells: CellBox, [nx, ny]: [usize; 2]) -> CellBox {
    let nx = nx as i64;
    let ny = ny as i64;
    [
        [nx - cells[0][1] + 1, nx - cells[0][0] + 1],
        [ny - cells[1][1] + 1, ny - cells[1][0] + 1],
    ]
}

/// Anchor grid row on the half-plane after reflecting samples with `x < nx / 2`,
/// clamped to `[0, ny - 1]` for region partition ownership.
#[must_use]
pub(crate) fn half_plane_anchor_row(location: CellLocation, [nx, ny]: [usize; 2]) -> usize {
    let y = if location.x < (nx / 2) as i64 {
        ny as i64 - location.y
    } else {
        location.y
    };
    y.clamp(0, ny as i64 - 1) as usize
}

/// Reusable single-threaded centred rank-two real/Hermitian FFT over `[ny, nx]`.
pub(crate) struct RealPlaneFft<T: GridScalar> {
    fft: RealFft2<T>,
    shape: [usize; 2],
}

impl<T: GridScalar> RealPlaneFft<T> {
    /// Plan for `[nx, ny]` with even extents; matches [`crate::fft::PlaneFft`]
    /// planning policy (`measured` vs estimated).
    pub(crate) fn new(shape: [usize; 2], measured: bool) -> Result<Self, OperatorError> {
        Self::with_threads(shape, measured, 1)
    }

    /// Plan for `[nx, ny]` with even extents using `threads` native FFTW
    /// threads. Single-threaded plans share the process cache; `threads > 1`
    /// owns its plan pair until dropped.
    pub(crate) fn with_threads(
        shape: [usize; 2],
        measured: bool,
        threads: usize,
    ) -> Result<Self, OperatorError> {
        let fft = RealFft2::with_threads([shape[1], shape[0]], threads.max(1))?;
        Ok(Self {
            fft: if measured {
                fft
            } else {
                fft.with_estimated_plan()
            },
            shape,
        })
    }

    /// Number of complex elements required for `spectrum` / real workspace.
    pub(crate) fn spectrum_len(&self) -> usize {
        self.fft.storage_len()
    }

    /// Fold the conjugate-symmetric half-plane accumulator `half_grid` (covering
    /// `[nx / 2 - halo_x, nx] × [0, ny]` with Nyquist aliases at column `nx` and
    /// row `ny`) into an unshifted FFTW half-spectrum and execute the inverse c2r
    /// transform in place inside `spectrum`.
    ///
    /// At each frequency `u = (ux, uy)` relative to `(nx / 2, ny / 2)`, summing
    /// `A[cx + ux, cy + uy] + conj(A[cx - ux, cy - uy])` reconstructs
    /// `G_tot[u] + conj(G_tot[-u])`, whose unnormalized inverse transform is
    /// `2 * Re(IFFT(G_tot))`; scaling by `0.5` produces exact `Re(IFFT(G_tot))`.
    pub(crate) fn fold_and_inverse(
        &mut self,
        half_grid: &[Complex<T>],
        halo_x: usize,
        spectrum: &mut [Complex<T>],
    ) -> Result<(), OperatorError> {
        let [nx, ny] = self.shape;
        let (cx, cy) = (nx / 2, ny / 2);
        let half_nx = cx + halo_x + 1;
        let spec_nx = cx + 1;
        let ny_offset = ny * half_nx;
        let halo_end = halo_x.min(cx - 1);
        let half = T::from_f64(0.5);
        debug_assert_eq!(half_grid.len(), half_nx * (ny + 1));
        debug_assert_eq!(spectrum.len(), ny * spec_nx);

        let scale_half = |c: Complex<T>| Complex::new(c.re * half, c.im * half);

        for uy in 0..ny {
            let y = if uy < cy { uy + cy } else { uy - cy };
            let y_conj = if y == 0 { 0 } else { ny - y };
            let dst = &mut spectrum[uy * spec_nx..][..spec_nx];
            let row = &half_grid[y * half_nx..][..half_nx];
            let row_conj = &half_grid[y_conj * half_nx..][..half_nx];

            if y == 0 {
                // Row y = 0 sums both y = 0 and its Nyquist alias row y = ny.
                let wrap = &half_grid[ny_offset..ny_offset + half_nx];
                let at0 = |col: usize| row[col] + wrap[col];
                dst[0] = Complex::new(at0(halo_x).re, T::zero());
                for (offset, slot) in dst[1..=halo_end].iter_mut().enumerate() {
                    let ux = offset + 1;
                    *slot = scale_half(at0(halo_x + ux) + at0(halo_x - ux).conj());
                }
                for (slot, ux) in dst[(halo_end + 1)..cx].iter_mut().zip((halo_end + 1)..cx) {
                    *slot = scale_half(at0(halo_x + ux));
                }
                // Self-conjugate Nyquist corner at ux = cx: merge col 0 if halo_x == cx.
                let nyq = if halo_x == cx {
                    at0(halo_x + cx).re + at0(0).re
                } else {
                    at0(halo_x + cx).re
                };
                dst[cx] = Complex::new(nyq, T::zero());
            } else {
                let r_self = row[halo_x];
                let c_self = row_conj[halo_x];
                dst[0] = if y == y_conj {
                    Complex::new(r_self.re, T::zero())
                } else {
                    scale_half(r_self + c_self.conj())
                };
                for ux in 1..=halo_end {
                    dst[ux] = scale_half(row[halo_x + ux] + row_conj[halo_x - ux].conj());
                }
                if halo_end + 1 < cx {
                    for (dst_cell, &src_cell) in dst[halo_end + 1..cx]
                        .iter_mut()
                        .zip(&row[halo_x + halo_end + 1..halo_x + cx])
                    {
                        *dst_cell = scale_half(src_cell);
                    }
                }
                let r_nyq = row[halo_x + cx];
                let c_nyq = row_conj[halo_x + cx];
                dst[cx] = if halo_x == cx {
                    if y == y_conj {
                        Complex::new(row[0].re + r_nyq.re, T::zero())
                    } else {
                        scale_half(r_nyq + row[0] + (c_nyq + row_conj[0]).conj())
                    }
                } else if y == y_conj {
                    Complex::new(r_nyq.re, T::zero())
                } else {
                    scale_half(r_nyq + c_nyq.conj())
                };
            }
        }
        self.fft.inverse(spectrum)?;
        Ok(())
    }

    /// Forward transform the shifted real image in `work` and expand its
    /// Hermitian half-spectrum into the centred half-plane layout
    /// `[nx / 2 - halo_x, nx] × [0, ny]`.
    pub(crate) fn forward_into_half_plane(
        &mut self,
        work: &mut [Complex<T>],
        out_half_grid: &mut [Complex<T>],
        halo_x: usize,
    ) -> Result<(), OperatorError> {
        let [nx, ny] = self.shape;
        let (cx, cy) = (nx / 2, ny / 2);
        let half_nx = cx + halo_x + 1;
        let spec_nx = cx + 1;
        debug_assert_eq!(work.len(), ny * spec_nx);
        debug_assert_eq!(out_half_grid.len(), half_nx * (ny + 1));

        self.fft.forward(work)?;

        for y in 0..=ny {
            let y_mod = if y == ny { 0 } else { y };
            let uy = if y_mod < cy { y_mod + cy } else { y_mod - cy };
            let uy_conj = if uy == 0 { 0 } else { ny - uy };
            let spec = &work[uy * spec_nx..][..spec_nx];
            let spec_conj = &work[uy_conj * spec_nx..][..spec_nx];
            let dst = &mut out_half_grid[y * half_nx..][..half_nx];
            for (col, slot) in dst[..halo_x].iter_mut().enumerate() {
                // col covers x = cx - halo_x + col, so ux_neg = halo_x - col in 1..=halo_x.
                *slot = spec_conj[halo_x - col].conj();
            }
            dst[halo_x..halo_x + spec_nx].copy_from_slice(spec);
        }
        Ok(())
    }
}

/// Write real scalar `value` for full-grid pixel `(gx, gy)` into the
/// quadrant-shifted real FFT workspace of shape `[ny, nx]`.
#[inline]
pub(crate) fn write_shifted_real<T: GridScalar>(
    [nx, ny]: [usize; 2],
    work: &mut [Complex<T>],
    gx: usize,
    gy: usize,
    value: T,
) {
    let (cx, cy) = (nx / 2, ny / 2);
    let spec_nx = cx + 1;
    let l = if gx < cx { gx + cx } else { gx - cx };
    let m = if gy < cy { gy + cy } else { gy - cy };
    let slot = &mut work[m * spec_nx + (l >> 1)];
    if (l & 1) == 0 {
        slot.re = value;
    } else {
        slot.im = value;
    }
}

/// Apply optional `ImageCorrection` and crop the image extent from FFTW's
/// unshifted real inverse output buffer `spectrum` (`ny × (nx / 2 + 1)`
/// complex slots = `2 * (nx / 2 + 1)` real stride) into `out`.
pub(crate) fn crop_real_into_slice<T: GridScalar>(
    geometry: &GridGeometry,
    correction: &ImageCorrection,
    spectrum: &[Complex<T>],
    correct: bool,
    out: &mut [f64],
) {
    let [nx, ny] = geometry.grid_shape();
    let (cx, cy) = (nx / 2, ny / 2);
    let spec_nx = cx + 1;
    let [ix, iy] = geometry.image_origin();
    let [width, height] = geometry.image().shape;
    for y in 0..height {
        let gy = iy + y;
        let m = if gy < cy { gy + cy } else { gy - cy };
        let row = &spectrum[m * spec_nx..][..spec_nx];
        let dst = &mut out[y * width..][..width];
        for (x, slot) in dst.iter_mut().enumerate() {
            let gx = ix + x;
            let l = if gx < cx { gx + cx } else { gx - cx };
            let cell = row[l >> 1];
            let raw = if (l & 1) == 0 { cell.re } else { cell.im }.into_f64();
            let factor = if correct { correction.at(gx, gy) } else { 1.0 };
            *slot = raw * factor;
        }
    }
}

#[cfg(test)]
pub(crate) fn cropped_real_image<T: GridScalar>(
    geometry: &GridGeometry,
    correction: &ImageCorrection,
    spectrum: &[Complex<T>],
    correct: bool,
) -> Vec<f64> {
    let [width, height] = geometry.image().shape;
    let mut image = vec![0.0_f64; width * height];
    crop_real_into_slice(geometry, correction, spectrum, correct, &mut image);
    image
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::convolution::ImageCorrection;
    use crate::fft::PlaneFft;
    use crate::geometry::{GridPadding, ImageExtent, PaddingFactor};
    use num_complex::Complex64;

    fn noise(i: usize) -> f64 {
        let mixed = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (mixed >> 11) as f64 / (1_u64 << 52) as f64 - 1.0
    }

    #[test]
    fn half_plane_fold_and_inverse_matches_full_complex_ifft_real_part() {
        for (image_side, halo_x) in [(16, 3), (16, 12)] {
            let extent = ImageExtent {
                shape: [image_side, image_side],
                increment_rad: [-1e-5, 1e-5],
                reference_pixel: [image_side / 2, image_side / 2],
            };
            let geometry =
                GridGeometry::new(extent, GridPadding::CasaComposite(PaddingFactor::TCLEAN))
                    .expect("geom");
            let [nx, ny] = geometry.grid_shape();
            let halo_x = halo_x.min(nx / 2);
            let cx = nx / 2;
            let half_nx = cx + halo_x + 1;

            // Arbitrary non-Hermitian full-plane grids split into left and right pieces.
            let g_r: Vec<Complex64> = (0..nx * ny)
                .map(|i| {
                    let x = i % nx;
                    if x >= cx - halo_x {
                        Complex64::new(noise(2 * i), noise(2 * i + 1))
                    } else {
                        Complex64::default()
                    }
                })
                .collect();
            let g_l: Vec<Complex64> = (0..nx * ny)
                .map(|i| {
                    let x = i % nx;
                    if x <= cx + halo_x {
                        Complex64::new(noise(100_000 + 2 * i), noise(100_000 + 2 * i + 1))
                    } else {
                        Complex64::default()
                    }
                })
                .collect();

            let mut full: Vec<Complex64> = g_r.iter().zip(&g_l).map(|(r, l)| r + l).collect();
            let mut full_fft = PlaneFft::<f64>::new([nx, ny], false).expect("full fft");
            full_fft.transform(&mut full, true).expect("full ifft");

            let mut half_grid = vec![Complex64::default(); half_nx * (ny + 1)];
            for y in 0..ny {
                for x in 0..nx {
                    let v_r = g_r[y * nx + x];
                    if v_r != Complex64::default() {
                        half_grid[y * half_nx + (x - (cx - halo_x))] += v_r;
                    }
                    let v_l = g_l[y * nx + x];
                    if v_l != Complex64::default() {
                        let xr = nx - x;
                        let yr = ny - y;
                        half_grid[yr * half_nx + (xr - (cx - halo_x))] += v_l.conj();
                    }
                }
            }

            let mut real_fft = RealPlaneFft::<f64>::new([nx, ny], false).expect("real fft");
            let mut spectrum = vec![Complex64::default(); real_fft.spectrum_len()];
            real_fft
                .fold_and_inverse(&half_grid, halo_x, &mut spectrum)
                .expect("fold_and_inverse");
            let correction = ImageCorrection::new(vec![1.0; nx], vec![1.0; ny]);
            let cropped = cropped_real_image(&geometry, &correction, &spectrum, false);

            let [ix, iy] = geometry.image_origin();
            let [w, h] = geometry.image().shape;
            let mut max_err = 0.0_f64;
            for y in 0..h {
                for x in 0..w {
                    let expected = full[(iy + y) * nx + ix + x].re;
                    let got = cropped[y * w + x];
                    max_err = max_err.max((got - expected).abs());
                }
            }
            assert!(
                max_err < 1e-13,
                "halo_x={halo_x}: fold_and_inverse max_err={max_err:.3e}"
            );
        }
    }

    #[test]
    fn forward_into_half_plane_matches_full_complex_fft() {
        for (image_side, halo_x) in [(16, 3), (16, 12)] {
            let extent = ImageExtent {
                shape: [image_side, image_side],
                increment_rad: [-1e-5, 1e-5],
                reference_pixel: [image_side / 2, image_side / 2],
            };
            let geometry =
                GridGeometry::new(extent, GridPadding::CasaComposite(PaddingFactor::TCLEAN))
                    .expect("geom");
            let [nx, ny] = geometry.grid_shape();
            let halo_x = halo_x.min(nx / 2);
            let cx = nx / 2;
            let half_nx = cx + halo_x + 1;
            let [ix, iy] = geometry.image_origin();
            let [w, h] = geometry.image().shape;

            let mut full = vec![Complex64::default(); nx * ny];
            let mut real_fft = RealPlaneFft::<f64>::new([nx, ny], false).expect("real fft");
            let mut work = vec![Complex64::default(); real_fft.spectrum_len()];
            for y in 0..h {
                for x in 0..w {
                    let val = noise(50_000 + y * w + x);
                    full[(iy + y) * nx + ix + x] = Complex64::new(val, 0.0);
                    write_shifted_real([nx, ny], &mut work, ix + x, iy + y, val);
                }
            }

            let mut full_fft = PlaneFft::<f64>::new([nx, ny], false).expect("full fft");
            full_fft.transform(&mut full, false).expect("full fft");

            let mut half_grid = vec![Complex64::default(); half_nx * (ny + 1)];
            real_fft
                .forward_into_half_plane(&mut work, &mut half_grid, halo_x)
                .expect("forward half");

            let mut max_err = 0.0_f64;
            for y in 0..=ny {
                let y_mod = if y == ny { 0 } else { y };
                for x in (cx - halo_x)..=nx {
                    let x_mod = if x == nx { 0 } else { x };
                    let expected = full[y_mod * nx + x_mod];
                    let got = half_grid[y * half_nx + (x - (cx - halo_x))];
                    max_err = max_err.max((got - expected).norm());
                }
            }
            assert!(
                max_err < 1e-13,
                "halo_x={halo_x}: forward_into_half_plane max_err={max_err:.3e}"
            );
        }
    }
}
