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

/// Which real combination of a conjugate cross-hand grid pair `(g, p)`
/// (`g < p`) to invert via a single `c2r` transform.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PairComponent {
    /// `0.25 * (H_g + H_p)` -> `Re(IFFT(0.5 * (G_g + G_p)))`.
    Plus,
    /// `-0.25i * (H_g - H_p)` -> `Re(IFFT(-0.5i * (G_g - G_p)))`.
    Minus,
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

    /// Cross-fold a conjugate cross-hand half-plane pair `(half_grid_g,
    /// half_grid_p)` (`g < p`, where `u < 0` samples of `g` were reflected and
    /// conjugated into `p` and vice versa) and execute one real `c2r` inverse
    /// FFT in place inside `spectrum`.
    ///
    /// - [`PairComponent::Plus`] forms `S_+(u) = 0.25 * (H_g(u) + H_p(u))`,
    ///   giving `Re(IFFT(0.5 * (G_g + G_p)))`.
    /// - [`PairComponent::Minus`] forms `S_-(u) = -0.25i * (H_g(u) - H_p(u))`,
    ///   giving `Re(IFFT(-0.5i * (G_g - G_p)))`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fold_pair_and_inverse(
        &mut self,
        half_grid_g: &[Complex<T>],
        half_grid_p: &[Complex<T>],
        halo_x: usize,
        component: PairComponent,
        spectrum: &mut [Complex<T>],
    ) -> Result<(), OperatorError> {
        let [nx, ny] = self.shape;
        let (cx, cy) = (nx / 2, ny / 2);
        let half_nx = cx + halo_x + 1;
        let spec_nx = cx + 1;
        let ny_offset = ny * half_nx;
        let halo_end = halo_x.min(cx - 1);
        let quarter = T::from_f64(0.25);
        let half = T::from_f64(0.5);
        debug_assert_eq!(half_grid_g.len(), half_nx * (ny + 1));
        debug_assert_eq!(half_grid_p.len(), half_nx * (ny + 1));
        debug_assert_eq!(spectrum.len(), ny * spec_nx);

        let combine = |hg: Complex<T>, hp: Complex<T>| match component {
            PairComponent::Plus => {
                Complex::new((hg.re + hp.re) * quarter, (hg.im + hp.im) * quarter)
            }
            PairComponent::Minus => {
                Complex::new((hg.im - hp.im) * quarter, (hp.re - hg.re) * quarter)
            }
        };
        let combine_self = |ag: Complex<T>, ap: Complex<T>| match component {
            PairComponent::Plus => Complex::new((ag.re + ap.re) * half, T::zero()),
            PairComponent::Minus => Complex::new((ag.im - ap.im) * half, T::zero()),
        };

        for uy in 0..ny {
            let y = if uy < cy { uy + cy } else { uy - cy };
            let y_conj = if y == 0 { 0 } else { ny - y };
            let dst = &mut spectrum[uy * spec_nx..][..spec_nx];
            let row_g = &half_grid_g[y * half_nx..][..half_nx];
            let row_p = &half_grid_p[y * half_nx..][..half_nx];
            let row_conj_g = &half_grid_g[y_conj * half_nx..][..half_nx];
            let row_conj_p = &half_grid_p[y_conj * half_nx..][..half_nx];

            if y == 0 {
                let wrap_g = &half_grid_g[ny_offset..ny_offset + half_nx];
                let wrap_p = &half_grid_p[ny_offset..ny_offset + half_nx];
                let at0_g = |col: usize| row_g[col] + wrap_g[col];
                let at0_p = |col: usize| row_p[col] + wrap_p[col];
                dst[0] = combine_self(at0_g(halo_x), at0_p(halo_x));
                for (offset, slot) in dst[1..=halo_end].iter_mut().enumerate() {
                    let ux = offset + 1;
                    let hg = at0_g(halo_x + ux) + at0_p(halo_x - ux).conj();
                    let hp = at0_p(halo_x + ux) + at0_g(halo_x - ux).conj();
                    *slot = combine(hg, hp);
                }
                for (slot, ux) in dst[(halo_end + 1)..cx].iter_mut().zip((halo_end + 1)..cx) {
                    *slot = combine(at0_g(halo_x + ux), at0_p(halo_x + ux));
                }
                let ag = if halo_x == cx {
                    at0_g(halo_x + cx) + at0_g(0)
                } else {
                    at0_g(halo_x + cx)
                };
                let ap = if halo_x == cx {
                    at0_p(halo_x + cx) + at0_p(0)
                } else {
                    at0_p(halo_x + cx)
                };
                dst[cx] = combine_self(ag, ap);
            } else {
                dst[0] = if y == y_conj {
                    combine_self(row_g[halo_x], row_p[halo_x])
                } else {
                    combine(
                        row_g[halo_x] + row_conj_p[halo_x].conj(),
                        row_p[halo_x] + row_conj_g[halo_x].conj(),
                    )
                };
                for ux in 1..=halo_end {
                    let hg = row_g[halo_x + ux] + row_conj_p[halo_x - ux].conj();
                    let hp = row_p[halo_x + ux] + row_conj_g[halo_x - ux].conj();
                    dst[ux] = combine(hg, hp);
                }
                if halo_end + 1 < cx {
                    for ((dst_cell, &src_g), &src_p) in dst[halo_end + 1..cx]
                        .iter_mut()
                        .zip(&row_g[halo_x + halo_end + 1..halo_x + cx])
                        .zip(&row_p[halo_x + halo_end + 1..halo_x + cx])
                    {
                        *dst_cell = combine(src_g, src_p);
                    }
                }
                let ag = if halo_x == cx {
                    row_g[halo_x + cx] + row_g[0]
                } else {
                    row_g[halo_x + cx]
                };
                let ap = if halo_x == cx {
                    row_p[halo_x + cx] + row_p[0]
                } else {
                    row_p[halo_x + cx]
                };
                dst[cx] = if y == y_conj {
                    combine_self(ag, ap)
                } else {
                    let ag_c = if halo_x == cx {
                        row_conj_g[halo_x + cx] + row_conj_g[0]
                    } else {
                        row_conj_g[halo_x + cx]
                    };
                    let ap_c = if halo_x == cx {
                        row_conj_p[halo_x + cx] + row_conj_p[0]
                    } else {
                        row_conj_p[halo_x + cx]
                    };
                    combine(ag + ap_c.conj(), ap + ag_c.conj())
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

    /// Forward transform shifted real components `(work_re, work_im)` of a
    /// conjugate cross-hand sky pair `M_g = M_re + i·M_im`, `M_p = M_re - i·M_im`
    /// via two real `r2c` FFTs, and scatter `hat_M_g`, `hat_M_p` with their
    /// conjugate-partner left halos into `(out_half_g, out_half_p)`.
    pub(crate) fn forward_pair_into_half_plane(
        &mut self,
        work_re: &mut [Complex<T>],
        work_im: &mut [Complex<T>],
        out_half_g: &mut [Complex<T>],
        out_half_p: &mut [Complex<T>],
        halo_x: usize,
    ) -> Result<(), OperatorError> {
        let [nx, ny] = self.shape;
        let (cx, cy) = (nx / 2, ny / 2);
        let half_nx = cx + halo_x + 1;
        let spec_nx = cx + 1;
        debug_assert_eq!(work_re.len(), ny * spec_nx);
        debug_assert_eq!(work_im.len(), ny * spec_nx);
        debug_assert_eq!(out_half_g.len(), half_nx * (ny + 1));
        debug_assert_eq!(out_half_p.len(), half_nx * (ny + 1));

        self.fft.forward(work_re)?;
        self.fft.forward(work_im)?;

        for y in 0..=ny {
            let y_mod = if y == ny { 0 } else { y };
            let uy = if y_mod < cy { y_mod + cy } else { y_mod - cy };
            let uy_conj = if uy == 0 { 0 } else { ny - uy };
            let re_row = &work_re[uy * spec_nx..][..spec_nx];
            let im_row = &work_im[uy * spec_nx..][..spec_nx];
            let re_conj = &work_re[uy_conj * spec_nx..][..spec_nx];
            let im_conj = &work_im[uy_conj * spec_nx..][..spec_nx];
            let dst_g = &mut out_half_g[y * half_nx..][..half_nx];
            let dst_p = &mut out_half_p[y * half_nx..][..half_nx];
            for col in 0..halo_x {
                let ux_neg = halo_x - col;
                let r = re_conj[ux_neg];
                let m = im_conj[ux_neg];
                // hat_M_g(-u) = conj(hat_M_p(+u)) = r.conj() + i * m.conj()
                // hat_M_p(-u) = conj(hat_M_g(+u)) = r.conj() - i * m.conj()
                dst_g[col] = Complex::new(r.re + m.im, m.re - r.im);
                dst_p[col] = Complex::new(r.re - m.im, -(r.im + m.re));
            }
            for ux in 0..spec_nx {
                let r = re_row[ux];
                let m = im_row[ux];
                dst_g[halo_x + ux] = Complex::new(r.re - m.im, r.im + m.re);
                dst_p[halo_x + ux] = Complex::new(r.re + m.im, r.im - m.re);
            }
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

    #[test]
    fn fold_pair_and_inverse_matches_full_complex_stokes_qu() {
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

            let mk_grid = |seed: usize, right: bool| -> Vec<Complex64> {
                (0..nx * ny)
                    .map(|i| {
                        let x = i % nx;
                        let keep = if right {
                            x >= cx - halo_x
                        } else {
                            x <= cx + halo_x
                        };
                        if keep {
                            Complex64::new(noise(seed + 2 * i), noise(seed + 2 * i + 1))
                        } else {
                            Complex64::default()
                        }
                    })
                    .collect()
            };
            // Arbitrary independent RL (g) and LR (p) grids split across +u and -u.
            let g_r = mk_grid(10_000, true);
            let g_l = mk_grid(20_000, false);
            let p_r = mk_grid(30_000, true);
            let p_l = mk_grid(40_000, false);

            let mut full_g: Vec<Complex64> = g_r.iter().zip(&g_l).map(|(r, l)| r + l).collect();
            let mut full_p: Vec<Complex64> = p_r.iter().zip(&p_l).map(|(r, l)| r + l).collect();
            let mut full_fft = PlaneFft::<f64>::new([nx, ny], false).expect("full fft");
            full_fft.transform(&mut full_g, true).expect("full ifft g");
            full_fft.transform(&mut full_p, true).expect("full ifft p");

            // Half-plane deposit: right pieces go directly to own pol; left pieces
            // reflect and conjugate into the partner pol.
            let mut half_g = vec![Complex64::default(); half_nx * (ny + 1)];
            let mut half_p = vec![Complex64::default(); half_nx * (ny + 1)];
            for y in 0..ny {
                for x in 0..nx {
                    let vg_r = g_r[y * nx + x];
                    if vg_r != Complex64::default() {
                        half_g[y * half_nx + (x - (cx - halo_x))] += vg_r;
                    }
                    let vp_r = p_r[y * nx + x];
                    if vp_r != Complex64::default() {
                        half_p[y * half_nx + (x - (cx - halo_x))] += vp_r;
                    }
                    let vg_l = g_l[y * nx + x];
                    if vg_l != Complex64::default() {
                        let (xr, yr) = (nx - x, ny - y);
                        half_p[yr * half_nx + (xr - (cx - halo_x))] += vg_l.conj();
                    }
                    let vp_l = p_l[y * nx + x];
                    if vp_l != Complex64::default() {
                        let (xr, yr) = (nx - x, ny - y);
                        half_g[yr * half_nx + (xr - (cx - halo_x))] += vp_l.conj();
                    }
                }
            }

            let mut real_fft = RealPlaneFft::<f64>::new([nx, ny], false).expect("real fft");
            let mut spectrum = vec![Complex64::default(); real_fft.spectrum_len()];
            let correction = ImageCorrection::new(vec![1.0; nx], vec![1.0; ny]);

            real_fft
                .fold_pair_and_inverse(&half_g, &half_p, halo_x, PairComponent::Plus, &mut spectrum)
                .expect("fold plus");
            let got_plus = cropped_real_image(&geometry, &correction, &spectrum, false);

            real_fft
                .fold_pair_and_inverse(
                    &half_g,
                    &half_p,
                    halo_x,
                    PairComponent::Minus,
                    &mut spectrum,
                )
                .expect("fold minus");
            let got_minus = cropped_real_image(&geometry, &correction, &spectrum, false);

            let [ix, iy] = geometry.image_origin();
            let [w, h] = geometry.image().shape;
            let mut max_plus = 0.0_f64;
            let mut max_minus = 0.0_f64;
            for y in 0..h {
                for x in 0..w {
                    let xg = full_g[(iy + y) * nx + ix + x];
                    let xp = full_p[(iy + y) * nx + ix + x];
                    let exp_q = (Complex64::new(0.5, 0.0) * xg + Complex64::new(0.5, 0.0) * xp).re;
                    let exp_u = (Complex64::new(0.0, -0.5) * xg + Complex64::new(0.0, 0.5) * xp).re;
                    max_plus = max_plus.max((got_plus[y * w + x] - exp_q).abs());
                    max_minus = max_minus.max((got_minus[y * w + x] - exp_u).abs());
                }
            }
            assert!(
                max_plus < 1e-13 && max_minus < 1e-13,
                "halo_x={halo_x}: max_plus={max_plus:.3e}, max_minus={max_minus:.3e}"
            );
        }
    }

    #[test]
    fn forward_pair_into_half_plane_matches_full_complex_fft() {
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

            let mut full_g = vec![Complex64::default(); nx * ny];
            let mut full_p = vec![Complex64::default(); nx * ny];
            let mut real_fft = RealPlaneFft::<f64>::new([nx, ny], false).expect("real fft");
            let mut work_re = vec![Complex64::default(); real_fft.spectrum_len()];
            let mut work_im = vec![Complex64::default(); real_fft.spectrum_len()];
            for y in 0..h {
                for x in 0..w {
                    let q = noise(60_000 + y * w + x);
                    let u = noise(70_000 + y * w + x);
                    full_g[(iy + y) * nx + ix + x] = Complex64::new(q, u);
                    full_p[(iy + y) * nx + ix + x] = Complex64::new(q, -u);
                    write_shifted_real([nx, ny], &mut work_re, ix + x, iy + y, q);
                    write_shifted_real([nx, ny], &mut work_im, ix + x, iy + y, u);
                }
            }

            let mut full_fft = PlaneFft::<f64>::new([nx, ny], false).expect("full fft");
            full_fft.transform(&mut full_g, false).expect("full fft g");
            full_fft.transform(&mut full_p, false).expect("full fft p");

            let mut half_g = vec![Complex64::default(); half_nx * (ny + 1)];
            let mut half_p = vec![Complex64::default(); half_nx * (ny + 1)];
            real_fft
                .forward_pair_into_half_plane(
                    &mut work_re,
                    &mut work_im,
                    &mut half_g,
                    &mut half_p,
                    halo_x,
                )
                .expect("forward pair");

            let mut max_err = 0.0_f64;
            for y in 0..=ny {
                let y_mod = if y == ny { 0 } else { y };
                for x in (cx - halo_x)..=nx {
                    let x_mod = if x == nx { 0 } else { x };
                    let idx = y * half_nx + (x - (cx - halo_x));
                    max_err = max_err
                        .max((half_g[idx] - full_g[y_mod * nx + x_mod]).norm())
                        .max((half_p[idx] - full_p[y_mod * nx + x_mod]).norm());
                }
            }
            assert!(
                max_err < 1e-13,
                "halo_x={halo_x}: forward_pair_into_half_plane max_err={max_err:.3e}"
            );
        }
    }
}
