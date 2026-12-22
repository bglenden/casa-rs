// SPDX-License-Identifier: LGPL-3.0-or-later
//! Isolated rank-5 SVD moment-gridding decomposition of CASA's `101×7`
//! prolate-spheroidal table and separable even/odd post-convolution operator.
//!
//! Each visibility sample at anchor `(x0, y0)` with fine offsets `(ox, oy)`
//! accumulates `25` (`5×5`) mode weights into plane-major moment grids
//! `M[(r * 5 + s)][y0][x0]`, instead of `49` (`7×7`) taps. Once per grid,
//! [`SpheroidalSvd::post_convolve_2d`] applies the exact separable `1D`
//! basis filters (`7` taps per axis, exploiting even/odd symmetry) to recover
//! the `49`-tap gridded plane within `~2.4e-4` 2D nRMS after `1/grdsf(nu)`
//! gridding correction (well inside `0.001`).
//!
//! This module is cleanly additive and is not wired into the default backend.

use num_complex::Complex32;

use crate::spheroidal::{SPHEROIDAL_OVERSAMPLING, SPHEROIDAL_SUPPORT, build_rows};

const ROWS: usize = SPHEROIDAL_OVERSAMPLING as usize + 1;
const TAPS: usize = SPHEROIDAL_SUPPORT as usize;
const HALF_SUPPORT: usize = TAPS / 2;

/// Retained rank of the 1D Spheroidal SVD decomposition.
pub const SPHEROIDAL_SVD_RANK: usize = 5;
/// Number of 2D moment-grid planes (`SPHEROIDAL_SVD_RANK² = 25`).
pub const SPHEROIDAL_SVD_MODES: usize = SPHEROIDAL_SVD_RANK * SPHEROIDAL_SVD_RANK;
/// Number of Eckart–Young truncated 2D moment-grid planes (`M = 21`).
pub const SPHEROIDAL_SVD_EY21_MODES: usize = 21;

/// Exact descending Eckart–Young ordering of the 21 retained `(y_mode, x_mode)`
/// pairs (`(r, c)` with `σ_r · σ_c` ranked stably across `0..5 × 0..5`), dropping
/// the 4 corner pairs `(4, 2), (3, 4), (4, 3), (4, 4)` (`2D nRMS = 3.05e-4`
/// after `1/grdsf(nu)`).
pub const EY21_MODES: [(usize, usize); SPHEROIDAL_SVD_EY21_MODES] = [
    (0, 0),
    (0, 1),
    (1, 0),
    (1, 1),
    (0, 2),
    (2, 0),
    (1, 2),
    (2, 1),
    (0, 3),
    (3, 0),
    (2, 2),
    (1, 3),
    (3, 1),
    (0, 4),
    (4, 0),
    (2, 3),
    (3, 2),
    (1, 4),
    (4, 1),
    (3, 3),
    (2, 4),
];

const fn full25_plane_map() -> [[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK] {
    let mut map = [[None; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK];
    let mut r = 0;
    while r < SPHEROIDAL_SVD_RANK {
        let mut c = 0;
        while c < SPHEROIDAL_SVD_RANK {
            map[r][c] = Some(r * SPHEROIDAL_SVD_RANK + c);
            c += 1;
        }
        r += 1;
    }
    map
}

const fn ey21_plane_map() -> [[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK] {
    let mut map = [[None; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK];
    let mut m = 0;
    while m < SPHEROIDAL_SVD_EY21_MODES {
        let (r, c) = EY21_MODES[m];
        map[r][c] = Some(m);
        m += 1;
    }
    map
}

const FULL25_MAP: [[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK] = full25_plane_map();
const EY21_MAP: [[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK] = ey21_plane_map();

/// Rank-5 SVD factorization `C ≈ A · Bᵀ` of CASA's `101×7` Spheroidal table.
///
/// `mode_weights[o][r] = σ_r · U[o][r]` supplies the per-sample weights for
/// fine offset `o ∈ 0..=100`, `u_f64`/`u_f32` expose the raw orthonormal left
/// singular vectors `U[o][r]`, and `basis_taps[r][t] = V[t][r]` supplies the
/// orthonormal 7-tap post-convolution basis vectors (`t = Δ + 3 ∈ 0..7`).
#[derive(Clone, Debug)]
pub struct SpheroidalSvd {
    singular_values: [f64; TAPS],
    u_f64: Box<[[f64; SPHEROIDAL_SVD_RANK]; ROWS]>,
    u_f32: Box<[[f32; SPHEROIDAL_SVD_RANK]; ROWS]>,
    mode_weights_f64: Box<[[f64; SPHEROIDAL_SVD_RANK]; ROWS]>,
    mode_weights: Box<[[f32; SPHEROIDAL_SVD_RANK]; ROWS]>,
    basis_taps_f64: [[f64; TAPS]; SPHEROIDAL_SVD_RANK],
    basis_taps: [[f32; TAPS]; SPHEROIDAL_SVD_RANK],
}

impl SpheroidalSvd {
    /// Compute the exact rank-5 SVD of CASA's `101×7` Spheroidal table using
    /// one-sided Jacobi rotations in `f64` (preserving full precision on the
    /// smallest singular values without squaring the condition number).
    #[must_use]
    pub fn compute() -> Self {
        let rows = build_rows();
        let mut a = [[0.0_f64; TAPS]; ROWS];
        for (o, src) in rows.as_chunks::<TAPS>().0.iter().enumerate() {
            for t in 0..TAPS {
                a[o][t] = f64::from(src[t]);
            }
        }
        let (u, sigma, v) = jacobi_svd_tall(&mut a);
        let mut u_f64 = Box::new([[0.0_f64; SPHEROIDAL_SVD_RANK]; ROWS]);
        let mut u_f32 = Box::new([[0.0_f32; SPHEROIDAL_SVD_RANK]; ROWS]);
        let mut mode_weights_f64 = Box::new([[0.0_f64; SPHEROIDAL_SVD_RANK]; ROWS]);
        let mut mode_weights = Box::new([[0.0_f32; SPHEROIDAL_SVD_RANK]; ROWS]);
        let mut basis_taps_f64 = [[0.0_f64; TAPS]; SPHEROIDAL_SVD_RANK];
        let mut basis_taps = [[0.0_f32; TAPS]; SPHEROIDAL_SVD_RANK];
        for r in 0..SPHEROIDAL_SVD_RANK {
            for o in 0..ROWS {
                let ur = u[o][r];
                let wr = sigma[r] * ur;
                u_f64[o][r] = ur;
                u_f32[o][r] = ur as f32;
                mode_weights_f64[o][r] = wr;
                mode_weights[o][r] = wr as f32;
            }
            for t in 0..TAPS {
                basis_taps_f64[r][t] = v[t][r];
                basis_taps[r][t] = v[t][r] as f32;
            }
        }
        Self {
            singular_values: sigma,
            u_f64,
            u_f32,
            mode_weights_f64,
            mode_weights,
            basis_taps_f64,
            basis_taps,
        }
    }

    /// All 7 singular values of CASA's `101×7` Spheroidal table in descending order.
    #[must_use]
    pub const fn singular_values(&self) -> [f64; TAPS] {
        self.singular_values
    }

    /// Orthonormal left singular table `U[o][r]` in `f64` for `o ∈ 0..=100`.
    #[must_use]
    pub fn u_f64(&self) -> &[[f64; SPHEROIDAL_SVD_RANK]; ROWS] {
        &self.u_f64
    }

    /// Orthonormal left singular table `U[o][r]` in `f32` for `o ∈ 0..=100`.
    #[must_use]
    pub fn u_f32(&self) -> &[[f32; SPHEROIDAL_SVD_RANK]; ROWS] {
        &self.u_f32
    }

    /// Sample-side mode weights `A[o][r] = σ_r · U[o][r]` in `f64` for `o ∈ 0..=100`.
    #[must_use]
    pub fn mode_weights_f64(&self) -> &[[f64; SPHEROIDAL_SVD_RANK]; ROWS] {
        &self.mode_weights_f64
    }

    /// Sample-side mode weights `A[o][r] = σ_r · U[o][r]` for `o ∈ 0..=100`.
    #[must_use]
    pub fn mode_weights(&self) -> &[[f32; SPHEROIDAL_SVD_RANK]; ROWS] {
        &self.mode_weights
    }

    /// Grid-side orthonormal 7-tap basis filters `B[r][t] = V[t][r]` in `f64`.
    #[must_use]
    pub const fn basis_taps_f64(&self) -> &[[f64; TAPS]; SPHEROIDAL_SVD_RANK] {
        &self.basis_taps_f64
    }

    /// Grid-side orthonormal 7-tap basis filters `B[r][t] = V[t][r]`.
    #[must_use]
    pub const fn basis_taps(&self) -> &[[f32; TAPS]; SPHEROIDAL_SVD_RANK] {
        &self.basis_taps
    }

    /// Outer-product 2D mode weights `A[oy][r] · A[ox][s]` ordered `[r * 5 + s]`.
    #[must_use]
    pub fn mode_weights_2d(&self, ox: usize, oy: usize) -> [f32; SPHEROIDAL_SVD_MODES] {
        let wx = self.mode_weights[ox];
        let wy = self.mode_weights[oy];
        let mut out = [0.0_f32; SPHEROIDAL_SVD_MODES];
        for r in 0..SPHEROIDAL_SVD_RANK {
            let yw = wy[r];
            for s in 0..SPHEROIDAL_SVD_RANK {
                out[r * SPHEROIDAL_SVD_RANK + s] = yw * wx[s];
            }
        }
        out
    }

    /// Outer-product 2D mode weights `A[oy][r] · A[ox][c]` ordered by [`EY21_MODES`].
    #[must_use]
    pub fn mode_weights_ey21(&self, ox: usize, oy: usize) -> [f32; SPHEROIDAL_SVD_EY21_MODES] {
        let wx = self.mode_weights[ox];
        let wy = self.mode_weights[oy];
        let mut out = [0.0_f32; SPHEROIDAL_SVD_EY21_MODES];
        for (m, &(r, c)) in EY21_MODES.iter().enumerate() {
            out[m] = wy[r] * wx[c];
        }
        out
    }

    /// Apply the 1D rank-5 post-convolution operator to plane-major 1D moment
    /// buffers `modes` of shape `[5][len]`, writing `out` of length `len`.
    ///
    /// Samples outside `0..len` are treated as zero (`GridEdge::Whole` leaves
    /// a 3-cell empty border around every placed anchor).
    ///
    /// # Panics
    ///
    /// Panics if `modes.len() != SPHEROIDAL_SVD_RANK * out.len()`.
    pub fn post_convolve_1d(&self, modes: &[Complex32], out: &mut [Complex32]) {
        let len = out.len();
        assert_eq!(
            modes.len(),
            SPHEROIDAL_SVD_RANK * len,
            "1D moment buffer must hold 5 planes of length {len}"
        );
        out.fill(Complex32::default());
        convolve_1d_row(&self.basis_taps, modes, len, out);
    }

    /// Apply the exact separable 2D rank-5 post-convolution operator to
    /// plane-major moment grids `modes` of shape `[25][ny][nx]`, writing the
    /// reconstructed grid `out` of shape `[ny][nx]`.
    ///
    /// Uses a rolling 7-row L2-resident scratch buffer of shape `[5][7][nx]`
    /// and exploits even/odd symmetry of the 5 basis vectors so `modes` is
    /// read once and `out` is written once with zero full-grid temporaries.
    ///
    /// # Panics
    ///
    /// Panics if `modes.len() != 25 * nx * ny` or `out.len() != nx * ny`.
    pub fn post_convolve_2d(
        &self,
        modes: &[Complex32],
        [nx, ny]: [usize; 2],
        out: &mut [Complex32],
    ) {
        self.post_convolve_2d_mapped(modes, SPHEROIDAL_SVD_MODES, &FULL25_MAP, [nx, ny], out);
    }

    /// Apply the exact separable 2D post-convolution operator to plane-major
    /// Eckart–Young `M = 21` moment grids `modes` of shape `[21][ny][nx]`
    /// ordered by [`EY21_MODES`], writing the reconstructed grid `out` of
    /// shape `[ny][nx]`.
    ///
    /// Uses a rolling 7-row L2-resident scratch buffer `[5][7][nx]`, skips the
    /// 4 dropped corner pairs, and accelerates interior rows with NEON on
    /// AArch64 (scalar fallback elsewhere).
    ///
    /// # Panics
    ///
    /// Panics if `modes.len() != 21 * nx * ny` or `out.len() != nx * ny`.
    pub fn post_convolve_2d_m21(
        &self,
        modes: &[Complex32],
        [nx, ny]: [usize; 2],
        out: &mut [Complex32],
    ) {
        self.post_convolve_2d_mapped(modes, SPHEROIDAL_SVD_EY21_MODES, &EY21_MAP, [nx, ny], out);
    }

    fn post_convolve_2d_mapped(
        &self,
        modes: &[Complex32],
        nmodes: usize,
        map: &[[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK],
        [nx, ny]: [usize; 2],
        out: &mut [Complex32],
    ) {
        let plane = nx * ny;
        assert_eq!(
            modes.len(),
            nmodes * plane,
            "2D moment buffer must hold {nmodes} planes of {nx}×{ny}"
        );
        assert_eq!(out.len(), plane, "output grid must have {nx}×{ny} cells");
        if plane == 0 {
            return;
        }
        // Extract each basis filter's even/odd folded coefficients once:
        // modes 0, 2, 4 are even; modes 1, 3 are odd.
        let taps = &self.basis_taps;
        let is_odd = basis_is_odd(taps);
        let mut ring = vec![Complex32::default(); SPHEROIDAL_SVD_RANK * TAPS * nx];
        // Pre-fill rows 0..min(HALF_SUPPORT, ny) into the ring buffer.
        let prefill = HALF_SUPPORT.min(ny);
        for y in 0..prefill {
            fill_ring_row(taps, &is_odd, modes, map, (nx, plane, y), &mut ring);
        }
        for y in 0..ny {
            let load_y = y + HALF_SUPPORT;
            if load_y < ny {
                fill_ring_row(taps, &is_odd, modes, map, (nx, plane, load_y), &mut ring);
            }
            let dst = &mut out[y * nx..(y + 1) * nx];
            fold_y_row(taps, &is_odd, &ring, (nx, ny, y), dst);
        }
    }
}

/// Canonical parity per retained basis vector (`true` when odd-symmetric).
fn basis_is_odd(taps: &[[f32; TAPS]; SPHEROIDAL_SVD_RANK]) -> [bool; SPHEROIDAL_SVD_RANK] {
    let mut odd = [false; SPHEROIDAL_SVD_RANK];
    for r in 0..SPHEROIDAL_SVD_RANK {
        let sym_err = (taps[r][0] - taps[r][TAPS - 1]).abs()
            + (taps[r][1] - taps[r][TAPS - 2]).abs()
            + (taps[r][2] - taps[r][TAPS - 3]).abs();
        let anti_err = (taps[r][0] + taps[r][TAPS - 1]).abs()
            + (taps[r][1] + taps[r][TAPS - 2]).abs()
            + (taps[r][2] + taps[r][TAPS - 3]).abs();
        odd[r] = anti_err < sym_err;
    }
    odd
}

/// Compute `T_r[y][x] = Σ_s Σ_{dx=-3..3} b[s][dx+3] · M[map[r][s]][y][x-dx]` for
/// all 5 `r` planes of row `y` into slot `y % 7` of `ring`.
fn fill_ring_row(
    taps: &[[f32; TAPS]; SPHEROIDAL_SVD_RANK],
    is_odd: &[bool; SPHEROIDAL_SVD_RANK],
    modes: &[Complex32],
    map: &[[Option<usize>; SPHEROIDAL_SVD_RANK]; SPHEROIDAL_SVD_RANK],
    (nx, plane, y): (usize, usize, usize),
    ring: &mut [Complex32],
) {
    let slot = y % TAPS;
    let y_off = y * nx;
    for (r, row_map) in map.iter().enumerate() {
        let dst_off = (r * TAPS + slot) * nx;
        let dst = &mut ring[dst_off..dst_off + nx];
        dst.fill(Complex32::default());
        for (s, maybe_plane) in row_map.iter().enumerate() {
            let Some(m) = *maybe_plane else {
                continue;
            };
            let base = m * plane + y_off;
            let src = &modes[base..base + nx];
            accumulate_1d_mode(&taps[s], is_odd[s], src, dst);
        }
    }
}

/// Accumulate `Σ_{dx=-3..3} b[dx+3] · src[x-dx]` into `dst[x]` exploiting
/// even/odd symmetry across interior `x ∈ 3..nx-3` (NEON 2-complex/step on AArch64).
fn accumulate_1d_mode(b: &[f32; TAPS], odd: bool, src: &[Complex32], dst: &mut [Complex32]) {
    let len = dst.len();
    if len == 0 {
        return;
    }
    let (b0, b1, b2, b3) = (b[0], b[1], b[2], b[3]);
    let edge_left = HALF_SUPPORT.min(len);
    for (x, out) in dst[..edge_left].iter_mut().enumerate() {
        *out += convolve_1d_edge(b, src, x, len);
    }
    if len > 2 * HALF_SUPPORT {
        let end = len - HALF_SUPPORT;
        let mut x = HALF_SUPPORT;
        #[cfg(target_arch = "aarch64")]
        {
            use std::arch::aarch64::{vaddq_f32, vld1q_f32, vmlaq_n_f32, vst1q_f32, vsubq_f32};
            let simd_end = HALF_SUPPORT + ((end - HALF_SUPPORT) & !1);
            let sp = src.as_ptr().cast::<f32>();
            let dp = dst.as_mut_ptr().cast::<f32>();
            // SAFETY: NEON is mandatory on AArch64; `Complex32` is `#[repr(C)]` two `f32`s.
            // For `x` in `HALF_SUPPORT..simd_end` stepping by 2, `(x - 3)..=(x + 4)` stays
            // within `0..len` because `simd_end <= len - 3`, so `(simd_end - 2) + 4 <= len - 1`.
            unsafe {
                if odd {
                    while x < simd_end {
                        let o = x * 2;
                        let mut acc = vld1q_f32(dp.add(o));
                        let d1 = vsubq_f32(vld1q_f32(sp.add(o + 2)), vld1q_f32(sp.add(o - 2)));
                        let d2 = vsubq_f32(vld1q_f32(sp.add(o + 4)), vld1q_f32(sp.add(o - 4)));
                        let d3 = vsubq_f32(vld1q_f32(sp.add(o + 6)), vld1q_f32(sp.add(o - 6)));
                        acc = vmlaq_n_f32(acc, d1, b2);
                        acc = vmlaq_n_f32(acc, d2, b1);
                        acc = vmlaq_n_f32(acc, d3, b0);
                        vst1q_f32(dp.add(o), acc);
                        x += 2;
                    }
                } else {
                    while x < simd_end {
                        let o = x * 2;
                        let mut acc = vld1q_f32(dp.add(o));
                        let s0 = vld1q_f32(sp.add(o));
                        let s1 = vaddq_f32(vld1q_f32(sp.add(o - 2)), vld1q_f32(sp.add(o + 2)));
                        let s2 = vaddq_f32(vld1q_f32(sp.add(o - 4)), vld1q_f32(sp.add(o + 4)));
                        let s3 = vaddq_f32(vld1q_f32(sp.add(o - 6)), vld1q_f32(sp.add(o + 6)));
                        acc = vmlaq_n_f32(acc, s0, b3);
                        acc = vmlaq_n_f32(acc, s1, b2);
                        acc = vmlaq_n_f32(acc, s2, b1);
                        acc = vmlaq_n_f32(acc, s3, b0);
                        vst1q_f32(dp.add(o), acc);
                        x += 2;
                    }
                }
            }
        }
        if odd {
            for ix in x..end {
                let d1 = src[ix + 1] - src[ix - 1];
                let d2 = src[ix + 2] - src[ix - 2];
                let d3 = src[ix + 3] - src[ix - 3];
                dst[ix].re += b2 * d1.re + b1 * d2.re + b0 * d3.re;
                dst[ix].im += b2 * d1.im + b1 * d2.im + b0 * d3.im;
            }
        } else {
            for ix in x..end {
                let s0 = src[ix];
                let s1 = src[ix - 1] + src[ix + 1];
                let s2 = src[ix - 2] + src[ix + 2];
                let s3 = src[ix - 3] + src[ix + 3];
                dst[ix].re += b3 * s0.re + b2 * s1.re + b1 * s2.re + b0 * s3.re;
                dst[ix].im += b3 * s0.im + b2 * s1.im + b1 * s2.im + b0 * s3.im;
            }
        }
        let edge_right = end.max(edge_left);
        for (offset, out) in dst[edge_right..].iter_mut().enumerate() {
            *out += convolve_1d_edge(b, src, edge_right + offset, len);
        }
    } else if len > edge_left {
        for (offset, out) in dst[edge_left..].iter_mut().enumerate() {
            *out += convolve_1d_edge(b, src, edge_left + offset, len);
        }
    }
}

#[inline]
fn convolve_1d_edge(b: &[f32; TAPS], src: &[Complex32], x: usize, len: usize) -> Complex32 {
    let mut sum = Complex32::default();
    let xi = x as isize;
    let li = len as isize;
    for (t, &coef) in b.iter().enumerate() {
        let sx = xi - (t as isize - HALF_SUPPORT as isize);
        if sx >= 0 && sx < li {
            let v = src[sx as usize];
            sum.re += coef * v.re;
            sum.im += coef * v.im;
        }
    }
    sum
}

fn convolve_1d_row(
    taps: &[[f32; TAPS]; SPHEROIDAL_SVD_RANK],
    modes: &[Complex32],
    len: usize,
    out: &mut [Complex32],
) {
    let is_odd = basis_is_odd(taps);
    for s in 0..SPHEROIDAL_SVD_RANK {
        accumulate_1d_mode(&taps[s], is_odd[s], &modes[s * len..(s + 1) * len], out);
    }
}

/// Fold `Σ_r Σ_{dy=-3..3} b[r][dy+3] · ring[r][(y-dy)%7][x]` into `dst[x]`.
fn fold_y_row(
    taps: &[[f32; TAPS]; SPHEROIDAL_SVD_RANK],
    is_odd: &[bool; SPHEROIDAL_SVD_RANK],
    ring: &[Complex32],
    (nx, ny, y): (usize, usize, usize),
    dst: &mut [Complex32],
) {
    dst.fill(Complex32::default());
    if y >= HALF_SUPPORT && y + HALF_SUPPORT < ny {
        let c0 = y % TAPS;
        let p1 = (y - 1) % TAPS;
        let n1 = (y + 1) % TAPS;
        let p2 = (y - 2) % TAPS;
        let n2 = (y + 2) % TAPS;
        let p3 = (y - 3) % TAPS;
        let n3 = (y + 3) % TAPS;
        for r in 0..SPHEROIDAL_SVD_RANK {
            let base = r * TAPS * nx;
            let (b0, b1, b2, b3) = (taps[r][0], taps[r][1], taps[r][2], taps[r][3]);
            let r_p1 = &ring[base + p1 * nx..base + (p1 + 1) * nx];
            let r_n1 = &ring[base + n1 * nx..base + (n1 + 1) * nx];
            let r_p2 = &ring[base + p2 * nx..base + (p2 + 1) * nx];
            let r_n2 = &ring[base + n2 * nx..base + (n2 + 1) * nx];
            let r_p3 = &ring[base + p3 * nx..base + (p3 + 1) * nx];
            let r_n3 = &ring[base + n3 * nx..base + (n3 + 1) * nx];
            let mut x = 0usize;
            #[cfg(target_arch = "aarch64")]
            {
                use std::arch::aarch64::{vaddq_f32, vld1q_f32, vmlaq_n_f32, vst1q_f32, vsubq_f32};
                let simd_end = nx & !1;
                let dp = dst.as_mut_ptr().cast::<f32>();
                // SAFETY: NEON is mandatory on AArch64; `Complex32` is `#[repr(C)]` two `f32`s
                // and `simd_end <= nx` guarantees each 4-`f32` load/store stays in bounds.
                unsafe {
                    if is_odd[r] {
                        while x < simd_end {
                            let o = x * 2;
                            let mut acc = vld1q_f32(dp.add(o));
                            let d1 = vsubq_f32(
                                vld1q_f32(r_n1.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_p1.as_ptr().cast::<f32>().add(o)),
                            );
                            let d2 = vsubq_f32(
                                vld1q_f32(r_n2.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_p2.as_ptr().cast::<f32>().add(o)),
                            );
                            let d3 = vsubq_f32(
                                vld1q_f32(r_n3.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_p3.as_ptr().cast::<f32>().add(o)),
                            );
                            acc = vmlaq_n_f32(acc, d1, b2);
                            acc = vmlaq_n_f32(acc, d2, b1);
                            acc = vmlaq_n_f32(acc, d3, b0);
                            vst1q_f32(dp.add(o), acc);
                            x += 2;
                        }
                    } else {
                        let r_c0 = &ring[base + c0 * nx..base + (c0 + 1) * nx];
                        while x < simd_end {
                            let o = x * 2;
                            let mut acc = vld1q_f32(dp.add(o));
                            let s0 = vld1q_f32(r_c0.as_ptr().cast::<f32>().add(o));
                            let s1 = vaddq_f32(
                                vld1q_f32(r_p1.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_n1.as_ptr().cast::<f32>().add(o)),
                            );
                            let s2 = vaddq_f32(
                                vld1q_f32(r_p2.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_n2.as_ptr().cast::<f32>().add(o)),
                            );
                            let s3 = vaddq_f32(
                                vld1q_f32(r_p3.as_ptr().cast::<f32>().add(o)),
                                vld1q_f32(r_n3.as_ptr().cast::<f32>().add(o)),
                            );
                            acc = vmlaq_n_f32(acc, s0, b3);
                            acc = vmlaq_n_f32(acc, s1, b2);
                            acc = vmlaq_n_f32(acc, s2, b1);
                            acc = vmlaq_n_f32(acc, s3, b0);
                            vst1q_f32(dp.add(o), acc);
                            x += 2;
                        }
                    }
                }
            }
            if is_odd[r] {
                for ix in x..nx {
                    dst[ix].re += b2 * (r_n1[ix].re - r_p1[ix].re)
                        + b1 * (r_n2[ix].re - r_p2[ix].re)
                        + b0 * (r_n3[ix].re - r_p3[ix].re);
                    dst[ix].im += b2 * (r_n1[ix].im - r_p1[ix].im)
                        + b1 * (r_n2[ix].im - r_p2[ix].im)
                        + b0 * (r_n3[ix].im - r_p3[ix].im);
                }
            } else {
                let r_c0 = &ring[base + c0 * nx..base + (c0 + 1) * nx];
                for ix in x..nx {
                    dst[ix].re += b3 * r_c0[ix].re
                        + b2 * (r_p1[ix].re + r_n1[ix].re)
                        + b1 * (r_p2[ix].re + r_n2[ix].re)
                        + b0 * (r_p3[ix].re + r_n3[ix].re);
                    dst[ix].im += b3 * r_c0[ix].im
                        + b2 * (r_p1[ix].im + r_n1[ix].im)
                        + b1 * (r_p2[ix].im + r_n2[ix].im)
                        + b0 * (r_p3[ix].im + r_n3[ix].im);
                }
            }
        }
        return;
    }
    let yi = y as isize;
    let nyi = ny as isize;
    for (r, tap_row) in taps.iter().enumerate() {
        let base = r * TAPS * nx;
        for (t, &coef) in tap_row.iter().enumerate() {
            let sy = yi - (t as isize - HALF_SUPPORT as isize);
            if sy >= 0 && sy < nyi {
                let slot = sy as usize % TAPS;
                let src = &ring[base + slot * nx..base + (slot + 1) * nx];
                for (out, &v) in dst.iter_mut().zip(src) {
                    out.re += coef * v.re;
                    out.im += coef * v.im;
                }
            }
        }
    }
}

/// One-sided Jacobi SVD of a `101×7` matrix `a` in `f64`, returning `(U, σ, V)`
/// sorted by descending singular value with canonical column signs.
fn jacobi_svd_tall(
    a: &mut [[f64; TAPS]; ROWS],
) -> ([[f64; TAPS]; ROWS], [f64; TAPS], [[f64; TAPS]; TAPS]) {
    let mut v = [[0.0_f64; TAPS]; TAPS];
    for (i, row) in v.iter_mut().enumerate() {
        row[i] = 1.0;
    }
    for _sweep in 0..40 {
        let mut converged = true;
        for p in 0..TAPS {
            for q in (p + 1)..TAPS {
                let (mut app, mut aqq, mut apq) = (0.0_f64, 0.0_f64, 0.0_f64);
                for row in a.iter() {
                    let (rp, rq) = (row[p], row[q]);
                    app += rp * rp;
                    aqq += rq * rq;
                    apq += rp * rq;
                }
                if apq.abs() <= 1.0e-15 * (app * aqq).sqrt() {
                    continue;
                }
                converged = false;
                let tau = (aqq - app) / (2.0 * apq);
                let t = tau.signum() / (tau.abs() + (1.0 + tau * tau).sqrt());
                let c = 1.0 / (1.0 + t * t).sqrt();
                let s = t * c;
                for row in a.iter_mut() {
                    let (rp, rq) = (row[p], row[q]);
                    row[p] = c * rp - s * rq;
                    row[q] = s * rp + c * rq;
                }
                for row in &mut v {
                    let (vp, vq) = (row[p], row[q]);
                    row[p] = c * vp - s * vq;
                    row[q] = s * vp + c * vq;
                }
            }
        }
        if converged {
            break;
        }
    }
    let mut norms = [0.0_f64; TAPS];
    for (col, norm) in norms.iter_mut().enumerate() {
        *norm = a.iter().map(|row| row[col] * row[col]).sum::<f64>().sqrt();
    }
    let mut order = [0usize, 1, 2, 3, 4, 5, 6];
    order.sort_by(|&i, &j| norms[j].total_cmp(&norms[i]));
    let mut u_out = [[0.0_f64; TAPS]; ROWS];
    let mut s_out = [0.0_f64; TAPS];
    let mut v_out = [[0.0_f64; TAPS]; TAPS];
    for (dst, &src) in order.iter().enumerate() {
        let sigma = norms[src];
        // Canonicalize sign so the largest-magnitude tap in `v[:, dst]` is positive.
        let max_row = (0..TAPS)
            .max_by(|&i, &j| v[i][src].abs().total_cmp(&v[j][src].abs()))
            .unwrap_or(0);
        let sign = if v[max_row][src] < 0.0 { -1.0 } else { 1.0 };
        s_out[dst] = sigma;
        if sigma > 0.0 {
            for o in 0..ROWS {
                u_out[o][dst] = sign * a[o][src] / sigma;
            }
        }
        for t in 0..TAPS {
            v_out[t][dst] = sign * v[t][src];
        }
    }
    (u_out, s_out, v_out)
}

#[cfg(test)]
mod tests {
    use std::f64::consts::TAU;
    use std::time::Instant;

    use super::*;
    use crate::spheroidal::grdsf;

    #[test]
    fn svd_matches_reference_spectrum_and_reconstructs_table() {
        let svd = SpheroidalSvd::compute();
        let s = svd.singular_values();
        let expected = [5.49, 1.21, 0.165, 1.74e-2, 1.52e-3, 8.8e-5, 6.8e-5];
        for (i, (&got, &exp)) in s.iter().zip(&expected).enumerate() {
            let rel = (got - exp).abs() / exp;
            assert!(rel < 0.05, "sigma[{i}]: got={got:.6e} exp={exp:.6e}");
        }
        let rows = build_rows();
        let mut max_err = 0.0_f64;
        for o in 0..ROWS {
            for t in 0..TAPS {
                let exact = f64::from(rows[o * TAPS + t]);
                let approx: f64 = (0..SPHEROIDAL_SVD_RANK)
                    .map(|r| {
                        f64::from(svd.mode_weights()[o][r]) * f64::from(svd.basis_taps()[r][t])
                    })
                    .sum();
                max_err = max_err.max((approx - exact).abs());
            }
        }
        assert!(max_err < 1.0e-4, "rank-5 max table err={max_err:.3e}");
        let odd = basis_is_odd(svd.basis_taps());
        assert_eq!(odd, [false, true, false, true, false]);
    }

    #[test]
    fn rank5_1d_and_2d_nrms_after_grdsf_stay_below_0001() {
        let svd = SpheroidalSvd::compute();
        let rows = build_rows();
        // Verify 1D corrected response across all 101 fine offsets on unpadded [-1/1.2, +1/1.2].
        let nu_max = 1.0 / 1.2;
        let pts = 257usize;
        let mut err_sq = 0.0_f64;
        let mut ref_sq = 0.0_f64;
        for o in 0..ROWS {
            let offset = (o as f64 - (SPHEROIDAL_OVERSAMPLING as f64) * 0.5)
                / SPHEROIDAL_OVERSAMPLING as f64;
            let mut exact_t = [0.0_f64; TAPS];
            let mut rank5_t = [0.0_f64; TAPS];
            for t in 0..TAPS {
                exact_t[t] = f64::from(rows[o * TAPS + t]);
                rank5_t[t] = (0..SPHEROIDAL_SVD_RANK)
                    .map(|r| {
                        f64::from(svd.mode_weights()[o][r]) * f64::from(svd.basis_taps()[r][t])
                    })
                    .sum();
            }
            let exact_r = corrected_1d_response_shifted(&exact_t, offset, nu_max, pts);
            let rank5_r = corrected_1d_response_shifted(&rank5_t, offset, nu_max, pts);
            for (&a, &e) in rank5_r.iter().zip(&exact_r) {
                err_sq += (a.0 - e.0).powi(2) + (a.1 - e.1).powi(2);
                ref_sq += e.0 * e.0 + e.1 * e.1;
            }
        }
        let nrms_1d = (err_sq / ref_sq).sqrt();
        assert!(nrms_1d <= 0.001, "1D corrected nRMS={nrms_1d:.4e} > 1e-3");

        // Verify exact 2D corrected complex image response (outer product over unpadded square).
        let mut total_err_sq = 0.0_f64;
        let mut total_ref_sq = 0.0_f64;
        let nu_pts = 49usize;
        for o in (0..ROWS).step_by(5) {
            let offset = (o as f64 - f64::from(SPHEROIDAL_OVERSAMPLING) * 0.5)
                / f64::from(SPHEROIDAL_OVERSAMPLING);
            let mut exact_t = [0.0_f64; TAPS];
            let mut rank5_t = [0.0_f64; TAPS];
            for t in 0..TAPS {
                exact_t[t] = f64::from(rows[o * TAPS + t]);
                rank5_t[t] = (0..SPHEROIDAL_SVD_RANK)
                    .map(|r| {
                        f64::from(svd.mode_weights()[o][r]) * f64::from(svd.basis_taps()[r][t])
                    })
                    .sum();
            }
            let rx_e = corrected_1d_response_shifted(&exact_t, offset, nu_max, nu_pts);
            let rx_a = corrected_1d_response_shifted(&rank5_t, offset, nu_max, nu_pts);
            for oy in (0..ROWS).step_by(10) {
                let off_y = (oy as f64 - f64::from(SPHEROIDAL_OVERSAMPLING) * 0.5)
                    / f64::from(SPHEROIDAL_OVERSAMPLING);
                let mut ey = [0.0_f64; TAPS];
                let mut ay = [0.0_f64; TAPS];
                for t in 0..TAPS {
                    ey[t] = f64::from(rows[oy * TAPS + t]);
                    ay[t] = (0..SPHEROIDAL_SVD_RANK)
                        .map(|r| {
                            f64::from(svd.mode_weights()[oy][r]) * f64::from(svd.basis_taps()[r][t])
                        })
                        .sum();
                }
                let ry_e = corrected_1d_response_shifted(&ey, off_y, nu_max, nu_pts);
                let ry_a = corrected_1d_response_shifted(&ay, off_y, nu_max, nu_pts);
                for (&ye, &ya) in ry_e.iter().zip(&ry_a) {
                    for (&xe, &xa) in rx_e.iter().zip(&rx_a) {
                        let e = (xe.0 * ye.0 - xe.1 * ye.1, xe.0 * ye.1 + xe.1 * ye.0);
                        let a = (xa.0 * ya.0 - xa.1 * ya.1, xa.0 * ya.1 + xa.1 * ya.0);
                        total_err_sq += (a.0 - e.0).powi(2) + (a.1 - e.1).powi(2);
                        total_ref_sq += e.0 * e.0 + e.1 * e.1;
                    }
                }
            }
        }
        let nrms_2d = (total_err_sq / total_ref_sq).sqrt();
        assert!(nrms_2d <= 0.001, "2D corrected nRMS={nrms_2d:.4e} > 1e-3");
        println!("spheroidal rank-5 SVD: nrms_1d={nrms_1d:.4e} nrms_2d={nrms_2d:.4e}");
    }

    fn corrected_1d_response_shifted(
        taps: &[f64; TAPS],
        offset: f64,
        nu_max: f64,
        samples: usize,
    ) -> Vec<(f64, f64)> {
        let mut out = Vec::with_capacity(samples);
        for k in 0..samples {
            let nu = -nu_max + 2.0 * nu_max * k as f64 / (samples - 1) as f64;
            let (mut re, mut im) = (0.0_f64, 0.0_f64);
            for (t, &c) in taps.iter().enumerate() {
                let phase = TAU * 0.5 * nu * (t as f64 - HALF_SUPPORT as f64 + offset);
                let (s, cs) = phase.sin_cos();
                re += c * cs;
                im += c * s;
            }
            let corr = grdsf(nu.abs()).max(1.0e-6);
            out.push((re / corr, im / corr));
        }
        out
    }

    #[test]
    fn post_convolve_2d_matches_direct_rank5_scatter_and_reports_576_latency() {
        let svd = SpheroidalSvd::compute();
        let (nx, ny) = (64usize, 64usize);
        let plane = nx * ny;
        let mut modes = vec![Complex32::default(); SPHEROIDAL_SVD_MODES * plane];
        let mut direct = vec![Complex32::default(); plane];
        for i in 0..64usize {
            let x0 = 6 + (i * 17) % (nx - 12);
            let y0 = 6 + (i * 29) % (ny - 12);
            let ox = (i * 13) % ROWS;
            let oy = (i * 31) % ROWS;
            let vis = Complex32::new((i as f32 * 0.37).sin(), -(i as f32 * 0.53).cos());
            let w2d = svd.mode_weights_2d(ox, oy);
            for m in 0..SPHEROIDAL_SVD_MODES {
                modes[m * plane + y0 * nx + x0] += vis * w2d[m];
            }
            for dy in 0..TAPS {
                let wy: f32 = (0..SPHEROIDAL_SVD_RANK)
                    .map(|r| svd.mode_weights()[oy][r] * svd.basis_taps()[r][dy])
                    .sum();
                for dx in 0..TAPS {
                    let wx: f32 = (0..SPHEROIDAL_SVD_RANK)
                        .map(|s| svd.mode_weights()[ox][s] * svd.basis_taps()[s][dx])
                        .sum();
                    let gx = x0 + dx - HALF_SUPPORT;
                    let gy = y0 + dy - HALF_SUPPORT;
                    direct[gy * nx + gx] += vis * (wx * wy);
                }
            }
        }
        let mut out = vec![Complex32::default(); plane];
        svd.post_convolve_2d(&modes, [nx, ny], &mut out);
        let mut max_err = 0.0_f32;
        for (a, b) in out.iter().zip(&direct) {
            max_err = max_err.max((*a - *b).norm());
        }
        assert!(max_err < 1.0e-5, "post_convolve_2d max_err={max_err:.3e}");

        // Also check 1D post-convolution parity.
        let mut m1 = vec![Complex32::default(); SPHEROIDAL_SVD_RANK * 32];
        let mut d1 = vec![Complex32::default(); 32];
        let mut o1 = vec![Complex32::default(); 32];
        let (x0, ox, vis) = (15usize, 27usize, Complex32::new(1.25, -0.75));
        for r in 0..SPHEROIDAL_SVD_RANK {
            m1[r * 32 + x0] = vis * svd.mode_weights()[ox][r];
        }
        for dx in 0..TAPS {
            let w: f32 = (0..SPHEROIDAL_SVD_RANK)
                .map(|r| svd.mode_weights()[ox][r] * svd.basis_taps()[r][dx])
                .sum();
            d1[x0 + dx - HALF_SUPPORT] = vis * w;
        }
        svd.post_convolve_1d(&m1, &mut o1);
        for (a, b) in o1.iter().zip(&d1) {
            assert!((*a - *b).norm() < 1.0e-6);
        }

        // Benchmark 576×576 latency (printed for release-mode verification).
        let (bnx, bny) = (576usize, 576usize);
        let bmodes = vec![Complex32::new(0.1, -0.05); SPHEROIDAL_SVD_MODES * bnx * bny];
        let mut bout = vec![Complex32::default(); bnx * bny];
        let t0 = Instant::now();
        svd.post_convolve_2d(&bmodes, [bnx, bny], &mut bout);
        println!(
            "spheroidal rank-5 post_convolve_2d 576x576: {:.2}ms (sample={:?})",
            t0.elapsed().as_secs_f64() * 1e3,
            bout[bnx * 200 + 200]
        );
    }

    #[test]
    fn ey21_modes_match_exact_eckart_young_order_and_u_tables() {
        let svd = SpheroidalSvd::compute();
        let sig = svd.singular_values();
        let mut all_pairs = Vec::with_capacity(SPHEROIDAL_SVD_MODES);
        for r in 0..SPHEROIDAL_SVD_RANK {
            for c in 0..SPHEROIDAL_SVD_RANK {
                all_pairs.push((r, c, sig[r] * sig[c]));
            }
        }
        all_pairs.sort_by(|a, b| b.2.total_cmp(&a.2));
        let expected: Vec<(usize, usize)> = all_pairs[..SPHEROIDAL_SVD_EY21_MODES]
            .iter()
            .map(|&(r, c, _)| (r, c))
            .collect();
        assert_eq!(EY21_MODES.as_slice(), expected.as_slice());

        // Verify `U` tables are orthonormal and match `mode_weights` / `basis_taps`.
        let u64_tbl = svd.u_f64();
        let u32_tbl = svd.u_f32();
        let mw64 = svd.mode_weights_f64();
        let mw32 = svd.mode_weights();
        let bt64 = svd.basis_taps_f64();
        let bt32 = svd.basis_taps();
        for r in 0..SPHEROIDAL_SVD_RANK {
            for s in 0..SPHEROIDAL_SVD_RANK {
                let dot: f64 = (0..ROWS).map(|o| u64_tbl[o][r] * u64_tbl[o][s]).sum();
                let want = if r == s { 1.0 } else { 0.0 };
                assert!((dot - want).abs() < 1.0e-12, "U^T U[{r},{s}]={dot}");
            }
            for o in 0..ROWS {
                assert_eq!(u32_tbl[o][r].to_bits(), (u64_tbl[o][r] as f32).to_bits());
                assert_eq!(mw64[o][r], sig[r] * u64_tbl[o][r]);
                assert_eq!(mw32[o][r].to_bits(), (mw64[o][r] as f32).to_bits());
            }
            for t in 0..TAPS {
                assert_eq!(bt32[r][t].to_bits(), (bt64[r][t] as f32).to_bits());
            }
        }
    }

    #[test]
    fn ey21_nrms_and_neon_post_convolve_2d_m21_pass() {
        let svd = SpheroidalSvd::compute();
        let rows = build_rows();
        let nu_max = 1.0 / 1.2;
        let pts = 33usize;
        let b_resp: Vec<Vec<(f64, f64)>> = (0..SPHEROIDAL_SVD_RANK)
            .map(|r| {
                let bt = svd.basis_taps()[r].map(f64::from);
                corrected_1d_response_shifted(&bt, 0.0, nu_max, pts)
            })
            .collect();
        let offs: Vec<usize> = (0..ROWS).step_by(5).collect();
        let exact_r: Vec<Vec<(f64, f64)>> = offs
            .iter()
            .map(|&o| {
                let off = (o as f64 - f64::from(SPHEROIDAL_OVERSAMPLING) * 0.5)
                    / f64::from(SPHEROIDAL_OVERSAMPLING);
                let mut et = [0.0_f64; TAPS];
                for (t, dst) in et.iter_mut().enumerate() {
                    *dst = f64::from(rows[o * TAPS + t]);
                }
                corrected_1d_response_shifted(&et, off, nu_max, pts)
            })
            .collect();
        let (mut err_sq, mut ref_sq) = (0.0_f64, 0.0_f64);
        for (ix, &ox) in offs.iter().enumerate() {
            let off_x = (ox as f64 - 50.0) / 100.0;
            for (iy, &oy) in offs.iter().step_by(2).enumerate() {
                let off_y = (oy as f64 - 50.0) / 100.0;
                let w21 = svd.mode_weights_ey21(ox, oy);
                for u in 0..pts {
                    let nux = -nu_max + 2.0 * nu_max * u as f64 / (pts - 1) as f64;
                    let xe = exact_r[ix][u];
                    for v in 0..pts {
                        let nuy = -nu_max + 2.0 * nu_max * v as f64 / (pts - 1) as f64;
                        let ye = exact_r[iy * 2][v];
                        let er = xe.0 * ye.0 - xe.1 * ye.1;
                        let ei = xe.0 * ye.1 + xe.1 * ye.0;
                        let (mut ar, mut ai) = (0.0_f64, 0.0_f64);
                        for (m, &(r, c)) in EY21_MODES.iter().enumerate() {
                            let w = f64::from(w21[m]);
                            let bx = b_resp[c][u];
                            let by = b_resp[r][v];
                            ar += w * (bx.0 * by.0 - bx.1 * by.1);
                            ai += w * (bx.0 * by.1 + bx.1 * by.0);
                        }
                        let (ps, pc) = (TAU * 0.5 * (nux * off_x + nuy * off_y)).sin_cos();
                        let apr = ar * pc - ai * ps;
                        let api = ar * ps + ai * pc;
                        err_sq += (apr - er).powi(2) + (api - ei).powi(2);
                        ref_sq += er * er + ei * ei;
                    }
                }
            }
        }
        let nrms_2d = (err_sq / ref_sq).sqrt();
        assert!(nrms_2d < 4.0e-4, "EY21 2D nRMS={nrms_2d:.4e} >= 4e-4");

        // Verify odd-sized grid exercises both NEON interior and scalar tail.
        let (nx, ny) = (65usize, 63usize);
        let plane = nx * ny;
        let mut modes = vec![Complex32::default(); SPHEROIDAL_SVD_EY21_MODES * plane];
        let mut direct = vec![Complex32::default(); plane];
        for i in 0..64usize {
            let x0 = 6 + (i * 17) % (nx - 12);
            let y0 = 6 + (i * 29) % (ny - 12);
            let ox = (i * 13) % ROWS;
            let oy = (i * 31) % ROWS;
            let vis = Complex32::new((i as f32 * 0.37).sin(), -(i as f32 * 0.53).cos());
            let w21 = svd.mode_weights_ey21(ox, oy);
            for (m, &(r, c)) in EY21_MODES.iter().enumerate() {
                modes[m * plane + y0 * nx + x0] += vis * w21[m];
                for dy in 0..TAPS {
                    let wy = svd.basis_taps()[r][dy];
                    for dx in 0..TAPS {
                        let wx = svd.basis_taps()[c][dx];
                        let gx = x0 + dx - HALF_SUPPORT;
                        let gy = y0 + dy - HALF_SUPPORT;
                        direct[gy * nx + gx] += vis * (w21[m] * wy * wx);
                    }
                }
            }
        }
        let mut out = vec![Complex32::default(); plane];
        svd.post_convolve_2d_m21(&modes, [nx, ny], &mut out);
        let max_err = out
            .iter()
            .zip(&direct)
            .map(|(a, b)| (*a - *b).norm())
            .fold(0.0_f32, f32::max);
        assert!(
            max_err < 1.0e-5,
            "post_convolve_2d_m21 max_err={max_err:.3e}"
        );

        // Benchmark 576×576 latency.
        let (bnx, bny) = (576usize, 576usize);
        let bmodes = vec![Complex32::new(0.1, -0.05); SPHEROIDAL_SVD_EY21_MODES * bnx * bny];
        let mut bout = vec![Complex32::default(); bnx * bny];
        let t0 = Instant::now();
        svd.post_convolve_2d_m21(&bmodes, [bnx, bny], &mut bout);
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        println!(
            "spheroidal EY21: nrms_2d={nrms_2d:.4e} max_err={max_err:.3e} post_convolve_2d_m21 576x576={ms:.2}ms"
        );
    }
}
