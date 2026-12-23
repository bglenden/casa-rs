// SPDX-License-Identifier: LGPL-3.0-or-later
//! Rank-5 SVD factorization of CASA's canonical `101×7` prolate-spheroidal
//! convolution table and its descending Eckart–Young mode ordering.
//!
//! Consumed by `casa-imaging-metal`'s symmetric `M = 22` Spheroidal SVD
//! accumulator (`EY21_MODES` plus `(4, 2)`) and pre-convolved forward model
//! gather (`FC_SVD22` / `FC_SVD22_MODEL`).
//!
//! # Basis selection (`#2840` Gate-0)
//!
//! Unweighted rank-5 symmetric `M = 22` (`uM22`) is intentionally retained over
//! two evaluated alternatives:
//!
//! - **2-sample/SIMD `M = 16` (`4×4`, `-27.3%` RAM):** breaches T1's `1e-4`
//!   parity contract across both unweighted (`uM16`: `2.8e-4..3.0e-4` image,
//!   `6.2e-4..1.1e-3` `MODEL_DATA`) and `1/grdsf`-weighted (`wM16`:
//!   `1.1e-4..1.7e-4` image, `2.1e-3..5.0e-3` `MODEL_DATA`) bases, and
//!   regresses `960²` half-plane `MC1` `spread_data_psf` by `-5.7%..-8.5%` on
//!   M4 GPU due to two-cell-per-warp DRAM write divergence (despite `+34%..+37%`
//!   faster `MC2`/`MC9`).
//! - **`1/grdsf`-weighted Gram `wSVD-sym M = 22` (`C · L` on `[-1/1.2, +1/1.2]`):**
//!   halves full-field 2D `nRMS` (`1.87e-4 → 9.29e-5`) and cuts corner `max/pk`
//!   `3.1×` (`2.88e-3 → 9.17e-4`), but the `647×` edge-to-center `1/grdsf²`
//!   weight regresses inner-80% `nRMS` `1.9×` (`3.10e-5 → 5.84e-5`) and lifts
//!   single-visibility `MODEL_DATA` error to `1.62e-4..2.20e-4` across centered
//!   and off-axis sources (failing T1's `1e-4` `MODEL_DATA` gate).
//! - **Unweighted `M = 22` (`uM22`):** passes `<= 1e-4` on all image products
//!   (`<= 3.8e-5`) and every `MODEL_DATA` sample (`<= 8.6e-5`) across centered
//!   (`[24, 16]`), `35% R` (`[72, 42]`), and `70% R` / `35% FoV` (`[144, 84]`)
//!   sources.

use crate::spheroidal::{SPHEROIDAL_OVERSAMPLING, SPHEROIDAL_SUPPORT, build_rows};

const ROWS: usize = SPHEROIDAL_OVERSAMPLING as usize + 1;
const TAPS: usize = SPHEROIDAL_SUPPORT as usize;

/// Retained rank of the 1D Spheroidal SVD decomposition.
pub const SPHEROIDAL_SVD_RANK: usize = 5;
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
    use super::*;

    #[test]
    fn svd_matches_reference_spectrum_reconstructs_table_and_parity() {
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
        let taps = svd.basis_taps();
        let odd: [bool; SPHEROIDAL_SVD_RANK] = std::array::from_fn(|r| {
            let sym_err = (taps[r][0] - taps[r][TAPS - 1]).abs()
                + (taps[r][1] - taps[r][TAPS - 2]).abs()
                + (taps[r][2] - taps[r][TAPS - 3]).abs();
            let anti_err = (taps[r][0] + taps[r][TAPS - 1]).abs()
                + (taps[r][1] + taps[r][TAPS - 2]).abs()
                + (taps[r][2] + taps[r][TAPS - 3]).abs();
            anti_err < sym_err
        });
        assert_eq!(odd, [false, true, false, true, false]);
    }

    #[test]
    fn ey21_modes_match_exact_eckart_young_order_and_u_tables() {
        let svd = SpheroidalSvd::compute();
        let sig = svd.singular_values();
        let mut all_pairs = Vec::with_capacity(SPHEROIDAL_SVD_RANK * SPHEROIDAL_SVD_RANK);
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
}
