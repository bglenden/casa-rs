// SPDX-License-Identifier: LGPL-3.0-or-later
//! Exponential-of-semicircle (ES) 1D gridding kernel and its exact Fourier
//! transform for improved W-stacking (`wgridder`, Ye et al. 2022 / Arras et al.
//! 2021 / Barnett et al. 2019).

use std::f64::consts::PI;

/// Positive nodes and weights of the 64-point Gauss–Legendre quadrature rule
/// on `[-1, 1]` (32 positive pairs; the ES kernel is even).
const GL64_HALF_X: [f64; 32] = [
    0.024350292663424433,
    0.07299312178779904,
    0.12146281929612056,
    0.16964442042399283,
    0.21742364374000708,
    0.2646871622087674,
    0.31132287199021097,
    0.3572201583376681,
    0.4022701579639916,
    0.4463660172534641,
    0.48940314570705296,
    0.5312794640198946,
    0.571895646202634,
    0.6111553551723933,
    0.6489654712546573,
    0.6852363130542333,
    0.7198818501716109,
    0.7528199072605319,
    0.7839723589433414,
    0.8132653151227975,
    0.8406292962525803,
    0.8659993981540928,
    0.8893154459951141,
    0.9105221370785028,
    0.9295691721319396,
    0.9464113748584028,
    0.9610087996520538,
    0.973326827789911,
    0.983336253884626,
    0.9910133714767443,
    0.9963401167719553,
    0.9993050417357722,
];

const GL64_HALF_W: [f64; 32] = [
    0.048690957009139724,
    0.04857546744150343,
    0.048344762234802954,
    0.04799938859645831,
    0.04754016571483031,
    0.04696818281621002,
    0.046284796581314416,
    0.04549162792741814,
    0.044590558163756566,
    0.04358372452932345,
    0.04247351512365359,
    0.04126256324262353,
    0.03995374113272034,
    0.038550153178615626,
    0.03705512854024005,
    0.035472213256882386,
    0.033805161837141606,
    0.03205792835485155,
    0.030234657072402478,
    0.028339672614259483,
    0.02637746971505466,
    0.024352702568710874,
    0.022270173808383253,
    0.02013482315353021,
    0.017951715775697343,
    0.015726030476024718,
    0.013463047896718643,
    0.011168139460131128,
    0.008846759826363947,
    0.006504457968978363,
    0.004147033260562468,
    0.001783280721696433,
];

/// Parameters of one 1D exponential-of-semicircle (ES) gridding kernel.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EsKernel {
    /// Support width `W` in grid cells (typically `4..=8`).
    pub width: u32,
    /// Shape parameter `β > 0`.
    pub beta: f64,
    /// Precomputed `2.0 / width`.
    pub inv_half_width: f64,
}

impl EsKernel {
    /// Construct an ES kernel with support `width` and shape parameter `beta`.
    #[must_use]
    pub fn new(width: u32, beta: f64) -> Self {
        debug_assert!(width >= 2 && beta > 0.0);
        Self {
            width,
            beta,
            inv_half_width: 2.0 / f64::from(width),
        }
    }

    /// Choose the shape parameter `β` minimizing worst-case 1D aliasing error
    /// over `f ∈ [0, 1 / (2·σ)]` for oversampling `sigma > 1.0` and support
    /// `width`.
    #[must_use]
    pub fn optimal(sigma: f64, width: u32) -> Self {
        let base = PI * f64::from(width) * (1.0 - 0.5 / sigma);
        let samples = 33_usize;
        let max_f = 0.5 / sigma;
        let mut best_beta = base;
        let mut best_err = f64::INFINITY;
        for step in 0..=40 {
            let factor = 0.70 + 0.40 * (step as f64 / 40.0);
            let beta = (base * factor).max(0.5);
            let candidate = Self::new(width, beta);
            let err = candidate.worst_aliasing_error(max_f, samples);
            if err < best_err {
                best_err = err;
                best_beta = beta;
            }
        }
        Self::new(width, best_beta)
    }

    /// Evaluate the 1D kernel `ψ(x) = exp(β·(√(1 − (2x/W)²) − 1))` for
    /// `|x| < W/2`, and `0` outside its support.
    #[inline]
    #[must_use]
    pub fn eval(self, x: f64) -> f64 {
        let z = x * self.inv_half_width;
        let t = 1.0 - z * z;
        if t > 0.0 {
            (self.beta * (t.sqrt() - 1.0)).exp()
        } else {
            0.0
        }
    }

    /// Evaluate the 1D kernel in single precision (`f32`), matching Metal
    /// register evaluation.
    #[inline]
    #[must_use]
    pub fn eval_f32(self, x: f32) -> f32 {
        let z = x * (self.inv_half_width as f32);
        let t = 1.0 - z * z;
        if t > 0.0 {
            ((self.beta as f32) * (t.sqrt() - 1.0)).exp()
        } else {
            0.0
        }
    }

    /// Exact continuous Fourier transform
    /// `Ψ(f) = ∫_{-W/2}^{W/2} ψ(z) cos(2π f z) dz` via 64-point
    /// Gauss–Legendre quadrature.
    #[must_use]
    pub fn fourier_transform(self, f: f64) -> f64 {
        let half_w = 0.5 * f64::from(self.width);
        let pi_w_f = PI * f64::from(self.width) * f;
        let mut sum = 0.0;
        for i in 0..GL64_HALF_X.len() {
            let t = GL64_HALF_X[i];
            let k = (self.beta * ((1.0 - t * t).sqrt() - 1.0)).exp();
            sum += GL64_HALF_W[i] * k * (pi_w_f * t).cos();
        }
        // Doubled for symmetry over [-1, 1] -> multiply by 2 * (W / 2) = W.
        2.0 * half_w * sum
    }

    /// Worst-case 1D aliasing RMS ratio over `f ∈ [0, max_f]` across `samples`
    /// points and alias copies `m ∈ {-3, -2, -1, +1, +2, +3}`.
    fn worst_aliasing_error(self, max_f: f64, samples: usize) -> f64 {
        let mut worst = 0.0_f64;
        for s in 0..samples {
            let f = max_f * (s as f64 / (samples - 1).max(1) as f64);
            let p0 = self.fourier_transform(f);
            if p0.abs() < 1.0e-12 {
                return f64::INFINITY;
            }
            let mut alias_sq = 0.0;
            for m in [-3.0, -2.0, -1.0, 1.0, 2.0, 3.0] {
                let pm = self.fourier_transform(f + m) / p0;
                alias_sq += pm * pm;
            }
            worst = worst.max(alias_sq.sqrt());
        }
        worst
    }

    /// Evaluate all `width` consecutive tap weights starting at
    /// `i0 = ceil(coord - width / 2)` into `out[..width]`.
    #[inline]
    pub fn eval_taps(self, coord: f64, out: &mut [f64]) -> i64 {
        let i0 = (coord - 0.5 * f64::from(self.width)).ceil() as i64;
        for (t, slot) in out.iter_mut().take(self.width as usize).enumerate() {
            *slot = self.eval((i0 + t as i64) as f64 - coord);
        }
        i0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimal_es_kernels_meet_aliasing_bounds() {
        let k_uv = EsKernel::optimal(1.20, 8);
        assert!(k_uv.worst_aliasing_error(0.5 / 1.20, 41) < 4.0e-4);
        let k_w = EsKernel::optimal(1.35, 6);
        assert!(k_w.worst_aliasing_error(0.5 / 1.35, 41) < 5.0e-4);
        let k_hi = EsKernel::optimal(1.50, 7);
        assert!(k_hi.worst_aliasing_error(0.5 / 1.50, 41) < 5.0e-5);
    }

    #[test]
    fn es_tap_sum_matches_zero_frequency_fourier_transform() {
        let kernel = EsKernel::optimal(1.25, 8);
        let psi0 = kernel.fourier_transform(0.0);
        let mut taps = [0.0; 8];
        for step in 0..17 {
            let x = 10.0 + step as f64 / 16.0;
            let _ = kernel.eval_taps(x, &mut taps);
            let sum: f64 = taps.iter().sum();
            let rel = (sum - psi0).abs() / psi0;
            assert!(rel < 2.0e-4, "step={step}: sum={sum} psi0={psi0} rel={rel}");
        }
    }
}
