// SPDX-License-Identifier: LGPL-3.0-or-later
//! Improved W-stacking (`wgridder`, Ye et al. 2022 / Arras et al. 2021)
//! widefield imaging operator: exponential-of-semicircle (ES) 1D gridding
//! kernels, single-copy `(i0_w, uv_tile)` sample store, exact `w`-dependent
//! PSF and multi-term Taylor support, and streaming 1-layer CPU execution.

mod cpu;
mod es;
mod plan;
mod samples;

pub use cpu::{
    CpuWStacker, WStackCpuFft, accumulate_normal_images, expand_model_to_grid_pols_f32,
    finalize_normal_images, finalize_normal_images_f32,
};
pub use es::EsKernel;
pub use plan::{
    MAX_W_UV, MAX_W_W, WAdmitRule, WSTACK_MIN_FRESNEL_TURNS, WSTACK_MIN_GRID_SIDE,
    WSTACK_TILE_SIDE, WStackConfig, WStackPlan, image_min_n_minus_1, should_use_wstack,
};
pub use samples::{
    MAX_SAMPLES_PER_TILE_WORK, ORIG_INDEX_MASK, TileSpan, UV_FRAC_SCALE, W_FLIPPED_BIT,
    WStackBucket, WStackExtraPol, WStackSample, WStackSampleStore, WStackStoreBuilder,
};

#[cfg(test)]
mod tests {
    use std::f64::consts::TAU;

    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use ndarray::Array2;
    use num_complex::{Complex32, Complex64};

    use super::*;
    use crate::accumulator::{GridPrecision, ModeSet};
    use crate::geometry::{GridGeometry, GridPadding, ImageExtent, PaddingFactor};
    use crate::operator::{Basis, ModelImages, ModelPlane, ModelPrescale};
    use crate::polarization::PolarizationRouting;
    use crate::runner::SerialRunner;
    use crate::sample::{CfKey, Placement, SampleBuffer};

    fn test_geometry(n: usize, fov_deg: f64) -> GridGeometry {
        let cell_rad = fov_deg.to_radians() / n as f64;
        GridGeometry::new(
            ImageExtent {
                shape: [n, n],
                increment_rad: [-cell_rad, cell_rad],
                reference_pixel: [n / 2, n / 2],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry")
    }

    fn lcg(state: &mut u64) -> f64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((*state >> 11) as f64) / ((1_u64 << 53) as f64)
    }

    type DftSample = (f64, f64, f64, f64, f64, Complex64, f64);

    fn exact_mtmfs_dft(
        geom: &GridGeometry,
        dft_vis: &[DftSample],
    ) -> (Vec<f64>, Vec<f64>, Vec<f64>, Vec<f64>, f64) {
        let [n, _] = geom.image().shape;
        let [dx, dy] = geom.image().increment_rad;
        let mut dft_d0 = vec![0.0_f64; n * n];
        let mut dft_d1 = vec![0.0_f64; n * n];
        let mut dft_p0 = vec![0.0_f64; n * n];
        let mut dft_p2 = vec![0.0_f64; n * n];
        let mut sw_tot = 0.0_f64;
        for &(u, v, w, spec, wt, v_img, _phase_rot) in dft_vis {
            sw_tot += wt;
            let wv = v_img * wt;
            for y in 0..n {
                let m_c = (y as f64 - (n / 2) as f64) * dy;
                for x in 0..n {
                    let l_c = (x as f64 - (n / 2) as f64) * dx;
                    let nm1 = (1.0 - l_c * l_c - m_c * m_c).sqrt() - 1.0;
                    let ph = -TAU * (u * l_c + v * m_c + w * nm1);
                    let e = Complex64::from_polar(1.0, ph);
                    let dv = (wv * e).re;
                    let pv = (wt * e).re;
                    dft_d0[y * n + x] += dv;
                    dft_d1[y * n + x] += dv * spec;
                    dft_p0[y * n + x] += pv;
                    dft_p2[y * n + x] += pv * spec * spec;
                }
            }
        }
        (dft_d0, dft_d1, dft_p0, dft_p2, sw_tot)
    }

    fn slice_nrms(a: &[f32], b: &[f64]) -> f64 {
        let mut e = 0.0;
        let mut r = 0.0;
        for (&x, &y) in a.iter().zip(b) {
            let d = f64::from(x) - y;
            e += d * d;
            r += y * y;
        }
        (e / r).sqrt()
    }

    #[test]
    fn mtmfs_stokes_i_matches_exact_dft_and_adjoint_law() {
        let n = 64;
        let geom = test_geometry(n, 6.75); // Exact 3C129 6.75° FoV!
        let pol = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("pol");
        let basis = Basis::Taylor {
            terms: 2,
            reference_hz: 320.0e6,
        };
        let [dx, dy] = geom.image().increment_rad;
        let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());

        // Sources spanning phase center to 92% of image corner.
        let sources = [
            (32, 32, 1.50, -1.00),
            (48, 22, 0.80, -0.50),
            (6, 58, 0.90, -0.60),
            (58, 56, 0.70, -0.40),
        ];
        let mut m0 = Array2::<f32>::zeros((n, n));
        let mut m1 = Array2::<f32>::zeros((n, n));
        for &(ix, iy, f0, f1) in &sources {
            m0[[iy, ix]] = f0 as f32;
            m1[[iy, ix]] = f1 as f32;
        }

        // Generate widefield visibilities with w ∈ [-3000, +3000] λ and non-zero phase shift.
        let mut seed = 42_u64;
        let n_vis = 600;
        let mut buf = SampleBuffer::with_capacity(2, n_vis);
        let mut dft_vis = Vec::with_capacity(n_vis);
        let mut w_max = 0.0_f64;
        for _ in 0..n_vis {
            let u = (lcg(&mut seed) - 0.5) * 24.0 * du;
            let v = (lcg(&mut seed) - 0.5) * 24.0 * du;
            let w = (lcg(&mut seed) - 0.5) * 6000.0;
            w_max = w_max.max(w.abs());
            let spec = (lcg(&mut seed) - 0.5) * 0.30;
            let wxx = 0.5 + lcg(&mut seed);
            let wyy = 0.5 + lcg(&mut seed);
            let phase_rot = (lcg(&mut seed) - 0.5) * 2.0;

            let mut v_img = Complex64::default();
            for &(ix, iy, f0, f1) in &sources {
                let l = (ix as f64 - (n / 2) as f64) * dx;
                let m = (iy as f64 - (n / 2) as f64) * dy;
                let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
                let ph = TAU * (u * l + v * m + w * nm1);
                v_img += Complex64::from_polar(f0 + spec * f1, ph);
            }
            dft_vis.push((u, v, w, spec, wxx + wyy, v_img, phase_rot));
            buf.push(
                Placement {
                    plane: 0,
                    u,
                    v,
                    w,
                    prediction_w_positive: w > 0.0,
                    phase: phase_rot,
                    cf: CfKey::default(),
                    spectral: spec as f32,
                    gradient: [0.0; 2],
                },
                &[
                    Complex32::new((wxx * v_img.re) as f32, (wxx * v_img.im) as f32),
                    Complex32::new((wyy * v_img.re) as f32, (wyy * v_img.im) as f32),
                ],
                &[wxx as f32, wyy as f32],
            );
        }

        let plan = WStackPlan::new(
            geom.clone(),
            basis,
            pol.clone(),
            w_max,
            None,
            WStackConfig::default(),
        );
        let mut builder = WStackSampleStore::builder(plan.clone());
        let mut orig_map = Vec::new();
        let accepted = builder
            .push_block(&buf.block(), Some(&mut orig_map))
            .expect("push");
        assert_eq!(accepted, n_vis);
        let store = builder.finish(&SerialRunner).expect("finish");
        assert_eq!(store.total_samples(), n_vis);
        assert!(
            store.resident_bytes()
                <= WStackSampleStore::estimated_bytes(n_vis, plan.n_buckets(), 1)
                    + plan.resident_bytes()
                    + 64 * 1024,
            "resident_bytes must stay bounded by estimated_bytes"
        );

        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane {
                images: vec![m0.clone(), m1.clone()],
            }],
        };
        let (dft_d0, dft_d1, dft_p0, dft_p2, sw_tot) = exact_mtmfs_dft(&geom, &dft_vis);

        for prec in [GridPrecision::F64, GridPrecision::F32] {
            let cpu = CpuWStacker::new(plan.clone(), prec);
            let shifted = cpu
                .predict_shifted(&store, &model, ModelPrescale::Unit, &SerialRunner)
                .expect("predict");
            let normal = cpu
                .grid_data_psf(&store, ModeSet::DATA_PSF, &SerialRunner)
                .expect("grid");

            let mut vis_err_sq = 0.0_f64;
            let mut vis_ref_sq = 0.0_f64;
            let mut lhs = 0.0_f64;
            for (i, &(_u, _v, w, _spec, wt, v_img, _phase_rot)) in dft_vis.iter().enumerate() {
                let pr = shifted[orig_map[i] as usize];
                let p64 = Complex64::new(f64::from(pr.re), f64::from(pr.im));
                let ph_shift = plan.shift_phasor(w.abs());
                let p_img = if w < 0.0 {
                    (p64 * ph_shift).conj()
                } else {
                    p64 * ph_shift
                };
                vis_err_sq += (p_img - v_img).norm_sqr();
                vis_ref_sq += v_img.norm_sqr();
                lhs += (p_img.conj() * (v_img * wt)).re;
            }
            let vis_nrms = (vis_err_sq / vis_ref_sq).sqrt();
            assert!(
                vis_nrms < 2.0e-4,
                "prec={prec:?} vis_nrms={vis_nrms:.3e} exceeds 2e-4"
            );

            let got_d0 = normal.data(0, 0, 0).as_slice().expect("slice");
            let got_d1 = normal.data(0, 1, 0).as_slice().expect("slice");
            let rhs: f64 = m0
                .as_slice()
                .expect("m0")
                .iter()
                .zip(got_d0)
                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                .sum::<f64>()
                + m1.as_slice()
                    .expect("m1")
                    .iter()
                    .zip(got_d1)
                    .map(|(&a, &b)| f64::from(a) * f64::from(b))
                    .sum::<f64>();
            let dot_rel = (rhs - lhs).abs() / lhs.abs().max(1.0);
            assert!(
                dot_rel < 1.0e-5,
                "prec={prec:?} adjoint dot mismatch: lhs={lhs:.6e} rhs={rhs:.6e} rel={dot_rel:.3e}"
            );

            let got_p0 = normal.psf(0, 0, 0).as_slice().expect("slice");
            let got_p2 = normal.psf(0, 2, 0).as_slice().expect("slice");
            assert!((normal.psf_sumwt(0, 0, 0) - sw_tot).abs() / sw_tot < 1.0e-6);
            assert!(slice_nrms(got_d0, &dft_d0) < 2.5e-4, "prec={prec:?} d0");
            assert!(slice_nrms(got_d1, &dft_d1) < 3.0e-4, "prec={prec:?} d1");
            assert!(slice_nrms(got_p0, &dft_p0) < 2.5e-4, "prec={prec:?} p0");
            assert!(slice_nrms(got_p2, &dft_p2) < 3.0e-4, "prec={prec:?} p2");

            let (res, _) = cpu
                .predict_and_grid_residual(
                    &store,
                    &model,
                    ModelPrescale::Unit,
                    ModeSet::DATA,
                    false,
                    &SerialRunner,
                )
                .expect("residual");
            let res_d0 = res.data(0, 0, 0).as_slice().expect("slice");
            let d0_norm = got_d0
                .iter()
                .map(|&x| f64::from(x).powi(2))
                .sum::<f64>()
                .sqrt();
            let r0_norm = res_d0
                .iter()
                .map(|&x| f64::from(x).powi(2))
                .sum::<f64>()
                .sqrt();
            assert!(
                r0_norm / d0_norm < 2.5e-4,
                "prec={prec:?} residual/dirty={:.3e}",
                r0_norm / d0_norm
            );
        }
    }

    #[test]
    fn iquv_cross_hand_folding_matches_exact_dft_and_adjointness() {
        let n = 48;
        let geom = test_geometry(n, 6.0);
        let pol = PolarizationRouting::compile(
            &[
                Correlation::RR,
                Correlation::RL,
                Correlation::LR,
                Correlation::LL,
            ],
            &[
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesQ,
                PolarizationCoordinate::StokesU,
                PolarizationCoordinate::StokesV,
            ],
        )
        .expect("iquv pol");
        let basis = Basis::Constant;
        let [dx, dy] = geom.image().increment_rad;
        let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());

        // Polarized off-axis sources with non-zero I, Q, U, V!
        let sources = [
            (24, 24, [1.2, 0.3, -0.2, 0.1]),
            (40, 12, [0.9, -0.4, 0.35, -0.15]),
            (6, 42, [0.8, 0.25, 0.45, 0.2]),
        ];
        let mut imgs = vec![Array2::<f32>::zeros((n, n)); 4];
        for &(ix, iy, stokes) in &sources {
            for p in 0..4 {
                imgs[p][[iy, ix]] = stokes[p] as f32;
            }
        }

        let mut seed = 99_u64;
        let n_vis = 400;
        let mut buf = SampleBuffer::with_capacity(4, n_vis);
        let mut dft_vis = Vec::with_capacity(n_vis);
        let mut w_max = 0.0_f64;
        for _ in 0..n_vis {
            let u = (lcg(&mut seed) - 0.5) * 18.0 * du;
            let v = (lcg(&mut seed) - 0.5) * 18.0 * du;
            let w = (lcg(&mut seed) - 0.5) * 4000.0;
            w_max = w_max.max(w.abs());
            let wt = 0.5 + lcg(&mut seed);
            let mut v_corrs = [Complex64::default(); 4];
            for &(ix, iy, [si, sq, su, sv]) in &sources {
                let l = (ix as f64 - (n / 2) as f64) * dx;
                let m = (iy as f64 - (n / 2) as f64) * dy;
                let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
                let e = Complex64::from_polar(1.0, TAU * (u * l + v * m + w * nm1));
                // Circular: RR = I + V, RL = Q + iU, LR = Q - iU, LL = I - V.
                v_corrs[0] += Complex64::new(si + sv, 0.0) * e;
                v_corrs[1] += Complex64::new(sq, su) * e;
                v_corrs[2] += Complex64::new(sq, -su) * e;
                v_corrs[3] += Complex64::new(si - sv, 0.0) * e;
            }
            dft_vis.push((u, v, w, wt, v_corrs));
            buf.push(
                Placement {
                    plane: 0,
                    u,
                    v,
                    w,
                    prediction_w_positive: w > 0.0,
                    phase: 0.0,
                    cf: CfKey::default(),
                    spectral: 0.0,
                    gradient: [0.0; 2],
                },
                &v_corrs.map(|c| Complex32::new((wt * c.re) as f32, (wt * c.im) as f32)),
                &[wt as f32; 4],
            );
        }

        let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
        let mut builder = WStackSampleStore::builder(plan.clone());
        let mut orig_map = Vec::new();
        builder
            .push_block(&buf.block(), Some(&mut orig_map))
            .expect("push");
        let store = builder.finish(&SerialRunner).expect("finish");
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images: imgs }],
        };

        let cpu = CpuWStacker::new(plan.clone(), GridPrecision::F64);
        let (res, preds_opt) = cpu
            .predict_and_grid_residual(
                &store,
                &model,
                ModelPrescale::Unit,
                ModeSet::DATA,
                true,
                &SerialRunner,
            )
            .expect("iquv residual");
        let dirty = cpu
            .grid_data_psf(&store, ModeSet::DATA_PSF, &SerialRunner)
            .expect("iquv dirty");
        let preds = preds_opt.expect("preds");

        // Verify predicted visibilities across all 4 correlations (RR, RL, LR, LL)!
        let partner = plan.polarization().conj_partner().expect("partner");
        let mut err_sq = 0.0_f64;
        let mut ref_sq = 0.0_f64;
        for (i, &(_u, _v, w, _wt, v_corrs)) in dft_vis.iter().enumerate() {
            let orig = orig_map[i] as usize;
            let ph_shift = plan.shift_phasor(w.abs());
            for g in 0..4 {
                let p = if w < 0.0 {
                    let pr = preds[orig * 4 + usize::from(partner[g])];
                    (Complex64::new(f64::from(pr.re), f64::from(pr.im)) * ph_shift).conj()
                } else {
                    let pr = preds[orig * 4 + g];
                    Complex64::new(f64::from(pr.re), f64::from(pr.im)) * ph_shift
                };
                err_sq += (p - v_corrs[g]).norm_sqr();
                ref_sq += v_corrs[g].norm_sqr();
            }
        }
        let vis_nrms = (err_sq / ref_sq).sqrt();
        assert!(vis_nrms < 2.5e-4, "IQUV vis_nrms={vis_nrms:.3e}");

        // Residual of exact polarized model must vanish across all 4 Stokes planes!
        for p in 0..4 {
            let d = dirty.data(0, 0, p).as_slice().expect("d");
            let r = res.data(0, 0, p).as_slice().expect("r");
            let d_norm: f64 = d.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
            let r_norm: f64 = r.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
            let ratio = r_norm / d_norm;
            assert!(
                ratio < 2.5e-4,
                "Stokes plane {p}: residual/dirty={ratio:.3e}"
            );
        }
    }

    #[test]
    fn admit_rule_and_dispatch_policy_match_widefield_thresholds() {
        let cell_rad = (5.0 / 3600.0_f64).to_radians();
        let rule = WAdmitRule::fixed(-cell_rad, 128);
        assert!(rule.admits(0.0));
        assert!(rule.admits(6_000.0));
        // Beyond max_uvw = 0.25 / cell_rad (~10,313 λ), owp >= 128 is dropped.
        assert!(!rule.admits(10_500.0));

        let pol_i = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("pol");
        let small = test_geometry(256, 6.75);
        assert!(
            !should_use_wstack(&small, Basis::Constant, &pol_i, Some(128), 6000.0, true),
            "small grids stay on WPlanes"
        );
        // VLA G55 geometry: 1280^2 (padded 1536^2), cell=8", w_max=5080 lam ->
        // w_max * delta_n ~ 3.13 <= 4.0 stays on WPlanes for exact CASA
        // WProjectFT (convSampling=4 / 1e-3 truncation) parity.
        let g55_cell_rad = (8.0 / 3600.0_f64).to_radians();
        let g55 = GridGeometry::new(
            ImageExtent {
                shape: [1280, 1280],
                increment_rad: [-g55_cell_rad, g55_cell_rad],
                reference_pixel: [640, 640],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("g55 geometry");
        assert!(
            !should_use_wstack(&g55, Basis::Constant, &pol_i, None, 5080.0, true),
            "G55 w_max*delta_n=3.13 (wprojplanes=-1) stays on WPlanes"
        );
        assert!(
            !should_use_wstack(
                &g55,
                Basis::Taylor {
                    terms: 2,
                    reference_hz: 1.579e9,
                },
                &pol_i,
                Some(132),
                5080.0,
                true,
            ),
            "G55 MTMFS w_max*delta_n=3.13 stays on WPlanes"
        );
        assert!(
            should_use_wstack(&g55, Basis::Constant, &pol_i, None, 7000.0, true),
            "same 1280^2 grid above 4.0 Fresnel turns (~4.31) dispatches to W-stacking"
        );
        let wide = test_geometry(4860, 6.75);
        assert!(
            should_use_wstack(
                &wide,
                Basis::Taylor {
                    terms: 2,
                    reference_hz: 320.0e6
                },
                &pol_i,
                Some(128),
                6000.0,
                true
            ),
            "3C129 widefield dispatches to W-stacking"
        );
        assert!(
            !should_use_wstack(&wide, Basis::Constant, &pol_i, Some(128), 100.0, true),
            "small-w stays on WPlanes"
        );
        assert!(
            !should_use_wstack(&wide, Basis::Constant, &pol_i, Some(1), 6000.0, true),
            "wprojplanes=1 stays on WPlanes"
        );
        assert!(
            !should_use_wstack(&wide, Basis::Constant, &pol_i, Some(128), 6000.0, false),
            "multi-domain stays on WPlanes"
        );
    }

    #[test]
    fn bounded_chunking_equals_resident_store() {
        let n = 48;
        let geom = test_geometry(n, 6.0);
        let pol = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("pol");
        let basis = Basis::Constant;
        let [dx, _] = geom.image().increment_rad;
        let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());
        let mut seed = 7_u64;
        let n_vis = 300;
        let mut full = SampleBuffer::with_capacity(2, n_vis);
        let mut c1 = SampleBuffer::with_capacity(2, n_vis / 2);
        let mut c2 = SampleBuffer::with_capacity(2, n_vis / 2);
        let mut w_max = 0.0_f64;
        for i in 0..n_vis {
            let u = (lcg(&mut seed) - 0.5) * 16.0 * du;
            let v = (lcg(&mut seed) - 0.5) * 16.0 * du;
            let w = (lcg(&mut seed) - 0.5) * 3500.0;
            w_max = w_max.max(w.abs());
            let wt = (0.5 + lcg(&mut seed)) as f32;
            let vis = Complex32::new(
                ((lcg(&mut seed) - 0.5) * 2.0) as f32 * wt,
                ((lcg(&mut seed) - 0.5) * 2.0) as f32 * wt,
            );
            let p = Placement {
                plane: 0,
                u,
                v,
                w,
                prediction_w_positive: w > 0.0,
                phase: 0.0,
                cf: CfKey::default(),
                spectral: 0.0,
                gradient: [0.0; 2],
            };
            full.push(p, &[vis, vis], &[wt, wt]);
            if i < n_vis / 2 {
                c1.push(p, &[vis, vis], &[wt, wt]);
            } else {
                c2.push(p, &[vis, vis], &[wt, wt]);
            }
        }
        let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
        let cpu = CpuWStacker::new(plan.clone(), GridPrecision::F64);

        let mut b_full = WStackSampleStore::builder(plan.clone());
        b_full.push_block(&full.block(), None).expect("full");
        let s_full = b_full.finish(&SerialRunner).expect("finish");
        let img_full = cpu
            .grid_data_psf(&s_full, ModeSet::DATA_PSF, &SerialRunner)
            .expect("grid full");

        let mut b1 = WStackSampleStore::builder(plan.clone());
        b1.push_block(&c1.block(), None).expect("c1");
        let s1 = b1.finish(&SerialRunner).expect("finish1");
        let img1 = cpu
            .grid_data_psf(&s1, ModeSet::DATA_PSF, &SerialRunner)
            .expect("grid1");

        let mut b2 = WStackSampleStore::builder(plan);
        b2.push_block(&c2.block(), None).expect("c2");
        let s2 = b2.finish(&SerialRunner).expect("finish2");
        let img2 = cpu
            .grid_data_psf(&s2, ModeSet::DATA_PSF, &SerialRunner)
            .expect("grid2");

        let sum_d: Vec<f32> = img1
            .data(0, 0, 0)
            .as_slice()
            .unwrap()
            .iter()
            .zip(img2.data(0, 0, 0).as_slice().unwrap())
            .map(|(&a, &b)| a + b)
            .collect();
        let ref_d = img_full.data(0, 0, 0).as_slice().unwrap();
        let mut err_sq = 0.0_f64;
        let mut ref_sq = 0.0_f64;
        for (&a, &b) in sum_d.iter().zip(ref_d) {
            err_sq += (f64::from(a) - f64::from(b)).powi(2);
            ref_sq += f64::from(b).powi(2);
        }
        assert!((err_sq / ref_sq).sqrt() < 1.0e-6);
        assert!(
            ((img1.psf_sumwt(0, 0, 0) + img2.psf_sumwt(0, 0, 0)) - img_full.psf_sumwt(0, 0, 0))
                .abs()
                < 1.0e-9
        );
    }

    fn exact_taylor_dft(
        geom: &GridGeometry,
        dft_vis: &[DftSample],
        data_terms: usize,
        psf_terms: usize,
    ) -> (Vec<Vec<f64>>, Vec<Vec<f64>>, Vec<f64>) {
        let [n, _] = geom.image().shape;
        let [dx, dy] = geom.image().increment_rad;
        let sumwt_terms = data_terms.max(psf_terms);
        let mut dft_data = vec![vec![0.0_f64; n * n]; data_terms];
        let mut dft_psf = vec![vec![0.0_f64; n * n]; psf_terms];
        let mut sumwt = vec![0.0_f64; sumwt_terms];
        for &(u, v, w, spec, wt, v_img, _phase_rot) in dft_vis {
            let mut power = 1.0_f64;
            for sw in &mut sumwt {
                *sw += wt * power;
                power *= spec;
            }
            let wv = v_img * wt;
            for y in 0..n {
                let m_c = (y as f64 - (n / 2) as f64) * dy;
                for x in 0..n {
                    let l_c = (x as f64 - (n / 2) as f64) * dx;
                    let nm1 = (1.0 - l_c * l_c - m_c * m_c).sqrt() - 1.0;
                    let ph = -TAU * (u * l_c + v * m_c + w * nm1);
                    let e = Complex64::from_polar(1.0, ph);
                    let dv = (wv * e).re;
                    let pv = (wt * e).re;
                    let cell = y * n + x;
                    let mut dp = 1.0_f64;
                    for plane in &mut dft_data {
                        plane[cell] += dv * dp;
                        dp *= spec;
                    }
                    let mut pp = 1.0_f64;
                    for plane in &mut dft_psf {
                        plane[cell] += pv * pp;
                        pp *= spec;
                    }
                }
            }
        }
        (dft_data, dft_psf, sumwt)
    }

    fn build_taylor_fixture(
        n: usize,
        nterms: u32,
        n_vis: usize,
        seed_init: u64,
    ) -> (
        GridGeometry,
        WStackPlan,
        WStackSampleStore,
        Vec<DftSample>,
        Vec<u32>,
        ModelImages,
    ) {
        let geom = test_geometry(n, 6.75);
        let pol = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("pol");
        let basis = Basis::Taylor {
            terms: nterms,
            reference_hz: 320.0e6,
        };
        let [dx, dy] = geom.image().increment_rad;
        let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());

        let coords = [(n / 2, n / 2), (n * 3 / 4, n / 3), (n / 8, n * 7 / 8)];
        let mut model_imgs = vec![Array2::<f32>::zeros((n, n)); nterms as usize];
        let mut seed = seed_init;
        let mut src_coeffs = Vec::with_capacity(coords.len());
        for &(ix, iy) in &coords {
            let coeffs: Vec<f64> = (0..nterms)
                .map(|t| {
                    let sign = if t % 2 == 0 { 1.0 } else { -1.0 };
                    sign * (0.4 + 0.8 * lcg(&mut seed)) / (1.0 + 0.5 * f64::from(t))
                })
                .collect();
            for (t, &c) in coeffs.iter().enumerate() {
                model_imgs[t][[iy, ix]] = c as f32;
            }
            src_coeffs.push((ix, iy, coeffs));
        }

        let mut buf = SampleBuffer::with_capacity(2, n_vis);
        let mut dft_vis = Vec::with_capacity(n_vis);
        let mut w_max = 0.0_f64;
        for i in 0..n_vis {
            let u = (lcg(&mut seed) - 0.5) * 18.0 * du;
            let v = (lcg(&mut seed) - 0.5) * 18.0 * du;
            let w = (lcg(&mut seed) - 0.5) * 5000.0;
            w_max = w_max.max(w.abs());
            // Asymmetric around 0 so odd-order sumwt moments are strictly non-zero.
            let spec = (lcg(&mut seed) - 0.35) * 1.0;
            let wxx = if i % 11 == 0 {
                0.0
            } else {
                0.5 + lcg(&mut seed)
            };
            let wyy = if i % 13 == 0 {
                0.0
            } else {
                0.5 + lcg(&mut seed)
            };
            let mut v_img = Complex64::default();
            for (ix, iy, coeffs) in &src_coeffs {
                let l = (*ix as f64 - (n / 2) as f64) * dx;
                let m = (*iy as f64 - (n / 2) as f64) * dy;
                let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
                let ph = TAU * (u * l + v * m + w * nm1);
                let mut amp = 0.0_f64;
                let mut p = 1.0_f64;
                for &c in coeffs {
                    amp += c * p;
                    p *= spec;
                }
                v_img += Complex64::from_polar(amp, ph);
            }
            dft_vis.push((u, v, w, spec, wxx + wyy, v_img, 0.0));
            buf.push(
                Placement {
                    plane: 0,
                    u,
                    v,
                    w,
                    prediction_w_positive: w > 0.0,
                    phase: 0.0,
                    cf: CfKey::default(),
                    spectral: spec as f32,
                    gradient: [0.0; 2],
                },
                &[
                    Complex32::new((wxx * v_img.re) as f32, (wxx * v_img.im) as f32),
                    Complex32::new((wyy * v_img.re) as f32, (wyy * v_img.im) as f32),
                ],
                &[wxx as f32, wyy as f32],
            );
        }

        let plan = WStackPlan::new(
            geom.clone(),
            basis,
            pol,
            w_max,
            None,
            WStackConfig::default(),
        );
        let mut builder = WStackSampleStore::builder(plan.clone());
        let mut orig_map = Vec::new();
        let accepted = builder
            .push_block_with_options(&buf.block(), true, Some(&mut orig_map))
            .expect("push");
        assert_eq!(accepted, n_vis);
        let store = builder.finish(&SerialRunner).expect("finish");
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images: model_imgs }],
        };
        (geom, plan, store, dft_vis, orig_map, model)
    }

    fn assert_taylor_moments_match_dft(
        normal: &crate::operator::NormalImages,
        dft_data: &[Vec<f64>],
        dft_psf: &[Vec<f64>],
        dft_sumwt: &[f64],
        modes: ModeSet,
        label: &str,
    ) {
        let exp_data = if modes.data { dft_data.len() } else { 0 };
        let exp_psf = if modes.psf { dft_psf.len() } else { 0 };
        assert_eq!(normal.data_terms, exp_data, "{label} data_terms");
        assert_eq!(normal.psf_terms, exp_psf, "{label} psf_terms");
        assert_eq!(normal.planes[0].data.len(), exp_data, "{label} data len");
        assert_eq!(normal.planes[0].psf.len(), exp_psf, "{label} psf len");

        for (t, expected) in dft_data.iter().enumerate().take(exp_data) {
            let got = normal.data(0, t, 0).as_slice().expect("data slice");
            assert!(
                got.iter().all(|v| v.is_finite()),
                "{label} data tt{t} non-finite"
            );
            let sw_ref = dft_sumwt[t];
            let sw_err = (normal.data_sumwt(0, t, 0) - sw_ref).abs() / sw_ref.abs().max(1.0e-12);
            assert!(sw_err < 1.0e-5, "{label} data sumwt tt{t} rel={sw_err:.3e}");
            let nrms = slice_nrms(got, expected);
            assert!(nrms < 4.0e-4, "{label} data tt{t} nrms={nrms:.3e}");
        }
        for (t, expected) in dft_psf.iter().enumerate().take(exp_psf) {
            let got = normal.psf(0, t, 0).as_slice().expect("psf slice");
            assert!(
                got.iter().all(|v| v.is_finite()),
                "{label} psf tt{t} non-finite"
            );
            let sw_ref = dft_sumwt[t];
            let sw_err = (normal.psf_sumwt(0, t, 0) - sw_ref).abs() / sw_ref.abs().max(1.0e-12);
            assert!(sw_err < 1.0e-5, "{label} psf sumwt tt{t} rel={sw_err:.3e}");
            let nrms = slice_nrms(got, expected);
            assert!(nrms < 4.0e-4, "{label} psf tt{t} nrms={nrms:.3e}");
        }
    }

    #[test]
    fn taylor_orders_1_to_5_and_9_match_exact_dft_across_modes_and_precisions() {
        let modes_list = [
            ("data_psf", ModeSet::DATA_PSF),
            ("data", ModeSet::DATA),
            ("psf", ModeSet::PSF),
        ];
        // Covers <= 8 ceiling (1..=3), combined overflow (4: 4+7=11),
        // PSF-only overflow (5: 9>8, 5+9=14), and data-only truncation (9: 9>8, 9+17=26).
        for (idx, nterms) in [1_u32, 2, 3, 4, 5, 9].into_iter().enumerate() {
            let n = if nterms == 9 { 32 } else { 40 };
            let n_vis = 220;
            let data_terms = nterms as usize;
            let psf_terms = 2 * data_terms - 1;
            let (geom, plan, store, dft_vis, _orig_map, _model) =
                build_taylor_fixture(n, nterms, n_vis, 1000 + idx as u64);
            let (dft_data, dft_psf, dft_sumwt) =
                exact_taylor_dft(&geom, &dft_vis, data_terms, psf_terms);
            for (t, &sw) in dft_sumwt.iter().enumerate() {
                assert!(
                    sw.abs() > 1.0e-4,
                    "nterms={nterms} sumwt[{t}]={sw} too small"
                );
            }
            for prec in [GridPrecision::F32, GridPrecision::F64] {
                let cpu = CpuWStacker::new(plan.clone(), prec);
                for (mode_name, modes) in modes_list {
                    let normal = cpu
                        .grid_data_psf(&store, modes, &SerialRunner)
                        .expect("grid");
                    let label = format!("nterms={nterms} {mode_name} {prec:?}");
                    assert_taylor_moments_match_dft(
                        &normal, &dft_data, &dft_psf, &dft_sumwt, modes, &label,
                    );
                }
                let empty = cpu
                    .grid_data_psf(
                        &store,
                        ModeSet {
                            data: false,
                            psf: false,
                            weight: false,
                        },
                        &SerialRunner,
                    )
                    .expect("none mode");
                assert_eq!(empty.data_terms, 0);
                assert_eq!(empty.psf_terms, 0);
                assert!(empty.planes[0].data.is_empty());
                assert!(empty.planes[0].psf.is_empty());
                assert!(empty.planes[0].sumwt.is_empty());
            }
        }
    }

    #[test]
    fn taylor_4term_residual_and_adjoint_law_hold_in_f32_and_f64() {
        let (_geom, plan, store, dft_vis, orig_map, model) = build_taylor_fixture(48, 4, 300, 4242);
        let m_slices: Vec<&[f32]> = model.planes[0]
            .images
            .iter()
            .map(|img| img.as_slice().expect("model slice"))
            .collect();
        for prec in [GridPrecision::F64, GridPrecision::F32] {
            let cpu = CpuWStacker::new(plan.clone(), prec);
            let dirty = cpu
                .grid_data_psf(&store, ModeSet::DATA_PSF, &SerialRunner)
                .expect("dirty");
            let (res, preds_opt) = cpu
                .predict_and_grid_residual(
                    &store,
                    &model,
                    ModelPrescale::Unit,
                    ModeSet::DATA_PSF,
                    true,
                    &SerialRunner,
                )
                .expect("residual");
            let preds = preds_opt.expect("preds");

            let mut lhs = 0.0_f64;
            for (i, &(_u, _v, w, _spec, wt, v_img, _)) in dft_vis.iter().enumerate() {
                if wt == 0.0 {
                    continue;
                }
                let pr = preds[orig_map[i] as usize];
                let p64 = Complex64::new(f64::from(pr.re), f64::from(pr.im));
                let ph = plan.shift_phasor(w.abs());
                let p_img = if w < 0.0 { (p64 * ph).conj() } else { p64 * ph };
                lhs += (p_img.conj() * (v_img * wt)).re;
            }
            let rhs: f64 = m_slices
                .iter()
                .enumerate()
                .map(|(t, ms)| {
                    let ds = dirty.data(0, t, 0).as_slice().expect("dirty slice");
                    ms.iter()
                        .zip(ds)
                        .map(|(&a, &b)| f64::from(a) * f64::from(b))
                        .sum::<f64>()
                })
                .sum();
            let dot_rel = (rhs - lhs).abs() / lhs.abs().max(1.0);
            assert!(dot_rel < 1.0e-5, "prec={prec:?} dot_rel={dot_rel:.3e}");

            for t in 0..4 {
                let d = dirty.data(0, t, 0).as_slice().expect("d");
                let r = res.data(0, t, 0).as_slice().expect("r");
                let d_norm = d.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
                let r_norm = r.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
                assert!(
                    r_norm / d_norm < 4.0e-4,
                    "prec={prec:?} tt{t} residual/dirty={:.3e}",
                    r_norm / d_norm
                );
            }
            for t in 0..7 {
                let p_dirty = dirty.psf(0, t, 0).as_slice().expect("pd");
                let p_res = res.psf(0, t, 0).as_slice().expect("pr");
                assert_eq!(
                    p_dirty, p_res,
                    "prec={prec:?} psf tt{t} changed on residual"
                );
            }
        }
    }

    #[test]
    fn taylor_4term_iquv_reuses_term_buffer_across_gpols() {
        let n = 32;
        let geom = test_geometry(n, 6.0);
        let pol = PolarizationRouting::compile(
            &[
                Correlation::RR,
                Correlation::RL,
                Correlation::LR,
                Correlation::LL,
            ],
            &[
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesQ,
                PolarizationCoordinate::StokesU,
                PolarizationCoordinate::StokesV,
            ],
        )
        .expect("iquv pol");
        let basis = Basis::Taylor {
            terms: 4,
            reference_hz: 320.0e6,
        };
        let [dx, dy] = geom.image().increment_rad;
        let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());
        let src = [
            (16, 16, [1.0, 0.3, -0.2, 0.15]),
            (24, 10, [-0.5, 0.25, 0.3, -0.1]),
            (6, 26, [0.4, -0.2, 0.1, 0.2]),
            (12, 20, [-0.3, 0.15, -0.25, 0.1]),
        ];
        let mut imgs = vec![Array2::<f32>::zeros((n, n)); 16];
        for (t, &(ix, iy, stokes)) in src.iter().enumerate() {
            for p in 0..4 {
                imgs[t * 4 + p][[iy, ix]] = stokes[p] as f32;
            }
        }
        let mut seed = 777_u64;
        let n_vis = 240;
        let mut buf = SampleBuffer::with_capacity(4, n_vis);
        let mut w_max = 0.0_f64;
        for _ in 0..n_vis {
            let u = (lcg(&mut seed) - 0.5) * 14.0 * du;
            let v = (lcg(&mut seed) - 0.5) * 14.0 * du;
            let w = (lcg(&mut seed) - 0.5) * 3500.0;
            w_max = w_max.max(w.abs());
            let spec = (lcg(&mut seed) - 0.35) * 1.0;
            let wt = 0.5 + lcg(&mut seed);
            let mut v_corrs = [Complex64::default(); 4];
            // Source `t` contributes solely to Taylor term `t` (`spec^t`).
            let mut p = 1.0_f64;
            for &(ix, iy, [si, sq, su, sv]) in &src {
                let l = (ix as f64 - (n / 2) as f64) * dx;
                let m = (iy as f64 - (n / 2) as f64) * dy;
                let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
                let e = Complex64::from_polar(p, TAU * (u * l + v * m + w * nm1));
                v_corrs[0] += Complex64::new(si + sv, 0.0) * e;
                v_corrs[1] += Complex64::new(sq, su) * e;
                v_corrs[2] += Complex64::new(sq, -su) * e;
                v_corrs[3] += Complex64::new(si - sv, 0.0) * e;
                p *= spec;
            }
            buf.push(
                Placement {
                    plane: 0,
                    u,
                    v,
                    w,
                    prediction_w_positive: w > 0.0,
                    phase: 0.0,
                    cf: CfKey::default(),
                    spectral: spec as f32,
                    gradient: [0.0; 2],
                },
                &v_corrs.map(|c| Complex32::new((wt * c.re) as f32, (wt * c.im) as f32)),
                &[wt as f32; 4],
            );
        }
        let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
        let mut builder = WStackSampleStore::builder(plan.clone());
        builder.push_block(&buf.block(), None).expect("push");
        let store = builder.finish(&SerialRunner).expect("finish");
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images: imgs }],
        };
        let cpu = CpuWStacker::new(plan, GridPrecision::F64);
        let dirty = cpu
            .grid_data_psf(&store, ModeSet::DATA_PSF, &SerialRunner)
            .expect("iquv dirty");
        let (res, _) = cpu
            .predict_and_grid_residual(
                &store,
                &model,
                ModelPrescale::Unit,
                ModeSet::DATA_PSF,
                false,
                &SerialRunner,
            )
            .expect("iquv residual");
        assert_eq!(dirty.data_terms, 4);
        assert_eq!(dirty.psf_terms, 7);
        for t in 0..4 {
            for p in 0..4 {
                let d = dirty.data(0, t, p).as_slice().expect("d");
                let r = res.data(0, t, p).as_slice().expect("r");
                let d_norm = d.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
                let r_norm = r.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
                assert!(
                    r_norm / d_norm < 4.0e-4,
                    "iquv tt{t} stokes{p}: residual/dirty={:.3e}",
                    r_norm / d_norm
                );
            }
        }
    }
}
