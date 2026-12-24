// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for [`casa_imaging_metal::MetalWStacker`]: 4-step
//! Stockham 2D `f32` FFT parity, TG-tiled ES gridding/degridding parity
//! against `CpuWStacker(F64)`, full Stokes `IQUV` cross-hand folding,
//! non-2-3-5 radix CPU-FFTW fallback, and `OwnerBytes` memory accounting.

use std::f64::consts::TAU;
use std::time::Instant;

use casa_core::Correlation;
use casa_imaging_metal::{MetalWStacker, available, device_bytes, wstack_layer_bytes};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CfKey, CpuWStacker, DeviceWStacker, GridGeometry, GridPadding, GridPrecision,
    ImageExtent, ModeSet, ModelImages, ModelPlane, ModelPrescale, PaddingFactor, Placement,
    PolarizationRouting, SampleBuffer, TaskRunner, WStackConfig, WStackPlan, WStackSampleStore,
};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

struct Serial;
impl TaskRunner for Serial {
    fn run_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        items
            .iter_mut()
            .enumerate()
            .try_for_each(|(i, item)| op(i, item))
    }
}

fn lcg(state: &mut u64) -> f64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    ((*state >> 11) as f64) / ((1_u64 << 53) as f64)
}

fn nrms_f32(a: &[f32], b: &[f32]) -> f64 {
    let mut err = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (&x, &y) in a.iter().zip(b) {
        let d = f64::from(x) - f64::from(y);
        err += d * d;
        ref_sq += f64::from(y) * f64::from(y);
    }
    if ref_sq == 0.0 {
        err.sqrt()
    } else {
        (err / ref_sq).sqrt()
    }
}

fn nrms_c32(a: &[Complex32], b: &[Complex32]) -> f64 {
    let mut err = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (&x, &y) in a.iter().zip(b) {
        let dr = f64::from(x.re) - f64::from(y.re);
        let di = f64::from(x.im) - f64::from(y.im);
        err += dr * dr + di * di;
        ref_sq += f64::from(y.re) * f64::from(y.re) + f64::from(y.im) * f64::from(y.im);
    }
    if ref_sq == 0.0 {
        err.sqrt()
    } else {
        (err / ref_sq).sqrt()
    }
}

fn make_mtmfs_case(
    n: usize,
    padding: GridPadding,
    fov_deg: f64,
    n_vis: usize,
) -> (WStackPlan, WStackSampleStore, ModelImages) {
    let cell_rad = fov_deg.to_radians() / n as f64;
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        padding,
    )
    .expect("geometry");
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

    let sources = [
        (n / 2, n / 2, 1.50, -0.90),
        (n * 3 / 4, n / 3, 0.85, -0.50),
        (n / 8, n * 7 / 8, 0.95, -0.60),
        (n * 7 / 8, n * 7 / 8, 0.75, -0.45),
    ];
    let mut m0 = Array2::<f32>::zeros((n, n));
    let mut m1 = Array2::<f32>::zeros((n, n));
    for &(ix, iy, f0, f1) in &sources {
        m0[[iy, ix]] = f0 as f32;
        m1[[iy, ix]] = f1 as f32;
    }

    let mut seed = 1337_u64;
    let mut buf = SampleBuffer::with_capacity(2, n_vis);
    let mut w_max = 0.0_f64;
    for _ in 0..n_vis {
        let u = (lcg(&mut seed) - 0.5) * (n as f64 * 0.4) * du;
        let v = (lcg(&mut seed) - 0.5) * (n as f64 * 0.4) * du;
        let w = (lcg(&mut seed) - 0.5) * 6000.0;
        w_max = w_max.max(w.abs());
        let spec = (lcg(&mut seed) - 0.5) * 0.30;
        let wxx = 0.5 + lcg(&mut seed);
        let wyy = 0.5 + lcg(&mut seed);

        let mut v_img = Complex64::default();
        for &(ix, iy, f0, f1) in &sources {
            let l = (ix as f64 - (n / 2) as f64) * dx;
            let m = (iy as f64 - (n / 2) as f64) * dy;
            let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
            let ph = TAU * (u * l + v * m + w * nm1);
            v_img += Complex64::from_polar(f0 + spec * f1, ph);
        }
        // Add a faint unmodeled residual component so residual images are non-zero.
        let v_noise = Complex64::new((lcg(&mut seed) - 0.5) * 0.15, (lcg(&mut seed) - 0.5) * 0.15);
        let v_tot = v_img + v_noise;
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
                Complex32::new((wxx * v_tot.re) as f32, (wxx * v_tot.im) as f32),
                Complex32::new((wyy * v_tot.re) as f32, (wyy * v_tot.im) as f32),
            ],
            &[wxx as f32, wyy as f32],
        );
    }

    let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
    let mut builder = WStackSampleStore::builder(plan.clone());
    builder.push_block(&buf.block(), None).expect("push");
    let store = builder.finish(&Serial).expect("finish");
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: vec![m0, m1],
        }],
    };
    (plan, store, model)
}

#[test]
fn metal_wstacker_mtmfs_stokes_i_matches_cpu_f64_across_sizes_and_fallback() {
    if !available() {
        return;
    }
    // Exercise multiple smooth 2-3-5 grid shapes (powers of 2, mixed 2*3*5: 80, 120, 150, 300).
    for &n in &[64_usize, 100, 128, 250] {
        let (plan, store, model) = make_mtmfs_case(
            n,
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
            6.75,
            800,
        );
        let cpu = CpuWStacker::new(plan.clone(), GridPrecision::F64);
        let cpu_dp = cpu
            .grid_data_psf(&store, ModeSet::DATA_PSF, &Serial)
            .expect("cpu dp");
        let (cpu_res, cpu_pred) = cpu
            .predict_and_grid_residual(
                &store,
                &model,
                ModelPrescale::Unit,
                ModeSet::DATA,
                true,
                &Serial,
            )
            .expect("cpu res");
        let cpu_pred = cpu_pred.expect("cpu pred");

        {
            let mut metal = MetalWStacker::new(plan.clone(), 2, false).expect("metal");
            assert!(
                metal.uses_gpu_fft(),
                "CasaComposite grid {:?} must use GPU 4-step Stockham FFT",
                plan.geometry().grid_shape()
            );
            assert!(
                metal.device_bytes() <= wstack_layer_bytes(&plan, ModeSet::DATA_PSF),
                "device_bytes={} exceeds budget={}",
                metal.device_bytes(),
                wstack_layer_bytes(&plan, ModeSet::DATA_PSF)
            );

            for force_fallback in [false, true] {
                if force_fallback {
                    metal.force_cpu_fft_fallback().expect("fallback");
                    assert!(!metal.uses_gpu_fft());
                }
                let gpu_dp = metal
                    .grid_data_psf(&store, ModeSet::DATA_PSF)
                    .expect("gpu dp");
                let (gpu_res, gpu_pred) = metal
                    .predict_and_grid_residual(
                        &store,
                        &model,
                        ModelPrescale::Unit,
                        ModeSet::DATA,
                        true,
                    )
                    .expect("gpu res");
                let gpu_pred = gpu_pred.expect("gpu pred");

                let cpu32 = CpuWStacker::new(plan.clone(), GridPrecision::F32);
                let cpu32_dp = cpu32
                    .grid_data_psf(&store, ModeSet::DATA_PSF, &Serial)
                    .expect("cpu32 dp");
                let (cpu32_res, _) = cpu32
                    .predict_and_grid_residual(
                        &store,
                        &model,
                        ModelPrescale::Unit,
                        ModeSet::DATA,
                        false,
                        &Serial,
                    )
                    .expect("cpu32 res");
                let pred_err = nrms_c32(&gpu_pred, &cpu_pred);
                let d0_err = nrms_f32(
                    gpu_dp.data(0, 0, 0).as_slice().unwrap(),
                    cpu_dp.data(0, 0, 0).as_slice().unwrap(),
                );
                let d1_err = nrms_f32(
                    gpu_dp.data(0, 1, 0).as_slice().unwrap(),
                    cpu_dp.data(0, 1, 0).as_slice().unwrap(),
                );
                let r0_err = nrms_f32(
                    gpu_res.data(0, 0, 0).as_slice().unwrap(),
                    cpu_res.data(0, 0, 0).as_slice().unwrap(),
                );
                let r1_err = nrms_f32(
                    gpu_res.data(0, 1, 0).as_slice().unwrap(),
                    cpu_res.data(0, 1, 0).as_slice().unwrap(),
                );
                let p0_err = nrms_f32(
                    gpu_dp.psf(0, 0, 0).as_slice().unwrap(),
                    cpu_dp.psf(0, 0, 0).as_slice().unwrap(),
                );
                let d0_32 = nrms_f32(
                    cpu32_dp.data(0, 0, 0).as_slice().unwrap(),
                    cpu_dp.data(0, 0, 0).as_slice().unwrap(),
                );
                let r0_32 = nrms_f32(
                    cpu32_res.data(0, 0, 0).as_slice().unwrap(),
                    cpu_res.data(0, 0, 0).as_slice().unwrap(),
                );
                let gpu_vs_c32_d0 = nrms_f32(
                    gpu_dp.data(0, 0, 0).as_slice().unwrap(),
                    cpu32_dp.data(0, 0, 0).as_slice().unwrap(),
                );
                let gpu_vs_c32_r0 = nrms_f32(
                    gpu_res.data(0, 0, 0).as_slice().unwrap(),
                    cpu32_res.data(0, 0, 0).as_slice().unwrap(),
                );
                eprintln!(
                    "n={n} fb={force_fallback}: pred={pred_err:.3e} d0={d0_err:.3e} d1={d1_err:.3e} r0={r0_err:.3e} r1={r1_err:.3e} p0={p0_err:.3e} | c32_vs_64(d0={d0_32:.3e} r0={r0_32:.3e}) | gpu_vs_c32(d0={gpu_vs_c32_d0:.3e} r0={gpu_vs_c32_r0:.3e})"
                );
                assert!(
                    pred_err < 1.0e-4,
                    "n={n} fallback={force_fallback} pred_err={pred_err:.3e}"
                );
                for t in 0..2 {
                    let d_err = nrms_f32(
                        gpu_dp.data(0, t, 0).as_slice().unwrap(),
                        cpu_dp.data(0, t, 0).as_slice().unwrap(),
                    );
                    let r_err = nrms_f32(
                        gpu_res.data(0, t, 0).as_slice().unwrap(),
                        cpu_res.data(0, t, 0).as_slice().unwrap(),
                    );
                    let dirty_norm: f64 = cpu_dp
                        .data(0, t, 0)
                        .as_slice()
                        .unwrap()
                        .iter()
                        .map(|&v| f64::from(v).powi(2))
                        .sum::<f64>()
                        .sqrt();
                    let res_diff: f64 = gpu_res
                        .data(0, t, 0)
                        .as_slice()
                        .unwrap()
                        .iter()
                        .zip(cpu_res.data(0, t, 0).as_slice().unwrap())
                        .map(|(&a, &b)| (f64::from(a) - f64::from(b)).powi(2))
                        .sum::<f64>()
                        .sqrt();
                    assert!(
                        d_err < 1.0e-4,
                        "n={n} fallback={force_fallback} data t={t} nrms={d_err:.3e}"
                    );
                    assert!(
                        res_diff / dirty_norm < 1.0e-4,
                        "n={n} fallback={force_fallback} res t={t} diff/dirty={:.3e} (r_err={r_err:.3e})",
                        res_diff / dirty_norm
                    );
                }
                for t in 0..3 {
                    let p_err = nrms_f32(
                        gpu_dp.psf(0, t, 0).as_slice().unwrap(),
                        cpu_dp.psf(0, t, 0).as_slice().unwrap(),
                    );
                    assert!(
                        p_err < 1.0e-4,
                        "n={n} fallback={force_fallback} psf t={t} nrms={p_err:.3e}"
                    );
                }
            }
        }
        // Dropping `metal` releases every tracked buffer it allocated.
        let _ = device_bytes();
    }
}

#[test]
fn metal_wstacker_iquv_cross_hand_matches_cpu_f64() {
    if !available() {
        return;
    }
    let n = 64;
    let cell_rad = 6.0_f64.to_radians() / n as f64;
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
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
    .expect("pol");
    let basis = Basis::Constant;
    let [dx, dy] = geom.image().increment_rad;
    let du = 1.0 / (geom.grid_shape()[0] as f64 * dx.abs());

    let sources = [
        (32, 32, [1.3, 0.35, -0.25, 0.15]),
        (48, 16, [0.9, -0.4, 0.30, -0.10]),
        (10, 52, [0.7, 0.25, 0.40, 0.20]),
    ];
    let mut imgs = vec![Array2::<f32>::zeros((n, n)); 4];
    for &(ix, iy, stokes) in &sources {
        for p in 0..4 {
            imgs[p][[iy, ix]] = stokes[p] as f32;
        }
    }

    let mut seed = 555_u64;
    let n_vis = 600;
    let mut buf = SampleBuffer::with_capacity(4, n_vis);
    let mut w_max = 0.0_f64;
    for _ in 0..n_vis {
        let u = (lcg(&mut seed) - 0.5) * 24.0 * du;
        let v = (lcg(&mut seed) - 0.5) * 24.0 * du;
        let w = (lcg(&mut seed) - 0.5) * 4500.0;
        w_max = w_max.max(w.abs());
        let wt = 0.5 + lcg(&mut seed);
        let mut v_corrs = [Complex64::default(); 4];
        for &(ix, iy, [si, sq, su, sv]) in &sources {
            let l = (ix as f64 - (n / 2) as f64) * dx;
            let m = (iy as f64 - (n / 2) as f64) * dy;
            let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
            let e = Complex64::from_polar(1.0, TAU * (u * l + v * m + w * nm1));
            v_corrs[0] += Complex64::new(si + sv, 0.0) * e;
            v_corrs[1] += Complex64::new(sq, su) * e;
            v_corrs[2] += Complex64::new(sq, -su) * e;
            v_corrs[3] += Complex64::new(si - sv, 0.0) * e;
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
                spectral: 0.0,
                gradient: [0.0; 2],
            },
            &v_corrs.map(|c| Complex32::new((wt * c.re) as f32, (wt * c.im) as f32)),
            &[wt as f32; 4],
        );
    }

    let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
    let mut builder = WStackSampleStore::builder(plan.clone());
    builder.push_block(&buf.block(), None).expect("push");
    let store = builder.finish(&Serial).expect("finish");
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images: imgs }],
    };

    let cpu = CpuWStacker::new(plan.clone(), GridPrecision::F64);
    let cpu_dp = cpu
        .grid_data_psf(&store, ModeSet::DATA_PSF, &Serial)
        .expect("cpu dp");
    let (cpu_res, cpu_pred) = cpu
        .predict_and_grid_residual(
            &store,
            &model,
            ModelPrescale::Unit,
            ModeSet::DATA,
            true,
            &Serial,
        )
        .expect("cpu res");

    let mut metal = MetalWStacker::new(plan.clone(), 2, false).expect("metal");
    assert!(metal.uses_gpu_fft());
    let gpu_dp = metal
        .grid_data_psf(&store, ModeSet::DATA_PSF)
        .expect("gpu dp");
    let (gpu_res, gpu_pred) = metal
        .predict_and_grid_residual(&store, &model, ModelPrescale::Unit, ModeSet::DATA, true)
        .expect("gpu res");

    let pred_err = nrms_c32(gpu_pred.as_deref().unwrap(), cpu_pred.as_deref().unwrap());
    assert!(pred_err < 1.0e-4, "IQUV pred_err={pred_err:.3e}");
    for p in 0..4 {
        let d_err = nrms_f32(
            gpu_dp.data(0, 0, p).as_slice().unwrap(),
            cpu_dp.data(0, 0, p).as_slice().unwrap(),
        );
        let p_err = nrms_f32(
            gpu_dp.psf(0, 0, p).as_slice().unwrap(),
            cpu_dp.psf(0, 0, p).as_slice().unwrap(),
        );
        let r_err = nrms_f32(
            gpu_res.data(0, 0, p).as_slice().unwrap(),
            cpu_res.data(0, 0, p).as_slice().unwrap(),
        );
        assert!(d_err < 1.0e-4, "IQUV pol={p} data nrms={d_err:.3e}");
        assert!(p_err < 1.0e-4, "IQUV pol={p} psf nrms={p_err:.3e}");
        // Exact model residual is ~1e-4 of dirty, so check absolute norm relative to dirty.
        let dirty_norm: f64 = cpu_dp
            .data(0, 0, p)
            .as_slice()
            .unwrap()
            .iter()
            .map(|&v| f64::from(v).powi(2))
            .sum::<f64>()
            .sqrt();
        let res_diff: f64 = gpu_res
            .data(0, 0, p)
            .as_slice()
            .unwrap()
            .iter()
            .zip(cpu_res.data(0, 0, p).as_slice().unwrap())
            .map(|(&a, &b)| (f64::from(a) - f64::from(b)).powi(2))
            .sum::<f64>()
            .sqrt();
        assert!(
            res_diff / dirty_norm < 1.0e-4,
            "IQUV pol={p} res_diff/dirty={:.3e} (r_err={r_err:.3e})",
            res_diff / dirty_norm
        );
    }
}

#[test]
fn metal_wstacker_non_235_radix_uses_cpu_fft_fallback_cleanly() {
    if !available() {
        return;
    }
    // `56 = 7 * 8` with `GridPadding::None` -> `56x56` (prime factor 7!).
    let (plan, store, model) = make_mtmfs_case(56, GridPadding::None, 6.0, 400);
    let [gx, gy] = plan.geometry().grid_shape();
    assert_eq!(
        gx % 7,
        0,
        "expected grid axis divisible by 7, got {gx}x{gy}"
    );

    let cpu = CpuWStacker::new(plan.clone(), GridPrecision::F64);
    let cpu_dp = cpu
        .grid_data_psf(&store, ModeSet::DATA_PSF, &Serial)
        .expect("cpu dp");
    let cpu_pred = cpu
        .predict_shifted(&store, &model, ModelPrescale::Unit, &Serial)
        .expect("cpu pred");

    let mut metal = MetalWStacker::new(plan.clone(), 2, false).expect("metal");
    assert!(
        !metal.uses_gpu_fft(),
        "prime factor 7 must cleanly select CPU-FFTW fallback"
    );
    let gpu_dp = metal
        .grid_data_psf(&store, ModeSet::DATA_PSF)
        .expect("gpu dp");
    let gpu_pred = metal
        .predict_shifted(&store, &model, ModelPrescale::Unit)
        .expect("gpu pred");

    // With `GridPadding::None` (`sigma_uv = 1.0`), the outer 1-pixel Nyquist rim
    // (`|f| = 0.5`) has `1/Psi(0.5) ~ 1e3` amplifying `f32` vs `f64` rounding;
    // compare against `CpuWStacker(F32)` over the full image and `CpuWStacker(F64)`
    // over the interior `[4..52, 4..52]` (`|f| <= 0.43`).
    let cpu32 = CpuWStacker::new(plan.clone(), GridPrecision::F32);
    let cpu32_dp = cpu32
        .grid_data_psf(&store, ModeSet::DATA_PSF, &Serial)
        .expect("cpu32 dp");
    let pred_err = nrms_c32(&gpu_pred, &cpu_pred);
    let inner = |arr: &Array2<f32>| -> Vec<f32> {
        let mut out = Vec::with_capacity(48 * 48);
        for y in 4..52 {
            for x in 4..52 {
                out.push(arr[[y, x]]);
            }
        }
        out
    };
    let d0_inner_err = nrms_f32(&inner(gpu_dp.data(0, 0, 0)), &inner(cpu_dp.data(0, 0, 0)));
    let p0_inner_err = nrms_f32(&inner(gpu_dp.psf(0, 0, 0)), &inner(cpu_dp.psf(0, 0, 0)));
    let d0_f32_err = nrms_f32(
        gpu_dp.data(0, 0, 0).as_slice().unwrap(),
        cpu32_dp.data(0, 0, 0).as_slice().unwrap(),
    );
    eprintln!(
        "non_235 (56x56): pred={pred_err:.3e} d0_inner={d0_inner_err:.3e} p0_inner={p0_inner_err:.3e} d0_vs_c32={d0_f32_err:.3e}"
    );
    assert!(pred_err < 1.0e-4, "pred={pred_err:.3e}");
    assert!(d0_inner_err < 1.0e-4, "d0_inner={d0_inner_err:.3e}");
    assert!(p0_inner_err < 1.0e-4, "p0_inner={p0_inner_err:.3e}");
}

#[test]
fn metal_wstacker_multi_chunk_return_predictions_reallocates_fft_scratch() {
    if !available() {
        return;
    }
    let (plan, store, model) = make_mtmfs_case(
        64,
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        6.75,
        400,
    );
    let mut metal = MetalWStacker::new(plan, 2, false).expect("metal");
    assert!(metal.uses_gpu_fft());

    // First chunk releases `layer_grids` + `fft_tmp` before host copy of `pred_buf`.
    let (res1, pred1) = metal
        .predict_and_grid_residual(&store, &model, ModelPrescale::Unit, ModeSet::DATA, true)
        .expect("chunk 1 predict_and_grid_residual");
    // Second chunk must cleanly re-allocate both `layer_grids` and `fft_tmp`.
    let (res2, pred2) = metal
        .predict_and_grid_residual(&store, &model, ModelPrescale::Unit, ModeSet::DATA, true)
        .expect("chunk 2 predict_and_grid_residual");

    let pred_err = nrms_c32(pred1.as_deref().unwrap(), pred2.as_deref().unwrap());
    assert!(
        pred_err < 1.0e-6,
        "repeated GPU prediction mismatch: {pred_err:.3e}"
    );
    for t in 0..2 {
        let r_err = nrms_f32(
            res1.data(0, t, 0).as_slice().unwrap(),
            res2.data(0, t, 0).as_slice().unwrap(),
        );
        assert!(
            r_err < 1.0e-5,
            "repeated GPU residual t={t} mismatch: {r_err:.3e}"
        );
    }
}

#[test]
#[ignore = "M4 5832^2 GPU 4-step Stockham FFT + TG-tile microbenchmark"]
fn bench_metal_wstacker_5832_3c129_shape() {
    if !available() {
        return;
    }
    // Exact 3C129 geometry: 4860^2 padded 5832^2 (72 * 81), cell=5.0", w_max=6000, nterms=2.
    let n = 4860;
    let cell_rad = (5.0 / 3600.0_f64).to_radians();
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    assert_eq!(geom.grid_shape(), [5832, 5832]);
    let pol = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("pol");
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 320.0e6,
    };
    let plan = WStackPlan::new(
        geom.clone(),
        basis,
        pol,
        6000.0,
        None,
        WStackConfig::default(),
    );
    eprintln!(
        "3C129 plan: grid={:?}, n_w={}, n_buckets={}, w_uv={}, w_w={}, layer_bytes_data={:.2} GB, layer_bytes_dp={:.2} GB",
        plan.geometry().grid_shape(),
        plan.n_w(),
        plan.n_buckets(),
        plan.uv_kernel().width,
        plan.w_kernel().width,
        wstack_layer_bytes(&plan, ModeSet::DATA) as f64 / 1e9,
        wstack_layer_bytes(&plan, ModeSet::DATA_PSF) as f64 / 1e9,
    );

    // Populate 2M synthetic visibilities across all w-layers to measure full 34-layer FFT + grid/degrid!
    let mut seed = 42_u64;
    let n_vis = 2_000_000_usize;
    let [dx, _] = geom.image().increment_rad;
    let du = 1.0 / (5832.0 * dx.abs());
    let mut buf = SampleBuffer::with_capacity(2, n_vis);
    for _ in 0..n_vis {
        let u = (lcg(&mut seed) - 0.5) * 2000.0 * du;
        let v = (lcg(&mut seed) - 0.5) * 2000.0 * du;
        let w = (lcg(&mut seed) - 0.5) * 12000.0;
        let spec = ((lcg(&mut seed) - 0.5) * 0.30) as f32;
        buf.push(
            Placement {
                plane: 0,
                u,
                v,
                w,
                prediction_w_positive: w > 0.0,
                phase: 0.0,
                cf: CfKey::default(),
                spectral: spec,
                gradient: [0.0; 2],
            },
            &[Complex32::new(1.0, 0.2), Complex32::new(1.0, 0.2)],
            &[1.0, 1.0],
        );
    }
    let mut builder = WStackSampleStore::builder(plan.clone());
    builder.push_block(&buf.block(), None).expect("push");
    let store = builder.finish(&Serial).expect("finish");

    let mut m0 = Array2::<f32>::zeros((n, n));
    let mut m1 = Array2::<f32>::zeros((n, n));
    m0[[n / 2, n / 2]] = 1.0;
    m1[[n / 2, n / 2]] = -0.5;
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: vec![m0, m1],
        }],
    };

    let mut metal = MetalWStacker::new(plan.clone(), 4, true).expect("metal");
    assert!(metal.uses_gpu_fft());
    let t0 = Instant::now();
    let (_res, _) = metal
        .predict_and_grid_residual(&store, &model, ModelPrescale::Unit, ModeSet::DATA, false)
        .expect("res");
    let dt = t0.elapsed().as_secs_f64();
    eprintln!(
        "5832^2 34-layer 2-term residual (136 2D FFTs + 2M samples): {:.2}s ({:.1} ms/FFT equiv)",
        dt,
        dt * 1000.0 / (4.0 * plan.n_w() as f64)
    );
}
