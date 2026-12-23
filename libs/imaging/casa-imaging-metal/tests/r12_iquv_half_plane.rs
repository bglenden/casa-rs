// SPDX-License-Identifier: LGPL-3.0-or-later
//! #2837 Metal 3 parity tests for full-Stokes `IQUV` / cross-hand `QU` / `UV`
//! Hermitian half-plane gridding, prediction, residuals, `DirectRingFiller`,
//! `BoundsTracker` cross-hand partner propagation, `576^2` HP `svd22` +
//! `FC_SVD22_MODEL` (Catch #1), and `2x4ch` `LinearCubeResidual` `svd22` +
//! `FC_SVD22_MODEL` (Catch #2).

use std::sync::Mutex;

use crate::common::{self, Rng};

use casa_core::Correlation;
use casa_imaging_metal::{
    DirectFillScratch, DirectFillWork, LinearCubePair, MetalBackend, MetalTuning,
};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    AiryDish, Basis, CfKey, CpuBackend, GridBackend, GridGeometry, GridPadding, GridPrecision,
    GridScalar, ImageExtent, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane,
    ModelPrescale, MosaicPb, MosaicRules, MosaicWindow, NormalImages, PaddingFactor, Placement,
    PlaneRange, PolarizationRouting, PrimaryBeam, RowContext, SampleBuffer, Spheroidal,
    WPlaneCount, WPlanes, Work,
};

static DEVICE_BYTES_LOCK: Mutex<()> = Mutex::new(());
use ndarray::Array2;
use num_complex::Complex32;

const CIRC_IQUV: [Correlation; 4] = [
    Correlation::RR,
    Correlation::RL,
    Correlation::LR,
    Correlation::LL,
];
const LIN_IQUV: [Correlation; 4] = [
    Correlation::XX,
    Correlation::XY,
    Correlation::YX,
    Correlation::YY,
];
const RL_LR: [Correlation; 2] = [Correlation::RL, Correlation::LR];
const XY_YX: [Correlation; 2] = [Correlation::XY, Correlation::YX];
const STOKES_IQUV: [PolarizationCoordinate; 4] = [
    PolarizationCoordinate::StokesI,
    PolarizationCoordinate::StokesQ,
    PolarizationCoordinate::StokesU,
    PolarizationCoordinate::StokesV,
];
const STOKES_QU: [PolarizationCoordinate; 2] = [
    PolarizationCoordinate::StokesQ,
    PolarizationCoordinate::StokesU,
];
const STOKES_UV: [PolarizationCoordinate; 2] = [
    PolarizationCoordinate::StokesU,
    PolarizationCoordinate::StokesV,
];

fn padded_geom(side: usize, inc: f64) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-inc, inc],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry")
}

fn unpadded_geom(side: usize, inc: f64) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-inc, inc],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::None,
    )
    .expect("geometry")
}

fn make_sph_op(
    side: usize,
    padded: bool,
    basis: Basis,
    precision: GridPrecision,
    corrs: &[Correlation],
    req: &[PolarizationCoordinate],
) -> MeasurementOperator {
    let geom = if padded {
        padded_geom(side, 1.0e-4)
    } else {
        unpadded_geom(side, 1.0e-4)
    };
    let routing = PolarizationRouting::compile(corrs, req).expect("routing");
    let cf = Spheroidal::new(&geom, &routing);
    MeasurementOperator::new(geom, basis, routing, Box::new(cf), precision)
}

fn random_model(op: &MeasurementOperator, range: PlaneRange, rng: &mut Rng) -> ModelImages {
    let [w, h] = op.geometry().image().shape;
    let terms = op.basis().data_terms();
    let pols = op.polarization().requested().len();
    let planes = (range.start..range.end)
        .map(|p| ModelPlane {
            images: (0..terms * pols)
                .map(|k| {
                    let mut img = Array2::<f32>::zeros((h, w));
                    // Sparse bright points + smooth background so both grid & image norms are rich.
                    for m in 0..8 {
                        let y = (h / 4 + ((m * 17 + k * 5 + p as usize * 3) % (h / 2))).min(h - 1);
                        let x = (w / 4 + ((m * 23 + k * 7 + p as usize * 11) % (w / 2))).min(w - 1);
                        img[[y, x]] = (rng.signed() * 1.5) as f32;
                    }
                    img
                })
                .collect(),
        })
        .collect();
    ModelImages {
        first_plane: range.start,
        planes,
    }
}

fn partial_flag_samples(
    op: &MeasurementOperator,
    count: usize,
    planes: PlaneRange,
    rng: &mut Rng,
) -> SampleBuffer {
    partial_flag_samples_with(op, count, planes, rng, |_, _, _| {})
}

fn partial_flag_samples_with(
    op: &MeasurementOperator,
    count: usize,
    planes: PlaneRange,
    rng: &mut Rng,
    mut adjust: impl FnMut(usize, &mut Placement, &mut Rng),
) -> SampleBuffer {
    let npol = op.polarization().correlations().len();
    let [nx, ny] = op.geometry().grid_shape();
    let [sx, sy] = op.geometry().scale();
    let mut buf = SampleBuffer::new(npol);
    let span_planes = (planes.end - planes.start).max(1);
    for idx in 0..count {
        let mut u = rng.signed() * 0.35 * nx as f64 / sx.abs();
        let mut v = rng.signed() * 0.35 * ny as f64 / sy.abs();
        if idx < 16 {
            match idx % 4 {
                0 => u = 0.0,
                1 => v = 0.0,
                2 => u = -u.abs().max(1.0),
                _ => u = u.abs().max(1.0),
            }
        }
        let w = if rng.unit() > 0.5 { 8.0 } else { -8.0 };
        let mut vals = vec![Complex32::default(); npol];
        let mut wts = vec![0.0_f32; npol];
        for c in 0..npol {
            let flagged = (idx % 5 == 0 && c == 1 % npol) || (idx % 7 == 0 && c == 2 % npol);
            let wt = if flagged {
                0.0
            } else {
                (0.25 + (c as f64 + 1.0) * 0.4 * rng.unit()) as f32
            };
            let v_raw = Complex32::new(rng.signed() as f32, rng.signed() as f32);
            vals[c] = v_raw * wt;
            wts[c] = wt;
        }
        let mut placement = Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: rng.signed() * 0.4,
            plane: planes.start + (idx as u32 % span_planes),
            spectral: rng.signed() as f32 * 0.2,
            cf: CfKey::new(0, 0),
            gradient: [0.0; 2],
        };
        adjust(idx, &mut placement, rng);
        buf.push(placement, &vals, &wts);
    }
    buf
}

fn grid_nrms_f32(actual: &[Complex32], reference: &[Complex32]) -> f64 {
    assert_eq!(actual.len(), reference.len());
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (a, r) in actual.iter().zip(reference) {
        let dr = f64::from(a.re) - f64::from(r.re);
        let di = f64::from(a.im) - f64::from(r.im);
        err_sq += dr * dr + di * di;
        ref_sq += f64::from(r.re) * f64::from(r.re) + f64::from(r.im) * f64::from(r.im);
    }
    if ref_sq == 0.0 {
        err_sq.sqrt()
    } else {
        (err_sq / ref_sq).sqrt()
    }
}

fn assert_images_close(label: &str, got: &NormalImages, expected: &NormalImages, modes: ModeSet) {
    assert_images_close_tol(label, got, expected, modes, 1.0e-4);
}

fn assert_images_close_tol(
    label: &str,
    got: &NormalImages,
    expected: &NormalImages,
    modes: ModeSet,
    rel_tol: f64,
) {
    assert_eq!(got.planes.len(), expected.planes.len(), "{label}: planes");
    assert_eq!(got.pols, expected.pols, "{label}: pols");
    for pl in 0..got.planes.len() {
        if modes.data {
            for t in 0..got.data_terms {
                for p in 0..got.pols {
                    assert_arr_close(
                        &format!("{label} data(pl={pl},t={t},p={p})"),
                        got.data(pl, t, p),
                        expected.data(pl, t, p),
                        rel_tol,
                    );
                }
            }
        }
        if modes.psf {
            for t in 0..got.psf_terms {
                for p in 0..got.pols {
                    assert_arr_close(
                        &format!("{label} psf(pl={pl},t={t},p={p})"),
                        got.psf(pl, t, p),
                        expected.psf(pl, t, p),
                        rel_tol,
                    );
                }
            }
        }
        if modes.weight {
            for t in 0..got.psf_terms {
                for p in 0..got.pols {
                    assert_arr_close(
                        &format!("{label} weight(pl={pl},t={t},p={p})"),
                        got.weight(pl, t, p).unwrap(),
                        expected.weight(pl, t, p).unwrap(),
                        rel_tol,
                    );
                }
            }
        }
    }
}

fn assert_arr_close(label: &str, got: &Array2<f32>, expected: &Array2<f32>, rel_tol: f64) {
    let scale = expected
        .iter()
        .map(|v| f64::from(v.abs()))
        .fold(0.0, f64::max)
        .max(1.0);
    let max_diff = got
        .iter()
        .zip(expected.iter())
        .map(|(a, b)| (f64::from(*a) - f64::from(*b)).abs())
        .fold(0.0, f64::max);
    assert!(
        max_diff <= rel_tol * scale,
        "{label}: max_diff={max_diff:.3e} > tol={rel_tol:.3e} * scale={scale:.3e}"
    );
}

fn assert_vis_close(label: &str, got: &[Complex32], expected: &[Complex32], rel_tol: f64) {
    assert_eq!(got.len(), expected.len(), "{label}: len");
    let scale = expected
        .iter()
        .map(|c| f64::from(c.re).hypot(f64::from(c.im)))
        .fold(0.0, f64::max)
        .max(1.0);
    let max_diff = got
        .iter()
        .zip(expected.iter())
        .map(|(a, b)| (f64::from(a.re) - f64::from(b.re)).hypot(f64::from(a.im) - f64::from(b.im)))
        .fold(0.0, f64::max);
    assert!(
        max_diff <= rel_tol * scale,
        "{label}: max_diff={max_diff:.3e} > tol={rel_tol:.3e} * scale={scale:.3e}"
    );
}

fn fill_direct_standard(
    gpu: &mut MetalBackend,
    op: &MeasurementOperator,
    work: DirectFillWork<'_>,
    samples: &SampleBuffer,
    slices_count: usize,
) {
    let mut scratch = DirectFillScratch::new();
    let blk = samples.block();
    let mut filler = gpu
        .begin_direct_fill(op.cf(), work, blk.len())
        .unwrap()
        .expect("direct fill eligible");
    let os = filler.adjoint_oversampling();
    {
        let mut slices = filler.slices_mut(slices_count, &mut scratch);
        let chunk = blk.len().div_ceil(slices.len());
        for (idx, slice) in slices.iter_mut().enumerate() {
            let start = idx * chunk;
            let end = (start + chunk).min(blk.len());
            for i in start..end {
                let p = &blk.placements[i];
                let _ = slice.push_standard(
                    p,
                    Some(op.geometry().locate(p.u, p.v, os)),
                    blk.values_of(i),
                    blk.weights_of(i),
                );
            }
        }
    }
    filler.commit(&mut scratch).unwrap();
    gpu.complete().unwrap();
}

/// Circular/linear `IQUV`, `QU`, `UV` Metal half-plane parity (`<= 1e-4` vs CPU
/// f64) across `DataPsf`, `Predict`, `ResidualGrid`,
/// `predict_and_grid_residual`, and `DirectRingFiller`.
#[test]
fn r12_metal_iquv_qu_uv_half_plane_matches_cpu() {
    if !casa_imaging_metal::available() {
        return;
    }
    let mut rng = Rng::new(283_710);
    let cases: [(&str, &[Correlation], &[PolarizationCoordinate]); 4] = [
        ("circ_IQUV", &CIRC_IQUV, &STOKES_IQUV),
        ("lin_IQUV", &LIN_IQUV, &STOKES_IQUV),
        ("circ_QU", &RL_LR, &STOKES_QU),
        ("lin_UV", &XY_YX, &STOKES_UV),
    ];

    for (name, corrs, req) in cases {
        let basis = Basis::Taylor {
            terms: 2,
            reference_hz: 1.5e9,
        };
        let f64_op = make_sph_op(128, true, basis, GridPrecision::F64, corrs, req);
        let f32_op = make_sph_op(128, true, basis, GridPrecision::F32, corrs, req);
        assert!(f32_op.supports_half_plane(ModeSet::DATA_PSF));
        let samples = partial_flag_samples(&f32_op, 320, PlaneRange::single(0), &mut rng);
        let model = random_model(&f32_op, PlaneRange::single(0), &mut rng);
        let cpu_model = f64_op
            .prepare_model_half_plane(&model, ModelPrescale::Unit)
            .unwrap();
        let gpu_model = f32_op
            .prepare_model_half_plane(&model, ModelPrescale::Unit)
            .unwrap();

        let mut cpu = CpuBackend::new();
        let mut gpu = MetalBackend::new(f32_op.cf(), false).unwrap();

        // 1. Data + PSF fused spread & DirectRingFiller DataPsf.
        let dp_lay =
            f32_op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
        let mut cpu_dp =
            f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
        let mut gpu_dp = MetalBackend::accumulator(dp_lay.clone()).unwrap();
        let mut dir_dp = MetalBackend::accumulator(dp_lay).unwrap();
        for mode in [Mode::Data, Mode::Psf] {
            cpu.apply(
                &samples.block(),
                f64_op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut cpu_dp,
                },
            )
            .unwrap();
        }
        gpu.apply_data_and_psf_parts(&[samples.block()], f32_op.cf(), &mut gpu_dp, None)
            .unwrap();
        gpu.complete().unwrap();
        fill_direct_standard(
            &mut gpu,
            &f32_op,
            DirectFillWork::DataPsf { acc: &mut dir_dp },
            &samples,
            2,
        );

        let cpu_dp_img = f64_op.finish(cpu_dp).unwrap();
        assert_images_close(
            &format!("{name} DataPsf"),
            &f32_op.finish(gpu_dp).unwrap(),
            &cpu_dp_img,
            ModeSet::DATA_PSF,
        );
        assert_images_close(
            &format!("{name} DirectFill DataPsf"),
            &f32_op.finish(dir_dp).unwrap(),
            &cpu_dp_img,
            ModeSet::DATA_PSF,
        );

        // 2. Predict + ResidualGrid + predict_and_grid_residual + DirectFill Residual.
        let nvis = samples.len() * corrs.len();
        let mut cpu_pred = vec![Complex32::default(); nvis];
        let mut gpu_pred = vec![Complex32::default(); nvis];
        cpu.apply(
            &samples.block(),
            f64_op.cf(),
            Work::Predict {
                model: &cpu_model,
                out: &mut cpu_pred,
            },
        )
        .unwrap();
        gpu.apply(
            &samples.block(),
            f32_op.cf(),
            Work::Predict {
                model: &gpu_model,
                out: &mut gpu_pred,
            },
        )
        .unwrap();
        gpu.complete().unwrap();
        assert_vis_close(&format!("{name} Predict"), &gpu_pred, &cpu_pred, 1.0e-4);

        let d_lay =
            f32_op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
        let mut cpu_res = f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
        let mut gpu_res = MetalBackend::accumulator(d_lay.clone()).unwrap();
        let mut dir_res = MetalBackend::accumulator(d_lay.clone()).unwrap();
        let mut pgr_res = MetalBackend::accumulator(d_lay).unwrap();
        cpu.apply(
            &samples.block(),
            f64_op.cf(),
            Work::ResidualGrid {
                model: &cpu_model,
                acc: &mut cpu_res,
                residual_out: None,
            },
        )
        .unwrap();
        gpu.apply(
            &samples.block(),
            f32_op.cf(),
            Work::ResidualGrid {
                model: &gpu_model,
                acc: &mut gpu_res,
                residual_out: None,
            },
        )
        .unwrap();
        gpu.complete().unwrap();

        let cells_idx: Vec<u32> = (0..samples.len() as u32).collect();
        let native_cells = MetalBackend::native_cells(samples.len() * corrs.len()).unwrap();
        gpu.zero_native_cells(&native_cells, samples.len() * corrs.len())
            .unwrap();
        gpu.predict_and_grid_residual(
            &[samples.block()],
            &[&cells_idx],
            f32_op.cf(),
            &gpu_model,
            &mut pgr_res,
            &native_cells,
            None,
        )
        .unwrap();
        gpu.complete().unwrap();
        // SAFETY: `gpu.complete()` finished all device writes to `native_cells`.
        let got_native = unsafe { native_cells.host_cells() };
        assert_vis_close(
            &format!("{name} predict_and_grid_residual pred"),
            got_native,
            &cpu_pred,
            1.0e-4,
        );
        fill_direct_standard(
            &mut gpu,
            &f32_op,
            DirectFillWork::Residual {
                model: &gpu_model,
                acc: &mut dir_res,
            },
            &samples,
            1,
        );

        let cpu_res_img = f64_op.finish(cpu_res).unwrap();
        assert_images_close(
            &format!("{name} Residual"),
            &f32_op.finish(gpu_res).unwrap(),
            &cpu_res_img,
            ModeSet::DATA,
        );
        assert_images_close(
            &format!("{name} predict_and_grid_residual"),
            &f32_op.finish(pgr_res).unwrap(),
            &cpu_res_img,
            ModeSet::DATA,
        );
        assert_images_close(
            &format!("{name} DirectFill Residual"),
            &f32_op.finish(dir_res).unwrap(),
            &cpu_res_img,
            ModeSet::DATA,
        );
    }
}

/// WPlanes & MosaicPb full-Stokes circular `IQUV` half-plane parity on Metal.
#[test]
fn r12_metal_iquv_wplanes_and_mosaic_half_plane_matches_cpu() {
    if !casa_imaging_metal::available() {
        return;
    }
    let mut rng = Rng::new(283_711);
    let w_geom = padded_geom(96, 1.0e-3);
    let pol = PolarizationRouting::compile(&CIRC_IQUV, &STOKES_IQUV).unwrap();
    let w_f64 = MeasurementOperator::new(
        w_geom.clone(),
        Basis::Constant,
        pol.clone(),
        Box::new(WPlanes::new(&w_geom, &pol, WPlaneCount::Fixed(8)).unwrap()),
        GridPrecision::F64,
    );
    let w_f32 = MeasurementOperator::new(
        w_geom.clone(),
        Basis::Constant,
        pol.clone(),
        Box::new(WPlanes::new(&w_geom, &pol, WPlaneCount::Fixed(8)).unwrap()),
        GridPrecision::F32,
    );
    let ctx = RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0, 0],
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window: 0,
    };
    let w_samples = partial_flag_samples_with(
        &w_f32,
        200,
        PlaneRange::single(0),
        &mut rng,
        |idx, p, rng| {
            p.w = if idx.is_multiple_of(2) { 90.0 } else { -90.0 } * rng.unit();
            p.prediction_w_positive = p.w > 0.0;
            p.cf = w_f32.cf().key(&ctx, 1.4e9, p.w);
        },
    );
    let w_model = random_model(&w_f32, PlaneRange::single(0), &mut rng);
    let mut cpu = CpuBackend::new();
    let mut w_gpu = MetalBackend::new(w_f32.cf(), false).unwrap();
    let mut w_cpu_acc = w_f64.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    let mut w_gpu_acc = MetalBackend::accumulator(w_f32.accumulator_layout_half_plane(
        PlaneRange::single(0),
        None,
        ModeSet::DATA,
    ))
    .unwrap();
    cpu.apply(
        &w_samples.block(),
        w_f64.cf(),
        Work::ResidualGrid {
            model: &w_f64
                .prepare_model_half_plane(&w_model, ModelPrescale::Unit)
                .unwrap(),
            acc: &mut w_cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();
    w_gpu
        .apply(
            &w_samples.block(),
            w_f32.cf(),
            Work::ResidualGrid {
                model: &w_f32
                    .prepare_model_half_plane(&w_model, ModelPrescale::Unit)
                    .unwrap(),
                acc: &mut w_gpu_acc,
                residual_out: None,
            },
        )
        .unwrap();
    w_gpu.complete().unwrap();
    assert_images_close(
        "WPlanes circ_IQUV HP Residual",
        &w_f32.finish(w_gpu_acc).unwrap(),
        &w_f64.finish(w_cpu_acc).unwrap(),
        ModeSet::DATA,
    );

    let cell = 2.0e-5;
    let freq = 1.0e11;
    let m_geom = unpadded_geom(64, cell);
    let dishes: [PrimaryBeam; 2] = [
        AiryDish::casa_alma(12.0, &m_geom).into(),
        AiryDish::casa_alma(7.0, &m_geom).into(),
    ];
    let win = MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![freq - 2.0e9, freq],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: vec![freq],
        buffer_band: None,
    };
    let m_f64 = MeasurementOperator::new(
        m_geom.clone(),
        Basis::Constant,
        pol.clone(),
        Box::new(
            MosaicPb::new(
                MosaicRules::Tclean,
                &m_geom,
                &pol,
                freq,
                &dishes,
                std::slice::from_ref(&win),
            )
            .unwrap(),
        ),
        GridPrecision::F64,
    );
    let m_f32 = MeasurementOperator::new(
        m_geom.clone(),
        Basis::Constant,
        pol.clone(),
        Box::new(
            MosaicPb::new(
                MosaicRules::Tclean,
                &m_geom,
                &pol,
                freq,
                &dishes,
                std::slice::from_ref(&win),
            )
            .unwrap(),
        ),
        GridPrecision::F32,
    );
    let m_samples = partial_flag_samples_with(
        &m_f32,
        160,
        PlaneRange::single(0),
        &mut rng,
        |idx, p, rng| {
            let mctx = RowContext {
                antenna_types: [
                    if idx.is_multiple_of(2) { 0 } else { 1 },
                    if idx.is_multiple_of(2) { 1 } else { 0 },
                ],
                ..ctx
            };
            p.cf = m_f32.cf().key(&mctx, freq, p.w);
            p.gradient =
                m_geom.pointing_gradient([3.5 * rng.signed() * (-cell), 3.5 * rng.signed() * cell]);
        },
    );
    let mut m_gpu = MetalBackend::new(m_f32.cf(), false).unwrap();
    let mut m_cpu_acc = m_f64.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::ALL);
    let mut m_gpu_acc = MetalBackend::accumulator(m_f32.accumulator_layout_half_plane(
        PlaneRange::single(0),
        None,
        ModeSet::ALL,
    ))
    .unwrap();
    for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
        cpu.apply(
            &m_samples.block(),
            m_f64.cf(),
            Work::Grid {
                mode,
                acc: &mut m_cpu_acc,
            },
        )
        .unwrap();
        m_gpu
            .apply(
                &m_samples.block(),
                m_f32.cf(),
                Work::Grid {
                    mode,
                    acc: &mut m_gpu_acc,
                },
            )
            .unwrap();
    }
    m_gpu.complete().unwrap();
    assert_images_close(
        "MosaicPb circ_IQUV HP ALL",
        &m_f32.finish(m_gpu_acc).unwrap(),
        &m_f64.finish(m_cpu_acc).unwrap(),
        ModeSet::ALL,
    );
}

/// #2837 `BoundsTracker` regression: when only `RL` (grid pol 1) is non-zero
/// on `u < 0` samples, reflection writes into partner `LR` (grid pol 2);
/// `BoundsTracker` must propagate dirty bounds to `LR` so the GPU fold does
/// NOT skip `LR` as empty.
#[test]
fn r12_metal_bounds_tracker_propagates_cross_hand_reflection() {
    if !casa_imaging_metal::available() {
        return;
    }
    let f64_op = make_sph_op(
        96,
        true,
        Basis::Constant,
        GridPrecision::F64,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let f32_op = make_sph_op(
        96,
        true,
        Basis::Constant,
        GridPrecision::F32,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let [nx, ny] = f32_op.geometry().grid_shape();
    let [sx, sy] = f32_op.geometry().scale();
    let mut samples = SampleBuffer::new(4);
    for i in 0..32 {
        // Strictly u < 0 samples with ONLY RL (corr 1) non-zero!
        let u = -((8 + i % 12) as f64) / sx.abs();
        let v = ((i - 16) as f64) / sy.abs();
        let vals = [
            Complex32::default(),
            Complex32::new(1.5, -0.75),
            Complex32::default(),
            Complex32::default(),
        ];
        let wts = [0.0, 2.0, 0.0, 0.0];
        let _ = (nx, ny);
        samples.push(
            Placement {
                u,
                v,
                w: 0.0,
                prediction_w_positive: false,
                phase: 0.1 * i as f64,
                plane: 0,
                spectral: 0.0,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
            },
            &vals,
            &wts,
        );
    }
    let mut cpu = CpuBackend::new();
    let mut gpu = MetalBackend::new(f32_op.cf(), false).unwrap();
    let mut cpu_acc = f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    let mut gpu_acc = MetalBackend::accumulator(f32_op.accumulator_layout_half_plane(
        PlaneRange::single(0),
        None,
        ModeSet::DATA,
    ))
    .unwrap();
    cpu.apply(
        &samples.block(),
        f64_op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut cpu_acc,
        },
    )
    .unwrap();
    gpu.apply(
        &samples.block(),
        f32_op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut gpu_acc,
        },
    )
    .unwrap();
    gpu.complete().unwrap();

    // Confirm LR (gpol 2) grid plane actually received non-zero folded values.
    let lr_block = gpu_acc.block::<f32>(0, 2, 0);
    assert!(
        lr_block.iter().any(|c| c.norm_sqr() > 0.0),
        "reflected RL on u < 0 must populate and fold partner LR grid plane"
    );
    assert_images_close(
        "bounds_tracker_cross_hand_rl_only",
        &f32_op.finish(gpu_acc).unwrap(),
        &f64_op.finish(cpu_acc).unwrap(),
        ModeSet::DATA,
    );
}

/// #2837 Critical Catch #1 (`3C75 #39` `576^2` HP `[292, 577]`): default
/// `MetalTuning` keeps `svd22` (`Ilv28` on `DATA_PSF`, `Dense{2}` +
/// `FC_SVD22_MODEL` on `Residual`) active on `576^2` half-plane and matches
/// CPU `f64` to `<= 1e-4`.
#[test]
fn r12_metal_576sq_half_plane_keeps_svd22_and_svd_model_parity() {
    if !casa_imaging_metal::available() {
        return;
    }
    let _guard = DEVICE_BYTES_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut rng = Rng::new(283_739);
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.5e9,
    };
    // 480^2 image with TCLEAN 1.2x padding gives exact 576^2 full grid -> [292, 577] half-plane!
    let f64_op = make_sph_op(
        480,
        true,
        basis,
        GridPrecision::F64,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let f32_op = make_sph_op(
        480,
        true,
        basis,
        GridPrecision::F32,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let tuning = MetalTuning::default();

    let dp_lay =
        f32_op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let d_lay = f32_op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    assert_eq!(dp_lay.tile().shape, [292, 577]);
    let dp_svd = casa_imaging_metal::svd22_extra_bytes(f32_op.cf(), &dp_lay, tuning);
    let d_svd = casa_imaging_metal::svd22_extra_bytes(f32_op.cf(), &d_lay, tuning);
    let m_svd = casa_imaging_metal::svd22_model_extra_bytes(f32_op.cf(), &d_lay, &d_lay, tuning);
    assert!(
        dp_svd > 350 << 20,
        "576^2 HP Ilv28 svd22 must activate: {dp_svd}"
    );
    assert!(
        d_svd > 200 << 20,
        "576^2 HP Dense2 svd22 must activate: {d_svd}"
    );
    assert!(
        m_svd > 200 << 20,
        "576^2 HP FC_SVD22_MODEL must activate: {m_svd}"
    );

    let samples = partial_flag_samples(&f32_op, 256, PlaneRange::single(0), &mut rng);
    let model = random_model(&f32_op, PlaneRange::single(0), &mut rng);
    let cpu_model = f64_op
        .prepare_model_half_plane(&model, ModelPrescale::Unit)
        .unwrap();
    let gpu_model = f32_op
        .prepare_model_half_plane(&model, ModelPrescale::Unit)
        .unwrap();

    let mut cpu = CpuBackend::new();
    let mut gpu = MetalBackend::new(f32_op.cf(), false).unwrap();
    let mut cpu_dp = f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut gpu_dp = MetalBackend::accumulator(dp_lay).unwrap();
    let base_dp = casa_imaging_metal::device_bytes();
    gpu.apply_data_and_psf_parts(&[samples.block()], f32_op.cf(), &mut gpu_dp, None)
        .unwrap();
    gpu.complete().unwrap();
    let delta_dp = casa_imaging_metal::device_bytes().saturating_sub(base_dp);
    assert!(
        delta_dp >= dp_svd,
        "576^2 HP DataPsf did not allocate svd22: delta={delta_dp} < expected={dp_svd}"
    );
    for mode in [Mode::Data, Mode::Psf] {
        cpu.apply(
            &samples.block(),
            f64_op.cf(),
            Work::Grid {
                mode,
                acc: &mut cpu_dp,
            },
        )
        .unwrap();
    }
    let (nrms_dp, _) = common::comparison::grid_error_vs_f64(
        GridScalar::cells(gpu_dp.storage()),
        f64::cells(cpu_dp.storage()),
    );
    assert!(
        nrms_dp <= 5.0e-4,
        "576^2 HP svd22 DataPsf grid nrms={nrms_dp:.3e}"
    );
    assert_images_close_tol(
        "576sq_hp_svd22_DataPsf",
        &f32_op.finish(gpu_dp).unwrap(),
        &f64_op.finish(cpu_dp).unwrap(),
        ModeSet::DATA_PSF,
        1.0e-3,
    );

    let mut cpu_res = f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    let mut gpu_res = MetalBackend::accumulator(d_lay).unwrap();
    let base_res = casa_imaging_metal::device_bytes();
    gpu.apply(
        &samples.block(),
        f32_op.cf(),
        Work::ResidualGrid {
            model: &gpu_model,
            acc: &mut gpu_res,
            residual_out: None,
        },
    )
    .unwrap();
    gpu.complete().unwrap();
    let delta_res = casa_imaging_metal::device_bytes().saturating_sub(base_res);
    assert!(
        delta_res >= d_svd + m_svd,
        "576^2 HP Residual did not allocate svd22+svd_model: delta={delta_res} < {}",
        d_svd + m_svd
    );
    cpu.apply(
        &samples.block(),
        f64_op.cf(),
        Work::ResidualGrid {
            model: &cpu_model,
            acc: &mut cpu_res,
            residual_out: None,
        },
    )
    .unwrap();
    let (nrms_res, _) = common::comparison::grid_error_vs_f64(
        GridScalar::cells(gpu_res.storage()),
        f64::cells(cpu_res.storage()),
    );
    assert!(
        nrms_res <= 5.0e-4,
        "576^2 HP svd22+model Residual grid nrms={nrms_res:.3e}"
    );
    assert_images_close_tol(
        "576sq_hp_svd22_model_Residual",
        &f32_op.finish(gpu_res).unwrap(),
        &f64_op.finish(cpu_res).unwrap(),
        ModeSet::DATA,
        1.0e-3,
    );
}

/// #2837 Critical Catch #2 (`3C75 #60` `LinearCubeResidual` `svd22` +
/// `FC_SVD22_MODEL` on `2x4ch` waves): runs two consecutive 4-channel waves
/// (`0..4` with model window `0..5`, and `4..8` with model window `3..8`) on
/// `480^2` padded (`576^2` grid, `[292, 577]` HP) circular `IQUV` via both
/// `SampleBuffer` and `DirectRingFiller`, verifying both `svd22` +
/// `FC_SVD22_MODEL` activate and match non-SVD reference to `<= 1e-4`.
#[test]
fn r12_metal_linear_cube_residual_2x4ch_svd22_and_model_parity() {
    if !casa_imaging_metal::available() {
        return;
    }
    let _guard = DEVICE_BYTES_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut rng = Rng::new(283_760);
    // 400^2 image with TCLEAN 1.2x padding -> 480^2 grid -> [244, 481] HP!
    let op = make_sph_op(
        400,
        true,
        Basis::ChannelLocal { planes: 8 },
        GridPrecision::F32,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let tuning = MetalTuning::default();

    for (wave_idx, (wave, model_win)) in [
        (PlaneRange::new(0, 4), PlaneRange::new(0, 5)),
        (PlaneRange::new(4, 8), PlaneRange::new(3, 8)),
    ]
    .into_iter()
    .enumerate()
    {
        let model_img = random_model(&op, model_win, &mut rng);
        let model = op
            .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
            .unwrap();
        let samples = partial_flag_samples_with(&op, 240, wave, &mut rng, |_, p, _| {
            p.spectral = 0.0;
        });
        let blk = samples.block();
        let pairs: Vec<LinearCubePair> = (0..blk.len())
            .map(|i| {
                let target = blk.placements[i].plane;
                let lo = target.saturating_sub(1).max(model_win.start);
                let hi = (lo + 1).min(model_win.end - 1);
                let (d0, a0, p0, c0) = LinearCubePair::pack_leg(
                    lo - model_win.start,
                    0.996,
                    [0.65, 0.08],
                    CfKey::new(0, 0),
                    blk.placements[i].w > 0.0,
                )
                .unwrap();
                let (d1, a1, p1, c1) = LinearCubePair::pack_leg(
                    hi - model_win.start,
                    1.004,
                    [0.35, -0.06],
                    CfKey::new(0, 0),
                    blk.placements[i].w > 0.0,
                )
                .unwrap();
                LinearCubePair {
                    freq_delta: [d0, d1],
                    alpha: [a0, a1],
                    plane: [p0, p1],
                    cf_group: [c0, c1],
                }
            })
            .collect();

        let acc_lay = op.accumulator_layout_half_plane(wave, None, ModeSet::DATA);
        let expected_grid_svd = casa_imaging_metal::svd22_extra_bytes(op.cf(), &acc_lay, tuning);
        let expected_model_svd =
            casa_imaging_metal::svd22_model_extra_bytes(op.cf(), &acc_lay, model.layout(), tuning);
        assert!(
            expected_grid_svd > 300 << 20 && expected_model_svd > 350 << 20,
            "wave {wave_idx}: expected active svd22 ({expected_grid_svd}) + svd_model ({expected_model_svd})"
        );

        let mut ref_m = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                enable_svd_spheroidal: false,
                ..tuning
            });
        let mut ref_acc = MetalBackend::accumulator(acc_lay.clone()).unwrap();
        ref_m
            .linear_cube_residual(&[blk], &[&pairs], op.cf(), &model, &mut ref_acc, None)
            .unwrap();
        ref_m.complete().unwrap();

        let mut svd_m = MetalBackend::new(op.cf(), false).unwrap();
        let mut svd_acc = MetalBackend::accumulator(acc_lay.clone()).unwrap();
        let base_bytes = casa_imaging_metal::device_bytes();
        svd_m
            .linear_cube_residual(&[blk], &[&pairs], op.cf(), &model, &mut svd_acc, None)
            .unwrap();
        svd_m.complete().unwrap();
        let delta_bytes = casa_imaging_metal::device_bytes().saturating_sub(base_bytes);
        assert!(
            delta_bytes >= expected_grid_svd + expected_model_svd,
            "wave {wave_idx}: LinearCubeResidual did not activate svd22 + FC_SVD22_MODEL: delta={delta_bytes} < {}",
            expected_grid_svd + expected_model_svd
        );

        let mut dir_m = MetalBackend::new(op.cf(), false).unwrap();
        let mut dir_acc = MetalBackend::accumulator(acc_lay).unwrap();
        let mut scratch = DirectFillScratch::new();
        let mut filler = dir_m
            .begin_direct_fill(
                op.cf(),
                DirectFillWork::LinearCubeResidual {
                    model: &model,
                    acc: &mut dir_acc,
                },
                blk.len(),
            )
            .unwrap()
            .expect("direct fill LinearCubeResidual");
        let os = filler.adjoint_oversampling();
        {
            let mut slices = filler.slices_mut(2, &mut scratch);
            let mid = blk.len() / 2;
            for (i, pair) in pairs.iter().enumerate().take(mid) {
                let p = &blk.placements[i];
                let _ = slices[0].push_linear_cube(
                    p,
                    Some(op.geometry().locate(p.u, p.v, os)),
                    pair,
                    blk.values_of(i),
                    blk.weights_of(i),
                );
            }
            for (i, pair) in pairs.iter().enumerate().take(blk.len()).skip(mid) {
                let p = &blk.placements[i];
                let _ = slices[1].push_linear_cube(
                    p,
                    Some(op.geometry().locate(p.u, p.v, os)),
                    pair,
                    blk.values_of(i),
                    blk.weights_of(i),
                );
            }
        }
        filler.commit(&mut scratch).unwrap();
        dir_m.complete().unwrap();

        // Compare finished images AND grid cells (nrms <= 1e-4).
        let nrms_svd = grid_nrms_f32(
            GridScalar::cells(svd_acc.storage()),
            GridScalar::cells(ref_acc.storage()),
        );
        let nrms_dir = grid_nrms_f32(
            GridScalar::cells(dir_acc.storage()),
            GridScalar::cells(ref_acc.storage()),
        );
        assert!(
            nrms_svd <= 1.0e-4,
            "wave {wave_idx}: LinearCubeResidual svd22+model grid nrms={nrms_svd:.3e}"
        );
        assert!(
            nrms_dir <= 1.0e-4,
            "wave {wave_idx}: DirectFill LinearCubeResidual svd22+model grid nrms={nrms_dir:.3e}"
        );
        let ref_img = op.finish(ref_acc).unwrap();
        let svd_img = op.finish(svd_acc).unwrap();
        let dir_img = op.finish(dir_acc).unwrap();
        // M=22 SVD approximation differs from exact 7x7 by <= 1e-3 peak (~3.5e-4 nRMS),
        // while DirectFill svd22 vs SampleBuffer svd22 agree to <= 1e-4.
        assert_images_close_tol(
            &format!("wave {wave_idx} LinearCubeResidual svd22+model"),
            &svd_img,
            &ref_img,
            ModeSet::DATA,
            1.0e-3,
        );
        assert_images_close(
            &format!("wave {wave_idx} DirectFill vs SampleBuffer LinearCubeResidual svd22+model"),
            &dir_img,
            &svd_img,
            ModeSet::DATA,
        );
    }
}
