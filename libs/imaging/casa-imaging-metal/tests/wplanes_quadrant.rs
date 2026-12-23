// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bit-exact `FC_QUADRANT_CF` (`16 × (H+1)²` quarter-plane compression) tests
//! and Gate-0 M4 GPU micro-probe for `WPlanes` (#2838).

#![cfg(all(target_os = "macos", not(coverage)))]

use std::sync::{Arc, Mutex};
use std::time::Instant;

use casa_core::Correlation;
use casa_imaging_metal::{DeviceKernels, LinearCubePair, MetalBackend, MetalTuning};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CellHold, CfKey, ConvolutionFunctionSet, CpuBackend, GridAccumulator, GridBackend,
    GridEdge, GridGeometry, GridPadding, GridPrecision, GridScalar, HermitianSymmetry,
    ImageCorrection, ImageExtent, KernelNormalisation, MeasurementOperator, Mode, ModeSet,
    ModelImages, ModelPlane, ModelPrescale, MuellerRouting, NO_CELL, PaddingFactor, Placement,
    PlaneRange, PolarizationRouting, RowContext, SampleBuffer, SpectralAxis, SpectralKernel,
    SpectralResampler, TapFootprint, TapLayout, TapUse, WPlaneCount, WPlanes, Work,
};
use ndarray::Array2;
use num_complex::Complex32;
use objc2_metal::{MTLCreateSystemDefaultDevice, MTLDevice};

use crate::common::Rng;

/// Wrapper around [`WPlanes`] that disables `is_quadrant_symmetric_os4()` so
/// tests and Gate-0 probes can A/B compare `FC_QUADRANT_CF = true` vs `false`
/// on the exact same W-projection kernels and samples.
struct UncompressedWPlanes(WPlanes);

impl ConvolutionFunctionSet for UncompressedWPlanes {
    fn key(&self, row: &RowContext, freq_hz: f64, w_lambda: f64) -> CfKey {
        self.0.key(row, freq_hz, w_lambda)
    }

    fn taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        self.0.taps(key, hold)
    }

    fn max_half_support(&self) -> [u16; 2] {
        self.0.max_half_support()
    }

    fn weight_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> Option<TapLayout<'s>> {
        self.0.weight_taps(key, hold)
    }

    fn mueller(&self) -> &MuellerRouting {
        self.0.mueller()
    }

    fn image_correction(&self) -> &ImageCorrection {
        self.0.image_correction()
    }

    fn normalisation(&self) -> KernelNormalisation {
        self.0.normalisation()
    }

    fn pointing_ramp(&self) -> bool {
        self.0.pointing_ramp()
    }

    fn tap_id(&self, key: CfKey, usage: TapUse) -> (CfKey, TapUse) {
        self.0.tap_id(key, usage)
    }

    fn tap_footprint(&self) -> TapFootprint {
        self.0.tap_footprint()
    }

    fn grid_edge(&self) -> GridEdge {
        self.0.grid_edge()
    }

    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        self.0.hermitian_symmetry()
    }

    fn admits(&self, w_lambda: f64) -> bool {
        ConvolutionFunctionSet::admits(&self.0, w_lambda)
    }
}

fn stokes_i_routing() -> PolarizationRouting {
    PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("Stokes I routing")
}

fn wplanes_geometry(side: usize, inc_rad: f64) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-inc_rad, inc_rad],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry")
}

fn make_wplanes_samples(
    geometry: &GridGeometry,
    cf: &WPlanes,
    npol: usize,
    planes: usize,
    count: usize,
    seed: u64,
) -> SampleBuffer {
    let mut rng = Rng::new(seed);
    let [nx, ny] = geometry.grid_shape();
    let max_h = usize::from(cf.max_half_support()[0]);
    let margin = (max_h + 4).min(nx / 4).min(ny / 4);
    let span_x = (nx / 2 - margin) as f64;
    let span_y = (ny / 2 - margin) as f64;
    let inc = geometry.image().increment_rad;
    let du = 1.0 / (nx as f64 * inc[0].abs());
    let dv = 1.0 / (ny as f64 * inc[1].abs());
    let w_planes = cf.planes();
    let w_scale = cf.w_scale();
    let mut buf = SampleBuffer::new(npol);
    for i in 0..count {
        let wp = i % w_planes;
        let w_mag = (wp * wp) as f64 / w_scale.max(1.0);
        let w = if i % 2 == 0 { w_mag } else { -w_mag };
        let u_cell = rng.signed() * span_x;
        let v_cell = rng.signed() * span_y;
        let values: Vec<Complex32> = (0..npol)
            .map(|_| Complex32::new(rng.signed() as f32, rng.signed() as f32))
            .collect();
        let weights: Vec<f32> = (0..npol).map(|_| 0.25 + rng.unit() as f32).collect();
        buf.push(
            Placement {
                u: u_cell * du,
                v: v_cell * dv,
                w,
                phase: rng.signed() * 0.5,
                plane: (i % planes) as u32,
                spectral: rng.signed() as f32 * 0.25,
                cf: CfKey::new(wp as u16, 0),
                gradient: [0.0, 0.0],
                prediction_w_positive: w > 0.0,
            },
            &values,
            &weights,
        );
    }
    buf
}

fn make_model_images(op: &MeasurementOperator, planes: usize, terms: usize) -> ModelImages {
    let [nx, ny] = op.geometry().image().shape;
    ModelImages {
        first_plane: 0,
        planes: (0..planes)
            .map(|p| ModelPlane {
                images: (0..terms)
                    .map(|t| {
                        Array2::from_shape_fn((ny, nx), |(y, x)| {
                            if (x == nx / 2 && y == ny / 2)
                                || (x == nx / 2 + 7 && y == ny / 2 - 9)
                                || (x == nx / 3 && y == ny / 4)
                            {
                                ((p + 1) * (t + 1)) as f32 * 0.25
                            } else {
                                0.0
                            }
                        })
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn assert_complex_bit_exact(label: &str, a: &[Complex32], b: &[Complex32]) {
    assert_eq!(a.len(), b.len(), "{label}: length mismatch");
    for (idx, (&x, &y)) in a.iter().zip(b).enumerate() {
        assert_eq!(
            (x.re.to_bits(), x.im.to_bits()),
            (y.re.to_bits(), y.im.to_bits()),
            "{label}: bit mismatch at {idx}: {x:?} vs {y:?}"
        );
    }
}

fn assert_grid_close_to_cpu(label: &str, metal: &GridAccumulator, cpu: &GridAccumulator) {
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    let m = f32::cells(metal.storage());
    let c = f32::cells(cpu.storage());
    assert_eq!(m.len(), c.len(), "{label}: cell len");
    for (&mv, &cv) in m.iter().zip(c) {
        let dr = f64::from(mv.re) - f64::from(cv.re);
        let di = f64::from(mv.im) - f64::from(cv.im);
        let e = (dr * dr + di * di).sqrt();
        let r = (f64::from(cv.re).powi(2) + f64::from(cv.im).powi(2)).sqrt();
        err_sq += dr * dr + di * di;
        ref_sq += f64::from(cv.re).powi(2) + f64::from(cv.im).powi(2);
        max_err = max_err.max(e);
        peak = peak.max(r);
    }
    let nrms = if ref_sq > 0.0 {
        (err_sq / ref_sq).sqrt()
    } else {
        err_sq.sqrt()
    };
    let rel_peak = max_err / peak.max(1.0);
    assert!(
        nrms <= 1.0e-5 && rel_peak <= 1.0e-4,
        "{label}: nrms={nrms:.3e} rel_peak={rel_peak:.3e}"
    );
    assert_eq!(metal.sumwt().len(), cpu.sumwt().len(), "{label}: sumwt len");
    for (i, (m, c)) in metal.sumwt().iter().zip(cpu.sumwt()).enumerate() {
        assert_eq!(m.to_bits(), c.to_bits(), "{label}: sumwt[{i}] {m} != {c}");
    }
}

fn assert_grids_bit_exact(label: &str, a: &GridAccumulator, b: &GridAccumulator) {
    assert_complex_bit_exact(label, f32::cells(a.storage()), f32::cells(b.storage()));
    assert_eq!(a.sumwt().len(), b.sumwt().len(), "{label}: sumwt len");
    for (i, (x, y)) in a.sumwt().iter().zip(b.sumwt()).enumerate() {
        assert_eq!(x.to_bits(), y.to_bits(), "{label}: sumwt[{i}]");
    }
}

/// Verify `kernel_bytes` counting law and `DeviceKernels::bytes_held` bound
/// for both single-plane (`os = 2`, uncompressed) and multi-plane (`os = 4`,
/// quadrant-compressed) `WPlanes`.
#[test]
fn wplanes_quadrant_counting_law_and_single_plane_guard() {
    if !casa_imaging_metal::available() {
        return;
    }
    let geometry = wplanes_geometry(96, 1.5e-3);
    let pol = stokes_i_routing();

    let single = WPlanes::new(&geometry, &pol, WPlaneCount::Fixed(1)).expect("WPlanes(1)");
    assert!(!single.is_quadrant_symmetric_os4());
    let single_uncomp = UncompressedWPlanes(single.clone());
    assert_eq!(
        casa_imaging_metal::kernel_bytes(&single),
        casa_imaging_metal::kernel_bytes(&single_uncomp)
    );

    let multi = WPlanes::new(&geometry, &pol, WPlaneCount::Fixed(16)).expect("WPlanes(16)");
    assert!(multi.is_quadrant_symmetric_os4());
    let multi_uncomp = UncompressedWPlanes(multi.clone());
    let charge_quad = casa_imaging_metal::kernel_bytes(&multi);
    let charge_raw = casa_imaging_metal::kernel_bytes(&multi_uncomp);
    let quad_taps = multi.quadrant_os4_tap_bytes().expect("quadrant bytes");
    let raw_taps = multi.tap_footprint().tap_bytes;
    assert_eq!(charge_raw - charge_quad, raw_taps - quad_taps);
    assert!(
        quad_taps * 4 < raw_taps,
        "expected >4x tap compression: quad={quad_taps} raw={raw_taps}"
    );

    // Upload all 16 planes and confirm DeviceKernels::bytes_held stays strictly
    // inside `kernel_bytes(&multi)` and holds the exact compressed arena.
    let samples = make_wplanes_samples(&geometry, &multi, 2, 1, 128, 7);
    let op = MeasurementOperator::new(
        geometry,
        Basis::Constant,
        pol,
        Box::new(multi.clone()),
        GridPrecision::F32,
    );
    let shared = DeviceKernels::new(op.cf()).expect("DeviceKernels");
    let mut backend = MetalBackend::with_kernels(&shared, false).expect("backend");
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut acc = MetalBackend::accumulator(layout).expect("acc");
    backend
        .apply(
            &samples.block(),
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc,
            },
        )
        .expect("grid");
    backend.complete().expect("complete");
    let held = shared.bytes_held();
    assert!(
        held <= charge_quad,
        "DeviceKernels held {held} > kernel_bytes {charge_quad}"
    );
    assert!(
        held >= quad_taps + multi.tap_footprint().norm_bytes,
        "DeviceKernels held {held} < quad_taps+norms"
    );
}

/// Verify `WPlanes(16)` Metal-vs-CPU parity AND bit-exact (`0.0`) parity
/// between `FC_QUADRANT_CF = true` and `false` across `Spread` (Data, Psf),
/// `SpreadDataPsf`, `Predict`, `Residual`, `PredictAndGridResidual`, and
/// `LinearCubeResidual` on both full-plane and half-plane (including signed-W
/// conjugation `w > 0` and `w <= 0`).
#[test]
fn wplanes_quadrant_matches_cpu_and_uncompressed_bit_exact() {
    if !casa_imaging_metal::available() {
        return;
    }
    let geometry = wplanes_geometry(96, 1.5e-3);
    let pol = stokes_i_routing();
    let w16 = WPlanes::new(&geometry, &pol, WPlaneCount::Fixed(16)).expect("WPlanes(16)");
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let op_quad = MeasurementOperator::new(
        geometry.clone(),
        basis,
        pol.clone(),
        Box::new(w16.clone()),
        GridPrecision::F32,
    );
    let op_raw = MeasurementOperator::new(
        geometry.clone(),
        basis,
        pol.clone(),
        Box::new(UncompressedWPlanes(w16.clone())),
        GridPrecision::F32,
    );
    let samples = make_wplanes_samples(&geometry, &w16, 2, 1, 640, 42);
    let model_images = make_model_images(&op_quad, 1, 2);

    for half_plane in [false, true] {
        verify_wplanes_mode_parity(&op_quad, &op_raw, &samples, &model_images, half_plane);
    }

    // 6. LinearCubeResidual (2 output planes, full-plane + half-plane)
    verify_linear_cube_quadrant(&geometry, &pol, &w16);
}

fn verify_wplanes_mode_parity(
    op_quad: &MeasurementOperator,
    op_raw: &MeasurementOperator,
    samples: &SampleBuffer,
    model_images: &ModelImages,
    half_plane: bool,
) {
    let tag = if half_plane { "hp" } else { "full" };
    let layout = if half_plane {
        op_quad.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF)
    } else {
        op_quad.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF)
    };
    let model = if half_plane {
        op_quad
            .prepare_model_half_plane(model_images, ModelPrescale::Unit)
            .expect("hp model")
    } else {
        op_quad
            .prepare_model(model_images, ModelPrescale::Unit)
            .expect("full model")
    };

    let mut be_quad = MetalBackend::new(op_quad.cf(), false).expect("quad backend");
    let mut be_raw = MetalBackend::new(op_raw.cf(), false).expect("raw backend");
    let mut cpu = CpuBackend::new();

    verify_wplanes_spread_and_data_psf(
        tag,
        &layout,
        op_quad,
        op_raw,
        samples,
        &mut be_quad,
        &mut be_raw,
        &mut cpu,
    );
    verify_wplanes_predict_and_residual(
        tag,
        &layout,
        op_quad,
        op_raw,
        samples,
        &model,
        &mut be_quad,
        &mut be_raw,
        &mut cpu,
    );
}

#[allow(clippy::too_many_arguments)]
fn verify_wplanes_spread_and_data_psf(
    tag: &str,
    layout: &casa_imaging_operator::AccumulatorLayout,
    op_quad: &MeasurementOperator,
    op_raw: &MeasurementOperator,
    samples: &SampleBuffer,
    be_quad: &mut MetalBackend,
    be_raw: &mut MetalBackend,
    cpu: &mut CpuBackend,
) {
    // 1. Spread (Data + Psf separately)
    for mode in [Mode::Data, Mode::Psf] {
        let mut acc_q = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_r = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_c = GridAccumulator::new(layout.clone(), GridPrecision::F32);
        be_quad
            .apply(
                &samples.block(),
                op_quad.cf(),
                Work::Grid {
                    mode,
                    acc: &mut acc_q,
                },
            )
            .unwrap();
        be_quad.complete().unwrap();
        be_raw
            .apply(
                &samples.block(),
                op_raw.cf(),
                Work::Grid {
                    mode,
                    acc: &mut acc_r,
                },
            )
            .unwrap();
        be_raw.complete().unwrap();
        cpu.apply(
            &samples.block(),
            op_quad.cf(),
            Work::Grid {
                mode,
                acc: &mut acc_c,
            },
        )
        .unwrap();
        assert_grids_bit_exact(&format!("{tag} Spread({mode:?})"), &acc_q, &acc_r);
        assert_grid_close_to_cpu(&format!("{tag} Spread({mode:?}) vs CPU"), &acc_q, &acc_c);
    }

    // 2. SpreadDataPsf
    let mut acc_q = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut acc_r = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut acc_c = GridAccumulator::new(layout.clone(), GridPrecision::F32);
    be_quad
        .apply_data_and_psf_parts(&[samples.block()], op_quad.cf(), &mut acc_q, None)
        .unwrap();
    be_quad.complete().unwrap();
    be_raw
        .apply_data_and_psf_parts(&[samples.block()], op_raw.cf(), &mut acc_r, None)
        .unwrap();
    be_raw.complete().unwrap();
    for mode in [Mode::Data, Mode::Psf] {
        cpu.apply(
            &samples.block(),
            op_quad.cf(),
            Work::Grid {
                mode,
                acc: &mut acc_c,
            },
        )
        .unwrap();
    }
    assert_grids_bit_exact(&format!("{tag} SpreadDataPsf"), &acc_q, &acc_r);
    assert_grid_close_to_cpu(&format!("{tag} SpreadDataPsf vs CPU"), &acc_q, &acc_c);
}

#[allow(clippy::too_many_arguments)]
fn verify_wplanes_predict_and_residual(
    tag: &str,
    layout: &casa_imaging_operator::AccumulatorLayout,
    op_quad: &MeasurementOperator,
    op_raw: &MeasurementOperator,
    samples: &SampleBuffer,
    model: &casa_imaging_operator::PreparedModelGrids,
    be_quad: &mut MetalBackend,
    be_raw: &mut MetalBackend,
    cpu: &mut CpuBackend,
) {
    // 3. Predict
    {
        let mut out_q = vec![Complex32::default(); samples.len() * 2];
        let mut out_r = vec![Complex32::default(); samples.len() * 2];
        let mut out_c = vec![Complex32::default(); samples.len() * 2];
        be_quad
            .apply(
                &samples.block(),
                op_quad.cf(),
                Work::Predict {
                    model,
                    out: &mut out_q,
                },
            )
            .unwrap();
        be_raw
            .apply(
                &samples.block(),
                op_raw.cf(),
                Work::Predict {
                    model,
                    out: &mut out_r,
                },
            )
            .unwrap();
        cpu.apply(
            &samples.block(),
            op_quad.cf(),
            Work::Predict {
                model,
                out: &mut out_c,
            },
        )
        .unwrap();
        assert_complex_bit_exact(&format!("{tag} Predict"), &out_q, &out_r);
        let max_diff = out_q
            .iter()
            .zip(&out_c)
            .fold(0.0_f64, |m, (a, b)| m.max(f64::from((*a - *b).norm())));
        assert!(max_diff <= 1.0e-4, "{tag} Predict vs CPU diff={max_diff:e}");
    }

    // 4. Residual (with residual_out readback)
    {
        let mut acc_q = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_r = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_c = GridAccumulator::new(layout.clone(), GridPrecision::F32);
        let mut res_q = vec![Complex32::default(); samples.len() * 2];
        let mut res_r = vec![Complex32::default(); samples.len() * 2];
        let mut res_c = vec![Complex32::default(); samples.len() * 2];
        be_quad
            .apply(
                &samples.block(),
                op_quad.cf(),
                Work::ResidualGrid {
                    model,
                    acc: &mut acc_q,
                    residual_out: Some(&mut res_q),
                },
            )
            .unwrap();
        be_quad.complete().unwrap();
        be_raw
            .apply(
                &samples.block(),
                op_raw.cf(),
                Work::ResidualGrid {
                    model,
                    acc: &mut acc_r,
                    residual_out: Some(&mut res_r),
                },
            )
            .unwrap();
        be_raw.complete().unwrap();
        cpu.apply(
            &samples.block(),
            op_quad.cf(),
            Work::ResidualGrid {
                model,
                acc: &mut acc_c,
                residual_out: Some(&mut res_c),
            },
        )
        .unwrap();
        assert_grids_bit_exact(&format!("{tag} Residual"), &acc_q, &acc_r);
        assert_complex_bit_exact(&format!("{tag} Residual out"), &res_q, &res_r);
        assert_grid_close_to_cpu(&format!("{tag} Residual vs CPU"), &acc_q, &acc_c);
    }

    // 5. PredictAndGridResidual
    {
        let mut acc_q = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_r = MetalBackend::accumulator(layout.clone()).unwrap();
        let native_q = MetalBackend::native_cells(samples.len() * 2).unwrap();
        let native_r = MetalBackend::native_cells(samples.len() * 2).unwrap();
        let cell_idx: Vec<u32> = (0..samples.len())
            .map(|i| if i % 7 == 0 { NO_CELL } else { i as u32 })
            .collect();
        be_quad
            .predict_and_grid_residual(
                &[samples.block()],
                &[&cell_idx],
                op_quad.cf(),
                model,
                &mut acc_q,
                &native_q,
                None,
            )
            .unwrap();
        be_quad.complete().unwrap();
        be_raw
            .predict_and_grid_residual(
                &[samples.block()],
                &[&cell_idx],
                op_raw.cf(),
                model,
                &mut acc_r,
                &native_r,
                None,
            )
            .unwrap();
        be_raw.complete().unwrap();
        assert_grids_bit_exact(&format!("{tag} PredictAndGridResidual"), &acc_q, &acc_r);
        // SAFETY: both backends have completed all commands writing native_q / native_r.
        assert_complex_bit_exact(
            &format!("{tag} PredictAndGridResidual native"),
            unsafe { native_q.host_cells() },
            unsafe { native_r.host_cells() },
        );
    }
}

fn verify_linear_cube_quadrant(geometry: &GridGeometry, pol: &PolarizationRouting, w16: &WPlanes) {
    let axis = SpectralAxis::new(1.0e9, 1.0e7, 2).expect("axis");
    let basis = SpectralResampler::channel_local(axis, SpectralKernel::Linear).basis();
    let op_quad = MeasurementOperator::new(
        geometry.clone(),
        basis,
        pol.clone(),
        Box::new(w16.clone()),
        GridPrecision::F32,
    );
    let op_raw = MeasurementOperator::new(
        geometry.clone(),
        basis,
        pol.clone(),
        Box::new(UncompressedWPlanes(w16.clone())),
        GridPrecision::F32,
    );
    let samples = make_wplanes_samples(geometry, w16, 2, 2, 320, 77);
    let pairs: Vec<LinearCubePair> = samples
        .block()
        .placements
        .iter()
        .enumerate()
        .map(|(i, pl)| {
            let cf0 = pl.cf;
            let cf1 = CfKey::new(((usize::from(pl.cf.group) + 1) % w16.planes()) as u16, 0);
            let (d0, a0, p0, c0) =
                LinearCubePair::pack_leg(0, 0.995, [0.6, 0.05], cf0, pl.w > 0.0).unwrap();
            let (d1, a1, p1, c1) =
                LinearCubePair::pack_leg(1, 1.005, [0.4, -0.05], cf1, i % 3 == 0).unwrap();
            LinearCubePair {
                freq_delta: [d0, d1],
                alpha: [a0, a1],
                plane: [p0, p1],
                cf_group: [c0, c1],
            }
        })
        .collect();
    let model_images = make_model_images(&op_quad, 2, 1);

    for half_plane in [false, true] {
        let tag = if half_plane { "hp" } else { "full" };
        let range = PlaneRange::new(0, 2);
        let layout = if half_plane {
            op_quad.accumulator_layout_half_plane(range, None, ModeSet::DATA)
        } else {
            op_quad.accumulator_layout(range, None, ModeSet::DATA)
        };
        let model = if half_plane {
            op_quad
                .prepare_model_half_plane(&model_images, ModelPrescale::Unit)
                .unwrap()
        } else {
            op_quad
                .prepare_model(&model_images, ModelPrescale::Unit)
                .unwrap()
        };
        let mut be_quad = MetalBackend::new(op_quad.cf(), false).unwrap();
        let mut be_raw = MetalBackend::new(op_raw.cf(), false).unwrap();
        let mut acc_q = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut acc_r = MetalBackend::accumulator(layout).unwrap();
        be_quad
            .linear_cube_residual(
                &[samples.block()],
                &[&pairs],
                op_quad.cf(),
                &model,
                &mut acc_q,
                None,
            )
            .unwrap();
        be_quad.complete().unwrap();
        be_raw
            .linear_cube_residual(
                &[samples.block()],
                &[&pairs],
                op_raw.cf(),
                &model,
                &mut acc_r,
                None,
            )
            .unwrap();
        be_raw.complete().unwrap();
        assert_grids_bit_exact(&format!("{tag} LinearCubeResidual"), &acc_q, &acc_r);
    }
}

#[derive(Default)]
struct GpuWorkCapture(Arc<Mutex<Vec<f64>>>);

impl tracing::Subscriber for GpuWorkCapture {
    fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
        meta.target() == casa_imaging_metal::METAL_STAGE_TIMING
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() != casa_imaging_metal::METAL_STAGE_TIMING {
            return;
        }
        struct Visitor<'a>(&'a Mutex<Vec<f64>>);
        impl tracing::field::Visit for Visitor<'_> {
            fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
                if field.name() == "gpu_work_seconds" {
                    self.0.lock().unwrap().push(value);
                }
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        let mut visitor = Visitor(&self.0);
        event.record(&mut visitor);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[derive(Clone, Copy)]
enum ProbeOp {
    Spread,
    SpreadDataPsf,
    Residual,
}

impl ProbeOp {
    const fn label(self) -> &'static str {
        match self {
            Self::Spread => "spread_simd",
            Self::SpreadDataPsf => "spread_simd_data_psf",
            Self::Residual => "residual",
        }
    }
}

/// Generate a realistic `3C129`-shaped sample distribution spanning W-planes
/// `0..127` with half-plane `[3004, 5833]` coverage (heavy near-core plus long
/// baselines reaching high W-planes up to `H = 87`).
fn make_3c129_samples(geometry: &GridGeometry, cf: &WPlanes, count: usize) -> SampleBuffer {
    let mut rng = Rng::new(31_292_838);
    let [nx, ny] = geometry.grid_shape();
    let inc = geometry.image().increment_rad;
    let du = 1.0 / (nx as f64 * inc[0].abs());
    let dv = 1.0 / (ny as f64 * inc[1].abs());
    let w_planes = cf.planes();
    let w_scale = cf.w_scale();
    let mut buf = SampleBuffer::new(2);
    for i in 0..count {
        // Power-law baseline radius r in [0.02, 0.42] * nx/2, correlated with w-plane
        // so planes 0..127 are all exercised realistically (median ~25, tail to 127).
        let u0 = rng.unit();
        let wp = (((u0.powf(1.35)) * (w_planes as f64 - 1.0)).round() as usize).min(w_planes - 1);
        let h = usize::from(cf.half_support(wp));
        let max_r = (nx / 2 - h - 4) as f64;
        let r_frac = 0.03 + 0.90 * (wp as f64 / (w_planes - 1) as f64).sqrt();
        let angle = rng.unit() * std::f64::consts::TAU;
        let u_cell = (r_frac * max_r * angle.cos()).clamp(-max_r, max_r);
        let v_cell = (r_frac * max_r * angle.sin()).clamp(-max_r, max_r);
        let w_mag = (wp * wp) as f64 / w_scale;
        let w = if i % 2 == 0 { w_mag } else { -w_mag };
        let v0 = Complex32::new(rng.signed() as f32, rng.signed() as f32);
        let v1 = Complex32::new(rng.signed() as f32, rng.signed() as f32);
        let w0 = 0.5 + rng.unit() as f32;
        let w1 = 0.5 + rng.unit() as f32;
        buf.push(
            Placement {
                u: u_cell * du,
                v: v_cell * dv,
                w,
                phase: 0.0,
                plane: 0,
                spectral: rng.signed() as f32 * 0.2,
                cf: CfKey::new(wp as u16, 0),
                gradient: [0.0, 0.0],
                prediction_w_positive: w > 0.0,
            },
            &[v0, v1],
            &[w0, w1],
        );
    }
    buf
}

fn time_probe_once(
    cf: &dyn ConvolutionFunctionSet,
    kernels: &DeviceKernels,
    tuning: MetalTuning,
    op_kind: ProbeOp,
    samples: &SampleBuffer,
    model: &casa_imaging_operator::PreparedModelGrids,
    acc: &mut GridAccumulator,
) -> (f64, f64) {
    acc.reset();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let subscriber = GpuWorkCapture(Arc::clone(&captured));
    let wall_ms = tracing::subscriber::with_default(subscriber, || {
        let mut backend = MetalBackend::with_kernels(kernels, true)
            .unwrap()
            .with_tuning(tuning);
        let t0 = Instant::now();
        match op_kind {
            ProbeOp::Spread => backend
                .apply(
                    &samples.block(),
                    cf,
                    Work::Grid {
                        mode: Mode::Data,
                        acc,
                    },
                )
                .unwrap(),
            ProbeOp::SpreadDataPsf => backend
                .apply_data_and_psf_parts(&[samples.block()], cf, acc, None)
                .unwrap(),
            ProbeOp::Residual => backend
                .apply(
                    &samples.block(),
                    cf,
                    Work::ResidualGrid {
                        model,
                        acc,
                        residual_out: None,
                    },
                )
                .unwrap(),
        }
        backend.complete().unwrap();
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        drop(backend);
        ms
    });
    let gpu_ms = captured.lock().unwrap().iter().sum::<f64>() * 1000.0;
    (gpu_ms, wall_ms)
}

/// Gate-0 M4 GPU micro-probe for `#2838`: `3C129`-shaped `WPlanes(128)`
/// (`4860²`, `5"`, padded `5832²`, HP `[3004, 5833]`, `nterms=2`, `gpols=1`,
/// `ilv46`, `w` across `0..127`), comparing `FC_QUADRANT_CF = false` (`171.75 MiB`)
/// vs `true` (`28.01 MiB`) across `spread_simd` / `spread_simd_data_psf` / `residual`
/// (both `512²` tiled default and untiled), asserting `0.0` bit-exact parity.
///
/// Run with:
/// `CARGO_TARGET_DIR=/Volumes/GLENDENNING4TB/casa-rs/experiments/m14-targets/metal-tile-cf cargo test -p casa-imaging-metal --release --test api -- wplanes_quadrant::gate0_3c129_wplanes128_quadrant_cf_probe --ignored --nocapture`
#[test]
#[ignore = "Gate-0 M4 GPU performance benchmark for #2838"]
fn gate0_3c129_wplanes128_quadrant_cf_probe() {
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let mtl_dev = MTLCreateSystemDefaultDevice().expect("Metal device");
    let cell_rad = 5.0 * std::f64::consts::PI / (180.0 * 3600.0);
    let geometry = wplanes_geometry(4860, cell_rad);
    let pol = stokes_i_routing();
    let workers = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4);
    let t_build = Instant::now();
    let w128 =
        WPlanes::new_parallel(&geometry, &pol, WPlaneCount::Fixed(128), workers).expect("W128");
    let h_min = (0..w128.planes())
        .map(|p| w128.half_support(p))
        .min()
        .unwrap();
    let h_max = (0..w128.planes())
        .map(|p| w128.half_support(p))
        .max()
        .unwrap();
    eprintln!(
        "Built 3C129 WPlanes(128) in {:.2}s: grid={:?}, conv_size={}, H=[{h_min}..{h_max}]",
        t_build.elapsed().as_secs_f64(),
        geometry.grid_shape(),
        w128.screen_size(),
    );
    let raw_cf = UncompressedWPlanes(w128.clone());
    let raw_tap_mib = w128.tap_footprint().tap_bytes as f64 / (1024.0 * 1024.0);
    let quad_tap_mib = w128.quadrant_os4_tap_bytes().expect("quadrant") as f64 / (1024.0 * 1024.0);
    eprintln!(
        "CF tap arena: raw={raw_tap_mib:.2} MiB -> quadrant={quad_tap_mib:.2} MiB \
         (delta={:.2} MiB, {:.2}x), kernel_bytes raw={:.2} MiB -> quad={:.2} MiB",
        quad_tap_mib - raw_tap_mib,
        raw_tap_mib / quad_tap_mib,
        casa_imaging_metal::kernel_bytes(&raw_cf) as f64 / (1024.0 * 1024.0),
        casa_imaging_metal::kernel_bytes(&w128) as f64 / (1024.0 * 1024.0),
    );

    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.5e9,
    };
    let op = MeasurementOperator::new(
        geometry.clone(),
        basis,
        pol,
        Box::new(w128.clone()),
        GridPrecision::F32,
    );
    let layout = op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    eprintln!("HP accumulator tile={:?}", layout.tile().shape);

    let samples = make_3c129_samples(&geometry, &w128, 128_000);
    let model_images = make_model_images(&op, 1, 2);
    let model = op
        .prepare_model_half_plane(&model_images, ModelPrescale::Unit)
        .expect("HP model");

    // Measure device_bytes() and MTLDevice::currentAllocatedSize() for each CF arena alone.
    let mut acc_raw = MetalBackend::accumulator(layout.clone()).unwrap();
    let mut acc_quad = MetalBackend::accumulator(layout).unwrap();

    let alloc_base = mtl_dev.currentAllocatedSize();
    let dev_base = casa_imaging_metal::device_bytes();
    let dk_raw = DeviceKernels::new(&raw_cf).unwrap();
    let _ = time_probe_once(
        &raw_cf,
        &dk_raw,
        MetalTuning::default(),
        ProbeOp::Spread,
        &samples,
        &model,
        &mut acc_raw,
    );
    let raw_held_mib = dk_raw.bytes_held() as f64 / (1024.0 * 1024.0);
    let raw_dev_delta_mib =
        (casa_imaging_metal::device_bytes() - dev_base) as f64 / (1024.0 * 1024.0);
    let raw_mtl_delta_mib =
        mtl_dev.currentAllocatedSize().saturating_sub(alloc_base) as f64 / (1024.0 * 1024.0);

    let alloc_mid = mtl_dev.currentAllocatedSize();
    let dev_mid = casa_imaging_metal::device_bytes();
    let dk_quad = DeviceKernels::new(&w128).unwrap();
    let _ = time_probe_once(
        &w128,
        &dk_quad,
        MetalTuning::default(),
        ProbeOp::Spread,
        &samples,
        &model,
        &mut acc_quad,
    );
    let quad_held_mib = dk_quad.bytes_held() as f64 / (1024.0 * 1024.0);
    let quad_dev_delta_mib =
        (casa_imaging_metal::device_bytes() - dev_mid) as f64 / (1024.0 * 1024.0);
    let quad_mtl_delta_mib =
        mtl_dev.currentAllocatedSize().saturating_sub(alloc_mid) as f64 / (1024.0 * 1024.0);
    eprintln!(
        "Uploaded CF memory: raw held={raw_held_mib:.2} MiB (device_bytes={raw_dev_delta_mib:.2} MiB, \
         MTL currentAllocatedSize={raw_mtl_delta_mib:.2} MiB) | \
         quad held={quad_held_mib:.2} MiB (device_bytes={quad_dev_delta_mib:.2} MiB, \
         MTL currentAllocatedSize={quad_mtl_delta_mib:.2} MiB) | drop={:.2} MiB",
        raw_held_mib - quad_held_mib,
    );

    let configs = [
        ("tiled512", MetalTuning::default()),
        (
            "untiled",
            MetalTuning {
                tile_dim: 0,
                ..MetalTuning::default()
            },
        ),
    ];

    for (cfg_name, tuning) in configs {
        for op_kind in [ProbeOp::Spread, ProbeOp::SpreadDataPsf, ProbeOp::Residual] {
            // Warmup & exact 0.0 bit-parity verification.
            let _ = time_probe_once(
                &raw_cf,
                &dk_raw,
                tuning,
                op_kind,
                &samples,
                &model,
                &mut acc_raw,
            );
            let _ = time_probe_once(
                &w128,
                &dk_quad,
                tuning,
                op_kind,
                &samples,
                &model,
                &mut acc_quad,
            );
            assert_grids_bit_exact(
                &format!("Gate0 {cfg_name} {}", op_kind.label()),
                &acc_quad,
                &acc_raw,
            );

            // 3 ABBA blocks (6 raw, 6 quad) for clean paired timing.
            let mut raw_gpu = Vec::new();
            let mut quad_gpu = Vec::new();
            let mut raw_wall = Vec::new();
            let mut quad_wall = Vec::new();
            for block in 0..3 {
                let order = if block % 2 == 0 {
                    [false, true, true, false]
                } else {
                    [true, false, false, true]
                };
                for use_quad in order {
                    if use_quad {
                        let (g, w) = time_probe_once(
                            &w128,
                            &dk_quad,
                            tuning,
                            op_kind,
                            &samples,
                            &model,
                            &mut acc_quad,
                        );
                        quad_gpu.push(g);
                        quad_wall.push(w);
                    } else {
                        let (g, w) = time_probe_once(
                            &raw_cf,
                            &dk_raw,
                            tuning,
                            op_kind,
                            &samples,
                            &model,
                            &mut acc_raw,
                        );
                        raw_gpu.push(g);
                        raw_wall.push(w);
                    }
                }
            }
            raw_gpu.sort_by(f64::total_cmp);
            quad_gpu.sort_by(f64::total_cmp);
            raw_wall.sort_by(f64::total_cmp);
            quad_wall.sort_by(f64::total_cmp);
            let med = |v: &[f64]| 0.5 * (v[v.len() / 2 - 1] + v[v.len() / 2]);
            let rg = med(&raw_gpu);
            let qg = med(&quad_gpu);
            let rw = med(&raw_wall);
            let qw = med(&quad_wall);
            eprintln!(
                "GATE0 [{cfg_name:8}] {:20}: GPU raw={rg:7.2} ms -> quad={qg:7.2} ms ({:.3}x, {:+.1}%) | \
                 wall raw={rw:7.2} ms -> quad={qw:7.2} ms ({:.3}x) | parity=0.0 BIT-EXACT",
                op_kind.label(),
                rg / qg,
                (qg - rg) / rg * 100.0,
                rw / qw,
            );
        }
    }
}
