// SPDX-License-Identifier: LGPL-3.0-or-later
//! Milestone 9 parity & counting-law tests on Metal 3:
//! - Hermitian half-plane (`Even` + `General`) gridding, prediction, residual,
//!   and Data+PSF fusion vs `f64` CPU (`<= 1e-4` peak, `<= 1e-5` NRMS)
//! - Dense Data+PSF fusion (`WPlanes`, `Mosaic`) for constant and MT-MFS Taylor
//! - W-plane support bucketing (`<= 81` single-lane + `> 81` W-bucketed SIMD)
//! - Single-pass `predict_and_grid_residual` + `zero_native_cells` (incl.
//!   `NO_CELL`, non-zero phases, unflagged zero-weight channels, parallel fill)
//! - MSL `[[function_constant]]` specialized PSOs (`GPOLS in {1,2,4}`,
//!   `NTERMS in {1,2,3}`, `RAMPED`, `HALF_PLANE`, `SINGLE_ROUTE`)
//! - Half-plane `grid_bytes()`, `fold_state_bytes()`, and `reset_accumulators()`.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_metal::MetalBackend;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    AiryDish, Basis, CellHold, CfKey, CpuBackend, GridAccumulator, GridBackend, GridGeometry,
    GridPadding, GridPrecision, GridScalar, ImageExtent, MeasurementOperator, Mode, ModeSet,
    ModelImages, ModelPlane, ModelPrescale, MosaicPb, MosaicRules, MosaicWindow, NO_CELL,
    PaddingFactor, Placement, PlaneRange, PolarizationRouting, PrimaryBeam, RowContext,
    SampleBuffer, Spheroidal, TapLayout, Tile, WPlaneCount, WPlanes, Work, pair_plane,
};
use common::{IMAGE, MOSAIC_DISHES_M, MOSAIC_FREQUENCIES_HZ, MOSAIC_IMAGE, Rng, metal};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

#[derive(Clone, Copy)]
pub(super) enum PolKind {
    StokesI,
    XxYy,
    Iquv,
}

impl PolKind {
    pub(super) fn routing(self) -> PolarizationRouting {
        match self {
            Self::StokesI => PolarizationRouting::compile(
                &[Correlation::XX, Correlation::YY],
                &[PolarizationCoordinate::StokesI],
            )
            .expect("StokesI routing"),
            Self::XxYy => PolarizationRouting::compile(
                &[Correlation::XX, Correlation::YY],
                &[
                    PolarizationCoordinate::LinearXx,
                    PolarizationCoordinate::LinearYy,
                ],
            )
            .expect("XX/YY routing"),
            Self::Iquv => PolarizationRouting::compile(
                &[
                    Correlation::XX,
                    Correlation::XY,
                    Correlation::YX,
                    Correlation::YY,
                ],
                &[
                    PolarizationCoordinate::StokesI,
                    PolarizationCoordinate::StokesQ,
                    PolarizationCoordinate::StokesU,
                    PolarizationCoordinate::StokesV,
                ],
            )
            .expect("IQUV routing"),
        }
    }

    pub(super) const fn npol(self) -> usize {
        match self {
            Self::StokesI | Self::XxYy => 2,
            Self::Iquv => 4,
        }
    }
}

fn geom(side: usize, inc: f64) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-inc, inc],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("valid geometry")
}

pub(super) fn spheroidal_op(
    pol: PolKind,
    basis: Basis,
    precision: GridPrecision,
) -> MeasurementOperator {
    let geometry = geom(IMAGE, 2.0e-5);
    let routing = pol.routing();
    let cf = Spheroidal::new(&geometry, &routing);
    MeasurementOperator::new(geometry, basis, routing, Box::new(cf), precision)
}

pub(super) fn wplanes_op(
    pol: PolKind,
    basis: Basis,
    precision: GridPrecision,
    wplanes: u32,
) -> MeasurementOperator {
    // Wide enough field so high W-planes exceed 81 taps while low W-planes stay <= 81 taps.
    let geometry = geom(96, 1.5e-3);
    let routing = pol.routing();
    let cf = WPlanes::new(&geometry, &routing, WPlaneCount::Fixed(wplanes)).expect("WPlanes");
    MeasurementOperator::new(geometry, basis, routing, Box::new(cf), precision)
}

pub(super) fn mosaic_op(
    pol: PolKind,
    basis: Basis,
    precision: GridPrecision,
) -> MeasurementOperator {
    let geometry = geom(MOSAIC_IMAGE, 2.0e-5);
    let routing = pol.routing();
    let dishes = MOSAIC_DISHES_M.map(|d| PrimaryBeam::from(AiryDish::casa_alma(d, &geometry)));
    let windows: Vec<_> = MOSAIC_FREQUENCIES_HZ
        .iter()
        .enumerate()
        .map(|(idx, &hz)| MosaicWindow {
            spectral_window: idx as u32,
            window_frequencies_hz: vec![hz - 1.0e8, hz],
            channel_width_hz: 1.0e6,
            selected_frequencies_hz: vec![hz],
            buffer_band: None,
        })
        .collect();
    let cf = MosaicPb::new(
        MosaicRules::Tclean,
        &geometry,
        &routing,
        MOSAIC_FREQUENCIES_HZ[0],
        &dishes,
        &windows,
    )
    .expect("MosaicPb");
    MeasurementOperator::new(geometry, basis, routing, Box::new(cf), precision)
}

pub(super) fn mosaic_keys() -> Vec<CfKey> {
    let dishes = MOSAIC_DISHES_M.len();
    let mut keys = Vec::new();
    for a in 0..dishes {
        for b in a..dishes {
            let group = pair_plane([a as u8, b as u8], dishes) as u16;
            for cube in 0..MOSAIC_FREQUENCIES_HZ.len() as u16 {
                keys.push(CfKey::new(group, cube));
            }
        }
    }
    keys
}

pub(super) fn wplane_keys(op: &MeasurementOperator, count: usize) -> (Vec<CfKey>, usize, usize) {
    let context = RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0, 0],
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window: 0,
    };
    let max_w = 0.25 / 1.5e-3;
    let mut keys = Vec::new();
    let mut small = 0;
    let mut large = 0;
    let mut hold = CellHold::new();
    for i in 0..count {
        let frac = (i as f64) / ((count - 1).max(1) as f64);
        let key = op.cf().key(&context, 1.0e9, frac * max_w);
        if !keys.contains(&key) {
            let [hx, hy] = op.cf().taps(key, &mut hold).half_support();
            let taps = (2 * usize::from(hx) + 1) * (2 * usize::from(hy) + 1);
            if taps <= 81 {
                small += 1;
            } else {
                large += 1;
            }
            keys.push(key);
        }
    }
    (keys, small, large)
}

pub(super) fn random_model(op: &MeasurementOperator, rng: &mut Rng) -> ModelImages {
    let basis = op.basis();
    let gpols = op.polarization().requested().len();
    let images = basis.data_terms() * gpols;
    let [width, height] = op.geometry().image().shape;
    ModelImages {
        first_plane: 0,
        planes: (0..basis.planes())
            .map(|_| ModelPlane {
                images: (0..images)
                    .map(|_| Array2::from_shape_fn((height, width), |_| rng.signed() as f32))
                    .collect(),
            })
            .collect(),
    }
}

pub(super) fn make_placements(
    op: &MeasurementOperator,
    keys: &[CfKey],
    count: usize,
    ramped: bool,
    rng: &mut Rng,
) -> Vec<Placement> {
    let geometry = op.geometry();
    let [nx, ny] = geometry.grid_shape();
    let [sx, sy] = geometry.scale();
    let planes = op.basis().planes();
    let mut hold = CellHold::new();
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let cf = keys[(rng.next_u64() % keys.len() as u64) as usize];
        let taps = op.cf().taps(cf, &mut hold);
        let half = taps.half_support().map(i64::from);
        let u = rng.signed() * 0.45 * nx as f64 / sx.abs();
        let v = rng.signed() * 0.45 * ny as f64 / sy.abs();
        let loc = geometry.locate(u, v, taps.oversampling());
        if loc.x - half[0] < 1
            || loc.x + half[0] >= nx as i64 - 1
            || loc.y - half[1] < 1
            || loc.y + half[1] >= ny as i64 - 1
        {
            continue;
        }
        let w = rng.signed() * 120.0;
        let gradient = if ramped && matches!(taps, TapLayout::Dense { .. }) {
            [(rng.signed() * 0.35) as f32, (rng.signed() * 0.35) as f32]
        } else {
            [0.0, 0.0]
        };
        out.push(Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: rng.signed() * std::f64::consts::PI,
            plane: (rng.next_u64() % u64::from(planes)) as u32,
            spectral: (0.25 * rng.signed()) as f32,
            cf,
            gradient,
        });
    }
    out
}

pub(super) fn make_block(placements: &[Placement], npol: usize, rng: &mut Rng) -> SampleBuffer {
    let mut buf = SampleBuffer::with_capacity(npol, placements.len());
    let mut values = vec![Complex32::default(); npol];
    let mut weights = vec![0.0_f32; npol];
    for p in placements {
        for pol in 0..npol {
            let weight = 0.4 + 1.4 * rng.unit();
            let v =
                Complex64::new(rng.signed(), rng.signed()) * Complex64::from_polar(weight, p.phase);
            values[pol] = Complex32::new(v.re as f32, v.im as f32);
            weights[pol] = weight as f32;
        }
        buf.push(*p, &values, &weights);
    }
    buf
}

pub(super) fn assert_grid_vs_f64(
    actual: &GridAccumulator,
    reference: &GridAccumulator,
    label: &str,
) {
    let (nrms, rel_peak) = common::comparison::grid_error_vs_f64(
        f32::cells(actual.storage()),
        f64::cells(reference.storage()),
    );
    assert!(
        rel_peak <= 1.0e-4 && nrms <= 1.0e-5,
        "{label}: rel_peak={rel_peak:e} nrms={nrms:e}"
    );
    for (a, e) in actual.sumwt().iter().zip(reference.sumwt()) {
        assert!(
            (a - e).abs() <= 1.0e-12 * e.abs().max(1.0),
            "{label}: sumwt {a} vs {e}"
        );
    }
}

pub(super) fn assert_samples_close(actual: &[Complex32], expected: &[Complex32], label: &str) {
    assert_eq!(actual.len(), expected.len(), "{label}: len");
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        let diff = (Complex64::new(f64::from(a.re), f64::from(a.im))
            - Complex64::new(f64::from(e.re), f64::from(e.im)))
        .norm();
        err_sq += diff * diff;
        let rn = Complex64::new(f64::from(e.re), f64::from(e.im)).norm();
        ref_sq += rn * rn;
        max_err = max_err.max(diff);
        peak = peak.max(rn);
    }
    assert!(peak > 0.0, "{label}: empty reference");
    let nrms = (err_sq / ref_sq).sqrt();
    let rel_peak = max_err / peak;
    assert!(
        rel_peak <= 1.0e-4 && nrms <= 1.0e-5,
        "{label}: rel_peak={rel_peak:e} nrms={nrms:e}"
    );
}

#[test]
fn half_plane_even_spheroidal_and_wplanes_match_f64_cpu() {
    let mut rng = Rng::new(101);
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    for (name, pol, basis, use_w) in [
        (
            "sph_stokes_i_const",
            PolKind::StokesI,
            Basis::Constant,
            false,
        ),
        ("sph_xxyy_mtmfs", PolKind::XxYy, taylor2, false),
        (
            "wproj_stokes_i_const",
            PolKind::StokesI,
            Basis::Constant,
            true,
        ),
        ("wproj_xxyy_mtmfs", PolKind::XxYy, taylor2, true),
    ] {
        let f64_op = if use_w {
            wplanes_op(pol, basis, GridPrecision::F64, 16)
        } else {
            spheroidal_op(pol, basis, GridPrecision::F64)
        };
        let f32_op = if use_w {
            wplanes_op(pol, basis, GridPrecision::F32, 16)
        } else {
            spheroidal_op(pol, basis, GridPrecision::F32)
        };
        let Some(mut backend) = metal(&f32_op) else {
            return;
        };
        let keys = if use_w {
            wplane_keys(&f32_op, 16).0
        } else {
            vec![CfKey::default()]
        };
        let placed = make_placements(&f32_op, &keys, 1_600, false, &mut rng);
        // Verify we exercise BOTH reflected (x < nx/2) and unreflected (x >= nx/2) sides.
        let cx = (f32_op.geometry().grid_shape()[0] / 2) as i64;
        assert!(
            placed
                .iter()
                .any(|p| f32_op.geometry().locate(p.u, p.v, 1).x < cx)
        );
        assert!(
            placed
                .iter()
                .any(|p| f32_op.geometry().locate(p.u, p.v, 1).x >= cx)
        );
        let buf = make_block(&placed, pol.npol(), &mut rng);
        let planes = PlaneRange::single(0);

        let full_layout = f32_op.accumulator_layout(planes, None, ModeSet::DATA_PSF);
        let half_layout = f32_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA_PSF);
        assert!(
            MetalBackend::grid_bytes(&half_layout) < MetalBackend::grid_bytes(&full_layout),
            "{name}: half-plane grid_bytes must be smaller than full-plane"
        );

        // 1. Half-plane fused Data + PSF vs f64 CPU.
        let mut cpu_acc = f64_op.accumulator_half_plane(planes, None, ModeSet::DATA_PSF);
        let mut cpu = CpuBackend::new();
        for mode in [Mode::Data, Mode::Psf] {
            cpu.apply(
                &buf.block(),
                f64_op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut cpu_acc,
                },
            )
            .unwrap();
        }
        let mut metal_acc = MetalBackend::accumulator(half_layout).unwrap();
        backend
            .apply_data_and_psf_parts(
                std::slice::from_ref(&buf.block()),
                f32_op.cf(),
                &mut metal_acc,
                None,
            )
            .unwrap();
        backend.complete().unwrap();
        assert_grid_vs_f64(&metal_acc, &cpu_acc, &format!("{name} half_plane data+psf"));

        // 2. Half-plane Predict + ResidualGrid vs f64 CPU.
        let model_img = random_model(&f32_op, &mut rng);
        let cpu_model = f64_op
            .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
            .unwrap();
        let metal_model = f32_op
            .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
            .unwrap();
        let mut cpu_pred = vec![Complex32::default(); placed.len() * pol.npol()];
        let mut metal_pred = vec![Complex32::default(); placed.len() * pol.npol()];
        cpu.apply(
            &buf.block(),
            f64_op.cf(),
            Work::Predict {
                model: &cpu_model,
                out: &mut cpu_pred,
            },
        )
        .unwrap();
        backend
            .apply(
                &buf.block(),
                f32_op.cf(),
                Work::Predict {
                    model: &metal_model,
                    out: &mut metal_pred,
                },
            )
            .unwrap();
        assert_samples_close(
            &metal_pred,
            &cpu_pred,
            &format!("{name} half_plane predict"),
        );

        let res_layout = f32_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA);
        let mut cpu_res = f64_op.accumulator_half_plane(planes, None, ModeSet::DATA);
        let mut metal_res = MetalBackend::accumulator(res_layout).unwrap();
        let mut cpu_rout = vec![Complex32::default(); placed.len() * pol.npol()];
        let mut metal_rout = vec![Complex32::default(); placed.len() * pol.npol()];
        cpu.apply(
            &buf.block(),
            f64_op.cf(),
            Work::ResidualGrid {
                model: &cpu_model,
                acc: &mut cpu_res,
                residual_out: Some(&mut cpu_rout),
            },
        )
        .unwrap();
        backend
            .apply(
                &buf.block(),
                f32_op.cf(),
                Work::ResidualGrid {
                    model: &metal_model,
                    acc: &mut metal_res,
                    residual_out: Some(&mut metal_rout),
                },
            )
            .unwrap();
        backend.complete().unwrap();
        assert_grid_vs_f64(
            &metal_res,
            &cpu_res,
            &format!("{name} half_plane residual grid"),
        );
        assert_samples_close(
            &metal_rout,
            &cpu_rout,
            &format!("{name} half_plane residual out"),
        );
    }
}

#[test]
fn half_plane_general_mosaic_with_pointing_ramps_matches_f64_cpu() {
    let mut rng = Rng::new(202);
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: MOSAIC_FREQUENCIES_HZ[0],
    };
    for (name, pol, basis) in [
        (
            "mosaic_hp_stokes_i_const",
            PolKind::StokesI,
            Basis::Constant,
        ),
        ("mosaic_hp_stokes_i_mtmfs", PolKind::StokesI, taylor2),
        ("mosaic_hp_xxyy_mtmfs", PolKind::XxYy, taylor2),
    ] {
        let f64_op = mosaic_op(pol, basis, GridPrecision::F64);
        let f32_op = mosaic_op(pol, basis, GridPrecision::F32);
        let Some(mut backend) = metal(&f32_op) else {
            return;
        };
        let keys = mosaic_keys();
        let placed = make_placements(&f32_op, &keys, 1_000, true, &mut rng);
        let buf = make_block(&placed, pol.npol(), &mut rng);
        let planes = PlaneRange::single(0);
        let mut cpu = CpuBackend::new();

        // Fused dense Data + PSF on General half-plane with pointing ramps.
        let half_layout = f32_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA_PSF);
        let mut cpu_acc = f64_op.accumulator_half_plane(planes, None, ModeSet::DATA_PSF);
        for mode in [Mode::Data, Mode::Psf] {
            cpu.apply(
                &buf.block(),
                f64_op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut cpu_acc,
                },
            )
            .unwrap();
        }
        let mut metal_acc = MetalBackend::accumulator(half_layout).unwrap();
        backend
            .apply_data_and_psf_parts(
                std::slice::from_ref(&buf.block()),
                f32_op.cf(),
                &mut metal_acc,
                None,
            )
            .unwrap();
        backend.complete().unwrap();
        assert_grid_vs_f64(&metal_acc, &cpu_acc, &format!("{name} data+psf"));

        // Predict + ResidualGrid on General half-plane with reflected pointing ramps.
        let model_img = random_model(&f32_op, &mut rng);
        let cpu_model = f64_op
            .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
            .unwrap();
        let metal_model = f32_op
            .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
            .unwrap();
        let mut cpu_pred = vec![Complex32::default(); placed.len() * pol.npol()];
        let mut metal_pred = vec![Complex32::default(); placed.len() * pol.npol()];
        cpu.apply(
            &buf.block(),
            f64_op.cf(),
            Work::Predict {
                model: &cpu_model,
                out: &mut cpu_pred,
            },
        )
        .unwrap();
        backend
            .apply(
                &buf.block(),
                f32_op.cf(),
                Work::Predict {
                    model: &metal_model,
                    out: &mut metal_pred,
                },
            )
            .unwrap();
        assert_samples_close(&metal_pred, &cpu_pred, &format!("{name} predict"));

        let res_layout = f32_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA);
        let mut cpu_res = f64_op.accumulator_half_plane(planes, None, ModeSet::DATA);
        let mut metal_res = MetalBackend::accumulator(res_layout).unwrap();
        cpu.apply(
            &buf.block(),
            f64_op.cf(),
            Work::ResidualGrid {
                model: &cpu_model,
                acc: &mut cpu_res,
                residual_out: None,
            },
        )
        .unwrap();
        backend
            .apply(
                &buf.block(),
                f32_op.cf(),
                Work::ResidualGrid {
                    model: &metal_model,
                    acc: &mut metal_res,
                    residual_out: None,
                },
            )
            .unwrap();
        backend.complete().unwrap();
        assert_grid_vs_f64(&metal_res, &cpu_res, &format!("{name} residual"));
    }
}

#[test]
fn w_plane_support_bucketing_mixed_small_and_large_matches_f64_cpu() {
    let mut rng = Rng::new(303);
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let f64_op = wplanes_op(PolKind::StokesI, basis, GridPrecision::F64, 16);
    let f32_op = wplanes_op(PolKind::StokesI, basis, GridPrecision::F32, 16);
    let Some(mut backend) = metal(&f32_op) else {
        return;
    };
    let (keys, small, large) = wplane_keys(&f32_op, 16);
    assert!(
        small > 0 && large > 0,
        "test requires both <= 81 ({small}) and > 81 ({large}) W-plane supports"
    );
    let placed = make_placements(&f32_op, &keys, 2_400, false, &mut rng);
    let buf = make_block(&placed, 2, &mut rng);
    let planes = PlaneRange::single(0);
    let mut cpu = CpuBackend::new();

    // Full-plane fused dense Data+PSF (exercises both spread_single_dense_data_psf
    // and W-bucketed spread_simd_data_psf in ONE command buffer!).
    let layout = f32_op.accumulator_layout(planes, None, ModeSet::DATA_PSF);
    let mut cpu_acc = f64_op.accumulator(planes, None, ModeSet::DATA_PSF);
    for mode in [Mode::Data, Mode::Psf] {
        cpu.apply(
            &buf.block(),
            f64_op.cf(),
            Work::Grid {
                mode,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
    }
    let mut metal_acc = MetalBackend::accumulator(layout).unwrap();
    backend
        .apply_data_and_psf_parts(
            std::slice::from_ref(&buf.block()),
            f32_op.cf(),
            &mut metal_acc,
            None,
        )
        .unwrap();
    backend.complete().unwrap();
    assert_grid_vs_f64(&metal_acc, &cpu_acc, "w_bucketed full data+psf");

    // Predict & ResidualGrid with mixed small+large W-planes.
    let model_img = random_model(&f32_op, &mut rng);
    let cpu_model = f64_op
        .prepare_model(&model_img, ModelPrescale::Unit)
        .unwrap();
    let metal_model = f32_op
        .prepare_model(&model_img, ModelPrescale::Unit)
        .unwrap();
    let mut cpu_pred = vec![Complex32::default(); placed.len() * 2];
    let mut metal_pred = vec![Complex32::default(); placed.len() * 2];
    cpu.apply(
        &buf.block(),
        f64_op.cf(),
        Work::Predict {
            model: &cpu_model,
            out: &mut cpu_pred,
        },
    )
    .unwrap();
    backend
        .apply(
            &buf.block(),
            f32_op.cf(),
            Work::Predict {
                model: &metal_model,
                out: &mut metal_pred,
            },
        )
        .unwrap();
    assert_samples_close(&metal_pred, &cpu_pred, "w_bucketed predict");

    let res_layout = f32_op.accumulator_layout(planes, None, ModeSet::DATA);
    let mut cpu_res = f64_op.accumulator(planes, None, ModeSet::DATA);
    let mut metal_res = MetalBackend::accumulator(res_layout).unwrap();
    cpu.apply(
        &buf.block(),
        f64_op.cf(),
        Work::ResidualGrid {
            model: &cpu_model,
            acc: &mut cpu_res,
            residual_out: None,
        },
    )
    .unwrap();
    backend
        .apply(
            &buf.block(),
            f32_op.cf(),
            Work::ResidualGrid {
                model: &metal_model,
                acc: &mut metal_res,
                residual_out: None,
            },
        )
        .unwrap();
    backend.complete().unwrap();
    assert_grid_vs_f64(&metal_res, &cpu_res, "w_bucketed residual");
}

#[derive(Clone, Copy)]
enum PredictFixture {
    Spheroidal,
    WPlanes,
    Mosaic,
}

fn run_predict_and_grid_case(
    name: &str,
    fixture: PredictFixture,
    pol: PolKind,
    basis: Basis,
    half_plane: bool,
    rng: &mut Rng,
) {
    let f64_op = match fixture {
        PredictFixture::Spheroidal => spheroidal_op(pol, basis, GridPrecision::F64),
        PredictFixture::WPlanes => wplanes_op(pol, basis, GridPrecision::F64, 16),
        PredictFixture::Mosaic => mosaic_op(pol, basis, GridPrecision::F64),
    };
    let f32_op = match fixture {
        PredictFixture::Spheroidal => spheroidal_op(pol, basis, GridPrecision::F32),
        PredictFixture::WPlanes => wplanes_op(pol, basis, GridPrecision::F32, 16),
        PredictFixture::Mosaic => mosaic_op(pol, basis, GridPrecision::F32),
    };
    let Some(backend) = metal(&f32_op) else {
        return;
    };
    let mut backend = backend.with_deferred_grid_completion();
    let keys = match fixture {
        PredictFixture::Spheroidal => vec![CfKey::default()],
        PredictFixture::WPlanes => wplane_keys(&f32_op, 16).0,
        PredictFixture::Mosaic => mosaic_keys(),
    };
    let ramped = matches!(fixture, PredictFixture::Mosaic);
    let placed = make_placements(&f32_op, &keys, 2_200, ramped, rng);
    let npol = pol.npol();
    let mut buf0 = SampleBuffer::with_capacity(npol, 1_200);
    let mut buf1 = SampleBuffer::with_capacity(npol, 1_000);
    let mut whole_buf = SampleBuffer::with_capacity(npol, placed.len());
    let mut cells0 = Vec::with_capacity(1_200);
    let mut cells1 = Vec::with_capacity(1_000);
    let mut all_cells = Vec::with_capacity(placed.len());
    let mut vals = vec![Complex32::default(); npol];
    let mut wts = vec![0.0_f32; npol];

    let total_native_cells = placed.len() + 37;
    for (i, p) in placed.iter().enumerate() {
        let zero_wt = i % 29 == 0;
        for pol_i in 0..npol {
            let w = if zero_wt { 0.0 } else { 0.5 + rng.unit() };
            let v = Complex64::new(rng.signed(), rng.signed()) * Complex64::from_polar(w, p.phase);
            vals[pol_i] = Complex32::new(v.re as f32, v.im as f32);
            wts[pol_i] = w as f32;
        }
        let cell = if i % 17 == 0 {
            NO_CELL
        } else {
            (i + 13) as u32
        };
        whole_buf.push(*p, &vals, &wts);
        all_cells.push(cell);
        if i < 1_200 {
            buf0.push(*p, &vals, &wts);
            cells0.push(cell);
        } else {
            buf1.push(*p, &vals, &wts);
            cells1.push(cell);
        }
    }

    let model_img = random_model(&f32_op, rng);
    let (cpu_model, metal_model, mut cpu_acc, mut metal_acc) = if half_plane {
        (
            f64_op
                .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
                .unwrap(),
            f32_op
                .prepare_model_half_plane(&model_img, ModelPrescale::Unit)
                .unwrap(),
            f64_op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA),
            MetalBackend::accumulator(f32_op.accumulator_layout_half_plane(
                PlaneRange::single(0),
                None,
                ModeSet::DATA,
            ))
            .unwrap(),
        )
    } else {
        (
            f64_op
                .prepare_model(&model_img, ModelPrescale::Unit)
                .unwrap(),
            f32_op
                .prepare_model(&model_img, ModelPrescale::Unit)
                .unwrap(),
            f64_op.accumulator(PlaneRange::single(0), None, ModeSet::DATA),
            MetalBackend::accumulator(f32_op.accumulator_layout(
                PlaneRange::single(0),
                None,
                ModeSet::DATA,
            ))
            .unwrap(),
        )
    };

    let mut cpu = CpuBackend::new();
    let mut cpu_pred = vec![Complex32::default(); placed.len() * npol];
    cpu.apply(
        &whole_buf.block(),
        f64_op.cf(),
        Work::Predict {
            model: &cpu_model,
            out: &mut cpu_pred,
        },
    )
    .unwrap();
    cpu.apply(
        &whole_buf.block(),
        f64_op.cf(),
        Work::ResidualGrid {
            model: &cpu_model,
            acc: &mut cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();

    let native_out = MetalBackend::native_cells(total_native_cells * npol).unwrap();
    backend
        .zero_native_cells(&native_out, total_native_cells * npol)
        .unwrap();
    let parts = [buf0.block(), buf1.block()];
    let indices: [&[u32]; 2] = [&cells0, &cells1];
    let scoped_par = |chunks: usize, body: &(dyn Fn(usize) + Sync)| {
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..chunks)
                .map(|idx| scope.spawn(move || body(idx)))
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        });
    };
    backend
        .predict_and_grid_residual(
            &parts,
            &indices,
            f32_op.cf(),
            &metal_model,
            &mut metal_acc,
            &native_out,
            Some(&scoped_par),
        )
        .unwrap();
    backend.complete().unwrap();

    assert_grid_vs_f64(&metal_acc, &cpu_acc, &format!("{name} residual grid"));

    // SAFETY: `backend.complete()` has finished all device writes to `native_out`.
    let got_native = unsafe { native_out.host_cells() };
    let mut expected_native = vec![Complex32::default(); total_native_cells * npol];
    for (i, &cell) in all_cells.iter().enumerate() {
        if cell != NO_CELL {
            let dst = cell as usize * npol;
            let src = i * npol;
            expected_native[dst..dst + npol].copy_from_slice(&cpu_pred[src..src + npol]);
        }
    }
    assert_samples_close(
        got_native,
        &expected_native,
        &format!("{name} native_out predictions"),
    );
    for c in &got_native[..13 * npol] {
        assert_eq!(
            *c,
            Complex32::default(),
            "{name}: untouched cell must stay zero"
        );
    }
}

#[test]
fn predict_and_grid_residual_single_pass_matches_cpu_predict_and_residual() {
    let mut rng = Rng::new(404);
    let taylor2 = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let taylor_mosaic = Basis::Taylor {
        terms: 2,
        reference_hz: MOSAIC_FREQUENCIES_HZ[0],
    };
    for (name, fixture, pol, basis, half_plane) in [
        (
            "sph_i_full",
            PredictFixture::Spheroidal,
            PolKind::StokesI,
            Basis::Constant,
            false,
        ),
        (
            "sph_i_hp",
            PredictFixture::Spheroidal,
            PolKind::StokesI,
            taylor2,
            true,
        ),
        (
            "sph_iquv_full",
            PredictFixture::Spheroidal,
            PolKind::Iquv,
            taylor2,
            false,
        ),
        (
            "wproj_i_hp",
            PredictFixture::WPlanes,
            PolKind::StokesI,
            taylor2,
            true,
        ),
        (
            "wproj_iquv_full",
            PredictFixture::WPlanes,
            PolKind::Iquv,
            taylor2,
            false,
        ),
        (
            "mosaic_xxyy_hp",
            PredictFixture::Mosaic,
            PolKind::XxYy,
            taylor_mosaic,
            true,
        ),
        (
            "mosaic_iquv_full",
            PredictFixture::Mosaic,
            PolKind::Iquv,
            taylor_mosaic,
            false,
        ),
    ] {
        run_predict_and_grid_case(name, fixture, pol, basis, half_plane, &mut rng);
    }
}

#[test]
fn specialized_psos_cover_all_gpols_nterms_ramped_half_plane_combinations() {
    let mut rng = Rng::new(505);
    let bases = [
        ("t1", Basis::Constant),
        (
            "t2",
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
        ),
        (
            "t3_dyn",
            Basis::Taylor {
                terms: 3,
                reference_hz: 1.0e9,
            },
        ),
    ];
    for (p_name, pol) in [
        ("gpol1", PolKind::StokesI),
        ("gpol2_dyn", PolKind::XxYy),
        ("gpol4", PolKind::Iquv),
    ] {
        for (b_name, basis) in bases {
            for half_plane in [false, true] {
                let f64_op = spheroidal_op(pol, basis, GridPrecision::F64);
                let f32_op = spheroidal_op(pol, basis, GridPrecision::F32);
                let Some(backend) = metal(&f32_op) else {
                    return;
                };
                let mut backend = backend.with_tuning(casa_imaging_metal::MetalTuning {
                    enable_svd_spheroidal: false,
                    ..casa_imaging_metal::MetalTuning::default()
                });
                let keys = [CfKey::default()];
                let placed = make_placements(&f32_op, &keys, 600, false, &mut rng);
                let buf = make_block(&placed, pol.npol(), &mut rng);
                let planes = PlaneRange::single(0);
                let (mut cpu_acc, mut metal_acc) = if half_plane {
                    (
                        f64_op.accumulator_half_plane(planes, None, ModeSet::DATA_PSF),
                        MetalBackend::accumulator(f32_op.accumulator_layout_half_plane(
                            planes,
                            None,
                            ModeSet::DATA_PSF,
                        ))
                        .unwrap(),
                    )
                } else {
                    (
                        f64_op.accumulator(planes, None, ModeSet::DATA_PSF),
                        MetalBackend::accumulator(f32_op.accumulator_layout(
                            planes,
                            None,
                            ModeSet::DATA_PSF,
                        ))
                        .unwrap(),
                    )
                };
                let mut cpu = CpuBackend::new();
                for mode in [Mode::Data, Mode::Psf] {
                    cpu.apply(
                        &buf.block(),
                        f64_op.cf(),
                        Work::Grid {
                            mode,
                            acc: &mut cpu_acc,
                        },
                    )
                    .unwrap();
                }
                backend
                    .apply_data_and_psf_parts(
                        std::slice::from_ref(&buf.block()),
                        f32_op.cf(),
                        &mut metal_acc,
                        None,
                    )
                    .unwrap();
                backend.complete().unwrap();
                assert_grid_vs_f64(
                    &metal_acc,
                    &cpu_acc,
                    &format!("pso {p_name}_{b_name}_hp={half_plane}"),
                );
            }
        }
    }
}

#[test]
fn counting_laws_half_plane_grid_bytes_and_fold_state_bytes() {
    if !casa_imaging_metal::available() {
        return;
    }
    let op = wplanes_op(PolKind::StokesI, Basis::Constant, GridPrecision::F32, 16);
    let planes = PlaneRange::single(0);
    let full_layout = op.accumulator_layout(planes, None, ModeSet::DATA_PSF);
    let half_layout = op.accumulator_layout_half_plane(planes, None, ModeSet::DATA_PSF);

    let before = casa_imaging_metal::device_bytes();
    let half_acc = MetalBackend::accumulator(half_layout.clone()).unwrap();
    let after = casa_imaging_metal::device_bytes();
    let actual_delta = after - before;
    assert_eq!(
        actual_delta,
        MetalBackend::grid_bytes(&half_layout),
        "half-plane MetalBackend::grid_bytes must match exact allocated device bytes"
    );
    assert!(
        MetalBackend::grid_bytes(&half_layout) < MetalBackend::grid_bytes(&full_layout),
        "half-plane grid bytes must be strictly less than full-plane"
    );
    drop(half_acc);
    assert_eq!(casa_imaging_metal::device_bytes(), before);

    // Check fold_state_bytes stays tiny (< 2 KB/plane even for 4860^2).
    let wide_geom = GridGeometry::new(
        ImageExtent {
            shape: [4050, 4050],
            increment_rad: [-1e-5, 1e-5],
            reference_pixel: [2025, 2025],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .unwrap();
    let wide_op = MeasurementOperator::new(
        wide_geom.clone(),
        Basis::Constant,
        PolKind::StokesI.routing(),
        Box::new(Spheroidal::new(&wide_geom, &PolKind::StokesI.routing())),
        GridPrecision::F32,
    );
    let wide_layout = wide_op.accumulator_layout_half_plane(planes, None, ModeSet::DATA);
    let fold_bytes = casa_imaging_metal::fold_state_bytes(&wide_layout);
    assert!(
        fold_bytes > 0 && fold_bytes < 2048,
        "4860^2 half-plane fold_state_bytes={fold_bytes} must be < 2 KB/plane"
    );

    // Also verify region half-plane tile works cleanly on Metal.
    let [nx, ny] = op.geometry().grid_shape();
    let halo_x = usize::from(op.cf().max_half_support()[0]);
    let region_tile = Tile::half_plane_rows([nx, ny], halo_x, 0, ny / 2 + halo_x + 1);
    let region_layout = op.accumulator_layout_half_plane(planes, Some(region_tile), ModeSet::DATA);
    let before_reg = casa_imaging_metal::device_bytes();
    let reg_acc = MetalBackend::accumulator(region_layout.clone()).unwrap();
    assert_eq!(
        casa_imaging_metal::device_bytes() - before_reg,
        MetalBackend::grid_bytes(&region_layout)
    );
    drop(reg_acc);
}
