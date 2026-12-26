// SPDX-License-Identifier: LGPL-3.0-or-later
//! #2837 laws for full-Stokes `IQUV` and cross-hand conjugate-pair (`QU`, `UV`,
//! `Q`, `U`, `V`) Hermitian half-plane gridding, prediction, residuals,
//! adjointness, unequal per-correlation weights, partial flags, and exclusions.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_model::{EvlaDishSurface, PolarizationCoordinate};
use casa_imaging_operator::{
    AiryDish, Awp2Sampling, Basis, CellHold, ConvolutionFunctionSet, CpuBackend, GridBackend,
    GridGeometry, GridPadding, GridPrecision, ImageExtent, MeasurementOperator, Mode, ModeSet,
    ModelImages, ModelPlane, ModelPrescale, MosaicPb, MosaicRules, MosaicWindow, NormalImages,
    Placement, PlaneRange, PolarizationRouting, RowContext, SampleBuffer, Tile, WPlaneCount,
    WPlanes, Work,
};
use casa_numerics::PrimaryBeam;
use common::{IMAGE, Rng, geometry, geometry_of, placements};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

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

fn random_model(shape: [usize; 2], terms: usize, pols: usize, rng: &mut Rng) -> ModelImages {
    let images = (0..terms * pols)
        .map(|_| Array2::from_shape_fn((shape[1], shape[0]), |_| rng.signed() as f32))
        .collect();
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    }
}

/// Build a sample buffer with genuinely unequal per-correlation weights,
/// partial correlation flags (including cross-hand only flags where `W_RL != W_LR`),
/// and placements hitting `u < 0`, `u == 0`, `u > 0`, and `v == 0`.
fn partial_flag_samples_with(
    geom: &GridGeometry,
    count: usize,
    planes: u32,
    npol: usize,
    rng: &mut Rng,
    mut adjust: impl FnMut(usize, &mut Placement, &mut Rng),
) -> (SampleBuffer, Vec<Complex64>, Vec<f64>) {
    let mut placed = placements(geom, count, planes, rng);
    for (idx, p) in placed.iter_mut().enumerate() {
        p.spectral = rng.signed() as f32 * 0.25;
        if idx < 12 {
            // Pin explicit boundary anchors at u == 0 and v == 0, plus both signs of u.
            match idx % 4 {
                0 => p.u = 0.0,
                1 => p.v = 0.0,
                2 => p.u = -p.u.abs().max(1.0),
                _ => p.u = p.u.abs().max(1.0),
            }
        }
        adjust(idx, p, rng);
    }
    let mut buf = SampleBuffer::new(npol);
    let mut raw_values = Vec::with_capacity(placed.len() * npol);
    let mut raw_weights = Vec::with_capacity(placed.len() * npol);
    for (idx, p) in placed.iter().enumerate() {
        let mut vals = vec![Complex32::default(); npol];
        let mut wts = vec![0.0_f32; npol];
        let phasor = Complex64::from_polar(1.0, p.phase);
        for c in 0..npol {
            // Deliberately asymmetric per-correlation weights & partial flags.
            let flagged = (idx % 5 == 0 && c == 1 % npol)
                || (idx % 7 == 0 && c == 2 % npol)
                || (idx % 11 == 0 && c == 0);
            let w = if flagged {
                0.0
            } else {
                0.3 + (c as f64 + 1.0) * 0.45 * rng.unit()
            };
            let v = Complex64::new(rng.signed(), rng.signed());
            let weighted = v * w * phasor;
            vals[c] = Complex32::new(weighted.re as f32, weighted.im as f32);
            wts[c] = w as f32;
            raw_values.push(v);
            raw_weights.push(w);
        }
        buf.push(*p, &vals, &wts);
    }
    (buf, raw_values, raw_weights)
}

fn partial_flag_buffer(
    geom: &GridGeometry,
    count: usize,
    planes: u32,
    npol: usize,
    rng: &mut Rng,
) -> SampleBuffer {
    partial_flag_samples_with(geom, count, planes, npol, rng, |_, _, _| {}).0
}

fn partial_flag_buffer_with(
    geom: &GridGeometry,
    count: usize,
    planes: u32,
    npol: usize,
    rng: &mut Rng,
    adjust: impl FnMut(usize, &mut Placement, &mut Rng),
) -> SampleBuffer {
    partial_flag_samples_with(geom, count, planes, npol, rng, adjust).0
}

fn assert_array_close(label: &str, got: &Array2<f32>, expected: &Array2<f32>, rel_tol: f64) {
    assert_eq!(got.shape(), expected.shape(), "{label}: shape mismatch");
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

fn assert_normal_close(
    label: &str,
    got: &NormalImages,
    expected: &NormalImages,
    modes: ModeSet,
    rel_tol: f64,
    sumwt_tol: f64,
) {
    assert_eq!(got.pols, expected.pols, "{label}: pols");
    for plane in 0..got.planes.len() {
        if modes.data {
            for t in 0..got.data_terms {
                for p in 0..got.pols {
                    assert_array_close(
                        &format!("{label} data(pl={plane},t={t},p={p})"),
                        got.data(plane, t, p),
                        expected.data(plane, t, p),
                        rel_tol,
                    );
                    let g = got.data_sumwt(plane, t, p);
                    let e = expected.data_sumwt(plane, t, p);
                    assert!(
                        (g - e).abs() <= sumwt_tol * e.abs().max(1.0),
                        "{label} data_sumwt(pl={plane},t={t},p={p}): got={g} expected={e}"
                    );
                }
            }
        }
        if modes.psf {
            for t in 0..got.psf_terms {
                for p in 0..got.pols {
                    assert_array_close(
                        &format!("{label} psf(pl={plane},t={t},p={p})"),
                        got.psf(plane, t, p),
                        expected.psf(plane, t, p),
                        rel_tol,
                    );
                    let g = got.psf_sumwt(plane, t, p);
                    let e = expected.psf_sumwt(plane, t, p);
                    assert!(
                        (g - e).abs() <= sumwt_tol * e.abs().max(1.0),
                        "{label} psf_sumwt(pl={plane},t={t},p={p}): got={g} expected={e}"
                    );
                }
            }
        }
        if modes.weight {
            for t in 0..got.psf_terms {
                for p in 0..got.pols {
                    assert_array_close(
                        &format!("{label} weight(pl={plane},t={t},p={p})"),
                        got.weight(plane, t, p).expect("got weight"),
                        expected.weight(plane, t, p).expect("expected weight"),
                        rel_tol,
                    );
                }
            }
        }
    }
}

fn assert_complex_close(label: &str, got: &[Complex32], expected: &[Complex32], rel_tol: f64) {
    assert_eq!(got.len(), expected.len(), "{label}: length");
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

fn verify_full_vs_half(
    label: &str,
    operator: &MeasurementOperator,
    block: &SampleBuffer,
    modes: ModeSet,
    model: &ModelImages,
    rel_tol: f64,
) {
    assert!(
        operator.supports_half_plane(modes),
        "{label}: expected supports_half_plane=true for {modes:?}"
    );
    let planes = PlaneRange::new(0, operator.basis().planes());
    let mut backend = CpuBackend::new();
    let mut full_acc = operator.accumulator(planes, None, modes);
    let mut half_acc = operator.accumulator_half_plane(planes, None, modes);
    for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
        if !modes.contains(mode) {
            continue;
        }
        backend
            .apply(
                &block.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut full_acc,
                },
            )
            .expect("full grid");
        backend
            .apply(
                &block.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut half_acc,
                },
            )
            .expect("half grid");
    }
    let full_img = operator.finish(full_acc).expect("finish full");
    let half_img = operator.finish(half_acc).expect("finish half");
    assert_normal_close(
        &format!("{label} grid"),
        &half_img,
        &full_img,
        modes,
        rel_tol,
        1.0e-13,
    );

    let full_model = operator
        .prepare_model(model, ModelPrescale::Unit)
        .expect("full model");
    let half_model = operator
        .prepare_model_half_plane(model, ModelPrescale::Unit)
        .expect("half model");
    let nvis = block.len() * block.npol();
    let mut full_pred = vec![Complex32::default(); nvis];
    let mut half_pred = vec![Complex32::default(); nvis];
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::Predict {
                model: &full_model,
                out: &mut full_pred,
            },
        )
        .expect("full predict");
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::Predict {
                model: &half_model,
                out: &mut half_pred,
            },
        )
        .expect("half predict");
    assert_complex_close(&format!("{label} predict"), &half_pred, &full_pred, rel_tol);

    let mut full_res_acc = operator.accumulator(planes, None, ModeSet::DATA);
    let mut half_res_acc = operator.accumulator_half_plane(planes, None, ModeSet::DATA);
    let mut full_res_vis = vec![Complex32::default(); nvis];
    let mut half_res_vis = vec![Complex32::default(); nvis];
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::ResidualGrid {
                model: &full_model,
                acc: &mut full_res_acc,
                residual_out: Some(&mut full_res_vis),
            },
        )
        .expect("full residual");
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::ResidualGrid {
                model: &half_model,
                acc: &mut half_res_acc,
                residual_out: Some(&mut half_res_vis),
            },
        )
        .expect("half residual");
    assert_complex_close(
        &format!("{label} residual_vis"),
        &half_res_vis,
        &full_res_vis,
        rel_tol,
    );
    let full_res_img = operator.finish(full_res_acc).expect("finish full resid");
    let half_res_img = operator.finish(half_res_acc).expect("finish half resid");
    assert_normal_close(
        &format!("{label} residual_img"),
        &half_res_img,
        &full_res_img,
        ModeSet::DATA,
        rel_tol,
        1.0e-13,
    );
}

#[test]
fn iquv_qu_uv_spheroidal_half_plane_matches_full_plane() {
    let geom = geometry();
    let mut rng = Rng::new(283_701);
    let cases: [(&str, &[Correlation], &[PolarizationCoordinate]); 6] = [
        ("circ_IQUV", &CIRC_IQUV, &STOKES_IQUV),
        ("lin_IQUV", &LIN_IQUV, &STOKES_IQUV),
        ("circ_QU", &RL_LR, &STOKES_QU),
        ("lin_UV", &XY_YX, &STOKES_UV),
        ("circ_Q_only", &RL_LR, &[PolarizationCoordinate::StokesQ]),
        ("lin_V_only", &XY_YX, &[PolarizationCoordinate::StokesV]),
    ];

    for (pol_name, corrs, req) in cases {
        let block = partial_flag_buffer(&geom, 240, 1, corrs.len(), &mut rng);
        for (precision, rel_tol) in [(GridPrecision::F64, 1.0e-6), (GridPrecision::F32, 1.0e-5)] {
            for (basis_name, basis) in [
                ("const", Basis::Constant),
                (
                    "mtmfs2",
                    Basis::Taylor {
                        terms: 2,
                        reference_hz: 1.5e9,
                    },
                ),
            ] {
                let op = common::operator_on(geom.clone(), precision, basis, corrs, req);
                let model =
                    random_model(geom.image().shape, basis.data_terms(), req.len(), &mut rng);
                let label = format!("sph_{pol_name}_{precision:?}_{basis_name}");
                verify_full_vs_half(&label, &op, &block, ModeSet::DATA_PSF, &model, rel_tol);
            }
        }
    }
}

#[test]
fn iquv_half_plane_wplanes_and_mosaic_pb_match_full_plane() {
    let mut rng = Rng::new(283_702);

    // 1. WPlanes with circular & linear IQUV + mixed w signs + partial flags.
    let w_geom = geometry_of([IMAGE, IMAGE], [-1.0e-3, 1.0e-3]);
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
    for (name, corrs) in [("w_circ_IQUV", &CIRC_IQUV), ("w_lin_IQUV", &LIN_IQUV)] {
        let pol = PolarizationRouting::compile(corrs, &STOKES_IQUV).expect("routing");
        let cf = WPlanes::new(&w_geom, &pol, WPlaneCount::Fixed(8)).expect("wplanes");
        let op = MeasurementOperator::new(
            w_geom.clone(),
            Basis::Constant,
            pol,
            Box::new(cf),
            GridPrecision::F64,
        );
        let block = partial_flag_buffer_with(&w_geom, 200, 1, 4, &mut rng, |idx, p, rng| {
            p.w = if idx.is_multiple_of(2) { 100.0 } else { -100.0 } * rng.unit();
            p.prediction_w_positive = p.w > 0.0;
            p.cf = op.cf().key(&ctx, 1.4e9, p.w);
        });
        let model = random_model(w_geom.image().shape, 1, 4, &mut rng);
        verify_full_vs_half(name, &op, &block, ModeSet::DATA_PSF, &model, 1.0e-6);
    }

    // 2. MosaicPb (asymmetric dissimilar dishes + pointing gradients + ModeSet::ALL) for IQUV & QU.
    let cell = 2.0e-5;
    let freq = 1.0e11;
    let m_geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-cell, cell],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("mosaic geom");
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
    for (name, corrs, req) in [
        (
            "mosaic_circ_IQUV",
            CIRC_IQUV.as_slice(),
            STOKES_IQUV.as_slice(),
        ),
        ("mosaic_circ_QU", RL_LR.as_slice(), STOKES_QU.as_slice()),
    ] {
        let pol = PolarizationRouting::compile(corrs, req).expect("routing");
        let cf = MosaicPb::new(
            MosaicRules::Tclean,
            &m_geom,
            &pol,
            freq,
            &dishes,
            std::slice::from_ref(&win),
        )
        .expect("mosaic");
        let op = MeasurementOperator::new(
            m_geom.clone(),
            Basis::Constant,
            pol,
            Box::new(cf),
            GridPrecision::F64,
        );
        let (block, values, weights) =
            partial_flag_samples_with(&m_geom, 180, 1, corrs.len(), &mut rng, |idx, p, rng| {
                let mctx = RowContext {
                    antenna_types: [
                        if idx.is_multiple_of(2) { 0 } else { 1 },
                        if idx.is_multiple_of(2) { 1 } else { 0 },
                    ],
                    ..ctx
                };
                p.cf = op.cf().key(&mctx, freq, p.w);
                p.gradient = m_geom
                    .pointing_gradient([4.0 * rng.signed() * (-cell), 4.0 * rng.signed() * cell]);
            });
        let model = random_model(m_geom.image().shape, 1, req.len(), &mut rng);
        verify_full_vs_half(name, &op, &block, ModeSet::ALL, &model, 1.0e-6);

        // Mosaic gridding clips at the edge, but prediction skips a kernel
        // that overhangs. Keep the original placements above and move a
        // copy toward the centre for the whole-support adjoint law.
        let samples = block.block();
        let mut interior = SampleBuffer::with_capacity(samples.npol, samples.len());
        let mut hold = CellHold::new();
        for (i, mut p) in samples.placements.iter().copied().enumerate() {
            p.u *= 0.45;
            p.v *= 0.45;
            let taps = op.cf().taps(p.cf, &mut hold);
            let location = m_geom.locate(p.u, p.v, taps.oversampling());
            assert!(m_geom.fits(location, taps.half_support()));
            interior.push(p, samples.values_of(i), samples.weights_of(i));
        }
        check_adjoint(
            name,
            &op,
            &interior,
            &values,
            &weights,
            2.0,
            &mut Rng::new(283_705),
        );
    }
}

fn check_adjoint(
    label: &str,
    op: &MeasurementOperator,
    block: &SampleBuffer,
    raw_values: &[Complex64],
    raw_weights: &[f64],
    basis_factor: f64,
    rng: &mut Rng,
) {
    assert!(op.supports_half_plane(ModeSet::DATA));
    let pols = op.polarization().requested().len();
    let shape = op.geometry().image().shape;
    let x = random_model(shape, 1, pols, rng);
    let half_model = op
        .prepare_model_half_plane(&x, ModelPrescale::Unit)
        .expect("half model");
    let nvis = block.len() * block.npol();
    let mut ax = vec![Complex32::default(); nvis];
    let mut backend = CpuBackend::new();
    backend
        .apply(
            &block.block(),
            op.cf(),
            Work::Predict {
                model: &half_model,
                out: &mut ax,
            },
        )
        .expect("predict");

    // Adjoint: grid `y` (pre-multiplied visibilities in `block`).
    let mut acc = op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    backend
        .apply(
            &block.block(),
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc,
            },
        )
        .expect("grid");
    let a_star_y = op.finish(acc).expect("finish");

    // Match `t0_laws::adjoint_operator_law`:
    // `Re<Ax, d*w> == basis_factor * <x, A* d>` where `basis_factor == 2.0`
    // for Stokes I/Q/U/V (`to_requested == (1/2) * from_requested^H`).
    let visibility_side: f64 = ax
        .iter()
        .zip(raw_values)
        .zip(raw_weights)
        .map(|((a, d), w)| (Complex64::new(f64::from(a.re), f64::from(a.im)).conj() * d * w).re)
        .sum();
    let correction = op.cf().image_correction();
    let offset = op.geometry().image_origin();
    let mut image_side = 0.0_f64;
    for (p, xp) in x.planes[0].images.iter().enumerate() {
        let hp = a_star_y.data(0, 0, p);
        for ((y, x_col), &hv) in hp.indexed_iter() {
            let (gx, gy) = (x_col + offset[0], y + offset[1]);
            let factor = correction.model_at(gx, gy) / correction.at(gx, gy);
            image_side += f64::from(xp[(y, x_col)]) * f64::from(hv) * factor;
        }
    }
    let rhs = basis_factor * image_side;
    let scale = common::adjoint_scale(visibility_side, rhs).max(1.0);
    assert!(
        (visibility_side - rhs).abs() <= 1.0e-5 * scale,
        "{label}: adjoint mismatch <Ax,d>={visibility_side:.9e} vs {basis_factor}*<x,A*d>={rhs:.9e} (rel={:.3e})",
        (visibility_side - rhs).abs() / scale
    );
}

/// Exact adjointness law `<A x, y> == <x, A* y>` on the half-plane path for
/// circular/linear `IQUV`, `QU`, and `UV` with unequal weights & partial flags
/// across `Spheroidal` and `WPlanes`. The mosaic fixture checks the same law above.
#[test]
fn iquv_qu_uv_half_plane_satisfies_adjoint_identity() {
    let mut rng = Rng::new(283_703);
    let geom = geometry();

    for (name, corrs, req) in [
        (
            "adj_sph_circ_IQUV",
            CIRC_IQUV.as_slice(),
            STOKES_IQUV.as_slice(),
        ),
        (
            "adj_sph_lin_IQUV",
            LIN_IQUV.as_slice(),
            STOKES_IQUV.as_slice(),
        ),
        ("adj_sph_QU", RL_LR.as_slice(), STOKES_QU.as_slice()),
        ("adj_sph_UV", XY_YX.as_slice(), STOKES_UV.as_slice()),
    ] {
        let op = common::operator_on(
            geom.clone(),
            GridPrecision::F64,
            Basis::Constant,
            corrs,
            req,
        );
        let (block, vals, wts) =
            partial_flag_samples_with(&geom, 180, 1, corrs.len(), &mut rng, |_, _, _| {});
        check_adjoint(name, &op, &block, &vals, &wts, 2.0, &mut rng);
    }

    // WPlanes adjointness on circular IQUV.
    let w_geom = geometry_of([IMAGE, IMAGE], [-1.0e-3, 1.0e-3]);
    let w_pol = PolarizationRouting::compile(&CIRC_IQUV, &STOKES_IQUV).expect("routing");
    let w_cf = WPlanes::new(&w_geom, &w_pol, WPlaneCount::Fixed(8)).expect("wplanes");
    let w_op = MeasurementOperator::new(
        w_geom.clone(),
        Basis::Constant,
        w_pol,
        Box::new(w_cf),
        GridPrecision::F64,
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
    let (w_block, w_vals, w_wts) =
        partial_flag_samples_with(&w_geom, 160, 1, 4, &mut rng, |idx, p, rng| {
            // Pull placements well inside the grid so WPlanes' larger support stays
            // strictly inside `GridEdge::Sectioned` (`0..nx-1`, `0..ny-1`) on both
            // forward and adjoint sides (`wplanes_laws::fits`).
            p.u *= 0.45;
            p.v *= 0.45;
            p.w = if idx.is_multiple_of(2) { 80.0 } else { -80.0 } * rng.unit();
            p.prediction_w_positive = p.w > 0.0;
            p.cf = w_op.cf().key(&ctx, 1.4e9, p.w);
        });
    check_adjoint(
        "adj_wplanes_circ_IQUV",
        &w_op,
        &w_block,
        &w_vals,
        &w_wts,
        2.0,
        &mut rng,
    );
}

#[test]
fn iquv_half_plane_region_merge_and_prescale_and_polarized_aw_guards() {
    let geom = geometry();
    let mut rng = Rng::new(283_704);
    let op = common::operator_on(
        geom.clone(),
        GridPrecision::F64,
        Basis::Constant,
        &CIRC_IQUV,
        &STOKES_IQUV,
    );
    let [_, ny] = geom.grid_shape();
    let hx = usize::from(op.cf().max_half_support()[0]);
    let hy = usize::from(op.cf().max_half_support()[1]);
    let block = partial_flag_buffer(&geom, 200, 1, 4, &mut rng);

    // 1. Region-partitioned half-plane tiles merge identically to single half-plane.
    let split = ny / 2;
    let tiles = [
        Tile::half_plane_rows(geom.grid_shape(), hx, 0, (split + hy).min(ny + 1)),
        Tile::half_plane_rows(geom.grid_shape(), hx, split.saturating_sub(hy), ny + 1),
    ];
    let mut b0 = SampleBuffer::new(4);
    let mut b1 = SampleBuffer::new(4);
    let blk = block.block();
    for i in 0..blk.len() {
        let p = blk.placements[i];
        let loc = geom.locate(p.u, p.v, op.cf().gridding_oversampling(p.cf));
        let row = op.half_plane_anchor_row(loc);
        if row < split {
            b0.push(p, blk.values_of(i), blk.weights_of(i));
        } else {
            b1.push(p, blk.values_of(i), blk.weights_of(i));
        }
    }
    let mut backend = CpuBackend::new();
    let mut acc0 =
        op.accumulator_half_plane(PlaneRange::single(0), Some(tiles[0]), ModeSet::DATA_PSF);
    let mut acc1 =
        op.accumulator_half_plane(PlaneRange::single(0), Some(tiles[1]), ModeSet::DATA_PSF);
    let mut single = op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    for mode in [Mode::Data, Mode::Psf] {
        backend
            .apply(
                &b0.block(),
                op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut acc0,
                },
            )
            .unwrap();
        backend
            .apply(
                &b1.block(),
                op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut acc1,
                },
            )
            .unwrap();
        backend
            .apply(
                &blk,
                op.cf(),
                Work::Grid {
                    mode,
                    acc: &mut single,
                },
            )
            .unwrap();
    }
    let mut merged = op.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    merged.merge_from(&acc0).unwrap();
    merged.merge_from(&acc1).unwrap();
    let merged_img = op.finish(merged).unwrap();
    let single_img = op.finish(single).unwrap();
    assert_normal_close(
        "iquv_region_merge",
        &merged_img,
        &single_img,
        ModeSet::DATA_PSF,
        1.0e-12,
        1.0e-14,
    );

    // 2. `ModelPrescale::GridPlanes` with unequal conjugate-partner factors is refused on
    //    half-plane, while equal partner factors succeed (and full-plane still accepts unequal).
    let model = random_model(geom.image().shape, 1, 4, &mut rng);
    let mk_factor = |v: f32| Array2::from_elem((IMAGE, IMAGE), v);
    let unequal = [
        mk_factor(1.0),
        mk_factor(0.8),
        mk_factor(1.2),
        mk_factor(1.0),
    ];
    assert!(
        op.prepare_model_half_plane(&model, ModelPrescale::GridPlanes(&unequal))
            .is_err(),
        "unequal conjugate-partner GridPlanes prescale must be rejected on half-plane"
    );
    assert!(
        op.prepare_model(&model, ModelPrescale::GridPlanes(&unequal))
            .is_ok(),
        "unequal GridPlanes prescale remains valid on full-plane"
    );
    let equal = [
        mk_factor(1.0),
        mk_factor(0.75),
        mk_factor(0.75),
        mk_factor(1.1),
    ];
    let hp_eq = op
        .prepare_model_half_plane(&model, ModelPrescale::GridPlanes(&equal))
        .expect("equal partner GridPlanes prescale succeeds on half-plane");
    let fp_eq = op
        .prepare_model(&model, ModelPrescale::GridPlanes(&equal))
        .expect("full prescale");
    let mut p_hp = vec![Complex32::default(); block.len() * 4];
    let mut p_fp = vec![Complex32::default(); block.len() * 4];
    backend
        .apply(
            &block.block(),
            op.cf(),
            Work::Predict {
                model: &hp_eq,
                out: &mut p_hp,
            },
        )
        .unwrap();
    backend
        .apply(
            &block.block(),
            op.cf(),
            Work::Predict {
                model: &fp_eq,
                out: &mut p_fp,
            },
        )
        .unwrap();
    assert_complex_close("iquv_equal_partner_prescale", &p_hp, &p_fp, 1.0e-6);

    // 3. Polarized multi-Mueller `Awp2` (2 Mueller planes) with `IQUV` stays safely on full-plane.
    let aw_geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-2.0e-4, 2.0e-4],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("aw geom");
    let surface = EvlaDishSurface::new(
        (0..=1250)
            .map(|i| {
                let r = f64::from(i) / 100.0;
                [r, 0.028 * r * r, 0.056 * r]
            })
            .collect(),
    )
    .expect("surface");
    let sampling = Awp2Sampling::squinted(&aw_geom).expect("squinted sampling");
    let aw_pol = PolarizationRouting::compile(&CIRC_IQUV, &STOKES_IQUV).expect("aw pol");
    let freqs = [1.5e9];
    let ws = [0.0, 200.0];
    let pas = [0.3];
    let screens = sampling
        .screens(&freqs, surface, false, &ws, &pas)
        .expect("squinted screens");
    let awp2 = screens.finish(
        &aw_geom,
        &aw_pol,
        (&freqs[..]).into(),
        (&ws[..]).into(),
        1.5e9,
        ((&pas[..]).into(), 0.0),
    );
    assert!(!awp2.mueller().is_scalar());
    let aw_op = MeasurementOperator::new(
        aw_geom,
        Basis::Constant,
        aw_pol,
        Box::new(awp2),
        GridPrecision::F64,
    );
    assert!(
        !aw_op.supports_half_plane(ModeSet::DATA),
        "polarized multi-Mueller AW IQUV must stay on full-plane"
    );
    assert!(
        !aw_op.supports_half_plane(ModeSet::DATA_PSF),
        "polarized multi-Mueller AW IQUV must stay on full-plane"
    );
}
