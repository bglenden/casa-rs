// SPDX-License-Identifier: LGPL-3.0-or-later
//! T0 laws for Hermitian half-plane gridding, prediction, transforms and exclusions.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
    PolarizationCoordinate,
};
use casa_imaging_operator::{
    AiryDish, AwCatalog, AwIndexing, Awp2, Awp2Sampling, Basis, CpuBackend, GridBackend,
    GridGeometry, GridPadding, GridPrecision, ImageExtent, MOSAIC_OVERSAMPLING,
    MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane, ModelPrescale, MosaicPb,
    MosaicRules, MosaicWindow, NormalImages, Placement, PlaneRange, PolarizationRouting,
    RowContext, SampleBuffer, Tile, WPlaneCount, WPlanes, Work,
};
use casa_numerics::PrimaryBeam;
use common::{IMAGE, Rng, buffer, geometry, geometry_of, placements, samples};
use ndarray::Array2;
use num_complex::Complex32;

const XX_YY: [Correlation; 2] = [Correlation::XX, Correlation::YY];
const RR_LL: [Correlation; 2] = [Correlation::RR, Correlation::LL];
const STOKES_I: [PolarizationCoordinate; 1] = [PolarizationCoordinate::StokesI];
const STOKES_IQ: [PolarizationCoordinate; 2] = [
    PolarizationCoordinate::StokesI,
    PolarizationCoordinate::StokesQ,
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

fn max_abs_array(array: &Array2<f32>) -> f64 {
    array.iter().map(|v| f64::from(v.abs())).fold(0.0, f64::max)
}

fn assert_array_close(label: &str, got: &Array2<f32>, expected: &Array2<f32>, rel_tol: f64) {
    assert_eq!(got.shape(), expected.shape(), "{label}: shape mismatch");
    let scale = max_abs_array(expected).max(1.0);
    let max_diff = got
        .iter()
        .zip(expected.iter())
        .map(|(a, b)| (f64::from(*a) - f64::from(*b)).abs())
        .fold(0.0, f64::max);
    assert!(
        max_diff <= rel_tol * scale,
        "{label}: max_diff={max_diff:.3e} exceeds tol={rel_tol:.3e} * scale={scale:.3e}"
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
    let pols = got.pols;
    assert_eq!(pols, expected.pols, "{label}: pols");
    if modes.data {
        for t in 0..got.data_terms {
            for p in 0..pols {
                assert_array_close(
                    &format!("{label} data(t={t},p={p})"),
                    got.data(0, t, p),
                    expected.data(0, t, p),
                    rel_tol,
                );
                let g = got.data_sumwt(0, t, p);
                let e = expected.data_sumwt(0, t, p);
                assert!(
                    (g - e).abs() <= sumwt_tol * e.abs().max(1.0),
                    "{label} data_sumwt(t={t},p={p}): got={g} expected={e}"
                );
            }
        }
    }
    if modes.psf {
        for t in 0..got.psf_terms {
            for p in 0..pols {
                assert_array_close(
                    &format!("{label} psf(t={t},p={p})"),
                    got.psf(0, t, p),
                    expected.psf(0, t, p),
                    rel_tol,
                );
                let g = got.psf_sumwt(0, t, p);
                let e = expected.psf_sumwt(0, t, p);
                assert!(
                    (g - e).abs() <= sumwt_tol * e.abs().max(1.0),
                    "{label} psf_sumwt(t={t},p={p}): got={g} expected={e}"
                );
            }
        }
    }
    if modes.weight {
        for t in 0..got.psf_terms {
            for p in 0..pols {
                let g = got.weight(0, t, p).expect("got weight");
                let e = expected.weight(0, t, p).expect("expected weight");
                assert_array_close(&format!("{label} weight(t={t},p={p})"), g, e, rel_tol);
                let gs = got.weight_sumwt(0, t, p);
                let es = expected.weight_sumwt(0, t, p);
                assert!(
                    (gs - es).abs() <= sumwt_tol * es.abs().max(1.0),
                    "{label} weight_sumwt(t={t},p={p}): got={gs} expected={es}"
                );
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
        "{label}: max_diff={max_diff:.3e} exceeds tol={rel_tol:.3e} * scale={scale:.3e}"
    );
}

fn check_operator_parity(
    label: &str,
    operator: &MeasurementOperator,
    block: &SampleBuffer,
    modes: ModeSet,
    model: &ModelImages,
    rel_tol: f64,
    sumwt_tol: f64,
) {
    assert!(
        operator.supports_half_plane(modes),
        "{label}: expected supports_half_plane=true for {modes:?}"
    );
    let mut backend = CpuBackend::new();
    let mut full_acc = operator.accumulator(PlaneRange::single(0), None, modes);
    let mut half_acc = operator.accumulator_half_plane(PlaneRange::single(0), None, modes);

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
    let full_images = operator.finish(full_acc).expect("finish full");
    let half_images = operator.finish(half_acc).expect("finish half");
    assert_normal_close(
        &format!("{label} grid"),
        &half_images,
        &full_images,
        modes,
        rel_tol,
        sumwt_tol,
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

    let mut full_res_acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    let mut half_res_acc =
        operator.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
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
        sumwt_tol,
    );
}

#[test]
fn spheroidal_f32_and_f64_constant_and_mtmfs_match_full_plane() {
    let geom = geometry();
    let mut rng = Rng::new(82_401);
    let placed = placements(&geom, 240, 1, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);

    for (precision, rel_tol, sumwt_tol) in [
        (GridPrecision::F32, 1.0e-5, 1.0e-14),
        (GridPrecision::F64, 1.0e-12, 1.0e-14),
    ] {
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
            for (pol_name, req) in [("I", STOKES_I.as_slice()), ("IQ", STOKES_IQ.as_slice())] {
                let operator = common::operator(precision, basis, &XX_YY, req);
                let model =
                    random_model(geom.image().shape, basis.data_terms(), req.len(), &mut rng);
                let label = format!("spheroidal_{precision:?}_{basis_name}_{pol_name}");
                check_operator_parity(
                    &label,
                    &operator,
                    &block,
                    ModeSet::DATA_PSF,
                    &model,
                    rel_tol,
                    sumwt_tol,
                );
            }
        }
    }
}

fn default_row_context() -> RowContext {
    RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0, 0],
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window: 0,
    }
}

#[test]
fn wplanes_left_right_and_mixed_w_match_full_plane() {
    let geom = geometry_of([IMAGE, IMAGE], [-1.0e-3, 1.0e-3]);
    let pol = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    let cf = WPlanes::new(&geom, &pol, WPlaneCount::Fixed(8)).expect("wplanes");
    let operator = MeasurementOperator::new(
        geom.clone(),
        Basis::Constant,
        pol,
        Box::new(cf),
        GridPrecision::F64,
    );

    let mut rng = Rng::new(82_402);
    let mut placed = placements(&geom, 260, 1, &mut rng);
    let ctx = default_row_context();
    for (idx, p) in placed.iter_mut().enumerate() {
        p.w = if idx.is_multiple_of(2) { 120.0 } else { -120.0 } * rng.signed().abs();
        p.prediction_w_positive = p.w > 0.0;
        if idx % 3 == 0 {
            p.u = -p.u.abs();
        } else if idx % 3 == 1 {
            p.u = p.u.abs();
        }
        p.cf = operator.cf().key(&ctx, 1.4e9, p.w);
    }
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let model = random_model(geom.image().shape, 1, 1, &mut rng);
    check_operator_parity(
        "wplanes_f64",
        &operator,
        &block,
        ModeSet::DATA_PSF,
        &model,
        1.0e-12,
        1.0e-14,
    );
}

#[test]
fn mosaic_pb_asymmetric_pointing_ramps_and_weights_match_full_plane() {
    let cell = 2.0e-5;
    let freq = 1.0e11;
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-cell, cell],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("geom");
    let pol = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    let dishes: [PrimaryBeam; 2] = [
        AiryDish::casa_alma(12.0, &geom).into(),
        AiryDish::casa_alma(7.0, &geom).into(),
    ];
    let win = MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![freq - 2.0e9, freq],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: vec![freq],
        buffer_band: None,
    };
    let cf =
        MosaicPb::new(MosaicRules::Tclean, &geom, &pol, freq, &dishes, &[win]).expect("mosaic");
    let operator = MeasurementOperator::new(
        geom.clone(),
        Basis::Constant,
        pol,
        Box::new(cf),
        GridPrecision::F64,
    );

    let mut rng = Rng::new(82_403);
    let mut placed = placements(&geom, 220, 1, &mut rng);
    let [nx, ny] = geom.grid_shape();
    let [sx, sy] = geom.scale();
    for (idx, p) in placed.iter_mut().enumerate() {
        // Pair dissimilar dishes (0,1) and (1,0) so aperture taps are genuinely asymmetric.
        let ctx = RowContext {
            native_frequency_ratio: 1.0,
            original_uvw_m: None,
            time_s: 0.0,
            antennas: [0, 1],
            antenna_types: [
                if idx.is_multiple_of(2) { 0 } else { 1 },
                if idx.is_multiple_of(2) { 1 } else { 0 },
            ],
            parallactic_angle_rad: [0.0; 2],
            field: 0,
            spectral_window: 0,
        };
        p.cf = operator.cf().key(&ctx, freq, p.w);
        p.gradient =
            geom.pointing_gradient([5.5 * rng.signed() * (-cell), 5.5 * rng.signed() * cell]);
        // Include a few edge-clipped samples at both x < cx and x >= cx.
        if idx < 8 {
            let sign = if idx.is_multiple_of(2) { -1.0 } else { 1.0 };
            p.u = sign * (nx as f64 / 2.0 - 3.2) / sx;
            p.v = (ny as f64 / 2.0 - 4.1) * rng.signed() / sy;
        }
    }
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let model = random_model(geom.image().shape, 1, 1, &mut rng);
    check_operator_parity(
        "mosaic_pb_f64_all",
        &operator,
        &block,
        ModeSet::ALL,
        &model,
        1.0e-11,
        1.0e-14,
    );
    let _ = MOSAIC_OVERSAMPLING;
}

fn build_awp2(geom: &GridGeometry, pol: &PolarizationRouting) -> Awp2 {
    let sampling = Awp2Sampling::new(geom, false).expect("sampling");
    let surface = EvlaDishSurface::new(
        (0..=1250)
            .map(|i| {
                let r = f64::from(i) / 100.0;
                [r, 0.028 * r * r, 0.056 * r]
            })
            .collect(),
    )
    .expect("surface");
    let freqs = [1.4e9, 1.6e9];
    let ws = [0.0, 450.0];
    let screens = sampling
        .screens(&freqs, surface, false, &ws, &[])
        .expect("screens");
    screens.finish(
        geom,
        pol,
        (&freqs[..]).into(),
        (&ws[..]).into(),
        1.5e9,
        ((&[][..]).into(), 0.0),
    )
}

#[test]
fn awp2_asymmetric_w_aperture_and_ramps_match_full_plane() {
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("geom");
    let pol = PolarizationRouting::compile(&RR_LL, &STOKES_I).expect("routing");
    let cf = build_awp2(&geom, &pol);
    let operator = MeasurementOperator::new(
        geom.clone(),
        Basis::Constant,
        pol,
        Box::new(cf),
        GridPrecision::F64,
    );

    let mut rng = Rng::new(82_404);
    let mut placed = placements(&geom, 160, 1, &mut rng);
    let ctx = default_row_context();
    let max_half = operator.cf().max_half_support();
    let [nx, ny] = geom.grid_shape();
    let [sx, sy] = geom.scale();
    for (idx, p) in placed.iter_mut().enumerate() {
        let freq = if idx.is_multiple_of(2) { 1.4e9 } else { 1.6e9 };
        p.w = rng.signed() * 400.0;
        p.prediction_w_positive = p.w > 0.0;
        p.cf = operator.cf().key(&ctx, freq, p.w);
        p.gradient =
            geom.pointing_gradient([3.0 * rng.signed() * (-1.0e-4), 3.0 * rng.signed() * 1.0e-4]);
        // Keep well within the unpadded grid for the largest Awp2 support.
        let lim_x = (nx as f64 / 2.0 - f64::from(max_half[0]) - 2.0) / sx;
        let lim_y = (ny as f64 / 2.0 - f64::from(max_half[1]) - 2.0) / sy;
        p.u = rng.signed() * lim_x;
        p.v = rng.signed() * lim_y;
    }
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let model = random_model(geom.image().shape, 1, 1, &mut rng);
    check_operator_parity(
        "awp2_f64",
        &operator,
        &block,
        ModeSet::DATA_PSF,
        &model,
        1.0e-11,
        1.0e-14,
    );
}

#[test]
fn boundary_nyquist_taps_and_region_strip_merge_match_full_plane() {
    let operator = common::operator(GridPrecision::F64, Basis::Constant, &XX_YY, &STOKES_I);
    let geom = operator.geometry();
    let [nx, ny] = geom.grid_shape();
    let [cx, cy] = [nx / 2, ny / 2];
    let [sx, sy] = geom.scale();
    let halo_x = usize::from(operator.cf().max_half_support()[0]);
    let halo_y = usize::from(operator.cf().max_half_support()[1]);

    // Explicitly place samples hitting x=0, y=0, cx-1, cx, cx+hx, nx-hx-1, ny-hy-1.
    let grid_points = [
        (0usize, 0usize),
        (hx_pos(halo_x), 0usize),
        (cx - 1, cy),
        (cx, 0usize),
        (cx, cy),
        (cx, ny - halo_y - 1),
        (nx - halo_x - 1, 0usize),
        (nx - halo_x - 1, ny - halo_y - 1),
        (hx_pos(halo_x), ny - halo_y - 1),
    ];
    let mut rng = Rng::new(82_405);
    let mut placed: Vec<Placement> = grid_points
        .iter()
        .enumerate()
        .map(|(i, &(gx, gy))| Placement {
            u: (gx as f64 + (rng.unit() - 0.5) * 0.4 - cx as f64) / sx,
            v: (gy as f64 + (rng.unit() - 0.5) * 0.4 - cy as f64) / sy,
            w: if i.is_multiple_of(2) { 1.0 } else { -1.0 },
            prediction_w_positive: i.is_multiple_of(2),
            phase: rng.signed(),
            plane: 0,
            spectral: 0.0,
            cf: Default::default(),
            gradient: [0.0; 2],
        })
        .collect();
    placed.extend(placements(geom, 120, 1, &mut rng));
    let (values, weights) = samples(&placed, 2, &mut rng);
    let full_block = buffer(&placed, &values, &weights, 2);

    let mut full_acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut single_half =
        operator.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut backend = CpuBackend::new();
    for mode in [Mode::Data, Mode::Psf] {
        backend
            .apply(
                &full_block.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut full_acc,
                },
            )
            .expect("full grid");
        backend
            .apply(
                &full_block.block(),
                operator.cf(),
                Work::Grid {
                    mode,
                    acc: &mut single_half,
                },
            )
            .expect("single half grid");
    }

    // Split into 3 region strips using Tile::half_plane_rows and merge_from.
    let bounds = [0, ny / 3, 2 * ny / 3, ny];
    let mut strip_accs: Vec<_> = (0..3)
        .map(|owner| {
            let first = bounds[owner].saturating_sub(halo_y);
            let last = if owner == 2 {
                ny + 1
            } else {
                (bounds[owner + 1] + halo_y).min(ny + 1)
            };
            let tile = Tile::half_plane_rows([nx, ny], halo_x, first, last);
            operator.accumulator_half_plane(PlaneRange::single(0), Some(tile), ModeSet::DATA_PSF)
        })
        .collect();

    let mut split_placed = [Vec::new(), Vec::new(), Vec::new()];
    let mut split_vals = [Vec::new(), Vec::new(), Vec::new()];
    let mut split_wts = [Vec::new(), Vec::new(), Vec::new()];
    for (idx, &p) in placed.iter().enumerate() {
        let loc = geom.locate(p.u, p.v, operator.cf().gridding_oversampling(p.cf));
        let row = operator.half_plane_anchor_row(loc);
        let owner = if row < bounds[1] {
            0
        } else if row < bounds[2] {
            1
        } else {
            2
        };
        split_placed[owner].push(p);
        split_vals[owner].extend_from_slice(&values[2 * idx..2 * idx + 2]);
        split_wts[owner].extend_from_slice(&weights[2 * idx..2 * idx + 2]);
    }
    for owner in 0..3 {
        let sb = buffer(
            &split_placed[owner],
            &split_vals[owner],
            &split_wts[owner],
            2,
        );
        for mode in [Mode::Data, Mode::Psf] {
            backend
                .apply(
                    &sb.block(),
                    operator.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut strip_accs[owner],
                    },
                )
                .expect("strip grid");
        }
    }
    let mut merged_half =
        operator.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    for strip in &strip_accs {
        merged_half.merge_from(strip).expect("merge half strip");
    }

    let full_img = operator.finish(full_acc).expect("finish full");
    let single_img = operator.finish(single_half).expect("finish single half");
    let merged_img = operator.finish(merged_half).expect("finish merged half");
    assert_normal_close(
        "boundary single half vs full",
        &single_img,
        &full_img,
        ModeSet::DATA_PSF,
        1.0e-12,
        1.0e-14,
    );
    assert_normal_close(
        "boundary merged half vs single half",
        &merged_img,
        &single_img,
        ModeSet::DATA_PSF,
        1.0e-13,
        1.0e-15,
    );
}

fn hx_pos(halo_x: usize) -> usize {
    halo_x
}

fn assert_half_plane_pol_support(
    geom: &GridGeometry,
    cases: &[(&[Correlation], &[PolarizationCoordinate])],
    expected: bool,
) {
    for &(corrs, req) in cases {
        let op = common::operator_on(
            geom.clone(),
            GridPrecision::F64,
            Basis::Constant,
            corrs,
            req,
        );
        assert_eq!(
            op.supports_half_plane(ModeSet::DATA),
            expected,
            "DATA half-plane support mismatch for {corrs:?} -> {req:?}"
        );
        assert_eq!(
            op.supports_half_plane(ModeSet::DATA_PSF),
            expected,
            "DATA_PSF half-plane support mismatch for {corrs:?} -> {req:?}"
        );
        assert_eq!(
            op.empty_model_grids_half_plane(PlaneRange::single(0))
                .is_ok(),
            expected
        );
    }
}

#[test]
fn half_plane_exclusions() {
    let geom = geometry();
    // 1. Conjugate-paired cross-hand and full-Stokes routings ARE admitted on
    //    scalar CFs (#2837); unpaired or uncoupled cross-hand routings stay excluded.
    let admitted: [(&[Correlation], &[PolarizationCoordinate]); 6] = [
        (
            &[Correlation::XY, Correlation::YX],
            &[PolarizationCoordinate::StokesU],
        ),
        (
            &[Correlation::XY, Correlation::YX],
            &[PolarizationCoordinate::StokesV],
        ),
        (
            &[Correlation::RL, Correlation::LR],
            &[PolarizationCoordinate::StokesQ],
        ),
        (
            &[Correlation::RL, Correlation::LR],
            &[PolarizationCoordinate::StokesU],
        ),
        (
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
        ),
        (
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
        ),
    ];
    assert_half_plane_pol_support(&geom, &admitted, true);

    let excluded: [(&[Correlation], &[PolarizationCoordinate]); 4] = [
        (&[Correlation::RL], &[PolarizationCoordinate::CircularRl]),
        (&[Correlation::XY], &[PolarizationCoordinate::LinearXy]),
        (
            &[Correlation::RL, Correlation::LR],
            &[
                PolarizationCoordinate::CircularRl,
                PolarizationCoordinate::CircularLr,
            ],
        ),
        (
            &[Correlation::XY, Correlation::YX],
            &[
                PolarizationCoordinate::LinearXy,
                PolarizationCoordinate::LinearYx,
            ],
        ),
    ];
    assert_half_plane_pol_support(&geom, &excluded, false);
    let rr_ll_iv = common::operator_on(
        geom.clone(),
        GridPrecision::F64,
        Basis::Constant,
        &RR_LL,
        &[
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesV,
        ],
    );
    assert!(rr_ll_iv.supports_half_plane(ModeSet::DATA_PSF));

    // 2. Tiny grid where nx / 2 + halo_x + 1 >= nx is excluded cleanly.
    let tiny = GridGeometry::new(
        ImageExtent {
            shape: [4, 4],
            increment_rad: [-2.0e-5, 2.0e-5],
            reference_pixel: [2, 2],
        },
        GridPadding::None,
    )
    .expect("tiny");
    let tiny_op = common::operator_on(tiny, GridPrecision::F64, Basis::Constant, &XX_YY, &STOKES_I);
    assert!(!tiny_op.supports_half_plane(ModeSet::DATA));

    // 3. AwCatalog supports Data/PSF half-plane, but excludes ModeSet::ALL (weight magnitude).
    let dir = tempfile::tempdir().expect("tempdir");
    let aw_geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("aw geom");
    let surface = EvlaDishSurface::new(
        (0..=125)
            .map(|i| {
                let r = i as f64 / 10.0;
                [r, r * r / 36.0, r / 18.0]
            })
            .collect(),
    )
    .expect("surface");
    let req = NativeAwRequestInput {
        surface,
        antenna_diameter_m: 25.0,
        frequencies: vec![NativeAwFrequencyGroup {
            spectral_window: 0,
            channel_frequencies_hz: vec![1.5e9],
            cf_frequency_hz: 1.5e9,
        }],
        w_values: vec![0.0],
        w_increment: 1.0,
        pa_values: vec![0.31],
        mueller_elements: vec![0, 15],
        reference_frequency_hz: 1.5e9,
        grid: NativeAwGrid {
            size: IMAGE,
            sky_increment_rad: [-4.0e-4, 4.0e-4],
            oversampling: 4,
        },
        terms: NativeAwTerms {
            aperture: true,
            w_term: false,
            prolate_spheroidal: false,
            wideband: false,
            conjugate_beams: false,
        },
        maximum_cells: 16,
    };
    AwCatalog::generate_native(dir.path(), &req, false, 2).expect("generate aw");
    let aw_pol = PolarizationRouting::compile(&RR_LL, &STOKES_I).expect("aw routing");
    let catalog = AwCatalog::open_casa(
        dir.path(),
        AwIndexing {
            conjugate_beams: false,
            image_reference_hz: 1.5e9,
            pa_tolerance_rad: 360.0_f32.to_radians(),
            feed_zero_angles_rad: None,
            rotation: None,
        },
        &aw_geom,
        &aw_pol,
        16,
    )
    .expect("open aw");
    let aw_op = MeasurementOperator::new(
        aw_geom,
        Basis::Constant,
        aw_pol,
        Box::new(catalog),
        GridPrecision::F64,
    );
    assert!(aw_op.supports_half_plane(ModeSet::DATA));
    assert!(aw_op.supports_half_plane(ModeSet::DATA_PSF));
    assert!(!aw_op.supports_half_plane(ModeSet::ALL));
}

struct HalfPlaneScopedRunner(usize);

impl casa_imaging_operator::TaskRunner for HalfPlaneScopedRunner {
    fn run_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        if self.0 <= 1 || items.len() <= 1 {
            return items
                .iter_mut()
                .enumerate()
                .try_for_each(|(i, item)| op(i, item));
        }
        let next = AtomicUsize::new(0);
        let first_err: Mutex<Option<(usize, E)>> = Mutex::new(None);
        let worker_slots: Vec<Mutex<Option<(usize, &mut T)>>> = items
            .iter_mut()
            .enumerate()
            .map(|(i, item)| Mutex::new(Some((i, item))))
            .collect();
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..self.0.min(worker_slots.len()) {
                handles.push(scope.spawn(|| {
                    loop {
                        let idx = next.fetch_add(1, Ordering::AcqRel);
                        if idx >= worker_slots.len() {
                            break;
                        }
                        if let Some((i, item)) = worker_slots[idx].lock().unwrap().take()
                            && let Err(err) = op(i, item)
                        {
                            let mut guard = first_err.lock().unwrap();
                            if guard.as_ref().is_none_or(|(prev, _)| i < *prev) {
                                *guard = Some((i, err));
                            }
                        }
                    }
                }));
            }
            for handle in handles {
                handle.join().expect("worker joined");
            }
        });
        first_err
            .into_inner()
            .unwrap()
            .map_or(Ok(()), |(_, err)| Err(err))
    }

    fn parallelism(&self) -> usize {
        self.0
    }
}

#[test]
fn parallel_half_plane_finish_and_prepare_model_match_serial_bit_for_bit() {
    let runner = HalfPlaneScopedRunner(4);
    let configs = [
        (
            "gpol1 stokes i f64 taylor",
            GridPrecision::F64,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            &XX_YY[..],
            &STOKES_I[..],
            1_usize,
        ),
        (
            "gpol2 stokes iq f32 taylor",
            GridPrecision::F32,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            &XX_YY[..],
            &STOKES_IQ[..],
            2_usize,
        ),
        (
            "gpol1 stokes i f32 cube5",
            GridPrecision::F32,
            Basis::ChannelLocal { planes: 5 },
            &XX_YY[..],
            &STOKES_I[..],
            1_usize,
        ),
    ];
    for (label, precision, basis, corrs, requested, expected_gpols) in configs {
        let operator = common::operator(precision, basis, corrs, requested);
        assert_eq!(
            operator.polarization().grid_pols(),
            expected_gpols,
            "{label}"
        );
        assert!(operator.supports_half_plane(ModeSet::DATA_PSF), "{label}");
        let geom = operator.geometry();
        let planes = basis.planes();
        let mut rng = Rng::new(7362);
        let placed = placements(geom, 300, planes, &mut rng);
        let (values, weights) = samples(&placed, corrs.len(), &mut rng);
        let block = buffer(&placed, &values, &weights, corrs.len());

        let mut backend = CpuBackend::new();
        let mut acc =
            operator.accumulator_half_plane(PlaneRange::new(0, planes), None, ModeSet::DATA_PSF);
        for mode in [Mode::Data, Mode::Psf] {
            backend
                .apply(
                    &block.block(),
                    operator.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut acc,
                    },
                )
                .expect("grid");
        }
        let acc_clone = acc.clone();
        let serial_img = operator.finish(acc).expect("serial half finish");
        let parallel_img = operator
            .finish_with(acc_clone, &runner)
            .expect("parallel half finish");
        assert_eq!(serial_img.first_plane, parallel_img.first_plane);
        assert_eq!(serial_img.pols, parallel_img.pols);
        for (p, (sp, pp)) in serial_img
            .planes
            .iter()
            .zip(&parallel_img.planes)
            .enumerate()
        {
            for (k, (a, b)) in sp
                .data
                .iter()
                .chain(&sp.psf)
                .chain(&sp.weight)
                .zip(pp.data.iter().chain(&pp.psf).chain(&pp.weight))
                .enumerate()
            {
                assert!(
                    a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| x.to_bits() == y.to_bits()),
                    "{label} plane {p} image {k}: bit mismatch"
                );
            }
            assert!(
                sp.sumwt
                    .iter()
                    .zip(&pp.sumwt)
                    .all(|(x, y)| x.to_bits() == y.to_bits()),
                "{label} plane {p}: sumwt mismatch"
            );
        }

        let model = ModelImages {
            first_plane: 0,
            planes: (0..planes)
                .map(|_| ModelPlane {
                    images: (0..basis.data_terms() * requested.len())
                        .map(|_| Array2::from_shape_fn((IMAGE, IMAGE), |_| rng.signed() as f32))
                        .collect(),
                })
                .collect(),
        };
        let prescale: Vec<_> = (0..planes)
            .map(|_| Array2::from_shape_fn((IMAGE, IMAGE), |_| 0.5 + 0.1 * rng.signed() as f32))
            .collect();
        for factor in [ModelPrescale::Unit, ModelPrescale::Planes(&prescale)] {
            let serial_model = operator
                .prepare_model_half_plane(&model, factor)
                .expect("serial half prepare");
            let parallel_model = operator
                .prepare_model_half_plane_with(&model, factor, &runner)
                .expect("parallel half prepare");
            assert_eq!(
                serial_model, parallel_model,
                "{label}: prepare_model equality"
            );
        }
    }
}
