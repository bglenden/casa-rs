// SPDX-License-Identifier: LGPL-3.0-or-later
//! T0 laws of the W-projection kernel set: CASA's plane index, the
//! zero-|w| plane against the standard spheroidal taps, w-sign conjugation
//! pairing, the exact adjoint without a norm division, the `W · Re N`
//! `sumwt` rule, the sectioned grid edge and the support crop.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CellHold, CfKey, ConvolutionFunctionSet, CpuBackend, GridBackend, GridPrecision,
    KernelNormalisation, MAX_W_PLANES, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane,
    ModelPrescale, Placement, PlaneRange, PolarizationRouting, RowContext, SampleBuffer,
    Spheroidal, TapLayout, WPlaneCount, WPlanes, Work,
};
use casa_imaging_operator::{CellLocation, GridGeometry, GridPadding, ImageExtent, PaddingFactor};
use common::{IMAGE, Rng, buffer, placements, samples};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

const XX_YY: [Correlation; 2] = [Correlation::XX, Correlation::YY];
const STOKES_I: [PolarizationCoordinate; 1] = [PolarizationCoordinate::StokesI];
/// A wide field (3.4 arcmin cells, 3.7° across 64 pixels) so the w-term
/// phases reach radians within the planes' `0.25/|Δx|` range.
const WIDE_INCREMENT_RAD: f64 = 1.0e-3;

fn context() -> RowContext {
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

fn geometry() -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-WIDE_INCREMENT_RAD, WIDE_INCREMENT_RAD],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("wide geometry")
}

fn w_planes(planes: u32) -> WPlanes {
    let geometry = geometry();
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    WPlanes::new(&geometry, &polarization, WPlaneCount::Fixed(planes)).expect("planes")
}

fn operator_with(
    cf: Box<dyn ConvolutionFunctionSet>,
    precision: GridPrecision,
) -> MeasurementOperator {
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    MeasurementOperator::new(geometry(), Basis::Constant, polarization, cf, precision)
}

/// Whether `placement`'s support lies on the sectors `WProjectFT`'s
/// gridder covers, every column and row of the grid but its last
/// ([`GridEdge::Sectioned`](casa_imaging_operator::GridEdge::Sectioned)):
/// its prediction keeps the whole grid, so a support reaching the last
/// column or row is not gridded as it is predicted, in CASA as here.
fn fits(operator: &MeasurementOperator, placement: &Placement) -> bool {
    let mut hold = CellHold::new();
    let taps = operator.cf().taps(placement.cf, &mut hold);
    let location = operator
        .geometry()
        .locate(placement.u, placement.v, taps.oversampling());
    let [hx, hy] = taps.half_support().map(i64::from);
    let [nx, ny] = operator.geometry().grid_shape().map(|n| n as i64);
    location.x - hx >= 0
        && location.x + hx < nx - 1
        && location.y - hy >= 0
        && location.y + hy < ny - 1
}

/// Placements keyed by `cf` from random baselines with `w` in `±max_w`.
fn keyed_placements(
    operator: &MeasurementOperator,
    count: usize,
    max_w: f64,
    rng: &mut Rng,
) -> Vec<Placement> {
    let mut placed = placements(operator.geometry(), count, 1, rng);
    let cf = operator.cf();
    for placement in &mut placed {
        placement.w = rng.signed() * max_w;
        placement.prediction_w_positive = placement.w > 0.0;
        placement.cf = cf.key(&context(), 1.0e9, placement.w);
        if !fits(operator, placement) {
            // Pull the sample toward the grid centre so its support fits.
            placement.u *= 0.5;
            placement.v *= 0.5;
        }
    }
    placed.retain(|placement| fits(operator, placement));
    placed
}

/// The Hermitian partner of `placement`: the mirrored baseline with the
/// opposite `w`, whose plane is the same (`|w|`) and whose data would be
/// conjugated.
fn mirror(operator: &MeasurementOperator, placement: &Placement) -> Placement {
    Placement {
        u: -placement.u,
        v: -placement.v,
        w: -placement.w,
        prediction_w_positive: -placement.w > 0.0,
        phase: -placement.phase,
        cf: operator.cf().key(&context(), 1.0e9, -placement.w),
        ..*placement
    }
}

fn dirty(operator: &MeasurementOperator, block: &SampleBuffer) -> (Array2<f32>, f64) {
    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc,
            },
        )
        .expect("grid");
    let sumwt = acc.sumwt_at(0, 0, 0);
    let normal = operator.finish(acc).expect("finish");
    (normal.data(0, 0, 0).clone(), sumwt)
}

#[test]
fn plane_index_is_casa_nint_of_the_root_and_rows_past_the_last_plane_are_dropped() {
    let planes = w_planes(8);
    // wScale = (nW−1)² / (0.25/|Δx|).
    let expected_scale = 49.0 / (0.25 / WIDE_INCREMENT_RAD);
    assert!((planes.w_scale() - expected_scale).abs() < 1.0e-9 * expected_scale);
    let w_for = |root: f64| root * root / planes.w_scale();
    // `wprojgrid.f`: `swp` rounds the root, `owp` drops a row whose plane
    // lies past the last one (`loc(3) > wconvsize`); the key clamps only
    // for rows the set admits.
    for (root, plane, admitted) in [
        (0.0, 0, true),
        (0.49, 0, true),
        (0.51, 1, true),
        (1.4, 1, true),
        (1.6, 2, true),
        (6.6, 7, true),
        (7.4, 7, true),
        (7.6, 7, false),
        (40.0, 7, false),
    ] {
        assert_eq!(planes.plane_of(w_for(root)), plane, "root {root}");
        assert_eq!(planes.plane_of(-w_for(root)), plane, "root −{root}");
        assert_eq!(planes.admits(w_for(root)), admitted, "root {root}");
        assert_eq!(planes.admits(-w_for(root)), admitted, "root −{root}");
        let key = planes.key(&context(), 1.0e9, w_for(root));
        assert_eq!(key, CfKey::new(plane as u16, 0));
    }
    assert_eq!(planes.normalisation(), KernelNormalisation::RealSum);
    assert!(!planes.pointing_ramp());
}

#[test]
fn the_screen_is_the_padded_image_stepped_to_the_strict_even_composite_for_several_planes() {
    // `WPConvFunc::findConvFunction`: `convSize = max(Int(p nx), Int(p ny))`
    // for the grid's padding `p` (tclean's 1.2, the simulator tool's 1)
    // and, for `wConvSize > 1` only, `CompositeNumber::nextLargerEven`,
    // which returns the first even composite strictly above its argument
    // (1440 → 1458, 120 → 128, 76 → 80, 512 → 540); one plane keeps the raw
    // padded size. CASA transforms an odd raw size as is; the plane FFT here
    // takes even sides, so 121 becomes 122 (recorded deviation, #652 record
    // 43).
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    let (tclean, simulator) = (PaddingFactor::TCLEAN, PaddingFactor::SIMULATOR_WPROJECT);
    for (image, padding, planes, expected) in [
        (64, tclean, 8, 80),
        (64, tclean, 1, 76),
        (100, tclean, 2, 128),
        (100, tclean, 1, 120),
        (101, tclean, 1, 122),
        (1200, tclean, 2, 1458),
        (64, simulator, 8, 72),
        (512, simulator, 32, 540),
        (512, simulator, 1, 512),
    ] {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [image, image],
                increment_rad: [-WIDE_INCREMENT_RAD, WIDE_INCREMENT_RAD],
                reference_pixel: [image / 2, image / 2],
            },
            GridPadding::CasaComposite(padding),
        )
        .expect("geometry");
        if padding == simulator {
            // `FTMachine`'s `nextLargerEven(Int(n − 0.5))`: an even
            // composite image is its own grid.
            assert_eq!(geometry.grid_shape(), [image, image], "{image} pixels");
        }
        let set =
            WPlanes::new(&geometry, &polarization, WPlaneCount::Fixed(planes)).expect("planes");
        assert_eq!(
            set.screen_size(),
            expected,
            "{image} pixels padded by {}, {planes} planes",
            padding.get()
        );
    }
    // Projection needs CASA's padded grid, whose factor sizes the screen.
    let unpadded = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-WIDE_INCREMENT_RAD, WIDE_INCREMENT_RAD],
            reference_pixel: [32, 32],
        },
        GridPadding::None,
    )
    .expect("geometry");
    assert!(WPlanes::new(&unpadded, &polarization, WPlaneCount::Fixed(8)).is_err());
}

/// A set holds at most [`MAX_W_PLANES`] planes, the 16-bit index its kernel
/// key carries: more are refused before any screen is sized or built, for a
/// fixed count and for one `wStat` resolves to (#865 review: a plane index
/// past it panicked while predicting).
#[test]
fn more_planes_than_the_kernel_key_indexes_are_refused() {
    let geometry = geometry();
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    let most = u32::try_from(MAX_W_PLANES).expect("fits u32");
    assert!(WPlanes::screens_bytes(&geometry, WPlaneCount::Fixed(most), 1).is_ok());
    assert!(WPlanes::screens_bytes(&geometry, WPlaneCount::Fixed(most), 4).is_ok());
    assert!(WPlanes::screens_bytes(&geometry, WPlaneCount::Fixed(most + 1), 1).is_err());
    assert!(WPlanes::new(&geometry, &polarization, WPlaneCount::Fixed(most + 1)).is_err());
    // `wStat` on |w| up to 1e8 wavelengths asks for some 3.4 million planes.
    let auto = WPlaneCount::Auto {
        min_w: 0.0,
        max_w: 1.0e8,
        rms_w: 0.0,
    };
    assert!(WPlanes::screens_bytes(&geometry, auto, 1).is_err());
}

#[test]
fn the_zero_w_plane_is_the_spheroidal_kernel() {
    // Plane 0 is `FT[grdsf taper]` sampled four times per cell; the standard
    // set tabulates the analytic `(1 − ν²)·grdsf` at a hundred. At the
    // fine offsets both hold, the taps agree to the FFT's truncation of the
    // taper on the padded field of view.
    let geometry = geometry();
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    let spheroidal = Spheroidal::new(&geometry, &polarization);
    let planes = w_planes(8);
    let mut hold = CellHold::new();
    let TapLayout::SeparableReal {
        rows,
        support: 7,
        oversampling: 100,
    } = spheroidal.taps(CfKey::default(), &mut hold)
    else {
        panic!("standard taps");
    };
    let mut w_hold = CellHold::new();
    let TapLayout::Dense {
        data,
        support,
        oversampling: 4,
        mueller_planes: 1,
        ..
    } = planes.taps(CfKey::default(), &mut w_hold)
    else {
        panic!("dense plane");
    };
    let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
    let half = sx / 2;
    let peak = f64::from(rows[50 * 7 + 3]).powi(2);
    let mut worst = 0.0_f64;
    let mut worst_imaginary = 0.0_f64;
    for oy in 0..5 {
        for ox in 0..5 {
            let tile = &data[(oy * 5 + ox) * sx * sy..][..sx * sy];
            let row_x = &rows[(50 + (ox as i64 - 2) * 25) as usize * 7..][..7];
            let row_y = &rows[(50 + (oy as i64 - 2) * 25) as usize * 7..][..7];
            for iy in 0..sy {
                for ix in 0..sx {
                    let (kx, ky) = (ix as i64 - half as i64, iy as i64 - half as i64);
                    let expected = if kx.abs() <= 3 && ky.abs() <= 3 {
                        f64::from(row_x[(kx + 3) as usize]) * f64::from(row_y[(ky + 3) as usize])
                    } else {
                        0.0
                    };
                    let actual = tile[iy * sx + ix];
                    worst_imaginary = worst_imaginary.max(f64::from(actual.im.abs()));
                    worst = worst.max((f64::from(actual.re) - expected).abs());
                }
            }
        }
    }
    // `makeGWplane` fills `−inner/2 ≤ i < inner/2`, one row short of
    // symmetric, so plane 0 carries a small imaginary part in CASA too.
    assert!(
        worst_imaginary < 1.0e-3 * peak,
        "imaginary part {worst_imaginary} of peak {peak}"
    );
    // The FFT of the truncated taper differs from the analytic prolate
    // function at the 1e-3 level of the peak tap.
    assert!(
        worst < 1.0e-2 * peak,
        "worst tap difference {worst} of peak {peak}"
    );
}

#[test]
fn a_real_sky_predicts_conjugate_visibilities_at_hermitian_baselines() {
    let mut rng = Rng::new(61);
    let operator = operator_with(Box::new(w_planes(16)), GridPrecision::F64);
    let images = vec![Array2::from_shape_fn((IMAGE, IMAGE), |_| {
        rng.signed() as f32
    })];
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    };
    let prepared = operator
        .prepare_model(&model, ModelPrescale::Unit)
        .expect("prepared");
    // |w| up to the plane range so most samples land on complex planes;
    // the grid's valid anchors are one cell asymmetric, so keep the pairs
    // whose mirror fits too.
    let max_w = 0.9 * 0.25 / WIDE_INCREMENT_RAD;
    let placed = keyed_placements(&operator, 60, max_w, &mut rng)
        .into_iter()
        .filter(|placement| fits(&operator, &mirror(&operator, placement)))
        .collect::<Vec<_>>();
    assert!(placed.iter().any(|placement| placement.cf.group > 8));
    let mut forward = SampleBuffer::new(2);
    let mut mirrored = SampleBuffer::new(2);
    for placement in &placed {
        forward.push(*placement, &[Complex32::default(); 2], &[1.0; 2]);
        mirrored.push(
            mirror(&operator, placement),
            &[Complex32::default(); 2],
            &[1.0; 2],
        );
    }
    let predict = |block: &SampleBuffer| {
        let mut out = vec![Complex32::default(); block.len() * 2];
        CpuBackend::new()
            .apply(
                &block.block(),
                operator.cf(),
                Work::Predict {
                    model: &prepared,
                    out: &mut out,
                },
            )
            .expect("predict");
        out
    };
    let (direct, mirror) = (predict(&forward), predict(&mirrored));
    let scale = direct
        .iter()
        .map(|value| f64::from(value.norm()))
        .fold(0.0, f64::max);
    for (a, b) in direct.iter().zip(&mirror) {
        let difference = (Complex64::new(f64::from(a.re), f64::from(a.im))
            - Complex64::new(f64::from(b.re), -f64::from(b.im)))
        .norm();
        assert!(
            difference <= 1.0e-5 * scale,
            "{a} vs conj({b}), scale {scale}"
        );
    }
}

#[test]
fn w_planes_are_exactly_adjoint_without_a_norm_division() {
    let mut rng = Rng::new(67);
    let operator = operator_with(Box::new(w_planes(16)), GridPrecision::F64);
    let max_w = 0.9 * 0.25 / WIDE_INCREMENT_RAD;
    let placed = keyed_placements(&operator, 150, max_w, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let images = vec![Array2::from_shape_fn((IMAGE, IMAGE), |_| {
        rng.signed() as f32
    })];
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    };
    let prepared = operator
        .prepare_model(&model, ModelPrescale::Unit)
        .expect("prepared");
    let mut predicted = vec![Complex32::default(); placed.len() * 2];
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Predict {
                model: &prepared,
                out: &mut predicted,
            },
        )
        .expect("predict");
    let visibility_side = predicted
        .iter()
        .zip(&values)
        .zip(&weights)
        .map(|((ax, d), w)| (Complex64::new(f64::from(ax.re), f64::from(ax.im)).conj() * d * w).re)
        .sum::<f64>();
    let (image, _) = dirty(&operator, &block);
    // `WProjectFT` multiplies the model by its sinc and divides the image
    // by it, so the pairing holds with the model carrying the ratio of the
    // two sides (as `MosaicFT`).
    let correction = operator.cf().image_correction();
    // The tables span the padded grid; the image sits at its origin.
    let offset = operator.geometry().image_origin();
    let image_side = image
        .indexed_iter()
        .map(|((y, x), image)| {
            let (gx, gy) = (x + offset[0], y + offset[1]);
            let factor = correction.model_at(gx, gy) / correction.at(gx, gy);
            f64::from(*image) * f64::from(model.planes[0].images[0][(y, x)]) * factor
        })
        .sum::<f64>();
    let scale = common::adjoint_scale(visibility_side, image_side);
    assert!(
        (visibility_side - image_side).abs() <= 1.0e-5 * scale,
        "{visibility_side} vs {image_side}"
    );
}

#[test]
fn sumwt_accumulates_the_weight_times_the_real_kernel_sum() {
    let mut rng = Rng::new(71);
    let operator = operator_with(Box::new(w_planes(16)), GridPrecision::F64);
    let max_w = 0.9 * 0.25 / WIDE_INCREMENT_RAD;
    let placed = keyed_placements(&operator, 40, max_w, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let (_, sumwt) = dirty(&operator, &block);
    // The block carries single-precision weights.
    let expected = placed
        .iter()
        .enumerate()
        .map(|(index, placement)| {
            (0..2)
                .map(|vpol| {
                    f64::from(weights[index * 2 + vpol] as f32)
                        * operator.prediction_norm(placement, vpol).re
                })
                .sum::<f64>()
        })
        .sum::<f64>();
    assert!(
        (sumwt - expected).abs() <= 1.0e-9 * expected.abs(),
        "{sumwt} vs {expected}"
    );
    assert!(
        (sumwt - weights.iter().sum::<f64>()).abs() > 1.0e-6,
        "complex planes make Re N differ from one"
    );
}

/// `WProjectFT::put` grids through the sectioned `sectgwgridd` (#980): a
/// sample whose support overruns the grid is gridded where its taps fall on
/// the sectors `findGridSector` cuts, which start at the grid's first
/// column and row (its 1-based `x0 = 1`) and reach every one but its last,
/// and adds `W · Σ Re(cwt)` over those taps alone to `sumwt`, wherever its
/// anchor lies (`onmywgrid` asks only that the support meet a sector).
/// Dropping such a sample, as the unsectioned `gwgrid` does, left the cube
/// planes of `test_cube_wproj_onefield`'s higher windows a little short of
/// CASA's `sumwt` and their PSFs 3.6% and 5.3% apart in normalized RMS.
///
/// On each edge of the grid, for both signs of `w`, with the anchor on the
/// grid and off it: `sumwt` is `W · Re Σ` of the taps on the sectors, read
/// from the kernel's own table, and the grid is the same sample spread
/// whole at an anchor whole cells inside, cropped to the sectors.
#[test]
fn a_support_overrunning_the_grid_weighs_the_taps_the_sectors_keep() {
    let operator = operator_with(Box::new(w_planes(16)), GridPrecision::F64);
    let geometry = operator.geometry();
    let n = geometry.grid_shape().map(|n| n as i64);
    let w_magnitude = 0.5 * 0.25 / WIDE_INCREMENT_RAD;
    let weights = [1.25, 0.75];
    let values = [Complex64::new(0.6, -0.8); 2];
    for w in [w_magnitude, -w_magnitude] {
        let key = operator.cf().key(&context(), 1.0e9, w);
        let mut hold = CellHold::new();
        let taps = operator.cf().taps(key, &mut hold);
        let half = taps.half_support().map(i64::from);
        assert!(half.iter().all(|half| *half >= 4), "half support {half:?}");
        for axis in 0..2 {
            for (low, outside) in [(true, false), (true, true), (false, false), (false, true)] {
                // Two cells overrun, the anchor on the grid; or the anchor
                // two cells off it, the support reaching back on.
                let edge = match (low, outside) {
                    (true, false) => half[axis] - 2,
                    (true, true) => -2,
                    (false, false) => n[axis] + 1 - half[axis],
                    (false, true) => n[axis] + 1,
                };
                let mut anchor = n.map(|n| n / 2 + 3);
                anchor[axis] = edge;
                let label = format!("w {w}, axis {axis}, low {low}, outside {outside}");
                let clipped = at_cell(&operator, key, w, anchor);
                let location = geometry.locate(clipped.u, clipped.v, taps.oversampling());
                assert_eq!([location.x, location.y], anchor, "{label}");
                // The same sample whole cells inside, its support on the grid.
                let mut inside = anchor;
                inside[axis] = n[axis] / 2;
                let whole = at_cell(&operator, key, w, inside);
                assert!(fits(&operator, &whole), "{label}");
                let (clipped_grid, sumwt) = grid_one(&operator, clipped, &values, &weights);
                let (whole_grid, whole_sumwt) = grid_one(&operator, whole, &values, &weights);
                let kept = kept_kernel_sum(&taps, location, n);
                let expected = weights.iter().sum::<f64>() * kept;
                assert!(
                    (sumwt - expected).abs() <= 1.0e-9 * expected.abs(),
                    "{label}: sumwt {sumwt}, the kept taps' W · Re N {expected}"
                );
                // The edge taps of a W plane oscillate, so clipping them
                // moves the sum either way.
                assert!(
                    (sumwt - whole_sumwt).abs() > 1.0e-6 * whole_sumwt.abs(),
                    "{label}: the support is clipped: {sumwt} against {whole_sumwt} whole"
                );
                let shift = [inside[0] - anchor[0], inside[1] - anchor[1]];
                let peak = whole_grid
                    .iter()
                    .fold(0.0_f64, |peak, cell| peak.max(cell.norm()));
                for y in 0..n[1] {
                    for x in 0..n[0] {
                        let on_sectors = x < n[0] - 1 && y < n[1] - 1;
                        let [sx, sy] = [x + shift[0], y + shift[1]];
                        let expected =
                            if on_sectors && (0..n[0]).contains(&sx) && (0..n[1]).contains(&sy) {
                                whole_grid[(sy * n[0] + sx) as usize]
                            } else {
                                Complex64::default()
                            };
                        let got = clipped_grid[(y * n[0] + x) as usize];
                        assert!(
                            (got - expected).norm() <= 1.0e-12 * peak,
                            "{label}: cell ({x}, {y}) holds {got}, the cropped whole spread {expected}"
                        );
                    }
                }
            }
        }
    }
}

/// `owp` keeps a prediction's whole support on the whole grid, its last
/// column and row included, where the sectors that grid it end one short:
/// a sample whose last tap lies on the grid's last column is gridded
/// clipped yet still predicted, as a point at the phase centre's unit
/// visibility; one a column further out predicts nothing.
#[test]
fn a_support_on_the_last_column_is_gridded_clipped_and_still_predicted() {
    let operator = operator_with(Box::new(w_planes(16)), GridPrecision::F64);
    let n = operator.geometry().grid_shape().map(|n| n as i64);
    let w = 0.5 * 0.25 / WIDE_INCREMENT_RAD;
    let key = operator.cf().key(&context(), 1.0e9, w);
    let mut hold = CellHold::new();
    let half = operator
        .cf()
        .taps(key, &mut hold)
        .half_support()
        .map(i64::from);
    let last = at_cell(&operator, key, w, [n[0] - 1 - half[0], n[1] / 2]);
    let beyond = at_cell(&operator, key, w, [n[0] - half[0], n[1] / 2]);
    let inside = at_cell(&operator, key, w, [n[0] / 2 + 3, n[1] / 2]);
    let weights = [1.0, 1.0];
    let values = [Complex64::new(1.0, 0.0); 2];
    let (_, last_sumwt) = grid_one(&operator, last, &values, &weights);
    let (_, inside_sumwt) = grid_one(&operator, inside, &values, &weights);
    assert!(
        (last_sumwt - inside_sumwt).abs() > 1.0e-6 * inside_sumwt.abs(),
        "the last column is not gridded: {last_sumwt} against {inside_sumwt}"
    );
    let mut block = SampleBuffer::new(2);
    for placement in [last, beyond] {
        block.push(placement, &[Complex32::default(); 2], &[1.0; 2]);
    }
    let centre = IMAGE / 2;
    let predicted = predict(&operator, &point_model([centre, centre]), &block);
    let unit = predicted[0].norm();
    assert!(
        (unit - 1.0).abs() < 0.1,
        "the last column's sample predicts the centred point's unit visibility, |P| {unit}"
    );
    assert_eq!(predicted[2], Complex32::default(), "beyond the grid");
}

/// A sample keyed `key` at `w` anchored at grid cell `cell`, a fraction of a
/// cell from its centre on each axis, with no phase.
fn at_cell(operator: &MeasurementOperator, key: CfKey, w: f64, cell: [i64; 2]) -> Placement {
    let geometry = operator.geometry();
    let [sx, sy] = geometry.scale();
    let [nx, ny] = geometry.grid_shape().map(|n| (n / 2) as f64);
    Placement {
        u: (cell[0] as f64 + 0.3 - nx) / sx,
        v: (cell[1] as f64 - 0.2 - ny) / sy,
        w,
        prediction_w_positive: w > 0.0,
        phase: 0.0,
        plane: 0,
        spectral: 0.0,
        cf: key,
        gradient: [0.0; 2],
    }
}

/// The data grid one `placement` of `values` and `weights` spreads, and its
/// `sumwt`.
fn grid_one(
    operator: &MeasurementOperator,
    placement: Placement,
    values: &[Complex64],
    weights: &[f64],
) -> (Vec<Complex64>, f64) {
    let block = buffer(&[placement], values, weights, 2);
    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc,
            },
        )
        .expect("grid");
    (acc.block::<f64>(0, 0, 0).to_vec(), acc.sumwt_at(0, 0, 0))
}

/// Scalar W cell at one fine offset, in full-grid coordinates.
fn w_cell<'a>(
    taps: &TapLayout<'a>,
    location: CellLocation,
) -> impl Iterator<Item = ([i64; 2], Complex32)> + 'a {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        panic!("W planes are dense");
    };
    assert_eq!(mueller_planes, 1);
    let [width, height] = support.map(usize::from);
    let tile =
        usize::from(location.oy) * (usize::from(oversampling) + 1) + usize::from(location.ox);
    let half = taps.half_support().map(i64::from);
    let first = [location.x - half[0], location.y - half[1]];
    data[tile * width * height..][..width * height]
        .chunks_exact(width)
        .enumerate()
        .flat_map(move |(iy, row)| {
            row.iter()
                .enumerate()
                .map(move |(ix, &tap)| ([first[0] + ix as i64, first[1] + iy as i64], tap))
        })
}

/// `Re Σ` of the taps of the dense W cell `taps` at `location`'s fine
/// offset that land on the sectors of an `n`-cell grid, every column and
/// row from the first to the last but one.
fn kept_kernel_sum(taps: &TapLayout<'_>, location: CellLocation, n: [i64; 2]) -> f64 {
    w_cell(taps, location)
        .filter_map(|([x, y], tap)| {
            ((0..n[0] - 1).contains(&x) && (0..n[1] - 1).contains(&y)).then_some(f64::from(tap.re))
        })
        .sum()
}

/// The discrete forward transform of a unit point through the exposed W
/// cell. Use the full padded grid and stored complex taps, independently of
/// the FFT, Taylor/polarization packing, Hermitian folding and CPU gather.
fn w_point_response(op: &MeasurementOperator, p: &Placement, pixel: [usize; 2]) -> Complex64 {
    let geom = op.geometry();
    let [nx, ny] = geom.grid_shape();
    let [ox, oy] = geom.image_origin();
    let [x, y] = [pixel[0] + ox, pixel[1] + oy];
    let dx = (x as f64 - (nx / 2) as f64) / nx as f64;
    let dy = (y as f64 - (ny / 2) as f64) / ny as f64;
    let mut hold = CellHold::new();
    let taps = op.cf().taps(p.cf, &mut hold);
    let at = geom.locate(p.u, p.v, taps.oversampling());
    assert!(fits(op, p));
    let mut sum = Complex64::default();
    for ([gx, gy], tap) in w_cell(&taps, at) {
        let gx = gx - (nx / 2) as i64;
        let gy = gy - (ny / 2) as i64;
        let phase = -std::f64::consts::TAU * (gx as f64 * dx + gy as f64 * dy) - p.phase;
        // wprojgrid.f conjugates a positive-w gridding tap. Prediction
        // takes its adjoint and applies no division by the kernel sum.
        let z = Complex64::new(f64::from(tap.re), f64::from(tap.im));
        sum += (if p.w > 0.0 { z } else { z.conj() }) * Complex64::from_polar(1.0, phase);
    }
    sum * op.cf().image_correction().model_at(x, y)
}

#[test]
fn polarized_taylor_w_predictions_follow_the_discrete_cell_on_both_grid_halves() {
    use Correlation::{XX, XY, YX, YY};
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    for precision in [GridPrecision::F32, GridPrecision::F64] {
        let geom = geometry();
        let pol =
            PolarizationRouting::compile(&[YX, XX, YY, XY], &[StokesI, StokesQ, StokesU, StokesV])
                .expect("routing");
        let basis = Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        };
        let cf = WPlanes::new(&geom, &pol, WPlaneCount::Fixed(8)).expect("wplanes");
        let op = MeasurementOperator::new(geom, basis, pol, Box::new(cf), precision);
        let [cx, cy] = op.geometry().grid_shape().map(|n| (n / 2) as i64);
        let pixel = [IMAGE / 2 - 17, IMAGE / 2 + 14];
        let tt0 = [1.25_f64, 0.25, -0.125, 0.375];
        let tt1 = [-0.625, 0.75, 0.5, -0.25];
        let images = tt0
            .into_iter()
            .chain(tt1)
            .map(|v| {
                let mut a = Array2::<f32>::zeros((IMAGE, IMAGE));
                a[(pixel[1], pixel[0])] = v as f32;
                a
            })
            .collect();
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images }],
        };
        let mut samples = SampleBuffer::new(4);
        let mut expected = Vec::new();
        for w in [-123.0, 123.0] {
            for x in [cx - 11, cx + 7] {
                let key = op.cf().key(&context(), 1.0e9, w);
                let mut p = at_cell(&op, key, w, [x, cy + 4]);
                p.phase = 0.47;
                p.spectral = if x < cx { -0.25 } else { 0.125 };
                samples.push(p, &[Complex32::default(); 4], &[1.0; 4]);
                let point = w_point_response(&op, &p, pixel);
                assert!(point.norm() > 0.5);
                let [i, q, u, v] = std::array::from_fn(|j| tt0[j] + f64::from(p.spectral) * tt1[j]);
                let pols = [
                    Complex64::new(u, -v),
                    Complex64::new(i + q, 0.0),
                    Complex64::new(i - q, 0.0),
                    Complex64::new(u, v),
                ];
                expected.extend(pols.map(|v| v * point));
            }
        }
        for half in [false, true] {
            let prepared = if half {
                op.prepare_model_half_plane(&model, ModelPrescale::Unit)
            } else {
                op.prepare_model(&model, ModelPrescale::Unit)
            }
            .expect("model grids");
            let mut got = vec![Complex32::default(); expected.len()];
            CpuBackend::new()
                .apply(
                    &samples.block(),
                    op.cf(),
                    Work::Predict {
                        model: &prepared,
                        out: &mut got,
                    },
                )
                .expect("predict");
            for (cell, (value, reference)) in got.iter().zip(&expected).enumerate() {
                let value = Complex64::new(f64::from(value.re), f64::from(value.im));
                let error = (value - reference).norm();
                assert!(
                    error < 2.0e-6,
                    "{precision:?} half={half} cell={cell} got {value} expected {reference}"
                );
            }
        }
    }
}

/// The predictions of `model` for every sample of `block`, `[sample][pol]`.
fn predict(
    operator: &MeasurementOperator,
    model: &ModelImages,
    block: &SampleBuffer,
) -> Vec<Complex32> {
    let prepared = operator
        .prepare_model(model, ModelPrescale::Unit)
        .expect("prepared");
    let mut out = vec![Complex32::default(); block.len() * 2];
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Predict {
                model: &prepared,
                out: &mut out,
            },
        )
        .expect("predict");
    out
}

fn point_model(pixel: [usize; 2]) -> ModelImages {
    let mut image = Array2::<f32>::zeros((IMAGE, IMAGE));
    image[(pixel[1], pixel[0])] = 1.0;
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: vec![image],
        }],
    }
}

#[test]
fn the_w_term_carries_the_same_sign_as_the_uv_term() {
    // `V(u, v, w) = ∫ I(l, m) e^{−2πi(ul + vm + w(n − 1))}` for the
    // MeasurementSet's uvw: the three terms share one sign, so whichever
    // sign the transform gives the placement `(u, v)` term, the `w` term
    // carries the same one. CASA realises this by conjugating the kernel
    // of a positive-w sample (`wprojgrid.f`), and `refim_point_wterm_vlad`
    // against CASA (IF-3 T1.5) pins it: the opposite parity decoheres the
    // far point to 0.46 of its flux. A plane's `w` is taken exactly, so no
    // quantisation enters; the phase `2π w (n − 1)` is 0.47 rad here, and
    // the wrong sign would miss the expectation by 0.9.
    let mut rng = Rng::new(31);
    let operator = operator_with(Box::new(w_planes(8)), GridPrecision::F64);
    let geometry = operator.geometry();
    let increment = geometry.image().increment_rad;
    let offset = [28_i64, -20];
    let centre = IMAGE as i64 / 2;
    let pixel = [
        usize::try_from(centre + offset[0]).expect("inside"),
        usize::try_from(centre + offset[1]).expect("inside"),
    ];
    let l = offset[0] as f64 * increment[0];
    let m = offset[1] as f64 * increment[1];
    let n_minus_one = (1.0 - l * l - m * m).sqrt() - 1.0;
    // Plane 5 of 8: `w = (5/7)² · 0.25/|Δx|` (`WPConvFunc`'s quadratic
    // spacing of the `maxW = −1` range).
    let w = (5.0_f64 / 7.0).powi(2) * 0.25 / increment[0].abs();
    let mut placed = placements(geometry, 4, 1, &mut rng);
    for placement in &mut placed {
        placement.u *= 0.3;
        placement.v *= 0.3;
        placement.phase = 0.0;
    }
    let at = |w: f64| {
        let mut block = SampleBuffer::new(2);
        for placement in &placed {
            let placement = Placement {
                w,
                prediction_w_positive: w > 0.0,
                cf: operator.cf().key(&context(), 1.0e9, w),
                ..*placement
            };
            assert!(fits(&operator, &placement));
            block.push(placement, &[Complex32::default(); 2], &[1.0; 2]);
        }
        predict(&operator, &point_model(pixel), &block)
    };
    let flat = at(0.0);
    let lifted = at(w);
    let widen = |value: Complex32| Complex64::new(f64::from(value.re), f64::from(value.im));
    for (index, placement) in placed.iter().enumerate() {
        let flat = widen(flat[index * 2]);
        let lifted = widen(lifted[index * 2]);
        assert!(
            flat.norm() > 0.5,
            "sample {index}: |P(w = 0)| {}",
            flat.norm()
        );
        let uv_phase = std::f64::consts::TAU * (placement.u * l + placement.v * m);
        let direction = flat / flat.norm();
        let minus = (direction - Complex64::from_polar(1.0, -uv_phase)).norm();
        let plus = (direction - Complex64::from_polar(1.0, uv_phase)).norm();
        assert!(
            minus.min(plus) < 0.3,
            "sample {index}: the (u, v) phase {uv_phase} is neither sign of {direction}"
        );
        let sign = if minus < plus { -1.0 } else { 1.0 };
        let expected = Complex64::from_polar(1.0, sign * std::f64::consts::TAU * w * n_minus_one);
        let ratio = lifted / flat;
        assert!(
            (ratio - expected).norm() < 0.15,
            "sample {index}: P(w)/P(0) = {ratio}, expected {expected} for w = {w}"
        );
    }
}

#[test]
fn supports_grow_with_w_and_the_largest_sets_the_halo() {
    let planes = w_planes(24);
    let supports = (0..planes.planes())
        .map(|plane| planes.half_support(plane))
        .collect::<Vec<_>>();
    assert!(
        supports.windows(2).all(|pair| pair[0] <= pair[1]),
        "{supports:?}"
    );
    assert!(
        supports[0] >= 3 && supports[0] <= 4,
        "plane 0 is the spheroidal: {supports:?}"
    );
    assert!(
        *supports.last().expect("planes") > supports[0],
        "{supports:?}"
    );
    assert_eq!(
        planes.max_half_support(),
        [*supports.last().expect("planes"); 2]
    );
    let one = w_planes(1);
    assert_eq!(one.planes(), 1);
    assert_eq!(one.plane_of(1.0e9), 0);
    let mut hold = CellHold::new();
    assert_eq!(one.taps(CfKey::default(), &mut hold).oversampling(), 2);
}

#[test]
fn parallel_w_planes_are_bitwise_identical_to_serial() {
    let geometry = geometry();
    let polarization = PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing");
    for count in [1, 2, 16] {
        let serial = WPlanes::new_parallel(&geometry, &polarization, WPlaneCount::Fixed(count), 1)
            .expect("serial");
        let parallel =
            WPlanes::new_parallel(&geometry, &polarization, WPlaneCount::Fixed(count), 4)
                .expect("parallel");
        assert_eq!(serial.planes(), parallel.planes(), "{count} planes");
        assert_eq!(
            serial.w_scale().to_bits(),
            parallel.w_scale().to_bits(),
            "{count} planes"
        );
        assert_eq!(serial.screen_size(), parallel.screen_size());
        assert_eq!(serial.max_half_support(), parallel.max_half_support());
        assert_eq!(serial.resident_bytes(), parallel.resident_bytes());
        let mut s_hold = CellHold::new();
        let mut p_hold = CellHold::new();
        for plane in 0..serial.planes() {
            let key = CfKey::new(plane as u16, 0);
            let TapLayout::Dense {
                data: s_data,
                norms: s_norms,
                support: s_sup,
                oversampling: s_os,
                mueller_planes: s_m,
            } = serial.taps(key, &mut s_hold)
            else {
                panic!("dense taps");
            };
            let TapLayout::Dense {
                data: p_data,
                norms: p_norms,
                support: p_sup,
                oversampling: p_os,
                mueller_planes: p_m,
            } = parallel.taps(key, &mut p_hold)
            else {
                panic!("dense taps");
            };
            assert_eq!((s_sup, s_os, s_m), (p_sup, p_os, p_m), "plane {plane}");
            assert_eq!(s_data.len(), p_data.len(), "plane {plane}");
            for (index, (a, b)) in s_data.iter().zip(p_data).enumerate() {
                assert_eq!(
                    (a.re.to_bits(), a.im.to_bits()),
                    (b.re.to_bits(), b.im.to_bits()),
                    "plane {plane} tap {index}"
                );
            }
            assert_eq!(s_norms.len(), p_norms.len(), "plane {plane}");
            for (index, (a, b)) in s_norms.iter().zip(p_norms).enumerate() {
                assert_eq!(
                    (a.re.to_bits(), a.im.to_bits()),
                    (b.re.to_bits(), b.im.to_bits()),
                    "plane {plane} norm {index}"
                );
            }
        }
        let [nx, ny] = geometry.grid_shape();
        let s_corr = serial.image_correction();
        let p_corr = parallel.image_correction();
        for y in 0..ny {
            for x in 0..nx {
                assert_eq!(s_corr.at(x, y).to_bits(), p_corr.at(x, y).to_bits());
                assert_eq!(
                    s_corr.model_at(x, y).to_bits(),
                    p_corr.model_at(x, y).to_bits()
                );
            }
        }
    }
}
