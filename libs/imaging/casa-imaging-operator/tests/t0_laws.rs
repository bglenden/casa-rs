// SPDX-License-Identifier: LGPL-3.0-or-later
//! T0 laws of the standard operator on the CPU backend, both precisions:
//! adjoint dot product, PSF peak and symmetry, point-source shift,
//! `sumwt = ΣW`, worker-count invariance and f32/f64 agreement.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CpuBackend, GridBackend, GridPrecision, GridStorage, Mode, ModeSet, ModelImages,
    ModelPlane, ModelPrescale, NormalImages, Placement, PlaneRange, Tile, Work,
};
use common::{
    IMAGE, INCREMENT_RAD, Rng, buffer, geometry, geometry_of, max_abs, operator, operator_on,
    placements, samples,
};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

const XX_YY: [Correlation; 2] = [Correlation::XX, Correlation::YY];
const STOKES_I: [PolarizationCoordinate; 1] = [PolarizationCoordinate::StokesI];

fn tolerance(precision: GridPrecision) -> f64 {
    match precision {
        GridPrecision::F32 => 1.0e-4,
        GridPrecision::F64 => 1.0e-6,
    }
}

fn random_model(pols: usize, rng: &mut Rng) -> ModelImages {
    random_model_of([IMAGE, IMAGE], pols, rng)
}

/// Random model images over an `[nx, ny]` extent, each `[y][x]` as the
/// operator takes them.
fn random_model_of([nx, ny]: [usize; 2], pols: usize, rng: &mut Rng) -> ModelImages {
    let images = (0..pols)
        .map(|_| Array2::from_shape_fn((ny, nx), |_| rng.signed() as f32))
        .collect();
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    }
}

/// `⟨A x, d⟩_W` and `⟨x, A* W d⟩` agree. With requested correlations or a
/// single Stokes I plane the polarization basis is the identity and the law
/// is exact; with `[I, Q]` from `[XX, YY]` CASA's image-domain basis is
/// `½·Sᴴ`, so the image-side product is half the visibility-side one.
fn adjoint_law(precision: GridPrecision, requested: &[PolarizationCoordinate], basis_factor: f64) {
    adjoint_law_on(geometry(), precision, requested, basis_factor);
}

/// [`adjoint_law`] on `geometry`.
fn adjoint_law_on(
    geometry: casa_imaging_operator::GridGeometry,
    precision: GridPrecision,
    requested: &[PolarizationCoordinate],
    basis_factor: f64,
) {
    let operator = operator_on(geometry, precision, Basis::Constant, &XX_YY, requested);
    adjoint_operator_law(operator, precision, requested.len(), basis_factor);
}

fn adjoint_operator_law(
    operator: casa_imaging_operator::MeasurementOperator,
    precision: GridPrecision,
    pols: usize,
    basis_factor: f64,
) {
    let shape = operator.geometry().image().shape;
    let mut rng = Rng::new(7);
    let placed = placements(operator.geometry(), 300, 1, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let model = random_model_of(shape, pols, &mut rng);
    let mut backend = CpuBackend::new();

    let prepared = operator
        .prepare_model(&model, ModelPrescale::Unit)
        .expect("prepared model");
    let mut predicted = vec![Complex32::default(); placed.len() * 2];
    backend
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

    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut acc,
            },
        )
        .expect("grid");
    let normal = operator.finish(acc).expect("finish");
    let image_side = (0..pols)
        .map(|pol| {
            normal
                .data(0, 0, pol)
                .iter()
                .zip(&model.planes[0].images[pol])
                .map(|(image, model)| f64::from(*image) * f64::from(*model))
                .sum::<f64>()
        })
        .sum::<f64>();

    let scale = common::adjoint_scale(visibility_side, image_side);
    assert!(
        (visibility_side - basis_factor * image_side).abs() <= tolerance(precision) * scale,
        "⟨Ax,d⟩ = {visibility_side}, ⟨x,A*d⟩ = {image_side}"
    );
}

#[test]
fn adjoint_dot_product_holds_for_stokes_i_both_precisions() {
    adjoint_law(GridPrecision::F64, &STOKES_I, 1.0);
    adjoint_law(GridPrecision::F32, &STOKES_I, 1.0);
}

/// #841 Phase 6b: on a non-square grid of non-square cells (`[64, 40]`,
/// `|Δx| ≠ |Δy|`) the adjoint holds, so no axis's extent or scale is
/// taken from the other.
#[test]
fn adjoint_dot_product_holds_on_a_non_square_grid() {
    let geometry = || geometry_of([64, 40], [-2.0e-5, 1.5e-5]);
    adjoint_law_on(geometry(), GridPrecision::F64, &STOKES_I, 1.0);
    adjoint_law_on(geometry(), GridPrecision::F32, &STOKES_I, 1.0);
}

#[test]
fn adjoint_dot_product_holds_for_requested_correlations() {
    let xx_yy = [
        PolarizationCoordinate::LinearXx,
        PolarizationCoordinate::LinearYy,
    ];
    adjoint_law(GridPrecision::F64, &xx_yy, 1.0);
}

#[test]
fn casa_stokes_basis_is_half_the_adjoint() {
    let i_q = [
        PolarizationCoordinate::StokesI,
        PolarizationCoordinate::StokesQ,
    ];
    adjoint_law(GridPrecision::F64, &i_q, 2.0);
}

fn psf_and_dirty(precision: GridPrecision, flux: f64, shift: [i64; 2]) -> (NormalImages, f64) {
    let operator = operator(precision, Basis::Constant, &XX_YY, &STOKES_I);
    let mut rng = Rng::new(11);
    let placed = placements(operator.geometry(), 400, 1, &mut rng);
    let (_, weights) = samples(&placed, 2, &mut rng);
    let l = shift[0] as f64 * INCREMENT_RAD[0];
    let m = shift[1] as f64 * INCREMENT_RAD[1];
    // The source sits at (l, m) from the image centre; each row's data are
    // observed about a phase centre `p.phase` away, which the block's
    // pre-multiplication by `e^{iφ}` undoes.
    let values = placed
        .iter()
        .flat_map(|p| {
            let value =
                Complex64::from_polar(flux, std::f64::consts::TAU * (p.u * l + p.v * m) - p.phase);
            [value, value]
        })
        .collect::<Vec<_>>();
    let block = buffer(&placed, &values, &weights, 2);
    let mut backend = CpuBackend::new();
    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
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
    (operator.finish(acc).expect("finish"), weights.iter().sum())
}

fn psf_laws(precision: GridPrecision) {
    let (normal, weight_sum) = psf_and_dirty(precision, 1.0, [0, 0]);
    let sumwt = normal.psf_sumwt(0, 0, 0);
    assert!(
        (sumwt - weight_sum).abs() <= 1.0e-6 * weight_sum,
        "sumwt {sumwt} != ΣW {weight_sum}"
    );
    let image = normal.psf(0, 0, 0);
    let centre = IMAGE / 2;
    let peak = f64::from(image[(centre, centre)]) / sumwt;
    assert!((peak - 1.0).abs() < 1.0e-3, "normalised PSF peak {peak}");
    let largest = max_abs(image.iter().copied()) / sumwt;
    assert!(
        (largest - peak).abs() < 1.0e-9,
        "peak is not at the reference pixel"
    );
    let symmetry = tolerance(precision).max(1.0e-9);
    for y in 1..IMAGE {
        for x in 1..IMAGE {
            let here = f64::from(image[(y, x)]);
            let mirrored = f64::from(image[(2 * centre - y, 2 * centre - x)]);
            assert!(
                (here - mirrored).abs() <= symmetry * sumwt,
                "PSF not point-symmetric at ({x}, {y}): {here} vs {mirrored}"
            );
        }
    }
}

#[test]
fn psf_peak_is_one_after_normalisation_and_point_symmetric() {
    psf_laws(GridPrecision::F64);
    psf_laws(GridPrecision::F32);
}

fn point_source_law(precision: GridPrecision) {
    let flux = 2.5;
    let shift = [5_i64, -3_i64];
    let (normal, _) = psf_and_dirty(precision, flux, shift);
    let sumwt = normal.psf_sumwt(0, 0, 0);
    assert_eq!(normal.data_sumwt(0, 0, 0), sumwt);
    let dirty = normal.data(0, 0, 0);
    let psf = normal.psf(0, 0, 0);
    let centre = (IMAGE / 2) as i64;
    let peak = dirty
        .indexed_iter()
        .max_by(|a, b| a.1.total_cmp(b.1))
        .map(|((y, x), _)| [x as i64, y as i64])
        .expect("peak");
    assert_eq!(peak, [centre + shift[0], centre + shift[1]]);
    let mut worst = 0.0_f64;
    for y in 0..IMAGE as i64 {
        for x in 0..IMAGE as i64 {
            let (sx, sy) = (x - shift[0], y - shift[1]);
            if sx < 0 || sy < 0 || sx >= IMAGE as i64 || sy >= IMAGE as i64 {
                continue;
            }
            let expected = flux * f64::from(psf[(sy as usize, sx as usize)]) / sumwt;
            let actual = f64::from(dirty[(y as usize, x as usize)]) / sumwt;
            worst = worst.max((expected - actual).abs());
        }
    }
    assert!(
        worst < 1.0e-3 * flux,
        "dirty differs from shifted PSF by {worst}"
    );
}

#[test]
fn point_source_dirty_image_is_flux_times_shifted_psf() {
    point_source_law(GridPrecision::F64);
    point_source_law(GridPrecision::F32);
}

#[test]
fn plane_partition_is_bitwise_invariant_in_f64() {
    let planes = 3;
    let operator = operator(
        GridPrecision::F64,
        Basis::ChannelLocal { planes },
        &XX_YY,
        &STOKES_I,
    );
    let mut rng = Rng::new(3);
    let placed = placements(operator.geometry(), 600, planes, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let mut backend = CpuBackend::new();
    let mut whole = operator.accumulator(PlaneRange::new(0, planes), None, ModeSet::DATA);
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut whole,
            },
        )
        .expect("grid");
    let whole = operator.finish(whole).expect("finish");
    for plane in 0..planes {
        let mut own = operator.accumulator(PlaneRange::single(plane), None, ModeSet::DATA);
        let owned = placed
            .iter()
            .enumerate()
            .filter(|(_, p)| p.plane == plane)
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let subset = owned.iter().map(|&i| placed[i]).collect::<Vec<_>>();
        let subset_values = owned
            .iter()
            .flat_map(|&i| values[i * 2..i * 2 + 2].iter().copied())
            .collect::<Vec<_>>();
        let subset_weights = owned
            .iter()
            .flat_map(|&i| weights[i * 2..i * 2 + 2].iter().copied())
            .collect::<Vec<_>>();
        let subset = buffer(&subset, &subset_values, &subset_weights, 2);
        let mut worker = CpuBackend::new();
        worker
            .apply(
                &subset.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut own,
                },
            )
            .expect("grid");
        let own = operator.finish(own).expect("finish");
        assert_eq!(
            own.planes[0], whole.planes[plane as usize],
            "plane {plane} differs between one worker and a plane owner"
        );
    }
}

fn tiled_partition_law(precision: GridPrecision) {
    let operator = operator(precision, Basis::Constant, &XX_YY, &STOKES_I);
    let geometry = operator.geometry().clone();
    let [nx, ny] = geometry.grid_shape();
    let mut rng = Rng::new(5);
    let placed = placements(&geometry, 500, 1, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let mut backend = CpuBackend::new();
    let mut whole = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut whole,
            },
        )
        .expect("grid");
    let reference = operator.finish(whole).expect("finish");

    // Two tiles split at y = ny/2 with a four-cell halo; samples go to the
    // tile owning their anchor row.
    let split = ny / 2;
    let halo = 4;
    let tiles = [
        Tile {
            origin: [0, 0],
            shape: [nx, split + halo],
        },
        Tile {
            origin: [0, split - halo],
            shape: [nx, ny - split + halo],
        },
    ];
    let mut merged = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    for (which, tile) in tiles.iter().enumerate() {
        let owned = placed
            .iter()
            .enumerate()
            .filter(|(_, p)| {
                let anchor = geometry.locate(p.u, p.v, 100).y as usize;
                (anchor < split) == (which == 0)
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let subset = owned.iter().map(|&i| placed[i]).collect::<Vec<_>>();
        let subset_values = owned
            .iter()
            .flat_map(|&i| values[i * 2..i * 2 + 2].iter().copied())
            .collect::<Vec<_>>();
        let subset_weights = owned
            .iter()
            .flat_map(|&i| weights[i * 2..i * 2 + 2].iter().copied())
            .collect::<Vec<_>>();
        let subset = buffer(&subset, &subset_values, &subset_weights, 2);
        let mut acc = operator.accumulator(PlaneRange::single(0), Some(*tile), ModeSet::DATA);
        let mut worker = CpuBackend::new();
        worker
            .apply(
                &subset.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut acc,
                },
            )
            .expect("grid");
        assert!(matches!(
            operator.finish(acc.clone()),
            Err(casa_imaging_operator::OperatorError::TiledAccumulator)
        ));
        merged.merge_from(&acc).expect("merge");
    }
    let merged = operator.finish(merged).expect("finish");
    assert!(
        (reference.data_sumwt(0, 0, 0) - merged.data_sumwt(0, 0, 0)).abs()
            <= 1.0e-9 * reference.data_sumwt(0, 0, 0)
    );
    let expected = reference.data(0, 0, 0);
    let actual = merged.data(0, 0, 0);
    let peak = max_abs(expected.iter().copied());
    let worst = expected
        .iter()
        .zip(actual)
        .map(|(a, b)| f64::from((a - b).abs()))
        .fold(0.0_f64, f64::max);
    assert!(
        worst <= tolerance(precision) * peak,
        "tiled merge differs by {worst} of {peak}"
    );
}

#[test]
fn tiled_partition_merges_to_the_single_grid_result() {
    tiled_partition_law(GridPrecision::F64);
    tiled_partition_law(GridPrecision::F32);
}

#[test]
fn f32_and_f64_grids_agree() {
    let mut images = Vec::new();
    for precision in [GridPrecision::F64, GridPrecision::F32] {
        let (normal, _) = psf_and_dirty(precision, 1.7, [2, 4]);
        images.push(normal);
    }
    let (f64_images, f32_images) = (&images[0], &images[1]);
    let sumwt = f64_images.data_sumwt(0, 0, 0);
    assert_eq!(f64_images.psf_sumwt(0, 0, 0), sumwt);
    for (f64_image, f32_image) in [
        (f64_images.data(0, 0, 0), f32_images.data(0, 0, 0)),
        (f64_images.psf(0, 0, 0), f32_images.psf(0, 0, 0)),
    ] {
        let peak = max_abs(f64_image.iter().copied()) / sumwt;
        let worst = f64_image
            .iter()
            .zip(f32_image)
            .map(|(a, b)| f64::from((a - b).abs()) / sumwt)
            .fold(0.0_f64, f64::max);
        assert!(
            worst <= 1.0e-4 * peak,
            "precisions differ by {worst} of {peak}"
        );
    }
}

/// A standard kernel that fits the Fourier grid contributes every tap and
/// its full weight. CASA's sector off-by-one drops the last cell (#1069).
#[test]
fn standard_grid_keeps_taps_at_the_last_column_and_row() {
    let operator = operator(GridPrecision::F64, Basis::Constant, &XX_YY, &STOKES_I);
    let [nx, ny] = operator.geometry().grid_shape();
    let [sx, sy] = operator.geometry().scale();
    let mut backend = CpuBackend::new();
    for (axis, last) in [(0, nx - 1), (1, ny - 1)] {
        let mut sample = Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            prediction_w_positive: false,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: Default::default(),
            gradient: [0.0; 2],
        };
        let extent = [nx, ny][axis];
        let inside = last as f64 - 3.0 + 0.25 - (extent / 2) as f64;
        if axis == 0 {
            sample.u = inside / sx;
        } else {
            sample.v = inside / sy;
        }
        let placements = [sample];
        let samples = buffer(&placements, &[Complex64::new(1.0, 0.0); 2], &[1.0; 2], 2);
        let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::PSF);
        backend
            .apply(
                &samples.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc: &mut acc,
                },
            )
            .expect("grid a support reaching the last cell");
        let (_, storage, _) = acc.backend_parts();
        let GridStorage::F64(cells) = storage else {
            panic!("f64 grid")
        };
        let cell = if axis == 0 {
            (ny / 2) * nx + last
        } else {
            last * nx + nx / 2
        };
        assert!(cells[cell].re > 0.0, "missing edge tap on axis {axis}");
        assert!((cells.iter().map(|cell| cell.re).sum::<f64>() - 2.0).abs() < 1e-6);
        assert_eq!(acc.sumwt_at(0, 0, 0), 2.0);
    }
}

#[test]
fn residual_grid_of_the_predicted_model_is_empty() {
    let operator = operator(GridPrecision::F64, Basis::Constant, &XX_YY, &STOKES_I);
    let mut rng = Rng::new(13);
    let placed = placements(operator.geometry(), 200, 1, &mut rng);
    let (_, weights) = samples(&placed, 2, &mut rng);
    let model = random_model(1, &mut rng);
    let prepared = operator
        .prepare_model(&model, ModelPrescale::Unit)
        .expect("prepared");
    let mut backend = CpuBackend::new();
    // Predict with unit weights, then feed the prediction back as data.
    let unit = vec![1.0; placed.len() * 2];
    let zero = vec![Complex64::default(); placed.len() * 2];
    let probe = buffer(&placed, &zero, &unit, 2);
    let mut predicted = vec![Complex32::default(); placed.len() * 2];
    backend
        .apply(
            &probe.block(),
            operator.cf(),
            Work::Predict {
                model: &prepared,
                out: &mut predicted,
            },
        )
        .expect("predict");
    let predicted = predicted
        .iter()
        .map(|v| Complex64::new(f64::from(v.re), f64::from(v.im)))
        .collect::<Vec<_>>();
    let block = buffer(&placed, &predicted, &weights, 2);
    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    let mut residual = vec![Complex32::new(1.0, 1.0); placed.len() * 2];
    backend
        .apply(
            &block.block(),
            operator.cf(),
            Work::ResidualGrid {
                model: &prepared,
                acc: &mut acc,
                residual_out: Some(&mut residual),
            },
        )
        .expect("residual");
    let largest = predicted.iter().map(|v| v.norm()).fold(0.0_f64, f64::max);
    assert!(
        residual
            .iter()
            .all(|r| f64::from(r.norm()) <= 1.0e-5 * largest)
    );
    let normal = operator.finish(acc).expect("finish");
    let sumwt = normal.data_sumwt(0, 0, 0);
    assert!((sumwt - weights.iter().sum::<f64>()).abs() < 1.0e-6 * sumwt);
    let residual_peak = max_abs(normal.data(0, 0, 0).iter().copied()) / sumwt;
    assert!(
        residual_peak <= 1.0e-5 * largest,
        "residual image peak {residual_peak}"
    );
}

/// A Stokes Q point source observed on linear feeds: the Q dirty image is
/// flux × the Q PSF, the I dirty image vanishes, and the Q PSF equals the
/// I PSF because CASA's `ToStokesPSF` builds both from the parallel hands.
#[test]
fn polarized_point_source_matches_the_casa_stokes_psf() {
    let requested = [
        PolarizationCoordinate::StokesI,
        PolarizationCoordinate::StokesQ,
    ];
    let operator = operator(GridPrecision::F64, Basis::Constant, &XX_YY, &requested);
    let mut rng = Rng::new(17);
    let placed = placements(operator.geometry(), 300, 1, &mut rng);
    let weights = (0..placed.len())
        .flat_map(|_| {
            let weight = 0.5 + rng.unit();
            [weight, weight]
        })
        .collect::<Vec<_>>();
    let flux = 1.5;
    let shift = [-4_i64, 6_i64];
    let l = shift[0] as f64 * INCREMENT_RAD[0];
    let m = shift[1] as f64 * INCREMENT_RAD[1];
    // XX = I + Q = Q, YY = I − Q = −Q for a pure Q source.
    let values = placed
        .iter()
        .flat_map(|p| {
            let value =
                Complex64::from_polar(flux, std::f64::consts::TAU * (p.u * l + p.v * m) - p.phase);
            [value, -value]
        })
        .collect::<Vec<_>>();
    let block = buffer(&placed, &values, &weights, 2);
    let mut backend = CpuBackend::new();
    let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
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
    let normal = operator.finish(acc).expect("finish");
    let sumwt = normal.psf_sumwt(0, 0, 1);
    assert_eq!(
        normal.psf_sumwt(0, 0, 0),
        sumwt,
        "both Stokes planes carry grid plane 0's sumwt"
    );
    let psf_i = normal.psf(0, 0, 0);
    let psf_q = normal.psf(0, 0, 1);
    assert_eq!(
        psf_i, psf_q,
        "ToStokesPSF: I and Q PSFs are both (XX + YY)/2"
    );
    let centre = IMAGE / 2;
    assert!((f64::from(psf_q[(centre, centre)]) / sumwt - 1.0).abs() < 1.0e-3);
    let dirty_i = normal.data(0, 0, 0);
    let dirty_q = normal.data(0, 0, 1);
    assert!(
        max_abs(dirty_i.iter().copied()) / sumwt < 1.0e-6 * flux,
        "no Stokes I leakage"
    );
    let mut worst = 0.0_f64;
    for y in 0..IMAGE as i64 {
        for x in 0..IMAGE as i64 {
            let (sx, sy) = (x - shift[0], y - shift[1]);
            if sx < 0 || sy < 0 || sx >= IMAGE as i64 || sy >= IMAGE as i64 {
                continue;
            }
            let expected = flux * f64::from(psf_q[(sy as usize, sx as usize)]) / sumwt;
            let actual = f64::from(dirty_q[(y as usize, x as usize)]) / sumwt;
            worst = worst.max((expected - actual).abs());
        }
    }
    assert!(
        worst < 1.0e-3 * flux,
        "Q dirty image differs from the shifted Q PSF by {worst}"
    );
}

#[test]
fn boxcar_kernel_is_adjoint_in_both_precisions() {
    use casa_imaging_operator::{Boxcar, MeasurementOperator, PolarizationRouting};
    for precision in [GridPrecision::F32, GridPrecision::F64] {
        let geometry = geometry();
        let routing = PolarizationRouting::compile(&XX_YY, &STOKES_I).unwrap();
        let kernel = Boxcar::new(&geometry, &routing);
        let operator = MeasurementOperator::new(
            geometry,
            Basis::Constant,
            routing,
            Box::new(kernel),
            precision,
        );
        adjoint_operator_law(operator, precision, 1, 1.);
    }
}

struct ScopedRunner(usize);

impl casa_imaging_operator::TaskRunner for ScopedRunner {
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

fn assert_normal_images_bit_exact(label: &str, left: &NormalImages, right: &NormalImages) {
    assert_eq!(left.first_plane, right.first_plane, "{label}: first_plane");
    assert_eq!(left.pols, right.pols, "{label}: pols");
    assert_eq!(left.data_terms, right.data_terms, "{label}: data_terms");
    assert_eq!(left.psf_terms, right.psf_terms, "{label}: psf_terms");
    assert_eq!(left.planes.len(), right.planes.len(), "{label}: planes len");
    for (p, (lp, rp)) in left.planes.iter().zip(&right.planes).enumerate() {
        for (k, (a, b)) in lp
            .data
            .iter()
            .chain(&lp.psf)
            .chain(&lp.weight)
            .zip(rp.data.iter().chain(&rp.psf).chain(&rp.weight))
            .enumerate()
        {
            assert_eq!(a.shape(), b.shape(), "{label} plane {p} image {k}");
            assert!(
                a.iter()
                    .zip(b.iter())
                    .all(|(x, y)| x.to_bits() == y.to_bits()),
                "{label} plane {p} image {k}: bit mismatch"
            );
        }
        assert_eq!(lp.sumwt.len(), rp.sumwt.len(), "{label} plane {p} sumwt");
        assert!(
            lp.sumwt
                .iter()
                .zip(&rp.sumwt)
                .all(|(x, y)| x.to_bits() == y.to_bits()),
            "{label} plane {p}: sumwt bit mismatch"
        );
    }
}

#[test]
fn parallel_merge_finish_and_prepare_model_match_serial_bit_for_bit() {
    use casa_imaging_operator::GridAccumulator;
    let runner = ScopedRunner(4);
    let stokes_iq = [
        PolarizationCoordinate::StokesI,
        PolarizationCoordinate::StokesQ,
    ];
    let configs = [
        (
            "taylor iq f64",
            GridPrecision::F64,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            ModeSet::DATA_PSF,
            &stokes_iq[..],
        ),
        (
            "taylor iq f32",
            GridPrecision::F32,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            ModeSet::DATA_PSF,
            &stokes_iq[..],
        ),
        (
            "constant single-image i f64",
            GridPrecision::F64,
            Basis::Constant,
            ModeSet::DATA,
            &STOKES_I[..],
        ),
        (
            "cube 5-plane i f32",
            GridPrecision::F32,
            Basis::ChannelLocal { planes: 5 },
            ModeSet::DATA_PSF,
            &STOKES_I[..],
        ),
    ];
    for (label, precision, basis, modes, requested) in configs {
        let operator = operator(precision, basis, &XX_YY, requested);
        let geom = operator.geometry();
        let [nx, ny] = geom.grid_shape();
        let planes = basis.planes();
        let mut rng = Rng::new(736);
        let placed = placements(geom, 400, planes, &mut rng);
        let (values, weights) = samples(&placed, 2, &mut rng);

        // Split placements into three overlapping strips matching region owners.
        let split1 = ny / 3;
        let split2 = (2 * ny) / 3;
        let halo = 4;
        let tiles = [
            Tile {
                origin: [0, 0],
                shape: [nx, split1 + halo],
            },
            Tile {
                origin: [0, split1 - halo],
                shape: [nx, split2 - split1 + 2 * halo],
            },
            Tile {
                origin: [0, split2 - halo],
                shape: [nx, ny - split2 + halo],
            },
        ];
        let mut owners = Vec::new();
        for (which, tile) in tiles.iter().enumerate() {
            let owned: Vec<_> = placed
                .iter()
                .enumerate()
                .filter(|(_, p)| {
                    let y = geom.locate(p.u, p.v, 100).y as usize;
                    let owner = if y < split1 {
                        0
                    } else if y < split2 {
                        1
                    } else {
                        2
                    };
                    owner == which
                })
                .map(|(i, _)| i)
                .collect();
            let sub_placed: Vec<_> = owned.iter().map(|&i| placed[i]).collect();
            let sub_vals: Vec<_> = owned
                .iter()
                .flat_map(|&i| values[i * 2..i * 2 + 2].iter().copied())
                .collect();
            let sub_wts: Vec<_> = owned
                .iter()
                .flat_map(|&i| weights[i * 2..i * 2 + 2].iter().copied())
                .collect();
            let sub_buf = buffer(&sub_placed, &sub_vals, &sub_wts, 2);
            let mut acc = operator.accumulator(PlaneRange::new(0, planes), Some(*tile), modes);
            let mut backend = CpuBackend::new();
            for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
                if modes.contains(mode) {
                    backend
                        .apply(
                            &sub_buf.block(),
                            operator.cf(),
                            Work::Grid {
                                mode,
                                acc: &mut acc,
                            },
                        )
                        .expect("grid");
                }
            }
            owners.push(acc);
        }

        let mut serial_merged = operator.accumulator(PlaneRange::new(0, planes), None, modes);
        for owner in &owners {
            serial_merged.merge_from(owner).expect("serial merge");
        }
        let mut parallel_merged = operator.accumulator(PlaneRange::new(0, planes), None, modes);
        let owner_refs: Vec<&GridAccumulator> = owners.iter().collect();
        parallel_merged
            .merge_from_all_with(&owner_refs, &runner)
            .expect("parallel merge");
        assert_eq!(serial_merged, parallel_merged, "{label}: merge equality");

        // Invalid merge leaves target untouched and unallocated.
        let wrong = operator.accumulator(PlaneRange::new(0, planes), None, ModeSet::DATA);
        let fresh = operator.accumulator(PlaneRange::new(0, planes), None, modes);
        let mut check_invalid = operator.accumulator(PlaneRange::new(0, planes), None, modes);
        if modes != ModeSet::DATA {
            assert!(
                check_invalid
                    .merge_from_all_with(&[&owners[0], &wrong], &runner)
                    .is_err()
            );
            assert_eq!(
                check_invalid, fresh,
                "{label}: invalid merge left target clean"
            );
        }

        let serial_img = operator.finish(serial_merged).expect("serial finish");
        let parallel_img = operator
            .finish_with(parallel_merged, &runner)
            .expect("parallel finish");
        assert_normal_images_bit_exact(label, &serial_img, &parallel_img);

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
        let prescale_planes: Vec<_> = (0..planes)
            .map(|_| Array2::from_shape_fn((IMAGE, IMAGE), |_| 0.75 + 0.1 * rng.signed() as f32))
            .collect();
        for prescale in [ModelPrescale::Unit, ModelPrescale::Planes(&prescale_planes)] {
            let serial_model = operator
                .prepare_model(&model, prescale)
                .expect("serial prepare");
            let parallel_model = operator
                .prepare_model_with(&model, prescale, &runner)
                .expect("parallel prepare");
            assert_eq!(
                serial_model, parallel_model,
                "{label}: prepare_model equality"
            );
        }
    }
}
