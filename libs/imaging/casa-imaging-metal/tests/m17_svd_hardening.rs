// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hardening tests for Metal `svd22` eligibility boundaries (#2835 5.2, #2836 §5):
//! 1. Sub-tile region accumulators with `>= 480^2` cells are NOT `svd22`-eligible.
//! 2. Non-Spheroidal `7x7` OS=100 even unit-sum separable convolution tables do
//!    NOT activate `svd22` or `FC_SVD22_MODEL` (via standard, direct-fill, or
//!    residual/predict-and-grid paths).

use casa_core::Correlation;
use casa_imaging_metal::{DirectFillScratch, DirectFillWork, MetalBackend, MetalTuning};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CellHold, CfKey, ConvolutionFunctionSet, CpuBackend, GridBackend, GridGeometry,
    GridPadding, GridPrecision, GridScalar, HermitianSymmetry, ImageCorrection, ImageExtent,
    KernelNormalisation, MeasurementOperator, ModeSet, ModelImages, ModelPlane, ModelPrescale,
    MuellerRouting, Placement, PlaneRange, PolarizationRouting, RowContext,
    SPHEROIDAL_OVERSAMPLING, SPHEROIDAL_SUPPORT, SampleBuffer, Spheroidal, TapFootprint, TapLayout,
    Tile, Work,
};
use ndarray::Array2;
use num_complex::Complex32;

const SVD22_HI_HASH_BYTES: u64 = ((1_u64 << 22) * 2 * 4) + 16;
static DEVICE_BYTES_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u32(&mut self) -> u32 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 32) as u32
    }

    fn signed(&mut self) -> f64 {
        (f64::from(self.next_u32()) / f64::from(u32::MAX)) * 2.0 - 1.0
    }

    fn unit(&mut self) -> f64 {
        f64::from(self.next_u32()) / f64::from(u32::MAX)
    }
}

fn iquv_routing() -> PolarizationRouting {
    PolarizationRouting::compile(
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
    .unwrap()
}

fn assert_close(label: &str, actual: &[Complex32], expected: &[Complex32]) {
    assert_eq!(actual.len(), expected.len(), "{label}: len");
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        assert!(a.re.is_finite() && a.im.is_finite(), "{label}: non-finite");
        let dr = f64::from(a.re) - f64::from(e.re);
        let di = f64::from(a.im) - f64::from(e.im);
        let d2 = dr * dr + di * di;
        let r2 = f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        err_sq += d2;
        ref_sq += r2;
        max_err = max_err.max(d2.sqrt());
        peak = peak.max(r2.sqrt());
    }
    assert!(peak > 0.0, "{label}: expected non-empty reference output");
    let nrms = (err_sq / ref_sq).sqrt();
    let rel_peak = max_err / peak;
    assert!(
        rel_peak <= 1.0e-4 && nrms <= 1.0e-4,
        "{label}: rel_peak={rel_peak:.3e} nrms={nrms:.3e}"
    );
}

/// Non-Spheroidal separable `7x7` OS=100 even unit-sum convolution table:
/// identical shape and metadata to `Spheroidal`, but uses a wide triangular/tent
/// profile (`1 - |d|/3.2`, clearly distinct from prolate spheroidal) and
/// inherits `is_canonical_spheroidal() == false`.
#[derive(Clone, Debug)]
struct Tent7x7Cf {
    rows: Box<[f32]>,
    mueller: MuellerRouting,
    correction: ImageCorrection,
}

impl Tent7x7Cf {
    fn new(geometry: &GridGeometry, polarization: &PolarizationRouting) -> Self {
        let oversampling = i64::from(SPHEROIDAL_OVERSAMPLING);
        let half = (SPHEROIDAL_SUPPORT / 2) as i64;
        let mut rows =
            Vec::with_capacity((oversampling as usize + 1) * SPHEROIDAL_SUPPORT as usize);
        for row in 0..=oversampling {
            let offset = row - oversampling / 2;
            let mut weights = [0.0_f64; SPHEROIDAL_SUPPORT as usize];
            let mut sum = 0.0;
            for (tap, delta) in (-half..=half).enumerate() {
                let d = (delta * oversampling + offset).abs() as f64 / oversampling as f64;
                // Deliberately wide oscillatory-free tent profile (very different from Spheroidal).
                let value = (1.0 - d / 3.5).max(0.0);
                weights[tap] = value;
                sum += value;
            }
            for w in &mut weights {
                *w /= sum;
            }
            rows.extend(weights.iter().map(|&w| w as f32));
        }
        let [nx, ny] = geometry.grid_shape();
        Self {
            rows: rows.into_boxed_slice(),
            mueller: MuellerRouting::scalar(polarization.pol_map(), polarization.grid_pols()),
            correction: ImageCorrection::new(vec![1.0; nx], vec![1.0; ny]),
        }
    }
}

impl ConvolutionFunctionSet for Tent7x7Cf {
    fn key(&self, _row: &RowContext, _freq_hz: f64, _w_lambda: f64) -> CfKey {
        CfKey::default()
    }

    fn uniform_key(&self) -> Option<CfKey> {
        Some(CfKey::default())
    }

    fn taps<'s>(&'s self, _key: CfKey, _hold: &'s mut CellHold) -> TapLayout<'s> {
        TapLayout::SeparableReal {
            rows: &self.rows,
            support: SPHEROIDAL_SUPPORT,
            oversampling: SPHEROIDAL_OVERSAMPLING,
        }
    }

    fn max_half_support(&self) -> [u16; 2] {
        [SPHEROIDAL_SUPPORT / 2; 2]
    }

    fn weight_taps<'s>(&'s self, _key: CfKey, _hold: &'s mut CellHold) -> Option<TapLayout<'s>> {
        None
    }

    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }

    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }

    fn normalisation(&self) -> KernelNormalisation {
        KernelNormalisation::UnitSum
    }

    fn pointing_ramp(&self) -> bool {
        false
    }

    fn tap_footprint(&self) -> TapFootprint {
        TapFootprint::of([self.taps(CfKey::default(), &mut CellHold::new())])
    }

    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        HermitianSymmetry::Even
    }
}

fn make_samples_in_y_range(
    geom: &GridGeometry,
    y_min: usize,
    y_max: usize,
    count: usize,
    seed: u64,
) -> SampleBuffer {
    let mut rng = Rng::new(seed);
    let [nx, ny] = geom.grid_shape();
    let inc = 1.0e-4_f64;
    let cell_u = 1.0 / (nx as f64 * inc);
    let cell_v = 1.0 / (ny as f64 * inc);
    let mut buf = SampleBuffer::new(4);
    while buf.len() < count {
        let u = rng.signed() * (nx as f64 * 0.44) * cell_u;
        let v = rng.signed() * (ny as f64 * 0.44) * cell_v;
        let loc = geom.locate(u, v, SPHEROIDAL_OVERSAMPLING);
        if loc.x < 12 || loc.x + 12 >= nx as i64 || loc.y < y_min as i64 || loc.y > y_max as i64 {
            continue;
        }
        let values = [0; 4].map(|_| Complex32::new(rng.signed() as f32, rng.signed() as f32));
        let weights = [0; 4].map(|_| rng.unit() as f32 + 0.25);
        buf.push(
            Placement {
                u,
                v,
                w: 0.0,
                phase: 0.0,
                plane: 0,
                spectral: rng.signed() as f32 * 0.2,
                cf: CfKey::new(0, 0),
                gradient: [0.0; 2],
                prediction_w_positive: false,
            },
            &values,
            &weights,
        );
    }
    buf
}

fn make_model(op: &MeasurementOperator, side: usize) -> casa_imaging_operator::PreparedModelGrids {
    let mut images = Vec::new();
    for t in 0..2 {
        for p in 0..4 {
            let mut img = Array2::<f32>::zeros((side, side));
            img[[side / 2 + p * 3, side / 2 - t * 4]] = 1.0 - 0.15 * p as f32;
            img[[side / 2 - 12 + t * 2, side / 2 + 9 - p]] = -0.4 + 0.1 * t as f32;
            images.push(img);
        }
    }
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    };
    op.prepare_model(&model, ModelPrescale::Unit).unwrap()
}

fn run_direct_fill_data_psf(
    backend: &mut MetalBackend,
    op: &MeasurementOperator,
    blk: casa_imaging_operator::SampleBlock<'_>,
    acc: &mut casa_imaging_operator::GridAccumulator,
) {
    let mut scratch = DirectFillScratch::new();
    let mut filler = backend
        .begin_direct_fill(op.cf(), DirectFillWork::DataPsf { acc }, blk.len())
        .unwrap()
        .expect("DirectRingFiller must accept uniform separable CF");
    let os = filler.adjoint_oversampling();
    let geom = op.geometry();
    let mut slices = filler.slices_mut(1, &mut scratch);
    for i in 0..blk.len() {
        let p = &blk.placements[i];
        let loc = geom.locate(p.u, p.v, os);
        assert!(slices[0].push_standard(p, Some(loc), blk.values_of(i), blk.weights_of(i)));
    }
    drop(slices);
    filler.commit(&mut scratch).unwrap();
    backend.complete().unwrap();
}

/// Negative test (a): a sub-tile `GridEdge::Tile` region with `>= 480^2` cells
/// MUST NOT be `svd22`-eligible (its post-convolution boundary would differ
/// from the full-grid operator), and must match CPU `f64`/`f32` accumulation.
#[test]
fn sub_tile_region_at_least_480_sq_is_not_svd22_eligible() {
    if !casa_imaging_metal::available() {
        return;
    }
    let _guard = DEVICE_BYTES_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let side = 700;
    let tile = Tile {
        origin: [0, 0],
        shape: [700, 480],
    };
    assert!(tile.cells() >= 480 * 480);

    let geom = GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let op = MeasurementOperator::new(geom, basis, routing, Box::new(cf), GridPrecision::F32);
    let layout = op.accumulator_layout(PlaneRange::single(0), Some(tile), ModeSet::DATA_PSF);
    assert!(!layout.is_full_grid());
    assert_eq!(
        casa_imaging_metal::svd22_extra_bytes(op.cf(), &layout, MetalTuning::default()),
        0,
        "sub-tile region must report 0 svd22_extra_bytes"
    );

    let samples = make_samples_in_y_range(op.geometry(), 12, 468, 600, 17);
    let blk = samples.block();

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), Some(tile), ModeSet::DATA_PSF);
    cpu.apply_data_and_psf(&blk, op.cf(), &mut cpu_acc).unwrap();

    // Standard apply_data_and_psf_parts path with default tuning (svd22 ON).
    let mut metal = MetalBackend::new(op.cf(), false).unwrap();
    let mut metal_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    let before = casa_imaging_metal::device_bytes();
    metal
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut metal_acc, None)
        .unwrap();
    metal.complete().unwrap();
    let delta = casa_imaging_metal::device_bytes().saturating_sub(before);
    assert!(
        delta < SVD22_HI_HASH_BYTES,
        "sub-tile region allocated {delta} B (>= hi_hash {SVD22_HI_HASH_BYTES} B), suggesting svd22 activated"
    );
    assert_close(
        "sub-tile apply_data_and_psf vs CPU",
        GridScalar::cells(metal_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );

    // DirectRingFiller path on the same sub-tile region.
    let mut metal_df = MetalBackend::new(op.cf(), false).unwrap();
    let mut df_acc = MetalBackend::accumulator(layout).unwrap();
    let before_df = casa_imaging_metal::device_bytes();
    run_direct_fill_data_psf(&mut metal_df, &op, blk, &mut df_acc);
    let delta_df = casa_imaging_metal::device_bytes().saturating_sub(before_df);
    assert!(
        delta_df < SVD22_HI_HASH_BYTES,
        "sub-tile DirectRingFiller allocated {delta_df} B (>= hi_hash {SVD22_HI_HASH_BYTES} B)"
    );
    assert_close(
        "sub-tile DirectRingFiller vs CPU",
        GridScalar::cells(df_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
}

/// Negative test (b): a non-Spheroidal `7x7` OS=100 even unit-sum table MUST
/// NOT activate `svd22` or `FC_SVD22_MODEL` across standard gridding,
/// `DirectRingFiller`, `Work::ResidualGrid`, or `predict_and_grid_residual`.
#[test]
fn non_spheroidal_7x7_os100_cf_does_not_activate_svd22_or_svd_model() {
    if !casa_imaging_metal::available() {
        return;
    }
    let _guard = DEVICE_BYTES_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let side = 480;
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = iquv_routing();
    let cf = Tent7x7Cf::new(&geom, &routing);
    assert!(!cf.is_canonical_spheroidal());

    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 1.0e9,
    };
    let op = MeasurementOperator::new(geom, basis, routing, Box::new(cf), GridPrecision::F32);
    let dp_layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let data_layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    assert!(dp_layout.is_full_grid());
    assert_eq!(
        casa_imaging_metal::svd22_extra_bytes(op.cf(), &dp_layout, MetalTuning::default()),
        0,
        "non-Spheroidal CF must report 0 svd22_extra_bytes"
    );
    assert_eq!(
        casa_imaging_metal::svd22_model_extra_bytes(
            op.cf(),
            &data_layout,
            &data_layout,
            MetalTuning::default()
        ),
        0,
        "non-Spheroidal CF must report 0 svd22_model_extra_bytes"
    );

    let samples = make_samples_in_y_range(op.geometry(), 16, side - 16, 600, 29);
    let blk = samples.block();

    let mut cpu = CpuBackend::new();
    let mut cpu_dp = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply_data_and_psf(&blk, op.cf(), &mut cpu_dp).unwrap();

    // 1. MC1 apply_data_and_psf_parts (default tuning has svd22 ON & side=480 >= 480).
    let mut metal = MetalBackend::new(op.cf(), false).unwrap();
    let mut metal_dp = MetalBackend::accumulator(dp_layout.clone()).unwrap();
    let before_mc1 = casa_imaging_metal::device_bytes();
    metal
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut metal_dp, None)
        .unwrap();
    metal.complete().unwrap();
    let delta_mc1 = casa_imaging_metal::device_bytes().saturating_sub(before_mc1);
    assert!(
        delta_mc1 < SVD22_HI_HASH_BYTES,
        "non-Spheroidal MC1 allocated {delta_mc1} B (>= hi_hash {SVD22_HI_HASH_BYTES} B)"
    );
    assert_close(
        "non-Spheroidal MC1 vs CPU",
        GridScalar::cells(metal_dp.storage()),
        GridScalar::cells(cpu_dp.storage()),
    );

    // 2. MC1 DirectRingFiller.
    let mut df_dp = MetalBackend::accumulator(dp_layout).unwrap();
    let before_df = casa_imaging_metal::device_bytes();
    run_direct_fill_data_psf(&mut metal, &op, blk, &mut df_dp);
    let delta_df = casa_imaging_metal::device_bytes().saturating_sub(before_df);
    assert!(
        delta_df < SVD22_HI_HASH_BYTES,
        "non-Spheroidal DirectRingFiller allocated {delta_df} B (>= hi_hash {SVD22_HI_HASH_BYTES} B)"
    );
    assert_close(
        "non-Spheroidal DirectRingFiller vs CPU",
        GridScalar::cells(df_dp.storage()),
        GridScalar::cells(cpu_dp.storage()),
    );
    drop(metal_dp);
    drop(df_dp);

    // 3. MC2+ Work::ResidualGrid and MC9 predict_and_grid_residual with a prepared model.
    let model = make_model(&op, side);
    let mut cpu_res = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
    cpu.apply(
        &blk,
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_res,
            residual_out: None,
        },
    )
    .unwrap();

    let mut metal_res = MetalBackend::accumulator(data_layout.clone()).unwrap();
    let before_mc2 = casa_imaging_metal::device_bytes();
    metal
        .apply(
            &blk,
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut metal_res,
                residual_out: None,
            },
        )
        .unwrap();
    metal.complete().unwrap();
    let delta_mc2 = casa_imaging_metal::device_bytes().saturating_sub(before_mc2);
    assert!(
        delta_mc2 < SVD22_HI_HASH_BYTES,
        "non-Spheroidal MC2 allocated {delta_mc2} B (>= hi_hash {SVD22_HI_HASH_BYTES} B); svd22 or FC_SVD22_MODEL must not activate"
    );
    assert_close(
        "non-Spheroidal MC2 ResidualGrid vs CPU",
        GridScalar::cells(metal_res.storage()),
        GridScalar::cells(cpu_res.storage()),
    );

    let cell_indices: Vec<u32> = (0..blk.len() as u32).collect();
    let native_out = MetalBackend::native_cells(blk.len() * 4).unwrap();
    let mut metal_mc9 = MetalBackend::accumulator(data_layout).unwrap();
    let before_mc9 = casa_imaging_metal::device_bytes();
    metal
        .predict_and_grid_residual(
            &[blk],
            &[&cell_indices],
            op.cf(),
            &model,
            &mut metal_mc9,
            &native_out,
            None,
        )
        .unwrap();
    metal.complete().unwrap();
    let delta_mc9 = casa_imaging_metal::device_bytes().saturating_sub(before_mc9);
    assert!(
        delta_mc9 < SVD22_HI_HASH_BYTES,
        "non-Spheroidal MC9 allocated {delta_mc9} B (>= hi_hash {SVD22_HI_HASH_BYTES} B)"
    );
    assert_close(
        "non-Spheroidal MC9 ResidualGrid vs CPU",
        GridScalar::cells(metal_mc9.storage()),
        GridScalar::cells(cpu_res.storage()),
    );
}
