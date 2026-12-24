// SPDX-License-Identifier: LGPL-3.0-or-later
//! Comprehensive CPU-vs-Metal and A/B equivalence tests for M14 Wave 1:
//! - `Kernel::Residual` telemetry `predicted` counter
//! - `FC_CACHE_TAP` (`threadgroup float2`) in `residual` and `predict_and_grid_residual`
//! - `FC_ILV46` (`ilv4` data + `ilv6` PSF) including rescale, separate PSF, and TwoSum exit
//! - `FC_UINT_ADDR` (32-bit vs 64-bit addressing)
//! - `(table, fine)` 25-way bucketing (`fine_bucket_min_len`)
//! - SLC-resident UV-tiling (`FC_TILED`) with zero duplicate edge/corner straddlers

#![cfg(all(target_os = "macos", not(coverage)))]

use std::sync::{Arc, Mutex};

use casa_core::Correlation;
use casa_imaging_metal::{MetalBackend, MetalTuning, uv_tile_order_max_bytes};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, CpuBackend, DenseCell,
    GridBackend, GridGeometry, GridPadding, GridPrecision, GridScalar, ImageCorrection,
    ImageExtent, KernelNormalisation, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane,
    ModelPrescale, MuellerRouting, Placement, PlaneRange, PolarizationRouting, RowContext,
    SampleBuffer, Spheroidal, TapFootprint, TapLayout, Work,
};
use ndarray::Array2;
use num_complex::Complex32;

use crate::common::Rng;

struct MultiDenseCf {
    cells: Vec<DenseCell>,
    max_half: u16,
    mueller: MuellerRouting,
    correction: ImageCorrection,
    ramped: bool,
}

impl MultiDenseCf {
    fn new(side: usize, supports: &[u16], oversampling: u16, ramped: bool, seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let fine = CellLocation::fine_rows(oversampling);
        let cells: Vec<DenseCell> = supports
            .iter()
            .map(|&sup| {
                let count = fine * fine * usize::from(sup) * usize::from(sup);
                let data = (0..count)
                    .map(|_| Complex32::new(rng.signed() as f32 * 0.1, rng.signed() as f32 * 0.1))
                    .collect();
                DenseCell::new(data, [sup, sup], oversampling, 1)
            })
            .collect();
        let max_half = supports.iter().copied().max().unwrap_or(0) / 2;
        let single_route = vec![vec![Some(0), Some(0)]];
        Self {
            cells,
            max_half,
            mueller: MuellerRouting {
                adjoint: [single_route.clone(), single_route.clone()],
                forward: [single_route.clone(), single_route],
                conj_partner: MuellerRouting::IDENTITY_CONJ_PARTNER,
            },
            correction: ImageCorrection::new(vec![1.0; side], vec![1.0; side]),
            ramped,
        }
    }

    fn new_quad_pol_shared_mueller(
        side: usize,
        support: u16,
        oversampling: u16,
        seed: u64,
    ) -> Self {
        let mut rng = Rng::new(seed);
        let fine = CellLocation::fine_rows(oversampling);
        let count = fine * fine * usize::from(support) * usize::from(support);
        let data = (0..count)
            .map(|_| Complex32::new(rng.signed() as f32 * 0.1, rng.signed() as f32 * 0.1))
            .collect();
        let cell = DenseCell::new(data, [support, support], oversampling, 1);
        let table = vec![
            vec![Some(0), None, None, Some(0)],
            vec![Some(0), None, None, Some(0)],
            vec![None, Some(0), Some(0), None],
            vec![None, Some(0), Some(0), None],
        ];
        Self {
            cells: vec![cell],
            max_half: support / 2,
            mueller: MuellerRouting {
                adjoint: [table.clone(), table.clone()],
                forward: [table.clone(), table],
                conj_partner: MuellerRouting::IDENTITY_CONJ_PARTNER,
            },
            correction: ImageCorrection::new(vec![1.0; side], vec![1.0; side]),
            ramped: true,
        }
    }
}

impl ConvolutionFunctionSet for MultiDenseCf {
    fn key(&self, _row: &RowContext, _freq_hz: f64, _w_lambda: f64) -> CfKey {
        CfKey::default()
    }

    fn taps<'s>(&'s self, key: CfKey, _hold: &'s mut CellHold) -> TapLayout<'s> {
        let idx = usize::from(key.group).min(self.cells.len() - 1);
        self.cells[idx].layout()
    }

    fn max_half_support(&self) -> [u16; 2] {
        [self.max_half; 2]
    }

    fn weight_taps<'s>(&'s self, _key: CfKey, _hold: &'s mut CellHold) -> Option<TapLayout<'s>> {
        None
    }

    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }

    fn normalisation(&self) -> KernelNormalisation {
        KernelNormalisation::KernelSum
    }

    fn pointing_ramp(&self) -> bool {
        self.ramped
    }

    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }

    fn tap_footprint(&self) -> TapFootprint {
        TapFootprint::of(self.cells.iter().map(DenseCell::layout))
    }
}

fn stokes_i_routing() -> PolarizationRouting {
    PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .unwrap()
}

fn stokes_iquv_routing() -> PolarizationRouting {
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

fn make_op(
    side: usize,
    cf: Box<dyn ConvolutionFunctionSet>,
    routing: PolarizationRouting,
    terms: usize,
) -> MeasurementOperator {
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [side, side],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [side / 2, side / 2],
        },
        GridPadding::None,
    )
    .unwrap();
    let basis = if terms == 1 {
        Basis::Constant
    } else {
        Basis::Taylor {
            terms: terms as u32,
            reference_hz: 1.0e9,
        }
    };
    MeasurementOperator::new(geometry, basis, routing, cf, GridPrecision::F32)
}

fn make_model(op: &MeasurementOperator, gpols: usize, terms: usize) -> ModelImages {
    let [nx, ny] = op.geometry().grid_shape();
    let planes = gpols * terms;
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: (0..planes)
                .map(|k| {
                    Array2::from_shape_fn((ny, nx), |(y, x)| {
                        if (x == nx / 2 && y == ny / 2)
                            || (x == nx / 2 - 11 && y == ny / 2 + 13)
                            || (x == nx / 4 && y == ny / 3)
                        {
                            (k + 1) as f32 * 0.35
                        } else {
                            0.0
                        }
                    })
                })
                .collect(),
        }],
    }
}

#[allow(clippy::too_many_arguments)]
fn make_dense_samples(
    side: usize,
    npol: usize,
    count: usize,
    ngroups: u16,
    ramped: bool,
    scale: f32,
    seed: u64,
    include_straddlers: bool,
) -> SampleBuffer {
    let mut rng = Rng::new(seed);
    let inc = 1e-4_f64;
    let cell_uv = 1.0 / (side as f64 * inc);
    let mut buf = SampleBuffer::new(npol);
    let push_uv = |buf: &mut SampleBuffer, u: f64, v: f64, group: u16, rng: &mut Rng| {
        let w = if rng.unit() > 0.5 { 10.0 } else { -10.0 };
        let spectral = rng.signed() as f32 * 0.25;
        let gradient = if ramped {
            [rng.signed() as f32 * 0.15, rng.signed() as f32 * 0.15]
        } else {
            [0.0, 0.0]
        };
        let values: Vec<Complex32> = (0..npol)
            .map(|_| Complex32::new(rng.signed() as f32 * scale, rng.signed() as f32 * scale))
            .collect();
        let weights: Vec<f32> = (0..npol)
            .map(|_| (rng.unit() as f32 + 0.15) * scale.min(4.0))
            .collect();
        buf.push(
            Placement {
                u,
                v,
                w,
                phase: 0.0,
                plane: 0,
                spectral,
                cf: CfKey::new(group, 0),
                gradient,
                prediction_w_positive: w > 0.0,
            },
            &values,
            &weights,
        );
    };
    if include_straddlers {
        let half = (side / 2) as f64;
        // Explicitly hit vertical border (x=128), horizontal border (y=128),
        // 4-way corner (128,128), (256,256), and clipped grid edges.
        for &(gx, gy) in &[
            (128.0, 64.0),
            (64.0, 128.0),
            (128.0, 128.0),
            (256.0, 256.0),
            (384.0, 128.0),
            (128.0, 384.0),
            (4.0, 60.0),
            (side as f64 - 5.0, side as f64 - 5.0),
        ] {
            for g in 0..ngroups {
                for rep in 0..4 {
                    let jitter = (rep as f64 - 1.5) * 0.25;
                    push_uv(
                        &mut buf,
                        (gx - half + jitter) * cell_uv,
                        (gy - half - jitter) * cell_uv,
                        g,
                        &mut rng,
                    );
                }
            }
        }
    }
    let span = (side as f64 * 0.48) * cell_uv;
    for i in 0..count {
        let u = rng.signed() * span;
        let v = rng.signed() * span;
        let group = (i % usize::from(ngroups)) as u16;
        push_uv(&mut buf, u, v, group, &mut rng);
    }
    buf
}

fn assert_grids_close(label: &str, actual: &[Complex32], expected: &[Complex32]) {
    assert_eq!(actual.len(), expected.len(), "{label}: length mismatch");
    let mut max_err = 0.0_f64;
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut peak_ref = 0.0_f64;
    for (a, e) in actual.iter().zip(expected) {
        assert!(
            a.re.is_finite() && a.im.is_finite(),
            "{label}: non-finite actual value {a:?}"
        );
        let dr = f64::from(a.re) - f64::from(e.re);
        let di = f64::from(a.im) - f64::from(e.im);
        max_err = max_err.max((dr * dr + di * di).sqrt());
        err_sq += dr * dr + di * di;
        let mag2 = f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        ref_sq += mag2;
        peak_ref = peak_ref.max(mag2.sqrt());
    }
    let nrms = if ref_sq > 0.0 {
        (err_sq / ref_sq).sqrt()
    } else {
        err_sq.sqrt()
    };
    let rel_peak = max_err / peak_ref.max(1.0);
    assert!(
        nrms <= 1.0e-5 && rel_peak <= 1.0e-4,
        "{label}: nrms={nrms:.3e} rel_peak={rel_peak:.3e}"
    );
}

fn assert_sumwt_bits_eq(label: &str, actual: &[f64], expected: &[f64]) {
    assert_eq!(actual.len(), expected.len(), "{label}: sumwt len");
    for (i, (a, e)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(a.to_bits(), e.to_bits(), "{label}: sumwt[{i}] {a} != {e}");
    }
}

#[derive(Default)]
struct PredictedCapture(Arc<Mutex<Vec<u64>>>);

impl tracing::Subscriber for PredictedCapture {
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
        struct Visitor<'a>(&'a Mutex<Vec<u64>>);
        impl tracing::field::Visit for Visitor<'_> {
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                if field.name() == "predicted" {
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

#[test]
fn m14_residual_telemetry_counts_predicted_samples() {
    if !casa_imaging_metal::available() {
        return;
    }
    let cf = MultiDenseCf::new(64, &[15], 4, false, 7);
    let op = make_op(64, Box::new(cf), stokes_i_routing(), 1);
    let model = op
        .prepare_model(&make_model(&op, 1, 1), ModelPrescale::Unit)
        .unwrap();
    let samples = make_dense_samples(64, 2, 128, 1, false, 1.0, 99, false);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut acc = MetalBackend::accumulator(layout).unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let subscriber = PredictedCapture(Arc::clone(&captured));
    tracing::subscriber::with_default(subscriber, || {
        let mut backend = MetalBackend::new(op.cf(), true).unwrap();
        backend
            .apply(
                &samples.block(),
                op.cf(),
                Work::ResidualGrid {
                    model: &model,
                    acc: &mut acc,
                    residual_out: None,
                },
            )
            .unwrap();
        backend.complete().unwrap();
    });
    let counts = captured.lock().unwrap();
    assert_eq!(
        counts.as_slice(),
        &[128],
        "Residual must increment usage.predicted"
    );
}

#[test]
fn m14_ilv46_and_uint_addr_match_cpu_planar_rescale_psf_deferred_and_twosum() {
    if !casa_imaging_metal::available() {
        return;
    }
    // Include both small single-lane (7x7) and SIMD (17x17) dense tables.
    let cf = MultiDenseCf::new(128, &[7, 17], 4, false, 123);
    let op = make_op(128, Box::new(cf), stokes_i_routing(), 2);
    let model = op
        .prepare_model(&make_model(&op, 1, 2), ModelPrescale::Unit)
        .unwrap();
    let b1 = make_dense_samples(128, 2, 800, 2, false, 1.0, 1, false);
    let b2 = make_dense_samples(128, 2, 600, 2, false, 512.0, 2, false); // exponent bump + rescale
    let b3 = make_dense_samples(128, 2, 500, 2, false, 2.0, 3, false);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    for b in [&b1, &b2] {
        let blk = b.block();
        cpu.apply(
            &blk,
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
        cpu.apply(
            &blk,
            op.cf(),
            Work::Grid {
                mode: Mode::Psf,
                acc: &mut cpu_acc,
            },
        )
        .unwrap();
    }
    cpu.apply(
        &b3.block(),
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();
    // Separate PSF spread (`term_base=2, term_count=3`) into `ilv6`.
    cpu.apply(
        &b3.block(),
        op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut cpu_acc,
        },
    )
    .unwrap();

    let run_metal = |tuning: MetalTuning| {
        let mut backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(tuning);
        let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
        backend
            .apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut acc, None)
            .unwrap();
        backend
            .apply_data_and_psf_parts(&[b2.block()], op.cf(), &mut acc, None)
            .unwrap();
        backend
            .apply_parts(
                &[b3.block()],
                op.cf(),
                Work::ResidualGrid {
                    model: &model,
                    acc: &mut acc,
                    residual_out: None,
                },
            )
            .unwrap();
        backend
            .apply_parts(
                &[b3.block()],
                op.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc: &mut acc,
                },
            )
            .unwrap();
        backend.complete().unwrap();
        acc
    };

    let planar = MetalTuning {
        enable_ilv46: false,
        enable_uint_addr: false,
        tile_dim: 0,
        ..MetalTuning::default()
    };
    let ilv46_64 = MetalTuning {
        enable_ilv46: true,
        enable_uint_addr: false,
        tile_dim: 0,
        ..MetalTuning::default()
    };
    let ilv46_32 = MetalTuning {
        enable_ilv46: true,
        enable_uint_addr: true,
        tile_dim: 0,
        ..MetalTuning::default()
    };
    let planar_acc = run_metal(planar);
    let ilv46_64_acc = run_metal(ilv46_64);
    let ilv46_32_acc = run_metal(ilv46_32);

    assert_grids_close(
        "ilv46_64 vs cpu",
        GridScalar::cells(ilv46_64_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
    assert_grids_close(
        "ilv46_32 vs cpu",
        GridScalar::cells(ilv46_32_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
    assert_grids_close(
        "ilv46_32 vs planar",
        GridScalar::cells(ilv46_32_acc.storage()),
        GridScalar::cells(planar_acc.storage()),
    );
    assert_eq!(
        <f32 as GridScalar>::cells(ilv46_32_acc.storage()),
        <f32 as GridScalar>::cells(ilv46_64_acc.storage()),
        "uint32 addr must match uint64 addr identically"
    );

    assert_ilv46_deferred_and_twosum_fallback(&op, &layout, &mut cpu, &b1, ilv46_32, ilv46_32_acc);
    assert_ilv46_separable_spheroidal_matches_cpu(&mut cpu, ilv46_32);
}

fn assert_ilv46_deferred_and_twosum_fallback(
    op: &MeasurementOperator,
    layout: &casa_imaging_operator::AccumulatorLayout,
    cpu: &mut CpuBackend,
    b1: &SampleBuffer,
    ilv46_32: MetalTuning,
    mut fb_acc: casa_imaging_operator::GridAccumulator,
) {
    // Deferred CPU publish on `ilv46`.
    let mut deferred = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(ilv46_32)
        .with_deferred_grid_completion();
    let mut def_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    deferred
        .apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut def_acc, None)
        .unwrap();
    let mut cpu_def = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply(
        &b1.block(),
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut cpu_def,
        },
    )
    .unwrap();
    cpu.apply(
        &b1.block(),
        op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut cpu_def,
        },
    )
    .unwrap();
    assert_grids_close(
        "ilv46 deferred cpu publish",
        GridScalar::cells(def_acc.storage()),
        GridScalar::cells(cpu_def.storage()),
    );

    // Extreme sample triggers `ilv46_to_twosum` fallback cleanly.
    let mut metal_fb = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(ilv46_32);
    let mut extreme = SampleBuffer::new(2);
    extreme.push(
        Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: CfKey::new(1, 0),
            gradient: [0.0; 2],
            prediction_w_positive: false,
        },
        &[Complex32::new(1.0e38, 0.0); 2],
        &[1.0; 2],
    );
    metal_fb
        .apply_parts(
            &[extreme.block()],
            op.cf(),
            Work::Grid {
                mode: Mode::Data,
                acc: &mut fb_acc,
            },
        )
        .unwrap();
    metal_fb.complete().unwrap();
    let cells: &[Complex32] = GridScalar::cells(fb_acc.storage());
    assert!(cells.iter().all(|c| c.re.is_finite() && c.im.is_finite()));
}

fn assert_ilv46_separable_spheroidal_matches_cpu(cpu: &mut CpuBackend, ilv46_32: MetalTuning) {
    // Separable Spheroidal `gpols=1, terms=5` also uses `ilv46` cleanly.
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [32, 32],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = stokes_i_routing();
    let sep_cf = Spheroidal::new(&geom, &routing);
    let sep_op = MeasurementOperator::new(
        geom,
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
        routing,
        Box::new(sep_cf),
        GridPrecision::F32,
    );
    let sep_samples = make_dense_samples(64, 2, 400, 1, false, 1.5, 42, false);
    let sep_layout = sep_op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut sep_cpu = sep_op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply(
        &sep_samples.block(),
        sep_op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut sep_cpu,
        },
    )
    .unwrap();
    cpu.apply(
        &sep_samples.block(),
        sep_op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut sep_cpu,
        },
    )
    .unwrap();
    let mut sep_metal = MetalBackend::new(sep_op.cf(), false)
        .unwrap()
        .with_tuning(ilv46_32);
    let mut sep_acc = MetalBackend::accumulator(sep_layout).unwrap();
    sep_metal
        .apply_data_and_psf_parts(&[sep_samples.block()], sep_op.cf(), &mut sep_acc, None)
        .unwrap();
    sep_metal.complete().unwrap();
    assert_grids_close(
        "ilv46 separable spheroidal",
        GridScalar::cells(sep_acc.storage()),
        GridScalar::cells(sep_cpu.storage()),
    );
}

#[test]
fn m14_cache_tap_matches_uncached_and_cpu_across_supports_ramps_and_routes() {
    if !casa_imaging_metal::available() {
        return;
    }
    // 11x11 (1.0 KB, cached), 15x15 (1.8 KB, cached), 19x19 (2.8 KB, cached),
    // 25x25 (4.9 KB, capped off), 63x63 (31.0 KB, capped off), 65x65 (> 32 KB, capped off).
    for (sup, ramped) in [
        (11u16, true),
        (15u16, false),
        (15u16, true),
        (19u16, true),
        (25u16, false),
        (63u16, false),
        (65u16, true),
    ] {
        let cf = MultiDenseCf::new(128, &[sup], 4, ramped, 300 + u64::from(sup));
        let side = 128;
        let op = make_op(side, Box::new(cf), stokes_i_routing(), 2);
        let model = op
            .prepare_model(&make_model(&op, 1, 2), ModelPrescale::Unit)
            .unwrap();
        let samples = make_dense_samples(side, 2, 160, 1, ramped, 1.0, 500 + u64::from(sup), false);
        let blk = samples.block();
        let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

        let mut cpu = CpuBackend::new();
        let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
        let mut cpu_res = vec![Complex32::default(); blk.len() * 2];
        cpu.apply(
            &blk,
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut cpu_acc,
                residual_out: Some(&mut cpu_res),
            },
        )
        .unwrap();

        let run_res = |cache_tap: bool, write_out: bool| {
            let tuning = MetalTuning {
                tile_dim: 0,
                enable_cache_tap: cache_tap,
                ..MetalTuning::default()
            };
            let mut backend = MetalBackend::new(op.cf(), false)
                .unwrap()
                .with_tuning(tuning);
            let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
            let mut out = write_out.then(|| vec![Complex32::default(); blk.len() * 2]);
            backend
                .apply_parts(
                    &[blk],
                    op.cf(),
                    Work::ResidualGrid {
                        model: &model,
                        acc: &mut acc,
                        residual_out: out.as_deref_mut(),
                    },
                )
                .unwrap();
            backend.complete().unwrap();
            (acc, out)
        };
        let (cached_acc, cached_out) = run_res(true, true);
        let (uncached_acc, uncached_out) = run_res(false, true);
        let label = format!("cache_tap sup={sup} ramped={ramped}");
        assert_grids_close(
            &label,
            GridScalar::cells(cached_acc.storage()),
            GridScalar::cells(cpu_acc.storage()),
        );
        assert_grids_close(
            &format!("{label} vs uncached"),
            GridScalar::cells(cached_acc.storage()),
            GridScalar::cells(uncached_acc.storage()),
        );
        assert_grids_close(
            &format!("{label} residual_out"),
            cached_out.as_deref().unwrap(),
            &cpu_res,
        );
        assert_grids_close(
            &format!("{label} residual_out vs uncached"),
            cached_out.as_deref().unwrap(),
            uncached_out.as_deref().unwrap(),
        );

        if sup == 11 {
            // Also verify `predict_and_grid_residual` with active `FC_CACHE_TAP`.
            let indices: Vec<u32> = (0..blk.len() as u32).collect();
            let run_pgr = |cache_tap: bool| {
                let tuning = MetalTuning {
                    tile_dim: 0,
                    enable_cache_tap: cache_tap,
                    ..MetalTuning::default()
                };
                let mut backend = MetalBackend::new(op.cf(), false)
                    .unwrap()
                    .with_tuning(tuning);
                let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
                let pred_out = MetalBackend::native_cells(blk.len() * 2).unwrap();
                backend
                    .predict_and_grid_residual(
                        &[blk],
                        &[&indices],
                        op.cf(),
                        &model,
                        &mut acc,
                        &pred_out,
                        None,
                    )
                    .unwrap();
                backend.complete().unwrap();
                // SAFETY: `backend.complete()` finished all GPU writes to `pred_out`.
                (acc, unsafe { pred_out.host_cells() }.to_vec())
            };
            let (pgr_c_acc, pgr_c_pred) = run_pgr(true);
            let (pgr_u_acc, pgr_u_pred) = run_pgr(false);
            assert_grids_close(
                &format!("{label} pgr grid"),
                GridScalar::cells(pgr_c_acc.storage()),
                GridScalar::cells(pgr_u_acc.storage()),
            );
            assert_grids_close(&format!("{label} pgr pred"), &pgr_c_pred, &pgr_u_pred);
        }
    }

    // Multi-route (`gpols=4, mueller_planes=1`) ramped `cache_tap` (11x11 fits 4 KiB cap).
    let cf = MultiDenseCf::new_quad_pol_shared_mueller(128, 11, 4, 777);
    let op = make_op(128, Box::new(cf), stokes_iquv_routing(), 2);
    let model = op
        .prepare_model(&make_model(&op, 4, 2), ModelPrescale::Unit)
        .unwrap();
    let samples = make_dense_samples(128, 4, 160, 1, true, 1.0, 888, false);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply(
        &samples.block(),
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();
    let mut m_cached = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            tile_dim: 0,
            enable_cache_tap: true,
            ..MetalTuning::default()
        });
    let mut acc_c = MetalBackend::accumulator(layout.clone()).unwrap();
    m_cached
        .apply(
            &samples.block(),
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut acc_c,
                residual_out: None,
            },
        )
        .unwrap();
    m_cached.complete().unwrap();
    assert_grids_close(
        "cache_tap multi-route ramped",
        GridScalar::cells(acc_c.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
}

#[test]
fn m14_uv_tiled_and_fine_bucketed_match_untiled_and_cpu_with_zero_dup_straddlers() {
    if !casa_imaging_metal::available() {
        return;
    }
    assert_eq!(uv_tile_order_max_bytes(), 4 * 1024 * 1024);
    // 512x512 grid, tile_dim=128 (4x4 tiles), mixed 7x7 + 25x25 dense CF, oversampling=4 (25 fine bins).
    let cf = MultiDenseCf::new(512, &[7, 25], 4, false, 909);
    let op = make_op(512, Box::new(cf), stokes_i_routing(), 2);
    let model = op
        .prepare_model(&make_model(&op, 1, 2), ModelPrescale::Unit)
        .unwrap();
    let b1 = make_dense_samples(512, 2, 1_000, 2, false, 1.0, 1001, true);
    let b2 = make_dense_samples(512, 2, 800, 2, false, 1.5, 1002, true);
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    cpu.apply(
        &b1.block(),
        op.cf(),
        Work::Grid {
            mode: Mode::Data,
            acc: &mut cpu_acc,
        },
    )
    .unwrap();
    cpu.apply(
        &b1.block(),
        op.cf(),
        Work::Grid {
            mode: Mode::Psf,
            acc: &mut cpu_acc,
        },
    )
    .unwrap();
    cpu.apply(
        &b2.block(),
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();

    let run = |tuning: MetalTuning| {
        let mut backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(tuning);
        let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
        backend
            .apply_data_and_psf_parts(&[b1.block()], op.cf(), &mut acc, None)
            .unwrap();
        backend
            .apply_parts(
                &[b2.block()],
                op.cf(),
                Work::ResidualGrid {
                    model: &model,
                    acc: &mut acc,
                    residual_out: None,
                },
            )
            .unwrap();
        backend.complete().unwrap();
        acc
    };

    let untiled_unbucketed = MetalTuning {
        tile_dim: 0,
        fine_bucket_min_len: usize::MAX,
        ..MetalTuning::default()
    };
    let fine_bucketed = MetalTuning {
        tile_dim: 0,
        fine_bucket_min_len: 32,
        ..MetalTuning::default()
    };
    let tiled_128 = MetalTuning {
        tile_dim: 128,
        tile_threshold_bytes: 0,
        fine_bucket_min_len: 32,
        ..MetalTuning::default()
    };
    // Exercise dynamic overlap sizing when support (25) > tile_dim (16).
    let tiled_16 = MetalTuning {
        tile_dim: 16,
        tile_threshold_bytes: 0,
        fine_bucket_min_len: 32,
        ..MetalTuning::default()
    };

    let mut acc_u = run(untiled_unbucketed);
    let acc_f = run(fine_bucketed);
    let mut acc_t128 = run(tiled_128);
    let acc_t16 = run(tiled_16);

    let sw_u = acc_u.backend_parts().2.unwrap().to_vec();
    let sw_t128 = acc_t128.backend_parts().2.unwrap().to_vec();
    assert_sumwt_bits_eq("tiled_128 sumwt", &sw_t128, &sw_u);
    assert_grids_close(
        "fine_bucketed vs cpu",
        GridScalar::cells(acc_f.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
    assert_grids_close(
        "tiled_128 vs cpu",
        GridScalar::cells(acc_t128.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
    assert_grids_close(
        "tiled_128 vs untiled",
        GridScalar::cells(acc_t128.storage()),
        GridScalar::cells(acc_u.storage()),
    );
    assert_grids_close(
        "tiled_16 (sup>tile_dim) vs untiled",
        GridScalar::cells(acc_t16.storage()),
        GridScalar::cells(acc_u.storage()),
    );
}

fn mosaic_test_block(
    geom: &GridGeometry,
    imsize: usize,
    expected_weight_half: u16,
    key: CfKey,
) -> SampleBuffer {
    let mut rng = Rng::new(0x1629_3750 ^ imsize as u64);
    let mut block = SampleBuffer::new(2);
    let scale = 1.0 / geom.scale()[0];
    let max_u = (imsize as f64 / 2.0 - (f64::from(expected_weight_half) + 4.0)) * 0.5;
    for _ in 0..96 {
        let px = rng.signed() * 4.0 * geom.image().increment_rad[0];
        let py = rng.signed() * 4.0 * geom.image().increment_rad[1];
        block.push(
            Placement {
                u: rng.signed() * max_u * scale,
                v: rng.signed() * max_u * scale,
                w: 0.0,
                prediction_w_positive: false,
                phase: rng.signed() * 0.4,
                plane: 0,
                spectral: 0.0,
                cf: key,
                gradient: geom.pointing_gradient([px, py]),
            },
            &[
                Complex32::new(rng.signed() as f32, rng.signed() as f32),
                Complex32::new(rng.signed() as f32, rng.signed() as f32),
            ],
            &[1.0 + rng.unit() as f32, 1.0 + rng.unit() as f32],
        );
    }
    block
}

fn array2_nrms(a: &Array2<f32>, b: &Array2<f32>) -> f64 {
    let (mut e2, mut r2) = (0.0_f64, 0.0_f64);
    for (&av, &bv) in a.iter().zip(b.iter()) {
        e2 += (f64::from(av) - f64::from(bv)).powi(2);
        r2 += f64::from(bv).powi(2);
    }
    (e2 / r2).sqrt()
}

fn check_mosaic_geometry_metal_parity(
    name: &str,
    imsize: usize,
    cell_arcsec: f64,
    freq_hz: f64,
    expected_weight_half: u16,
    expected_imaging_half: u16,
) {
    use casa_imaging_operator::{AiryDish, MosaicPb, MosaicRules, MosaicWindow};
    use casa_numerics::PrimaryBeam;

    let cell = (cell_arcsec / 3600.0_f64).to_radians();
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [imsize, imsize],
            increment_rad: [-cell, cell],
            reference_pixel: [imsize / 2, imsize / 2],
        },
        GridPadding::None,
    )
    .expect("geometry");
    let routing = stokes_i_routing();
    let dishes: Vec<PrimaryBeam> = vec![AiryDish::casa_alma(12.0, &geom).into()];
    let windows = [MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![freq_hz],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: vec![freq_hz],
        buffer_band: None,
    }];
    let cf = MosaicPb::new(
        MosaicRules::Tclean,
        &geom,
        &routing,
        freq_hz,
        &dishes,
        &windows,
    )
    .expect("mosaic cf");
    let key = CfKey::new(0, 0);
    let mut hold = CellHold::new();
    assert_eq!(
        cf.taps(key, &mut hold).half_support(),
        [expected_imaging_half; 2],
        "{name}: imaging half-support must preserve exact Lanczos support without lossy trim"
    );
    assert_eq!(
        cf.weight_taps(key, &mut hold)
            .expect("weight taps")
            .half_support(),
        [expected_weight_half; 2],
        "{name}: weight half-support"
    );

    let op_cpu = MeasurementOperator::new(
        geom.clone(),
        Basis::Constant,
        routing.clone(),
        Box::new(cf.clone()),
        GridPrecision::F64,
    );
    let op_metal = MeasurementOperator::new(
        geom.clone(),
        Basis::Constant,
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let block = mosaic_test_block(&geom, imsize, expected_weight_half, key);
    let modes = ModeSet {
        data: true,
        psf: true,
        weight: true,
    };
    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op_cpu.accumulator(PlaneRange::single(0), None, modes);
    for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
        cpu.apply(
            &block.block(),
            op_cpu.cf(),
            Work::Grid {
                mode,
                acc: &mut cpu_acc,
            },
        )
        .expect("cpu grid");
    }
    let cpu_norm = op_cpu.finish(cpu_acc).expect("cpu finish");

    let mut metal = MetalBackend::new(op_metal.cf(), false).expect("metal");
    let layout = op_metal.accumulator_layout(PlaneRange::single(0), None, modes);
    let mut metal_acc = MetalBackend::accumulator(layout).expect("metal acc");
    metal
        .apply_data_and_psf_parts(&[block.block()], op_metal.cf(), &mut metal_acc, None)
        .expect("metal data+psf");
    metal
        .apply(
            &block.block(),
            op_metal.cf(),
            Work::Grid {
                mode: Mode::Weight,
                acc: &mut metal_acc,
            },
        )
        .expect("metal weight");
    metal.complete().expect("metal complete");
    let metal_norm = op_metal.finish(metal_acc).expect("metal finish");

    let data_nrms = array2_nrms(metal_norm.data(0, 0, 0), cpu_norm.data(0, 0, 0));
    let psf_nrms = array2_nrms(metal_norm.psf(0, 0, 0), cpu_norm.psf(0, 0, 0));
    let wt_nrms = array2_nrms(
        metal_norm.weight(0, 0, 0).expect("metal wt"),
        cpu_norm.weight(0, 0, 0).expect("cpu wt"),
    );
    assert!(
        data_nrms <= 1.0e-5 && psf_nrms <= 1.0e-5 && wt_nrms <= 1.0e-5,
        "{name}: metal vs cpu nrms data={data_nrms:.3e} psf={psf_nrms:.3e} wt={wt_nrms:.3e}"
    );
}

#[test]
fn m14_mosaic_iras720_and_antennae750_preserve_exact_support_and_metal_parity() {
    if !casa_imaging_metal::available() {
        return;
    }
    // IRAS 16293 Band 9 SPW 3 (687.5 GHz, imsize=720, cell=0.028"): M14 1e-3
    // trim erroneously cut imaging half-support from 5 -> 4 (9.7e-4 beam error).
    check_mosaic_geometry_metal_parity("iras16293_720_spw3", 720, 0.028, 687.5e9, 6, 5);
    // Antennae South Band 7 (343.91 GHz, imsize=750, cell=0.13"): M14 1e-3 trim
    // erroneously cut imaging half-support from 8 -> 6 (4.4e-4 PSF, 2.7e-3 image).
    check_mosaic_geometry_metal_parity("antennae_south_750", 750, 0.13, 343.91e9, 9, 8);
}
