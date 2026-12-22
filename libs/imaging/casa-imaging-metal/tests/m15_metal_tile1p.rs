// SPDX-License-Identifier: LGPL-3.0-or-later
//! M15 Wave 1A tests:
//! - `logged_dispatch_mask` logs distinct kernels without cross-kernel masking
//! - single-pass `FC_TILED` `Residual` (planar & ilv46, single-route & multi-route)
//!   and `PredictAndGridResidual` with corner straddlers and empty-adjoint samples
//! - `write_residual = true` stays untiled and matches CPU
//! - `DirectRingFiller` multi-slice `use_order = false` parity vs `fill()` and CPU
//!   for `DataPsf`, `Grid`, `Residual`, and `LinearCubeResidual`

#![cfg(all(target_os = "macos", not(coverage)))]

use std::sync::{Arc, Mutex};

use casa_core::Correlation;
use casa_imaging_metal::{
    DirectFillScratch, DirectFillWork, LinearCubePair, MetalBackend, MetalTuning,
};
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, CpuBackend, DenseCell,
    GridBackend, GridGeometry, GridPadding, GridPrecision, GridScalar, HermitianSymmetry,
    ImageCorrection, ImageExtent, KernelNormalisation, MeasurementOperator, Mode, ModeSet,
    ModelImages, ModelPlane, ModelPrescale, MuellerRouting, NO_CELL, Placement, PlaneRange,
    PolarizationRouting, RowContext, SampleBuffer, Spheroidal, TapFootprint, TapLayout, Work,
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

    fn new_quad_pol(side: usize, support: u16, oversampling: u16, seed: u64) -> Self {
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
            ramped: false,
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

    fn hermitian_symmetry(&self) -> HermitianSymmetry {
        HermitianSymmetry::None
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
    basis: Basis,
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
    MeasurementOperator::new(geometry, basis, routing, cf, GridPrecision::F32)
}

fn make_model(op: &MeasurementOperator, gpols: usize, terms: usize) -> ModelImages {
    let [nx, ny] = op.geometry().grid_shape();
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: (0..gpols * terms)
                .map(|k| {
                    Array2::from_shape_fn((ny, nx), |(y, x)| {
                        if (x == nx / 2 && y == ny / 2)
                            || (x == nx / 2 - 9 && y == ny / 2 + 13)
                            || (x == nx / 3 && y == ny / 4)
                        {
                            (k + 1) as f32 * 0.4
                        } else {
                            0.0
                        }
                    })
                })
                .collect(),
        }],
    }
}

fn make_samples_with_straddlers(
    side: usize,
    npol: usize,
    count: usize,
    ngroups: u16,
    seed: u64,
    include_offgrid: bool,
) -> SampleBuffer {
    let mut rng = Rng::new(seed);
    let inc = 1e-4_f64;
    let cell_uv = 1.0 / (side as f64 * inc);
    let half = (side / 2) as f64;
    let mut buf = SampleBuffer::new(npol);
    let push = |buf: &mut SampleBuffer, rng: &mut Rng, u: f64, v: f64, group: u16| {
        let w = if rng.unit() > 0.5 { 8.0 } else { -8.0 };
        let values: Vec<Complex32> = (0..npol)
            .map(|_| Complex32::new(rng.signed() as f32 * 1.5, rng.signed() as f32 * 1.5))
            .collect();
        let weights: Vec<f32> = (0..npol).map(|_| rng.unit() as f32 + 0.25).collect();
        buf.push(
            Placement {
                u,
                v,
                w,
                phase: rng.signed() * 0.7,
                plane: 0,
                spectral: rng.signed() as f32 * 0.2,
                cf: CfKey::new(group, 0),
                gradient: [0.0; 2],
                prediction_w_positive: w > 0.0,
            },
            &values,
            &weights,
        );
    };
    for &(gx, gy) in &[
        (128.0, 64.0),
        (64.0, 128.0),
        (128.0, 128.0),
        (256.0, 256.0),
        (384.0, 128.0),
        (128.0, 384.0),
    ] {
        for g in 0..ngroups {
            for rep in 0..4 {
                let jitter = (rep as f64 - 1.5) * 0.25;
                push(
                    &mut buf,
                    &mut rng,
                    (gx - half + jitter) * cell_uv,
                    (gy - half - jitter) * cell_uv,
                    g,
                );
            }
        }
    }
    if include_offgrid {
        // Group 0 may have wider support than group 1, or lie fully outside grid.
        push(&mut buf, &mut rng, (half + 20.0) * cell_uv, 0.0, 0);
        push(
            &mut buf,
            &mut rng,
            0.0,
            (-half - 20.0) * cell_uv,
            ngroups - 1,
        );
    }
    let span = (side as f64 * 0.44) * cell_uv;
    for i in 0..count {
        let u = rng.signed() * span;
        let v = rng.signed() * span;
        push(&mut buf, &mut rng, u, v, (i % usize::from(ngroups)) as u16);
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
            "{label}: non-finite {a:?}"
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

#[derive(Default)]
struct DispatchLogCapture(Arc<Mutex<Vec<(String, bool, bool)>>>);

impl tracing::Subscriber for DispatchLogCapture {
    fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
        meta.target().starts_with("casa_imaging_metal")
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct V {
            msg: String,
            kernel: String,
            tiled: bool,
            write_residual: bool,
        }
        impl tracing::field::Visit for V {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                match field.name() {
                    "message" => self.msg = value.to_owned(),
                    "kernel" => self.kernel = value.to_owned(),
                    _ => {}
                }
            }
            fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
                match field.name() {
                    "tiled" => self.tiled = value,
                    "write_residual" => self.write_residual = value,
                    _ => {}
                }
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.msg = format!("{value:?}");
                }
            }
        }
        let mut v = V::default();
        event.record(&mut v);
        if v.msg == "metal dispatch mode" {
            self.0
                .lock()
                .unwrap()
                .push((v.kernel, v.tiled, v.write_residual));
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn m15_logged_dispatch_mask_distinguishes_kernels_and_write_residual() {
    if !casa_imaging_metal::available() {
        return;
    }
    let cf = MultiDenseCf::new(512, &[15], 4, false, 101);
    let op = make_op(
        512,
        Box::new(cf),
        stokes_i_routing(),
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
    );
    let model = op
        .prepare_model(&make_model(&op, 1, 2), ModelPrescale::Unit)
        .unwrap();
    let samples = make_samples_with_straddlers(512, 2, 128, 1, 202, false);
    let blk = samples.block();
    let indices: Vec<u32> = (0..blk.len() as u32).collect();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut acc = MetalBackend::accumulator(layout).unwrap();
    let native = MetalBackend::native_cells(blk.len() * 2).unwrap();
    let mut res_out = vec![Complex32::default(); blk.len() * 2];

    let captured = Arc::new(Mutex::new(Vec::new()));
    let sub = DispatchLogCapture(Arc::clone(&captured));
    tracing::subscriber::with_default(sub, || {
        let mut backend = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(MetalTuning {
                tile_dim: 128,
                tile_threshold_bytes: 0,
                enable_ilv46: false,
                ..MetalTuning::default()
            });
        backend
            .apply_data_and_psf_parts(&[blk], op.cf(), &mut acc, None)
            .unwrap();
        backend
            .apply_parts(
                &[blk],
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
                &[blk],
                op.cf(),
                Work::ResidualGrid {
                    model: &model,
                    acc: &mut acc,
                    residual_out: Some(&mut res_out),
                },
            )
            .unwrap();
        backend
            .predict_and_grid_residual(
                &[blk],
                &[&indices],
                op.cf(),
                &model,
                &mut acc,
                &native,
                None,
            )
            .unwrap();
        backend.complete().unwrap();
    });
    let logs = captured.lock().unwrap();
    assert!(
        logs.contains(&("spread_data_psf".to_owned(), true, false)),
        "logs={logs:?}"
    );
    assert!(
        logs.contains(&("residual".to_owned(), true, false)),
        "MC1 must not mask Residual: logs={logs:?}"
    );
    assert!(
        logs.contains(&("residual".to_owned(), false, true)),
        "write_residual=true must stay untiled and log separately: logs={logs:?}"
    );
    assert!(
        logs.contains(&("predict_and_grid_residual".to_owned(), true, false)),
        "MC1/MC2 must not mask PredictAndGridResidual: logs={logs:?}"
    );
}

#[test]
fn m15_single_pass_tiled_residual_and_pgr_match_untiled_and_cpu() {
    if !casa_imaging_metal::available() {
        return;
    }
    // Single-route mixed supports (7x7 single-lane + 25x25 SIMD), planar and ilv46.
    let cf = MultiDenseCf::new(512, &[7, 25], 4, false, 303);
    let op = make_op(
        512,
        Box::new(cf),
        stokes_i_routing(),
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
    );
    let model = op
        .prepare_model(&make_model(&op, 1, 2), ModelPrescale::Unit)
        .unwrap();
    let samples = make_samples_with_straddlers(512, 2, 1_000, 2, 404, true);
    let blk = samples.block();
    // Mix valid cells and NO_CELL entries.
    let cell_indices: Vec<u32> = (0..blk.len() as u32)
        .map(|i| if i % 7 == 0 { NO_CELL } else { i })
        .collect();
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

    for enable_ilv46 in [false, true] {
        let untiled = MetalTuning {
            tile_dim: 0,
            enable_ilv46,
            ..MetalTuning::default()
        };
        let tiled = MetalTuning {
            tile_dim: 128,
            tile_threshold_bytes: 0,
            enable_ilv46,
            ..MetalTuning::default()
        };
        let mut m_u = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(untiled);
        let mut acc_u = MetalBackend::accumulator(layout.clone()).unwrap();
        let nat_u = MetalBackend::native_cells(blk.len() * 2).unwrap();
        m_u.predict_and_grid_residual(
            &[blk],
            &[&cell_indices],
            op.cf(),
            &model,
            &mut acc_u,
            &nat_u,
            None,
        )
        .unwrap();
        m_u.complete().unwrap();

        let mut m_t = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_tuning(tiled);
        let mut acc_tr = MetalBackend::accumulator(layout.clone()).unwrap();
        m_t.apply_parts(
            &[blk],
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut acc_tr,
                residual_out: None,
            },
        )
        .unwrap();
        let mut acc_tp = MetalBackend::accumulator(layout.clone()).unwrap();
        let nat_t = MetalBackend::native_cells(blk.len() * 2).unwrap();
        m_t.predict_and_grid_residual(
            &[blk],
            &[&cell_indices],
            op.cf(),
            &model,
            &mut acc_tp,
            &nat_t,
            None,
        )
        .unwrap();
        let mut acc_tw = MetalBackend::accumulator(layout.clone()).unwrap();
        let mut metal_res = vec![Complex32::default(); blk.len() * 2];
        m_t.apply_parts(
            &[blk],
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut acc_tw,
                residual_out: Some(&mut metal_res),
            },
        )
        .unwrap();
        m_t.complete().unwrap();

        let tag = format!("ilv46={enable_ilv46}");
        assert_grids_close(
            &format!("tiled Residual vs cpu ({tag})"),
            GridScalar::cells(acc_tr.storage()),
            GridScalar::cells(cpu_acc.storage()),
        );
        assert_grids_close(
            &format!("tiled PGR vs untiled ({tag})"),
            GridScalar::cells(acc_tp.storage()),
            GridScalar::cells(acc_u.storage()),
        );
        assert_grids_close(
            &format!("write_residual vs cpu ({tag})"),
            &metal_res,
            &cpu_res,
        );
        // SAFETY: `m_t.complete()` and `m_u.complete()` finished all writes.
        let (nu, nt) = unsafe { (nat_u.host_cells(), nat_t.host_cells()) };
        assert_grids_close(&format!("tiled PGR native_out ({tag})"), nt, nu);
    }

    // Multi-route (gpols=4) single-pass FC_TILED Residual.
    let qcf = MultiDenseCf::new_quad_pol(512, 17, 4, 505);
    let qop = make_op(
        512,
        Box::new(qcf),
        stokes_iquv_routing(),
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
    );
    let qmodel = qop
        .prepare_model(&make_model(&qop, 4, 2), ModelPrescale::Unit)
        .unwrap();
    let qsamples = make_samples_with_straddlers(512, 4, 400, 1, 606, false);
    let qblk = qsamples.block();
    let qlayout = qop.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let mut qcpu = CpuBackend::new();
    let mut qcpu_acc = qop.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    qcpu.apply(
        &qblk,
        qop.cf(),
        Work::ResidualGrid {
            model: &qmodel,
            acc: &mut qcpu_acc,
            residual_out: None,
        },
    )
    .unwrap();
    let mut qm = MetalBackend::new(qop.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            tile_dim: 128,
            tile_threshold_bytes: 0,
            ..MetalTuning::default()
        });
    let mut qacc = MetalBackend::accumulator(qlayout).unwrap();
    qm.apply_parts(
        &[qblk],
        qop.cf(),
        Work::ResidualGrid {
            model: &qmodel,
            acc: &mut qacc,
            residual_out: None,
        },
    )
    .unwrap();
    qm.complete().unwrap();
    assert_grids_close(
        "multi-route tiled Residual vs cpu",
        GridScalar::cells(qacc.storage()),
        GridScalar::cells(qcpu_acc.storage()),
    );
}

#[test]
fn m15_direct_ring_filler_matches_standard_and_cpu_across_modes() {
    if !casa_imaging_metal::available() {
        return;
    }
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [32, 32],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = stokes_iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let op = MeasurementOperator::new(
        geom,
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let model = op
        .prepare_model(&make_model(&op, 4, 2), ModelPrescale::Unit)
        .unwrap();
    let samples = make_samples_with_straddlers(64, 4, 1_200, 1, 707, true);
    let blk = samples.block();
    let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);

    let mut cpu = CpuBackend::new();
    let mut cpu_acc = op.accumulator(PlaneRange::single(0), None, ModeSet::DATA_PSF);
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
    cpu.apply(
        &blk,
        op.cf(),
        Work::ResidualGrid {
            model: &model,
            acc: &mut cpu_acc,
            residual_out: None,
        },
    )
    .unwrap();

    let mut ref_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        });
    let mut ref_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    ref_m
        .apply_data_and_psf_parts(&[blk], op.cf(), &mut ref_acc, None)
        .unwrap();
    ref_m
        .apply_parts(
            &[blk],
            op.cf(),
            Work::ResidualGrid {
                model: &model,
                acc: &mut ref_acc,
                residual_out: None,
            },
        )
        .unwrap();
    ref_m.complete().unwrap();

    // DirectRingFiller across 4 disjoint worker threads (`use_order=false` with
    // non-zero `bucket_offset` and uneven off-grid skips!).
    let mut dir_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        })
        .with_deferred_grid_completion();
    let mut dir_acc = MetalBackend::accumulator(layout).unwrap();
    let mut scratch = DirectFillScratch::new();
    let run_direct = |backend: &mut MetalBackend,
                      work: DirectFillWork<'_>,
                      scratch: &mut DirectFillScratch,
                      pass_located: bool| {
        let mut filler = backend
            .begin_direct_fill(op.cf(), work, blk.len())
            .unwrap()
            .expect("spheroidal uniform CF must be eligible");
        let os = filler.adjoint_oversampling();
        let geom = op.geometry();
        let mut slices = filler.slices_mut(4, scratch);
        let mut cursor = 0_usize;
        let ranges: Vec<_> = slices
            .iter()
            .map(|sl| {
                let start = cursor;
                let end = (cursor + sl.capacity()).min(blk.len());
                cursor = end;
                start..end
            })
            .collect();
        std::thread::scope(|s| {
            for (slice, range) in slices.iter_mut().zip(ranges) {
                s.spawn(move || {
                    for i in range {
                        let p = &blk.placements[i];
                        let loc = pass_located.then(|| geom.locate(p.u, p.v, os));
                        let _ = slice.push_standard(p, loc, blk.values_of(i), blk.weights_of(i));
                    }
                });
            }
        });
        drop(slices);
        filler.commit(scratch).unwrap();
    };
    run_direct(
        &mut dir_m,
        DirectFillWork::DataPsf { acc: &mut dir_acc },
        &mut scratch,
        true,
    );
    run_direct(
        &mut dir_m,
        DirectFillWork::Residual {
            model: &model,
            acc: &mut dir_acc,
        },
        &mut scratch,
        false,
    );
    dir_m.complete().unwrap();

    let ref_sw = ref_acc.backend_parts().2.unwrap().to_vec();
    let dir_sw = dir_acc.backend_parts().2.unwrap().to_vec();
    for (i, (a, e)) in dir_sw.iter().zip(&ref_sw).enumerate() {
        let scale = e.abs().max(1.0);
        assert!((a - e).abs() <= 1.0e-12 * scale, "sumwt[{i}] {a} != {e}");
    }
    assert_grids_close(
        "DirectRingFiller vs cpu",
        GridScalar::cells(dir_acc.storage()),
        GridScalar::cells(cpu_acc.storage()),
    );
    assert_grids_close(
        "DirectRingFiller vs fill()",
        GridScalar::cells(dir_acc.storage()),
        GridScalar::cells(ref_acc.storage()),
    );

    // Non-eligible gate returns Ok(None): Mode::Weight and non-uniform CF.
    assert!(
        dir_m
            .begin_direct_fill(
                op.cf(),
                DirectFillWork::Grid {
                    mode: Mode::Weight,
                    acc: &mut dir_acc,
                },
                16,
            )
            .unwrap()
            .is_none()
    );
}

#[test]
fn m15_direct_ring_filler_linear_cube_matches_metal_and_cpu() {
    if !casa_imaging_metal::available() {
        return;
    }
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1e-4, 1e-4],
            reference_pixel: [32, 32],
        },
        GridPadding::None,
    )
    .unwrap();
    let routing = stokes_iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let op = MeasurementOperator::new(
        geom,
        Basis::ChannelLocal { planes: 2 },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let planes = PlaneRange::new(0, 2);
    let model_img = ModelImages {
        first_plane: 0,
        planes: (0..2)
            .map(|p| ModelPlane {
                images: (0..4)
                    .map(|g| {
                        Array2::from_shape_fn((64, 64), |(y, x)| {
                            if x == 32 && y == 32 {
                                (p * 4 + g + 1) as f32 * 0.25
                            } else {
                                0.0
                            }
                        })
                    })
                    .collect(),
            })
            .collect(),
    };
    let model = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
    let base_samples = make_samples_with_straddlers(64, 4, 800, 1, 808, true);
    let base_blk = base_samples.block();
    let mut samples = SampleBuffer::new(4);
    for i in 0..base_blk.len() {
        let mut p = base_blk.placements[i];
        p.plane = (i % 2) as u32;
        p.spectral = 0.0;
        samples.push(p, base_blk.values_of(i), base_blk.weights_of(i));
    }
    let blk = samples.block();
    let pairs: Vec<LinearCubePair> = (0..blk.len())
        .map(|i| {
            let s0 = if i % 3 == 0 { 1.0 } else { 0.995 };
            let (d0, a0, p0, c0) = LinearCubePair::pack_leg(
                0,
                s0,
                [0.6, 0.1],
                CfKey::new(0, 0),
                blk.placements[i].w > 0.0,
            )
            .unwrap();
            let (d1, a1, p1, c1) = LinearCubePair::pack_leg(
                1,
                1.004,
                [0.4, -0.05],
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
    let layout = op.accumulator_layout(planes, None, ModeSet::DATA);
    let mut ref_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        });
    let mut ref_acc = MetalBackend::accumulator(layout.clone()).unwrap();
    ref_m
        .linear_cube_residual(&[blk], &[&pairs], op.cf(), &model, &mut ref_acc, None)
        .unwrap();
    ref_m.complete().unwrap();

    let mut dir_m = MetalBackend::new(op.cf(), false)
        .unwrap()
        .with_tuning(MetalTuning {
            enable_svd_spheroidal: false,
            ..MetalTuning::default()
        });
    let mut dir_acc = MetalBackend::accumulator(layout).unwrap();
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
        .expect("linear cube uniform spheroidal must be eligible");
    let os = filler.adjoint_oversampling();
    let geom = op.geometry();
    let mut slices = filler.slices_mut(4, &mut scratch);
    let mut cursor = 0_usize;
    let ranges: Vec<_> = slices
        .iter()
        .map(|sl| {
            let start = cursor;
            let end = (cursor + sl.capacity()).min(blk.len());
            cursor = end;
            start..end
        })
        .collect();
    std::thread::scope(|s| {
        for (slice, range) in slices.iter_mut().zip(ranges) {
            let pairs_ref = &pairs;
            s.spawn(move || {
                for (i, pair) in pairs_ref
                    .iter()
                    .enumerate()
                    .take(range.end)
                    .skip(range.start)
                {
                    let p = &blk.placements[i];
                    let loc = geom.locate(p.u, p.v, os);
                    let _ = slice.push_linear_cube(
                        p,
                        Some(loc),
                        pair,
                        blk.values_of(i),
                        blk.weights_of(i),
                    );
                }
            });
        }
    });
    drop(slices);
    filler.commit(&mut scratch).unwrap();
    dir_m.complete().unwrap();

    let ref_sw = ref_acc.backend_parts().2.unwrap().to_vec();
    let dir_sw = dir_acc.backend_parts().2.unwrap().to_vec();
    for (i, (a, e)) in dir_sw.iter().zip(&ref_sw).enumerate() {
        let scale = e.abs().max(1.0);
        assert!(
            (a - e).abs() <= 1.0e-12 * scale,
            "linear sumwt[{i}] {a} != {e}"
        );
    }
    assert_grids_close(
        "DirectRingFiller LinearCubeResidual vs linear_cube_residual()",
        GridScalar::cells(dir_acc.storage()),
        GridScalar::cells(ref_acc.storage()),
    );
}
