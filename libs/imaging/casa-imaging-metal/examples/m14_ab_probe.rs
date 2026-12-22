// SPDX-License-Identifier: LGPL-3.0-or-later
//! Gate 0 A/B micro-benchmark for M14 Wave 2A:
//! 1. `3c129_real_skew`: `5832²` half-plane, `p=0..97` (`sup=9..109`), skewed
//!    toward short baselines / inner UV matching `147/154_vla_3c129` timing.
//! 2. `cache_tap_sweep_cold_mosaic`: `nterms=1`, `ramped=true`, `oversampling=10`,
//!    `16` fields (`512²` grid), sweeping `sup = 11, 15, 25, 31, 33, 45, 47, 63`.
//! 3. `cache_tap_sweep_3c129_mc6`: `5832²` half-plane, `nterms=2`, `ramped=false`,
//!    `oversampling=4`, sweeping `sup = 15, 25, 31, 33, 45, 47, 63`.
//!
//! Run with:
//! `CARGO_TARGET_DIR=/Volumes/GLENDENNING4TB/casa-rs/experiments/m14-targets/metal-tile-cf cargo run -p casa-imaging-metal --release --example m14_ab_probe`

#[cfg(all(target_os = "macos", not(coverage)))]
mod mac {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use casa_core::Correlation;
    use casa_imaging_metal::{DeviceKernels, METAL_STAGE_TIMING, MetalBackend, MetalTuning};
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        Basis, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, DenseCell, GridGeometry,
        GridPadding, GridPrecision, GridScalar, HermitianSymmetry, ImageCorrection, ImageExtent,
        KernelNormalisation, MeasurementOperator, ModeSet, ModelImages, ModelPlane, ModelPrescale,
        MuellerRouting, Placement, PlaneRange, PolarizationRouting, RowContext, SampleBuffer,
        TapFootprint, TapLayout, Work,
    };
    use ndarray::Array2;
    use num_complex::Complex32;

    const SIDE_3C129: usize = 5832;
    const WARMUP: usize = 1;
    const ITERS: usize = 3;
    const MIB: u64 = 1024 * 1024;

    struct Rng(u64);

    impl Rng {
        const fn new(seed: u64) -> Self {
            Self(seed)
        }

        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn unit(&mut self) -> f64 {
            ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
        }

        fn signed(&mut self) -> f64 {
            self.unit() * 2.0 - 1.0
        }
    }

    struct SynthCf {
        cells: Vec<DenseCell>,
        max_half: u16,
        mueller: MuellerRouting,
        correction: ImageCorrection,
        symmetry: HermitianSymmetry,
        ramped: bool,
    }

    impl SynthCf {
        fn new(
            side: usize,
            supports: &[u16],
            oversampling: u16,
            symmetry: HermitianSymmetry,
            ramped: bool,
            seed: u64,
        ) -> Self {
            let mut rng = Rng::new(seed);
            let fine = CellLocation::fine_rows(oversampling);
            let cells: Vec<DenseCell> = supports
                .iter()
                .map(|&sup| {
                    let count = fine * fine * usize::from(sup) * usize::from(sup);
                    let data = (0..count)
                        .map(|_| {
                            Complex32::new(rng.signed() as f32 * 0.05, rng.signed() as f32 * 0.05)
                        })
                        .collect();
                    DenseCell::new(data, [sup, sup], oversampling, 1)
                })
                .collect();
            let max_half = supports.iter().copied().max().unwrap_or(0) / 2;
            let single = vec![vec![Some(0), Some(0)]];
            Self {
                cells,
                max_half,
                mueller: MuellerRouting {
                    adjoint: [single.clone(), single.clone()],
                    forward: [single.clone(), single],
                },
                correction: ImageCorrection::new(vec![1.0; side], vec![1.0; side]),
                symmetry,
                ramped,
            }
        }
    }

    impl ConvolutionFunctionSet for SynthCf {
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
        fn weight_taps<'s>(
            &'s self,
            _key: CfKey,
            _hold: &'s mut CellHold,
        ) -> Option<TapLayout<'s>> {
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
            self.symmetry
        }
    }

    #[derive(Clone, Copy, Default)]
    struct StageStats {
        prepare_s: f64,
        wait_s: f64,
        gpu_work_s: f64,
        gpu_fold_s: f64,
    }

    #[derive(Default)]
    struct StatsCapture(Arc<Mutex<StageStats>>);

    impl tracing::Subscriber for StatsCapture {
        fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
            meta.target() == METAL_STAGE_TIMING
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() != METAL_STAGE_TIMING {
                return;
            }
            struct V<'a>(&'a Mutex<StageStats>);
            impl tracing::field::Visit for V<'_> {
                fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
                    let mut s = self.0.lock().unwrap();
                    match field.name() {
                        "prepare_seconds" => s.prepare_s += value,
                        "wait_seconds" => s.wait_s += value,
                        "gpu_work_seconds" => s.gpu_work_s += value,
                        "gpu_fold_seconds" => s.gpu_fold_s += value,
                        _ => {}
                    }
                }
                fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
            }
            let mut v = V(&self.0);
            event.record(&mut v);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn stokes_i_routing() -> PolarizationRouting {
        PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .unwrap()
    }

    fn make_op(side: usize, cf: SynthCf, terms: u32) -> MeasurementOperator {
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
                terms,
                reference_hz: 1.0e9,
            }
        };
        MeasurementOperator::new(
            geometry,
            basis,
            stokes_i_routing(),
            Box::new(cf),
            GridPrecision::F32,
        )
    }

    fn make_sparse_model(op: &MeasurementOperator, terms: usize) -> ModelImages {
        let [nx, ny] = op.geometry().grid_shape();
        let pts = [
            (nx / 2, ny / 2, 1.2_f32),
            (nx / 2 - 23, ny / 2 + 19, 0.7_f32),
            (nx / 3, ny / 3, 0.5_f32),
            (2 * nx / 3, ny / 4, 0.4_f32),
        ];
        let mut planes = Vec::with_capacity(terms);
        for t in 0..terms {
            let mut img = Array2::<f32>::zeros((ny, nx));
            for &(x, y, amp) in &pts {
                img[[y, x]] = amp * if t == 0 { 1.0 } else { -0.3 };
            }
            planes.push(img);
        }
        ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images: planes }],
        }
    }

    fn grid_nrms(actual: &[Complex32], expected: &[Complex32]) -> f64 {
        let mut err_sq = 0.0_f64;
        let mut ref_sq = 0.0_f64;
        for (a, e) in actual.iter().zip(expected) {
            let dr = f64::from(a.re) - f64::from(e.re);
            let di = f64::from(a.im) - f64::from(e.im);
            err_sq += dr * dr + di * di;
            ref_sq += f64::from(e.re) * f64::from(e.re) + f64::from(e.im) * f64::from(e.im);
        }
        if ref_sq > 0.0 {
            (err_sq / ref_sq).sqrt()
        } else {
            err_sq.sqrt()
        }
    }

    #[derive(Clone, Copy)]
    enum OpMode {
        Mc1DataPsf,
        Mc2Residual,
        Mc6PredictAndGrid,
    }

    #[allow(clippy::too_many_arguments)]
    fn bench_one(
        op: &MeasurementOperator,
        kernels: &DeviceKernels,
        model: &casa_imaging_operator::PreparedModelGrids,
        samples: &SampleBuffer,
        cell_indices: &[u32],
        mode: OpMode,
        tuning: MetalTuning,
        acc: &mut casa_imaging_operator::GridAccumulator,
        native_out: Option<&casa_imaging_operator::DeviceNativeCells>,
        baseline: Option<&[Complex32]>,
    ) -> (f64, StageStats, f64) {
        let blk = samples.block();
        let mut run_once = |timed: bool| -> (f64, StageStats) {
            let captured = Arc::new(Mutex::new(StageStats::default()));
            let sub = StatsCapture(Arc::clone(&captured));
            let mut backend = MetalBackend::with_kernels(kernels, timed)
                .unwrap()
                .with_tuning(tuning);
            backend
                .reset_accumulators(std::slice::from_mut(acc))
                .unwrap();
            let t0 = Instant::now();
            tracing::subscriber::with_default(sub, || {
                match mode {
                    OpMode::Mc1DataPsf => {
                        backend
                            .apply_data_and_psf_parts(&[blk], op.cf(), acc, None)
                            .unwrap();
                    }
                    OpMode::Mc2Residual => {
                        backend
                            .apply_parts(
                                &[blk],
                                op.cf(),
                                Work::ResidualGrid {
                                    model,
                                    acc,
                                    residual_out: None,
                                },
                            )
                            .unwrap();
                    }
                    OpMode::Mc6PredictAndGrid => {
                        backend
                            .predict_and_grid_residual(
                                &[blk],
                                &[cell_indices],
                                op.cf(),
                                model,
                                acc,
                                native_out.expect("native_out for Mc6PredictAndGrid"),
                                None,
                            )
                            .unwrap();
                    }
                }
                backend.complete().unwrap();
                drop(backend);
            });
            (t0.elapsed().as_secs_f64() * 1e3, *captured.lock().unwrap())
        };
        for _ in 0..WARMUP {
            let _ = run_once(false);
        }
        let mut runs = Vec::with_capacity(ITERS);
        for _ in 0..ITERS {
            runs.push(run_once(true));
        }
        runs.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (wall_ms, stats) = runs[ITERS / 2];
        let nrms = baseline.map_or(0.0, |ref_cells| {
            grid_nrms(GridScalar::cells(acc.storage()), ref_cells)
        });
        (wall_ms, stats, nrms)
    }

    /// Generate high-contention VLA inner-UV ring samples: 70% concentrated in
    /// `[0.004, 0.055] * max_uv` across 24 tight inner tracks (small `w`) and
    /// 30% on outer arms up to `max_uv`.
    fn make_vla_inner_ring_samples(
        side: usize,
        count: usize,
        npol: usize,
        ngroups: u16,
        seed: u64,
    ) -> SampleBuffer {
        let mut rng = Rng::new(seed);
        let inc = 1e-4_f64;
        let cell_uv = 1.0 / (side as f64 * inc);
        let max_uv = (side as f64 * 0.43) * cell_uv;
        let mut buf = SampleBuffer::new(npol);
        for i in 0..count {
            let inner = (i % 10) < 7;
            let (frac, r_min, r_span, track_n) = if inner {
                (((i % 24) as f64 + 0.5) / 24.0, 0.004, 0.051, 24usize)
            } else {
                (((i % 48) as f64 + 0.5) / 48.0, 0.06, 0.94, 48usize)
            };
            let tr = i % track_n;
            let r = max_uv * (r_min + r_span * frac * frac);
            let ecc = 0.65 + 0.3 * ((tr % 5) as f64 / 4.0);
            let ha =
                (i / track_n) as f64 * (std::f64::consts::TAU / (count / track_n).max(1) as f64);
            let u = r * ha.cos() + rng.signed() * cell_uv * 1.5;
            let v = r * ecc * ha.sin() + rng.signed() * cell_uv * 1.5;
            let w_sign = if tr % 2 == 0 { 1.0 } else { -1.0 };
            let w = w_sign * (1.0 + frac * 100.0);
            let group = if ngroups == 1 {
                0
            } else if inner {
                let g_max = (ngroups / 4).max(1);
                ((rng.next_u64() % u64::from(g_max)) as u16).min(ngroups - 1)
            } else {
                let g = (frac * (usize::from(ngroups) - 1) as f64).round() as u16;
                g.min(ngroups - 1)
            };
            let spectral = rng.signed() as f32 * 0.25;
            let values: Vec<Complex32> = (0..npol)
                .map(|_| Complex32::new(rng.signed() as f32 * 2.0, rng.signed() as f32 * 2.0))
                .collect();
            let weights: Vec<f32> = (0..npol).map(|_| (rng.unit() as f32 + 0.2) * 1.5).collect();
            buf.push(
                Placement {
                    u,
                    v,
                    w,
                    phase: 0.0,
                    plane: 0,
                    spectral,
                    cf: CfKey::new(group, 0),
                    gradient: [0.0, 0.0],
                    prediction_w_positive: w > 0.0,
                },
                &values,
                &weights,
            );
        }
        buf
    }

    fn run_3c129_inner_ring_single_pass_ab() {
        let supports_98: Vec<u16> = (0..98)
            .map(|p| {
                let s = 9 + (p * 100) / 97;
                if s % 2 == 0 { (s + 1) as u16 } else { s as u16 }
            })
            .collect();
        let cf = SynthCf::new(
            SIDE_3C129,
            &supports_98,
            4,
            HermitianSymmetry::Even,
            false,
            0x3c129,
        );
        let op = make_op(SIDE_3C129, cf, 2);
        let layout =
            op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
        let model = op
            .prepare_model_half_plane(&make_sparse_model(&op, 2), ModelPrescale::Unit)
            .unwrap();
        let samples = make_vla_inner_ring_samples(SIDE_3C129, 524_288, 2, 98, 0x173);
        let cell_indices: Vec<u32> = (0..samples.len() as u32).collect();
        let native_out = MetalBackend::native_cells(samples.len() * 2).unwrap();
        let kernels = DeviceKernels::new(op.cf()).unwrap();
        let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();

        let base = MetalTuning {
            tile_dim: 0,
            tile_threshold_bytes: 32 * MIB,
            slc_wave_bytes: u64::MAX,
            fine_bucket_min_len: 4096,
            enable_cache_tap: false,
            enable_ilv28: false,
            enable_ilv46: false,
            enable_uint_addr: true,
            enable_svd_spheroidal: false,
            svd_min_cells: 0,
        };
        let configs = vec![
            ("untiled_ilv46=0", base),
            (
                "t256_w5",
                MetalTuning {
                    tile_dim: 256,
                    slc_wave_bytes: 5 * MIB,
                    ..base
                },
            ),
            (
                "t256_wMAX",
                MetalTuning {
                    tile_dim: 256,
                    ..base
                },
            ),
            (
                "t384_wMAX",
                MetalTuning {
                    tile_dim: 384,
                    ..base
                },
            ),
            (
                "t512_wMAX",
                MetalTuning {
                    tile_dim: 512,
                    ..base
                },
            ),
            (
                "t1024_wMAX",
                MetalTuning {
                    tile_dim: 1024,
                    ..base
                },
            ),
        ];

        println!(
            "\n=== 3c129_inner_ring_524k (ilv46=0, single-pass FC_TILED, tile_shape={:?}) ===",
            layout.tile().shape
        );
        for (mname, mode) in [
            ("MC1_SpreadDataPsf", OpMode::Mc1DataPsf),
            ("MC2_Residual_1pass", OpMode::Mc2Residual),
            ("MC6_PredictAndGrid", OpMode::Mc6PredictAndGrid),
        ] {
            println!("  -- {mname} --");
            println!(
                "  {:<18} {:>9} {:>9} {:>9} {:>9} {:>10}",
                "config", "wall_ms", "gpu_ms", "prep_ms", "fold_ms", "nrms"
            );
            let mut baseline = None;
            for &(cname, tuning) in &configs {
                let (wall, st, nrms) = bench_one(
                    &op,
                    &kernels,
                    &model,
                    &samples,
                    &cell_indices,
                    mode,
                    tuning,
                    &mut acc,
                    Some(&native_out),
                    baseline.as_deref(),
                );
                if baseline.is_none() {
                    baseline = Some(GridScalar::cells(acc.storage()).to_vec());
                }
                println!(
                    "  {:<18} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>10.2e}",
                    cname,
                    wall,
                    st.gpu_work_s * 1e3,
                    st.prepare_s * 1e3,
                    st.gpu_fold_s * 1e3,
                    nrms
                );
            }
        }
    }

    fn run_3c75_svd22_ab() {
        let routing = PolarizationRouting::compile(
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
        .unwrap();
        for (side, half_plane) in [(576usize, true), (576usize, false), (960usize, false)] {
            let geometry = GridGeometry::new(
                ImageExtent {
                    shape: [side, side],
                    increment_rad: [-1e-4, 1e-4],
                    reference_pixel: [side / 2, side / 2],
                },
                GridPadding::None,
            )
            .unwrap();
            let cf = casa_imaging_operator::Spheroidal::new(&geometry, &routing);
            let op = MeasurementOperator::new(
                geometry,
                Basis::Taylor {
                    terms: 2,
                    reference_hz: 1.0e9,
                },
                routing.clone(),
                Box::new(cf),
                GridPrecision::F32,
            );
            let layout_dp = if half_plane {
                op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF)
            } else {
                op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF)
            };
            let layout_d = if half_plane {
                op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA)
            } else {
                op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA)
            };
            let model_img = ModelImages {
                first_plane: 0,
                planes: vec![ModelPlane {
                    images: (0..8)
                        .map(|k| {
                            Array2::from_shape_fn((side, side), |(y, x)| {
                                if x == side / 2 && y == side / 2 {
                                    (k + 1) as f32 * 0.5
                                } else {
                                    0.0
                                }
                            })
                        })
                        .collect(),
                }],
            };
            let model = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
            let samples = make_vla_inner_ring_samples(side, 262_144, 4, 1, 0x3c75);
            let cell_indices: Vec<u32> = (0..samples.len() as u32).collect();
            let native_out = MetalBackend::native_cells(samples.len() * 4).unwrap();
            let kernels = DeviceKernels::new(op.cf()).unwrap();
            let mut acc_dp = MetalBackend::accumulator(layout_dp).unwrap();
            let mut acc_d = MetalBackend::accumulator(layout_d).unwrap();
            let off_svd = MetalTuning {
                enable_svd_spheroidal: false,
                ..MetalTuning::default()
            };
            let on_svd = MetalTuning {
                enable_svd_spheroidal: true,
                ..MetalTuning::default()
            };
            println!(
                "\n=== 3c75_svd22_ab side={side} hp={half_plane} (gpols=4, terms=2+3/2, 262K inner-ring) ==="
            );
            let (w_on, st_on, _) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                &[],
                OpMode::Mc1DataPsf,
                on_svd,
                &mut acc_dp,
                None,
                None,
            );
            let ref_dp = GridScalar::cells(acc_dp.storage()).to_vec();
            let (w_off, st_off, nrms_dp) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                &[],
                OpMode::Mc1DataPsf,
                off_svd,
                &mut acc_dp,
                None,
                Some(&ref_dp),
            );
            println!(
                "  {:<18} svd22=1: wall={:>6.2}ms gpu={:>6.2}ms | svd22=0: wall={:>6.2}ms gpu={:>6.2}ms (ratio={:.3}x, nrms={:.2e})",
                "MC1_SpreadDataPsf",
                w_on,
                st_on.gpu_work_s * 1e3,
                w_off,
                st_off.gpu_work_s * 1e3,
                st_off.gpu_work_s / st_on.gpu_work_s.max(1e-9),
                nrms_dp
            );
            // Measure cold pre_convolve once via fresh model clone before warm MC2/MC9 timings.
            let model_cold = op.prepare_model(&model_img, ModelPrescale::Unit).unwrap();
            let cold_stats = Arc::new(Mutex::new(StageStats::default()));
            let cold_sub = StatsCapture(Arc::clone(&cold_stats));
            tracing::subscriber::with_default(cold_sub, || {
                let mut m_cold = MetalBackend::with_kernels(&kernels, true)
                    .unwrap()
                    .with_tuning(on_svd);
                m_cold
                    .apply_parts(
                        &[samples.block()],
                        op.cf(),
                        Work::ResidualGrid {
                            model: &model_cold,
                            acc: &mut acc_d,
                            residual_out: None,
                        },
                    )
                    .unwrap();
                m_cold.complete().unwrap();
                drop(m_cold);
            });
            let cold_gpu_ms = cold_stats.lock().unwrap().gpu_work_s * 1e3;
            for (mname, mode) in [
                ("MC2_Residual", OpMode::Mc2Residual),
                ("MC9_PredictAndGrid", OpMode::Mc6PredictAndGrid),
            ] {
                let (w_on, st_on, _) = bench_one(
                    &op,
                    &kernels,
                    &model,
                    &samples,
                    &cell_indices,
                    mode,
                    on_svd,
                    &mut acc_d,
                    Some(&native_out),
                    None,
                );
                let ref_cells = GridScalar::cells(acc_d.storage()).to_vec();
                let (w_off, st_off, nrms) = bench_one(
                    &op,
                    &kernels,
                    &model,
                    &samples,
                    &cell_indices,
                    mode,
                    off_svd,
                    &mut acc_d,
                    Some(&native_out),
                    Some(&ref_cells),
                );
                println!(
                    "  {:<18} svd22=1: wall={:>6.2}ms gpu={:>6.2}ms (cold_w_preconv={:>6.2}ms) | svd22=0: wall={:>6.2}ms gpu={:>6.2}ms (ratio={:.3}x, nrms={:.2e})",
                    mname,
                    w_on,
                    st_on.gpu_work_s * 1e3,
                    cold_gpu_ms,
                    w_off,
                    st_off.gpu_work_s * 1e3,
                    st_off.gpu_work_s / st_on.gpu_work_s.max(1e-9),
                    nrms
                );
            }
        }
    }

    pub fn main() {
        run_3c129_inner_ring_single_pass_ab();
        run_3c75_svd22_ab();
    }
}

#[cfg(all(target_os = "macos", not(coverage)))]
fn main() {
    mac::main();
}

#[cfg(not(all(target_os = "macos", not(coverage))))]
fn main() {}
