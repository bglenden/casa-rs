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
    const SIDE_MOSAIC: usize = 616;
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

    fn make_samples(
        side: usize,
        count: usize,
        ngroups: u16,
        ramped: bool,
        radial_pow: f64,
        w_pow: f64,
        seed: u64,
    ) -> SampleBuffer {
        let mut rng = Rng::new(seed);
        let inc = 1e-4_f64;
        let cell_uv = 1.0 / (side as f64 * inc);
        let max_uv = (side as f64 * 0.43) * cell_uv;
        let mut buf = SampleBuffer::new(2);
        let tracks = 128usize;
        let mut track_r = Vec::with_capacity(tracks);
        let mut track_ecc = Vec::with_capacity(tracks);
        let mut track_w = Vec::with_capacity(tracks);
        for i in 0..tracks {
            let frac = (i as f64 + 0.5) / tracks as f64;
            let r = max_uv * (0.015 + 0.985 * frac.powf(radial_pow));
            let ecc = 0.6 + 0.35 * ((i % 7) as f64 / 6.0);
            let w_sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let g = (frac.powf(w_pow) * (usize::from(ngroups) - 1) as f64)
                .round()
                .clamp(0.0, (usize::from(ngroups) - 1) as f64) as u16;
            track_r.push(r);
            track_ecc.push(ecc);
            track_w.push((w_sign * (1.0 + frac * 100.0), g));
        }
        for i in 0..count {
            let tr = i % tracks;
            let ha = (i / tracks) as f64 * (std::f64::consts::TAU / (count / tracks).max(1) as f64);
            let u = track_r[tr] * ha.cos() + rng.signed() * cell_uv * 2.0;
            let v = track_r[tr] * track_ecc[tr] * ha.sin() + rng.signed() * cell_uv * 2.0;
            let (w, g_base) = track_w[tr];
            let group = if ngroups == 1 {
                0
            } else if ramped {
                (i % usize::from(ngroups)) as u16
            } else {
                let jitter = (rng.next_u64() % 5) as i32 - 2;
                (i32::from(g_base) + jitter).clamp(0, i32::from(ngroups) - 1) as u16
            };
            let spectral = rng.signed() as f32 * 0.25;
            let gradient = if ramped {
                [rng.signed() as f32 * 0.12, rng.signed() as f32 * 0.12]
            } else {
                [0.0, 0.0]
            };
            let values = [
                Complex32::new(rng.signed() as f32 * 2.0, rng.signed() as f32 * 2.0),
                Complex32::new(rng.signed() as f32 * 2.0, rng.signed() as f32 * 2.0),
            ];
            let weights = [
                (rng.unit() as f32 + 0.2) * 1.5,
                (rng.unit() as f32 + 0.2) * 1.5,
            ];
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
        }
        buf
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
        Mc6ResidualOut,
    }

    #[allow(clippy::too_many_arguments)]
    fn bench_one(
        op: &MeasurementOperator,
        kernels: &DeviceKernels,
        model: &casa_imaging_operator::PreparedModelGrids,
        samples: &SampleBuffer,
        mode: OpMode,
        tuning: MetalTuning,
        acc: &mut casa_imaging_operator::GridAccumulator,
        out_buf: &mut [Complex32],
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
                    OpMode::Mc6ResidualOut => {
                        backend
                            .apply_parts(
                                &[blk],
                                op.cf(),
                                Work::ResidualGrid {
                                    model,
                                    acc,
                                    residual_out: Some(&mut *out_buf),
                                },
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

    fn all_off() -> MetalTuning {
        MetalTuning {
            tile_dim: 0,
            tile_threshold_bytes: u64::MAX,
            slc_wave_bytes: 5 * MIB,
            fine_bucket_min_len: usize::MAX,
            enable_cache_tap: false,
            enable_ilv46: false,
            enable_uint_addr: false,
        }
    }

    fn run_3c129_skew() {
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
        // Realistic inner-UV / small-w distribution matching `147/154_3c129` (~60 ms/65K).
        for (label, radial_pow, w_pow) in [
            ("3c129_tight_core_r4_w4.5", 4.0, 4.5),
            ("3c129_med_r2.8_w3.5", 2.8, 3.5),
        ] {
            let samples = make_samples(SIDE_3C129, 200_000, 98, false, radial_pow, w_pow, 0x154);
            let kernels = DeviceKernels::new(op.cf()).unwrap();
            let mut acc = MetalBackend::accumulator(layout.clone()).unwrap();
            let mut out_buf = vec![Complex32::default(); samples.len() * 2];

            let off = all_off();
            let ui = MetalTuning {
                enable_uint_addr: true,
                enable_ilv46: true,
                ..off
            };
            let uif4 = MetalTuning {
                fine_bucket_min_len: 4096,
                ..ui
            };
            let configs = vec![
                ("(a) all_off", off),
                ("(c) +uint+ilv46", ui),
                ("(d) +fine4096", uif4),
                (
                    "t256_w5",
                    MetalTuning {
                        tile_dim: 256,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 5 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t256_w8",
                    MetalTuning {
                        tile_dim: 256,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 8 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t256_w16",
                    MetalTuning {
                        tile_dim: 256,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 16 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t256_w32",
                    MetalTuning {
                        tile_dim: 256,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 32 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t256_wMAX",
                    MetalTuning {
                        tile_dim: 256,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: u64::MAX,
                        ..uif4
                    },
                ),
                (
                    "t384_w16",
                    MetalTuning {
                        tile_dim: 384,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 16 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t512_w16",
                    MetalTuning {
                        tile_dim: 512,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: 16 * MIB,
                        ..uif4
                    },
                ),
                (
                    "t512_wMAX",
                    MetalTuning {
                        tile_dim: 512,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: u64::MAX,
                        ..uif4
                    },
                ),
                (
                    "t1024_wMAX",
                    MetalTuning {
                        tile_dim: 1024,
                        tile_threshold_bytes: 32 * MIB,
                        slc_wave_bytes: u64::MAX,
                        ..uif4
                    },
                ),
                (
                    "ct2k_untiled",
                    MetalTuning {
                        enable_cache_tap: true,
                        ..uif4
                    },
                ),
            ];

            println!("\n=== {label} (tile_shape={:?}) ===", layout.tile().shape);
            for (mname, mode) in [
                ("MC1_SpreadDataPsf", OpMode::Mc1DataPsf),
                ("MC2_Residual", OpMode::Mc2Residual),
                ("MC6_ResidualOut", OpMode::Mc6ResidualOut),
            ] {
                println!("  -- {mname} --");
                println!(
                    "  {:<16} {:>9} {:>9} {:>9} {:>9} {:>10}",
                    "config", "wall_ms", "gpu_ms", "prep_ms", "fold_ms", "nrms"
                );
                let mut baseline = None;
                for &(cname, tuning) in &configs {
                    let (wall, st, nrms) = bench_one(
                        &op,
                        &kernels,
                        &model,
                        &samples,
                        mode,
                        tuning,
                        &mut acc,
                        &mut out_buf,
                        baseline.as_deref(),
                    );
                    if baseline.is_none() {
                        baseline = Some(GridScalar::cells(acc.storage()).to_vec());
                    }
                    println!(
                        "  {:<16} {:>9.2} {:>9.2} {:>9.2} {:>9.2} {:>10.2e}",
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
    }

    fn run_cache_tap_sweep() {
        println!(
            "\n=== cache_tap_sweep_cold_mosaic (616^2, nterms=1, ramped=true, os=10, 16 groups, 100K) ==="
        );
        println!(
            "  {:>4} {:>8} {:>9} {:>9} {:>9} {:>8}",
            "sup", "tap_KB", "no_ct_ms", "ct_ms", "ratio", "nrms"
        );
        let off = all_off();
        for sup in [11u16, 15, 19, 25, 31, 33, 45, 47, 63] {
            // 16 distinct fields with oversampling=10 (`fine_rows=11`, 121 tiles/field for smaller sups; os=4 for >=31 to keep RAM light).
            let os = if sup <= 25 { 10 } else { 4 };
            let groups = if sup <= 25 { 16 } else { 8 };
            let cf = SynthCf::new(
                SIDE_MOSAIC,
                &vec![sup; groups],
                os,
                HermitianSymmetry::None,
                true,
                0x148 + u64::from(sup),
            );
            let op = make_op(SIDE_MOSAIC, cf, 1);
            let layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
            let model = op
                .prepare_model(&make_sparse_model(&op, 1), ModelPrescale::Unit)
                .unwrap();
            let samples = make_samples(SIDE_MOSAIC, 100_000, groups as u16, true, 1.5, 1.0, 0x148);
            let kernels = DeviceKernels::new(op.cf()).unwrap();
            let mut acc = MetalBackend::accumulator(layout).unwrap();
            let mut out_buf = vec![Complex32::default(); samples.len() * 2];
            let no_ct = MetalTuning {
                enable_uint_addr: true,
                enable_cache_tap: false,
                ..off
            };
            let with_ct = MetalTuning {
                enable_uint_addr: true,
                enable_cache_tap: true,
                ..off
            };
            let (no_ms, _, _) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                OpMode::Mc2Residual,
                no_ct,
                &mut acc,
                &mut out_buf,
                None,
            );
            let base = GridScalar::cells(acc.storage()).to_vec();
            let (ct_ms, _, nrms) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                OpMode::Mc2Residual,
                with_ct,
                &mut acc,
                &mut out_buf,
                Some(&base),
            );
            let tap_kb =
                ((usize::from(sup) * usize::from(sup)).next_multiple_of(2) * 8) as f64 / 1024.0;
            println!(
                "  {:>4} {:>8.1} {:>9.2} {:>9.2} {:>8.3}x {:>8.2e}",
                sup,
                tap_kb,
                no_ms,
                ct_ms,
                ct_ms / no_ms,
                nrms
            );
        }

        println!(
            "\n=== cache_tap_sweep_3c129_mc6 (5832^2 hp, nterms=2, ramped=false, os=4, 50K) ==="
        );
        println!(
            "  {:>4} {:>8} {:>9} {:>9} {:>9} {:>8}",
            "sup", "tap_KB", "no_ct_ms", "ct_ms", "ratio", "nrms"
        );
        for sup in [15u16, 25, 31, 33, 45, 47, 63] {
            let cf = SynthCf::new(
                SIDE_3C129,
                &[sup],
                4,
                HermitianSymmetry::Even,
                false,
                0x63 + u64::from(sup),
            );
            let op = make_op(SIDE_3C129, cf, 2);
            let layout =
                op.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
            let model = op
                .prepare_model_half_plane(&make_sparse_model(&op, 2), ModelPrescale::Unit)
                .unwrap();
            let samples = make_samples(SIDE_3C129, 50_000, 1, false, 2.8, 1.0, 0x63);
            let kernels = DeviceKernels::new(op.cf()).unwrap();
            let mut acc = MetalBackend::accumulator(layout).unwrap();
            let mut out_buf = vec![Complex32::default(); samples.len() * 2];
            let no_ct = MetalTuning {
                enable_uint_addr: true,
                enable_ilv46: true,
                fine_bucket_min_len: 4096,
                enable_cache_tap: false,
                ..off
            };
            let with_ct = MetalTuning {
                enable_cache_tap: true,
                ..no_ct
            };
            let (no_ms, _, _) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                OpMode::Mc6ResidualOut,
                no_ct,
                &mut acc,
                &mut out_buf,
                None,
            );
            let base = GridScalar::cells(acc.storage()).to_vec();
            let (ct_ms, _, nrms) = bench_one(
                &op,
                &kernels,
                &model,
                &samples,
                OpMode::Mc6ResidualOut,
                with_ct,
                &mut acc,
                &mut out_buf,
                Some(&base),
            );
            let tap_kb =
                ((usize::from(sup) * usize::from(sup)).next_multiple_of(2) * 8) as f64 / 1024.0;
            println!(
                "  {:>4} {:>8.1} {:>9.2} {:>9.2} {:>8.3}x {:>8.2e}",
                sup,
                tap_kb,
                no_ms,
                ct_ms,
                ct_ms / no_ms,
                nrms
            );
        }
    }

    pub fn main() {
        run_3c129_skew();
        run_cache_tap_sweep();
    }
}

#[cfg(all(target_os = "macos", not(coverage)))]
fn main() {
    mac::main();
}

#[cfg(not(all(target_os = "macos", not(coverage))))]
fn main() {}
