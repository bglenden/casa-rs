// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parity and hit-rate laws for `DirectRingFiller` wiring on single-owner
//! eligible Metal waves vs the `SampleBuffer` fallback path.

use std::sync::{Arc, Mutex};

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    AiryDish, Basis, GridGeometry, GridPadding, GridPrecision, ImageExtent, MeasurementOperator,
    ModeSet, ModelImages, ModelPlane, MosaicPb, MosaicRules, MosaicWindow, NormalImages,
    PaddingFactor, PlaneRange, PolarizationRouting, SpectralAxis, SpectralKernel,
    SpectralResampler, Spheroidal, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockShape, BoundedSource, CHUNK_PLACEMENTS, Cancel, DevicePassCache,
    DomainProjection, MajorCyclePass, MetalSvdAdmission, NativeBlock, NativeRowHeader, Partition,
    PassDomain, PassError, PassSummary, Residency, RowAddress, SampleContent, SourceError,
    VisibilitySink, WaveDemand, WeightCache, WorkerTeam, run_major_cycle_with_device,
};
use ndarray::Array2;
use num_complex::Complex32;

use super::fixture::{
    CHANNELS, IMAGE, Rng, Rows, Run, SPEED_OF_LIGHT, WIDTH_HZ, context, operator, try_run_on,
    window_of, worst_relative,
};

const DIRECT_FILL_TOLERANCE: f64 = 1.0e-6;

#[derive(Clone, Debug, PartialEq, Eq)]
struct DirectFillEvent {
    direct_fill_samples: u64,
    sample_buffer_samples: u64,
    direct_fill_slices: u64,
    skip_reason: String,
}

#[derive(Default, Clone)]
struct DirectFillLog(Arc<Mutex<Vec<DirectFillEvent>>>);

#[derive(Default)]
struct DirectFillVisitor {
    is_target: bool,
    direct_fill_samples: Option<u64>,
    sample_buffer_samples: Option<u64>,
    direct_fill_slices: Option<u64>,
    skip_reason: Option<String>,
}

impl tracing::field::Visit for DirectFillVisitor {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        match field.name() {
            "direct_fill_samples" => self.direct_fill_samples = Some(value),
            "sample_buffer_samples" => self.sample_buffer_samples = Some(value),
            "direct_fill_slices" => self.direct_fill_slices = Some(value),
            _ => {}
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "direct_fill_skip_reason" {
            self.skip_reason = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" && format!("{value:?}").contains("direct fill wave counts") {
            self.is_target = true;
        }
    }
}

impl tracing::Subscriber for DirectFillLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = DirectFillVisitor::default();
        event.record(&mut visitor);
        if visitor.is_target {
            self.0.lock().expect("log lock").push(DirectFillEvent {
                direct_fill_samples: visitor.direct_fill_samples.unwrap_or(0),
                sample_buffer_samples: visitor.sample_buffer_samples.unwrap_or(0),
                direct_fill_slices: visitor.direct_fill_slices.unwrap_or(0),
                skip_reason: visitor.skip_reason.unwrap_or_default(),
            });
        }
    }

    fn enter(&self, _: &tracing::Id) {}

    fn exit(&self, _: &tracing::Id) {}
}

fn capture_direct_fill<T>(body: impl FnOnce() -> T) -> (T, Vec<DirectFillEvent>) {
    let log = DirectFillLog::default();
    let result = tracing::subscriber::with_default(log.clone(), body);
    let events = log.0.lock().expect("log lock").clone();
    (result, events)
}

fn available() -> bool {
    let ok = casa_imaging_metal::available();
    if !ok {
        eprintln!("skipped: no Metal device");
    }
    ok
}

fn max_rel_sumwt_and_images(actual: &NormalImages, expected: &NormalImages) -> (f64, f64) {
    assert_eq!(actual.planes.len(), expected.planes.len());
    let mut worst_sw = 0.0_f64;
    for (ap, ep) in actual.planes.iter().zip(&expected.planes) {
        assert_eq!(ap.sumwt.len(), ep.sumwt.len());
        for (a, e) in ap.sumwt.iter().zip(&ep.sumwt) {
            let scale = e.abs().max(1.0);
            worst_sw = worst_sw.max((a - e).abs() / scale);
        }
    }
    (worst_sw, worst_relative(actual, expected))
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
    .expect("iquv routing")
}

struct QuadPolRows {
    rows: Vec<QuadRow>,
    frequencies: Vec<f64>,
    channels: Vec<u32>,
    block_rows: usize,
    next: usize,
    restricted: Vec<bool>,
}

struct QuadRow {
    uvw_m: [f64; 3],
    phase_shift_m: f64,
    values: Vec<Complex32>,
    weights: Vec<f32>,
    flags: Vec<bool>,
    row_flag: bool,
}

impl QuadPolRows {
    fn random(count: usize, seed: u64, geometry: &GridGeometry, frequencies: Vec<f64>) -> Self {
        let mut rng = Rng(seed);
        let [nx, ny] = geometry.grid_shape();
        let [sx, sy] = geometry.scale();
        let top_hz = frequencies.iter().fold(0.0_f64, |m, &f| m.max(f));
        let cells = frequencies.len() * 4;
        let channels = (0..frequencies.len() as u32).collect();
        let rows = (0..count)
            .map(|i| {
                let u = rng.signed() * 0.38 * nx as f64 / sx.abs() * SPEED_OF_LIGHT / top_hz;
                let v = rng.signed() * 0.38 * ny as f64 / sy.abs() * SPEED_OF_LIGHT / top_hz;
                let w = rng.signed() * 20.0;
                let weight = (0.5 + rng.unit()) as f32;
                let mut row = QuadRow {
                    uvw_m: [u, v, w],
                    phase_shift_m: rng.signed() * 0.04,
                    values: (0..cells)
                        .map(|_| Complex32::new(rng.signed() as f32, rng.signed() as f32))
                        .collect(),
                    weights: vec![weight; cells],
                    flags: (0..cells).map(|_| rng.unit() < 0.05).collect(),
                    row_flag: i % 53 == 11,
                };
                if i % 67 == 7 {
                    // Off-grid row exercising the `whole == false` skip path.
                    row.uvw_m = [1.0e6, 1.0e6, 0.0];
                }
                row
            })
            .collect();
        Self {
            rows,
            frequencies,
            channels,
            block_rows: 48,
            next: 0,
            restricted: Vec::new(),
        }
    }
}

impl BoundedSource for QuadPolRows {
    fn begin(
        &mut self,
        _: PlaneRange,
        restrict: bool,
        _: SampleContent,
    ) -> Result<(), SourceError> {
        self.next = 0;
        self.restricted.push(restrict);
        Ok(())
    }

    fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
        if self.next >= self.rows.len() {
            return Ok(false);
        }
        let end = (self.next + self.block_rows).min(self.rows.len());
        block.reset(1, &self.channels, &[0, 1, 2, 3]);
        for idx in self.next..end {
            let row = &self.rows[idx];
            let mut ctx = context(idx);
            ctx.time_s = idx as f64;
            let header = NativeRowHeader {
                selection_centres_hz: Some([self.frequencies[0], self.frequencies[1]]),
                row_flag: row.row_flag,
                context: ctx,
                field_row: idx as u64,
                address: RowAddress::UNADDRESSED,
            };
            let proj = [DomainProjection {
                row_flag: false,
                uvw_m: row.uvw_m,
                phase_shift_m: row.phase_shift_m,
                pointing_offset_rad: [0.0; 2],
            }];
            block.push_row(
                header,
                &proj,
                &self.frequencies,
                &row.values,
                &row.weights,
                &row.flags,
            );
        }
        self.next = end;
        Ok(true)
    }

    fn maximum_block(&self) -> BlockShape {
        BlockShape {
            rows: self.block_rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(self.frequencies.len()),
            correlations: 4,
            domains: 1,
        }
    }
}

fn quad_model(image: usize, planes: usize, seed: u64) -> ModelImages {
    let mut rng = Rng(seed);
    ModelImages {
        first_plane: 0,
        planes: (0..planes)
            .map(|_| ModelPlane {
                images: (0..4)
                    .map(|_| {
                        let mut grid = Array2::<f32>::zeros((image, image));
                        for _ in 0..8 {
                            let y = 8 + (rng.unit() * (image - 16) as f64) as usize;
                            let x = 8 + (rng.unit() * (image - 16) as f64) as usize;
                            grid[[y, x]] = rng.signed() as f32 * 0.5;
                        }
                        grid
                    })
                    .collect(),
            })
            .collect(),
    }
}

#[test]
fn direct_fill_uniform_data_psf_and_residual_match_sample_buffer() {
    if !available() {
        return;
    }
    // Use a >= 16 MiB Stokes IQUV accumulator below `SVD22_MIN_CELLS`
    // (padded 432x432x4x1x3x8 = 17.1 MiB, 432^2 = 186,624 < 480^2) so
    // `DirectRingFiller` vs `SampleBuffer` compares at exact 1e-6 parity
    // without mixing `svd22` tile layouts across 1 vs 2 owners.
    let image = 360usize;
    let planes = 3u32;
    let step_hz = 1.0e6;
    let freqs: Vec<f64> = (0..CHANNELS).map(|c| 1.0e9 + c as f64 * step_hz).collect();
    let axis = SpectralAxis::new(1.0e9 + 0.5 * step_hz, 2.0 * step_hz, planes).expect("axis");
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Nearest);
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [image, image],
            increment_rad: [-2.0e-5, 2.0e-5],
            reference_pixel: [image / 2, image / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    let routing = stokes_iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let op = MeasurementOperator::new(
        geom,
        resampler.basis(),
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let model = quad_model(image, planes as usize, 211);
    let prepare = |_: usize, plane_range: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&op, &model, plane_range))
    };
    let mut rows = QuadPolRows::random(120, 223, op.geometry(), freqs);
    let team = WorkerTeam::new(4).expect("team");
    let weighting = WeightingGeneration::Natural { taper: None };

    for (label, modes, with_model) in [
        ("data_psf", ModeSet::DATA_PSF, false),
        ("data_only", ModeSet::DATA, false),
        ("psf_only", ModeSet::PSF, false),
        ("residual", ModeSet::DATA, true),
    ] {
        let mut run_pass = |owners: usize, use_cache: bool| {
            let domain = PassDomain {
                operator: &op,
                resampler: &resampler,
                partition: Partition::Planes { owners },
            };
            let cache = use_cache.then(|| WeightCache::new(rows.rows.len() * CHANNELS));
            let mut metal_cache = DevicePassCache::new();
            let pass = MajorCyclePass {
                domains: std::slice::from_ref(&domain),
                weighting: &weighting,
                modes,
                refill_scalar_sum_weight: false,
                model: with_model.then_some(&prepare as &_),
                residency: Residency::All,
                native_spacing_hz: WIDTH_HZ,
                backend: BackendChoice::Metal,
                metal_stage_timing: false,
                metal_svd: MetalSvdAdmission::None,
                weights: cache.as_ref(),
                cube_weights: None,
                chunk_placements: CHUNK_PLACEMENTS,
                chunk_sets: 1,
            };
            let mut images = Vec::new();
            let (summary, events) = capture_direct_fill(|| {
                run_major_cycle_with_device(
                    &pass,
                    &mut rows,
                    &team,
                    &Cancel::new(),
                    &mut |_, img| {
                        images.push(img);
                        Ok(())
                    },
                    None,
                    Some(&casa_imaging_metal::MetalDriver),
                    Some(&mut metal_cache),
                )
                .expect("pass")
            });
            (images, summary, events)
        };

        let (dir_img, dir_sum, dir_ev) = run_pass(1, true);
        let (buf_img, buf_sum, buf_ev) = run_pass(2, false);
        assert_eq!(dir_ev.len(), 1, "{label}: one direct fill log per wave");
        assert!(
            dir_ev[0].direct_fill_samples > 0
                && dir_ev[0].sample_buffer_samples == 0
                && dir_ev[0].direct_fill_slices > 0
                && dir_ev[0].skip_reason == "none",
            "{label}: unexpected direct fill counters: {:?}",
            dir_ev[0]
        );
        assert_eq!(buf_ev.len(), 1);
        assert_eq!(buf_ev[0].direct_fill_samples, 0);
        assert_eq!(buf_ev[0].sample_buffer_samples, buf_sum.samples);
        assert_eq!(buf_ev[0].skip_reason, "multi_owner");
        assert_eq!(dir_sum.samples, buf_sum.samples, "{label}: samples");

        let (worst_sw, worst_img) = max_rel_sumwt_and_images(&dir_img[0], &buf_img[0]);
        assert!(
            worst_sw <= DIRECT_FILL_TOLERANCE && worst_img <= DIRECT_FILL_TOLERANCE,
            "{label}: sumwt={worst_sw:.3e} img={worst_img:.3e}"
        );
    }

    // `predictions: false` sink still runs through direct fill cleanly.
    let domain = PassDomain {
        operator: &op,
        resampler: &resampler,
        partition: Partition::regions(&op, 1),
    };
    let mut saw_rows = 0_usize;
    let mut write = |block: &NativeBlock, preds: &[Complex32]| {
        assert!(preds.is_empty());
        saw_rows += block.len();
        Ok::<_, SourceError>(())
    };
    let mut sink = VisibilitySink {
        predictions: false,
        write: &mut write,
    };
    let pass = MajorCyclePass {
        domains: std::slice::from_ref(&domain),
        weighting: &weighting,
        modes: ModeSet::DATA_PSF,
        refill_scalar_sum_weight: false,
        model: None,
        residency: Residency::All,
        native_spacing_hz: WIDTH_HZ,
        backend: BackendChoice::Metal,
        metal_stage_timing: false,
        metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: None,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
    };
    let (_, sink_ev) = capture_direct_fill(|| {
        run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, _| Ok(()),
            Some(&mut sink),
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("sink pass")
    });
    assert_eq!(saw_rows, rows.rows.len());
    assert_eq!(sink_ev[0].skip_reason, "none");
    assert!(sink_ev[0].direct_fill_samples > 0);
}

#[test]
fn direct_fill_linear_cube_residual_3c75_60_shape_matches_sample_buffer() {
    if !available() {
        return;
    }
    let planes = 8usize;
    let step_hz = 1.0e5;
    let channels = 36usize;
    let freqs: Vec<f64> = (0..channels).map(|c| 1.0e9 + c as f64 * step_hz).collect();
    let axis =
        SpectralAxis::new(1.0e9 + 3.0 * step_hz, 4.0 * step_hz, planes as u32).expect("axis");
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-2.0e-5, 2.0e-5],
            reference_pixel: [32, 32],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    let routing = stokes_iquv_routing();
    let cf = Spheroidal::new(&geom, &routing);
    let op = MeasurementOperator::new(
        geom,
        resampler.basis(),
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let model = quad_model(64, planes, 307);
    let prepare =
        |_: usize, p: PlaneRange| -> Result<_, PassError> { Ok(window_of(&op, &model, p)) };
    let mut rows = QuadPolRows::random(180, 311, op.geometry(), freqs);
    let team = WorkerTeam::new(4).expect("team");
    let weighting = WeightingGeneration::Natural { taper: None };

    for residency in [Residency::All, Residency::Waves { planes_per_wave: 4 }] {
        let mut run_pass = |owners: usize| {
            let domain = PassDomain {
                operator: &op,
                resampler: &resampler,
                partition: Partition::Planes { owners },
            };
            rows.restricted.clear();
            let mut metal_cache = DevicePassCache::new();
            let pass = MajorCyclePass {
                domains: std::slice::from_ref(&domain),
                weighting: &weighting,
                modes: ModeSet::DATA,
                refill_scalar_sum_weight: false,
                model: Some(&prepare),
                residency,
                native_spacing_hz: step_hz,
                backend: BackendChoice::Metal,
                metal_stage_timing: false,
                metal_svd: MetalSvdAdmission::GridAndModel,
                weights: None,
                cube_weights: None,
                chunk_placements: CHUNK_PLACEMENTS,
                chunk_sets: 1,
            };
            let mut images = Vec::new();
            let (summary, events) = capture_direct_fill(|| {
                run_major_cycle_with_device(
                    &pass,
                    &mut rows,
                    &team,
                    &Cancel::new(),
                    &mut |_, img| {
                        images.push(img);
                        Ok(())
                    },
                    None,
                    Some(&casa_imaging_metal::MetalDriver),
                    Some(&mut metal_cache),
                )
                .expect("linear cube pass")
            });
            (images, summary, events, rows.restricted.clone())
        };

        let (dir_imgs, dir_sum, dir_ev, dir_restrict) = run_pass(1);
        let (buf_imgs, buf_sum, buf_ev, _) = run_pass(2);
        let expected_waves = match residency {
            Residency::All => 1,
            Residency::Waves { planes_per_wave } => planes.div_ceil(planes_per_wave as usize),
        };
        assert_eq!(dir_ev.len(), expected_waves);
        assert_eq!(buf_ev.len(), expected_waves);
        assert!(dir_restrict.iter().all(|&r| r), "must stay wave-restricted");
        for ev in &dir_ev {
            assert!(
                ev.direct_fill_samples > 0
                    && ev.sample_buffer_samples == 0
                    && ev.direct_fill_slices > 0
                    && ev.skip_reason == "none",
                "{residency:?}: unexpected direct fill counters: {ev:?}"
            );
        }
        for ev in &buf_ev {
            assert_eq!(ev.direct_fill_samples, 0);
            assert_eq!(ev.skip_reason, "multi_owner");
        }
        assert_eq!(dir_sum.samples, buf_sum.samples);
        assert_eq!(dir_imgs.len(), buf_imgs.len());
        for (dir_img, buf_img) in dir_imgs.iter().zip(&buf_imgs) {
            let (worst_sw, worst_img) = max_rel_sumwt_and_images(dir_img, buf_img);
            assert!(
                worst_sw <= DIRECT_FILL_TOLERANCE && worst_img <= DIRECT_FILL_TOLERANCE,
                "{residency:?}: sumwt={worst_sw:.3e} img={worst_img:.3e}"
            );
        }
    }

    // Confirm WaveDemand drops SampleBuffer + LinearCubePair heap on single-owner.
    let single = [PassDomain {
        operator: &op,
        resampler: &resampler,
        partition: Partition::Planes { owners: 1 },
    }];
    let multi = [PassDomain {
        operator: &op,
        resampler: &resampler,
        partition: Partition::Planes { owners: 2 },
    }];
    let block = rows.maximum_block();
    let demand = |domains| {
        WaveDemand {
            domains,
            modes: ModeSet::DATA,
            with_model: true,
            native_spacing_hz: step_hz,
            workers: 4,
            backend: BackendChoice::Metal,
            device: Some(&casa_imaging_metal::MetalDriver),
            block,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: 0,
        }
        .owners(planes as u32)
        .visibilities
    };
    assert!(
        demand(&single) < demand(&multi),
        "single-owner direct fill visibilities ({}) must be strictly below multi-owner SampleBuffer ({})",
        demand(&single),
        demand(&multi)
    );
}

#[test]
fn direct_fill_falls_back_cleanly_for_non_uniform_and_cpu() {
    if !available() {
        return;
    }
    let frequency_hz = 1.0e11;
    let mosaic_geom = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-2.0e-5, 2.0e-5],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    let routing = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("routing");
    let dishes = [AiryDish::casa_alma(12.0, &mosaic_geom).into()];
    let windows = [MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![frequency_hz],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: vec![frequency_hz],
        buffer_band: None,
    }];
    let mosaic_cf = MosaicPb::new(
        MosaicRules::Tclean,
        &mosaic_geom,
        &routing,
        frequency_hz,
        &dishes,
        &windows,
    )
    .expect("mosaic");
    let mosaic_op = MeasurementOperator::new(
        mosaic_geom,
        Basis::Constant,
        routing,
        Box::new(mosaic_cf),
        GridPrecision::F32,
    );
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let mut rows = Rows::at(32, 331, mosaic_op.geometry(), vec![frequency_hz]);
    let domain = [PassDomain {
        operator: &mosaic_op,
        resampler: &direct,
        partition: Partition::regions(&mosaic_op, 1),
    }];
    let run = Run {
        backend: BackendChoice::Metal,
        modes: ModeSet::DATA_PSF,
        workers: 2,
        ..Run::initial()
    };
    let team = WorkerTeam::new(2).expect("team");
    let (_, events) = capture_direct_fill(|| {
        let _ = try_run_on(&domain, &mut rows, &run, &team).expect("mosaic fallback");
    });
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].direct_fill_samples, 0);
    assert_eq!(events[0].skip_reason, "non_uniform_cf");

    let cpu_op = operator(GridPrecision::F32, Basis::Constant);
    let mut cpu_rows = Rows::random(24, 337, cpu_op.geometry());
    let cpu_domain = [PassDomain {
        operator: &cpu_op,
        resampler: &direct,
        partition: Partition::regions(&cpu_op, 1),
    }];
    let cpu_run = Run {
        backend: BackendChoice::Cpu,
        modes: ModeSet::DATA_PSF,
        workers: 2,
        ..Run::initial()
    };
    let (_, cpu_events) = capture_direct_fill(|| {
        let _ = try_run_on(&cpu_domain, &mut cpu_rows, &cpu_run, &team).expect("cpu pass");
    });
    assert_eq!(cpu_events.len(), 1);
    assert_eq!(cpu_events[0].direct_fill_samples, 0);
    assert_eq!(cpu_events[0].skip_reason, "cpu_backend");
    let _: PassSummary = PassSummary::default();
}

#[test]
fn direct_fill_skips_mg0414_341ch_small_accumulator() {
    if !available() {
        return;
    }
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 3.0e8,
    };
    let op = operator(GridPrecision::F32, basis);
    let direct = SpectralResampler::direct(basis).expect("direct");
    let freqs: Vec<f64> = (0..341).map(|c| 3.0e8 + c as f64 * 1.0e5).collect();
    let mut rows = Rows::at(32, 349, op.geometry(), freqs);
    let domain = [PassDomain {
        operator: &op,
        resampler: &direct,
        partition: Partition::regions(&op, 1),
    }];
    let run = Run {
        backend: BackendChoice::Metal,
        modes: ModeSet::DATA_PSF,
        workers: 2,
        ..Run::initial()
    };
    let team = WorkerTeam::new(2).expect("team");
    let (res, events) = capture_direct_fill(|| try_run_on(&domain, &mut rows, &run, &team));
    let (_, summary) = res.expect("mg0414 341-ch fallback");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].direct_fill_samples, 0);
    assert_eq!(events[0].sample_buffer_samples, summary.samples);
    assert_eq!(events[0].direct_fill_slices, 0);
    assert_eq!(events[0].skip_reason, "small_accumulator");
}
