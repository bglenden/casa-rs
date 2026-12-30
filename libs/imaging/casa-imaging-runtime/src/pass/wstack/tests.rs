// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for W-stacking residency planning, bounded streaming-chunk
//! fallback, and `savemodel='modelcolumn'` visibility writeback.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, GridGeometry, GridPadding, ImageExtent, MeasurementOperator, ModelImages, ModelPlane,
    NoDeviceDriver, PaddingFactor, PolarizationRouting, RowContext, RowSpectrum, SpectralResampler,
    Spheroidal, WStackConfig, WeightingGeneration,
};
use ndarray::Array2;

use super::*;
use crate::pass::{CompactBlockLayout, DomainProjection, NativeRowHeader, RowAddress, SourceError};

fn lcg(state: &mut u64) -> f64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    ((*state >> 11) as f64) / ((1_u64 << 53) as f64)
}

type SyntheticRow = (DomainProjection, Vec<Complex32>, Vec<f32>, Vec<bool>);

struct SyntheticWSource {
    rows: Vec<SyntheticRow>,
    freqs: Vec<f64>,
    channels: Vec<u32>,
    npol: usize,
    block_rows: usize,
    cursor: usize,
    /// Mirrors `observation_source/write.rs:217`: when armed, `begin()` fails
    /// if any earlier delivered block was not yet written to the sink.
    armed_writer: bool,
    undrained_blocks: Arc<AtomicUsize>,
    max_in_flight: Arc<AtomicUsize>,
    begin_count: Arc<AtomicUsize>,
}

impl BoundedSource for SyntheticWSource {
    fn begin(&mut self, _: PlaneRange, _: bool, _: SampleContent) -> Result<(), SourceError> {
        if self.armed_writer && self.undrained_blocks.load(Ordering::SeqCst) > 0 {
            return Err(
                "a writing traversal began before the last one's blocks were written".into(),
            );
        }
        self.begin_count.fetch_add(1, Ordering::SeqCst);
        self.cursor = 0;
        Ok(())
    }

    fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
        if self.cursor >= self.rows.len() {
            return Ok(false);
        }
        if self.armed_writer {
            let cur = self.undrained_blocks.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(cur, Ordering::SeqCst);
        }
        let end = (self.cursor + self.block_rows).min(self.rows.len());
        let pol_indices: Vec<u32> = (0..self.npol as u32).collect();
        block.reset(1, &self.channels, &pol_indices);
        for idx in self.cursor..end {
            let (proj, vals, wts, flags) = &self.rows[idx];
            block.push_row(
                NativeRowHeader {
                    selection_centres_hz: None,
                    row_flag: false,
                    context: RowContext {
                        antennas: [0, 1],
                        antenna_types: [0, 0],
                        parallactic_angle_rad: [0.0; 2],
                        field: 0,
                        spectral_window: 0,
                        native_frequency_ratio: 1.0,
                        original_uvw_m: None,
                        time_s: 0.0,
                    },
                    field_row: idx as u64,
                    address: RowAddress {
                        physical_row: idx as u64,
                        data_description: 0,
                    },
                },
                std::slice::from_ref(proj),
                &self.freqs,
                vals,
                wts,
                flags,
            );
        }
        self.cursor = end;
        Ok(true)
    }

    fn maximum_block(&self) -> BlockShape {
        BlockShape {
            rows: self.block_rows,
            spectrum: RowSpectrum {
                channels: self.freqs.len(),
                first_spacing_hz: self.freqs[1] - self.freqs[0],
                span_hz: self.freqs[self.freqs.len() - 1] - self.freqs[0],
            },
            correlations: self.npol,
            domains: 1,
        }
    }
}

#[test]
fn residency_planner_switches_to_bounded_streaming_chunks_under_tight_budget() {
    let n = 4860;
    let cell_rad = (5.0 / 3600.0_f64).to_radians();
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geom");
    let pol = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("pol");
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz: 320.0e6,
    };
    let plan = WStackPlan::new(geom, basis, pol, 6000.0, None, WStackConfig::default());
    let block = BlockShape {
        rows: 16_384,
        spectrum: RowSpectrum::evenly_spaced(64),
        correlations: 2,
        domains: 1,
    };
    let block_layout = CompactBlockLayout::from_shape(block);
    let n_samples = 76_220_000_usize;

    let ample = plan_wstack_residency(
        &plan,
        n_samples,
        16_u64 << 30,
        ModeSet::DATA_PSF,
        false,
        false,
        None,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    assert!(matches!(ample, WStackResidency::Resident { .. }));

    let read_budget = 2_600_000_000_u64;
    let tight = plan_wstack_residency(
        &plan,
        n_samples,
        read_budget,
        ModeSet::DATA,
        true,
        false,
        None,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    match tight {
        WStackResidency::StreamingChunks {
            chunk_samples,
            chunk_bytes,
        } => {
            assert!(chunk_samples >= MIN_STREAMING_CHUNK_SAMPLES);
            assert!(chunk_samples < n_samples);
            assert!(chunk_bytes < wstack_store_estimated_bytes(&plan, n_samples));
        }
        WStackResidency::Resident { .. } => {
            panic!("expected StreamingChunks under tight budget")
        }
    }

    // Uncached final pass writing predicted model visibilities must return
    // `StreamingChunks` whose `OwnerBytes` accounts for `pending_blocks`
    // (including `NativeBlock` vector headers), provenance queue slots, and
    // output buffer.
    let write_queue = WStackWriteQueue {
        entry_slot_bytes: 256,
        block_bytes: 64 * 1024,
        partition_bytes: 32 * 96,
        partition_count: 32,
    };
    let write_budget = 3_000_000_000_u64;
    let tight_write = plan_wstack_residency(
        &plan,
        n_samples,
        write_budget,
        ModeSet::DATA,
        true,
        true,
        Some(write_queue),
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    let WStackResidency::StreamingChunks { chunk_samples, .. } = tight_write else {
        panic!("expected StreamingChunks for uncached savemodel pass");
    };
    let block_samples = block.rows * block.channels();
    assert!(chunk_samples >= MIN_STREAMING_CHUNK_SAMPLES.max(block_samples));
    let owners_with_write_check = wstack_pass_owners(
        &plan,
        tight_write,
        false,
        ModeSet::DATA,
        true,
        true,
        Some(write_queue),
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    assert!(
        owners_with_write_check.total() <= write_budget,
        "planned StreamingChunks must never exceed available write_budget ({} > {})",
        owners_with_write_check.total(),
        write_budget
    );
    let owners_tight_read = wstack_pass_owners(
        &plan,
        tight,
        false,
        ModeSet::DATA,
        true,
        false,
        None,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    assert!(
        owners_tight_read.total() <= read_budget,
        "planned read StreamingChunks must never exceed budget ({} > {read_budget})",
        owners_tight_read.total()
    );
    let owners_without_write = wstack_pass_owners(
        &plan,
        tight_write,
        false,
        ModeSet::DATA,
        true,
        false,
        None,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    let owners_with_write = wstack_pass_owners(
        &plan,
        tight_write,
        false,
        ModeSet::DATA,
        true,
        true,
        Some(write_queue),
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    let pending = max_pending_blocks(block_layout, chunk_samples);
    let expected_extra =
        wstack_write_chunk_block_bytes(block_layout, chunk_samples) + write_queue.bytes(pending);
    assert_eq!(
        owners_with_write.visibilities - owners_without_write.visibilities,
        expected_extra
    );
    assert!(
        owners_with_write.total() <= write_budget,
        "write pass owners {} must stay within budget {}",
        owners_with_write.total(),
        write_budget
    );
}

#[test]
fn write_queue_ring_capacity_and_headers_match_formula() {
    let n = 4860;
    let cell_rad = (5.0 / 3600.0_f64).to_radians();
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geom");
    let pol = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("pol");
    let plan = WStackPlan::new(
        geom,
        Basis::Taylor {
            terms: 2,
            reference_hz: 320.0e6,
        },
        pol,
        6000.0,
        None,
        WStackConfig::default(),
    );
    let block = BlockShape {
        rows: 16_384,
        spectrum: RowSpectrum::evenly_spaced(64),
        correlations: 2,
        domains: 1,
    };
    let block_layout = CompactBlockLayout::from_shape(block);
    let block_samples = block.rows * block.channels();
    let write_queue = WStackWriteQueue {
        entry_slot_bytes: 256,
        block_bytes: 64 * 1024,
        partition_bytes: 32 * 96,
        partition_count: 32,
    };
    let res = WStackResidency::StreamingChunks {
        chunk_samples: block_samples,
        chunk_bytes: wstack_store_estimated_bytes(&plan, block_samples),
    };
    let without_write = wstack_pass_owners(
        &plan,
        res,
        false,
        ModeSet::DATA,
        true,
        false,
        None,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    let resident_write = wstack_pass_owners(
        &plan,
        res,
        false,
        ModeSet::DATA,
        true,
        false,
        Some(write_queue),
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block_layout,
        4,
    );
    assert_eq!(
        resident_write.visibilities - without_write.visibilities,
        wstack_write_values_bytes(block_layout) + write_queue.bytes(crate::pass::STREAM_SLOTS + 1)
    );
    // 310 blocks + 32 partitions => 342 entries => 512 ring slots.
    assert_eq!(
        write_queue.bytes(310),
        512 * 256 + 310 * (64 * 1024) + 32 * 96
    );
    assert!(
        wstack_write_chunk_block_bytes(block_layout, 310 * block_samples)
            >= 310 * (block_layout.bytes() + size_of::<NativeBlock>() as u64)
                + wstack_write_values_bytes(block_layout)
    );
}

fn make_iquv_wstack_fixture<const N: usize>(
    n: usize,
    dx: f64,
    dy: f64,
    freqs: &[f64],
    sources: impl Fn(f64) -> [(usize, usize, [f64; 4]); N],
    n_rows: usize,
) -> (Vec<SyntheticRow>, Vec<Vec<Complex64>>) {
    let mut seed = 101_u64;
    let mut rows = Vec::with_capacity(n_rows);
    let mut dft_ms = Vec::with_capacity(n_rows);
    for r in 0..n_rows {
        let u_m = (lcg(&mut seed) - 0.5) * 200.0;
        let v_m = (lcg(&mut seed) - 0.5) * 200.0;
        let w_m = (lcg(&mut seed) - 0.5) * 3500.0;
        let phase_shift_m = (lcg(&mut seed) - 0.5) * 0.4;
        let mut vals = Vec::with_capacity(freqs.len() * 4);
        let mut wts = Vec::with_capacity(freqs.len() * 4);
        let mut flags = Vec::with_capacity(freqs.len() * 4);
        let mut row_dft = Vec::with_capacity(freqs.len() * 4);
        for (ch, &freq_hz) in freqs.iter().enumerate() {
            let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
            let u = u_m * scale;
            let v = v_m * scale;
            let w = w_m * scale;
            let ph_ms_to_img = Complex64::from_polar(1.0, TAU * phase_shift_m * scale);
            let mut v_img = [Complex64::default(); 4];
            for (ix, iy, [si, sq, su, sv]) in sources(freq_hz) {
                let l = (ix as f64 - (n / 2) as f64) * dx;
                let m = (iy as f64 - (n / 2) as f64) * dy;
                let nm1 = (1.0 - l * l - m * m).sqrt() - 1.0;
                let e = Complex64::from_polar(1.0, TAU * (u * l + v * m + w * nm1));
                v_img[0] += Complex64::new(si + sv, 0.0) * e;
                v_img[1] += Complex64::new(sq, su) * e;
                v_img[2] += Complex64::new(sq, -su) * e;
                v_img[3] += Complex64::new(si - sv, 0.0) * e;
            }
            for (p, &vis) in v_img.iter().enumerate() {
                let flagged = (r % 11 == 0 && ch == 2 && p == 3) || (r % 17 == 0 && ch == 1);
                let v_ms = vis * ph_ms_to_img.conj();
                row_dft.push(if flagged { Complex64::default() } else { v_ms });
                vals.push(Complex32::new(v_ms.re as f32, v_ms.im as f32));
                wts.push(1.0);
                flags.push(flagged);
            }
        }
        dft_ms.push(row_dft);
        rows.push((
            DomainProjection {
                uvw_m: [u_m, v_m, w_m],
                phase_shift_m,
                pointing_offset_rad: [0.0; 2],
                row_flag: false,
            },
            vals,
            wts,
            flags,
        ));
    }
    (rows, dft_ms)
}

fn assert_dft_nrms(written: &[Vec<Complex32>], dft_ms: &[Vec<Complex64>], label: &str) {
    assert_eq!(written.len(), dft_ms.len(), "{label} rows");
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (got_row, dft_row) in written.iter().zip(dft_ms) {
        assert_eq!(got_row.len(), dft_row.len(), "{label} row width");
        for (&g, &d) in got_row.iter().zip(dft_row) {
            if d == Complex64::default() {
                assert_eq!(g, Complex32::default(), "{label} excluded cell");
            }
            let g64 = Complex64::new(f64::from(g.re), f64::from(g.im));
            err_sq += (g64 - d).norm_sqr();
            ref_sq += d.norm_sqr();
        }
    }
    let model_nrms = (err_sq / ref_sq).sqrt();
    assert!(
        model_nrms < 2.5e-4,
        "{label} savemodel IQUV + phase_shift + partial_flags NRMS={model_nrms:.3e}"
    );
}

fn capture_predictions<T>(
    source: &mut SyntheticWSource,
    write: impl FnOnce(&mut SyntheticWSource, &mut VisibilitySink<'_>) -> Result<T, PassError>,
) -> (T, Vec<Vec<Complex32>>, usize) {
    source.armed_writer = true;
    assert_eq!(source.undrained_blocks.load(Ordering::SeqCst), 0);
    source.max_in_flight.store(0, Ordering::SeqCst);
    source.begin_count.store(0, Ordering::SeqCst);
    let mut written = Vec::new();
    let undrained_cb = Arc::clone(&source.undrained_blocks);
    let mut write_cb = |blk: &NativeBlock, preds: &[Complex32]| {
        assert!(undrained_cb.fetch_sub(1, Ordering::SeqCst) > 0);
        let row_stride = blk.channels() * blk.correlations();
        assert_eq!(preds.len(), blk.len() * row_stride);
        for r in 0..blk.len() {
            assert_eq!(blk.header(r).address.physical_row, written.len() as u64);
            written.push(preds[r * row_stride..(r + 1) * row_stride].to_vec());
        }
        Ok(())
    };
    let mut sink = VisibilitySink {
        predictions: true,
        write: &mut write_cb,
    };
    let result = write(source, &mut sink).expect("single writing traversal");
    assert_eq!(source.begin_count.load(Ordering::SeqCst), 1);
    assert_eq!(source.undrained_blocks.load(Ordering::SeqCst), 0);
    (result, written, source.max_in_flight.load(Ordering::SeqCst))
}

fn run_armed_savemodel_case(
    pass: &WStackPass<'_>,
    source: &mut SyntheticWSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    includes_prediction_only: bool,
) -> (NormalImages, PassSummary, Vec<Vec<Complex32>>, usize) {
    let ((img, summary), written, max_in_flight) = capture_predictions(source, |source, sink| {
        let mut state = WStackStoreState::empty(includes_prediction_only);
        run_wstack_major_cycle::<NoDeviceDriver>(
            pass,
            &mut state,
            source,
            team,
            cancel,
            None,
            Some(sink),
        )
    });
    (img, summary, written, max_in_flight)
}

fn iquv_operator(n: usize, basis: Basis) -> MeasurementOperator {
    let cell_rad = 6.0_f64.to_radians() / n as f64;
    let geom = GridGeometry::new(
        ImageExtent {
            shape: [n, n],
            increment_rad: [-cell_rad, cell_rad],
            reference_pixel: [n / 2, n / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geom");
    let pol = PolarizationRouting::compile(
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
    .expect("pol");
    let cf = Box::new(Spheroidal::new(&geom, &pol));
    MeasurementOperator::new(geom, basis, pol, cf, GridPrecision::F64)
}

fn iquv_source(rows: Vec<SyntheticRow>, freqs: Vec<f64>, block_rows: usize) -> SyntheticWSource {
    SyntheticWSource {
        rows,
        channels: (0..freqs.len() as u32).collect(),
        freqs,
        npol: 4,
        block_rows,
        cursor: 0,
        armed_writer: false,
        undrained_blocks: Arc::new(AtomicUsize::new(0)),
        max_in_flight: Arc::new(AtomicUsize::new(0)),
        begin_count: Arc::new(AtomicUsize::new(0)),
    }
}

#[test]
fn resident_streaming_and_savemodel_match_exact_dft_with_phase_shift_and_partial_flags() {
    let n = 48;
    let basis = Basis::Constant;
    let operator = iquv_operator(n, basis);
    let geom = operator.geometry().clone();
    let pol = operator.polarization().clone();
    let resampler = SpectralResampler::direct(basis).expect("resampler");
    let weighting = WeightingGeneration::Natural { taper: None };

    let [dx, dy] = geom.image().increment_rad;
    let freqs = vec![300.0e6, 310.0e6, 320.0e6, 330.0e6];
    let sources = [
        (24, 24, [1.2, 0.3, -0.2, 0.1]),
        (38, 14, [0.8, -0.35, 0.25, -0.15]),
        (8, 40, [0.7, 0.2, 0.3, 0.18]),
    ];
    let mut imgs = vec![Array2::<f32>::zeros((n, n)); 4];
    for &(ix, iy, stokes) in &sources {
        for p in 0..4 {
            imgs[p][[iy, ix]] = stokes[p] as f32;
        }
    }
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images: imgs }],
    };

    let n_rows = 80;
    let (rows, dft_ms) = make_iquv_wstack_fixture(n, dx, dy, &freqs, |_| sources, n_rows);

    let mut source = iquv_source(rows, freqs, 20);
    let team = WorkerTeam::new(2).expect("team");
    let cancel = Cancel::new();
    let w_max = scan_wstack_max_abs_w(&operator, &resampler, &mut source, &team, &cancel)
        .expect("scan w_max");
    assert!(w_max > 1000.0);

    let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());
    let pass_res = WStackPass {
        plan: &plan,
        operator: &operator,
        resampler: &resampler,
        weighting: &weighting,
        modes: ModeSet::DATA_PSF,
        model: Some(&model),
        precision: GridPrecision::F64,
        backend: BackendChoice::Cpu,
        residency: WStackResidency::Resident {
            max_samples: 400,
            store_bytes: 0,
        },
        metal_stage_timing: false,
        write_content: SampleContent::Prediction,
    };

    // 1. Uncached `Resident` + armed `VisibilitySink` (with model): single traversal.
    let (img_res, summary_res, written_resident, _) =
        run_armed_savemodel_case(&pass_res, &mut source, &team, &cancel, true);
    assert!(summary_res.samples > 0);
    assert_dft_nrms(&written_resident, &dft_ms, "uncached-resident");

    // 2. Multi-chunk `StreamingChunks` + armed `VisibilitySink`: flushes 1 block at a time (4 chunks).
    let pass_stream = WStackPass {
        residency: WStackResidency::StreamingChunks {
            chunk_samples: 64,
            chunk_bytes: 0,
        },
        ..pass_res
    };
    let (img_stream, _, written_stream, max_in_flight) =
        run_armed_savemodel_case(&pass_stream, &mut source, &team, &cancel, false);
    assert_eq!(
        max_in_flight, 1,
        "chunk_samples=64 with 80-sample blocks must flush 1 block at a time (4 chunks)"
    );
    assert_dft_nrms(&written_stream, &dft_ms, "streaming-chunks");

    // 3. Uncached `Resident` + armed `VisibilitySink` with `model = None` (`niter = 0`).
    let pass_niter0 = WStackPass {
        model: None,
        ..pass_res
    };
    let (img_niter0, _, written_niter0, _) =
        run_armed_savemodel_case(&pass_niter0, &mut source, &team, &cancel, true);
    assert_eq!(written_niter0.len(), n_rows);
    assert!(
        written_niter0
            .iter()
            .flatten()
            .all(|c| *c == Complex32::default()),
        "niter=0 savemodel must write zero predictions"
    );

    for p in 0..4 {
        let a = img_res.psf(0, 0, p).as_slice().unwrap();
        let b = img_stream.psf(0, 0, p).as_slice().unwrap();
        let c = img_niter0.psf(0, 0, p).as_slice().unwrap();
        for (other, label) in [(b, "streaming"), (c, "niter0")] {
            let mut e = 0.0_f64;
            let mut r = 0.0_f64;
            for (&x, &y) in a.iter().zip(other) {
                e += (f64::from(x) - f64::from(y)).powi(2);
                r += f64::from(y).powi(2);
            }
            assert!((e / r).sqrt() < 1.0e-5, "pol={p} {label} PSF mismatch");
        }
    }
}

#[test]
fn final_taylor_prediction_matches_dft_with_cached_store_and_fresh_chunks() {
    // Unlike an armed first major cycle (which always streams), the standalone
    // final prediction may reuse samples retained by an earlier imaging pass.
    let n = 48;
    let reference_hz = 320.0e6;
    let basis = Basis::Taylor {
        terms: 2,
        reference_hz,
    };
    let operator = iquv_operator(n, basis);
    let geom = operator.geometry();
    let [dx, dy] = geom.image().increment_rad;
    let resampler = SpectralResampler::direct(basis).expect("resampler");
    let freqs = vec![280.0e6, 300.0e6, 320.0e6, 340.0e6];
    let (x, y) = (37, 10);
    let tt0 = [1.25, 0.3, -0.4, 0.1];
    let tt1 = [-0.6, 0.15, 0.35, -0.4];
    let images = tt0
        .into_iter()
        .chain(tt1)
        .map(|v| {
            let mut a = Array2::zeros((n, n));
            a[[y, x]] = v as f32;
            a
        })
        .collect();
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    };
    let sky = |hz: f64| {
        let t = (hz - reference_hz) / reference_hz;
        [(x, y, std::array::from_fn(|p| tt0[p] + t * tt1[p]))]
    };
    let (mut rows, mut dft) = make_iquv_wstack_fixture(n, dx, dy, &freqs, sky, 33);
    let mut expected_samples = 0;
    let mut expected_weighted = 0;
    for (r, ((proj, values, weights, flags), expected)) in rows.iter_mut().zip(&mut dft).enumerate()
    {
        // Keep the input distinct from the model so a copy cannot pass.
        values.fill(Complex32::default());
        // Two entire blocks with no predictions, between non-empty chunks.
        if (10..20).contains(&r) {
            proj.row_flag = true;
            expected.fill(Complex64::default());
            continue;
        }
        // A zero-weight channel and the unflagged hands of a partially flagged
        // channel still receive predictions, even though neither channel grids.
        weights[..4].fill(0.0);
        let cross_hand = 3 * 4 + 1 + r % 2;
        flags[cross_hand] = true;
        expected[cross_hand] = Complex64::default();
        for (f, w) in flags
            .as_chunks::<4>()
            .0
            .iter()
            .zip(weights.as_chunks::<4>().0)
        {
            expected_samples += usize::from(f.contains(&false));
            expected_weighted += u64::from(!f.contains(&true) && w.iter().any(|&v| v > 0.0));
        }
    }
    assert!(expected_weighted > 0 && expected_weighted < expected_samples as u64);
    let mut source = iquv_source(rows, freqs, 5);
    let chunk_samples = 2 * source.block_rows * source.freqs.len();
    let team = WorkerTeam::new(2).expect("team");
    let cancel = Cancel::new();
    let plan = WStackPlan::new(
        geom.clone(),
        basis,
        operator.polarization().clone(),
        2000.0,
        None,
        WStackConfig::default(),
    );
    let pass = WStackPass {
        plan: &plan,
        operator: &operator,
        resampler: &resampler,
        weighting: &WeightingGeneration::Natural { taper: None },
        modes: ModeSet::DATA,
        model: None,
        precision: GridPrecision::F64,
        backend: BackendChoice::Cpu,
        residency: WStackResidency::Resident {
            max_samples: source.rows.len() * source.freqs.len(),
            store_bytes: 0,
        },
        metal_stage_timing: false,
        write_content: SampleContent::Prediction,
    };
    let mut state = WStackStoreState::empty(true);
    let (_, summary) = run_wstack_major_cycle::<NoDeviceDriver>(
        &pass,
        &mut state,
        &mut source,
        &team,
        &cancel,
        None,
        None,
    )
    .expect("retain prediction-only samples");
    let resident = state.store.as_ref().expect("populated store");
    assert_eq!(resident.total_samples(), expected_samples);
    assert_eq!(summary.samples, expected_weighted);

    for (label, cached) in [("cached", Some(resident)), ("fresh", None)] {
        let ((), written, max_in_flight) = capture_predictions(&mut source, |source, sink| {
            run_wstack_predict_to_sink::<NoDeviceDriver>(
                &plan,
                &operator,
                &resampler,
                &model,
                GridPrecision::F64,
                BackendChoice::Cpu,
                false,
                cached,
                chunk_samples,
                SampleContent::Prediction,
                source,
                &team,
                &cancel,
                None,
                sink,
            )
        });
        if cached.is_none() {
            assert_eq!(max_in_flight, 2);
        }
        assert_dft_nrms(&written, &dft, label);
    }
}

#[test]
fn fresh_predict_cancellation_leaves_sink_unwritten() {
    let n = 32;
    let basis = Basis::Constant;
    let operator = iquv_operator(n, basis);
    let geom = operator.geometry();
    let [dx, dy] = geom.image().increment_rad;
    let freqs = vec![300.0e6, 310.0e6, 320.0e6, 330.0e6];
    let (rows, _) =
        make_iquv_wstack_fixture(n, dx, dy, &freqs, |_| [(16, 16, [1.0, 0.0, 0.0, 0.0])], 20);
    let source = iquv_source(rows, freqs, 5);
    let team = WorkerTeam::new(2).expect("team");
    let cancel = Cancel::new();
    let plan = WStackPlan::new(
        geom.clone(),
        basis,
        operator.polarization().clone(),
        1000.0,
        None,
        WStackConfig::default(),
    );
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: vec![Array2::zeros((n, n)); 4],
        }],
    };
    let mut calls = 0_usize;
    let mut write_cb = |_blk: &NativeBlock, _preds: &[Complex32]| {
        calls += 1;
        Ok(())
    };
    let mut sink = VisibilitySink {
        predictions: true,
        write: &mut write_cb,
    };

    struct CancelAfterTwoBlocks {
        inner: SyntheticWSource,
        filled: usize,
        cancel: Cancel,
    }
    impl BoundedSource for CancelAfterTwoBlocks {
        fn begin(&mut self, p: PlaneRange, r: bool, c: SampleContent) -> Result<(), SourceError> {
            self.inner.begin(p, r, c)
        }
        fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
            let ok = self.inner.fill(block)?;
            if ok {
                self.filled += 1;
                if self.filled == 2 {
                    self.cancel.cancel();
                }
            }
            Ok(ok)
        }
        fn maximum_block(&self) -> BlockShape {
            self.inner.maximum_block()
        }
    }

    let mut wrapped = CancelAfterTwoBlocks {
        inner: source,
        filled: 0,
        cancel: cancel.clone(),
    };
    let res = run_wstack_predict_to_sink::<NoDeviceDriver>(
        &plan,
        &operator,
        &SpectralResampler::direct(basis).expect("resampler"),
        &model,
        GridPrecision::F64,
        BackendChoice::Cpu,
        false,
        None,
        10_000,
        SampleContent::Prediction,
        &mut wrapped,
        &team,
        &cancel,
        None,
        &mut sink,
    );
    assert!(matches!(res, Err(PassError::Cancelled)), "got {res:?}");
    assert_eq!(wrapped.filled, 2);
    assert_eq!(calls, 0, "cancelled chunk must not write any block");
}
