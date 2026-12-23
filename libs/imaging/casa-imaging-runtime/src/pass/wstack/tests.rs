// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for W-stacking residency planning, bounded streaming-chunk
//! fallback, and `savemodel='modelcolumn'` visibility writeback.

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, GridGeometry, GridPadding, ImageExtent, MeasurementOperator, ModelImages, ModelPlane,
    NoDeviceDriver, PaddingFactor, PolarizationRouting, RowContext, RowSpectrum, SpectralResampler,
    Spheroidal, WStackConfig, WeightingGeneration,
};
use ndarray::Array2;

use super::*;
use crate::pass::{DomainProjection, NativeRowHeader, RowAddress, SourceError};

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
}

impl BoundedSource for SyntheticWSource {
    fn begin(&mut self, _: PlaneRange, _: bool, _: SampleContent) -> Result<(), SourceError> {
        self.cursor = 0;
        Ok(())
    }

    fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
        if self.cursor >= self.rows.len() {
            return Ok(false);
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
                first_spacing_hz: 2.0e6,
                span_hz: (self.freqs.len().saturating_sub(1) as f64) * 2.0e6,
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
    let n_samples = 76_220_000_usize;

    let ample = plan_wstack_residency(
        &plan,
        n_samples,
        16_u64 << 30,
        ModeSet::DATA_PSF,
        false,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block,
        4,
    );
    assert!(matches!(ample, WStackResidency::Resident { .. }));

    let tight = plan_wstack_residency(
        &plan,
        n_samples,
        2_500_000_000,
        ModeSet::DATA,
        true,
        GridPrecision::F32,
        BackendChoice::Cpu,
        None,
        block,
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
}

fn make_iquv_wstack_fixture(
    n: usize,
    dx: f64,
    dy: f64,
    freqs: &[f64],
    sources: &[(usize, usize, [f64; 4])],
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
            for &(ix, iy, [si, sq, su, sv]) in sources {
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

#[test]
fn resident_streaming_and_savemodel_match_exact_dft_with_phase_shift_and_partial_flags() {
    let n = 48;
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
    let basis = Basis::Constant;
    let cf = Box::new(Spheroidal::new(&geom, &pol));
    let operator =
        MeasurementOperator::new(geom.clone(), basis, pol.clone(), cf, GridPrecision::F64);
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
    let (rows, dft_ms) = make_iquv_wstack_fixture(n, dx, dy, &freqs, &sources, n_rows);

    let mut source = SyntheticWSource {
        rows,
        freqs,
        channels: vec![0, 1, 2, 3],
        npol: 4,
        block_rows: 20,
        cursor: 0,
    };
    let team = WorkerTeam::new(2).expect("team");
    let cancel = Cancel::new();
    let w_max = scan_wstack_max_abs_w(&operator, &resampler, &mut source, &team, &cancel)
        .expect("scan w_max");
    assert!(w_max > 1000.0);

    let plan = WStackPlan::new(geom, basis, pol, w_max, None, WStackConfig::default());

    let mut written_resident = Vec::new();
    let mut write_cb = |blk: &NativeBlock, preds: &[Complex32]| {
        let row_stride = blk.channels() * blk.correlations();
        for r in 0..blk.len() {
            written_resident.push(preds[r * row_stride..(r + 1) * row_stride].to_vec());
        }
        Ok(())
    };
    let mut sink = VisibilitySink {
        predictions: true,
        write: &mut write_cb,
    };
    let mut state = WStackStoreState::empty(true);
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
    let (img_res, summary_res) = run_wstack_major_cycle::<NoDeviceDriver>(
        &pass_res,
        &mut state,
        &mut source,
        &team,
        &cancel,
        None,
        Some(&mut sink),
    )
    .expect("resident pass");
    assert_eq!(written_resident.len(), n_rows);
    assert!(summary_res.samples > 0);

    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    for (got_row, dft_row) in written_resident.iter().zip(&dft_ms) {
        for (&g, &d) in got_row.iter().zip(dft_row) {
            let g64 = Complex64::new(f64::from(g.re), f64::from(g.im));
            err_sq += (g64 - d).norm_sqr();
            ref_sq += d.norm_sqr();
        }
    }
    let model_nrms = (err_sq / ref_sq).sqrt();
    assert!(
        model_nrms < 2.5e-4,
        "savemodel IQUV + phase_shift + partial_flags NRMS={model_nrms:.3e}"
    );

    let mut written_stream = Vec::new();
    let mut write_cb2 = |blk: &NativeBlock, preds: &[Complex32]| {
        let row_stride = blk.channels() * blk.correlations();
        for r in 0..blk.len() {
            written_stream.push(preds[r * row_stride..(r + 1) * row_stride].to_vec());
        }
        Ok(())
    };
    let mut sink2 = VisibilitySink {
        predictions: true,
        write: &mut write_cb2,
    };
    let mut state2 = WStackStoreState::empty(false);
    let pass_stream = WStackPass {
        residency: WStackResidency::StreamingChunks {
            chunk_samples: 64,
            chunk_bytes: 0,
        },
        ..pass_res
    };
    let (img_stream, _) = run_wstack_major_cycle::<NoDeviceDriver>(
        &pass_stream,
        &mut state2,
        &mut source,
        &team,
        &cancel,
        None,
        Some(&mut sink2),
    )
    .expect("streaming pass");
    assert_eq!(written_stream.len(), n_rows);

    for p in 0..4 {
        let a = img_res.psf(0, 0, p).as_slice().unwrap();
        let b = img_stream.psf(0, 0, p).as_slice().unwrap();
        let mut e = 0.0_f64;
        let mut r = 0.0_f64;
        for (&x, &y) in a.iter().zip(b) {
            e += (f64::from(x) - f64::from(y)).powi(2);
            r += f64::from(y).powi(2);
        }
        assert!((e / r).sqrt() < 1.0e-5, "pol={p} streaming PSF mismatch");
    }
}
