// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parity and throughput verification for single-dish baseline fitting.

use std::collections::BTreeMap;
use std::time::Instant;

use casa_core::{ArrayValue, Complex32};
use casa_mstransform::{
    PackedBaselineData, PackedBaselineStrip, SpectrumBaseline, SpectrumRow, SpectrumWeights,
};
use casa_numerics::baseline::{MadLineFinder, WaveSelection};
use casa_numerics::{LeastSquaresDesign, solve_weighted_least_squares};
use ndarray::{Array1, ArrayD, IxDyn, ShapeBuilder};

use super::diagnostics::Diagnostics;
use super::linear_fit::{FitScratch, LinearFit};
use super::polynomial::{Polynomial, PolynomialFit};
use super::sinusoid::SingleDishSinusoid;
use super::{
    BaselineWorker, FitOperation, FitRequest, FitSettings, Noise, Operation, SingleDishBaseline,
    SingleDishBaselineBasis, SingleDishBaselineDiagnostics, SingleDishBaselineMode,
    SingleDishSession, WindowMasks,
};
use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::{MeasurementSet, MeasurementSetBuilder, SubtableId};

fn synthetic_row(index: usize) -> SpectrumRow {
    SpectrumRow {
        row: index,
        selection_row: index,
        window: 0,
        parallel_hands: None,
        scan: 1 + (index / 32) as i32,
        antenna: (index % 4) as i32,
        feed: 0,
        time: 5.0e9 + index as f64 * 0.5,
        interval: 0.5,
    }
}

fn synthetic_spectrum(row: usize, pol: usize, channels: usize, with_spikes: bool) -> Vec<f32> {
    let span = (channels - 1).max(1) as f64;
    let r = row as f64;
    let p = pol as f64;
    let mut out = Vec::with_capacity(channels);
    for ch in 0..channels {
        let x = ch as f64 / span;
        let baseline = (1.5 + 0.03 * r + 0.4 * p)
            + (-0.8 + 0.01 * r) * x
            + (0.35 - 0.005 * p) * x * x
            + 0.12 * (std::f64::consts::TAU * x).sin()
            + 0.07 * (3.0 * std::f64::consts::TAU * x).cos();
        // Deterministic low-amplitude ripple representing thermal noise.
        let noise = 0.002 * (((ch * 17 + row * 31 + pol * 13) % 29) as f64 - 14.0);
        let mut value = (baseline + noise) as f32;
        if with_spikes && (ch == channels / 3 || ch == (2 * channels) / 3) {
            value += 15.0;
        }
        out.push(value);
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn make_worker(
    basis: SingleDishBaselineBasis,
    clip_sigma: f64,
    max_fits: usize,
    line_finder: Option<MadLineFinder>,
    fit_mask: Vec<bool>,
    noise: Option<Noise>,
    record_models: bool,
    csv: Option<&std::path::Path>,
    text: Option<&std::path::Path>,
) -> BaselineWorker<'static> {
    let diagnostics = Diagnostics::prepare(
        SingleDishBaselineDiagnostics {
            csv,
            text,
            heading: Some("HEADER\n"),
        },
        true,
    )
    .expect("prepare diagnostics");
    let operation = Operation::Fit(Box::new(FitOperation::new(
        FitRequest::Fixed {
            settings: FitSettings {
                basis,
                clip_sigma,
                max_fits,
            },
            line_finder,
        },
        record_models,
        diagnostics,
    )));
    let mut windows = BTreeMap::new();
    windows.insert(0, fit_mask);
    BaselineWorker {
        operation,
        masks: WindowMasks {
            windows,
            first: Some(0),
        },
        noise,
        omit_spectral_weights: false,
        subtract: true,
        apply_values: Vec::new(),
        apply_mask: Vec::new(),
    }
}

#[test]
fn line_finder_checks_width_only_for_unflagged_spectra() {
    let mut worker = make_worker(
        SingleDishBaselineBasis::Polynomial {
            order: 1,
            chebyshev: false,
        },
        3.0,
        1,
        Some(MadLineFinder::from_params(5.0, 4, 0, &[])),
        vec![true; 8],
        None,
        false,
        None,
        None,
    );
    let mut process = |flagged| {
        worker.process(
            &synthetic_row(0),
            &mut ArrayValue::Float32(ArrayD::ones(IxDyn(&[1, 8]))),
            &mut ArrayD::from_elem(IxDyn(&[1, 8]), flagged),
            SpectrumWeights {
                scalar: None,
                spectrum: None,
            },
        )
    };
    assert!(process(true).unwrap().is_none());
    assert_eq!(
        process(false).unwrap_err(),
        "Failed AlwaysAssert minwidth > 0"
    );
}

#[test]
fn sinusoid_checks_fft_method_and_wave_order_at_distinct_stages() {
    let fit = |method, count| {
        let model = SingleDishSinusoid::from_tool("1", "", true, method, "top3").unwrap();
        let mask: [bool; 8] = std::array::from_fn(|i| i < count);
        model.fit_in_place(
            &mut [0.0; 8],
            &mask,
            3.0,
            1,
            count > 0,
            false,
            &mut None,
            &mut FitScratch::default(),
        )
    };
    assert!(fit("unsupported", 0).unwrap().is_none());
    assert_eq!(
        fit("unsupported", 1).unwrap_err(),
        "fftmethod must be 'fft' for now."
    );

    // A zero spectrum pads top3 with three zero waves. Merging with wave 1
    // gives seven terms, so six usable samples skip the invalid wave order.
    assert!(fit("fft", 6).unwrap().is_none());
    assert_eq!(
        fit("fft", 7).unwrap_err(),
        "sakura_LSQFitSinusoidFloat() failed -- InvalidArgument"
    );
}

fn assert_records_match(left: &[casa_core::RecordValue], right: &[casa_core::RecordValue]) {
    assert_eq!(left.len(), right.len(), "record count mismatch");
    for (row_idx, (l_rec, r_rec)) in left.iter().zip(right).enumerate() {
        assert_eq!(l_rec.fields().len(), r_rec.fields().len());
        for (lf, rf) in l_rec.fields().iter().zip(r_rec.fields()) {
            assert_eq!(lf.name, rf.name);
            assert_eq!(
                lf.value, rf.value,
                "record field {} mismatch at row {row_idx}",
                lf.name
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn check_single_vs_batch_case(
    name: &str,
    make_basis: impl Fn() -> SingleDishBaselineBasis,
    clip_sigma: f64,
    max_fits: usize,
    line_finder: Option<MadLineFinder>,
    noise: Option<Noise>,
    complex: bool,
    with_spikes: bool,
) {
    let n_rows = 48usize;
    let corr = 2usize;
    let channels = 256usize;
    let mut fit_mask = vec![true; channels];
    fit_mask[..12].fill(false);
    fit_mask[channels - 12..].fill(false);

    let dir = tempfile::tempdir().expect("tempdir");
    let single_csv = dir.path().join("single.csv");
    let batch_csv = dir.path().join("batch.csv");
    let single_txt = dir.path().join("single.txt");
    let batch_txt = dir.path().join("batch.txt");

    let mut single_worker = make_worker(
        make_basis(),
        clip_sigma,
        max_fits,
        line_finder,
        fit_mask.clone(),
        noise,
        true,
        Some(&single_csv),
        Some(&single_txt),
    );
    let mut batch_worker = make_worker(
        make_basis(),
        clip_sigma,
        max_fits,
        line_finder,
        fit_mask,
        noise,
        true,
        Some(&batch_csv),
        Some(&batch_txt),
    );

    let rows: Vec<SpectrumRow> = (0..n_rows).map(synthetic_row).collect();
    let row_elems = corr * channels;
    let mut batch_flags = vec![false; n_rows * row_elems];
    let mut batch_float = vec![0.0_f32; n_rows * row_elems];
    let mut batch_complex = vec![Complex32::new(0.0, 0.0); n_rows * row_elems];
    let mut batch_weights = vec![0.0_f32; n_rows * corr];

    for row in 0..n_rows {
        for pol in 0..corr {
            batch_weights[row * corr + pol] = 2.0 + (row % 5) as f32 * 0.5 + pol as f32;
            let spec = synthetic_spectrum(row, pol, channels, with_spikes);
            let all_flagged = row == 17 && pol == 1;
            for (ch, &sample) in spec.iter().enumerate() {
                let idx = row * row_elems + ch * corr + pol;
                batch_float[idx] = sample;
                batch_complex[idx] = Complex32::new(sample, 0.25 + pol as f32);
                batch_flags[idx] = all_flagged || (row % 11 == 3 && ch == 50 + pol);
            }
        }
    }

    let mut single_values = Vec::with_capacity(n_rows * row_elems);
    let mut single_flags = Vec::with_capacity(n_rows * row_elems);
    let mut single_weights = batch_weights.clone();
    for row in 0..n_rows {
        let span = row * row_elems..(row + 1) * row_elems;
        let shape = IxDyn(&[corr, channels]).f();
        let mut flags_arr =
            ArrayD::from_shape_vec(shape.clone(), batch_flags[span.clone()].to_vec()).unwrap();
        let mut data_val = if complex {
            ArrayValue::Complex32(
                ArrayD::from_shape_vec(shape, batch_complex[span].to_vec()).unwrap(),
            )
        } else {
            ArrayValue::Float32(ArrayD::from_shape_vec(shape, batch_float[span].to_vec()).unwrap())
        };
        let scalar_w = ArrayValue::Float32(
            Array1::from_vec(batch_weights[row * corr..(row + 1) * corr].to_vec()).into_dyn(),
        );
        let out_w = single_worker
            .process(
                &rows[row],
                &mut data_val,
                &mut flags_arr,
                SpectrumWeights {
                    scalar: Some(&scalar_w),
                    spectrum: None,
                },
            )
            .unwrap_or_else(|e| panic!("{name}: single-row failed at row {row}: {e}"));
        for ch in 0..channels {
            for pol in 0..corr {
                let idx = row * row_elems + ch * corr + pol;
                single_flags.push(flags_arr[[pol, ch]]);
                single_values.push(match &data_val {
                    ArrayValue::Float32(arr) => arr[[pol, ch]],
                    ArrayValue::Complex32(arr) => {
                        let sample = arr[[pol, ch]];
                        assert_eq!(
                            sample.im, 0.0,
                            "{name}: single-row imaginary not zeroed at {idx}"
                        );
                        sample.re
                    }
                    _ => unreachable!(),
                });
            }
        }
        match (noise, out_w) {
            (Some(_), Some(ArrayValue::Float32(w))) => {
                assert_eq!(w.shape(), &[corr]);
                single_weights[row * corr..(row + 1) * corr].copy_from_slice(w.as_slice().unwrap());
            }
            (None, None) => {}
            _ => panic!("{name}: wrong weight output on row {row}"),
        }
    }

    let handled = batch_worker
        .process_packed_strip(PackedBaselineStrip {
            rows: &rows,
            correlations: corr,
            channels,
            data: if complex {
                PackedBaselineData::Complex32(&mut batch_complex)
            } else {
                PackedBaselineData::Float32(&mut batch_float)
            },
            flags: &mut batch_flags,
            scalar_weights: noise.map(|_| &mut batch_weights[..]),
        })
        .unwrap_or_else(|e| panic!("{name}: batch failed: {e}"));
    assert!(handled, "{name}: expected packed strip handled");

    assert_eq!(batch_flags, single_flags, "{name}: flags differ");
    for (idx, expected) in single_values.into_iter().enumerate() {
        let actual = if complex {
            assert_eq!(
                batch_complex[idx].im, 0.0,
                "{name}: imaginary not zeroed at {idx}"
            );
            batch_complex[idx].re
        } else {
            batch_float[idx]
        };
        assert!(actual.is_finite(), "{name}: nonfinite value at {idx}");
        assert_eq!(
            actual.to_bits(),
            expected.to_bits(),
            "{name}: value mismatch at {idx}: {actual} vs {expected}"
        );
    }
    for (idx, (&a, &b)) in batch_weights.iter().zip(&single_weights).enumerate() {
        assert!(a.is_finite(), "{name}: nonfinite weight at {idx}");
        assert_eq!(
            a.to_bits(),
            b.to_bits(),
            "{name}: weights differ at {idx}: {a} vs {b}"
        );
    }

    let Operation::Fit(single_fit) = single_worker.operation else {
        unreachable!()
    };
    let Operation::Fit(batch_fit) = batch_worker.operation else {
        unreachable!()
    };
    assert_records_match(&single_fit.records, &batch_fit.records);
    single_fit.diagnostics.publish().expect("publish single");
    batch_fit.diagnostics.publish().expect("publish batch");
    assert_eq!(
        std::fs::read_to_string(&single_csv).unwrap(),
        std::fs::read_to_string(&batch_csv).unwrap(),
        "{name}: CSV diagnostics differ"
    );
    assert_eq!(
        std::fs::read_to_string(&single_txt).unwrap(),
        std::fs::read_to_string(&batch_txt).unwrap(),
        "{name}: text diagnostics differ"
    );
}

#[test]
fn prepared_design_matches_svd_within_1e12_across_orders_and_conditioning() {
    let channels = 128usize;
    let mut mask = vec![true; channels];
    mask[..10].fill(false);
    mask[50..60].fill(false);
    mask[channels - 8..].fill(false);
    let spectrum = synthetic_spectrum(3, 1, channels, false);

    // Order 0 (Constant), 1 (Affine), 2/3/5/7 (Qr), 14 (high-condition Monomial -> SVD fallback)
    for (family, orders) in [
        (Polynomial::Monomial, &[0usize, 1, 2, 3, 5, 7, 14][..]),
        (Polynomial::Chebyshev, &[0usize, 1, 2, 3, 5, 8][..]),
    ] {
        for &order in orders {
            let poly = PolynomialFit::new(family, order, channels).unwrap();
            let mut cached = None;
            let actual = poly
                .fit(&spectrum, &mask, 3.0, 1, &mut cached)
                .unwrap()
                .unwrap();

            // Independent reference via casa_numerics::solve_weighted_least_squares (SVD).
            let span = (channels - 1) as f64;
            let samples: Vec<_> = (0..channels)
                .filter(|&ch| mask[ch])
                .map(|ch| {
                    let unit = ch as f64 / span;
                    let x = match family {
                        Polynomial::Monomial => unit,
                        Polynomial::Chebyshev => 2.0 * unit - 1.0,
                    };
                    let mut row = Vec::with_capacity(order + 1);
                    row.push(1.0);
                    if order >= 1 {
                        row.push(x);
                    }
                    for d in 2..=order {
                        let t = match family {
                            Polynomial::Monomial => x * row[d - 1],
                            Polynomial::Chebyshev => 2.0 * x * row[d - 1] - row[d - 2],
                        };
                        row.push(t);
                    }
                    (row, f64::from(spectrum[ch]), 1.0)
                })
                .collect();
            let mut expected = solve_weighted_least_squares(&samples, order + 1).unwrap();
            if matches!(family, Polynomial::Monomial) {
                let mut scale = 1.0;
                for c in &mut expected {
                    *c /= scale;
                    scale *= span;
                }
            }
            for (idx, (&a, &e)) in actual.coefficients.iter().zip(&expected).enumerate() {
                let tol = 1e-12 * e.abs().max(1.0);
                assert!(
                    (a - e).abs() <= tol,
                    "order {order} term {idx} diff {} > {tol} ({a} vs {e})",
                    (a - e).abs()
                );
            }
        }
    }
}

#[test]
fn batch_parallel_matches_single_row_across_all_families_and_options() {
    check_single_vs_batch_case(
        "poly_order0_float_rms",
        || SingleDishBaselineBasis::Polynomial {
            order: 0,
            chebyshev: false,
        },
        3.0,
        1,
        None,
        Some(Noise::Rms),
        false,
        false,
    );
    check_single_vs_batch_case(
        "poly_order1_float_guide27",
        || SingleDishBaselineBasis::Polynomial {
            order: 1,
            chebyshev: false,
        },
        3.0,
        1,
        None,
        None,
        false,
        false,
    );
    check_single_vs_batch_case(
        "chebyshev_order3_complex_clip_stddev",
        || SingleDishBaselineBasis::Polynomial {
            order: 3,
            chebyshev: true,
        },
        2.5,
        4,
        None,
        Some(Noise::StandardDeviation),
        true,
        true,
    );
    check_single_vs_batch_case(
        "poly_order2_linefinder",
        || SingleDishBaselineBasis::Polynomial {
            order: 2,
            chebyshev: false,
        },
        3.0,
        1,
        Some(MadLineFinder::from_params(5.0, 4, 3, &[4, 4])),
        Some(Noise::Rms),
        false,
        true,
    );
    check_single_vs_batch_case(
        "cspline_pieces4_clip",
        || SingleDishBaselineBasis::CubicSpline { pieces: 4 },
        3.0,
        3,
        None,
        Some(Noise::Rms),
        false,
        true,
    );
    check_single_vs_batch_case(
        "sinusoid_fixed_waves",
        || {
            SingleDishBaselineBasis::Sinusoid(SingleDishSinusoid::new(
                WaveSelection::Explicit(vec![0, 1, 3]),
                WaveSelection::Explicit(vec![]),
                false,
                "fft",
                "3sigma",
            ))
        },
        3.0,
        2,
        None,
        Some(Noise::Rms),
        true,
        true,
    );
    check_single_vs_batch_case(
        "sinusoid_fft_peaks",
        || {
            SingleDishBaselineBasis::Sinusoid(SingleDishSinusoid::new(
                WaveSelection::Explicit(vec![0]),
                WaveSelection::Explicit(vec![]),
                true,
                "fft",
                "top2",
            ))
        },
        3.0,
        1,
        None,
        None,
        false,
        false,
    );
}

#[test]
fn batch_parallel_preserves_first_error() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(2)
        .build()
        .unwrap();
    let fit_failure = "sakura_LSQFitPolynomialFloat() failed -- NG";
    // 130 rows leave three chunks after warm-up. The two bad rows are in different chunks.
    for (n_rows, nan_row, bad_id_row, expected) in [
        (32usize, 15usize, None, fit_failure),
        (130, 15, Some(85usize), fit_failure),
        (130, 85, Some(15), "Negative baseline row identifier."),
    ] {
        pool.install(|| {
            let corr = 2usize;
            let channels = 128usize;
            let fit_mask = vec![true; channels];
            let mut worker = make_worker(
                SingleDishBaselineBasis::Polynomial {
                    order: 1,
                    chebyshev: false,
                },
                3.0,
                1,
                None,
                fit_mask,
                None,
                false,
                None,
                None,
            );
            let mut rows: Vec<SpectrumRow> = (0..n_rows).map(synthetic_row).collect();
            let mut data = vec![1.0_f32; n_rows * corr * channels];
            let mut flags = vec![false; n_rows * corr * channels];
            data[nan_row * corr * channels + 20 * corr + 1] = f32::NAN;
            if let Some(row) = bad_id_row {
                rows[row].scan = -1;
            }
            let err = worker
                .process_packed_strip(PackedBaselineStrip {
                    rows: &rows,
                    correlations: corr,
                    channels,
                    data: PackedBaselineData::Float32(&mut data),
                    flags: &mut flags,
                    scalar_weights: None,
                })
                .unwrap_err();
            assert_eq!(err, expected);
            // Parallel workers finish later chunks before ordered error collection.
            // Sequential processing stops at the first bad row.
            let last = if bad_id_row.is_some() { 0.0 } else { 1.0 };
            assert_eq!(
                data.last(),
                Some(&last),
                "n_rows={n_rows} nan_row={nan_row}"
            );
        });
    }
}

#[test]
fn zero_alloc_subtract_matches_direct_evaluation() {
    let channels = 64usize;
    let coeffs = [1.25_f64, -0.4, 0.15, -0.05, 0.02];
    let mut fast = vec![2.0_f32; channels];
    Polynomial::Chebyshev.subtract(&mut fast, &coeffs);
    let span = (channels - 1) as f64;
    for (ch, &actual) in fast.iter().enumerate() {
        let x = 2.0 * (ch as f64 / span) - 1.0;
        let t0 = 1.0;
        let t1 = x;
        let t2 = 2.0 * x * t1 - t0;
        let t3 = 2.0 * x * t2 - t1;
        let t4 = 2.0 * x * t3 - t2;
        let expected = 2.0_f32
            - (coeffs[0] * t0 + coeffs[1] * t1 + coeffs[2] * t2 + coeffs[3] * t3 + coeffs[4] * t4)
                as f32;
        assert_eq!(actual.to_bits(), expected.to_bits());
    }
}

#[test]
#[ignore = "timing micro-benchmark; run with cargo test --release -- --ignored --nocapture"]
fn bench_guide27_baseline_throughput() {
    let n_rows = 4_096usize; // 8,192 spectra of 4,080 channels (scaled 88x -> 720,000 spectra)
    let corr = 2usize;
    let channels = 4_080usize;
    let total_spectra = n_rows * corr;
    let scale_to_720k = 720_000.0 / total_spectra as f64;

    let mut fit_mask = vec![true; channels];
    fit_mask[..120].fill(false);
    fit_mask[3_960..].fill(false);

    let rows: Vec<SpectrumRow> = (0..n_rows).map(synthetic_row).collect();
    let row_elems = corr * channels;
    let mut base_data = vec![0.0_f32; n_rows * row_elems];
    for row in 0..n_rows {
        for pol in 0..corr {
            let spec = synthetic_spectrum(row, pol, channels, false);
            for (ch, &sample) in spec.iter().enumerate() {
                base_data[row * row_elems + ch * corr + pol] = sample;
            }
        }
    }

    // Measure legacy SVD solve baseline on 512 spectra (single-threaded) for apples-to-apples comparison.
    let legacy_spectra = 512usize;
    let span = (channels - 1) as f64;
    let basis_rows: Vec<Vec<f64>> = (0..channels)
        .map(|ch| vec![1.0, ch as f64 / span])
        .collect();
    let design = LeastSquaresDesign::unweighted(
        basis_rows
            .iter()
            .zip(&fit_mask)
            .filter_map(|(b, &inc)| inc.then_some(b.as_slice())),
        2,
    )
    .unwrap();
    let t0 = Instant::now();
    let mut sink = 0.0_f32;
    for s in 0..legacy_spectra {
        let row = s / corr;
        let pol = s % corr;
        let values: Vec<f32> = (0..channels)
            .map(|ch| base_data[row * row_elems + ch * corr + pol])
            .collect();
        let observed: Vec<f64> = values
            .iter()
            .zip(&fit_mask)
            .filter_map(|(&v, &inc)| inc.then_some(f64::from(v)))
            .collect();
        let coeffs = design.solve(&observed).unwrap();
        let residuals: Vec<f32> = basis_rows
            .iter()
            .zip(&values)
            .map(|(b, &v)| v - (b[0] * coeffs[0] + b[1] * coeffs[1]) as f32)
            .collect();
        sink += residuals[0];
    }
    let legacy_us = t0.elapsed().as_secs_f64() * 1e6 / legacy_spectra as f64;
    eprintln!(
        "Legacy SVD (1 thread, order=1, 4080 ch): {legacy_us:.2} us/spectrum (720k -> {:.2}s) [sink={sink:.3}]",
        legacy_us * 0.72
    );

    // Measure new optimized packed-strip Rayon parallel worker across orders/families.
    for (label, basis) in [
        (
            "poly order=1 (Guide #27)",
            SingleDishBaselineBasis::Polynomial {
                order: 1,
                chebyshev: false,
            },
        ),
        (
            "poly order=2",
            SingleDishBaselineBasis::Polynomial {
                order: 2,
                chebyshev: false,
            },
        ),
        (
            "chebyshev order=5",
            SingleDishBaselineBasis::Polynomial {
                order: 5,
                chebyshev: true,
            },
        ),
        (
            "cspline pieces=3",
            SingleDishBaselineBasis::CubicSpline { pieces: 3 },
        ),
    ] {
        let mut worker = make_worker(
            basis,
            3.0,
            1,
            None,
            fit_mask.clone(),
            None,
            false,
            None,
            None,
        );
        let mut data = base_data.clone();
        let mut flags = vec![false; n_rows * row_elems];
        // Warm up 1 strip (1024 rows) then time full 4096-row run in 1024-row strips.
        let t_start = Instant::now();
        for strip_idx in 0..4 {
            let r0 = strip_idx * 1024;
            let r1 = r0 + 1024;
            let e0 = r0 * row_elems;
            let e1 = r1 * row_elems;
            worker
                .process_packed_strip(PackedBaselineStrip {
                    rows: &rows[r0..r1],
                    correlations: corr,
                    channels,
                    data: PackedBaselineData::Float32(&mut data[e0..e1]),
                    flags: &mut flags[e0..e1],
                    scalar_weights: None,
                })
                .unwrap();
        }
        let elapsed = t_start.elapsed().as_secs_f64();
        let us_per_spec = elapsed * 1e6 / total_spectra as f64;
        eprintln!(
            "Optimized Rayon ({label}, 4080 ch): {us_per_spec:.2} us/spectrum (720k -> {:.2}s, {:.1}x vs legacy SVD)",
            elapsed * scale_to_720k,
            legacy_us / us_per_spec
        );
    }

    // Ensure LinearFit::prepare is exercised directly as well.
    let mut flat = vec![1.0_f64; 2 * channels];
    for ch in 0..channels {
        flat[channels + ch] = ch as f64 / span;
    }
    let lf = LinearFit {
        basis: flat,
        channels,
        terms: 2,
        unit_first_term: true,
        segment_ends: vec![channels],
        failure: "ng",
    };
    assert!(lf.prepare(&fit_mask).is_some());
}

fn create_sd_baseline_ms(path: &std::path::Path, rows: usize, chans: usize) {
    let builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::FloatData);
    let mut ms = MeasurementSet::create(path, builder).unwrap();
    let freqs: Vec<f64> = (0..chans).map(|c| 1.15e11 + c as f64 * 1e5).collect();
    let widths = vec![1e5_f64; chans];
    ms.subtable_mut(SubtableId::SpectralWindow)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(chans as i32))),
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
            RecordField::new(
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[chans]), freqs).unwrap(),
                )),
            ),
            RecordField::new(
                "CHAN_WIDTH",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[chans]), widths.clone()).unwrap(),
                )),
            ),
            RecordField::new(
                "EFFECTIVE_BW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[chans]), widths.clone()).unwrap(),
                )),
            ),
            RecordField::new(
                "RESOLUTION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[chans]), widths).unwrap(),
                )),
            ),
            RecordField::new(
                "REF_FREQUENCY",
                Value::Scalar(ScalarValue::Float64(1.15e11)),
            ),
            RecordField::new(
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(chans as f64 * 1e5)),
            ),
            RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
            RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "FREQ_GROUP_NAME",
                Value::Scalar(ScalarValue::String(String::new())),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
            RecordField::new(
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![9, 12]).unwrap(),
                )),
            ),
            RecordField::new(
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![0, 0, 1, 1]).unwrap(),
                )),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    ms.subtable_mut(SubtableId::Antenna)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("PM01".into()))),
            RecordField::new("STATION", Value::Scalar(ScalarValue::String("A1".into()))),
            RecordField::new(
                "TYPE",
                Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
            ),
            RecordField::new("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
            RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new(
                "OFFSET",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(12.0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    ms.subtable_mut(SubtableId::Field)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("M100".into()))),
            RecordField::new("CODE", Value::Scalar(ScalarValue::String(String::new()))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(5e9))),
            RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "DELAY_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new(
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new(
                "REFERENCE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    for r in 0..rows {
        let mut float_data = ArrayD::from_elem(IxDyn(&[2, chans]).f(), 0.0_f32);
        let flags = ArrayD::from_elem(IxDyn(&[2, chans]).f(), false);
        for pol in 0..2 {
            let spec = synthetic_spectrum(r, pol, chans, false);
            for (ch, &sample) in spec.iter().enumerate() {
                float_data[[pol, ch]] = sample;
            }
        }
        ms.main_table_mut()
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flags))),
                RecordField::new("FLOAT_DATA", Value::Array(ArrayValue::Float32(float_data))),
                RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 1.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 1.0]).unwrap(),
                    )),
                ),
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(5.0e9 + r as f64)),
                ),
                RecordField::new(
                    "TIME_CENTROID",
                    Value::Scalar(ScalarValue::Float64(5.0e9 + r as f64)),
                ),
            ]))
            .unwrap();
    }
    ms.save().unwrap();
}

#[test]
fn session_baseline_fit_apply_and_nosubtract_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.ms");
    create_sd_baseline_ms(&input, 32, 128);

    let fit_out = dir.path().join("fit.ms");
    let bltable = dir.path().join("model.bltable");
    let csv_out = dir.path().join("fit.csv");
    let mut session = SingleDishSession::default();
    session.open(&input);
    let report = session
        .baseline(SingleDishBaseline {
            mode: SingleDishBaselineMode::Fit {
                basis: SingleDishBaselineBasis::Polynomial {
                    order: 2,
                    chebyshev: true,
                },
                clip_sigma: 3.0,
                max_fits: 2,
                line_finder: None,
                table: Some(&bltable),
                diagnostics: SingleDishBaselineDiagnostics {
                    csv: Some(&csv_out),
                    text: None,
                    heading: None,
                },
            },
            datacolumn: "float_data",
            mask: "0:8~119",
            output: Some(&fit_out),
            subtract: true,
            overwrite: true,
            update_weight: true,
            sigma_value: "rms",
            history: None,
        })
        .unwrap();
    assert_eq!(report.row_count, 32);
    assert!(bltable.exists());
    assert_eq!(
        std::fs::read_to_string(&csv_out).unwrap().lines().count(),
        64
    );

    // Apply saved baseline table and verify residuals match Fit output.
    let applied_out = dir.path().join("applied.ms");
    let apply_report = session
        .baseline(SingleDishBaseline {
            mode: SingleDishBaselineMode::Apply { table: &bltable },
            datacolumn: "float_data",
            mask: "0:8~119",
            output: Some(&applied_out),
            subtract: true,
            overwrite: true,
            update_weight: true,
            sigma_value: "rms",
            history: None,
        })
        .unwrap();
    assert_eq!(apply_report.row_count, 32);

    let fit_ms = MeasurementSet::open(&fit_out).unwrap();
    let app_ms = MeasurementSet::open(&applied_out).unwrap();
    let rows: Vec<usize> = (0..32).collect();
    let fit_cells = fit_ms
        .main_table()
        .column_accessor("FLOAT_DATA")
        .unwrap()
        .array_cells_owned_uncached(&rows)
        .unwrap();
    let app_cells = app_ms
        .main_table()
        .column_accessor("FLOAT_DATA")
        .unwrap()
        .array_cells_owned_uncached(&rows)
        .unwrap();
    for (r, (lc, rc)) in fit_cells.iter().zip(&app_cells).enumerate() {
        let (Some(ArrayValue::Float32(l)), Some(ArrayValue::Float32(rv))) = (lc, rc) else {
            panic!("expected Float32 at row {r}");
        };
        for (&a, &b) in l.iter().zip(rv.iter()) {
            assert!(
                (a - b).abs() <= 1e-5,
                "row {r} fit vs apply residual mismatch: {a} vs {b}"
            );
        }
    }

    // Verify dosubtract=False (writes_rows=False) writes CSV without creating an output MS.
    let nosub_csv = dir.path().join("nosub.csv");
    let nosub_report = session
        .baseline(SingleDishBaseline {
            mode: SingleDishBaselineMode::Fit {
                basis: SingleDishBaselineBasis::Polynomial {
                    order: 2,
                    chebyshev: true,
                },
                clip_sigma: 3.0,
                max_fits: 2,
                line_finder: None,
                table: None,
                diagnostics: SingleDishBaselineDiagnostics {
                    csv: Some(&nosub_csv),
                    text: None,
                    heading: None,
                },
            },
            datacolumn: "float_data",
            mask: "0:8~119",
            output: None,
            subtract: false,
            overwrite: true,
            update_weight: false,
            sigma_value: "rms",
            history: None,
        })
        .unwrap();
    assert_eq!(nosub_report.row_count, 0);
    assert_eq!(
        std::fs::read_to_string(&nosub_csv).unwrap(),
        std::fs::read_to_string(&csv_out).unwrap(),
    );
}

#[test]
#[ignore = "end-to-end MSv2 I/O benchmark; run with cargo test --release -- --ignored --nocapture"]
fn bench_guide27_end_to_end_ms_io() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("guide27_slice.ms");
    let n_rows = 2_048usize; // 4,096 spectra x 4,080 channels (~67 MB FLOAT_DATA)
    let chans = 4_080usize;
    create_sd_baseline_ms(&input, n_rows, chans);

    let output = dir.path().join("guide27_slice_bl.ms");
    let mut session = SingleDishSession::default();
    session.open(&input);
    let t0 = Instant::now();
    let report = session
        .baseline(SingleDishBaseline {
            mode: SingleDishBaselineMode::Fit {
                basis: SingleDishBaselineBasis::Polynomial {
                    order: 1,
                    chebyshev: false,
                },
                clip_sigma: 3.0,
                max_fits: 1,
                line_finder: None,
                table: None,
                diagnostics: SingleDishBaselineDiagnostics::default(),
            },
            datacolumn: "float_data",
            mask: "0:120~3959",
            output: Some(&output),
            subtract: true,
            overwrite: true,
            update_weight: false,
            sigma_value: "rms",
            history: None,
        })
        .unwrap();
    let elapsed = t0.elapsed().as_secs_f64();
    assert_eq!(report.row_count, n_rows);
    let scale_to_720k = 720_000.0 / (n_rows * 2) as f64;
    eprintln!(
        "End-to-end on-disk MS sdbaseline ({n_rows} rows = {} spectra x {chans} ch): {:.3}s (720k extrapolated -> {:.2}s)",
        n_rows * 2,
        elapsed,
        elapsed * scale_to_720k,
    );
}
