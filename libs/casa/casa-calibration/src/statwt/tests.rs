// SPDX-License-Identifier: LGPL-3.0-or-later
//! Batch and thread invariance of `estimate_statwt`, and its classical
//! weights against an independent per-row computation.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::{MeasurementSet, MsSelection};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::*;

const OUTPUT_ARRAYS: [&str; 5] = [
    "WEIGHT",
    "SIGMA",
    "WEIGHT_SPECTRUM",
    "SIGMA_SPECTRUM",
    "FLAG",
];

/// Unpack the 1,058-row casacore fixture (spectral windows of 64 and 1
/// channels, four correlations, partial flags) and replace its visibilities
/// and exposures with reproducible noise so every bin has a finite variance.
fn fixture(root: &Path) -> PathBuf {
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(archive).unwrap(),
    ))
    .unpack(root)
    .unwrap();
    let path = root.join("mssel_test_small.ms");
    let mut ms = MeasurementSet::open(&path).unwrap();
    let rows = (0..ms.main_table().row_count()).collect::<Vec<_>>();
    let flags = ms
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned_uncached(&rows)
        .unwrap();
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut noise = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    };
    let table = ms.main_table_mut();
    for (&row, flags) in rows.iter().zip(flags) {
        let Some(ArrayValue::Bool(mut flags)) = flags else {
            panic!("fixture FLAG is defined");
        };
        let shape = flags.shape().to_vec();
        let scale = 1.0 + (row % 7) as f32;
        let values = (0..flags.len())
            .map(|_| Complex32::new(scale * noise(), scale * noise()))
            .collect();
        let values = ArrayD::from_shape_vec(IxDyn(&shape).f(), values).unwrap();
        // Add scattered flags so minsamp and partial-flag paths are exercised.
        for (index, flag) in flags.iter_mut().enumerate() {
            *flag |= (row * 31 + index * 7) % 23 == 0;
        }
        let mut set = |column: &str, value: Value| {
            table
                .column_accessor_mut(column)
                .and_then(|mut column| column.set(row, value))
                .unwrap();
        };
        set("DATA", Value::Array(ArrayValue::Complex32(values)));
        set("FLAG", Value::Array(ArrayValue::Bool(flags)));
        set(
            "EXPOSURE",
            Value::Scalar(ScalarValue::Float64(1.0 + 0.5 * (row % 3) as f64)),
        );
    }
    table
        .prepare_patch()
        .unwrap()
        .save_selected_rows(&["DATA", "FLAG", "EXPOSURE"], &rows)
        .unwrap();
    path
}

fn options() -> StatWtOptions {
    StatWtOptions {
        data_column: StatWtDataColumn::Data,
        algorithm: StatWtAlgorithm::Classic,
        minimum_samples: 2,
        combine: StatWtCombine::default(),
        time_bin: StatWtTimeBin::Timestamps(1),
        sliding: false,
        channel_bin: StatWtChannelBin::Window,
        fit_spw: String::new(),
        exclude_channels: false,
        weight_range: None,
    }
}

type CellBits = (Vec<usize>, Vec<u32>);
type ColumnSnapshot = (String, Vec<Option<CellBits>>);

/// Every output cell as exact bits, plus the summary bits.
#[derive(Debug, PartialEq)]
struct Snapshot {
    summary: [u64; 2],
    cells: Vec<ColumnSnapshot>,
    flag_row: Vec<Option<ScalarValue>>,
}

fn snapshot(path: &Path, summary: StatWtSummary) -> Snapshot {
    let ms = MeasurementSet::open(path).unwrap();
    let table = ms.main_table();
    let rows = (0..table.row_count()).collect::<Vec<_>>();
    let cells = OUTPUT_ARRAYS
        .iter()
        .map(|&name| {
            let values = table
                .column_accessor(name)
                .unwrap()
                .array_cells_owned_uncached(&rows)
                .unwrap()
                .into_iter()
                .map(|cell| {
                    cell.map(|cell| {
                        let bits = match &cell {
                            ArrayValue::Float32(values) => {
                                values.t().iter().map(|value| value.to_bits()).collect()
                            }
                            ArrayValue::Bool(values) => {
                                values.t().iter().map(|&value| u32::from(value)).collect()
                            }
                            other => panic!("unexpected {name} cell {other:?}"),
                        };
                        (cell.shape().to_vec(), bits)
                    })
                })
                .collect();
            (name.to_owned(), values)
        })
        .collect();
    let flag_row = table
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned_for_rows(&rows)
        .unwrap();
    Snapshot {
        summary: [summary.mean.to_bits(), summary.variance.to_bits()],
        cells,
        flag_row,
    }
}

/// Run on a fresh copy of the fixture with `threads` workers and read
/// batches of `batch_bytes`; `write = false` previews without writing.
fn run(
    source: &Path,
    scratch: &Path,
    options: &StatWtOptions,
    threads: usize,
    batch_bytes: usize,
    write: bool,
) -> Snapshot {
    let path = scratch.join(format!("run-{threads}-{batch_bytes}-{write}.ms"));
    copy_dir(source, &path);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    let summary = pool.install(|| {
        let mut locks = write.then(|| StatWtMs::write_locks(std::slice::from_ref(&path)).unwrap());
        let mut ms = StatWtMs::open(&path, false).unwrap();
        let selection = ms.select(&MsSelection::default()).unwrap();
        let summary =
            estimate_in_batches(&mut ms, &selection, options, locks.as_mut(), batch_bytes).unwrap();
        drop(ms);
        for lock in locks.into_iter().flat_map(BTreeMap::into_values) {
            lock.release().unwrap();
        }
        summary
    });
    let result = snapshot(&path, summary);
    std::fs::remove_dir_all(&path).unwrap();
    result
}

fn run_with_selection(
    source: &Path,
    scratch: &Path,
    selection_spec: &MsSelection,
    options: &StatWtOptions,
    threads: usize,
    batch_bytes: usize,
) -> Snapshot {
    let path = scratch.join(format!("sel-{threads}-{batch_bytes}.ms"));
    copy_dir(source, &path);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    let summary = pool.install(|| {
        let mut locks = StatWtMs::write_locks(std::slice::from_ref(&path)).unwrap();
        let mut ms = StatWtMs::open(&path, false).unwrap();
        let selection = ms.select(selection_spec).unwrap();
        let summary =
            estimate_in_batches(&mut ms, &selection, options, Some(&mut locks), batch_bytes)
                .unwrap();
        drop(ms);
        for lock in locks.into_values() {
            lock.release().unwrap();
        }
        summary
    });
    let result = snapshot(&path, summary);
    std::fs::remove_dir_all(&path).unwrap();
    result
}

fn copy_dir(source: &Path, target: &Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let destination = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &destination);
        } else {
            std::fs::copy(entry.path(), destination).unwrap();
        }
    }
}

/// A serial pass (one worker, one batch) and parallel passes with many
/// small pipelined batches must write identical bits and summaries.
fn assert_invariant(name: &str, options: StatWtOptions) {
    let scratch = tempfile::tempdir().unwrap();
    let source = fixture(&scratch.path().join("source"));
    let serial = run(&source, scratch.path(), &options, 1, usize::MAX, true);
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10), (3, 1)] {
        let parallel = run(
            &source,
            scratch.path(),
            &options,
            threads,
            batch_bytes,
            true,
        );
        assert!(
            parallel == serial,
            "{name}: {threads} threads with {batch_bytes}-byte batches differ from serial"
        );
    }
    let preview = run(&source, scratch.path(), &options, 4, 64 << 10, false);
    assert_eq!(preview.summary, serial.summary, "{name}: preview summary");
    assert!(
        serial.summary[0] != 0 && f64::from_bits(serial.summary[0]).is_finite(),
        "{name}: degenerate summary"
    );
}

#[test]
fn default_bins_are_batch_and_thread_invariant() {
    assert_invariant("default", options());
}

#[test]
fn minsamp_and_weight_range_are_batch_and_thread_invariant() {
    assert_invariant(
        "minsamp",
        StatWtOptions {
            minimum_samples: 62,
            weight_range: Some([0.5, 10.0]),
            ..options()
        },
    );
}

#[test]
fn channel_bins_write_invariant_spectra() {
    assert_invariant(
        "chanbin",
        StatWtOptions {
            channel_bin: StatWtChannelBin::Channels(8),
            ..options()
        },
    );
}

#[test]
fn timestamp_and_sliding_windows_are_invariant() {
    for sliding in [false, true] {
        assert_invariant(
            "timebin",
            StatWtOptions {
                time_bin: StatWtTimeBin::Timestamps(3),
                sliding,
                ..options()
            },
        );
    }
}

#[test]
fn duration_bins_with_fit_channels_and_combination_are_invariant() {
    assert_invariant(
        "duration",
        StatWtOptions {
            time_bin: StatWtTimeBin::Seconds(30.0),
            fit_spw: "1:4~40".into(),
            combine: StatWtCombine::parse("corr,scan"),
            ..options()
        },
    );
}

#[test]
fn robust_spectral_estimates_are_invariant() {
    assert_invariant(
        "hinges-fences",
        StatWtOptions {
            algorithm: StatWtAlgorithm::HingesFences { fence: 1.5 },
            channel_bin: StatWtChannelBin::Channels(16),
            time_bin: StatWtTimeBin::Timestamps(2),
            ..options()
        },
    );
}

#[test]
fn exclude_channels_with_fit_spw_is_invariant() {
    assert_invariant(
        "excludechans",
        StatWtOptions {
            fit_spw: "1:10~30".into(),
            exclude_channels: true,
            ..options()
        },
    );
}

/// Exercise the uniform-shape packed 2D read path (`spw='1'`), verify that
/// stale `FLAG_ROW` values disagreeing with `FLAG` are repaired even when
/// `FLAG` itself does not change, and check batch/thread invariance.
#[test]
fn single_spw_packed_reads_and_flag_row_reconciliation_are_invariant() {
    let scratch = tempfile::tempdir().unwrap();
    let source = fixture(&scratch.path().join("source"));
    let selection = MsSelection {
        spw: Some("1".into()),
        ..MsSelection::default()
    };
    let (all_flagged_row, partial_row) = {
        let mut ms = MeasurementSet::open(&source).unwrap();
        let selected = crate::session::resolve_casa_calibration_selection(&ms, &selection)
            .unwrap()
            .selected_rows;
        let rows: Vec<usize> = selected.iter().map(|row| row.row_index).collect();
        let flags = ms
            .main_table()
            .column_accessor("FLAG")
            .unwrap()
            .array_cells_owned_uncached(&rows)
            .unwrap();
        let all_flagged = rows
            .iter()
            .zip(&flags)
            .find_map(|(&row, cell)| match cell {
                Some(ArrayValue::Bool(arr)) if arr.iter().all(|&f| f) => Some(row),
                _ => None,
            })
            .expect("fixture has an all-flagged spw 1 row");
        let partial = rows
            .iter()
            .zip(&flags)
            .find_map(|(&row, cell)| match cell {
                Some(ArrayValue::Bool(arr)) if arr.iter().any(|&f| !f) => Some(row),
                _ => None,
            })
            .expect("fixture has an unflagged spw 1 row");
        // Corrupt FLAG_ROW on both rows so statwt must reconcile them.
        let table = ms.main_table_mut();
        table
            .column_accessor_mut("FLAG_ROW")
            .unwrap()
            .set(all_flagged, Value::Scalar(ScalarValue::Bool(false)))
            .unwrap();
        table
            .column_accessor_mut("FLAG_ROW")
            .unwrap()
            .set(partial, Value::Scalar(ScalarValue::Bool(true)))
            .unwrap();
        table
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["FLAG_ROW"], &[all_flagged, partial])
            .unwrap();
        (all_flagged, partial)
    };
    let opts = options();
    let serial = run_with_selection(&source, scratch.path(), &selection, &opts, 1, usize::MAX);
    assert_eq!(
        serial.flag_row[all_flagged_row],
        Some(ScalarValue::Bool(true))
    );
    assert_eq!(serial.flag_row[partial_row], Some(ScalarValue::Bool(false)));
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10)] {
        let parallel = run_with_selection(
            &source,
            scratch.path(),
            &selection,
            &opts,
            threads,
            batch_bytes,
        );
        assert_eq!(parallel, serial, "spw 1 packed {threads}T/{batch_bytes}B");
    }
}

/// When WEIGHT_SPECTRUM already exists and `chanbin = Window`, `output.spectral`
/// is true with one bin per window. Verify both `combine=false` and `combine=true`.
#[test]
fn preexisting_weight_spectrum_whole_window_is_invariant() {
    let scratch = tempfile::tempdir().unwrap();
    let source = fixture(&scratch.path().join("source"));
    // First pass initializes WEIGHT_SPECTRUM / SIGMA_SPECTRUM on disk.
    let init_opts = StatWtOptions {
        channel_bin: StatWtChannelBin::Channels(8),
        ..options()
    };
    let mut locks = StatWtMs::write_locks(std::slice::from_ref(&source)).unwrap();
    let mut ms = StatWtMs::open(&source, false).unwrap();
    let sel = ms.select(&MsSelection::default()).unwrap();
    estimate_statwt(&mut ms, &sel, &init_opts, Some(&mut locks)).unwrap();
    drop(ms);
    for lock in locks.into_values() {
        lock.release().unwrap();
    }
    for combine in [false, true] {
        let opts = StatWtOptions {
            combine: StatWtCombine {
                correlations: combine,
                ..StatWtCombine::default()
            },
            weight_range: Some([0.5, 50.0]),
            ..options()
        };
        let serial = run(&source, scratch.path(), &opts, 1, usize::MAX, true);
        let parallel = run(&source, scratch.path(), &opts, 4, 64 << 10, true);
        assert_eq!(parallel, serial, "preexisting spectrum combine={combine}");
    }
}

/// Exercise the packed 2D `MODEL_DATA` subtraction path (`ResidualData` on a
/// single-SPW tiled MS) and verify it matches both serial execution and an
/// equivalent manually subtracted `DATA` run bit-for-bit.
#[test]
fn residual_data_packed_model_subtraction_is_invariant() {
    use casa_ms::schema::main_table::VisibilityDataColumn;

    let scratch = tempfile::tempdir().unwrap();
    let source = fixture(&scratch.path().join("source"));
    let opened = crate::attachment::OpenedMs::open(&source)
        .unwrap()
        .initialize(VisibilityDataColumn::ModelData)
        .unwrap();
    opened.lock.release().unwrap();
    drop(opened.measurement_set);

    let manual = scratch.path().join("manual.ms");
    copy_dir(&source, &manual);
    {
        let mut ms = MeasurementSet::open(&source).unwrap();
        let mut manual_ms = MeasurementSet::open(&manual).unwrap();
        let rows: Vec<usize> = (0..ms.main_table().row_count()).collect();
        let data = ms
            .main_table()
            .column_accessor("DATA")
            .unwrap()
            .array_cells_owned_uncached(&rows)
            .unwrap();
        for (&row, cell) in rows.iter().zip(data) {
            let Some(ArrayValue::Complex32(mut data_arr)) = cell else {
                panic!("fixture DATA is defined");
            };
            let model_arr = ArrayD::from_shape_fn(IxDyn(data_arr.shape()).f(), |idx| {
                let s = (row * 13 + idx[1] * 5 + idx[0] * 3) as f32 * 0.01;
                Complex32::new(s.sin() * 0.25, s.cos() * 0.25)
            });
            data_arr -= &model_arr;
            ms.main_table_mut()
                .column_accessor_mut("MODEL_DATA")
                .unwrap()
                .set(row, Value::Array(ArrayValue::Complex32(model_arr)))
                .unwrap();
            manual_ms
                .main_table_mut()
                .column_accessor_mut("DATA")
                .unwrap()
                .set(row, Value::Array(ArrayValue::Complex32(data_arr)))
                .unwrap();
        }
        ms.main_table_mut()
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["MODEL_DATA"], &rows)
            .unwrap();
        manual_ms
            .main_table_mut()
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["DATA"], &rows)
            .unwrap();
    }

    let selection = MsSelection {
        spw: Some("1".into()),
        ..MsSelection::default()
    };
    let residual_opts = StatWtOptions {
        data_column: StatWtDataColumn::ResidualData,
        ..options()
    };
    let expected = run_with_selection(
        &manual,
        scratch.path(),
        &selection,
        &options(),
        1,
        usize::MAX,
    );
    let serial = run_with_selection(
        &source,
        scratch.path(),
        &selection,
        &residual_opts,
        1,
        usize::MAX,
    );
    assert_eq!(serial, expected, "residual serial vs manual subtraction");
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10)] {
        let parallel = run_with_selection(
            &source,
            scratch.path(),
            &selection,
            &residual_opts,
            threads,
            batch_bytes,
        );
        assert_eq!(
            parallel, serial,
            "residual packed {threads}T/{batch_bytes}B"
        );
    }
}

/// Classical per-row weights: exposure over the mean of the real and
/// imaginary population variances of each correlation's unflagged samples.
#[test]
fn default_weights_match_independent_moments() {
    let scratch = tempfile::tempdir().unwrap();
    let source = fixture(&scratch.path().join("source"));
    let input = MeasurementSet::open(&source).unwrap();
    let table = input.main_table();
    let rows = (0..table.row_count()).collect::<Vec<_>>();
    let read = |name| {
        table
            .column_accessor(name)
            .unwrap()
            .array_cells_owned_uncached(&rows)
            .unwrap()
    };
    let (data, flags) = (read("DATA"), read("FLAG"));
    let exposures = table
        .column_accessor("EXPOSURE")
        .unwrap()
        .scalar_cells_owned_for_rows(&rows)
        .unwrap();
    let result = run(&source, scratch.path(), &options(), 4, 64 << 10, true);
    let weights = &result.cells[0].1;
    let output_flags = &result.cells[4].1;
    let mut checked = 0;
    for row in rows {
        let (Some(ArrayValue::Complex32(data)), Some(ArrayValue::Bool(flags))) =
            (&data[row], &flags[row])
        else {
            panic!("fixture cells are defined");
        };
        let Some(ScalarValue::Float64(exposure)) = exposures[row] else {
            panic!("EXPOSURE is defined");
        };
        let (_, weight_bits) = weights[row].as_ref().expect("WEIGHT is written");
        let (_, flag_bits) = output_flags[row].as_ref().expect("FLAG is written");
        if flags.iter().all(|&flag| flag) {
            continue;
        }
        let [correlations, channels] = [data.shape()[0], data.shape()[1]];
        for correlation in 0..correlations {
            let unflagged = (0..channels)
                .filter(|&channel| !flags[[correlation, channel]])
                .map(|channel| data[[correlation, channel]])
                .collect::<Vec<_>>();
            let weight = f32::from_bits(weight_bits[correlation]);
            let rejected =
                (0..channels).all(|channel| flag_bits[channel * correlations + correlation] != 0);
            if unflagged.len() < 2 {
                assert_eq!(weight, 0.0, "row {row} correlation {correlation}");
                assert!(
                    rejected,
                    "row {row} correlation {correlation} stays unflagged"
                );
                continue;
            }
            let count = unflagged.len() as f64;
            let mean_re = unflagged.iter().map(|v| f64::from(v.re)).sum::<f64>() / count;
            let mean_im = unflagged.iter().map(|v| f64::from(v.im)).sum::<f64>() / count;
            let variance = unflagged
                .iter()
                .map(|v| {
                    exposure
                        * ((f64::from(v.re) - mean_re).powi(2)
                            + (f64::from(v.im) - mean_im).powi(2))
                })
                .sum::<f64>()
                / (2.0 * count);
            let expected = (exposure / variance) as f32;
            assert!(
                (weight - expected).abs() <= 1e-5 * expected,
                "row {row} correlation {correlation}: {weight} vs {expected}"
            );
            assert!(!rejected, "row {row} correlation {correlation} is flagged");
            checked += 1;
        }
    }
    assert!(checked > 1_000, "only {checked} weights checked");
}
