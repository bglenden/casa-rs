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

fn unpack(root: &Path, name: &str) {
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures")
        .join(name);
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(archive).unwrap(),
    ))
    .unpack(root)
    .unwrap();
}

#[test]
fn msv4_selector_error_names_only_supported_filters() {
    let root = tempfile::tempdir().unwrap();
    unpack(root.path(), "ms_trial/ms_trial.ps.zarr.tgz");
    let path = root.path().join("ms_trial.ps.zarr");
    for selection in [
        MsSelection {
            array: Some("0".into()),
            ..MsSelection::new()
        },
        MsSelection {
            observation: Some("0".into()),
            ..MsSelection::new()
        },
    ] {
        let error = estimate_statwt_msv4(&path, &selection, &options(), true, false).unwrap_err();
        let casa_observation::ObservationError::Unsupported { what } = error else {
            panic!("unexpected error: {error}");
        };
        assert!(
            !what.contains("array") && !what.contains("observation"),
            "{what}"
        );
    }
}

/// The groups share the time axis and field names, but their different
/// phase centres give A and B distinct catalogue IDs in the model group.
#[test]
fn msv4_residual_refuses_misaligned_model_before_backup() {
    use casa_ms::observation_io::Msv4FlagVersions;
    use serde_json::{Value, json};
    use std::fs;

    let root = tempfile::tempdir().unwrap();
    unpack(root.path(), "ms_trial/ms_trial.ps.zarr.tgz");
    let path = root.path().join("ms_trial.ps.zarr");
    let dataset = path.join("ms_trial_0");
    let base = dataset.join("field_and_source_base_xds");
    let model = dataset.join("field_and_source_model_xds");
    let metadata = |dir: &Path| -> Value {
        serde_json::from_slice(&fs::read(dir.join("zarr.json")).unwrap()).unwrap()
    };
    let publish = |dir: &Path, mut meta: Value| {
        meta.as_object_mut()
            .unwrap()
            .remove("consolidated_metadata");
        fs::write(dir.join("zarr.json"), meta.to_string()).unwrap();
    };
    let names = |dir: &Path, count: usize| {
        let mut meta = metadata(dir);
        meta["shape"] = json!([count]);
        meta["chunk_grid"]["configuration"]["chunk_shape"] = json!([count]);
        meta["data_type"]["configuration"]["length_bytes"] = json!(4);
        meta["codecs"] = json!([meta["codecs"][0]]);
        publish(dir, meta);
        let data: Vec<_> = [u32::from(b'A'), u32::from(b'B')]
            .into_iter()
            .cycle()
            .take(count)
            .flat_map(u32::to_le_bytes)
            .collect();
        fs::write(dir.join("c/0"), data).unwrap();
    };
    names(&dataset.join("field_name"), 12);
    names(&base.join("field_name"), 2);
    names(&base.join("source_name"), 2);
    let directions = base.join("FIELD_PHASE_CENTER_DIRECTION");
    let mut meta = metadata(&directions);
    meta["shape"] = json!([2, 2]);
    meta["chunk_grid"]["configuration"]["chunk_shape"] = json!([2, 2]);
    meta["codecs"] = json!([meta["codecs"][0]]);
    publish(&directions, meta);
    publish(&base, metadata(&base));
    copy_dir(&base, &model);
    for (dir, longitude) in [(&base, 0.1f64), (&model, 0.2)] {
        let bytes: Vec<_> = [longitude, 0.5, longitude + 0.01, 0.5]
            .into_iter()
            .flat_map(f64::to_le_bytes)
            .collect();
        fs::write(dir.join("FIELD_PHASE_CENTER_DIRECTION/c/0/0"), bytes).unwrap();
    }
    let mut meta = metadata(&dataset);
    let groups = &mut meta["attributes"]["data_groups"];
    groups["model"] = groups["base"].clone();
    groups["model"]["field_and_source"] = json!("field_and_source_model_xds");
    publish(&dataset, meta);
    let opts = StatWtOptions {
        data_column: StatWtDataColumn::ResidualData,
        ..options()
    };
    let run = |field: &str, preview| {
        let selection = MsSelection {
            field: Some(field.into()),
            ..MsSelection::new()
        };
        estimate_statwt_msv4(&path, &selection, &opts, preview, true)
    };
    // 0 and 2 both select A, hence identical non-contiguous grid runs.
    run("0,2", true).unwrap();
    for field in ["0,3", "0,1,2", "0,2,3"] {
        let err = run(field, false).unwrap_err();
        assert!(
            matches!(err, casa_observation::ObservationError::InvalidBatch { ref reason } if reason.contains("model") && reason.contains("time")),
            "{err}"
        );
        assert!(
            Msv4FlagVersions::open(&path)
                .unwrap()
                .list()
                .unwrap()
                .is_empty()
        );
    }
}

/// Give the two groups independent, single-chunk payloads. Every occupied
/// slot has a different variance so a permutation cannot pass on counts.
fn check_sparse_statwt(
    base_gap: Option<usize>,
    corrected_gap: Option<usize>,
    base_cells: &[usize],
) {
    const PADDING: [u8; 4] = 0x7fc0_0003_u32.to_le_bytes();
    use casa_ms::observation_io::{FlagMerge, Msv4FlagVersions};
    use serde_json::{Value, json};
    use std::fs;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    unpack(root, "ms_trial/ms_trial.ps.zarr.tgz");
    let path = root.join("ms_trial.ps.zarr");
    let dataset = path.join("ms_trial_0");
    let header = dataset.join("zarr.json");
    let mut meta: Value = serde_json::from_slice(&fs::read(&header).unwrap()).unwrap();
    meta.as_object_mut()
        .unwrap()
        .remove("consolidated_metadata");
    let groups = &mut meta["attributes"]["data_groups"];
    groups["corrected"] = groups["base"].clone();
    let chunk = |name: &str| dataset.join(name).join("c/0/0/0/0");
    let read = |name: &str| fs::read(chunk(name)).unwrap();
    for (group, gap, scale) in [("base", base_gap, 2.), ("corrected", corrected_gap, 1.)] {
        let mut data = Vec::new();
        let mut weights = Vec::new();
        let mut flags = Vec::new();
        for slot in 0..120 {
            let pad = Some(slot) == gap;
            for chan in 0..8 {
                let value = if pad {
                    f32::NAN
                } else {
                    scale * ((slot + 1) * chan) as f32
                };
                for _ in 0..4 {
                    data.extend(value.to_le_bytes().repeat(2));
                    weights.extend(if pad { f32::NAN } else { 7.0 }.to_le_bytes());
                    flags.push(u8::from(pad || (group == "base" && slot == 17)));
                }
            }
        }
        if group == "base" {
            for &cell in base_cells {
                weights[cell * 4..cell * 4 + 4].copy_from_slice(&PADDING);
            }
        }
        for (role, bytes) in [
            ("correlated_data", data),
            ("weight", weights),
            ("flag", flags),
        ] {
            let source = groups["base"][role].as_str().unwrap();
            let mut array: Value =
                serde_json::from_slice(&fs::read(dataset.join(source).join("zarr.json")).unwrap())
                    .unwrap();
            array["chunk_grid"]["configuration"]["chunk_shape"] = array["shape"].clone();
            array["codecs"] = json!([array["codecs"][0]]);
            let name = format!("{role}_{group}");
            fs::create_dir_all(chunk(&name).parent().unwrap()).unwrap();
            fs::write(dataset.join(&name).join("zarr.json"), array.to_string()).unwrap();
            fs::write(chunk(&name), bytes).unwrap();
            groups[group][role] = json!(name);
        }
    }
    fs::write(header, meta.to_string()).unwrap();
    let opts = StatWtOptions {
        data_column: StatWtDataColumn::Corrected,
        weight_range: Some([0.0, 0.03]),
        ..options()
    };
    let untouched = [
        "correlated_data_base",
        "correlated_data_corrected",
        "flag_corrected",
        "weight_corrected",
    ];
    let before = untouched.map(read);
    let original = read("flag_base");
    let mut expected_flags = original.clone();
    let mut expected_weights = read("weight_base");
    let run =
        |preview| estimate_statwt_msv4(&path, &MsSelection::new(), &opts, preview, true).unwrap();
    let preview = run(true);
    assert_eq!(read("flag_base"), original);
    assert_eq!(read("weight_base"), expected_weights);
    assert_eq!(untouched.map(read), before);
    assert!(
        Msv4FlagVersions::open(&path)
            .unwrap()
            .list()
            .unwrap()
            .is_empty()
    );

    for slot in 0..120 {
        if [base_gap, corrected_gap].contains(&Some(slot)) {
            continue;
        }
        // Both components are (slot+1) times 0..7, population variance 5.25.
        let weight = (1.0 / (5.25 * ((slot + 1) as f64).powi(2))) as f32;
        let rejected = weight > 0.03;
        if rejected {
            expected_flags[slot * 32..(slot + 1) * 32].fill(1);
        }
        let stored = if rejected { 0.0 } else { weight };
        expected_weights[slot * 128..(slot + 1) * 128]
            .copy_from_slice(&stored.to_le_bytes().repeat(32));
    }
    for &cell in base_cells {
        expected_flags[cell] = original[cell];
        expected_weights[cell * 4..cell * 4 + 4].copy_from_slice(&PADDING);
    }
    assert_eq!(run(false), preview);
    let check_slots = |name: &str, expected: &[u8], stride: usize| {
        let actual = read(name);
        assert_eq!(actual.len(), expected.len());
        for (slot, (got, want)) in actual
            .chunks(stride)
            .zip(expected.chunks(stride))
            .enumerate()
        {
            assert_eq!(got, want, "{name} slot {slot}");
        }
    };
    check_slots("flag_base", &expected_flags, 32);
    check_slots("weight_base", &expected_weights, 128);
    assert_eq!(untouched.map(read), before);
    let versions = Msv4FlagVersions::open(&path).unwrap();
    let saved = versions.list().unwrap();
    assert_eq!(saved.len(), 1);
    versions
        .restore(&saved[0].name, FlagMerge::Replace)
        .unwrap();
    check_slots("flag_base", &original, 32);
    check_slots("weight_base", &expected_weights, 128);
    assert_eq!(untouched.map(read), before);
}

#[test]
fn msv4_statwt_matches_slots_across_different_gaps() {
    check_sparse_statwt(Some(13), Some(1), &[]);
}

#[test]
fn msv4_statwt_skips_unpaired_base_slots() {
    check_sparse_statwt(None, Some(1), &[]);
}

#[test]
fn msv4_statwt_skips_unpaired_corrected_slots() {
    check_sparse_statwt(Some(1), None, &[]);
}

#[test]
fn msv4_statwt_preserves_partially_padded_spectra() {
    // One cell in a rejected slot, one in a preflagged slot, and a whole
    // correlation in an otherwise valid slot. Keep the exact NaN payload.
    let mut cells = vec![2, 17 * 32 + 1];
    cells.extend((0..8).map(|chan| 13 * 32 + chan * 4 + 1));
    check_sparse_statwt(None, None, &cells);
}

/// Unpack the 1,058-row casacore fixture (spectral windows of 64 and 1
/// channels, four correlations, partial flags) and replace its visibilities
/// and exposures with reproducible noise so every bin has a finite variance.
fn fixture(root: &Path) -> PathBuf {
    unpack(root, "mssel_test_small.ms.tgz");
    // StatWtMs identifies write locks by canonical table path, including under symlinked TMPDIR.
    let path = root.join("mssel_test_small.ms").canonicalize().unwrap();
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
type Columns = BTreeMap<&'static str, Vec<Option<CellBits>>>;

/// Every output cell as exact bits, plus the summary bits.
#[derive(Debug, PartialEq)]
struct Snapshot {
    summary: [u64; 2],
    cells: Columns,
    flag_row: Vec<Option<ScalarValue>>,
}

fn output_cells(path: &Path) -> (Columns, Vec<Option<ScalarValue>>) {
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
            (name, values)
        })
        .collect();
    let flag_row = table
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned_for_rows(&rows)
        .unwrap();
    (cells, flag_row)
}

fn run(
    source: &Path,
    spw: Option<&str>,
    options: &StatWtOptions,
    threads: usize,
    batch_bytes: usize,
    write: bool,
) -> Snapshot {
    let path = source.with_file_name("run.ms");
    copy_dir(source, &path);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    let summary = pool.install(|| {
        let mut locks = write.then(|| StatWtMs::write_locks(std::slice::from_ref(&path)).unwrap());
        let mut ms = StatWtMs::open(&path, false).unwrap();
        let selection = ms
            .select(&MsSelection {
                spw: spw.map(str::to_owned),
                ..Default::default()
            })
            .unwrap();
        let summary =
            estimate_in_batches(&mut ms, &selection, options, locks.as_mut(), batch_bytes).unwrap();
        drop(ms);
        for lock in locks.into_iter().flat_map(BTreeMap::into_values) {
            lock.release().unwrap();
        }
        summary
    });
    let (cells, flag_row) = output_cells(&path);
    std::fs::remove_dir_all(&path).unwrap();
    Snapshot {
        summary: [summary.mean.to_bits(), summary.variance.to_bits()],
        cells,
        flag_row,
    }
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
    let pass = |threads, bytes, write| run(&source, None, &options, threads, bytes, write);
    let serial = pass(1, usize::MAX, true);
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10), (3, 1)] {
        let parallel = pass(threads, batch_bytes, true);
        assert!(
            parallel == serial,
            "{name}: {threads} threads with {batch_bytes}-byte batches differ from serial"
        );
    }
    let preview = pass(4, 64 << 10, false);
    assert_eq!(preview.summary, serial.summary, "{name}: preview summary");
    let (before, flag_row) = output_cells(&source);
    assert_eq!(preview.flag_row, flag_row, "{name}: preview wrote FLAG_ROW");
    for column in OUTPUT_ARRAYS {
        assert!(
            preview.cells[column] == before[column],
            "{name}: preview wrote {column}"
        );
    }
    let spectral = !matches!(options.channel_bin, StatWtChannelBin::Window);
    for column in OUTPUT_ARRAYS {
        if column == "FLAG" || (!spectral && column.ends_with("_SPECTRUM")) {
            continue;
        }
        let written = &serial.cells[column];
        assert!(written != &before[column], "{name}: unchanged {column}");
        assert!(
            written.iter().all(Option::is_some),
            "{name}: undefined {column}"
        );
    }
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
fn fit_half_requires_support_for_both_visibility_components() {
    for lower in [true, false] {
        let estimator = StatWtAlgorithm::FitToHalf {
            center: casa_lattices::robust_statistics::FitHalfCenter::Zero,
            lower,
        };
        let outside = if lower { 1.0 } else { -1.0 };
        let weight = |real, imaginary| {
            let samples = [
                (Complex32::new(outside, outside), 1.0),
                (Complex32::new(real, imaginary), 1.0),
            ];
            estimator.variance(&samples).recip()
        };
        assert_eq!(weight(outside, -outside), 0.0);
        assert_eq!(weight(-outside, outside), 0.0);
        assert_eq!(weight(outside, outside), 0.0);
        assert_eq!(weight(-outside, -outside), 1.0);
        // Zero lies on the selected side for either choice of half.
        assert_eq!(weight(0.0, -outside), 2.0);
    }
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
    // SPW 1 is the only 64-channel window. Do not reuse the selector under test.
    let (before, expected_rows) = output_cells(&source);
    let flags = &before["FLAG"];
    let selected = |row: usize| flags[row].as_ref().unwrap().0 == [4, 64];
    let find_row = |all_flagged: bool| {
        (0..flags.len())
            .find(|&row| {
                selected(row)
                    && flags[row].as_ref().unwrap().1.iter().all(|&b| b == 1) == all_flagged
            })
            .unwrap()
    };
    let stale = [find_row(true), find_row(false)];
    {
        let mut ms = MeasurementSet::open(&source).unwrap();
        let table = ms.main_table_mut();
        for (row, correct) in stale.into_iter().zip([true, false]) {
            assert_eq!(expected_rows[row], Some(ScalarValue::Bool(correct)));
            table
                .column_accessor_mut("FLAG_ROW")
                .unwrap()
                .set(row, Value::Scalar(ScalarValue::Bool(!correct)))
                .unwrap();
        }
        table
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["FLAG_ROW"], &stale)
            .unwrap();
    }
    let (_, corrupted) = output_cells(&source);
    for row in stale {
        assert_ne!(
            corrupted[row], expected_rows[row],
            "fixture FLAG_ROW at row {row} is not stale"
        );
    }
    let pass = |threads, bytes| run(&source, Some("1"), &options(), threads, bytes, true);
    let serial = pass(1, usize::MAX);
    assert_eq!(
        serial.flag_row, expected_rows,
        "only the stale row flags should change"
    );
    assert!(
        &serial.cells["FLAG"] == flags,
        "SPW 1 reconciliation changed sample flags"
    );
    for column in ["WEIGHT", "SIGMA"] {
        assert!(
            serial.cells[column] != before[column],
            "no {column} updates"
        );
        for row in (0..flags.len()).filter(|&row| !selected(row)) {
            assert_eq!(
                serial.cells[column][row], before[column][row],
                "unselected {column} row {row}"
            );
        }
    }
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10)] {
        let parallel = pass(threads, batch_bytes);
        assert!(parallel == serial, "spw 1 packed {threads}T/{batch_bytes}B");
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
    let (initialized, _) = output_cells(&source);
    for combine in [false, true] {
        let opts = StatWtOptions {
            combine: StatWtCombine {
                correlations: combine,
                ..StatWtCombine::default()
            },
            weight_range: Some([0.5, 50.0]),
            ..options()
        };
        let serial = run(&source, None, &opts, 1, usize::MAX, true);
        let parallel = run(&source, None, &opts, 4, 64 << 10, true);
        assert!(parallel == serial, "preexisting spectrum combine={combine}");
        for column in ["WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"] {
            assert!(
                initialized[column].iter().all(Option::is_some),
                "uninitialized {column}"
            );
            assert!(
                serial.cells[column] != initialized[column],
                "unchanged {column} combine={combine}"
            );
        }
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

    let manual = source.with_file_name("manual.ms");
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

    let residual_opts = StatWtOptions {
        data_column: StatWtDataColumn::ResidualData,
        ..options()
    };
    let pass = |source: &Path, opts: &StatWtOptions, threads, bytes| {
        run(source, Some("1"), opts, threads, bytes, true)
    };
    let expected = pass(&manual, &options(), 1, usize::MAX);
    let serial = pass(&source, &residual_opts, 1, usize::MAX);
    assert!(serial == expected, "residual serial vs manual subtraction");
    let raw = pass(&source, &options(), 1, usize::MAX);
    assert!(
        raw.cells["WEIGHT"] != serial.cells["WEIGHT"],
        "model subtraction had no effect"
    );
    for (threads, batch_bytes) in [(4, usize::MAX), (4, 64 << 10)] {
        let parallel = pass(&source, &residual_opts, threads, batch_bytes);
        assert!(
            parallel == serial,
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
    let result = run(&source, None, &options(), 4, 64 << 10, true);
    let weights = &result.cells["WEIGHT"];
    let output_flags = &result.cells["FLAG"];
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
