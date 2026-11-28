// SPDX-License-Identifier: LGPL-3.0-or-later
//! Actual CASA input MSs retain old cells while observe appends new rows.
use crate::predict_support;
use casa_core::measures::{EpochRef, MEpoch};
use casa_core::{ArrayValue, ScalarValue};
use casa_simulation::{ApplySpec, ObserveManySpec, Pointing, Simulator, SimulatorOptions};
use casa_tables::{Table, TableOptions};
use flate2::read::GzDecoder;
use serde_json::Value;
use std::path::Path;

fn copy(source: &Path, output: &Path) {
    std::fs::create_dir_all(output).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() == "table.lock" {
            continue;
        }
        if entry.path().is_dir() {
            copy(&entry.path(), &output.join(entry.file_name()));
        } else {
            std::fs::copy(entry.path(), output.join(entry.file_name())).unwrap();
        }
    }
}

fn compare(path: &Path, case: &Value) {
    let table = Table::open(TableOptions::new(path)).unwrap();
    let expected = case["after"]["rows"].as_array().unwrap();
    assert_eq!(table.row_count(), expected.len());
    for (row, expected) in expected.iter().enumerate() {
        for (column, key) in [
            ("FIELD_ID", "field"),
            ("TIME", "time"),
            ("INTERVAL", "interval"),
            ("EXPOSURE", "exposure"),
            ("SCAN_NUMBER", "scan_number"),
            ("OBSERVATION_ID", "observation_id"),
            ("STATE_ID", "state_id"),
            ("ARRAY_ID", "array_id"),
            ("DATA_DESC_ID", "data_desc_id"),
            ("FEED1", "feed1"),
            ("FEED2", "feed2"),
        ] {
            let value = table.cell_accessor(row, column).unwrap().scalar().unwrap();
            match value {
                ScalarValue::Int32(value) => assert_eq!(
                    i64::from(*value),
                    expected[key].as_i64().unwrap(),
                    "{column}"
                ),
                ScalarValue::Float64(value) => {
                    assert_eq!(*value, expected[key].as_f64().unwrap(), "{column}")
                }
                _ => panic!("unexpected scalar type"),
            }
        }
        for column in [
            "DATA",
            "MODEL_DATA",
            "CORRECTED_DATA",
            "FLAG",
            "WEIGHT",
            "SIGMA",
            "UVW",
        ] {
            let values = table.cell_accessor(row, column).unwrap().array().unwrap();
            let key = if column == "FLAG" {
                "flags".to_string()
            } else {
                column.to_lowercase()
            };
            let reference = expected[key].as_array().unwrap();
            match values {
                ArrayValue::Complex32(values) => {
                    for (index, reference) in reference.iter().enumerate() {
                        let value = values[[index % 4, index / 4]];
                        assert!(
                            (f64::from(value.re) - reference[0].as_f64().unwrap()).abs() < 1e-6,
                            "{column} row{row}"
                        );
                        assert!(
                            (f64::from(value.im) - reference[1].as_f64().unwrap()).abs() < 1e-6,
                            "{column} row{row}"
                        );
                    }
                }
                ArrayValue::Bool(values) => {
                    for (index, reference) in reference.iter().enumerate() {
                        assert_eq!(values[[index % 4, index / 4]], reference.as_bool().unwrap());
                    }
                }
                ArrayValue::Float32(values) => {
                    for (value, reference) in values.iter().zip(reference) {
                        assert_eq!(
                            f64::from(*value),
                            reference.as_f64().unwrap(),
                            "{column} row{row}"
                        );
                    }
                }
                ArrayValue::Float64(values) => {
                    for (value, reference) in values.iter().zip(reference) {
                        assert!(
                            (value - reference.as_f64().unwrap()).abs() < 1e-3,
                            "{column} row{row}"
                        );
                    }
                }
                _ => panic!("unexpected array type"),
            }
        }
        let ScalarValue::Bool(flag) = table
            .cell_accessor(row, "FLAG_ROW")
            .unwrap()
            .scalar()
            .unwrap()
        else {
            panic!("FLAG_ROW")
        };
        assert_eq!(*flag, expected["flag_row"].as_bool().unwrap());
    }
    for name in ["OBSERVATION", "STATE", "POINTING"] {
        let table = Table::open(TableOptions::new(path.join(name))).unwrap();
        assert_eq!(
            table.row_count(),
            case["after"]["metadata"][name]["rows"].as_u64().unwrap() as usize,
            "{name}"
        );
        compare_metadata(&table, &case["after"]["metadata"][name]["columns"]);
    }
}

fn compare_metadata(table: &Table, columns: &Value) {
    for (name, expected) in columns.as_object().unwrap() {
        for row in 0..table.row_count() {
            let cell = table.cell_accessor(row, name).unwrap();
            if matches!(
                table.schema().unwrap().column(name).unwrap().column_type(),
                casa_tables::ColumnType::Array(_)
            ) {
                let ArrayValue::Float64(values) = cell.array().unwrap() else {
                    panic!("unexpected array {name}")
                };
                use ndarray::Dimension;
                for (index, value) in values.indexed_iter() {
                    let reference = index
                        .slice()
                        .iter()
                        .fold(expected, |reference, index| &reference[*index]);
                    let tolerance = if name == "DIRECTION" || name == "TARGET" {
                        1e-9
                    } else {
                        1e-6
                    };
                    assert!(
                        (*value - reference[row].as_f64().unwrap()).abs() < tolerance,
                        "{name} row {row}: {value} != {}",
                        reference[row]
                    );
                }
            } else {
                let actual = match cell.scalar().unwrap() {
                    ScalarValue::Bool(value) => Value::from(*value),
                    ScalarValue::Int32(value) => Value::from(*value),
                    ScalarValue::Float64(value) => Value::from(*value),
                    ScalarValue::String(value) => Value::from(value.clone()),
                    other => panic!("unexpected {name}: {other:?}"),
                };
                assert_eq!(actual, expected[row], "{name} row {row}");
            }
        }
    }
}

fn tiled_payloads(path: &Path) -> Vec<(std::path::PathBuf, u64, Vec<u8>)> {
    use std::os::unix::fs::MetadataExt;

    let mut files: Vec<_> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().to_string_lossy().contains("_TSM"))
        .map(|path| {
            let inode = path.metadata().unwrap().ino();
            let bytes = std::fs::read(&path).unwrap();
            (path, inode, bytes)
        })
        .collect();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

#[test]
fn reopened_observe_and_observemany_match_actual_casa() {
    let fixture: Value = serde_json::from_reader(GzDecoder::new(
        &include_bytes!("data/sm_existing_append_casa.json.gz")[..],
    ))
    .unwrap();
    assert_eq!(fixture["casa_version"], "6.7.6.14");
    let inputs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/sm_existing_append");
    for (workers, case) in [1, 3].into_iter().flat_map(|workers| {
        fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(move |case| (workers, case))
    }) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("appended.ms");
        copy(&inputs.join("base.ms"), &path);
        let name = case["name"].as_str().unwrap();
        let original_tiles = (name == "one").then(|| tiled_payloads(&path));
        if name == "array_id" {
            let mut table = Table::open(TableOptions::new(&path)).unwrap();
            for row in 0..table.row_count() {
                table
                    .cell_accessor_mut(row, "ARRAY_ID")
                    .unwrap()
                    .set(casa_core::Value::Scalar(ScalarValue::Int32(7)))
                    .unwrap();
            }
            table.save(TableOptions::new(&path)).unwrap();
        }
        let mut sm = Simulator::open_from_ms(
            &path,
            SimulatorOptions {
                measures: casa_test_support::deterministic_measures_provider(),
                resources: predict_support::resources(workers, 2 << 30),
                now: MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
            },
        )
        .unwrap();
        sm.set_times(
            10.,
            false,
            MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
        )
        .unwrap();
        if name == "predict_then_append" {
            sm.predict(&casa_simulation::PredictSpec {
                images: Vec::new(),
                component_lists: vec![inputs.join("point.cl")],
                incremental: false,
            })
            .unwrap();
        }
        if name == "selected_corrupt_then_append" {
            sm.set_data(&[], &[1], "").unwrap();
            sm.set_apply(&ApplySpec {
                table: inputs.join("gain.cal").display().to_string(),
                kind: String::new(),
                interval_s: 0.,
                interp: "nearest".into(),
                calwt: false,
                spwmap: vec![-1],
                opacity: 0.,
            })
            .unwrap();
            sm.corrupt().unwrap();
        }
        let mut spec = predict_support::scan(
            if name == "missing_source" {
                "missing"
            } else {
                "target"
            },
            40.,
            60.,
        );
        spec.add_observation = matches!(name, "observation" | "many" | "array_id");
        spec.project = "continued".into();
        spec.observer = "CASA simulator".into();
        let result = if name == "many" {
            let mut many = ObserveManySpec::from(&spec);
            many.state.obs_mode = "OBSERVE_TARGET#ON_SOURCE".into();
            many.pointings.push(Pointing {
                source: "offset".into(),
                start_s: 60.,
                stop_s: 80.,
                direction: None,
            });
            sm.observe_many(&many)
        } else {
            sm.observe(&spec)
        };
        assert_eq!(
            result.is_ok(),
            case["returned"].as_bool().unwrap(),
            "{name}"
        );
        if name.starts_with("append_then_") {
            if name.contains("query") {
                let boundary = predict_support::REFERENCE_MJD * 86400. + 40.;
                let query = if name.ends_with("old") {
                    format!("TIME < {boundary}")
                } else if name.ends_with("new") {
                    format!("TIME >= {boundary}")
                } else {
                    "TIME < 0".into()
                };
                sm.set_data(&[], &[0], &query).unwrap();
            } else {
                sm.set_data(&[], &[0], "").unwrap();
            }
            sm.predict(&casa_simulation::PredictSpec {
                images: Vec::new(),
                component_lists: vec![inputs.join("point.cl")],
                incremental: name.ends_with("increment"),
            })
            .unwrap();
            if name.ends_with("corrupt") {
                sm.set_apply(&ApplySpec {
                    table: inputs.join("gain.cal").display().to_string(),
                    kind: String::new(),
                    interval_s: 0.,
                    interp: "nearest".into(),
                    calwt: false,
                    spwmap: vec![-1],
                    opacity: 0.,
                })
                .unwrap();
                sm.corrupt().unwrap();
            }
        }
        sm.close().unwrap();
        compare(&path, case);
        if let Some(original_tiles) = original_tiles {
            assert!(!original_tiles.is_empty());
            for (name, inode, bytes) in original_tiles {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(name.metadata().unwrap().ino(), inode, "{name:?}");
                assert_eq!(std::fs::read(&name).unwrap(), bytes, "{name:?}");
            }
        }
        if let Some(output) = std::env::var_os("CASA_RS_SIMULATION_APPEND_EXPORT") {
            copy(
                &path,
                &Path::new(&output).join(format!("w{workers}-{name}.ms")),
            );
        }
        println!("append {name}, W{workers}: DATA, quality, scratch and metadata match CASA");
    }
}

#[test]
fn append_noise_uses_physical_rows_and_close_failure_preserves_the_input() {
    use casa_simulation::NoiseSpec;
    use predict_support::{bits, data, read_main, scan, session};
    let directory = tempfile::tempdir().unwrap();
    let mut reference = None;
    for (name, reopened, workers) in [
        ("one", false, 1),
        ("reopened", true, 1),
        ("workers", true, 3),
    ] {
        let path = directory.path().join(format!("{name}.ms"));
        let resources = predict_support::resources(workers, 2 << 30);
        let mut sm = session(&path, "ALMA", "XX XY YX YY", resources);
        sm.observe(&scan("target", 0., 40.)).unwrap();
        if reopened {
            sm.close().unwrap();
            sm = Simulator::open_from_ms(
                &path,
                SimulatorOptions {
                    measures: casa_test_support::deterministic_measures_provider(),
                    resources,
                    now: MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
                },
            )
            .unwrap();
            sm.set_times(
                10.,
                false,
                MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
            )
            .unwrap();
        }
        sm.observe(&scan("offset", 40., 60.)).unwrap();
        sm.set_noise(&NoiseSpec::simple(0.1)).unwrap();
        sm.corrupt().unwrap();
        sm.close().unwrap();
        let actual = bits(&data(&read_main(&path).0));
        if let Some(reference) = &reference {
            assert_eq!(
                &actual, reference,
                "{name}: appended noise restarts its physical row counter"
            );
        } else {
            reference = Some(actual);
        }
    }
    let path = directory.path().join("reopened.ms");
    let before = casa_test_support::ms_digest::measurement_set_manifest(&path);
    let mut sm = Simulator::open_from_ms(
        &path,
        SimulatorOptions {
            measures: casa_test_support::deterministic_measures_provider(),
            resources: predict_support::resources(
                1,
                casa_imaging_runtime::process_cache_bytes() + (1 << 20),
            ),
            now: MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
        },
    )
    .unwrap();
    sm.observe(&scan("target", 60., 80.)).unwrap();
    assert!(sm.close().unwrap_err().admission_refused().is_some());
    assert_eq!(
        before,
        casa_test_support::ms_digest::measurement_set_manifest(&path)
    );
}

#[test]
fn encoded_append_refuses_staging_memory_and_changed_geometry_before_publication() {
    use casa_test_support::ms_digest::measurement_set_manifest;

    let directory = tempfile::tempdir().unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/sm_existing_append/base.ms");
    for (name, budget, error) in [
        ("insufficient-staging", 8 << 20, "resource policy"),
        ("replaced-feed", 64 << 20, "Feed changed"),
    ] {
        let path = directory.path().join(format!("{name}.ms"));
        copy(&fixture, &path);
        let mut sm = Simulator::open_from_ms(
            &path,
            SimulatorOptions {
                measures: casa_test_support::deterministic_measures_provider(),
                resources: predict_support::resources(1, budget),
                now: MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
            },
        )
        .unwrap();
        sm.set_times(
            10.,
            false,
            MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
        )
        .unwrap();
        sm.observe(&predict_support::scan("target", 40., 60.))
            .unwrap();
        if name == "replaced-feed" {
            let feed = path.join("FEED");
            let displaced = directory.path().join("original-feed");
            std::fs::rename(&feed, &displaced).unwrap();
            copy(&displaced, &feed);
        }
        let before = measurement_set_manifest(&path);
        let refused = sm.close().expect_err(name);
        assert!(refused.message().contains(error), "{refused}");
        assert_eq!(
            refused.admission_refused().is_some(),
            name == "insufficient-staging"
        );
        assert_eq!(measurement_set_manifest(&path), before);
        assert!(std::fs::read_dir(directory.path()).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".simulation-append-")
        }));
    }
}

fn ordinary_append(path: &Path, memory: u64) -> Simulator {
    let mut sm = Simulator::open_from_ms(
        path,
        SimulatorOptions {
            measures: casa_test_support::deterministic_measures_provider(),
            resources: predict_support::resources(1, memory),
            now: MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
        },
    )
    .unwrap();
    sm.set_times(
        10.,
        false,
        MEpoch::from_mjd(predict_support::REFERENCE_MJD, EpochRef::UTC),
    )
    .unwrap();
    sm
}

fn casa_append_fixture() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/sm_existing_append/base.ms")
}

fn casa_one_result() -> Value {
    let fixture: Value = serde_json::from_reader(GzDecoder::new(
        &include_bytes!("data/sm_existing_append_casa.json.gz")[..],
    ))
    .unwrap();
    fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == "one")
        .unwrap()
        .clone()
}

#[test]
fn append_does_not_modify_a_siblings_shared_managers() {
    use casa_test_support::ms_digest::measurement_set_manifest;

    let root = tempfile::tempdir().unwrap();
    let fixture = casa_append_fixture();
    let expected = casa_one_result();
    for manager in ["table.f2", "POINTING/table.f0"] {
        for soft_link in [false, true] {
            let test = tempfile::tempdir_in(root.path()).unwrap();
            let sibling = test.path().join("sibling.ms");
            let target = test.path().join("target.ms");
            copy(&fixture, &sibling);
            copy(&fixture, &target);
            let before = measurement_set_manifest(&sibling);
            std::fs::remove_file(target.join(manager)).unwrap();
            if soft_link {
                std::os::unix::fs::symlink(sibling.join(manager), target.join(manager)).unwrap();
            } else {
                std::fs::hard_link(sibling.join(manager), target.join(manager)).unwrap();
            }
            let mut sm = ordinary_append(&target, 512 << 20);
            sm.observe(&predict_support::scan("target", 40., 60.))
                .unwrap();
            sm.close().unwrap();
            assert_eq!(measurement_set_manifest(&sibling), before, "{manager}");
            let neighbor = Table::open(TableOptions::new(&sibling)).unwrap();
            assert_eq!(neighbor.row_count(), 144);
            compare(&target, &expected);
        }
    }
}

#[test]
fn append_preserves_supported_multifile_input() {
    use casa_test_support::ms_digest::measurement_set_manifest;

    let root = tempfile::tempdir().unwrap();
    let fixture = casa_append_fixture();
    let expected = casa_one_result();
    for (name, table) in [("main", ""), ("pointing", "POINTING")] {
        let target = root.path().join(format!("{name}.ms"));
        copy(&fixture, &target);
        Table::pack_staged_multifile(&target.join(table), 4096).unwrap();
        assert!(target.join(table).join("table.mf").is_file());
        let input = Table::open(TableOptions::new(&target)).unwrap();
        assert_eq!(input.row_count(), 144);
        let before = measurement_set_manifest(&target);
        let mut sm = ordinary_append(&target, 512 << 20);
        sm.observe(&predict_support::scan("target", 40., 60.))
            .unwrap();
        if name == "main" {
            sm.close().unwrap();
            compare(&target, &expected);
        } else {
            let refused = sm.close().unwrap_err();
            assert!(refused.message().contains(
                "append simulated observations: storage error: format mismatch: this write would change the MultiFile storage layout"
            ), "{refused}");
            assert_eq!(measurement_set_manifest(&target), before);
        }
    }
}

#[test]
fn append_remains_admitted_with_a_long_donor() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("long.ms");
    copy(&casa_append_fixture(), &target);
    let mut sm = ordinary_append(&target, 128 << 20);
    sm.observe(&predict_support::scan("target", 80., 6080.))
        .unwrap();
    sm.close().unwrap();
    let main = Table::open(TableOptions::new(&target)).unwrap();
    assert_eq!(main.row_count(), 144 + 600 * 36);
    let pointing = Table::open(TableOptions::new(target.join("POINTING"))).unwrap();
    assert_eq!(pointing.row_count(), 32 + 600 * 8);
    for row in [144, main.row_count() - 1] {
        assert_eq!(
            main.cell_accessor(row, "SCAN_NUMBER")
                .unwrap()
                .scalar()
                .unwrap(),
            &ScalarValue::Int32(3)
        );
        assert_eq!(
            main.cell_accessor(row, "DATA_DESC_ID")
                .unwrap()
                .scalar()
                .unwrap(),
            &ScalarValue::Int32(0)
        );
    }
}

#[test]
fn append_waits_for_a_coherent_feed_descriptor() {
    use casa_core::Value as TableValue;
    use casa_tables::TableWriteLock;
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    const CHILD: &str = "CASA_RS_SIM_APPEND_FEED_TEST";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let mut lock = TableWriteLock::acquire_to_reread(path, 1).unwrap();
        let table = Table::open(TableOptions::new(path)).unwrap();
        let mut rows = table.rows().unwrap().to_vec();
        for row in &mut rows {
            row.upsert("FEED_ID", TableValue::Scalar(ScalarValue::Int32(1)));
        }
        let mut edit = table.prepare_record_append(&rows, &mut lock).unwrap();
        println!("feed write ready");
        std::io::stdout().flush().unwrap();
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "publish");
        edit.publish().unwrap();
        edit.synchronize().unwrap();
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("feed.ms");
    copy(&casa_append_fixture(), &target);
    let mut sm = ordinary_append(&target, 512 << 20);
    let feed = target.join("FEED");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "existing_append::append_waits_for_a_coherent_feed_descriptor",
            "--nocapture",
        ])
        .env(CHILD, &feed)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let ready = std::io::Read::by_ref(&mut output)
        .lines()
        .any(|line| line.unwrap().contains("feed write ready"));
    assert!(ready, "FEED writer did not acquire its lock");
    let spec = predict_support::scan("target", 40., 60.);
    let held = sm.observe(&spec);
    child.stdin.take().unwrap().write_all(b"publish\n").unwrap();
    std::io::copy(&mut output, &mut std::io::sink()).unwrap();
    assert!(child.wait().unwrap().success());
    assert!(
        held.expect_err("observe opened a FEED descriptor while a writer held it")
            .message()
            .contains("FEED")
    );
    sm.observe(&spec).unwrap();
    sm.close().unwrap();
    let table = Table::open(TableOptions::new(&target)).unwrap();
    let ids = table
        .column_accessor("FEED1")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert!(ids[144..].contains(&Some(ScalarValue::Int32(1))));
}
