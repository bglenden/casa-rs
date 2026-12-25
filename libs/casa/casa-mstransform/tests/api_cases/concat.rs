// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical task regressions using the same CASA-generated MS slices as the CLI.

use std::path::Path;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::{
    MeasurementSet, SubtableId, initial_model_visibility,
    subtables::{get_array, get_i32},
};
use casa_mstransform::concat::{ConcatRequest, concat};
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
use serde_json::json;

fn fixtures() -> (tempfile::TempDir, ConcatRequest) {
    let root = tempfile::tempdir().unwrap();
    tar::Archive::new(flate2::read::GzDecoder::new(
        &include_bytes!("../../../../casacore/casa-ms/tests/fixtures/concat/concat_inputs.tar.gz")
            [..],
    ))
    .unpack(root.path())
    .unwrap();
    let request = serde_json::from_value(json!({
        "vis": [root.path().join("seven.ms"), root.path().join("twelve.ms")],
        "concatvis": root.path().join("combined.ms"),
        "freqtol":"", "dirtol":"", "respectname":false, "timesort":false,
        "copypointing":true, "visweightscale":[0.25, 4.0], "forcesingleephemfield":"",
    }))
    .unwrap();
    (root, request)
}

fn remove_scratch(path: &Path) {
    let mut main = Table::open(TableOptions::new(path)).unwrap();
    main.remove_columns_in_place(&["MODEL_DATA", "CORRECTED_DATA"])
        .unwrap();
}

fn history(path: &Path) -> usize {
    Table::open(TableOptions::new(path.join("HISTORY")))
        .unwrap()
        .row_count()
}

#[test]
fn scratch_union_preserves_existing_cells_and_seeds_missing_rows_on_either_side() {
    for missing in [0, 1] {
        let (_root, request) = fixtures();
        let path = &request.vis[missing];
        remove_scratch(path);
        let before = request.vis.iter().map(|p| history(p)).collect::<Vec<_>>();
        let mut rows = 0;
        let mut pointings = 0;
        for path in &request.vis {
            let source = MeasurementSet::open(path).unwrap();
            rows += source.row_count();
            pointings += source.subtable(SubtableId::Pointing).unwrap().row_count();
        }
        assert!(rows > 0 && pointings > 0);
        let report = concat(&request).unwrap();
        assert_eq!((report.rows, report.samples), (rows, rows));
        let output = MeasurementSet::open(&request.concatvis).unwrap();
        let main = output.main_table();
        assert_eq!(main.row_count(), rows);
        assert_eq!(
            output.subtable(SubtableId::Pointing).unwrap().row_count(),
            pointings
        );
        let mut first = 0;
        let canonical =
            |p: &std::path::Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        let path_canon = canonical(path);
        let first_canon = canonical(&request.vis[0]);
        for source in report.inputs {
            let source_canon = canonical(&source);
            let original = MeasurementSet::open(&source).unwrap();
            let row_count = original.row_count();
            let new = source_canon == path_canon;
            let input = original.main_table();
            assert_eq!(input.schema().unwrap().contains_column("MODEL_DATA"), !new);
            let factor: f32 = if source_canon == first_canon {
                0.25
            } else {
                4.0
            };
            for row in 0..row_count {
                let out = first + row;
                for col in ["DATA", "CORRECTED_DATA", "MODEL_DATA"] {
                    let actual = get_array(main, out, col).unwrap();
                    if new && col == "MODEL_DATA" {
                        let dd = get_i32(main, out, "DATA_DESC_ID").unwrap() as usize;
                        let pol = output
                            .data_description()
                            .unwrap()
                            .polarization_id(dd)
                            .unwrap();
                        let types = output
                            .polarization()
                            .unwrap()
                            .corr_type(pol as usize)
                            .unwrap();
                        let ArrayValue::Complex32(values) = actual else {
                            panic!("model must be complex")
                        };
                        for (i, value) in values.indexed_iter() {
                            assert_eq!(*value, initial_model_visibility(types[i[0]]));
                        }
                    } else {
                        let name = if new { "DATA" } else { col };
                        assert_eq!(actual, get_array(input, row, name).unwrap());
                    }
                }
                for col in ["WEIGHT", "SIGMA", "SIGMA_SPECTRUM"] {
                    let ArrayValue::Float32(expected) = get_array(input, row, col).unwrap() else {
                        panic!()
                    };
                    let ArrayValue::Float32(actual) = get_array(main, out, col).unwrap() else {
                        panic!()
                    };
                    let scale = if col == "WEIGHT" {
                        factor
                    } else {
                        factor.sqrt().recip()
                    };
                    assert_eq!(actual, &(expected * scale));
                }
            }
            first += row_count;
        }
        assert_eq!(
            request.vis.iter().map(|p| history(p)).collect::<Vec<_>>(),
            before
        );
    }
}

fn power(path: &Path, antenna: i32) {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("ANTENNA_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("SPECTRAL_WINDOW_ID", PrimitiveType::Int32),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(antenna))),
            RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
        ]))
        .unwrap();
    let mut main = Table::open(TableOptions::new(path)).unwrap();
    table
        .save(TableOptions::new(path.join("SYSPOWER")))
        .unwrap();
    main.keywords_mut()
        .upsert("SYSPOWER", Value::table_ref("././SYSPOWER"));
    main.save_keywords_atomically(path).unwrap();
}

fn attach_physical_asdm(path: &Path, station_name: &str, ant_name: &str) {
    let mut station = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap(),
    );
    station
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "stationId",
                Value::Scalar(ScalarValue::String("Station_0".into())),
            ),
            RecordField::new(
                "name",
                Value::Scalar(ScalarValue::String(station_name.into())),
            ),
        ]))
        .unwrap();
    let mut antenna = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::scalar("antennaId", PrimitiveType::String),
            ColumnSchema::scalar("stationId", PrimitiveType::String),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap(),
    );
    antenna
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "antennaId",
                Value::Scalar(ScalarValue::String("Antenna_0".into())),
            ),
            RecordField::new(
                "stationId",
                Value::Scalar(ScalarValue::String("Station_0".into())),
            ),
            RecordField::new("name", Value::Scalar(ScalarValue::String(ant_name.into()))),
        ]))
        .unwrap();
    let mut main = Table::open(TableOptions::new(path)).unwrap();
    station
        .save(TableOptions::new(path.join("ASDM_STATION")))
        .unwrap();
    antenna
        .save(TableOptions::new(path.join("ASDM_ANTENNA")))
        .unwrap();
    main.keywords_mut()
        .upsert("ASDM_STATION", Value::table_ref("././ASDM_STATION"));
    main.keywords_mut()
        .upsert("ASDM_ANTENNA", Value::table_ref("././ASDM_ANTENNA"));
    main.save_keywords_atomically(path).unwrap();
}

#[test]
fn preserves_antenna_mapping_and_merges_asdm_tables_relationally() {
    let (_root, mut request) = fixtures();
    remove_scratch(&request.vis[0]);
    request.copypointing = false;
    for (idx, path) in request.vis.iter().enumerate() {
        power(path, 0);
        attach_physical_asdm(
            path,
            if idx == 0 { "PAD_7M" } else { "PAD_12M" },
            if idx == 0 { "CM01" } else { "DV01" },
        );
    }
    let result = concat(&request).unwrap();
    let ms = MeasurementSet::open(&result.concatvis).unwrap();
    assert_eq!(ms.subtable(SubtableId::Pointing).unwrap().row_count(), 0);
    let merged = Table::open(TableOptions::new(result.concatvis.join("SYSPOWER"))).unwrap();
    assert_eq!(merged.row_count(), 2);
    for (i, path) in result.inputs.iter().enumerate() {
        let source = MeasurementSet::open(path).unwrap();
        let mapped = get_i32(&merged, i, "ANTENNA_ID").unwrap() as usize;
        assert_eq!(
            ms.antenna().unwrap().name(mapped).unwrap(),
            source.antenna().unwrap().name(0).unwrap()
        );
    }
    assert!(
        !result
            .concatvis
            .join("CASA_RS_INPUT_2_ASDM_ANTENNA")
            .exists()
    );
    let stations = Table::open(TableOptions::new(result.concatvis.join("ASDM_STATION"))).unwrap();
    let antennas = Table::open(TableOptions::new(result.concatvis.join("ASDM_ANTENNA"))).unwrap();
    assert_eq!(stations.row_count(), 2);
    assert_eq!(antennas.row_count(), 2);
    assert_eq!(
        antennas.row_accessor().row(0).unwrap().get("stationId"),
        Some(&Value::Scalar(ScalarValue::String("Station_0".into())))
    );
    assert_eq!(
        antennas.row_accessor().row(1).unwrap().get("stationId"),
        Some(&Value::Scalar(ScalarValue::String("Station_1".into())))
    );
    let Some(Value::Record(provenance)) = ms.main_table().keywords().get("CASA_RS_ASDM_PROVENANCE")
    else {
        panic!("missing CASA_RS_ASDM_PROVENANCE")
    };
    assert_eq!(
        provenance.get("VERSION"),
        Some(&Value::Scalar(ScalarValue::Int32(2)))
    );
    let Some(Value::Record(inputs_rec)) = provenance.get("INPUTS") else {
        panic!("missing INPUTS")
    };
    assert_eq!(inputs_rec.fields().len(), 2);
    let prov_rows = Table::open(TableOptions::new(
        result.concatvis.join("CASA_RS_ASDM_PROVENANCE_ROWS"),
    ))
    .unwrap();
    assert_eq!(prov_rows.row_count(), 4);
}

#[test]
fn physical_concat_migrates_legacy_separated_asdm_and_cleans_stale_dirs() {
    let (_root, mut request) = fixtures();
    remove_scratch(&request.vis[0]);
    request.copypointing = false;
    // Build a legacy 1.1 separated ASDM layout on vis[0], and a fresh ASDM on vis[1].
    let first = &request.vis[0];
    attach_physical_asdm(first, "PAD_A", "ANT_A");
    {
        let mut st2 = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ])
            .unwrap(),
        );
        st2.add_row(RecordValue::new(vec![
            RecordField::new(
                "stationId",
                Value::Scalar(ScalarValue::String("Station_0".into())),
            ),
            RecordField::new("name", Value::Scalar(ScalarValue::String("PAD_B".into()))),
        ]))
        .unwrap();
        let mut ant2 = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("antennaId", PrimitiveType::String),
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ])
            .unwrap(),
        );
        ant2.add_row(RecordValue::new(vec![
            RecordField::new(
                "antennaId",
                Value::Scalar(ScalarValue::String("Antenna_0".into())),
            ),
            RecordField::new(
                "stationId",
                Value::Scalar(ScalarValue::String("Station_0".into())),
            ),
            RecordField::new("name", Value::Scalar(ScalarValue::String("ANT_B".into()))),
        ]))
        .unwrap();
        st2.save(TableOptions::new(
            first.join("CASA_RS_INPUT_2_ASDM_STATION"),
        ))
        .unwrap();
        ant2.save(TableOptions::new(
            first.join("CASA_RS_INPUT_2_ASDM_ANTENNA"),
        ))
        .unwrap();
        let mut main = Table::open(TableOptions::new(first)).unwrap();
        main.keywords_mut().upsert(
            "CASA_RS_INPUT_2_ASDM_STATION",
            Value::table_ref("././CASA_RS_INPUT_2_ASDM_STATION"),
        );
        main.keywords_mut().upsert(
            "CASA_RS_INPUT_2_ASDM_ANTENNA",
            Value::table_ref("././CASA_RS_INPUT_2_ASDM_ANTENNA"),
        );
        let mut prov = RecordValue::default();
        for (key, ms_name, st_kw, ant_kw) in [
            ("INPUT_1", "legacy1.ms", "ASDM_STATION", "ASDM_ANTENNA"),
            (
                "INPUT_2",
                "legacy2.ms",
                "CASA_RS_INPUT_2_ASDM_STATION",
                "CASA_RS_INPUT_2_ASDM_ANTENNA",
            ),
        ] {
            let mut obs = RecordValue::default();
            obs.upsert("OBSERVATION_0", Value::Scalar(ScalarValue::Int32(0)));
            let mut tables = RecordValue::default();
            tables.upsert(
                "ASDM_STATION",
                Value::Scalar(ScalarValue::String(st_kw.into())),
            );
            tables.upsert(
                "ASDM_ANTENNA",
                Value::Scalar(ScalarValue::String(ant_kw.into())),
            );
            let mut entry = RecordValue::default();
            entry.upsert("MS", Value::Scalar(ScalarValue::String(ms_name.into())));
            entry.upsert("OBSERVATIONS", Value::Record(obs));
            entry.upsert("TABLES", Value::Record(tables));
            prov.upsert(key, Value::Record(entry));
        }
        main.keywords_mut()
            .upsert("CASA_RS_ASDM_PROVENANCE", Value::Record(prov));
        main.save_keywords_atomically(first).unwrap();
    }
    attach_physical_asdm(&request.vis[1], "PAD_B", "ANT_C");

    let result = concat(&request).unwrap();
    assert!(
        !result
            .concatvis
            .join("CASA_RS_INPUT_2_ASDM_STATION")
            .exists()
    );
    assert!(
        !result
            .concatvis
            .join("CASA_RS_INPUT_2_ASDM_ANTENNA")
            .exists()
    );
    let stations = Table::open(TableOptions::new(result.concatvis.join("ASDM_STATION"))).unwrap();
    let antennas = Table::open(TableOptions::new(result.concatvis.join("ASDM_ANTENNA"))).unwrap();
    assert_eq!(stations.row_count(), 2); // PAD_A and shared PAD_B
    assert_eq!(antennas.row_count(), 3); // ANT_A, ANT_B, ANT_C
    let prov_rows = Table::open(TableOptions::new(
        result.concatvis.join("CASA_RS_ASDM_PROVENANCE_ROWS"),
    ))
    .unwrap();
    assert_eq!(prov_rows.row_count(), 6);
}

#[test]
fn physical_concat_rejects_unknown_asdm_table_without_publication() {
    let (_root, request) = fixtures();
    remove_scratch(&request.vis[0]);
    let mut bad = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::scalar("fooId", PrimitiveType::String)]).unwrap(),
    );
    bad.add_row(RecordValue::new(vec![RecordField::new(
        "fooId",
        Value::Scalar(ScalarValue::String("Foo_0".into())),
    )]))
    .unwrap();
    bad.save(TableOptions::new(request.vis[0].join("ASDM_SAMPLE")))
        .unwrap();
    let mut main = Table::open(TableOptions::new(&request.vis[0])).unwrap();
    main.keywords_mut()
        .upsert("ASDM_SAMPLE", Value::table_ref("././ASDM_SAMPLE"));
    main.save_keywords_atomically(&request.vis[0]).unwrap();

    let err = concat(&request).unwrap_err().to_string();
    assert!(err.contains("unsupported ASDM table ASDM_SAMPLE"), "{err}");
    assert!(!request.concatvis.exists());
}

#[test]
fn unsafe_ancillary_ids_cannot_replace_an_existing_output() {
    let (root, mut request) = fixtures();
    request.concatvis = request.vis.pop().unwrap();
    request.visweightscale.clear();
    remove_scratch(&request.vis[0]);
    power(&request.vis[0], 9999);
    let bytes = || std::fs::read(request.concatvis.join("table.dat")).unwrap();
    let before = bytes();
    let rows = MeasurementSet::open(&request.concatvis)
        .unwrap()
        .row_count();
    let error = concat(&request).unwrap_err().to_string();
    assert!(error.contains("unmapped ANTENNA_ID"), "{error}");
    assert_eq!(bytes(), before);
    assert_eq!(
        MeasurementSet::open(&request.concatvis)
            .unwrap()
            .row_count(),
        rows
    );
    assert!(root.path().read_dir().unwrap().all(|e| {
        !e.unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".concat-")
    }));
}

#[test]
fn rejects_nested_outputs_and_missing_forced_fields() {
    let (root, mut request) = fixtures();
    request.concatvis = request.vis[0].join("inside.ms");
    assert!(concat(&request).unwrap_err().to_string().contains("nested"));
    assert!(!request.concatvis.exists());
    request.concatvis = root.path().join("missing.ms");
    for selection in [json!("Neptune"), json!([0]), json!(false)] {
        request.forcesingleephemfield = selection;
        assert!(
            concat(&request)
                .unwrap_err()
                .to_string()
                .contains("forcesingleephemfield")
        );
        assert!(!request.concatvis.exists());
    }
}

#[test]
fn physical_merge_rejects_a_populated_spectrum_that_the_destination_cannot_store() {
    let (_root, mut request) = fixtures();
    request.concatvis = request.vis.remove(0);
    request.visweightscale.clear();
    remove_scratch(&request.vis[0]);
    {
        let mut table = Table::open(TableOptions::new(&request.concatvis)).unwrap();
        table
            .remove_columns_preserving_managers(&["SIGMA_SPECTRUM"])
            .unwrap();
    }
    let bytes = || std::fs::read(request.concatvis.join("table.dat")).unwrap();
    let before = bytes();
    let err = concat(&request).unwrap_err().to_string();
    assert!(
        err.contains("cannot preserve donor SIGMA_SPECTRUM"),
        "{err}"
    );
    assert_eq!(bytes(), before);
}

#[test]
fn invalid_table_link_cannot_redirect_physical_output() {
    let (_root, request) = fixtures();
    remove_scratch(&request.vis[0]);
    {
        let path = &request.vis[0];
        let mut table = Table::open(TableOptions::new(path)).unwrap();
        table
            .keywords_mut()
            .upsert("../twelve.ms", Value::table_ref("././../twelve.ms"));
        table.save_keywords_atomically(path).unwrap();
    }
    let err = concat(&request).unwrap_err().to_string();
    assert!(err.contains("invalid subtable keyword"), "{err}");
    assert!(!request.concatvis.exists());
}

fn build_interleaved_concat_ms(
    path: &Path,
    offset_s: f64,
    reverse_ants: bool,
    project: &str,
    tag_base: f32,
) -> std::path::PathBuf {
    use casa_simulation::synthetic::{
        Field, ObservationRequest, PolarizationBasis, PolarizationSetup, SpectralSetup,
        generate_unflagged, tutorial_vla_a_antennas,
    };
    use ndarray::{ArrayD, IxDyn};
    use num_complex::Complex32;

    let mut ants = tutorial_vla_a_antennas()[..3].to_vec();
    if reverse_ants {
        ants.reverse();
    }
    let mut req = ObservationRequest::vla_ppdisk(path.with_extension("fits"), path, ants);
    req.project = project.to_string();
    req.start_time_mjd_seconds += offset_s;
    req.duration_seconds = 30.0;
    req.integration_seconds = 10.0;
    req.predict_model = false;
    req.allow_below_elevation_limit = true;
    req.polarization_setup = PolarizationSetup::new(PolarizationBasis::Linear, 4).unwrap();
    req.fields = vec![
        Field {
            name: "SrcA".into(),
            phase_center_rad: req.phase_center_rad,
        },
        Field {
            name: "SrcB".into(),
            phase_center_rad: [req.phase_center_rad[0] + 0.015, req.phase_center_rad[1]],
        },
    ];
    req.spectral_windows = vec![
        SpectralSetup {
            name: "SPW0".into(),
            start_frequency_hz: 100.0e9,
            channel_width_hz: 1.0e6,
            channel_count: 6,
        },
        SpectralSetup {
            name: "SPW1".into(),
            start_frequency_hz: 104.0e9,
            channel_width_hz: 2.0e6,
            channel_count: 3,
        },
    ];
    generate_unflagged(&req).unwrap();

    let mut ms = MeasurementSet::open(path).unwrap();
    let state = ms.subtable_mut(SubtableId::State).unwrap();
    let st_tpl = state.row_accessor().row(0).unwrap().clone();
    state
        .row_accessor_mut()
        .set_cell(
            0,
            "OBS_MODE",
            Value::Scalar(ScalarValue::String("OBSERVE_TARGET#ON_SOURCE".into())),
        )
        .unwrap();
    state.add_row(st_tpl).unwrap();
    state
        .row_accessor_mut()
        .set_cell(
            1,
            "OBS_MODE",
            Value::Scalar(ScalarValue::String("CALIBRATE_PHASE#ON_SOURCE".into())),
        )
        .unwrap();

    let main = ms.main_table_mut();
    let tpl0 = main.row_accessor().row(0).unwrap().clone();
    let spw1_row = (0..main.row_count())
        .find(|&r| {
            main.row_accessor().row(r).unwrap().get("DATA_DESC_ID")
                == Some(&Value::Scalar(ScalarValue::Int32(1)))
        })
        .unwrap();
    let tpl1 = main.row_accessor().row(spw1_row).unwrap().clone();
    main.remove_rows(&(0..main.row_count()).collect::<Vec<_>>())
        .unwrap();

    let t0 = req.start_time_mjd_seconds;
    let steps = [(t0 + 20.0, 1, 2, 1), (t0, 0, 1, 0), (t0 + 10.0, 0, 3, 0)];
    let baselines = [(0i32, 0i32), (1, 1), (0, 1), (0, 2), (1, 2)];
    let mut r = 0usize;
    for (time, fld, scan, st) in steps {
        for (a1, a2) in baselines {
            for ddi in [1i32, 0i32] {
                main.add_row(if ddi == 0 { tpl0.clone() } else { tpl1.clone() })
                    .unwrap();
                let nch = if ddi == 0 { 6 } else { 3 };
                let tag = tag_base + r as f32;
                let data = ArrayD::from_shape_fn(IxDyn(&[4, nch]), |at| {
                    Complex32::new(
                        tag * 10.0 + at[0] as f32 + 0.1 * at[1] as f32,
                        1.0 + 2.0 * at[0] as f32 + 0.25 * at[1] as f32,
                    )
                });
                let flag = ArrayD::from_shape_fn(IxDyn(&[4, nch]), |at| {
                    (r + at[0] + at[1]).is_multiple_of(5)
                });
                let uvw = ArrayD::from_shape_vec(
                    IxDyn(&[3]),
                    vec![10.0 + r as f64, -20.0 - r as f64, 30.0 + 0.5 * r as f64],
                )
                .unwrap();
                let weight =
                    ArrayD::from_shape_vec(IxDyn(&[4]), vec![1.0 + r as f32 * 0.1, 2.0, 3.0, 4.0])
                        .unwrap();
                let sigma = ArrayD::from_shape_vec(IxDyn(&[4]), vec![0.5, 0.4, 0.3, 0.2]).unwrap();
                for (col, val) in [
                    ("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
                    ("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
                    ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(ddi))),
                    ("FIELD_ID", Value::Scalar(ScalarValue::Int32(fld))),
                    ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
                    ("STATE_ID", Value::Scalar(ScalarValue::Int32(st))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    (
                        "TIME_CENTROID",
                        Value::Scalar(ScalarValue::Float64(time + 0.125)),
                    ),
                    ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                    ("EXPOSURE", Value::Scalar(ScalarValue::Float64(9.5))),
                    (
                        "FLAG_ROW",
                        Value::Scalar(ScalarValue::Bool(r.is_multiple_of(7))),
                    ),
                    ("DATA", Value::Array(ArrayValue::Complex32(data))),
                    ("FLAG", Value::Array(ArrayValue::Bool(flag))),
                    ("UVW", Value::Array(ArrayValue::Float64(uvw))),
                    ("WEIGHT", Value::Array(ArrayValue::Float32(weight))),
                    ("SIGMA", Value::Array(ArrayValue::Float32(sigma))),
                ] {
                    main.row_accessor_mut().set_cell(r, col, val).unwrap();
                }
                r += 1;
            }
        }
    }
    ms.save().unwrap();
    path.to_path_buf()
}

#[test]
fn concat_timesort_false_preserves_interleaved_physical_row_order_and_timesort_true_stays_rejected()
{
    use ndarray::ArrayD;

    let root = tempfile::tempdir().unwrap();
    let early =
        build_interleaved_concat_ms(&root.path().join("early.ms"), 0.0, false, "proj-1", 1.0);
    let late =
        build_interleaved_concat_ms(&root.path().join("late.ms"), 600.0, true, "proj-2", 100.0);
    let out_path = root.path().join("concat_interleaved.ms");
    // Pass inputs out of chronological order; concat sorts chronologically so early precedes late.
    let mut request: ConcatRequest = serde_json::from_value(json!({
        "vis": [late, early],
        "concatvis": out_path,
        "freqtol": "", "dirtol": "", "respectname": false, "timesort": false,
        "copypointing": false, "visweightscale": [4.0, 0.25], "forcesingleephemfield": "",
    }))
    .unwrap();
    let report = concat(&request).unwrap();
    let ms0 = MeasurementSet::open(&report.inputs[0]).unwrap();
    let ms1 = MeasurementSet::open(&report.inputs[1]).unwrap();
    let out = MeasurementSet::open(&request.concatvis).unwrap();
    let (n0, n1) = (ms0.row_count(), ms1.row_count());
    assert_eq!(out.row_count(), n0 + n1);
    let (m0, m1, mo) = (
        ms0.main_table().row_accessor(),
        ms1.main_table().row_accessor(),
        out.main_table().row_accessor(),
    );
    for r in 0..n0 {
        for col in [
            "ANTENNA1",
            "ANTENNA2",
            "DATA_DESC_ID",
            "FIELD_ID",
            "SCAN_NUMBER",
            "STATE_ID",
            "TIME",
            "FLAG_ROW",
            "UVW",
            "FLAG",
            "DATA",
        ] {
            assert_eq!(
                mo.row(r).unwrap().get(col),
                m0.row(r).unwrap().get(col),
                "input 0 row {r} col {col}"
            );
        }
    }
    let swap = [0usize, 2, 1, 3];
    for r in 0..n1 {
        let src = m1.row(r).unwrap();
        let dst = mo.row(n0 + r).unwrap();
        let sa1 = get_i32(ms1.main_table(), r, "ANTENNA1").unwrap();
        let sa2 = get_i32(ms1.main_table(), r, "ANTENNA2").unwrap();
        let (ma1, ma2) = (2 - sa1, 2 - sa2);
        let reversed = ma1 > ma2;
        let (ea1, ea2) = if reversed { (ma2, ma1) } else { (ma1, ma2) };
        assert_eq!(
            dst.get("ANTENNA1"),
            Some(&Value::Scalar(ScalarValue::Int32(ea1)))
        );
        assert_eq!(
            dst.get("ANTENNA2"),
            Some(&Value::Scalar(ScalarValue::Int32(ea2)))
        );
        for col in ["DATA_DESC_ID", "FIELD_ID", "STATE_ID", "TIME", "FLAG_ROW"] {
            assert_eq!(dst.get(col), src.get(col), "input 1 row {r} col {col}");
        }
        let ArrayValue::Complex32(sdata) = get_array(ms1.main_table(), r, "DATA").unwrap() else {
            panic!()
        };
        let ArrayValue::Complex32(ddata) = get_array(out.main_table(), n0 + r, "DATA").unwrap()
        else {
            panic!()
        };
        let expected = if reversed {
            ArrayD::from_shape_fn(sdata.raw_dim(), |at| sdata[[swap[at[0]], at[1]]].conj())
        } else {
            sdata.clone()
        };
        assert_eq!(ddata, &expected, "input 1 row {r} DATA");
    }

    // Existing timesort=True rejection remains intact.
    request.concatvis = root.path().join("timesorted.ms");
    request.timesort = true;
    let err = concat(&request).unwrap_err().to_string();
    assert!(err.contains("timesort"), "{err}");
    assert!(!request.concatvis.exists());
}
