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
    for name in ["SYSPOWER", "ASDM_SAMPLE"] {
        table.save(TableOptions::new(path.join(name))).unwrap();
        main.keywords_mut()
            .upsert(name, Value::table_ref(format!("././{name}")));
    }
    main.save_keywords_atomically(path).unwrap();
}

#[test]
fn preserves_antenna_mapping_and_input_local_asdm_tables() {
    let (_root, mut request) = fixtures();
    remove_scratch(&request.vis[0]);
    request.copypointing = false;
    for path in &request.vis {
        power(path, 0);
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
        let raw = if i == 0 {
            "ASDM_SAMPLE"
        } else {
            "CASA_RS_INPUT_2_ASDM_SAMPLE"
        };
        let table = Table::open(TableOptions::new(result.concatvis.join(raw))).unwrap();
        assert_eq!(get_i32(&table, 0, "ANTENNA_ID").unwrap(), 0);
    }
    let Some(Value::Record(provenance)) = ms.main_table().keywords().get("CASA_RS_ASDM_PROVENANCE")
    else {
        panic!()
    };
    assert_eq!(provenance.fields().len(), 2);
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
