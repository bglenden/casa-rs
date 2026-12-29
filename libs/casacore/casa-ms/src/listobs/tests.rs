// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use ndarray::ArrayD;

use crate::MeasurementSetBuilder;
use crate::test_helpers::default_value;

#[test]
fn summary_collects_core_sections() {
    let ms = make_summary_fixture();

    let summary = ListObsSummary::from_ms(&ms).expect("build summary");
    assert_eq!(summary.schema_version, 1);
    assert_eq!(summary.measurement_set.row_count, 2);
    assert_eq!(summary.observations.len(), 1);
    assert_eq!(summary.fields.len(), 1);
    assert_eq!(summary.spectral_windows.len(), 1);
    assert_eq!(summary.sources.len(), 1);
    assert_eq!(summary.antennas.len(), 2);
    assert_eq!(summary.scans.len(), 1);
    assert_eq!(summary.scans[0].spectral_window_ids, vec![0]);
    assert_eq!(summary.scans[0].field_names, vec!["3C286".to_string()]);
    assert_eq!(
        summary.measurement_set.time_reference.as_deref(),
        Some("UTC")
    );
}

#[test]
fn summary_scales_both_antenna_and_unused_array_center() {
    let mut ms = make_summary_fixture();
    ms.subtable_mut(crate::SubtableId::Observation)
        .unwrap()
        .row_accessor_mut()
        .set_cell(
            0,
            "TELESCOPE_NAME",
            Value::Scalar(ScalarValue::String(String::new())),
        )
        .unwrap();
    let mut antenna = ms.antenna_mut().unwrap();
    antenna.put_position(1, [6378.001, 200.0, 3.0]).unwrap();
    antenna
        .add_antenna(
            "CENTER",
            "N:OUT",
            "GROUND-BASED",
            "ALT-AZ",
            [6378.0, 0.0, 0.0],
            [0.0; 3],
            25.0,
        )
        .unwrap();
    casa_tables::table_quantum::TableQuantumDesc::with_units("POSITION", &["km", "cm", "m"])
        .write(ms.subtable_mut(crate::SubtableId::Antenna).unwrap())
        .unwrap();

    let summary = ListObsSummary::from_ms(&ms).unwrap();
    assert_eq!(summary.antennas.len(), 2);
    let row = &summary.antennas[1];
    assert_eq!(row.position_m, [6_378_001.0, 2.0, 3.0]);
    // At longitude and latitude zero, east, north and up follow Y, Z and X.
    assert_eq!(row.offset_from_observatory_m, [2.0, 3.0, 1.0]);
}

#[test]
fn summary_decodes_wgs84_vectors_but_keeps_task_offsets_in_the_stored_frame() {
    let mut ms = make_summary_fixture();
    let mut antenna = ms.antenna_mut().unwrap();
    antenna.put_position(0, [-0.0, 0.0, 0.0]).unwrap();
    // MVPosition encodes a height of -100 m as a length of 743.569 - 100 / 1e7.
    antenna.put_position(1, [743.56899, 0.0, 0.0]).unwrap();
    TableMeasDesc::new_fixed(
        "POSITION",
        casa_measures::table_measures::MeasureType::Position,
        "WGS84",
    )
    .write(ms.subtable_mut(crate::SubtableId::Antenna).unwrap())
    .unwrap();

    let plain = ListObsSummary::from_ms(&ms).unwrap();
    let (task, _) = ListObsSummary::from_casa_task(&ms, &ListObsOptions::default()).unwrap();
    for summary in [&plain, &task] {
        // A zero vector maps to the north pole but displays zero angles.
        let pole = &summary.antennas[0];
        assert!(pole.position_m[0].abs() < 1e-8);
        assert!((pole.position_m[2] - 6_356_752.314_245).abs() < 1e-6);
        assert_eq!(pole.longitude_radians, 0.0);
        assert_eq!(pole.latitude_radians, 0.0);
        let equator = &summary.antennas[1];
        assert!((equator.position_m[0] - 6_378_037.0).abs() < 1e-6);
    }
    let [east, north, up] = task.antennas[1].offset_from_observatory_m;
    let [e0, n0, u0] = task.antennas[0].offset_from_observatory_m;
    assert_eq!([east, north], [e0, n0]);
    assert!((up - u0 - 743.56899).abs() < 1e-8);
}

#[test]
fn summary_preserves_wgs84_height_boundaries_in_mixed_units() {
    let mut ms = make_summary_fixture();
    let mut antenna = ms.antenna_mut().unwrap();
    // These persisted components land on the lower endpoint and one
    // representable step below the upper endpoint after conversion to metres.
    antenna
        .put_position(
            0,
            [-68024.40408542157, -0.09162766892484446, 285947.17308224476],
        )
        .unwrap();
    antenna
        .put_position(
            1,
            [36890.149112850886, 0.6014088180125274, 234763.6709990224],
        )
        .unwrap();
    let table = ms.subtable_mut(crate::SubtableId::Antenna).unwrap();
    TableMeasDesc::new_fixed(
        "POSITION",
        casa_measures::table_measures::MeasureType::Position,
        "WGS84",
    )
    .write(table)
    .unwrap();
    casa_tables::table_quantum::TableQuantumDesc::with_units("POSITION", &["cm", "km", "mm"])
        .write(table)
        .unwrap();

    let plain = ListObsSummary::from_ms(&ms).unwrap();
    let (task, _) = ListObsSummary::from_casa_task(&ms, &ListObsOptions::default()).unwrap();
    for summary in [&plain, &task] {
        assert_eq!(summary.antennas.len(), 2);
        // ITRF metres reported by CASA 6.7.6.14 ms.summary and listobs.
        for (row, expected) in summary.antennas.iter().zip([
            [-5838530.931641, -786439.787903, 2437855.054363],
            [3165395.148080, 5160446.895257, 2000927.284539],
        ]) {
            for (actual, target) in row.position_m.into_iter().zip(expected) {
                assert!((actual - target).abs() < 1e-6);
            }
        }
    }
}

#[test]
fn scan_summary_merges_state_ids_like_casa_listobs() {
    let mut ms = MeasurementSet::create_memory(
        MeasurementSetBuilder::new().with_optional_subtable(crate::SubtableId::Source),
    )
    .expect("create MS");
    add_observation_row(&mut ms, 4_981_000_000.0, 4_981_000_030.0);
    add_field_row(&mut ms);
    add_source_row(&mut ms);
    add_state_row(&mut ms, "CALIBRATE_PHASE.ON_SOURCE");
    add_state_row(&mut ms, "CALIBRATE_WVR.ON_SOURCE");
    add_spectral_window_row(&mut ms);
    add_polarization_row(&mut ms);
    add_data_description_row(&mut ms);
    add_antenna_rows(&mut ms);
    add_main_row_with_selection(&mut ms, 4_981_000_000.0, 0, 1, 0, 0, [0.0, 0.0, 0.0]);
    add_main_row_with_selection(&mut ms, 4_981_000_015.0, 1, 1, 0, 1, [0.0, 0.0, 0.0]);

    let summary = ListObsSummary::from_ms(&ms).expect("build summary");

    assert_eq!(summary.scans.len(), 1);
    assert_eq!(summary.scans[0].row_count, 2);
    assert_eq!(summary.scans[0].state_ids, vec![0, 1]);
    assert_eq!(
        summary.scans[0].scan_intents,
        vec![
            "CALIBRATE_PHASE.ON_SOURCE".to_string(),
            "CALIBRATE_WVR.ON_SOURCE".to_string()
        ]
    );
}

#[test]
fn text_renderer_mentions_casa_sections() {
    let summary = ListObsSummary::from_ms(&make_summary_fixture()).expect("build summary");
    let text = summary.render_text();

    assert!(text.contains("MeasurementSet Name:"));
    assert!(text.contains("ObservationID = 0"));
    assert!(text.contains("Date        Timerange"));
    assert!(text.contains("Fields: 1"));
    assert!(text.contains(
        "Spectral Windows: (1 unique spectral windows and 1 unique polarization setups)"
    ));
    assert!(text.contains("Sources: 1"));
    assert!(text.contains("Antennas: 2:"));
    assert!(text.contains("3C286"));
}

#[test]
fn terse_renderer_omits_verbose_only_sections() {
    let summary = ListObsSummary::from_ms(&make_summary_fixture()).expect("build summary");
    let text = summary.render_text_with_options(&ListObsOptions {
        verbose: false,
        ..ListObsOptions::default()
    });

    assert!(text.contains("Observation: VLA(2 antennas)"));
    assert!(text.contains("Antennas: 2 'name'='station'"));
    assert!(!text.contains("Sources:"));
    assert!(!text.contains("ObservationID ="));
}

#[test]
fn correlation_selection_filters_matching_data_descriptions() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            correlation: Some("XX".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 2);
    assert_eq!(summary.data_descriptions.len(), 1);
    assert_eq!(summary.data_descriptions[0].data_description_id, 0);
    assert_eq!(summary.scans.len(), 2);
}

#[test]
fn intent_selection_filters_matching_state_rows() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            intent: Some("CALIBRATE*".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 1);
    assert_eq!(summary.scans.len(), 1);
    assert_eq!(
        summary.scans[0].scan_intents,
        vec!["CALIBRATE_PHASE.ON_SOURCE".to_string()]
    );
}

#[test]
fn uvrange_selection_filters_rows_in_meters() {
    let ms = make_selection_fixture();
    let selected = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            uvrange: Some("0~100m".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    // Scans 1, 2 and 3 have projected baselines of 50, 500 and 13 metres.
    let full = ListObsSummary::from_ms(&ms).expect("build full summary");
    for (summary, expected) in [(full, &[1, 2, 3][..]), (selected, &[1, 3])] {
        assert_eq!(summary.measurement_set.row_count, expected.len());
        assert_eq!(summary.scans.len(), expected.len());
        let text = summary.render_text();
        let scans = text.split_once("Fields:").expect("fields after scans").0;
        let text_ids = scans
            .lines()
            .filter_map(|line| line.split_once(" - "))
            .map(|(_, tail)| tail.split_whitespace().nth(1).expect("scan after end time"));
        assert!(text_ids.eq(expected.iter().map(i32::to_string)), "{text}");
        let json: serde_json::Value =
            serde_json::from_str(&summary.render_json_pretty().unwrap()).unwrap();
        let rows = json["scans"].as_array().expect("JSON scan rows");
        assert!(
            rows.iter().map(|row| &row["scan_number"]).eq(expected),
            "{rows:?}"
        );
    }
}

#[test]
fn uvrange_selection_accepts_casa_kilometer_units() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            uvrange: Some("0~0.1km".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 2);
    assert_eq!(summary.scans.len(), 2);
}

#[test]
fn uvrange_selection_filters_rows_in_lambda_units() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            uvrange: Some("0~200lambda".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 1);
    assert_eq!(summary.scans.len(), 1);
    assert_eq!(summary.scans[0].scan_number, 3);
}

#[test]
fn timerange_selection_filters_rows_by_time_of_day() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            timerange: Some("11:06:35~11:06:55".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 2);
    assert_eq!(summary.scans.len(), 2);
    assert_eq!(summary.scans[0].scan_number, 1);
    assert_eq!(summary.scans[1].scan_number, 2);
}

#[test]
fn timerange_interval_selection_filters_rows() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            timerange: Some("2016-09-19T11:06:40+00:00:15".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build selected summary");

    assert_eq!(summary.measurement_set.row_count, 2);
    assert_eq!(summary.scans.len(), 2);
    assert_eq!(summary.scans[0].scan_number, 1);
    assert_eq!(summary.scans[1].scan_number, 2);
}

#[test]
fn selector_rejects_empty_timerange() {
    let ms = make_selection_fixture();

    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            timerange: Some("  ".to_string()),
            ..ListObsOptions::default()
        },
        "timerange selector was empty",
    );
}

#[test]
fn selector_rejects_invalid_timerange_fragments() {
    let ms = make_selection_fixture();

    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            timerange: Some("2016/13/40".to_string()),
            ..ListObsOptions::default()
        },
        "invalid UTC timestamp",
    );
    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            timerange: Some("11:not-a-minute".to_string()),
            ..ListObsOptions::default()
        },
        "not a valid integer",
    );
}

#[test]
fn selector_rejects_mixed_uvrange_units() {
    let ms = make_selection_fixture();

    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            uvrange: Some("1m~2lambda".to_string()),
            ..ListObsOptions::default()
        },
        "uvrange bounds must use the same unit",
    );
}

#[test]
fn selector_rejects_unmatched_field_globs() {
    let ms = make_selection_fixture();

    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            field: Some("NO_SUCH_FIELD*".to_string()),
            ..ListObsOptions::default()
        },
        "did not match any field names",
    );
}

#[test]
fn selector_rejects_unmatched_intents() {
    let ms = make_selection_fixture();

    assert_selection_error_contains(
        &ms,
        ListObsOptions {
            intent: Some("NO_SUCH_INTENT*".to_string()),
            ..ListObsOptions::default()
        },
        "did not match any STATE rows",
    );
}

#[test]
fn correlation_selector_rejects_empty_and_invalid_values() {
    let empty = parse_correlation_selector("").expect_err("empty correlation should fail");
    assert!(
        format!("{empty}").contains("correlation selector was empty"),
        "{empty}"
    );

    let invalid =
        parse_correlation_selector("RR,NOTACORR").expect_err("invalid correlation should fail");
    assert!(
        format!("{invalid}").contains("not a supported Stokes/correlation name"),
        "{invalid}"
    );
    assert_eq!(parse_correlation_selector("ABS_RR").unwrap(), vec![5]);
    assert_eq!(parse_correlation_selector("ABS_WVR").unwrap(), vec![1]);
    assert_eq!(parse_correlation_selector("ABS_ALL").unwrap().len(), 12);
}

#[test]
fn listunfl_reports_fractional_unflagged_counts() {
    let ms = make_selection_fixture();
    let summary = ListObsSummary::from_ms_with_options(
        &ms,
        &ListObsOptions {
            listunfl: true,
            ..ListObsOptions::default()
        },
    )
    .expect("build listunfl summary");

    assert_eq!(summary.scans[0].unflagged_row_count, Some(0.75));
    assert_eq!(summary.scans[1].unflagged_row_count, Some(0.0));
    assert_eq!(summary.scans[2].unflagged_row_count, Some(1.0));
    let text = summary.render_text();
    assert!(text.contains("nUnflRows"));
    assert!(text.contains("0.75"));
}

#[test]
fn uv_coverage_groups_tracks_and_scales_by_spw_center_frequency() {
    let ms = make_selection_fixture();
    let coverage = ListObsUvCoverage::from_ms(&ms).expect("build uv coverage");

    assert_eq!(coverage.schema_version, 1);
    assert_eq!(coverage.axis_unit, "lambda");
    assert!(coverage.mirrored_display);
    assert_eq!(coverage.sample_count, 3);
    let [spw0, spw1] = coverage.tracks.as_slice() else {
        panic!("expected two UV tracks");
    };
    assert_eq!((spw0.spectral_window_id, spw1.spectral_window_id), (0, 1));
    assert_eq!(spw0.samples.len(), 2);
    assert_eq!(spw0.samples[0].row, 0);
    assert_eq!(spw0.samples[1].row, 2);

    assert_eq!(spw1.samples.len(), 1);
    assert_eq!(spw1.samples[0].row, 1);
    // The first channel is at the reference frequency, the second 1 MHz above.
    for (track, u_m, center_hz) in [
        (spw0, 30.0, 1_400_500_000.0),
        (spw1, 300.0, 2_800_500_000.0),
    ] {
        assert_eq!(track.center_frequency_hz, center_hz);
        assert!((track.samples[0].u_lambda - u_m * center_hz / SPEED_OF_LIGHT_M_S).abs() < 1e-9);
    }
    let expected_max = 400.0 * 2_800_500_000.0 / SPEED_OF_LIGHT_M_S;
    assert!((spw1.samples[0].v_lambda - expected_max).abs() < 1e-9);
    assert!((coverage.max_abs_uv_lambda - expected_max).abs() < 1e-9);
}

#[test]
fn uv_coverage_respects_uvrange_selection() {
    let ms = make_selection_fixture();
    let coverage = ListObsUvCoverage::from_ms_with_options(
        &ms,
        &ListObsOptions {
            uvrange: Some("0~50m".to_string()),
            ..ListObsOptions::default()
        },
    )
    .expect("build filtered uv coverage");

    assert_eq!(coverage.sample_count, 2);
    assert_eq!(coverage.tracks.len(), 1);
    assert_eq!(coverage.tracks[0].samples.len(), 2);
    let json: serde_json::Value =
        serde_json::from_str(&coverage.render_json_pretty().unwrap()).unwrap();
    let samples = &json["tracks"][0]["samples"];
    assert_eq!(samples[0]["row"], 0);
    assert_eq!(samples[1]["row"], 2);
}

fn assert_selection_error_contains(ms: &MeasurementSet, options: ListObsOptions, expected: &str) {
    let err = selection_from_options(
        ms,
        &options,
        crate::selection::CompiledMsSelection::new(),
        crate::selection::RowGrammar::Standard,
        None,
        crate::selection::SelectionWork::default(),
    )
    .expect_err("selector should fail");
    assert!(
        format!("{err}").contains(expected),
        "expected {expected:?} in {err}"
    );
}

fn make_summary_fixture() -> MeasurementSet {
    let mut ms = MeasurementSet::create_memory(
        MeasurementSetBuilder::new().with_optional_subtable(crate::SubtableId::Source),
    )
    .expect("create MS");
    add_observation_row(&mut ms, 4_981_000_000.0, 4_981_000_030.0);
    add_field_row(&mut ms);
    add_source_row(&mut ms);
    add_spectral_window_row(&mut ms);
    add_polarization_row(&mut ms);
    add_data_description_row(&mut ms);
    add_antenna_rows(&mut ms);
    add_main_row(&mut ms, 4_981_000_000.0, 0, 1);
    add_main_row(&mut ms, 4_981_000_015.0, 1, 1);
    ms
}

fn make_selection_fixture() -> MeasurementSet {
    let mut ms = MeasurementSet::create_memory(
        MeasurementSetBuilder::new().with_optional_subtable(crate::SubtableId::Source),
    )
    .expect("create MS");
    add_observation_row(&mut ms, 4_981_000_000.0, 4_981_000_030.0);
    add_field_row(&mut ms);
    add_source_row(&mut ms);
    add_state_row(&mut ms, "CALIBRATE_PHASE.ON_SOURCE");
    add_state_row(&mut ms, "TARGET.ON_SOURCE");
    add_spectral_window_row_with_ref(&mut ms, "SPW0", 1.4e9);
    add_spectral_window_row_with_ref(&mut ms, "SPW1", 2.8e9);
    add_polarization_row_with_codes(&mut ms, &[9, 12]);
    add_polarization_row_with_codes(&mut ms, &[5, 8]);
    add_data_description_mapping_row(&mut ms, 0, 0);
    add_data_description_mapping_row(&mut ms, 1, 1);
    add_antenna_rows(&mut ms);
    add_main_row_with_selection(&mut ms, 4_981_000_000.0, 1, 1, 0, 0, [30.0, 40.0, 0.0]);
    add_main_row_with_selection(&mut ms, 4_981_000_010.0, 1, 2, 1, 1, [300.0, 400.0, 0.0]);
    add_main_row_with_selection(&mut ms, 4_981_000_020.0, 1, 3, 0, 1, [5.0, 12.0, 0.0]);
    set_main_row_flag_matrix(
        &mut ms,
        0,
        ArrayD::from_shape_vec(vec![2, 2], vec![false, false, false, true]).unwrap(),
    );
    set_main_row_flag_matrix(
        &mut ms,
        1,
        ArrayD::from_shape_vec(vec![2, 2], vec![true, true, true, true]).unwrap(),
    );
    set_main_row_flag_matrix(
        &mut ms,
        2,
        ArrayD::from_shape_vec(vec![2, 2], vec![false, false, false, false]).unwrap(),
    );
    ms
}

fn add_observation_row(ms: &mut MeasurementSet, start: f64, end: f64) {
    let table = ms
        .subtable_mut(crate::SubtableId::Observation)
        .expect("OBSERVATION table");
    let row = RecordValue::new(vec![
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new(
            "LOG",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![1], vec!["log".to_string()]).unwrap(),
            )),
        ),
        RecordField::new(
            "OBSERVER",
            Value::Scalar(ScalarValue::String("TESTER".to_string())),
        ),
        RecordField::new(
            "PROJECT",
            Value::Scalar(ScalarValue::String("CASA-RS".to_string())),
        ),
        RecordField::new("RELEASE_DATE", Value::Scalar(ScalarValue::Float64(end))),
        RecordField::new(
            "SCHEDULE",
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![1], vec!["default".to_string()]).unwrap(),
            )),
        ),
        RecordField::new(
            "SCHEDULE_TYPE",
            Value::Scalar(ScalarValue::String("standard".to_string())),
        ),
        RecordField::new(
            "TELESCOPE_NAME",
            Value::Scalar(ScalarValue::String("VLA".to_string())),
        ),
        RecordField::new(
            "TIME_RANGE",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![2], vec![start, end]).unwrap(),
            )),
        ),
    ]);
    table.add_row(row).unwrap();
}

fn add_field_row(ms: &mut MeasurementSet) {
    let table = ms
        .subtable_mut(crate::SubtableId::Field)
        .expect("FIELD table");
    let direction =
        ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![1.234, 0.456]).unwrap());
    let row = RecordValue::new(vec![
        RecordField::new("CODE", Value::Scalar(ScalarValue::String("C".to_string()))),
        RecordField::new("DELAY_DIR", Value::Array(direction.clone())),
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new(
            "NAME",
            Value::Scalar(ScalarValue::String("3C286".to_string())),
        ),
        RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("PHASE_DIR", Value::Array(direction.clone())),
        RecordField::new("REFERENCE_DIR", Value::Array(direction)),
        RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(4_981_000_000.0))),
    ]);
    table.add_row(row).unwrap();
}

fn add_source_row(ms: &mut MeasurementSet) {
    let table = ms
        .subtable_mut(crate::SubtableId::Source)
        .expect("SOURCE table");
    let row = RecordValue::new(vec![
        RecordField::new("CALIBRATION_GROUP", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("CODE", Value::Scalar(ScalarValue::String("C".to_string()))),
        RecordField::new(
            "DIRECTION",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![2], vec![1.234, 0.456]).unwrap(),
            )),
        ),
        RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(30.0))),
        RecordField::new(
            "NAME",
            Value::Scalar(ScalarValue::String("3C286".to_string())),
        ),
        RecordField::new("NUM_LINES", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new(
            "PROPER_MOTION",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![2], vec![0.0, 0.0]).unwrap(),
            )),
        ),
        RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(4_981_000_000.0))),
    ]);
    table.add_row(row).unwrap();
}

fn add_spectral_window_row(ms: &mut MeasurementSet) {
    add_spectral_window_row_with_ref(ms, "SPW0", 1.4e9);
}

fn add_spectral_window_row_with_ref(ms: &mut MeasurementSet, name: &str, ref_frequency_hz: f64) {
    let table = ms
        .subtable_mut(crate::SubtableId::SpectralWindow)
        .expect("SPECTRAL_WINDOW table");
    let freq = ArrayValue::Float64(
        ArrayD::from_shape_vec(vec![2], vec![ref_frequency_hz, ref_frequency_hz + 1.0e6]).unwrap(),
    );
    let width = ArrayValue::Float64(ArrayD::from_shape_vec(vec![2], vec![1.0e6, 1.0e6]).unwrap());
    let row = RecordValue::new(vec![
        RecordField::new("CHAN_FREQ", Value::Array(freq)),
        RecordField::new("CHAN_WIDTH", Value::Array(width.clone())),
        RecordField::new("EFFECTIVE_BW", Value::Array(width.clone())),
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new(
            "FREQ_GROUP_NAME",
            Value::Scalar(ScalarValue::String("GROUP0".to_string())),
        ),
        RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
        RecordField::new("NAME", Value::Scalar(ScalarValue::String(name.to_string()))),
        RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
        RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new(
            "REF_FREQUENCY",
            Value::Scalar(ScalarValue::Float64(ref_frequency_hz)),
        ),
        RecordField::new("RESOLUTION", Value::Array(width.clone())),
        RecordField::new(
            "TOTAL_BANDWIDTH",
            Value::Scalar(ScalarValue::Float64(2.0e6)),
        ),
    ]);
    table.add_row(row).unwrap();
}

fn add_polarization_row(ms: &mut MeasurementSet) {
    add_polarization_row_with_codes(ms, &[9, 12]);
}

fn add_polarization_row_with_codes(ms: &mut MeasurementSet, corr_types: &[i32]) {
    let table = ms
        .subtable_mut(crate::SubtableId::Polarization)
        .expect("POLARIZATION table");
    let corr_product = match corr_types.len() {
        2 => vec![0, 1, 0, 1],
        4 => vec![0, 0, 1, 1, 0, 1, 0, 1],
        len => vec![0; len * 2],
    };
    let row = RecordValue::new(vec![
        RecordField::new(
            "CORR_PRODUCT",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![2, corr_types.len()], corr_product).unwrap(),
            )),
        ),
        RecordField::new(
            "CORR_TYPE",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![corr_types.len()], corr_types.to_vec()).unwrap(),
            )),
        ),
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new(
            "NUM_CORR",
            Value::Scalar(ScalarValue::Int32(corr_types.len() as i32)),
        ),
    ]);
    table.add_row(row).unwrap();
}

fn add_data_description_row(ms: &mut MeasurementSet) {
    add_data_description_mapping_row(ms, 0, 0);
}

fn add_data_description_mapping_row(ms: &mut MeasurementSet, polarization_id: i32, spw_id: i32) {
    let table = ms
        .subtable_mut(crate::SubtableId::DataDescription)
        .expect("DATA_DESCRIPTION table");
    let row = RecordValue::new(vec![
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new(
            "POLARIZATION_ID",
            Value::Scalar(ScalarValue::Int32(polarization_id)),
        ),
        RecordField::new(
            "SPECTRAL_WINDOW_ID",
            Value::Scalar(ScalarValue::Int32(spw_id)),
        ),
    ]);
    table.add_row(row).unwrap();
}

fn add_state_row(ms: &mut MeasurementSet, obs_mode: &str) {
    let table = ms
        .subtable_mut(crate::SubtableId::State)
        .expect("STATE table");
    table
        .add_row(RecordValue::new(vec![
            RecordField::new("CAL", Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("LOAD", Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new(
                "OBS_MODE",
                Value::Scalar(ScalarValue::String(obs_mode.to_string())),
            ),
            RecordField::new("REF", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("SIG", Value::Scalar(ScalarValue::Bool(true))),
            RecordField::new("SUB_SCAN", Value::Scalar(ScalarValue::Int32(0))),
        ]))
        .unwrap();
}

fn add_antenna_rows(ms: &mut MeasurementSet) {
    let mut antenna = ms.antenna_mut().expect("ANTENNA accessor");
    antenna
        .add_antenna(
            "VLA01",
            "N01",
            "GROUND-BASED",
            "ALT-AZ",
            [0.0, 10.0, 20.0],
            [0.0, 0.0, 0.0],
            25.0,
        )
        .unwrap();
    antenna
        .add_antenna(
            "VLA02",
            "N02",
            "GROUND-BASED",
            "ALT-AZ",
            [1.0, 11.0, 21.0],
            [0.0, 0.0, 0.0],
            25.0,
        )
        .unwrap();
}

fn add_main_row(ms: &mut MeasurementSet, time: f64, antenna2: i32, scan_number: i32) {
    add_main_row_with_selection(ms, time, antenna2, scan_number, 0, -1, [0.0, 0.0, 0.0]);
}

fn add_main_row_with_selection(
    ms: &mut MeasurementSet,
    time: f64,
    antenna2: i32,
    scan_number: i32,
    data_desc_id: i32,
    state_id: i32,
    uvw: [f64; 3],
) {
    let schema = ms.main_table().schema().unwrap().clone();
    let fields = schema
        .columns()
        .iter()
        .map(|column| match column.name() {
            "ANTENNA1" => RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
            "ANTENNA2" => RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(antenna2))),
            "ARRAY_ID" => RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
            "DATA_DESC_ID" => RecordField::new(
                "DATA_DESC_ID",
                Value::Scalar(ScalarValue::Int32(data_desc_id)),
            ),
            "FIELD_ID" => RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
            "INTERVAL" => RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(15.0))),
            "EXPOSURE" => RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(15.0))),
            "OBSERVATION_ID" => {
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0)))
            }
            "SCAN_NUMBER" => RecordField::new(
                "SCAN_NUMBER",
                Value::Scalar(ScalarValue::Int32(scan_number)),
            ),
            "STATE_ID" => RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(state_id))),
            "TIME" => RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
            "TIME_CENTROID" => {
                RecordField::new("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time)))
            }
            "UVW" => RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], uvw.to_vec()).unwrap(),
                )),
            ),
            name => RecordField::new(name, default_value(name)),
        })
        .collect();
    ms.main_table_mut()
        .add_row(RecordValue::new(fields))
        .unwrap();
}

fn set_main_row_flag_matrix(ms: &mut MeasurementSet, row: usize, flags: ArrayD<bool>) {
    ms.main_table_mut()
        .cell_accessor_mut(row, "FLAG")
        .unwrap()
        .set(Value::Array(ArrayValue::Bool(flags)))
        .unwrap();
}
