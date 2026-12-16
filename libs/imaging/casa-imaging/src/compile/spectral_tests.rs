// SPDX-License-Identifier: LGPL-3.0-or-later

use super::{SourceSpectralWindow, continuum_rest_frequency_hz, source_rest_frequency};
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::{MeasurementSet, MeasurementSetBuilder, SubtableId};
use casa_observation::{
    Catalogue, FieldEntry, SourceEntry, SourceId, SourceRecord, SourceWindow, WindowId,
};
use casa_tables::{ColumnSchema, RowRange, Table};
use ndarray::ArrayD;

fn integer(name: &str, value: i32) -> RecordField {
    RecordField::new(name, Value::Scalar(ScalarValue::Int32(value)))
}

fn source_row(source: i32, spw: i32, frequencies: &[f64]) -> RecordValue {
    RecordValue::new(vec![
        integer("SOURCE_ID", source),
        integer("SPECTRAL_WINDOW_ID", spw),
        RecordField::new(
            "REST_FREQUENCY",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![frequencies.len()], frequencies.to_vec()).unwrap(),
            )),
        ),
    ])
}

fn fixture(rows: Vec<RecordValue>) -> MeasurementSet {
    let mut ms = MeasurementSet::create_memory(
        MeasurementSetBuilder::new()
            .with_optional_subtable(SubtableId::Source)
            .with_optional_subtable(SubtableId::Doppler),
    )
    .unwrap();
    *ms.subtable_mut(SubtableId::Field).unwrap() = Table::from_rows_memory(vec![
        RecordValue::new(vec![integer("SOURCE_ID", 2)]),
        RecordValue::new(vec![integer("SOURCE_ID", 3)]),
    ]);
    let columns = casa_ms::schema::source::REQUIRED_COLUMNS
        .iter()
        .chain(casa_ms::schema::source::OPTIONAL_COLUMNS)
        .filter(|column| {
            matches!(
                column.name,
                "SOURCE_ID" | "SPECTRAL_WINDOW_ID" | "REST_FREQUENCY"
            )
        })
        .copied()
        .collect::<Vec<_>>();
    let schema = casa_ms::build_table_schema(&columns).unwrap();
    *ms.subtable_mut(SubtableId::Source).unwrap() =
        Table::from_rows_with_schema_memory(rows, schema).unwrap();
    ms
}

#[test]
fn mfs_header_rest_frequency_uses_first_matching_source_not_band_centre() {
    let ms = fixture(vec![
        source_row(3, 0, &[9.0e9]),
        source_row(2, 1, &[8.0e9]),
        source_row(2, 0, &[1.2e9, 1.8e9]),
        source_row(2, 0, &[1.3e9]),
    ]);
    assert_eq!(
        continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap(),
        1.2e9
    );
    assert_eq!(
        continuum_rest_frequency_hz(&ms, 0, 1, 1.5e9).unwrap(),
        8.0e9
    );
    assert_eq!(
        continuum_rest_frequency_hz(&ms, 1, 0, 1.5e9).unwrap(),
        9.0e9
    );
}

#[test]
fn mfs_header_rest_frequency_uses_all_spw_source_and_midpoint_fallback() {
    let ms = fixture(vec![source_row(2, -1, &[340.0e9])]);
    assert_eq!(
        continuum_rest_frequency_hz(&ms, 0, 4, 341.4e9).unwrap(),
        340.0e9
    );
    for rows in [
        vec![],
        vec![source_row(2, 0, &[])],
        vec![source_row(2, 0, &[0.0])],
    ] {
        let ms = fixture(rows);
        assert_eq!(
            continuum_rest_frequency_hz(&ms, 0, 0, 341.4e9).unwrap(),
            341.4e9
        );
    }
}

#[test]
fn mfs_header_rest_frequency_refuses_unresolved_doppler_metadata() {
    let mut ms = fixture(vec![source_row(2, 0, &[1.2e9, 1.8e9])]);
    set_active_doppler(&mut ms);
    let error = continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap_err();
    assert!(error.to_string().contains("DOPPLER table is not supported"));
}

#[test]
fn mfs_header_rest_frequency_without_source_uses_midpoint() {
    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    *ms.subtable_mut(SubtableId::Field).unwrap() =
        Table::from_rows_memory(vec![RecordValue::new(vec![integer("SOURCE_ID", -1)])]);
    assert_eq!(
        continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap(),
        1.5e9
    );
}

#[test]
fn mfs_header_rest_frequency_refuses_overlapping_source_key_groups() {
    for rows in [
        vec![source_row(2, 0, &[1.2e9]), source_row(2, -1, &[340.0e9])],
        vec![source_row(2, -1, &[340.0e9]), source_row(2, 0, &[1.2e9])],
        vec![source_row(2, 0, &[]), source_row(2, -1, &[340.0e9])],
    ] {
        let ms = fixture(rows);
        let error = continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap_err();
        assert!(error.to_string().contains("overlapping SOURCE key groups"));
    }
}

#[test]
fn mfs_header_rest_frequency_refuses_multigroup_wildcard_search_ambiguity() {
    for (rows, source_spw) in [
        (
            vec![
                source_row(2, -1, &[340.0e9]),
                source_row(2, 0, &[1.2e9]),
                source_row(2, 1, &[1.8e9]),
            ],
            4,
        ),
        (
            vec![source_row(-1, 9, &[340.0e9]), source_row(2, 2, &[1.2e9])],
            2,
        ),
    ] {
        let ms = fixture(rows);
        let error = continuum_rest_frequency_hz(&ms, 0, source_spw, 1.5e9).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("multiple SOURCE key groups with wildcard ids")
        );
    }
}

#[test]
fn mfs_header_rest_frequency_wildcard_is_the_stored_key_not_the_query() {
    for (stored_source, expected_hz) in [(2, 1.5e9), (-1, 1.2e9)] {
        let mut ms = fixture(vec![source_row(stored_source, 0, &[1.2e9])]);
        *ms.subtable_mut(SubtableId::Field).unwrap() =
            Table::from_rows_memory(vec![RecordValue::new(vec![integer("SOURCE_ID", -1)])]);
        assert_eq!(
            continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap(),
            expected_hz,
        );
    }
}

fn set_active_doppler(ms: &mut MeasurementSet) {
    let column = casa_ms::schema::spectral_window::OPTIONAL_COLUMNS
        .iter()
        .find(|column| column.name == "DOPPLER_ID")
        .unwrap();
    let schema = casa_ms::build_table_schema(&[*column]).unwrap();
    *ms.subtable_mut(SubtableId::SpectralWindow).unwrap() = Table::from_rows_with_schema_memory(
        vec![RecordValue::new(vec![integer("DOPPLER_ID", 7)])],
        schema,
    )
    .unwrap();
}

#[test]
fn mfs_header_rest_frequency_refuses_active_doppler_even_without_source() {
    let mut ms = MeasurementSet::create_memory(
        MeasurementSetBuilder::new().with_optional_subtable(SubtableId::Doppler),
    )
    .unwrap();
    *ms.subtable_mut(SubtableId::Field).unwrap() =
        Table::from_rows_memory(vec![RecordValue::new(vec![integer("SOURCE_ID", 2)])]);
    set_active_doppler(&mut ms);
    let error = continuum_rest_frequency_hz(&ms, 0, 0, 1.5e9).unwrap_err();
    assert!(error.to_string().contains("DOPPLER table is not supported"));
}

/// CASA's FTMachine measures the first two iterator channels even when
/// neither reaches the image's first cubic stencil.
#[test]
fn tracked_aw_density_keeps_the_selected_native_channel_spacing() {
    use crate::mvc_compile_law::synthetic_observation::observation;
    use crate::{Cancel, HostResources, RunContext};
    use casa_imaging_model::compile_observation;
    use serde_json::json;

    let root = tempfile::tempdir().expect("cube fixture");
    let ms = observation(root.path(), 20);
    let mut stored = MeasurementSet::open(&ms).expect("MeasurementSet");
    stored
        .spectral_window_mut()
        .expect("spectral window")
        .set_i32(0, "MEAS_FREQ_REF", 5)
        .expect("TOPO channels");
    stored.save().expect("save TOPO reference");
    drop(stored);
    let request = crate::request::tests::request(json!({
        "vis": ms,
        "imagename": root.path().join("cube"),
        "specmode": "cube",
        "outframe": "TOPO",
        "interpolation": "cubic",
        "gridder": "awproject",
        "cfcache": root.path().join("unused-cache"),
        "weighting": "uniform",
        "perchanweightdensity": true,
        "imsize": 32,
        "cell": "0.3arcsec",
        "spw": "0:1~17",
        "start": "45.536GHz",
        "width": "129MHz",
        "nchan": 6,
    }));
    let context = RunContext {
        host: HostResources::detect().expect("host resources"),
        policy: request.resource_policy(),
        cancel: Cancel::default(),
        summary: None,
    };
    let prepared = crate::compile::prepare(&request, &context).expect("compile cube");
    let snapshot = compile_observation(prepared.snapshot).expect("observation");
    let source = &snapshot.sources()[0];
    let window = &source.selection().spectral_windows()[0];
    assert_eq!(window.channel_indices(), (1..=17).collect::<Vec<_>>());
}

#[test]
fn cube_source_rest_frequency_uses_first_positive_line_of_first_spw() {
    let source_record = |window: SourceWindow, rest_hz: &[f64]| SourceRecord {
        model: None,
        window,
        time: None,
        interval_s: None,
        code: None,
        calibration_group: None,
        direction: None,
        proper_motion_rad_s: None,
        position: None,
        pulsar_id: None,
        num_lines: u32::try_from(rest_hz.len()).expect("line count"),
        transitions: None,
        rest_frequencies: Some(
            rest_hz
                .iter()
                .map(|hz| MFrequency::new(*hz, FrequencyRef::LSRK))
                .collect(),
        ),
        systemic_velocities: None,
    };
    let catalogue = Catalogue {
        fields: vec![FieldEntry {
            name: "M100".to_string(),
            phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
            reference_epoch: None,
            source_name: Some("M100".to_string()),
            source: Some(SourceId(0)),
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: None,
        }],
        sources: vec![SourceEntry {
            name: "M100".to_string(),
            records: vec![
                source_record(SourceWindow::Window(WindowId(0)), &[0.0]),
                source_record(SourceWindow::Window(WindowId(0)), &[115.2712e9, 110.0e9]),
                source_record(SourceWindow::Window(WindowId(0)), &[115.2e9]),
                source_record(SourceWindow::Window(WindowId(1)), &[113.0e9]),
            ],
        }],
        ..Catalogue::default()
    };
    let spw = |spw_id| SourceSpectralWindow {
        spw_id,
        frequency_reference: FrequencyRef::TOPO,
        frequencies_hz: vec![115.0e9],
        channel_widths_hz: vec![1.0e6],
    };
    assert_eq!(
        source_rest_frequency(&catalogue, 0, &[spw(0), spw(1)]),
        Some(115.2712e9)
    );
    assert_eq!(
        source_rest_frequency(&catalogue, 0, &[spw(1), spw(0)]),
        Some(113.0e9)
    );
}

#[test]
fn explicit_cube_restfreq_succeeds_when_source_rows_disagree() {
    use crate::mvc_compile_law::synthetic_observation::observation;
    use crate::{Cancel, HostResources, RunContext};
    use serde_json::json;

    let root = tempfile::tempdir().expect("cube fixture");
    let ms = observation(root.path(), 8);
    let mut stored = MeasurementSet::open(&ms).expect("MeasurementSet");
    stored
        .field_mut()
        .expect("FIELD")
        .table_mut()
        .fill_column_range(
            "SOURCE_ID",
            RowRange::new(0, 1),
            Value::Scalar(ScalarValue::Int32(0)),
        )
        .expect("set SOURCE_ID");
    let source = stored
        .subtable_mut(SubtableId::Source)
        .expect("SOURCE subtable");
    if !source
        .schema()
        .is_some_and(|schema| schema.contains_column("REST_FREQUENCY"))
    {
        source
            .add_column(
                ColumnSchema::array_variable("REST_FREQUENCY", PrimitiveType::Float64, Some(1)),
                None,
            )
            .expect("add REST_FREQUENCY");
    }
    let floats = |values: &[f64]| {
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![values.len()], values.to_vec()).expect("float shape"),
        ))
    };
    source
        .cell_accessor_mut(0, "SPECTRAL_WINDOW_ID")
        .expect("spw cell")
        .set(Value::Scalar(ScalarValue::Int32(0)))
        .expect("set spw 0");
    source
        .cell_accessor_mut(0, "REST_FREQUENCY")
        .expect("restfreq cell")
        .set(floats(&[115.2712e9]))
        .expect("set restfreq 0");
    let mut second = source.row_accessor().row(0).expect("row 0").clone();
    second.upsert("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(-1)));
    second.upsert("REST_FREQUENCY", floats(&[110.201e9]));
    source.add_row(second).expect("add disagreeing SOURCE row");
    stored.save().expect("save disagreeing SOURCE rows");
    drop(stored);

    let request = crate::request::tests::request(json!({
        "vis": ms,
        "imagename": root.path().join("cube-explicit-restfreq"),
        "specmode": "cube",
        "outframe": "LSRK",
        "imsize": 32,
        "cell": "0.3arcsec",
        "nchan": 2,
        "start": "44.0GHz",
        "width": "128MHz",
        "restfreq": "115.2712018GHz",
    }));
    let context = RunContext {
        host: HostResources::detect().expect("host resources"),
        policy: request.resource_policy(),
        cancel: Cancel::default(),
        summary: None,
    };
    let prepared = crate::compile::prepare(&request, &context)
        .expect("explicit restfreq must succeed even when SOURCE rows disagree");
    assert_eq!(
        prepared.geometry.spectral().rest_frequency(),
        casa_imaging_model::RestFrequency::Line {
            hertz: 115_271_201_800.0
        }
    );
}
