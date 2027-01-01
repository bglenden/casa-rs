// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::column_def::build_table_schema;
use crate::schema;
use casa_core::RecordField;
use casa_measures::table_measures::{
    MeasRefDesc, MeasureType, TableMeasDesc, frequency_ref_for_table_code,
};
use casa_tables::{ColumnSchema, TableSchema};

fn make_spw_table(freq_ref: i32, ref_freq: f64, chan_freqs: &[f64]) -> Table {
    let schema =
        build_table_schema(schema::spectral_window::REQUIRED_COLUMNS).expect("valid schema");
    let mut table = Table::with_schema(schema);

    let widths = vec![1.0e6; chan_freqs.len()];
    let n = chan_freqs.len();

    let make_arr = |v: &[f64]| -> ArrayValue {
        ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap())
    };

    let row = RecordValue::new(vec![
        RecordField::new("CHAN_FREQ", Value::Array(make_arr(chan_freqs))),
        RecordField::new("CHAN_WIDTH", Value::Array(make_arr(&widths))),
        RecordField::new("EFFECTIVE_BW", Value::Array(make_arr(&widths))),
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new(
            "FREQ_GROUP_NAME",
            Value::Scalar(ScalarValue::String(String::new())),
        ),
        RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
        RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(freq_ref))),
        RecordField::new("NAME", Value::Scalar(ScalarValue::String(String::new()))),
        RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
        RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(n as i32))),
        RecordField::new(
            "REF_FREQUENCY",
            Value::Scalar(ScalarValue::Float64(ref_freq)),
        ),
        RecordField::new("RESOLUTION", Value::Array(make_arr(&widths))),
        RecordField::new(
            "TOTAL_BANDWIDTH",
            Value::Scalar(ScalarValue::Float64(n as f64 * 1.0e6)),
        ),
    ]);
    table.add_row(row).unwrap();
    table
}

fn make_spw_table_with_extras(
    extra_cols: Vec<ColumnSchema>,
    rows: &[(i32, f64, Vec<RecordField>)],
) -> Table {
    let base = build_table_schema(schema::spectral_window::REQUIRED_COLUMNS).unwrap();
    let mut columns = base.columns().to_vec();
    columns.extend(extra_cols);
    let mut table = Table::with_schema(TableSchema::new(columns).unwrap());
    let make_arr = |v: &[f64]| -> ArrayValue {
        ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap())
    };
    for &(freq_ref, ref_freq, ref extras) in rows {
        let mut fields = vec![
            RecordField::new("CHAN_FREQ", Value::Array(make_arr(&[ref_freq]))),
            RecordField::new("CHAN_WIDTH", Value::Array(make_arr(&[1.0e6]))),
            RecordField::new("EFFECTIVE_BW", Value::Array(make_arr(&[1.0e6]))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "FREQ_GROUP_NAME",
                Value::Scalar(ScalarValue::String(String::new())),
            ),
            RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(freq_ref))),
            RecordField::new("NAME", Value::Scalar(ScalarValue::String(String::new()))),
            RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(2))),
            RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new(
                "REF_FREQUENCY",
                Value::Scalar(ScalarValue::Float64(ref_freq)),
            ),
            RecordField::new("RESOLUTION", Value::Array(make_arr(&[1.0e6]))),
            RecordField::new(
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(1.0e6)),
            ),
        ];
        fields.extend(extras.iter().cloned());
        table.add_row(RecordValue::new(fields)).unwrap();
    }
    table
}

fn s(name: &str, value: &str) -> RecordField {
    RecordField::new(name, Value::Scalar(ScalarValue::String(value.into())))
}

fn i(name: &str, value: i32) -> RecordField {
    RecordField::new(name, Value::Scalar(ScalarValue::Int32(value)))
}

fn b(name: &str, value: bool) -> RecordField {
    RecordField::new(name, Value::Scalar(ScalarValue::Bool(value)))
}

fn f(name: &str, value: f64) -> RecordField {
    RecordField::new(name, Value::Scalar(ScalarValue::Float64(value)))
}

fn freq_record(refer: &str, value: f64, unit: &str, offset: Option<RecordValue>) -> RecordValue {
    let mut fields = vec![
        s("type", "frequency"),
        s("refer", refer),
        RecordField::new(
            "m0",
            Value::Record(RecordValue::new(vec![f("value", value), s("unit", unit)])),
        ),
    ];
    if let Some(nested) = offset {
        fields.push(RecordField::new("offset", Value::Record(nested)));
    }
    RecordValue::new(fields)
}

fn set_col_meta(table: &mut Table, col: &str, info: RecordValue, units: Option<Value>) {
    let mut fields = vec![RecordField::new("MEASINFO", Value::Record(info))];
    if let Some(units) = units {
        fields.push(RecordField::new("QuantumUnits", units));
    }
    table.set_column_keywords(col, RecordValue::new(fields));
}

fn unit_arr(units: &[&str]) -> Option<Value> {
    Some(Value::Array(ArrayValue::from_string_vec(
        units.iter().map(|&u| u.to_string()).collect(),
    )))
}

fn std_var_int_fields(ref_col: &str, codes_as_i64: bool) -> Vec<RecordField> {
    let names = [
        "REST",
        "LSRK",
        "LSRD",
        "BARY",
        "GEO",
        "TOPO",
        "GALACTO",
        "LGROUP",
        "CMB",
        "Undefined",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let codes = if codes_as_i64 {
        ArrayValue::from_i64_vec(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 64])
    } else {
        ArrayValue::from_u32_vec(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 64])
    };
    vec![
        s("type", "frequency"),
        s("VarRefCol", ref_col),
        RecordField::new(
            "TabRefTypes",
            Value::Array(ArrayValue::from_string_vec(names)),
        ),
        RecordField::new("TabRefCodes", Value::Array(codes)),
    ]
}

#[test]
fn chan_freq_with_topo_ref() {
    let freqs = [1.0e9, 1.001e9, 1.002e9];
    let table = make_spw_table(5, 1.0e9, &freqs); // 5 = TOPO

    let col = ChanFreqColumn::new(&table);
    let mfreqs = col.get_frequencies(0).unwrap();
    assert_eq!(mfreqs.len(), 3);
    assert_eq!(mfreqs[0].refer(), FrequencyRef::TOPO);
    assert!((mfreqs[0].hz() - 1.0e9).abs() < 1.0);
    assert!((mfreqs[2].hz() - 1.002e9).abs() < 1.0);
}

#[test]
fn ref_frequency_round_trip() {
    let table = make_spw_table(1, 1.42e9, &[1.42e9]); // 1 = LSRK
    let col = ChanFreqColumn::new(&table);
    let rf = col.get_ref_frequency(0).unwrap();
    assert_eq!(rf.refer(), FrequencyRef::LSRK);
    assert!((rf.hz() - 1.42e9).abs() < 1.0);
}

#[test]
fn table_reference_mapping_takes_precedence_over_canonical_integer_codes() {
    for (code, names, codes, expected) in [
        (
            64,
            vec!["LSRK", "Undefined"],
            vec![64, 9],
            FrequencyRef::LSRK,
        ),
        (
            9,
            vec!["LSRK", "Undefined"],
            vec![64, 9],
            FrequencyRef::Undefined,
        ),
        (36, vec!["LSRK"], vec![27], FrequencyRef::Undefined),
    ] {
        let mut table = make_spw_table(code, 1.4e9, &[1.4e9]);
        TableMeasDesc::new_variable_int(
            "CHAN_FREQ",
            MeasureType::Frequency,
            "MEAS_FREQ_REF",
            names.into_iter().map(str::to_string).collect(),
            codes,
        )
        .unwrap()
        .write(&mut table)
        .unwrap();
        let column = ChanFreqColumn::new(&table);
        assert_eq!(column.frequency_reference(0).unwrap(), expected);
        assert_eq!(column.get_frequencies(0).unwrap()[0].refer(), expected);
        assert_eq!(column.get_ref_frequency(0).unwrap().refer(), expected);
    }
}

#[test]
fn channel_and_reference_frequency_use_their_own_measure_metadata() {
    let mut table = make_spw_table(64, 1.4e9, &[1.4e9]);
    TableMeasDesc::new_fixed("CHAN_FREQ", MeasureType::Frequency, "BARY")
        .write(&mut table)
        .unwrap();
    TableMeasDesc::new_fixed("REF_FREQUENCY", MeasureType::Frequency, "LSRK")
        .write(&mut table)
        .unwrap();
    let column = ChanFreqColumn::new(&table);
    assert_eq!(
        column.get_frequencies(0).unwrap()[0].refer(),
        FrequencyRef::BARY
    );
    assert_eq!(
        column.get_ref_frequency(0).unwrap().refer(),
        FrequencyRef::LSRK
    );
}

#[test]
fn malformed_frequency_metadata_is_not_treated_as_canonical_codes() {
    let mut table = make_spw_table(64, 1.4e9, &[1.4e9]);
    table.set_column_keywords(
        "CHAN_FREQ",
        RecordValue::new(vec![RecordField::new(
            "MEASINFO",
            Value::Scalar(ScalarValue::Int32(1)),
        )]),
    );
    let error = ChanFreqColumn::new(&table)
        .frequency_reference(0)
        .unwrap_err();
    assert!(error.to_string().contains("invalid MEASINFO"), "{error}");
}

#[test]
fn type_only_frequency_metadata_uses_casacores_rest_default() {
    let mut table = make_spw_table(3, 1.4e9, &[1.4e9]);
    for name in ["CHAN_FREQ", "REF_FREQUENCY"] {
        set_col_meta(
            &mut table,
            name,
            RecordValue::new(vec![s("type", "frequency")]),
            None,
        );
    }
    let column = ChanFreqColumn::new(&table);
    assert_eq!(column.frequency_reference(0).unwrap(), FrequencyRef::REST);
    assert_eq!(
        column.reference_frequency_reference(0).unwrap(),
        FrequencyRef::REST
    );
}

#[test]
fn integer_reference_without_mapping_keywords_uses_standard_codes() {
    for (code, expected) in [(3, FrequencyRef::BARY), (64, FrequencyRef::Undefined)] {
        let mut table = make_spw_table(code, 1.4e9, &[1.4e9]);
        for name in ["CHAN_FREQ", "REF_FREQUENCY"] {
            TableMeasDesc::new_variable_string(name, MeasureType::Frequency, "MEAS_FREQ_REF")
                .write(&mut table)
                .unwrap();
        }
        let column = ChanFreqColumn::new(&table);
        assert_eq!(column.frequency_reference(0).unwrap(), expected);
        assert_eq!(column.reference_frequency_reference(0).unwrap(), expected);
    }
}

#[test]
fn new_measurement_sets_have_explicit_variable_frequency_references() {
    let ms = crate::MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap();
    let spw = ms
        .subtable(crate::schema::SubtableId::SpectralWindow)
        .unwrap();
    for column in ["CHAN_FREQ", "REF_FREQUENCY"] {
        let desc = TableMeasDesc::reconstruct(spw, column).unwrap();
        let MeasRefDesc::VariableInt {
            ref_column,
            tab_ref_types,
            tab_ref_codes,
        } = desc.ref_desc()
        else {
            panic!("{column} must use the row's frequency reference");
        };
        assert_eq!(ref_column, "MEAS_FREQ_REF");
        assert_eq!(
            frequency_ref_for_table_code(tab_ref_types, tab_ref_codes, 3),
            Some(FrequencyRef::BARY)
        );
        assert_eq!(
            frequency_ref_for_table_code(tab_ref_types, tab_ref_codes, 64),
            Some(FrequencyRef::Undefined)
        );
    }
}

#[test]
fn unknown_freq_ref_code_errors() {
    let table = make_spw_table(99, 1.42e9, &[1.42e9]);
    let col = ChanFreqColumn::new(&table);
    assert!(matches!(
        col.get_ref_frequency(0),
        Err(MsError::InvalidMeasureCode {
            table,
            column,
            code: 99
        }) if table == "SPECTRAL_WINDOW" && column == "MEAS_FREQ_REF"
    ));
}

#[test]
fn fixed_and_nested_offsets_preserve_frames_and_resolve_sum() {
    let mut table = make_spw_table_with_extras(vec![], &[(1, 44.512, vec![])]);
    let fixed = RecordValue::new(vec![
        s("type", "frequency"),
        s("Ref", "LSRK"),
        RecordField::new(
            "RefOffMsr",
            Value::Record(freq_record("LSRK", 1.25, "GHz", None)),
        ),
    ]);
    set_col_meta(&mut table, "REF_FREQUENCY", fixed, unit_arr(&["GHz"]));
    let observed = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    assert_eq!(observed.frequency.refer(), FrequencyRef::LSRK);
    assert!((observed.frequency.hz() - 44.512e9).abs() < 1e-3);
    let offset = observed.offset.as_deref().unwrap();
    assert_eq!(offset.frequency.refer(), FrequencyRef::LSRK);
    assert!((offset.frequency.hz() - 1.25e9).abs() < 1e-3);
    let resolved = ChanFreqColumn::new(&table).get_ref_frequency(0).unwrap();
    assert_eq!(resolved.refer(), FrequencyRef::LSRK);
    assert!((resolved.hz() - 45.762e9).abs() < 1e-3);

    // Nested fixed offset: 44.512 GHz + 1.0 GHz + 250 MHz = 45.762 GHz LSRK.
    let nested = freq_record(
        "LSRK",
        1.0,
        "GHz",
        Some(freq_record("LSRK", 250.0, "MHz", None)),
    );
    let info = RecordValue::new(vec![
        s("type", "frequency"),
        s("Ref", "LSRK"),
        RecordField::new("RefOffMsr", Value::Record(nested)),
    ]);
    set_col_meta(&mut table, "REF_FREQUENCY", info, unit_arr(&["GHz"]));
    let observed = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    let outer = observed.offset.as_deref().unwrap();
    assert!((outer.frequency.hz() - 1.0e9).abs() < 1e-3);
    assert!((outer.offset.as_deref().unwrap().frequency.hz() - 250.0e6).abs() < 1e-3);
    assert!((observed.resolve_offset(&MeasFrame::new()).unwrap().hz() - 45.762e9).abs() < 1e-3);

    // Cross-frame offset is preserved and rejected when resolving without a frame.
    let cross = RecordValue::new(vec![
        s("type", "frequency"),
        s("Ref", "LSRK"),
        RecordField::new(
            "RefOffMsr",
            Value::Record(freq_record("TOPO", 1.25, "GHz", None)),
        ),
    ]);
    set_col_meta(&mut table, "REF_FREQUENCY", cross, unit_arr(&["GHz"]));
    let observed = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    assert_eq!(observed.frequency.refer(), FrequencyRef::LSRK);
    assert_eq!(
        observed.offset.as_deref().unwrap().frequency.refer(),
        FrequencyRef::TOPO
    );
    assert!(matches!(
        observed.resolve_offset(&MeasFrame::new()),
        Err(MsError::Measure(_))
    ));

    // Negative offset, Undefined frame, and RefOffvarPerArr=true with no RefOffCol match CASA.
    let undef = RecordValue::new(vec![
        s("type", "frequency"),
        s("Ref", "Undefined"),
        b("RefOffvarPerArr", true),
        RecordField::new(
            "RefOffMsr",
            Value::Record(freq_record("Undefined", -1.25, "GHz", None)),
        ),
    ]);
    set_col_meta(&mut table, "REF_FREQUENCY", undef, unit_arr(&["GHz"]));
    let observed = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    assert_eq!(observed.frequency.refer(), FrequencyRef::Undefined);
    assert!((observed.offset.unwrap().frequency.hz() + 1.25e9).abs() < 1e-3);
}

#[test]
fn variable_offsets_keep_per_row_frames_and_follow_chains() {
    let extras = vec![
        ColumnSchema::scalar("FREQ_OFF", PrimitiveType::Float64),
        ColumnSchema::scalar("OFF_REF", PrimitiveType::Int32),
        ColumnSchema::scalar("OFF2", PrimitiveType::Float64),
        ColumnSchema::scalar("REF_STR", PrimitiveType::String),
    ];
    let mut table = make_spw_table_with_extras(
        extras,
        &[
            (
                1,
                44_512_000.0,
                vec![
                    f("FREQ_OFF", 100.0),
                    i("OFF_REF", 3),
                    f("OFF2", 250_000.0),
                    s("REF_STR", "BARY"),
                ],
            ),
            (
                5,
                45_000_000.0,
                vec![
                    f("FREQ_OFF", 200.0),
                    i("OFF_REF", 5),
                    f("OFF2", 500_000.0),
                    s("REF_STR", "GEO"),
                ],
            ),
        ],
    );
    let mut main_fields = std_var_int_fields("MEAS_FREQ_REF", false);
    main_fields.push(s("Ref", "REST")); // VarRefCol takes precedence over Ref.
    main_fields.push(s("RefOffCol", "FREQ_OFF"));
    set_col_meta(
        &mut table,
        "REF_FREQUENCY",
        RecordValue::new(main_fields),
        unit_arr(&["kHz"]),
    );
    let mut off_fields = std_var_int_fields("OFF_REF", true);
    off_fields.push(s("RefOffCol", "OFF2"));
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        RecordValue::new(off_fields),
        unit_arr(&["MHz", "GHz"]),
    );
    set_col_meta(
        &mut table,
        "OFF2",
        RecordValue::new(vec![s("type", "frequency"), s("Ref", "LSRK")]),
        unit_arr(&["kHz"]),
    );

    // Row 0 must stay BARY (not leak row 1's TOPO frame as CASA 6.7.6.14 does).
    let row0 = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    let row1 = ChanFreqColumn::ref_frequency_measure(&table, 1).unwrap();
    assert_eq!(row0.frequency.refer(), FrequencyRef::LSRK);
    assert!((row0.frequency.hz() - 44.512e9).abs() < 1e-3);
    let off0 = row0.offset.as_deref().unwrap();
    assert_eq!(off0.frequency.refer(), FrequencyRef::BARY);
    assert!((off0.frequency.hz() - 100.0e6).abs() < 1e-3);
    assert!((off0.offset.as_deref().unwrap().frequency.hz() - 250.0e6).abs() < 1e-3);

    assert_eq!(row1.frequency.refer(), FrequencyRef::TOPO);
    assert!((row1.frequency.hz() - 45.0e9).abs() < 1e-3);
    let off1 = row1.offset.as_deref().unwrap();
    assert_eq!(off1.frequency.refer(), FrequencyRef::TOPO);
    assert!((off1.frequency.hz() - 200.0e6).abs() < 1e-3);
    assert!((off1.offset.as_deref().unwrap().frequency.hz() - 500.0e6).abs() < 1e-3);

    // Variable offset takes precedence over fixed RefOffMsr, and string VarRefCol works per row.
    set_col_meta(
        &mut table,
        "REF_FREQUENCY",
        RecordValue::new(vec![
            s("type", "frequency"),
            s("VarRefCol", "REF_STR"),
            RecordField::new(
                "RefOffMsr",
                Value::Record(freq_record("LSRK", 1.0, "GHz", None)),
            ),
            s("RefOffCol", "FREQ_OFF"),
        ]),
        unit_arr(&["kHz"]),
    );
    let row0 = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    let row1 = ChanFreqColumn::ref_frequency_measure(&table, 1).unwrap();
    assert_eq!(row0.frequency.refer(), FrequencyRef::BARY);
    assert_eq!(row1.frequency.refer(), FrequencyRef::GEO);
    assert!((row0.offset.unwrap().frequency.hz() - 100.0e6).abs() < 1e-3);

    // Variable offset column carrying its own fixed RefOffMsr.
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        RecordValue::new(vec![
            s("type", "frequency"),
            s("Ref", "LSRK"),
            RecordField::new(
                "RefOffMsr",
                Value::Record(freq_record("LSRK", 0.25, "GHz", None)),
            ),
        ]),
        unit_arr(&["MHz"]),
    );
    let row0 = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
    let off0 = row0.offset.as_deref().unwrap();
    assert!((off0.frequency.hz() - 100.0e6).abs() < 1e-3);
    assert!((off0.offset.as_deref().unwrap().frequency.hz() - 250.0e6).abs() < 1e-3);
}

#[test]
fn mixed_units_and_type_only_offsets_match_casa_conversions() {
    let mut table = make_spw_table_with_extras(vec![], &[(1, 44.512, vec![])]);
    for (value, unit, expected_hz) in [
        (0.21, "m", 1_427_583_133.333_333_5),
        (1.0e-9, "s", 1.0e9),
        (1.0e-5, "eV", 2_417_988_340.157_005_3),
    ] {
        let info = RecordValue::new(vec![
            s("type", "frequency"),
            RecordField::new(
                "RefOffMsr",
                Value::Record(freq_record("LSRK", value, unit, None)),
            ),
        ]);
        set_col_meta(
            &mut table,
            "REF_FREQUENCY",
            info,
            Some(Value::Scalar(ScalarValue::String("GHz".into()))),
        );
        let observed = ChanFreqColumn::ref_frequency_measure(&table, 0).unwrap();
        assert_eq!(observed.frequency.refer(), FrequencyRef::REST);
        let off_hz = observed.offset.unwrap().frequency.hz();
        assert!(
            (off_hz - expected_hz).abs() / expected_hz < 1e-12,
            "{unit}: {off_hz} vs {expected_hz}"
        );
    }
}

fn make_malformed_offset_table() -> Table {
    let extras = vec![
        ColumnSchema::scalar("FREQ_OFF", PrimitiveType::Float64),
        ColumnSchema::scalar("OFF2", PrimitiveType::Float64),
        ColumnSchema::scalar("BAD_FLOAT_OFF", PrimitiveType::Float32),
        ColumnSchema::array_fixed("BAD_ARR_OFF", PrimitiveType::Float64, vec![1]),
    ];
    let mut table = make_spw_table_with_extras(
        extras,
        &[(
            1,
            44.512,
            vec![
                f("FREQ_OFF", 10.0),
                f("OFF2", 20.0),
                RecordField::new("BAD_FLOAT_OFF", Value::Scalar(ScalarValue::Float32(10.0))),
                RecordField::new(
                    "BAD_ARR_OFF",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![1], vec![10.0]).unwrap(),
                    )),
                ),
            ],
        )],
    );
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        RecordValue::new(vec![s("type", "frequency"), s("Ref", "LSRK")]),
        unit_arr(&["Hz"]),
    );
    table
}

fn assert_bad_ref_frequency_cases(table: &mut Table, bad_cases: Vec<(RecordValue, Option<Value>)>) {
    for (index, (info, units)) in bad_cases.into_iter().enumerate() {
        set_col_meta(table, "REF_FREQUENCY", info, units);
        assert!(
            ChanFreqColumn::ref_frequency_measure(table, 0).is_err(),
            "case {index} unexpectedly succeeded"
        );
    }
}

#[test]
fn malformed_ref_off_msr_descriptors_are_rejected() {
    let mut table = make_malformed_offset_table();
    let rec = RecordValue::new;
    let dir_rec = rec(vec![
        s("type", "direction"),
        s("refer", "J2000"),
        RecordField::new(
            "m0",
            Value::Record(rec(vec![f("value", 0.1), s("unit", "rad")])),
        ),
    ]);
    let mut nested_bad = freq_record("LSRK", 1.0, "GHz", None);
    nested_bad.upsert("offset", Value::Scalar(ScalarValue::Int32(42)));
    let mut extra_m1 = freq_record("LSRK", 1.0, "GHz", None);
    extra_m1.upsert(
        "m1",
        Value::Record(rec(vec![f("value", 2.0), s("unit", "GHz")])),
    );
    let bad_bool_m0 = rec(vec![
        s("type", "frequency"),
        s("refer", "LSRK"),
        RecordField::new(
            "m0",
            Value::Record(rec(vec![b("value", true), s("unit", "GHz")])),
        ),
    ]);
    let missing_m0 = rec(vec![s("type", "frequency"), s("refer", "LSRK")]);

    let bad_cases = vec![
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                i("RefOffMsr", 123),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new("RefOffMsr", Value::Record(dir_rec)),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new(
                    "RefOffMsr",
                    Value::Record(freq_record("BOGUS", 1.0, "Hz", None)),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new(
                    "RefOffMsr",
                    Value::Record(freq_record("LSRK", 1.0, "Jy", None)),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new(
                    "RefOffMsr",
                    Value::Record(freq_record("LSRK", 1.0, "", None)),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new("RefOffMsr", Value::Record(nested_bad)),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new("RefOffMsr", Value::Record(extra_m1)),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new("RefOffMsr", Value::Record(bad_bool_m0)),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new("RefOffMsr", Value::Record(missing_m0)),
            ]),
            unit_arr(&["Hz"]),
        ),
        // Invalid RefOffMsr even when RefOffCol takes precedence.
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                RecordField::new(
                    "RefOffMsr",
                    Value::Record(freq_record("LSRK", 1.0, "Jy", None)),
                ),
                s("RefOffCol", "FREQ_OFF"),
            ]),
            unit_arr(&["Hz"]),
        ),
    ];
    assert_bad_ref_frequency_cases(&mut table, bad_cases);
}

#[test]
fn malformed_ref_off_col_units_and_var_ref_descriptors_are_rejected() {
    let mut table = make_malformed_offset_table();
    let rec = RecordValue::new;
    let bad_cases = vec![
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                i("RefOffCol", 7),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffCol", "MISSING"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffCol", "BAD_FLOAT_OFF"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffCol", "BAD_ARR_OFF"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffCol", "REF_FREQUENCY"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffCol", "FREQ_OFF"),
                b("RefOffvarPerArr", true),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("Ref", "LSRK"),
                s("RefOffvarPerArr", "yes"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (rec(vec![s("type", "frequency"), s("Ref", "LSRK")]), None),
        (
            rec(vec![s("type", "frequency"), s("Ref", "LSRK")]),
            unit_arr(&[]),
        ),
        (
            rec(vec![s("type", "frequency"), s("Ref", "LSRK")]),
            unit_arr(&["GHz", "MHz"]),
        ),
        (
            rec(vec![s("type", "frequency"), s("Ref", "LSRK")]),
            unit_arr(&["Jy"]),
        ),
        (
            rec(vec![s("type", "frequency"), i("Ref", 1)]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![s("type", "frequency"), i("VarRefCol", 1)]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("VarRefCol", "REF_FREQUENCY"),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("VarRefCol", "MEAS_FREQ_REF"),
                RecordField::new(
                    "TabRefTypes",
                    Value::Array(ArrayValue::from_string_vec(vec!["LSRK".into()])),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("VarRefCol", "MEAS_FREQ_REF"),
                RecordField::new(
                    "TabRefTypes",
                    Value::Array(ArrayValue::from_string_vec(vec![
                        "LSRK".into(),
                        "TOPO".into(),
                    ])),
                ),
                RecordField::new(
                    "TabRefCodes",
                    Value::Array(ArrayValue::from_u32_vec(vec![1])),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
        (
            rec(vec![
                s("type", "frequency"),
                s("VarRefCol", "MEAS_FREQ_REF"),
                RecordField::new(
                    "TabRefTypes",
                    Value::Array(ArrayValue::from_string_vec(vec!["LSRK".into()])),
                ),
                RecordField::new(
                    "TabRefCodes",
                    Value::Array(ArrayValue::from_u32_vec(vec![u32::MAX])),
                ),
            ]),
            unit_arr(&["Hz"]),
        ),
    ];
    assert_bad_ref_frequency_cases(&mut table, bad_cases);
}

#[test]
fn malformed_offset_cycles_and_chan_freq_isolation() {
    let mut table = make_malformed_offset_table();
    let rec = RecordValue::new;

    // Two-hop cycle: REF_FREQUENCY -> FREQ_OFF -> OFF2 -> FREQ_OFF.
    set_col_meta(
        &mut table,
        "REF_FREQUENCY",
        rec(vec![
            s("type", "frequency"),
            s("Ref", "LSRK"),
            s("RefOffCol", "FREQ_OFF"),
        ]),
        unit_arr(&["Hz"]),
    );
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        rec(vec![
            s("type", "frequency"),
            s("Ref", "LSRK"),
            s("RefOffCol", "OFF2"),
        ]),
        unit_arr(&["Hz"]),
    );
    set_col_meta(
        &mut table,
        "OFF2",
        rec(vec![
            s("type", "frequency"),
            s("Ref", "LSRK"),
            s("RefOffCol", "FREQ_OFF"),
        ]),
        unit_arr(&["Hz"]),
    );
    assert!(ChanFreqColumn::ref_frequency_measure(&table, 0).is_err());

    // Offset column without MEASINFO, wrong type, or missing QuantumUnits is rejected.
    table.set_column_keywords("FREQ_OFF", rec(vec![]));
    assert!(ChanFreqColumn::ref_frequency_measure(&table, 0).is_err());
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        rec(vec![s("type", "direction"), s("Ref", "J2000")]),
        unit_arr(&["rad"]),
    );
    assert!(ChanFreqColumn::ref_frequency_measure(&table, 0).is_err());
    set_col_meta(
        &mut table,
        "FREQ_OFF",
        rec(vec![s("type", "frequency"), s("Ref", "LSRK")]),
        None,
    );
    assert!(ChanFreqColumn::ref_frequency_measure(&table, 0).is_err());

    // Malformed offset on REF_FREQUENCY must not break CHAN_FREQ reads.
    set_col_meta(
        &mut table,
        "REF_FREQUENCY",
        rec(vec![
            s("type", "frequency"),
            s("Ref", "LSRK"),
            i("RefOffMsr", 123),
        ]),
        unit_arr(&["Hz"]),
    );
    assert_eq!(
        ChanFreqColumn::new(&table).get_frequencies(0).unwrap()[0].refer(),
        FrequencyRef::LSRK
    );

    // Missing MEASINFO on REF_FREQUENCY inherits CHAN_FREQ frame only, never its offset.
    let mut chan_table = make_spw_table_with_extras(vec![], &[(1, 44.512, vec![])]);
    set_col_meta(
        &mut chan_table,
        "CHAN_FREQ",
        rec(vec![
            s("type", "frequency"),
            s("Ref", "BARY"),
            RecordField::new(
                "RefOffMsr",
                Value::Record(freq_record("BARY", 1.0, "GHz", None)),
            ),
        ]),
        unit_arr(&["Hz"]),
    );
    let observed = ChanFreqColumn::ref_frequency_measure(&chan_table, 0).unwrap();
    assert_eq!(observed.frequency.refer(), FrequencyRef::BARY);
    assert!(observed.offset.is_none());
}
