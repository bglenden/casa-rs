// SPDX-License-Identifier: LGPL-3.0-or-later
use super::{fixture, int, options, set, text};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
};
use casa_ms::{MeasurementSet, SubtableId};
use casa_tables::ColumnSchema;
use ndarray::{ArrayD, IxDyn};
use num_complex::Complex32;

#[test]
fn reversed_baseline_transposes_cross_hands_and_preserves_empty_pointing_schema() {
    let root = tempfile::tempdir().expect("root");
    let first = fixture(&root.path().join("first"), "ms_trial.ms");
    let second = fixture(&root.path().join("second"), "ms_trial.ms");
    let keywords = RecordValue::new(vec![RecordField::new("NOTE", text("empty pointing"))]);
    for (path, retained) in [(&first, 0), (&second, 10)] {
        let mut ms = MeasurementSet::open(path).expect("fixture");
        let main = ms.main_table_mut();
        main.remove_rows(
            &(0..main.row_count())
                .filter(|&row| row != retained)
                .collect::<Vec<_>>(),
        )
        .expect("one acquisition");
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        pointing
            .remove_rows(&(0..pointing.row_count()).collect::<Vec<_>>())
            .expect("empty POINTING");
        if retained == 0 {
            pointing
                .add_column(
                    ColumnSchema::scalar("ON_SOURCE", PrimitiveType::Bool),
                    Some(Value::Scalar(ScalarValue::Bool(false))),
                )
                .expect("optional pointing column");
            pointing.set_column_keywords("ON_SOURCE", keywords.clone());
        }
        ms.save().expect("save the one-row fixture");
    }
    let data = ArrayD::from_shape_fn(IxDyn(&[4, 8]), |at| {
        Complex32::new(10.0 * at[0] as f32 + at[1] as f32, 1.0 + at[0] as f32)
    });
    let flag = ArrayD::from_shape_fn(IxDyn(&[4, 8]), |at| at[0] == 1 && at[1] == 2);
    let f32_cell = |values| {
        Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[4]), values).expect("four hands"),
        ))
    };
    let uvw = |values| {
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[3]), values).expect("UVW"),
        ))
    };
    let mut reversed = MeasurementSet::open(&second).expect("second input");
    let mut antennas = reversed
        .subtable_mut(SubtableId::Antenna)
        .expect("ANTENNA")
        .row_accessor_mut();
    let first_antenna = antennas.row(0).expect("first antenna").clone();
    let second_antenna = antennas.row(1).expect("second antenna").clone();
    *antennas.row_mut(0).expect("edit first antenna") = second_antenna;
    *antennas.row_mut(1).expect("edit second antenna") = first_antenna;
    set(
        reversed.main_table_mut(),
        0,
        &[
            ("DATA", Value::Array(ArrayValue::Complex32(data.clone()))),
            ("FLAG", Value::Array(ArrayValue::Bool(flag.clone()))),
            ("WEIGHT", f32_cell(vec![1.0, 2.0, 3.0, 4.0])),
            ("SIGMA", f32_cell(vec![5.0, 6.0, 7.0, 8.0])),
            ("UVW", uvw(vec![1.0, -2.0, 3.0])),
        ],
    );
    reversed.save().expect("save second input");
    drop(reversed);

    let result = root.path().join("result.ms");
    let options = CreationOptions {
        accept: LossKind::ALL.to_vec(),
        padding: PaddingRows::Omitted,
        ..options()
    };
    let inputs = [CreationInput::new(&first), CreationInput::new(&second)];
    CreationPlan::new(&inputs, &options, Destination::New(result.clone()))
        .and_then(CreationPlan::write)
        .expect("create with a reversed baseline");
    let ms = MeasurementSet::open_retained_read(result).expect("reopen output");
    let pointing = ms.subtable(SubtableId::Pointing).expect("POINTING");
    assert_eq!(pointing.row_count(), 0);
    assert_eq!(pointing.column_keywords("ON_SOURCE"), Some(&keywords));
    assert!(
        pointing
            .schema()
            .expect("schema")
            .column("ON_SOURCE")
            .is_some()
    );
    let main = ms.main_table().row_accessor();
    assert_eq!(main.row_count(), 2);
    let row = main.row(1).expect("appended acquisition");
    assert_eq!(row.get("ANTENNA1"), Some(&int(0)));
    assert_eq!(row.get("ANTENNA2"), Some(&int(1)));
    assert_eq!(row.get("UVW"), Some(&uvw(vec![-1.0, 2.0, -3.0])));
    assert_eq!(row.get("WEIGHT"), Some(&f32_cell(vec![1.0, 3.0, 2.0, 4.0])));
    assert_eq!(row.get("SIGMA"), Some(&f32_cell(vec![5.0, 7.0, 6.0, 8.0])));
    let order = [0, 2, 1, 3];
    let data = ArrayD::from_shape_fn(IxDyn(&[4, 8]), |at| data[[order[at[0]], at[1]]].conj());
    let flag = ArrayD::from_shape_fn(IxDyn(&[4, 8]), |at| flag[[order[at[0]], at[1]]]);
    assert_eq!(
        row.get("DATA"),
        Some(&Value::Array(ArrayValue::Complex32(data)))
    );
    assert_eq!(row.get("FLAG"), Some(&Value::Array(ArrayValue::Bool(flag))));

    let without_rows = root.path().join("without-pointing.ms");
    let omit = CreationOptions {
        copy_pointing: false,
        ..options.clone()
    };
    CreationPlan::new(&inputs, &omit, Destination::New(without_rows.clone()))
        .and_then(CreationPlan::write)
        .expect("create without pointing rows");
    let omitted = MeasurementSet::open_retained_read(without_rows).expect("omitted output");
    let pointing = omitted.subtable(SubtableId::Pointing).expect("POINTING");
    assert_eq!(pointing.row_count(), 0);
    assert_eq!(pointing.column_keywords("ON_SOURCE"), Some(&keywords));

    let first_ms = MeasurementSet::open_retained_read(&first).expect("first input");
    let time = |ms: &MeasurementSet| {
        Value::Scalar(
            ms.main_table()
                .cell_accessor(0, "TIME")
                .expect("TIME")
                .scalar()
                .expect("scalar time")
                .clone(),
        )
    };
    let first_time = time(&first_ms);
    let mut second_ms = MeasurementSet::open(&second).expect("second input");
    let second_time = time(&second_ms);
    set(
        second_ms.main_table_mut(),
        0,
        &[("TIME", first_time.clone()), ("TIME_CENTROID", first_time)],
    );
    second_ms.save().expect("duplicate time");
    drop(second_ms);
    let unused = root.path().join("refused.ms");
    let error = CreationPlan::new(&inputs, &options, Destination::New(unused.clone()))
        .err()
        .expect("duplicate baseline acquisition must be refused");
    assert!(error.to_string().contains("also acquire"), "{error}");
    assert!(!unused.exists());

    let mut second_ms = MeasurementSet::open(&second).expect("second input");
    set(
        second_ms.main_table_mut(),
        0,
        &[
            ("TIME", second_time.clone()),
            ("TIME_CENTROID", second_time),
        ],
    );
    let product = ArrayD::from_shape_vec(IxDyn(&[2, 4]), vec![0, 1, 1, 1, 0, 1, 0, 1])
        .expect("two receptor axes");
    set(
        second_ms
            .subtable_mut(SubtableId::Polarization)
            .expect("POLARIZATION"),
        0,
        &[("CORR_PRODUCT", Value::Array(ArrayValue::Int32(product)))],
    );
    second_ms.save().expect("inconsistent CORR_PRODUCT");
    drop(second_ms);
    let error = CreationPlan::new(&inputs, &options, Destination::New(unused.clone()))
        .err()
        .expect("incompatible reversal must be refused");
    assert!(error.to_string().contains("CORR_PRODUCT"), "{error}");
    assert!(!unused.exists());
}
