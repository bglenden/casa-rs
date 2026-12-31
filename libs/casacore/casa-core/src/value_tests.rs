// SPDX-License-Identifier: LGPL-3.0-or-later

use super::{ArrayValue, RecordField, RecordMetadata, RecordValue, ScalarValue, Value};

fn gain_with_comment() -> RecordValue {
    let mut gain = RecordValue::new(vec![
        RecordField::new("isFlagged", Value::Scalar(ScalarValue::Bool(false))),
        RecordField::new("value", Value::Scalar(ScalarValue::Float64(1.125))),
        RecordField::new("unit", Value::Scalar(ScalarValue::String("K".into()))),
    ]);
    assert!(gain.set_field_comment("value", "measured in K"));
    gain
}

#[test]
fn record_field_layout_is_unchanged_and_metadata_sidecar_is_one_pointer() {
    assert_eq!(
        size_of::<RecordValue>(),
        size_of::<Vec<RecordField>>() + size_of::<Option<Box<RecordMetadata>>>()
    );
    assert_eq!(size_of::<Option<Box<RecordMetadata>>>(), size_of::<usize>());
    // RecordField has only `name: String` and `value: Value` (no comment field).
    assert_eq!(
        size_of::<RecordField>(),
        size_of::<String>() + size_of::<Value>()
    );
}

#[test]
fn default_variable_uncommented_record_has_zero_metadata_heap_bytes() {
    let mut record = RecordValue::new(vec![
        RecordField::new("a", Value::Scalar(ScalarValue::Int32(1))),
        RecordField::new(
            "arr",
            Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0])),
        ),
    ]);
    assert!(record.metadata.is_none());
    let base = record.retained_heap_bytes().unwrap();

    // No-op metadata calls must not allocate the side-car.
    record.set_fixed(false);
    assert!(record.set_field_comment("a", ""));
    assert!(record.set_fixed_array_shape("arr", None));
    assert!(record.set_fixed_array_shape("arr", Some(vec![-1])));
    assert!(!record.set_field_comment("missing", "x"));
    assert!(!record.set_fixed_array_shape("a", Some(vec![1])));
    assert!(!record.set_fixed_array_shape("missing", Some(vec![1])));
    assert!(record.metadata.is_none());
    assert_eq!(record.retained_heap_bytes().unwrap(), base);

    // Enabling metadata charges the side-car and its allocations.
    assert!(record.set_field_comment("a", "note"));
    assert!(record.metadata.is_some());
    let with_comment = record.retained_heap_bytes().unwrap();
    assert!(with_comment > base + size_of::<RecordMetadata>());

    assert!(record.set_fixed_array_shape("arr", Some(vec![2])));
    let with_shape = record.retained_heap_bytes().unwrap();
    assert!(with_shape > with_comment);

    // Clearing all non-default metadata frees the side-car back to None.
    assert!(record.set_field_comment("a", ""));
    assert!(record.set_fixed_array_shape("arr", Some(vec![-1])));
    assert!(record.metadata.is_none());
    assert_eq!(record.retained_heap_bytes().unwrap(), base);
}

#[test]
fn metadata_survives_upsert_rename_reorder_and_clone() {
    let mut rec = gain_with_comment();
    rec.set_fixed(true);
    rec.push(RecordField::new(
        "vec",
        Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0])),
    ));
    assert!(rec.set_fixed_array_shape("vec", Some(vec![3])));
    assert!(rec.set_field_comment("vec", "three values"));

    // Application field literally named "comment" stays separate from comments.
    rec.upsert(
        "comment",
        Value::Scalar(ScalarValue::String("application value".into())),
    );
    assert!(rec.set_field_comment("comment", "doc on comment field"));
    assert_eq!(rec.field_comment("value"), Some("measured in K"));
    assert_eq!(rec.field_comment("comment"), Some("doc on comment field"));
    assert_eq!(
        rec.get("comment"),
        Some(&Value::Scalar(ScalarValue::String(
            "application value".into()
        )))
    );

    // upsert keeps field comment and matching fixed array shape.
    rec.upsert("value", Value::Scalar(ScalarValue::Float64(2.5)));
    assert_eq!(rec.field_comment("value"), Some("measured in K"));
    rec.upsert(
        "vec",
        Value::Array(ArrayValue::from_f64_vec(vec![4.0, 5.0, 6.0])),
    );
    assert_eq!(rec.fixed_array_shape("vec"), Some(&[3][..]));

    // upsert with a different array shape drops the stale fixed shape.
    rec.upsert(
        "vec",
        Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0])),
    );
    assert_eq!(rec.fixed_array_shape("vec"), None);
    assert_eq!(rec.field_comment("vec"), Some("three values"));

    // Reordering via fields_mut keeps comments keyed to their fields.
    let cloned = rec.clone();
    rec.fields_mut().reverse();
    rec.fields_mut()
        .sort_unstable_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(rec.field_comment("value"), Some("measured in K"));
    assert_eq!(rec.field_comment("vec"), Some("three values"));
    assert_eq!(rec.field_comment("comment"), Some("doc on comment field"));
    assert_eq!(rec.field_comment("value"), cloned.field_comment("value"));

    // rename_field moves metadata; same-name rename is a no-op.
    assert!(rec.rename_field("value", "value"));
    assert_eq!(rec.field_comment("value"), Some("measured in K"));
    assert!(rec.rename_field("value", "amplitude"));
    assert_eq!(rec.field_comment("value"), None);
    assert_eq!(rec.field_comment("amplitude"), Some("measured in K"));
    assert!(!rec.rename_field("missing", "x"));

    // remove drops metadata for removed fields.
    assert!(rec.remove("amplitude").is_some());
    assert_eq!(rec.field_comment("amplitude"), None);
    assert!(rec.metadata.is_some()); // still fixed + other comments

    // into_fields preserves order and drops metadata.
    let expected_names: Vec<String> = rec.fields().iter().map(|f| f.name.clone()).collect();
    let fields = rec.into_fields();
    assert_eq!(
        fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
        expected_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    );
}

#[test]
fn partial_eq_distinguishes_metadata_and_ignores_comment_insertion_order() {
    let base = RecordValue::new(vec![
        RecordField::new("a", Value::Scalar(ScalarValue::Int32(1))),
        RecordField::new("b", Value::Scalar(ScalarValue::Int32(2))),
    ]);

    let mut fixed = base.clone();
    fixed.set_fixed(true);
    assert_ne!(base, fixed);
    fixed.set_fixed(false);
    assert_eq!(base, fixed);

    let mut c1 = base.clone();
    assert!(c1.set_field_comment("a", "first"));
    assert!(c1.set_field_comment("b", "second"));

    let mut c2 = base.clone();
    assert!(c2.set_field_comment("b", "second"));
    assert!(c2.set_field_comment("a", "first"));
    assert_eq!(c1, c2);
    assert_ne!(base, c1);

    // Duplicate field names: removing one keeps metadata until the last is gone.
    let mut dup = RecordValue::new(vec![RecordField::new(
        "k",
        Value::Scalar(ScalarValue::Int32(1)),
    )]);
    assert!(dup.set_field_comment("k", "doc"));
    dup.push(RecordField::new("k", Value::Scalar(ScalarValue::Int32(2))));
    assert!(dup.remove("k").is_some());
    assert_eq!(dup.field_comment("k"), Some("doc"));
    assert!(dup.remove("k").is_some());
    assert_eq!(dup.field_comment("k"), None);
    assert!(dup.metadata.is_none());
}
