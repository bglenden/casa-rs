// SPDX-License-Identifier: LGPL-3.0-or-later
//! Return types recorded by tools/casa-compat/record_casa_returns.py.

use casa_contracts::{CasaKey, CasaValue, TaskReply};
use serde_json::{Value, json};
use std::sync::LazyLock;

pub fn casa(case: &str) -> Value {
    static RECORD: LazyLock<Value> = LazyLock::new(|| {
        let document: Value = serde_json::from_str(include_str!(
            "../../../../resources/casa-compat/casa-6.7.6.14/returns.json"
        ))
        .unwrap();
        assert_eq!(document["casa_version"], "6.7.6.14");
        document
    });
    let recorded = &RECORD["cases"][case]["returns"];
    assert!(!recorded.is_null(), "no recorded return for {case}");
    recorded.clone()
}

#[track_caller]
pub fn succeeded(reply: TaskReply) -> CasaValue {
    let TaskReply::Succeeded { value, .. } = reply else {
        panic!("expected task success: {reply:?}");
    };
    value
}

#[track_caller]
pub fn entry<'a>(record: &'a CasaValue, key: &str) -> &'a CasaValue {
    let CasaValue::Dict { entries } = record else {
        panic!("not a dictionary: {record:?}");
    };
    &entries
        .iter()
        .find(|entry| matches!(&entry.key, CasaKey::String(name) if name == key))
        .unwrap_or_else(|| panic!("missing {key:?} in {record:?}"))
        .value
}

pub fn describe(value: &CasaValue) -> Value {
    let array =
        |dtype: Value, shape: &[usize]| json!({"type": "ndarray", "dtype": dtype, "shape": shape});
    match value {
        CasaValue::None => json!({"type": "None"}),
        CasaValue::Bool { .. } => json!({"type": "bool"}),
        CasaValue::Int { .. } => json!({"type": "int"}),
        CasaValue::Float { .. } => json!({"type": "float"}),
        CasaValue::Complex { .. } => json!({"type": "complex"}),
        CasaValue::String { .. } => json!({"type": "str"}),
        CasaValue::List { items } => {
            json!({"type": "list", "items": items.iter().map(describe).collect::<Vec<_>>()})
        }
        CasaValue::Dict { entries } => json!({
            "type": "dict",
            "items": entries.iter().map(|entry| {
                let kind = match entry.key {
                    CasaKey::String(_) => "str",
                    CasaKey::Int(_) => "int",
                };
                json!([entry.key, kind, describe(&entry.value)])
            }).collect::<Vec<_>>(),
        }),
        CasaValue::BoolArray { shape, .. } => array(json!("bool"), shape),
        CasaValue::IntArray { dtype, shape, .. } => array(json!(dtype), shape),
        CasaValue::FloatArray { dtype, shape, .. } => array(json!(dtype), shape),
        CasaValue::ComplexArray { dtype, shape, .. } => array(json!(dtype), shape),
        CasaValue::UInt64Array { shape, .. } => array(json!("uint64"), shape),
        CasaValue::StrArray { shape, data } => array(json!(CasaValue::str_dtype(data)), shape),
    }
}
