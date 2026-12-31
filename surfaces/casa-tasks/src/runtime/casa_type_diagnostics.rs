// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's recorded parameter type refusals.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use casa_contracts::ParameterValue;

/// A message only when the recorded CASA type validator would also reject
/// the value. CASA coerces integers and booleans to floats and accepts
/// booleans as integers; native refusals of those values keep their own text.
pub(crate) fn type_refusal(surface: &str, name: &str, value: &ParameterValue) -> Option<String> {
    if let Some(kind) = direct_type(surface, name) {
        return (type_accepts(kind, value) == Some(false))
            .then(|| format!("{{'{name}': ['must be of {kind} type']}}"));
    }
    let alternatives = union_types(surface, name)?;
    // An input represented as Float might have been an oversized JSON
    // integer, which a scalar cInt alternative can accept in CASA.
    if possible_integer_overflow(value) && alternatives.iter().any(|kind| kind == "cInt") {
        return None;
    }
    if alternatives
        .iter()
        .any(|kind| type_accepts(kind, value) != Some(false))
    {
        return None;
    }
    Some(union_refusal(name, alternatives))
}

// CASA accepts null elements in variants, but none of the recorded
// scalar or vector types accept a sequence containing a null.
pub(super) fn null_element_refusal(surface: &str, name: &str) -> Option<String> {
    if let Some(kind) = direct_type(surface, name) {
        return (kind != "cVariant").then(|| format!("{{'{name}': ['must be of {kind} type']}}"));
    }
    Some(union_refusal(name, union_types(surface, name)?))
}

fn union_refusal(name: &str, alternatives: &[String]) -> String {
    let messages = alternatives
        .iter()
        .map(|kind| format!("'must be of {kind} type'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{{'{name}': [{messages}]}}")
}

/// Generic variant and quantity domains can accept floats as indices
/// or convert mixed numeric/text vectors before CASA checks their types.
/// Validate those original spellings while the input type is still known.
pub(super) fn original_type_refusal(
    surface: &str,
    name: &str,
    value: &ParameterValue,
) -> Option<String> {
    use ParameterValue::{Array, Float, Integer, String as Text};
    match value {
        // Only applycal declares gaintable as cPathVec. Check before a
        // zero-dimensional array is unwrapped into a valid table name.
        ParameterValue::ScalarArray(_) if name == "gaintable" && surface == "applycal" => {
            return type_refusal(surface, name, value);
        }
        _ if matches!(
            (surface, name),
            ("uvcontsub", "fitspec") | ("phaseshift", "phasecenter")
        ) =>
        {
            return type_refusal(surface, name, value);
        }
        Float(_) | Array(_) => {}
        _ => return None,
    }
    let kinds = union_types(surface, name)?;
    let has = |kind: &str| kinds.iter().any(|item| item == kind);
    match value {
        Float(_) if has("cInt") => type_refusal(surface, name, value),
        Array(items)
            if has("cStrVec")
                && has("cFloatVec")
                && items.iter().any(|v| matches!(v, Text(_)))
                && items.iter().any(|v| matches!(v, Integer(_) | Float(_))) =>
        {
            type_refusal(surface, name, value)
        }
        _ => None,
    }
}

/// Format a recorded late validator only on a native rejection. In
/// particular, retain native diagnostics for narrower supported domains.
pub(crate) fn value_refusal(surface: &str, name: &str, value: &ParameterValue) -> Option<String> {
    use serde_json::Value;
    type Rules = BTreeMap<String, BTreeMap<String, Value>>;
    static RULES: OnceLock<Rules> = OnceLock::new();
    let rules = RULES.get_or_init(|| {
        serde_json::from_str(include_str!("../../resources/casa-value-rules.json"))
            .expect("the checked CASA value rules")
    });
    let rule = rules.get(surface)?.get(name)?;
    if !type_accepts(direct_type(surface, name)?, value)? {
        return type_refusal(surface, name, value);
    }
    let message = if let Some(allowed) = rule.get("allowed").and_then(Value::as_array) {
        let text = match value {
            ParameterValue::String(text) => text.clone(),
            ParameterValue::Integer(n) => n.to_string(),
            _ => return None,
        };
        if allowed.contains(&value.to_plain_json()) || text.chars().any(char::is_control) {
            return None;
        }
        format!("unallowed value {text}")
    } else {
        let number = value.to_plain_json().as_f64()?;
        let bound = if rule
            .get("min")
            .and_then(Value::as_f64)
            .is_some_and(|min| number < min)
        {
            "min"
        } else if rule
            .get("max")
            .and_then(Value::as_f64)
            .is_some_and(|max| number > max)
        {
            "max"
        } else {
            return None;
        };
        format!("{bound} value is {}", rule[bound])
    };
    let quote = if message.contains('\'') && !message.contains('"') {
        '"'
    } else {
        '\''
    };
    let message = message
        .replace('\\', "\\\\")
        .replace(quote, &format!("\\{quote}"));
    Some(format!("{{'{name}': [{quote}{message}{quote}]}}"))
}

/// Join independent CASA parameter refusals in the order used by its formatter.
pub(crate) fn combine_type_refusals<'a>(
    messages: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<String> {
    let mut entries = BTreeMap::new();
    for (name, message) in messages {
        let entry = message.strip_prefix('{')?.strip_suffix('}')?;
        let (key, causes) = entry.split_once(": ")?;
        if key.strip_prefix('\'')?.strip_suffix('\'')? != name {
            return None;
        }
        let causes = causes.strip_prefix('[')?.strip_suffix(']')?;
        if ![
            "'unallowed value ",
            "\"unallowed value ",
            "'min value is ",
            "'max value is ",
        ]
        .iter()
        .any(|prefix| causes.starts_with(prefix))
            && !causes.split(", ").all(|cause| {
                cause == "'null value not allowed'"
                    || cause
                        .strip_prefix("'must be of c")
                        .and_then(|kind| kind.strip_suffix(" type'"))
                        .is_some_and(|kind| {
                            !kind.is_empty()
                                && kind.bytes().all(|byte| byte.is_ascii_alphanumeric())
                        })
            })
        {
            return None;
        }
        if entries.insert(name, entry).is_some() {
            return None;
        }
    }
    (entries.len() > 1).then(|| {
        format!(
            "{{{}}}",
            entries.into_values().collect::<Vec<_>>().join(", ")
        )
    })
}

// A JSON integer too large for i64 can arrive as a float. Rounding
// may land on either endpoint, but cannot produce an interior value.
fn possible_integer_overflow(value: &ParameterValue) -> bool {
    matches!(value,ParameterValue::Float(x) if x.abs()>=i64::MAX as f64)
}

fn type_accepts(kind: &str, value: &ParameterValue) -> Option<bool> {
    if kind == "cIntVec" {
        let items = match value {
            ParameterValue::Array(items) => items.as_slice(),
            ParameterValue::Table(items) => return Some(items.is_empty()),
            _ => std::slice::from_ref(value),
        };
        let mut accepted = Some(true);
        for item in items {
            if possible_integer_overflow(item) {
                accepted = None;
            } else if !matches!(item, ParameterValue::Integer(_) | ParameterValue::Bool(_)) {
                return Some(false);
            }
        }
        return accepted;
    }
    Some(match kind {
        "cDict" => matches!(value, ParameterValue::Table(_)),
        "cVariant" => !matches!(value, ParameterValue::Complex(_)),
        "cInt" => matches!(value, ParameterValue::Integer(_) | ParameterValue::Bool(_)),
        "cFloat" => matches!(
            value,
            ParameterValue::Integer(_) | ParameterValue::Float(_) | ParameterValue::Bool(_)
        ),
        "cStr" | "cPath" => matches!(value, ParameterValue::String(_)),
        "cBool" => matches!(value, ParameterValue::Bool(_)),
        "cStrVec" | "cPathVec" => vector_accepts(
            value,
            |item| matches!(item, ParameterValue::String(_)),
            |item| matches!(item, ParameterValue::String(_)),
        ),
        "cFloatVec" => vector_accepts(
            value,
            |item| {
                matches!(
                    item,
                    ParameterValue::Integer(_) | ParameterValue::Float(_) | ParameterValue::Bool(_)
                )
            },
            |item| matches!(item, ParameterValue::Integer(_) | ParameterValue::Float(_)),
        ),
        "cBoolVec" => vector_accepts(
            value,
            |item| matches!(item, ParameterValue::Bool(_)),
            |item| matches!(item, ParameterValue::Bool(_)),
        ),
        _ => return None,
    })
}

/// `to_list` turns strings into one-element lists and mappings into their
/// string keys. Other scalars may be promoted by the specific vector coercer.
fn vector_accepts(
    value: &ParameterValue,
    element: impl Fn(&ParameterValue) -> bool,
    scalar: impl Fn(&ParameterValue) -> bool,
) -> bool {
    match value {
        ParameterValue::Array(items) => items.iter().all(element),
        ParameterValue::Table(items) => {
            items.is_empty() || element(&ParameterValue::String(String::new()))
        }
        _ => scalar(value),
    }
}

/// CASA accepts an empty vector for a vector alternative even if the task
/// subsequently requires one or more elements (for example tclean imsize).
pub(super) fn accepts_empty_vector(surface: &str, name: &str, value: &ParameterValue) -> bool {
    matches!(value, ParameterValue::Array(items) if items.is_empty())
        && union_types(surface, name).is_some_and(|types| {
            types
                .iter()
                .any(|kind| type_accepts(kind, value) == Some(true))
        })
}

/// Whether the pinned CASA schema declares a parameter as a single `cInt`.
pub(crate) fn integer_parameter(surface: &str, name: &str) -> bool {
    direct_type(surface, name) == Some("cInt")
}

/// The direct type recorded for this CASA parameter.
pub(super) fn direct_type(surface: &str, name: &str) -> Option<&'static str> {
    static PARAMETERS: OnceLock<BTreeMap<String, BTreeMap<String, String>>> = OnceLock::new();
    let parameters = PARAMETERS.get_or_init(|| {
        serde_json::from_str(include_str!("../../resources/casa-direct-types.json"))
            .expect("the checked CASA direct-type inventory")
    });
    parameters.get(surface)?.get(name).map(String::as_str)
}

pub(super) fn union_types(surface: &str, name: &str) -> Option<&'static [String]> {
    static PARAMETERS: OnceLock<BTreeMap<String, BTreeMap<String, Vec<String>>>> = OnceLock::new();
    let parameters = PARAMETERS.get_or_init(|| {
        serde_json::from_str(include_str!("../../resources/casa-type-unions.json"))
            .expect("the checked CASA type-union inventory")
    });
    parameters.get(surface)?.get(name).map(Vec::as_slice)
}

/// A task with one direct required-path validator in its recorded schema.
pub(crate) fn single_required_path(surface: &str, name: &str) -> bool {
    required_path_name(surface) == Some(name)
}

pub(super) fn required_path_name(surface: &str) -> Option<&'static str> {
    static PARAMETERS: OnceLock<BTreeMap<String, String>> = OnceLock::new();
    let parameters = PARAMETERS.get_or_init(|| {
        serde_json::from_str(include_str!(
            "../../resources/casa-single-required-paths.json"
        ))
        .expect("the checked CASA single-required-path inventory")
    });
    parameters.get(surface).map(String::as_str)
}

/// A JSON integer literal that cannot fit the native signed representation.
/// Decimal and exponent forms are floats in CASA even when mathematically whole.
pub(crate) fn integer_literal_outside_i64(raw: &str) -> bool {
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && raw.parse::<i64>().is_err()
}

/// Decode a variant from its JSON spelling before integer type information is lost.
pub(crate) fn parse_variant_json(raw: &str) -> Result<ParameterValue, String> {
    use serde_json::value::RawValue;
    let raw = raw.trim();
    match raw.as_bytes().first() {
        Some(b'[') => serde_json::from_str::<Vec<&RawValue>>(raw)
            .map_err(|error| error.to_string())?
            .iter()
            .map(|value| parse_variant_json(value.get()))
            .collect::<Result<Vec<_>, _>>()
            .map(ParameterValue::Array),
        Some(b'{') => serde_json::from_str::<BTreeMap<String, &RawValue>>(raw)
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|(key, value)| Ok((key, parse_variant_json(value.get())?)))
            .collect::<Result<BTreeMap<_, _>, String>>()
            .map(ParameterValue::Table),
        Some(b'"') => serde_json::from_str(raw)
            .map(ParameterValue::String)
            .map_err(|error| format!("invalid string: {error}")),
        Some(b'-' | b'0'..=b'9')
            if raw
                .strip_prefix('-')
                .unwrap_or(raw)
                .bytes()
                .all(|ch| ch.is_ascii_digit()) =>
        {
            raw.parse::<i64>()
                .map(ParameterValue::Integer)
                .map_err(|_| "integer is outside casa-rs's signed 64-bit range".into())
        }
        Some(b'-' | b'0'..=b'9') => {
            let number = raw.parse::<f64>().map_err(|error| error.to_string())?;
            if !number.is_finite() {
                return Err("non-finite numbers are forbidden".into());
            }
            Ok(ParameterValue::Float(number))
        }
        Some(b't') if raw == "true" => Ok(ParameterValue::Bool(true)),
        Some(b'f') if raw == "false" => Ok(ParameterValue::Bool(false)),
        _ => Err("null is not a parameter value".into()),
    }
}

#[cfg(test)]
mod tests {
    use casa_contracts::ParameterValue;

    use super::{integer_literal_outside_i64, single_required_path, type_refusal};

    #[test]
    fn adapter_choice_errors_use_casa_messages_only_on_validation_failure() {
        use crate::runtime::ParameterSession;
        use crate::runtime::front_end::{TaskFailure, TaskInvocation, observe_task};
        let mut session =
            ParameterSession::defaults(casa_contracts::builtin_surface_bundle("tclean").unwrap())
                .unwrap();
        for (text, expected) in [
            ("false", "{'stokes': ['unallowed value false']}"),
            ("pseudoI", "native limitation"),
        ] {
            session
                .set("stokes", ParameterValue::String(text.to_owned()))
                .unwrap();
            let invocation = TaskInvocation::new(&session, std::path::Path::new("."));
            let validation = observe_task(&invocation, |_| {
                Err(TaskFailure::validation("native limitation").at("stokes"))
            });
            assert_eq!(validation.unwrap_err().message, expected);
            let execution = observe_task(&invocation, |_| {
                Err(TaskFailure::execution("read failure").at("stokes"))
            });
            assert_eq!(execution.unwrap_err().message, "read failure");
        }
    }

    #[test]
    fn variant_json_keeps_integer_negative_zero_and_rejects_nested_overflow() {
        let value = super::parse_variant_json("[0, -0, -0.0]").unwrap();
        assert_eq!(
            value,
            ParameterValue::Array(vec![
                ParameterValue::Integer(0),
                ParameterValue::Integer(0),
                ParameterValue::Float(-0.0)
            ])
        );
        assert!(
            super::parse_variant_json("{\"nested\":[9223372036854775808]}")
                .unwrap_err()
                .contains("signed 64-bit")
        );
    }

    #[test]
    fn required_paths_and_native_tasks_do_not_get_guessed_type_errors() {
        let value = ParameterValue::Integer(42);
        assert_eq!(type_refusal("tclean", "vis", &value), None);
        assert_eq!(type_refusal("calibrate", "vis", &value), None);
    }

    #[test]
    fn union_type_errors_follow_the_recorded_validation_order() {
        use ParameterValue::{Array, Bool, Float, Integer, String as Text, Table};
        use std::collections::BTreeMap;

        for (name, value, message) in [
            (
                "cell",
                Array(vec![Bool(true), Text("x".into())]),
                "{'cell': ['must be of cIntVec type', 'must be of cStr type', 'must be of cFloat type', 'must be of cStrVec type', 'must be of cInt type', 'must be of cFloatVec type']}",
            ),
            (
                "scales",
                Array(vec![Text("bad".into())]),
                "{'scales': ['must be of cIntVec type', 'must be of cFloatVec type']}",
            ),
            (
                "mask",
                Integer(42),
                "{'mask': ['must be of cStr type', 'must be of cStrVec type']}",
            ),
            (
                "restoringbeam",
                Array(vec![Bool(true)]),
                "{'restoringbeam': ['must be of cStr type', 'must be of cStrVec type']}",
            ),
            (
                "imsize",
                Array(vec![Integer(1), Text("bad".into())]),
                "{'imsize': ['must be of cInt type', 'must be of cIntVec type']}",
            ),
            (
                "phasecenter",
                Array(vec![Integer(42)]),
                "{'phasecenter': ['must be of cInt type', 'must be of cStr type']}",
            ),
            (
                "observation",
                Array(vec![Bool(true)]),
                "{'observation': ['must be of cStr type', 'must be of cInt type']}",
            ),
        ] {
            assert_eq!(
                type_refusal("tclean", name, &value).as_deref(),
                Some(message)
            );
        }
        for (name, value) in [
            (
                "mask",
                Table(BTreeMap::from([("field".into(), Bool(true))])),
            ),
            ("mask", Array(vec![])),
            ("mask", Text("region.crtf".into())),
            ("imsize", Bool(true)),
            ("imsize", Float(i64::MIN as f64)),
            ("imsize", Array(vec![Float(9_223_372_036_854_775_808.0)])),
            ("phasecenter", Float(9_223_372_036_854_775_808.0)),
            ("cell", Integer(33)),
        ] {
            assert_eq!(
                type_refusal("tclean", name, &value),
                None,
                "{name}: {value:?}"
            );
        }
    }

    #[test]
    fn only_tasks_with_one_direct_required_path_are_selected() {
        assert!(single_required_path("imstat", "imagename"));
        assert!(single_required_path("split", "vis"));
        assert!(!single_required_path("feather", "highres"));
        assert!(!single_required_path("feather", "lowres"));
        assert!(!single_required_path("tclean", "vis"));
    }

    #[test]
    fn vector_coercions_do_not_claim_casa_refused_accepted_values() {
        use ParameterValue::{Array, Bool, Float, Integer, String as Text, Table};
        use std::collections::BTreeMap;

        for (task, name, value) in [
            ("applycal", "gainfield", Text("field".into())),
            (
                "applycal",
                "gainfield",
                Table(BTreeMap::from([("field".into(), Integer(1))])),
            ),
            ("flagdata", "clipminmax", Integer(42)),
            ("flagdata", "clipminmax", Float(42.0)),
            ("flagdata", "clipminmax", Array(vec![Bool(true)])),
            ("flagdata", "clipminmax", Table(BTreeMap::new())),
            ("immoments", "moments", Bool(true)),
            ("applycal", "calwt", Bool(true)),
        ] {
            assert_eq!(
                type_refusal(task, name, &value),
                None,
                "{task}.{name}={value:?}"
            );
        }
        assert_eq!(
            type_refusal("flagdata", "clipminmax", &Bool(true)),
            Some("{'clipminmax': ['must be of cFloatVec type']}".into())
        );
        for value in [
            Float(1.5),
            Array(vec![Float(1.)]),
            Array(vec![Float(1.5), Float(i64::MAX as f64)]),
        ] {
            assert_eq!(
                type_refusal("immoments", "moments", &value).as_deref(),
                Some("{'moments': ['must be of cIntVec type']}")
            );
            assert_eq!(
                type_refusal("tclean", "imsize", &value).as_deref(),
                Some("{'imsize': ['must be of cInt type', 'must be of cIntVec type']}")
            );
        }
    }

    #[test]
    fn json_integer_bounds_are_distinct_from_float_spellings() {
        for valid in [
            "9223372036854775807",
            "-9223372036854775808",
            "9.223372036854776e18",
        ] {
            assert!(!integer_literal_outside_i64(valid), "{valid}");
        }
        for overflow in ["9223372036854775808", "-9223372036854775809"] {
            assert!(integer_literal_outside_i64(overflow), "{overflow}");
        }
    }
}
