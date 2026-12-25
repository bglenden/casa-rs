// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ordered MeasurementSet HISTORY parameters for transform tasks.

use casa_contracts::{DefaultSpec, ParameterValue, SurfaceParameterBinding};
use casa_mstransform::TransformTaskHistory;

use crate::TaskInvocation;

pub(crate) fn positional(binding: &SurfaceParameterBinding) -> bool {
    binding
        .projections
        .python
        .as_ref()
        .is_some_and(|python| !python.keyword_only)
}

pub(crate) fn build(
    task: &TaskInvocation<'_>,
    include: fn(&SurfaceParameterBinding) -> bool,
    render: impl Fn(&str, &ParameterValue) -> String,
) -> TransformTaskHistory {
    let session = task.session();
    let mut bindings: Vec<_> = session
        .bundle()
        .surface
        .bindings()
        .iter()
        .filter(|binding| include(binding))
        .collect();
    bindings.sort_by_key(|binding| binding.order);
    let parameters = bindings
        .into_iter()
        .filter_map(|binding| {
            // HISTORY includes inactive parameters. TaskInvocation::value filters them out.
            let value = session
                .states()
                .get(&binding.name)
                .and_then(|state| state.value.as_ref())
                .or(match &binding.default {
                    DefaultSpec::Literal { value } => Some(value),
                    DefaultSpec::Conditional { fallback, .. } => Some(fallback),
                    DefaultSpec::Required => None,
                })?;
            Some((binding.name.clone(), render(&binding.name, value)))
        })
        .collect();
    TransformTaskHistory {
        task: task.surface().to_owned(),
        parameters,
    }
}

pub(crate) fn repr(value: &ParameterValue) -> String {
    match value {
        ParameterValue::Bool(flag) => if *flag { "True" } else { "False" }.to_string(),
        ParameterValue::Integer(num) => num.to_string(),
        ParameterValue::Float(num) => num.to_string(),
        ParameterValue::Complex([re, im]) => format!("({}+{}j)", re.0, im.0),
        ParameterValue::String(text) => format!("{text:?}"),
        ParameterValue::EmptyArray { .. } => "[]".to_string(),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            repr(inner)
        }
        ParameterValue::Array(items) => format!(
            "[{}]",
            items.iter().map(repr).collect::<Vec<_>>().join(", ")
        ),
        ParameterValue::Table(fields) => format!(
            "{{{}}}",
            fields
                .iter()
                .map(|(k, v)| format!("{k:?}: {}", repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}
