// SPDX-License-Identifier: LGPL-3.0-or-later
//! Required path refusals that CASA reports before other task parameters.

use std::path::Path;

use casa_contracts::{
    DefaultSpec, ParameterValue, SurfaceContractBundle, TaskRunRequest, python_repr,
};

/// CASA checks tclean's visibility paths before reporting other parameter
/// errors. JSON run paths resolve in the working directory. Scalar names
/// and literal path lists use the corresponding CASA refusal spellings.
pub(super) fn tclean_visibility_refusal(
    bundle: &SurfaceContractBundle,
    request: &TaskRunRequest,
) -> Option<String> {
    // Leave typed transport and unknown parameter names to protocol validation.
    if request.surface != "tclean" || !request.typed_values.is_empty() {
        return None;
    }
    let bindings = bundle.surface.bindings();
    let vis_binding = bindings.iter().find(|binding| binding.name == "vis")?;
    let value = match request.values.get("vis") {
        Some(value) => ParameterValue::from_plain_json(value)?,
        None => match &vis_binding.default {
            DefaultSpec::Literal { value } => value.clone(),
            _ => return None,
        },
    };
    if crate::runtime::cli::checked_value(bundle, vis_binding, &value).is_err() {
        return None;
    }
    let (paths, scalar) = match &value {
        ParameterValue::String(path) => (vec![path.as_str()], true),
        ParameterValue::Array(items) => (
            items
                .iter()
                .map(|item| match item {
                    ParameterValue::String(path) => Some(path.as_str()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
            false,
        ),
        _ => return None,
    };
    if (scalar && paths[0].contains(','))
        || paths.iter().any(|path| {
            (!scalar && !is_literal_path(path))
                // Leave spellings with their own normalization to the ordinary resolver.
                || path.starts_with('~')
                || path.trim() != *path
                || path.contains('\'')
                || path.chars().any(char::is_control)
        })
        || paths
            .iter()
            .all(|path| !path.is_empty() && Path::new(path).exists())
        || request
            .values
            .keys()
            .any(|name| !bindings.iter().any(|binding| binding.name == *name))
    {
        return None;
    }
    if scalar {
        let path = paths[0];
        let list_repr = python_repr(&ParameterValue::Array(vec![value.clone()]));
        let displayed = if path > list_repr.as_str() {
            path.to_owned()
        } else {
            list_repr
        };
        Some(format!(
            "all elements of the vis vector parameter must be a path that exists \
             (at least one element of \"{displayed}\" does not exist)"
        ))
    } else {
        let displayed = python_repr(&value);
        Some(format!(
            "the vis parameter must be a path that exists ('{displayed}' does not exist)"
        ))
    }
}

fn is_literal_path(path: &str) -> bool {
    path.is_empty()
        || Path::new(path).is_absolute()
        || path.starts_with("./")
        || path.starts_with("../")
}
