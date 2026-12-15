// SPDX-License-Identifier: LGPL-3.0-or-later
//! Required path refusals that CASA reports before other task parameters.

use std::ffi::OsString;
use std::path::Path;

use crate::runtime::casa_type_diagnostics::required_path_name;
use crate::runtime::{BaseSource, ResolutionPatch, cli};

use casa_contracts::{
    DefaultSpec, ParameterValue, SurfaceContractBundle, TaskRunRequest, python_repr,
};

fn vector_parameter(surface: &str) -> Option<&'static str> {
    Some(match surface {
        "tclean" | "sdintimaging" | "concat" => "vis",
        "importvla" => "archivefiles",
        "tsdimaging" => "infiles",
        _ => return None,
    })
}

/// Number of alternative validators for a known required path.
pub(super) fn alternatives(surface: &str, name: &str) -> Option<usize> {
    if vector_parameter(surface) == Some(name) {
        return Some(if matches!(surface, "tclean" | "sdintimaging") {
            2
        } else {
            0
        });
    }
    (required_path_name(surface) == Some(name)
        || required_pair(surface).is_some_and(|names| names.contains(&name)))
    .then_some(0)
}

/// Check explicit path vectors before other task values. Both imaging tasks also
/// check a scalar path alternative and has an empty scalar default.
pub(super) fn json_vector_refusal(
    bundle: &SurfaceContractBundle,
    request: &TaskRunRequest,
) -> Option<(&'static str, String)> {
    let name = vector_parameter(&request.surface)?;
    let scalar_alternative = matches!(request.surface.as_str(), "tclean" | "sdintimaging");
    let bindings = bundle.surface.bindings();
    let binding = bindings.iter().find(|binding| binding.name == name)?;
    let value = match request.values.get(name) {
        Some(value) => ParameterValue::from_plain_json(value)?,
        None if !scalar_alternative => return None,
        None => match &binding.default {
            DefaultSpec::Literal { value } => value.clone(),
            _ => return None,
        },
    };
    if request
        .values
        .keys()
        .any(|name| !bindings.iter().any(|binding| binding.name == *name))
    {
        return None;
    }
    if cli::checked_value(bundle, binding, &value).is_err() {
        let invalid = |item: &ParameterValue| {
            matches!(
                item,
                ParameterValue::Bool(_) | ParameterValue::Integer(_) | ParameterValue::Float(_)
            )
        };
        if invalid(&value)
            || matches!(&value, ParameterValue::Array(items) if items.iter().any(invalid))
        {
            let displayed = python_repr(&value);
            return Some((
                name,
                if scalar_alternative {
                    path_error(&displayed)
                } else {
                    vector_error(&displayed)
                },
            ));
        }
        return None;
    }
    vector_refusal(&value, Path::new(""), scalar_alternative).map(|message| (name, message))
}

/// Delay task value errors until required paths have been checked. The
/// outer CLI parser still handles spelling and protocol errors immediately.
fn defer_value_error(
    result: Result<ParameterValue, String>,
    first: &mut Option<String>,
) -> Option<ParameterValue> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            first.get_or_insert(error);
            None
        }
    }
}

/// Resolve explicit CLI paths relative to --workspace before entering it.
/// An inherited visibility may come from Last or a profile, so only use the
/// empty default when we know it applies.
fn vector_overrides(
    name: &str,
    bundle: &SurfaceContractBundle,
    args: &[OsString],
    workspace: &Path,
    source: &BaseSource,
) -> Result<ResolutionPatch, String> {
    let mut first_error = None;
    let mut spelling = None;
    let patch = cli::parse_cli_values(bundle, args, |binding, text, extends_list| {
        if binding.name == name {
            // Normalization strips leading ./, which changes CASA's error text.
            let raw = if text.is_empty() {
                ParameterValue::String(String::new())
            } else {
                cli::parse_cli_value(bundle, binding, text)?
            };
            let value = cli::checked_value(bundle, binding, &raw)?;
            spelling = Some(
                if extends_list && matches!(value, ParameterValue::Array(_)) {
                    let mut names = match spelling.take() {
                        Some(ParameterValue::Array(previous)) => previous,
                        other => other.into_iter().collect(),
                    };
                    match raw {
                        ParameterValue::Array(more) => names.extend(more),
                        path => names.push(path),
                    }
                    ParameterValue::Array(names)
                } else {
                    raw
                },
            );
            return Ok(Some(value));
        }
        Ok(defer_value_error(
            cli::validated_cli_value(bundle, binding, text),
            &mut first_error,
        ))
    })?;
    let paths = match patch.values.get(name) {
        Some(ParameterValue::Array(items))
            if items.len() > 1 && !matches!(spelling, Some(ParameterValue::Array(_))) =>
        {
            None
        }
        Some(_) => spelling.as_ref(),
        None if matches!(bundle.surface.id(), "tclean" | "sdintimaging")
            && (matches!(source, BaseSource::Defaults) || patch.unset.contains(name)) =>
        {
            bundle
                .surface
                .bindings()
                .iter()
                .find(|b| b.name == name)
                .and_then(|b| match &b.default {
                    DefaultSpec::Literal { value } => Some(value),
                    _ => None,
                })
        }
        None => None,
    };
    if let Some(message) = paths
        .and_then(|value| {
            vector_refusal(
                value,
                workspace,
                matches!(bundle.surface.id(), "tclean" | "sdintimaging"),
            )
        })
        .or(first_error)
    {
        return Err(message);
    }
    Ok(patch)
}

fn vector_refusal(
    value: &ParameterValue,
    workspace: &Path,
    scalar_alternative: bool,
) -> Option<String> {
    let (paths, scalar) = match value {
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
            // Leave spellings with their own normalization to the ordinary resolver.
            path.starts_with('~')
                || path.trim() != *path
                || path.contains('\'')
                || path.chars().any(char::is_control)
        })
        || paths
            .iter()
            .all(|path| !path.is_empty() && workspace.join(path).exists())
    {
        return None;
    }
    let (original, expanded) = if scalar {
        (
            paths[0].to_owned(),
            python_repr(&ParameterValue::Array(vec![value.clone()])),
        )
    } else {
        let original = python_repr(value);
        if paths.iter().all(|path| is_literal_path(path)) {
            return Some(if scalar_alternative {
                path_error(&original)
            } else {
                vector_error(&original)
            });
        }
        // expand_pathvec resolves *every* entry once a non-literal vector
        // has a missing path. Keep ./ in the spelling returned by CASA.
        let base = std::env::current_dir().ok()?.join(workspace);
        let expanded = paths
            .into_iter()
            .map(|path| {
                let candidate = base.join(path);
                if !path.is_empty() && candidate.exists() {
                    ParameterValue::String(candidate.to_string_lossy().into_owned())
                } else {
                    ParameterValue::String(path.to_owned())
                }
            })
            .collect();
        (original, python_repr(&ParameterValue::Array(expanded)))
    };
    if !scalar_alternative {
        return Some(vector_error(&expanded));
    }
    if original == expanded {
        return Some(path_error(&original));
    }
    let displayed = original.max(expanded);
    Some(format!(
        "all elements of the vis vector parameter must be a path that exists \
         (at least one element of \"{displayed}\" does not exist)"
    ))
}

fn vector_error(displayed: &str) -> String {
    format!(
        "all elements of the vector parameter must be a path that exists \
         (at least one element of \"{displayed}\" does not exist)"
    )
}

fn path_error(displayed: &str) -> String {
    format!("the vis parameter must be a path that exists ('{displayed}' does not exist)")
}

fn is_literal_path(path: &str) -> bool {
    path.is_empty()
        || Path::new(path).is_absolute()
        || path.starts_with("./")
        || path.starts_with("../")
}

fn required_pair(surface: &str) -> Option<[&'static str; 2]> {
    Some(match surface {
        "feather" => ["highres", "lowres"],
        "listcal" => ["vis", "caltable"],
        "appendantab" => ["vis", "antab"],
        "smoothcal" | "rerefant" | "polfromgain" => ["vis", "tablein"],
        _ => return None,
    })
}

/// CASA's formatter selects the last parameter and the last missing path
/// independently from sorted error keys. Only literal paths are unambiguous
/// without CASA's data resolver.
fn pair_refusal(
    names: [&'static str; 2],
    paths: [&str; 2],
    workspace: &Path,
) -> Option<(&'static str, String)> {
    let mut missing = None;
    let mut parameter = None;
    for (name, path) in names.into_iter().zip(paths) {
        if !is_literal_path(path) || path.contains(',') || path.trim() != path {
            return None;
        }
        if path.is_empty() || !workspace.join(path).exists() {
            missing = missing.max(Some(path));
            parameter = parameter.max(Some(name));
        }
    }
    let name = parameter?;
    let path = missing?;
    Some((
        name,
        format!("the {name} parameter must be a path that exists ('{path}' does not exist)"),
    ))
}

/// A direct required path can outrank an unrelated type refusal. Only use
/// the original spelling when normalization produced this same single path.
fn single_refusal(
    name: &str,
    raw: &str,
    normalized: &ParameterValue,
    workspace: &Path,
) -> Option<String> {
    let ParameterValue::Array(paths) = normalized else {
        return None;
    };
    let [ParameterValue::String(path)] = paths.as_slice() else {
        return None;
    };
    if raw.is_empty()
        || !is_literal_path(raw)
        || raw.contains(',')
        || (raw != path && raw.strip_prefix("./") != Some(path.as_str()))
        || workspace.join(raw).exists()
    {
        return None;
    }
    Some(format!(
        "the {name} parameter must be a path that exists ('{raw}' does not exist)"
    ))
}

pub(super) fn json_single_refusal(
    bundle: &SurfaceContractBundle,
    request: &TaskRunRequest,
) -> Option<(&'static str, String)> {
    let name = required_path_name(&request.surface)?;
    let raw = request.values.get(name)?.as_str()?;
    let bindings = bundle.surface.bindings();
    if request
        .values
        .keys()
        .any(|key| !bindings.iter().any(|b| b.name == *key))
    {
        return None;
    }
    let binding = bindings.iter().find(|b| b.name == name)?;
    let value =
        cli::checked_value(bundle, binding, &ParameterValue::String(raw.to_owned())).ok()?;
    single_refusal(name, raw, &value, Path::new("")).map(|message| (name, message))
}

pub(super) fn json_pair_refusal(
    bundle: &SurfaceContractBundle,
    request: &TaskRunRequest,
) -> Option<(&'static str, String)> {
    let names = required_pair(&request.surface)?;
    let bindings = bundle.surface.bindings();
    if request
        .values
        .keys()
        .any(|name| !bindings.iter().any(|b| b.name == *name))
    {
        return None;
    }
    let inputs = names.map(|name| {
        let path = request.values.get(name)?.as_str()?;
        let binding = bindings.iter().find(|b| b.name == name)?;
        cli::checked_value(bundle, binding, &ParameterValue::String(path.to_owned())).ok()?;
        Some(path)
    });
    pair_refusal(names, [inputs[0]?, inputs[1]?], Path::new(""))
}

pub(super) fn run_overrides(
    bundle: &SurfaceContractBundle,
    args: &[OsString],
    workspace: &Path,
    source: &BaseSource,
) -> Result<ResolutionPatch, String> {
    if let Some(name) = vector_parameter(bundle.surface.id()) {
        return vector_overrides(name, bundle, args, workspace, source);
    }
    let pair = required_pair(bundle.surface.id());
    let single = required_path_name(bundle.surface.id());
    let names = if let Some(names) = &pair {
        names.as_slice()
    } else if let Some(name) = &single {
        std::slice::from_ref(name)
    } else {
        return cli::parse_parameter_cli_overrides(bundle, args);
    };
    let mut paths = [None, None];
    let mut first_error = None;
    let patch = cli::parse_cli_values(bundle, args, |binding, text, _| {
        let value = cli::validated_cli_value(bundle, binding, text);
        if let Some(index) = names.iter().position(|name| *name == binding.name) {
            paths[index] = Some(text.to_owned());
            return value.map(Some);
        }
        Ok(defer_value_error(value, &mut first_error))
    })?;
    if let Some(names) = pair
        && let [Some(first), Some(second)] = &paths
        && names.iter().all(|name| patch.values.contains_key(*name))
        && let Some((_, message)) = pair_refusal(names, [first, second], workspace)
    {
        return Err(message);
    }
    if let Some(error) = first_error {
        if let Some(name) = single
            && let Some(raw) = &paths[0]
            && let Some(value) = patch.values.get(name)
            && let Some(message) = single_refusal(name, raw, value, workspace)
        {
            return Err(message);
        }
        return Err(error);
    }
    Ok(patch)
}
