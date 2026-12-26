// SPDX-License-Identifier: LGPL-3.0-or-later
//! The command-line pieces the task front end shares: reading a
//! `--json-run` request, and parsing a surface's declared parameter flags.

use std::ffi::OsString;
use std::fs;
use std::io::{self, Read};
use std::path::Path;

use casa_contracts::{
    ContextRole, DefaultSpec, NormalizationRule, ParameterRole, ParameterType, ParameterValue,
    SurfaceContractBundle, SurfaceParameterBinding,
};

use crate::runtime::{ResolutionPatch, normalize_value, parse_parameter_text, validate_value};

/// Why a `--json-run` request could not be read.
#[derive(Debug, thiserror::Error)]
pub enum TaskCliError {
    #[error("failed to read JSON request from stdin: {0}")]
    ReadStdin(io::Error),
    #[error("failed to read JSON request from {path}: {source}")]
    ReadFile { path: String, source: io::Error },
    #[error("failed to parse task request: {0}")]
    ParseRequest(serde_json::Error),
}

/// The text of a `--json-run` request: from stdin for `-`, or from the
/// file `source` names.
pub fn read_task_request(source: &str) -> Result<String, TaskCliError> {
    if source == "-" {
        let mut payload = String::new();
        io::stdin()
            .read_to_string(&mut payload)
            .map_err(TaskCliError::ReadStdin)?;
        return Ok(payload);
    }
    fs::read_to_string(source).map_err(|error| TaskCliError::ReadFile {
        path: Path::new(source).display().to_string(),
        source: error,
    })
}

/// Parse catalog-declared CLI flags and positional values into one typed
/// highest-precedence parameter patch.
///
/// This parser accepts only spellings declared by the surface contract. Value
/// parsing, unit conversion, normalization, and constraints are delegated to
/// the canonical parameter edit contract rather than reimplemented by a
/// frontend.
pub fn parse_parameter_cli_overrides(
    bundle: &SurfaceContractBundle,
    args: &[OsString],
) -> Result<ResolutionPatch, String> {
    parse_cli_values(bundle, args, |binding, text, _| {
        validated_cli_value(bundle, binding, text).map(Some)
    })
}

/// Scan declared spellings once. A run can defer a value error until it has
/// seen the required paths, while syntax errors always stop the scan.
pub(super) fn parse_cli_values(
    bundle: &SurfaceContractBundle,
    args: &[OsString],
    mut parse: impl FnMut(
        &SurfaceParameterBinding,
        &str,
        bool,
    ) -> Result<Option<ParameterValue>, String>,
) -> Result<ResolutionPatch, String> {
    let mut patch = ResolutionPatch::default();
    let mut positional = bundle
        .surface
        .bindings()
        .iter()
        .filter_map(|binding| {
            binding
                .projections
                .cli
                .as_ref()
                .and_then(|projection| projection.positional)
                .map(|position| (position, binding))
        })
        .collect::<Vec<_>>();
    positional.sort_by_key(|(position, _)| *position);
    let mut positional_index = 0usize;
    let mut index = 0usize;
    while index < args.len() {
        let raw = args[index]
            .to_str()
            .ok_or_else(|| "parameter arguments must be valid UTF-8".to_string())?;
        if raw == "--unset" {
            let name = args
                .get(index + 1)
                .and_then(|value| value.to_str())
                .ok_or_else(|| "missing --unset parameter".to_string())?;
            ensure_parameter_binding(bundle, name)?;
            patch.values.remove(name);
            patch.unset.insert(name.to_string());
            index += 2;
            continue;
        }
        // A surface may declare a short spelling too, such as msexplore's `-o`.
        let declared_short = !raw.starts_with("--")
            && raw.starts_with('-')
            && cli_flag_binding(bundle, raw).is_some();
        if raw.starts_with("--") || declared_short {
            let (flag, inline) = raw
                .split_once('=')
                .map_or((raw, None), |(flag, value)| (flag, Some(value)));
            let (binding, false_flag) = cli_flag_binding(bundle, flag)
                .ok_or_else(|| format!("unknown {} parameter flag {flag}", bundle.surface.id()))?;
            let concept = bundle
                .catalog
                .concept(&binding.concept)
                .ok_or_else(|| format!("missing concept for {}", binding.name))?;
            // A CASA variant can keep a Boolean switch while accepting a
            // wider value domain through the Python and JSON entry points.
            let variant_switch = matches!(concept.value_domain, ParameterType::Variant)
                && binding
                    .projections
                    .cli
                    .as_ref()
                    .is_some_and(|projection| !projection.false_flags.is_empty());
            // Pass the same decision to diagnostics so they can preserve the
            // raw spellings of repeated list flags, including after --unset.
            let extends_list = matches!(
                patch.values.get(&binding.name),
                Some(ParameterValue::Array(_))
            ) && (is_open_list_domain(&concept.value_domain)
                || flagdata_channel_bins(bundle, binding));
            let (value, consumed) = if is_bool_domain(&concept.value_domain) || variant_switch {
                if inline.is_some() {
                    return Err(format!("boolean {flag} does not take a value"));
                }
                (ParameterValue::Bool(!false_flag), 1)
            } else {
                if false_flag {
                    return Err(format!(
                        "non-boolean parameter {} declares boolean flag {flag}",
                        binding.name
                    ));
                }
                let text = match inline {
                    Some(value) => value,
                    None => args
                        .get(index + 1)
                        .and_then(|value| value.to_str())
                        .ok_or_else(|| format!("{flag} requires a value"))?,
                };
                let consumed = if inline.is_some() { 1 } else { 2 };
                let Some(value) = parse(binding, text, extends_list)? else {
                    index += consumed;
                    continue;
                };
                (value, consumed)
            };
            // A list without a fixed size gathers what each occurrence
            // names, as `--archivefile a.exp --archivefile b.exp` names two
            // archives; any other value takes its last occurrence.
            let value = match (patch.values.remove(&binding.name), value) {
                (Some(ParameterValue::Array(mut earlier)), ParameterValue::Array(more))
                    if extends_list =>
                {
                    earlier.extend(more);
                    checked_value(bundle, binding, &ParameterValue::Array(earlier))?
                }
                (_, value) => value,
            };
            patch.unset.remove(&binding.name);
            patch.values.insert(binding.name.clone(), value);
            index += consumed;
            continue;
        }

        let Some((_, binding)) = positional.get(positional_index) else {
            return Err(format!("unexpected positional parameter {raw:?}"));
        };
        if let Some(value) = parse(binding, raw, false)? {
            patch.unset.remove(&binding.name);
            patch.values.insert(binding.name.clone(), value);
        }
        positional_index += 1;
        index += 1;
    }
    Ok(patch)
}

/// Whether `flag` is one of `bundle`'s own parameter spellings, which win
/// over the front end's flags of the same spelling (imregrid's `--template`).
pub(crate) fn surface_declares_flag(bundle: &SurfaceContractBundle, flag: &str) -> bool {
    cli_flag_binding(bundle, flag).is_some()
}

/// The binding a flag names, and whether it is a false flag.
///
/// The surface's declared flags win. Every parameter is also reachable by its
/// own name, `--vis` or `--gaintable` (#931), and a binding that declares no
/// spelling by its dashed name.
fn cli_flag_binding<'a>(
    bundle: &'a SurfaceContractBundle,
    flag: &str,
) -> Option<(&'a SurfaceParameterBinding, bool)> {
    let bindings = bundle.surface.bindings();
    let declared = bindings.iter().find_map(|binding| {
        let projection = binding.projections.cli.as_ref()?;
        if projection.flags.iter().any(|candidate| candidate == flag) {
            Some((binding, false))
        } else if projection
            .false_flags
            .iter()
            .any(|candidate| candidate == flag)
        {
            Some((binding, true))
        } else {
            None
        }
    });
    declared.or_else(|| {
        let name = flag.strip_prefix("--")?;
        bindings
            .iter()
            .find(|binding| {
                binding.name == name
                    || (binding.projections.cli.as_ref().is_some_and(|projection| {
                        projection.flags.is_empty()
                            && projection.false_flags.is_empty()
                            && projection.positional.is_none()
                    }) && binding.name.replace('_', "-") == name)
            })
            .map(|binding| (binding, false))
    })
}

fn ensure_parameter_binding<'a>(
    bundle: &'a SurfaceContractBundle,
    name: &str,
) -> Result<&'a SurfaceParameterBinding, String> {
    bundle
        .surface
        .bindings()
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| format!("unknown {} parameter {name:?}", bundle.surface.id()))
}

/// Parse, normalize and validate one command-line value through the
/// binding's concept and refinements.
pub(super) fn validated_cli_value(
    bundle: &SurfaceContractBundle,
    binding: &SurfaceParameterBinding,
    text: &str,
) -> Result<ParameterValue, String> {
    let parsed = parse_cli_value(bundle, binding, text)?;
    checked_value(bundle, binding, &parsed)
}

pub(super) fn parse_cli_value(
    bundle: &SurfaceContractBundle,
    binding: &SurfaceParameterBinding,
    text: &str,
) -> Result<ParameterValue, String> {
    let concept = bundle
        .catalog
        .concept(&binding.concept)
        .ok_or_else(|| format!("missing parameter concept for {:?}", binding.name))?;
    // An explicitly present exact empty string is a value when a string binding
    // declares it as its literal default. A missing argument is handled by the
    // flag parser; whitespace is never silently turned into that default.
    // A selector that takes one text per MeasurementSet (tclean's) reads one
    // text from the command line, whose commas are its own grammar's
    // (`--spw 0,2`); a list of them is written as one (`--spw '["0", "1"]'`).
    let one_selector = concept.semantic_role == ParameterRole::Selection
        && is_text_list_domain(&concept.value_domain)
        && !text.starts_with('[');
    let selector_variant = matches!(concept.value_domain, ParameterType::Variant)
        && matches!(
            concept.normalization,
            NormalizationRule::CasaSelector { .. }
        );
    let exact_empty_default = text.is_empty()
        && (matches!(concept.value_domain, ParameterType::String)
            || one_selector
            || selector_variant)
        && matches!(&binding.default,
            DefaultSpec::Literal { value: ParameterValue::String(value) } if value.is_empty());
    if bundle.surface.id() == "immath"
        && binding.name == "outfile"
        && text.is_empty()
        && let DefaultSpec::Literal {
            value: ParameterValue::String(default),
        } = &binding.default
        && !default.is_empty()
    {
        return Ok(ParameterValue::String(default.clone()));
    }
    // FIELD spaces are a token that can match an empty NAME or CODE.
    let exact_field_text = one_selector
        && binding.context_role == Some(ContextRole::FieldSelection)
        && matches!(
            concept.normalization,
            NormalizationRule::Identity | NormalizationRule::TcleanField
        );
    if text.trim().is_empty()
        && !exact_empty_default
        && !exact_field_text
        && (selector_variant || !matches!(concept.value_domain, ParameterType::Variant))
    {
        return Err(format!("parameter {:?} has no typed value", binding.name));
    }
    let parsed = if one_selector {
        ParameterValue::String(text.to_string())
    } else if bundle.surface.id() == "flagdata"
        && matches!(binding.name.as_str(), "timedev" | "freqdev")
        && text.trim_start().starts_with('[')
    {
        serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|value| ParameterValue::from_plain_json(&value))
            .unwrap_or_else(|| ParameterValue::String(text.to_string()))
    } else if concept.normalization == NormalizationRule::NumericVariant {
        let token = text.trim();
        token
            .parse::<i64>()
            .map(ParameterValue::Integer)
            .unwrap_or_else(|_| {
                token
                    .parse::<f64>()
                    .ok()
                    .filter(|value| {
                        value.is_finite()
                            || (bundle.surface.id() == "flagdata" && binding.name == "minchanfrac")
                    })
                    .map_or_else(
                        || ParameterValue::String(text.to_string()),
                        ParameterValue::Float,
                    )
            })
    } else if concept.normalization == NormalizationRule::ApplySpwMap && text.starts_with('[') {
        // Read the same list syntax as the solve tasks. Leave each entry
        // untyped until applycal reaches its active table, even on parse failure.
        parse_parameter_text(
            text,
            &ParameterType::Array {
                element: Box::new(ParameterType::Variant),
                min_items: 0,
                max_items: None,
                allow_scalar: false,
            },
        )
        .unwrap_or_else(|_| ParameterValue::String(text.to_string()))
    } else if flagdata_channel_bins(bundle, binding) {
        // The CLI keeps its integer and comma-separated spellings. The
        // provider additionally transports Python's typed CASA variants.
        parse_parameter_text(
            text,
            &ParameterType::Array {
                element: Box::new(ParameterType::Integer),
                min_items: 0,
                max_items: None,
                allow_scalar: true,
            },
        )
        .map_err(|error| format!("parameter {:?}: {error}", binding.name))?
    } else {
        parse_parameter_text(text, &concept.value_domain)
            .map_err(|error| format!("parameter {:?}: {error}", binding.name))?
    };
    Ok(parsed)
}

fn flagdata_channel_bins(
    bundle: &SurfaceContractBundle,
    binding: &SurfaceParameterBinding,
) -> bool {
    bundle.surface.id() == "flagdata" && binding.name == "chanbin"
}

/// Whether `domain` is a list of text that one text also gives.
fn is_text_list_domain(domain: &ParameterType) -> bool {
    matches!(
        domain,
        ParameterType::Array { element, allow_scalar: true, .. }
            if matches!(**element, ParameterType::String)
    )
}

/// `value` normalized and validated through `binding`'s concept and
/// refinements; a refusal names the parameter.
pub(crate) fn checked_value(
    bundle: &SurfaceContractBundle,
    binding: &SurfaceParameterBinding,
    value: &ParameterValue,
) -> Result<ParameterValue, String> {
    if let Some(message) = crate::runtime::casa_type_diagnostics::original_union_refusal(
        bundle.surface.id(),
        &binding.name,
        value,
    ) {
        return Err(message);
    }
    let named = |error: crate::runtime::NormalizationError| {
        let note = error.binding_note(binding);
        if matches!(error, crate::runtime::NormalizationError::Type(_))
            && note.is_empty()
            && let Some(message) = crate::runtime::casa_type_diagnostics::type_refusal(
                bundle.surface.id(),
                &binding.name,
                value,
            )
        {
            return message;
        }
        if matches!(
            error,
            crate::runtime::NormalizationError::Choice { .. }
                | crate::runtime::NormalizationError::Constraint(_)
        ) && let Some(message) = crate::runtime::casa_type_diagnostics::value_refusal(
            bundle.surface.id(),
            &binding.name,
            value,
        ) {
            return message;
        }
        format!("parameter {:?}: {error}{note}", binding.name)
    };
    let concept = bundle
        .catalog
        .concept(&binding.concept)
        .ok_or_else(|| format!("missing parameter concept for {:?}", binding.name))?;
    let normalized = normalize_value(value, concept).map_err(named)?;
    validate_value(&normalized, concept, &binding.refinements).map_err(named)?;
    Ok(normalized)
}

fn is_bool_domain(domain: &ParameterType) -> bool {
    match domain {
        ParameterType::Bool => true,
        ParameterType::Optional { value, .. } => is_bool_domain(value),
        _ => false,
    }
}

/// Whether `domain` is a list with no fixed size, which a repeated flag
/// extends.
fn is_open_list_domain(domain: &ParameterType) -> bool {
    match domain {
        ParameterType::Array { max_items, .. } => max_items.is_none(),
        ParameterType::Optional { value, .. } => is_open_list_domain(value),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_contracts::ParameterValue;

    #[test]
    fn a_request_is_read_from_a_file_or_reports_the_path() {
        let temp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(temp.path(), r#"{"surface": "imstat"}"#).unwrap();
        assert_eq!(
            read_task_request(temp.path().to_str().unwrap()).unwrap(),
            r#"{"surface": "imstat"}"#
        );
        let missing = read_task_request("/definitely/missing/request.json").unwrap_err();
        assert!(matches!(missing, TaskCliError::ReadFile { .. }));
        assert!(missing.to_string().contains("failed to read JSON request"));
    }

    #[test]
    fn catalog_cli_parser_accepts_only_declared_flags_and_normalizes_values() {
        let bundle = casa_contracts::builtin_surface_bundle("tclean").unwrap();
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &[
                "--ms".into(),
                "input.ms".into(),
                "--imsize".into(),
                "1024".into(),
                "--cell-arcsec=0.0002777777777777778deg".into(),
                "--gridder".into(),
                "awproject".into(),
                "--no-parallel".into(),
                "--gridprecision".into(),
                "f64".into(),
            ],
        )
        .unwrap();

        assert_eq!(
            patch.values["vis"],
            ParameterValue::Array(vec![ParameterValue::String("input.ms".into())])
        );
        assert_eq!(
            patch.values["imsize"],
            ParameterValue::Array(vec![ParameterValue::Integer(1024)])
        );
        assert_eq!(
            patch.values["cell"],
            ParameterValue::Array(vec![ParameterValue::String("1arcsec".into())])
        );
        assert_eq!(patch.values["parallel"], ParameterValue::Bool(false));
        assert_eq!(
            patch.values["gridprecision"],
            ParameterValue::String("f64".into())
        );

        // The parameter's own name reaches the same binding and value.
        let named =
            parse_parameter_cli_overrides(&bundle, &["--threshold".into(), "1Jy".into()]).unwrap();
        let declared =
            parse_parameter_cli_overrides(&bundle, &["--threshold-jy".into(), "1Jy".into()])
                .unwrap();
        assert_eq!(named, declared);
        let unknown =
            parse_parameter_cli_overrides(&bundle, &["--thresh".into(), "1Jy".into()]).unwrap_err();
        assert!(unknown.contains("unknown tclean parameter flag --thresh"));
    }

    #[test]
    fn exact_empty_cli_defaults_are_values_but_missing_or_blank_arguments_are_not() {
        let bundle = casa_contracts::builtin_surface_bundle("tclean").unwrap();
        let empty = ParameterValue::String(String::new());
        for (name, expected) in [
            ("scan", ParameterValue::Array(vec![empty.clone()])),
            ("observation", empty),
        ] {
            let flag = format!("--{name}");
            for arguments in [
                vec![flag.clone().into(), "".into()],
                vec![format!("{flag}=").into()],
            ] {
                let patch = parse_parameter_cli_overrides(&bundle, &arguments).unwrap();
                assert_eq!(patch.values[name], expected);
            }
            assert!(parse_parameter_cli_overrides(&bundle, &[flag.clone().into()]).is_err());
            for text in [" ", "  ", "\t"] {
                assert!(
                    parse_parameter_cli_overrides(&bundle, &[flag.clone().into(), text.into()])
                        .is_err()
                );
            }
        }
        for name in ["vis", "imsize", "threshold"] {
            assert!(
                parse_parameter_cli_overrides(&bundle, &[format!("--{name}").into(), "".into()])
                    .is_err()
            );
        }
    }

    /// tclean's selectors take one text per MeasurementSet: a command-line
    /// text is one selector, its commas its own grammar's, and a list is
    /// written as one.
    #[test]
    fn a_selector_text_is_one_selector_and_a_list_is_written_as_one() {
        let bundle = casa_contracts::builtin_surface_bundle("tclean").unwrap();
        let texts = |values: &[&str]| {
            ParameterValue::Array(
                values
                    .iter()
                    .map(|value| ParameterValue::String((*value).to_string()))
                    .collect(),
            )
        };
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &[
                "--spw".into(),
                "0,2".into(),
                "--scan".into(),
                "1,3~5".into(),
            ],
        )
        .unwrap();
        assert_eq!(patch.values["spw"], texts(&["0,2"]));
        assert_eq!(patch.values["scan"], texts(&["1,3~5"]));
        for field in ["   ", "none", r#"0, "Alpha2""#] {
            let patch =
                parse_parameter_cli_overrides(&bundle, &["--field".into(), field.into()]).unwrap();
            assert_eq!(patch.values["field"], texts(&[field]));
        }
        let patch =
            parse_parameter_cli_overrides(&bundle, &["--spw".into(), r#"["0", "1:2~5"]"#.into()])
                .unwrap();
        assert_eq!(patch.values["spw"], texts(&["0", "1:2~5"]));
    }

    #[test]
    fn every_parameter_is_reachable_by_its_own_name() {
        let catalog = casa_contracts::builtin_surface_catalog().unwrap();
        for surface in &catalog.surfaces {
            let bundle = casa_contracts::builtin_surface_bundle(surface.id()).unwrap();
            for binding in bundle.surface.bindings() {
                let flag = format!("--{}", binding.name);
                let (found, _) = cli_flag_binding(&bundle, &flag)
                    .unwrap_or_else(|| panic!("{}: {flag} names nothing", surface.id()));
                assert_eq!(found.name, binding.name, "{}: {flag}", surface.id());
            }
        }

        let bundle = casa_contracts::builtin_surface_bundle("applycal").unwrap();
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &["--vis".into(), "target.ms".into(), "--no-flagbackup".into()],
        )
        .unwrap();
        assert_eq!(
            patch.values["vis"],
            ParameterValue::Array(vec![ParameterValue::String("target.ms".into())])
        );
        let declared =
            parse_parameter_cli_overrides(&bundle, &["--ms".into(), "target.ms".into()]).unwrap();
        assert_eq!(declared.values["vis"], patch.values["vis"]);
        assert_eq!(patch.values["flagbackup"], ParameterValue::Bool(false));
    }

    #[test]
    fn every_declared_spelling_reaches_its_parameter_short_ones_included() {
        // msexplore's `-o` was read as a positional before.
        let catalog = casa_contracts::builtin_surface_catalog().unwrap();
        let mut short = 0;
        for surface in &catalog.surfaces {
            let bundle = casa_contracts::builtin_surface_bundle(surface.id()).unwrap();
            for binding in bundle.surface.bindings() {
                let Some(cli) = binding.projections.cli.as_ref() else {
                    continue;
                };
                for flag in cli.flags.iter().chain(&cli.false_flags) {
                    let Some((found, _)) = cli_flag_binding(&bundle, flag) else {
                        panic!("{}: {flag} names nothing", surface.id());
                    };
                    assert_eq!(found.name, binding.name, "{}: {flag}", surface.id());
                    // Parse bare switch pairs, including variants such as
                    // flagdata.channelavg. The catalog also lists the inline
                    // --extendflags=false, which the Boolean parser rejects.
                    if !cli.false_flags.is_empty() && !flag.contains('=') {
                        let patch = parse_parameter_cli_overrides(&bundle, &[flag.into()])
                            .unwrap_or_else(|error| panic!("{}: {flag}: {error}", surface.id()));
                        assert_eq!(
                            patch.values.get(&binding.name),
                            Some(&ParameterValue::Bool(cli.flags.contains(flag))),
                            "{}: {flag}",
                            surface.id()
                        );
                    }
                    if !flag.starts_with("--") {
                        short += 1;
                    }
                }
            }
        }
        assert!(short > 0, "the catalog declares no short spelling to test");

        let bundle = casa_contracts::builtin_surface_bundle("msexplore").unwrap();
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &["-o".into(), "summary.txt".into(), "in.ms".into()],
        )
        .unwrap();
        assert_eq!(
            patch.values["output"],
            ParameterValue::String("summary.txt".into())
        );
        assert_eq!(
            patch.values["vis"],
            ParameterValue::Array(vec![ParameterValue::String("in.ms".into())])
        );
    }

    #[test]
    fn catalog_cli_parser_applies_unsets_in_argument_order() {
        let bundle = casa_contracts::builtin_surface_bundle("tclean").unwrap();
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &[
                "--niter".into(),
                "7".into(),
                "--unset".into(),
                "niter".into(),
                "--niter=9".into(),
            ],
        )
        .unwrap();
        assert_eq!(patch.values["niter"], ParameterValue::Integer(9));
        assert!(!patch.unset.contains("niter"));
    }

    #[test]
    fn applycal_cli_reads_lists_without_validating_inactive_maps() {
        use ParameterValue::{Array, Integer, String};
        let bundle = casa_contracts::builtin_surface_bundle("applycal").unwrap();
        let map = Array(vec![Integer(1), Integer(0)]);
        let binding = ensure_parameter_binding(&bundle, "spwmap").unwrap();
        // Normalization wraps a flat list as the first table's map.
        assert_eq!(parse_cli_value(&bundle, binding, "[1, 0]").unwrap(), map);
        for (text, expected) in [
            ("[1, 0]", Array(vec![map.clone()])),
            ("[[1, 0], []]", Array(vec![map.clone(), Array(vec![])])),
            (
                "[[1, 0], 'unused']",
                Array(vec![map, String("unused".into())]),
            ),
            ("[bad", String("[bad".into())),
            ("1,0", String("1,0".into())),
        ] {
            let patch =
                parse_parameter_cli_overrides(&bundle, &["--spwmap".into(), text.into()]).unwrap();
            assert_eq!(patch.values["spwmap"], expected, "{text}");
        }
    }

    #[test]
    fn cli_values_are_normalized_through_the_binding_concept() {
        let bundle = casa_contracts::builtin_surface_bundle("msexplore").unwrap();
        let field = ensure_parameter_binding(&bundle, "field").unwrap();
        for (supplied, expected) in [
            (" 0, 2 ", "0,2"),
            (" 0 ~ 2 , 3 ", "0~2,3"),
            (
                r#" target  East , "G55  West" "#,
                r#"target  East,"G55  West""#,
            ),
        ] {
            assert_eq!(
                validated_cli_value(&bundle, field, supplied).unwrap(),
                ParameterValue::String(expected.to_string()),
                "{supplied:?}"
            );
        }
        assert!(
            validated_cli_value(&bundle, field, "  ")
                .unwrap_err()
                .contains("no typed value")
        );
        assert!(ensure_parameter_binding(&bundle, "not_a_parameter").is_err());
        // A value the concept refuses names its parameter.
        let imager = casa_contracts::builtin_surface_bundle("tclean").unwrap();
        let imsize = ensure_parameter_binding(&imager, "imsize").unwrap();
        let refused = validated_cli_value(&imager, imsize, "abc").unwrap_err();
        assert!(refused.starts_with("parameter \"imsize\": "), "{refused}");
        let refused = checked_value(
            &imager,
            imsize,
            &ParameterValue::Array(vec![ParameterValue::String("bad".to_owned())]),
        )
        .unwrap_err();
        assert_eq!(
            refused,
            "{'imsize': ['must be of cInt type', 'must be of cIntVec type']}"
        );
        let refused = checked_value(&imager, imsize, &ParameterValue::Bool(true)).unwrap_err();
        assert!(refused.starts_with("parameter \"imsize\": "), "{refused}");

        let immath = casa_contracts::builtin_surface_bundle("immath").unwrap();
        let outfile = ensure_parameter_binding(&immath, "outfile").unwrap();
        assert_eq!(
            validated_cli_value(&immath, outfile, "").unwrap(),
            ParameterValue::String("immath_results.im".to_string())
        );
        assert!(
            validated_cli_value(&immath, outfile, "  ")
                .unwrap_err()
                .contains("no typed value")
        );
    }
}
