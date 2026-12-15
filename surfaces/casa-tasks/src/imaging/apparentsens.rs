// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task adapter and front end for CASA's `apparentsens` task (#2699).

use std::time::Instant;

use casa_contracts::{
    CasaValue, ProviderProtocolDescriptor, ProviderSurfaceKind, TaskProviderContract,
    builtin_surface_bundle, merged_components,
};
use casa_imaging::{
    ApparentSensError, ApparentSensRequest, Cancel, HostResources, ResourcePolicy, RunContext,
    apparent_sensitivity_with_context,
};
use schemars::{JsonSchema, schema_for};
use serde::Serialize;

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::{ImagingParameters, imager_task_schema_bundle};

/// Structured task result emitted by `apparentsens`.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
pub struct ApparentSensTaskResult {
    /// Resolved CASA parameters for the run.
    pub request: ImagingParameters,
    /// Computed apparent sensitivity and weight metrics.
    pub run: ApparentSensRun,
}

/// Numerical sensitivity and weight metrics computed by `apparentsens`.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
pub struct ApparentSensRun {
    /// Effective RMS point-source sensitivity (`effSens` in CASA), in Jy/beam.
    pub eff_sens: f64,
    /// Ratio of effective sensitivity to natural sensitivity (`relToNat` in CASA).
    pub rel_to_nat: f64,
    /// Natural weighting sensitivity (`1 / sqrt(sum_natural_weight)`).
    pub natural_sens: f64,
    /// Total effective imaging weight.
    pub sum_weight: f64,
    /// Total effective natural weight.
    pub sum_natural_weight: f64,
    /// Sum of `2 * w_img^2 / w_unpol` across accepted samples.
    pub sum_weight_sq_over_nat: f64,
    /// Count of accepted unflagged cross-correlation channel samples.
    pub accepted_samples: u64,
    /// Wall time in nanoseconds.
    pub elapsed_ns: u64,
}

/// The native `apparentsens` task contract bundle.
pub fn apparentsens_task_schema_bundle() -> TaskProviderContract {
    let mut bundle = imager_task_schema_bundle();
    bundle.protocol = ProviderProtocolDescriptor::new(
        "casa_apparentsens_task",
        1,
        ProviderSurfaceKind::Task,
        env!("CARGO_PKG_VERSION"),
    );
    let result = schema_for!(ApparentSensTaskResult);
    bundle.semantic.result_schema = result.clone();
    bundle.domain_schemas.result_schema = result;
    bundle.components = merged_components([
        &bundle.domain_schemas.request_schema,
        &bundle.domain_schemas.result_schema,
    ]);
    bundle.parameter_surfaces =
        vec![builtin_surface_bundle("apparentsens").expect("built-in apparentsens surface")];
    bundle
}

/// The CLI and Python front end for `apparentsens`, observing `cancel`.
pub fn apparentsens_front_end_with_cancel(
    cancel: Cancel,
) -> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "apparentsens",
        apparentsens_task_schema_bundle(),
        &["apparentsens"],
        move |task| run(task, cancel.clone()),
    )
    .expect("apparentsens contract")
}

/// The CLI and Python front end for `apparentsens`.
pub fn apparentsens_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    apparentsens_front_end_with_cancel(Cancel::new())
}

pub(crate) fn run(task: &TaskInvocation<'_>, cancel: Cancel) -> Result<TaskSuccess, TaskFailure> {
    let started = Instant::now();
    let raw = task.plain_values();
    let mut resolved = raw.clone();
    task.resolve_file_values(&mut resolved, &["vis"]);

    let request = ApparentSensRequest::from_parameters(&resolved).map_err(|refusal| {
        let failure = TaskFailure::validation(refusal.message);
        if refusal.parameter.is_empty() {
            failure
        } else {
            failure.at(refusal.parameter)
        }
    })?;

    let host =
        HostResources::detect().map_err(|error| TaskFailure::execution(error.to_string()))?;
    let context = RunContext {
        host,
        policy: ResourcePolicy::Balanced,
        cancel: cancel.clone(),
        summary: None,
    };

    let outcome = apparent_sensitivity_with_context(&request, &context).map_err(|error| {
        if cancel.is_cancelled() || matches!(error, ApparentSensError::Cancelled) {
            TaskFailure::interrupted(format!("{error}; nothing was computed"))
        } else if let ApparentSensError::InvalidRequest(refusal) = error {
            let failure = TaskFailure::validation(refusal.message);
            if refusal.parameter.is_empty() {
                failure
            } else {
                failure.at(refusal.parameter)
            }
        } else {
            TaskFailure::execution(error.to_string())
        }
    })?;

    let casa_value = CasaValue::dict([
        ("effSens", CasaValue::float(outcome.eff_sens)),
        ("relToNat", CasaValue::float(outcome.rel_to_nat)),
    ]);
    let text = format!(
        "Apparent sensitivity: {:.6e} Jy/beam ({:.4}x natural over {} samples)\n",
        outcome.eff_sens, outcome.rel_to_nat, outcome.accepted_samples
    );
    let result = ApparentSensTaskResult {
        request: ImagingParameters(raw),
        run: ApparentSensRun {
            eff_sens: outcome.eff_sens,
            rel_to_nat: outcome.rel_to_nat,
            natural_sens: outcome.natural_sens,
            sum_weight: outcome.sum_weight,
            sum_natural_weight: outcome.sum_natural_weight,
            sum_weight_sq_over_nat: outcome.sum_weight_sq_over_nat,
            accepted_samples: outcome.accepted_samples,
            elapsed_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
        },
    };
    Ok(TaskSuccess::new(casa_value, &result)?.with_text(text))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use casa_contracts::{CasaKey, CasaValue, ParameterValue, TaskFailureKind, TaskReply};

    use super::*;
    use crate::{NativeTaskOptions, run_task_in_process};

    fn refim_point_ms() -> Option<PathBuf> {
        let candidate = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/casatestdata/measurementset/vla/refim_point.ms");
        candidate.exists().then_some(candidate)
    }

    #[test]
    fn apparentsens_front_end_and_refusal() {
        apparentsens_task_schema_bundle()
            .validate()
            .expect("apparentsens provider contract");
        assert_eq!(
            apparentsens_front_end()
                .dispatch(&[OsString::from("--help")])
                .code,
            0
        );
        let dir = tempfile::tempdir().unwrap();
        let (reply, _) = run_task_in_process(
            "apparentsens",
            BTreeMap::from([("vis".into(), ParameterValue::String("missing.ms".into()))]),
            &BTreeMap::new(),
            &BTreeMap::new(),
            dir.path(),
            &NativeTaskOptions::default(),
        );
        assert!(matches!(
            reply,
            TaskReply::Failed {
                kind: TaskFailureKind::Validation,
                parameter: Some(ref p),
                ..
            } if p == "cell"
        ));
    }

    #[test]
    fn apparentsens_in_process_returns_casa_dict_on_refim_point() {
        let Some(ms) = refim_point_ms() else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let values = BTreeMap::from([
            (
                "vis".into(),
                ParameterValue::String(ms.display().to_string()),
            ),
            ("imsize".into(), ParameterValue::Integer(128)),
            ("cell".into(), ParameterValue::String("2arcsec".into())),
            ("weighting".into(), ParameterValue::String("natural".into())),
        ]);
        let (reply, _) = run_task_in_process(
            "apparentsens",
            values,
            &BTreeMap::new(),
            &BTreeMap::new(),
            dir.path(),
            &NativeTaskOptions::default(),
        );
        let TaskReply::Succeeded {
            value: CasaValue::Dict { entries },
            ..
        } = reply
        else {
            panic!("expected apparentsens dict reply, got {reply:?}");
        };
        let keys: Vec<_> = entries.iter().map(|e| &e.key).collect();
        assert_eq!(
            keys,
            vec![
                &CasaKey::String("effSens".into()),
                &CasaKey::String("relToNat".into())
            ]
        );
        let CasaValue::Float { value: eff } = entries[0].value else {
            panic!("expected Float effSens");
        };
        let CasaValue::Float { value: rel } = entries[1].value else {
            panic!("expected Float relToNat");
        };
        assert!((eff.0 - 0.000_394_186_212_234_027_3).abs() / eff.0 < 1e-5);
        assert!((rel.0 - 1.0).abs() < 1e-6);
    }
}
