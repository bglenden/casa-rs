// SPDX-License-Identifier: LGPL-3.0-or-later
//! The tsdimaging host; scientific composition lives in the application crate.
use super::{ImagerArtifact, ImagerArtifactKind, ImagingParameters, imager_task_schema_bundle};
use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};
use casa_contracts::{
    ProviderProtocolDescriptor, ProviderSurfaceKind, TaskProviderContract, builtin_surface_bundle,
    merged_components,
};
use casa_imaging::{
    Cancel, HostResources, ResourcePolicy, RunContext, single_dish::image_from_parameters,
};
use schemars::{JsonSchema, schema_for};
use serde::Serialize;
use std::time::Instant;

/// The task's structured result, sharing the existing run/artifact wire format.
#[derive(Serialize, JsonSchema)]
pub struct TotalPowerTaskResult {
    /// Resolved CASA parameters.
    pub request: ImagingParameters,
    /// Run identity and timing.
    pub run: TotalPowerRun,
    /// Both published CASA images.
    pub artifacts: Vec<ImagerArtifact>,
}
/// Metadata for a completed total-power run.
#[derive(Serialize, JsonSchema)]
pub struct TotalPowerRun {
    /// Output stem.
    pub stem: String,
    /// Output directory.
    pub directory: String,
    /// Scientific warnings, when applicable.
    pub warnings: Vec<String>,
    /// Wall time in nanoseconds.
    pub elapsed_ns: u64,
}
/// The native task contract, with CASA's ordered 33-parameter surface.
pub fn tsdimaging_task_schema_bundle() -> TaskProviderContract {
    let mut bundle = imager_task_schema_bundle();
    bundle.protocol = ProviderProtocolDescriptor::new(
        "casa_tsdimaging_task",
        1,
        ProviderSurfaceKind::Task,
        env!("CARGO_PKG_VERSION"),
    );
    let result = schema_for!(TotalPowerTaskResult);
    bundle.semantic.result_schema = result.clone();
    bundle.domain_schemas.result_schema = result;
    bundle.components = merged_components([
        &bundle.domain_schemas.request_schema,
        &bundle.domain_schemas.result_schema,
    ]);
    bundle.parameter_surfaces =
        vec![builtin_surface_bundle("tsdimaging").expect("built-in tsdimaging surface")];
    bundle
}
/// The CLI and Python task host on the shared task envelope, observing
/// `cancel`.
pub fn tsdimaging_front_end_with_cancel(
    cancel: Cancel,
) -> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "tsdimaging",
        tsdimaging_task_schema_bundle(),
        &["tsdimaging"],
        move |task| run(task, cancel.clone()),
    )
    .expect("tsdimaging contract")
}
/// The CLI and Python task host on the shared task envelope.
pub fn tsdimaging_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    tsdimaging_front_end_with_cancel(Cancel::new())
}
pub(crate) fn run(task: &TaskInvocation<'_>, cancel: Cancel) -> Result<TaskSuccess, TaskFailure> {
    let started = Instant::now();
    let parameters = task.plain_values();
    let mut execution_parameters = parameters.clone();
    task.resolve_file_values(&mut execution_parameters, &["infiles", "outfile"]);
    let context = RunContext {
        host: HostResources::detect().map_err(|e| TaskFailure::execution(e.to_string()))?,
        policy: ResourcePolicy::Balanced,
        cancel,
        summary: None,
    };
    let output = image_from_parameters(&execution_parameters, &context).map_err(|error| {
        if context.cancel.is_cancelled() {
            TaskFailure::interrupted(error.to_string())
        } else {
            TaskFailure::execution(error.to_string())
        }
    })?;
    let artifacts = [
        (ImagerArtifactKind::Image, &output.image),
        (ImagerArtifactKind::Weight, &output.weight),
    ]
    .into_iter()
    .map(|(kind, path)| ImagerArtifact {
        kind,
        label: path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned(),
        path: path.display().to_string(),
        exists: path.exists(),
    })
    .collect();
    let result = TotalPowerTaskResult {
        run: TotalPowerRun {
            stem: parameters["outfile"].as_str().unwrap_or_default().into(),
            directory: output
                .image
                .parent()
                .unwrap_or_else(|| std::path::Path::new("."))
                .display()
                .to_string(),
            warnings: Vec::new(),
            elapsed_ns: started.elapsed().as_nanos().try_into().unwrap_or(u64::MAX),
        },
        request: ImagingParameters(parameters),
        artifacts,
    };
    TaskSuccess::new(crate::CasaValue::None, &result)
}

#[cfg(test)]
mod tests {
    use crate::{NativeTaskOptions, run_task_in_process};
    use casa_contracts::{ParameterValue, TaskReply};
    use std::collections::BTreeMap;
    use std::path::Path;

    #[test]
    fn front_end_accepts_guide27_multi_ms_velocity_parameters_and_resolves_relative_infiles() {
        let dir = tempfile::tempdir().unwrap();
        let tar_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../libs/imaging/casa-imaging/tests/data/tsdimaging_task_inputs.tar.gz");
        let status = std::process::Command::new("tar")
            .args(["-xzf"])
            .arg(&tar_path)
            .arg("-C")
            .arg(dir.path())
            .status()
            .expect("unpack test ms");
        assert!(status.success());

        let empty_vals = BTreeMap::new();
        let empty_text = BTreeMap::new();
        let opts = NativeTaskOptions::default();

        // Relative multi-MS infiles + Guide #27 scalar imsize, cell, restfreq, mode='velocity',
        // outframe='lsrk', veltype='radio', stokes='I'.
        let mut args: BTreeMap<String, ParameterValue> = BTreeMap::from([
            (
                "infiles".into(),
                ParameterValue::Array(vec![
                    ParameterValue::String("map.ms".into()),
                    ParameterValue::String("map.ms".into()),
                ]),
            ),
            (
                "outfile".into(),
                ParameterValue::String("m100_vel_cube".into()),
            ),
            ("overwrite".into(), ParameterValue::Bool(true)),
            ("field".into(), ParameterValue::String(String::new())),
            ("spw".into(), ParameterValue::String("0".into())),
            ("nchan".into(), ParameterValue::Integer(3)),
            ("mode".into(), ParameterValue::String("velocity".into())),
            ("start".into(), ParameterValue::String("-30km/s".into())),
            ("width".into(), ParameterValue::String("15km/s".into())),
            ("veltype".into(), ParameterValue::String("radio".into())),
            ("outframe".into(), ParameterValue::String("lsrk".into())),
            ("restfreq".into(), ParameterValue::String("230.0GHz".into())),
            ("gridfunction".into(), ParameterValue::String("SF".into())),
            ("convsupport".into(), ParameterValue::Integer(6)),
            ("stokes".into(), ParameterValue::String("I".into())),
            (
                "phasecenter".into(),
                ParameterValue::String("J2000 270deg -23deg".into()),
            ),
            ("imsize".into(), ParameterValue::Integer(20)),
            ("cell".into(), ParameterValue::String("6arcsec".into())),
            (
                "brightnessunit".into(),
                ParameterValue::String("Jy/beam".into()),
            ),
        ]);

        let (reply, _) = run_task_in_process(
            "tsdimaging",
            args.clone(),
            &empty_vals,
            &empty_text,
            dir.path(),
            &opts,
        );
        assert!(
            matches!(reply, TaskReply::Succeeded { .. }),
            "expected Succeeded, got {reply:?}"
        );
        let img_path = dir.path().join("m100_vel_cube.image");
        let wt_path = dir.path().join("m100_vel_cube.weight");
        assert!(img_path.is_dir() && wt_path.is_dir());
        let img = casa_images::PagedImage::<f32>::open(&img_path).unwrap();
        assert_eq!(img.get().unwrap().shape(), &[20, 20, 1, 3]);

        // Empty stokes normalizes via casa_selector ("none") -> Stokes I;
        // Guide #27 sexagesimal phasecenter format (HHhMMmSS.S ±DDdMMmSS) parses cleanly too.
        args.insert(
            "outfile".into(),
            ParameterValue::String("m100_stokes_empty".into()),
        );
        args.insert("stokes".into(), ParameterValue::String(String::new()));
        args.insert(
            "phasecenter".into(),
            ParameterValue::String("J2000 18h00m00.0 -23d00m00".into()),
        );
        let (reply, _) = run_task_in_process(
            "tsdimaging",
            args.clone(),
            &empty_vals,
            &empty_text,
            dir.path(),
            &opts,
        );
        assert!(
            matches!(reply, TaskReply::Succeeded { .. }),
            "expected Succeeded for empty stokes + sexagesimal phasecenter, got {reply:?}"
        );

        // Still-unimplemented parameters refuse cleanly before creating products.
        args.insert(
            "outfile".into(),
            ParameterValue::String("should_refuse".into()),
        );
        args.insert("clipminmax".into(), ParameterValue::Bool(true));
        let (reply, _) = run_task_in_process(
            "tsdimaging",
            args,
            &empty_vals,
            &empty_text,
            dir.path(),
            &opts,
        );
        assert!(matches!(reply, TaskReply::Failed { .. }));
        assert!(!dir.path().join("should_refuse.image").exists());
    }
}
