// SPDX-License-Identifier: LGPL-3.0-or-later

//! Built-in task providers and their first (default) parameter surface.

use casa_tasks::{calibration, images, imaging, ms, simulation, vla};

#[test]
fn every_builtin_provider_validates_through_the_shared_envelope() {
    assert_task_provider("calibrate", calibration::calibration_task_schema_bundle());
    assert_task_provider("importvla", vla::importvla_task_schema_bundle());
    assert_task_provider(
        "msexplore",
        ms::msexplore::task_contract::msexplore_task_schema_bundle(),
    );
    assert_task_provider("simobserve", simulation::simobserve_task_schema_bundle());
    assert_task_provider("simalma", simulation::simalma_task_schema_bundle());
    assert_task_provider("simanalyze", simulation::simanalyze_task_schema_bundle());
    assert_task_provider("predictcomp", simulation::predictcomp_task_schema_bundle());
    assert_task_provider("mstransform", ms::mstransform_task_schema_bundle());
    assert_task_provider("concat", ms::concat_task_schema_bundle());
    assert_task_provider("flagdata", ms::flagdata_task_schema_bundle());
    assert_task_provider("flagmanager", ms::flagmanager_task_schema_bundle());
    assert_task_provider("msconvert", ms::msconvert::msconvert_task_schema_bundle());
    assert_task_provider("imhead", images::image_analysis_task_schema_bundle());
    assert_task_provider("tclean", imaging::imager_task_schema_bundle());
    assert_task_provider(
        "tsdimaging",
        imaging::single_dish::tsdimaging_task_schema_bundle(),
    );
    assert_task_provider(
        "apparentsens",
        imaging::apparentsens::apparentsens_task_schema_bundle(),
    );
    assert_task_provider(
        "widebandpbcor",
        imaging::widebandpbcor::widebandpbcor_task_schema_bundle(),
    );
    assert_task_provider("uvcontsub", ms::ms_wave2_task_schema_bundle());
}

fn assert_task_provider(name: &str, mut bundle: casa_contracts::TaskProviderContract) {
    bundle
        .validate()
        .unwrap_or_else(|errors| panic!("{name} provider contract: {errors:?}"));

    assert_eq!(bundle.parameter_surfaces[0].surface.id(), name);
    for operation in &bundle.semantic.operations {
        assert_eq!(operation.request_kind, operation.name, "{name}");
        let result = match (name, operation.name.as_str()) {
            ("calibrate", "execute_apply") => "apply",
            (_, kind) => kind,
        };
        assert_eq!(operation.result_kind.as_deref(), Some(result), "{name}");
    }

    let protocol_version = std::mem::replace(&mut bundle.protocol.protocol_version, 0);
    assert_rejected(name, &bundle.validate(), "invalid_protocol_version");
    bundle.protocol.protocol_version = protocol_version;

    let actions = &mut bundle.projections.cli.as_mut().unwrap().machine_actions;
    let json_run = actions.json_run.replace("--wrong-run".to_string());
    assert_rejected(name, &bundle.validate(), "task_actions");
    bundle
        .projections
        .cli
        .as_mut()
        .unwrap()
        .machine_actions
        .json_run = json_run;

    let casa_contracts::SurfaceDefinition::Task(definition) =
        &mut bundle.parameter_surfaces[0].surface;
    let surface_id = std::mem::take(&mut definition.id);
    assert_rejected(name, &bundle.validate(), "parameter_surface");
    let casa_contracts::SurfaceDefinition::Task(definition) =
        &mut bundle.parameter_surfaces[0].surface;
    definition.id = surface_id;

    bundle.domain_schemas.request_schema = schemars::schema_for!(bool);
    assert_rejected(name, &bundle.validate(), "request_schema_mismatch");
}

fn assert_rejected(
    name: &str,
    result: &Result<(), Vec<casa_contracts::ProviderContractValidationError>>,
    code: &str,
) {
    assert!(
        result
            .as_ref()
            .is_err_and(|errors| errors.iter().any(|error| error.code == code)),
        "{name} did not reject {code}: {result:?}"
    );
}
