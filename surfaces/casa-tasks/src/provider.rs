// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared schema and CLI projections for native task providers.

use casa_contracts::{
    ProviderCliMachineActions, ProviderCliProjection, ProviderProjectionMetadata,
    ProviderProtocolDescriptor, ProviderSurfaceKind, TaskOperationDescriptor, TaskProviderContract,
    TaskProviderSchemas, TaskSemanticContract, builtin_surface_bundle, merged_components,
};
use schemars::{JsonSchema, schema_for};

pub(super) fn protocol(name: &str, version: u32) -> ProviderProtocolDescriptor {
    ProviderProtocolDescriptor::new(
        name,
        version,
        ProviderSurfaceKind::Task,
        env!("CARGO_PKG_VERSION"),
    )
}

pub(super) fn operation(name: &str) -> TaskOperationDescriptor {
    TaskOperationDescriptor {
        name: name.into(),
        request_kind: name.into(),
        result_kind: Some(name.into()),
    }
}

#[cfg(any(feature = "ms", feature = "imaging"))]
pub(super) fn one_shot<R: JsonSchema, O: JsonSchema>(
    protocol: ProviderProtocolDescriptor,
    surfaces: &[&str],
) -> TaskProviderContract {
    contract::<R, O>(protocol, surfaces, vec![operation("run")])
}

pub(super) fn contract<R: JsonSchema, O: JsonSchema>(
    protocol: ProviderProtocolDescriptor,
    surfaces: &[&str],
    operations: Vec<TaskOperationDescriptor>,
) -> TaskProviderContract {
    let request_schema = schema_for!(R);
    let result_schema = schema_for!(O);
    TaskProviderContract {
        protocol,
        semantic: TaskSemanticContract {
            request_schema: request_schema.clone(),
            result_schema: result_schema.clone(),
            operations,
            front_end: None,
        },
        components: merged_components([&request_schema, &result_schema]),
        annotations: serde_json::json!({}),
        projections: ProviderProjectionMetadata {
            cli: Some(ProviderCliProjection {
                machine_actions: ProviderCliMachineActions {
                    json_schema: Some("--json-schema".into()),
                    protocol_info: Some("--protocol-info".into()),
                    json_run: Some("--json-run <SOURCE>".into()),
                },
            }),
            python: None,
        },
        parameter_surfaces: surfaces
            .iter()
            .map(|surface| {
                builtin_surface_bundle(surface)
                    .unwrap_or_else(|error| panic!("built-in task surface {surface:?}: {error}"))
            })
            .collect(),
        domain_schemas: TaskProviderSchemas {
            request_schema,
            result_schema,
        },
    }
}
