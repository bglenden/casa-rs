// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]

//! Feature-gated task adapters, schemas, parameter resolution, and CASA return
//! projections shared between the CLI frontend and Python bindings.

#[cfg(any(
    feature = "ms",
    feature = "images",
    feature = "imaging",
    feature = "vla"
))]
mod provider;
mod runtime;

pub use runtime::*;

#[cfg(feature = "calibration")]
pub mod calibration;
#[cfg(feature = "images")]
pub mod images;
#[cfg(feature = "imaging")]
pub mod imaging;
#[cfg(feature = "ms")]
pub mod ms;
#[cfg(feature = "simulation")]
pub mod simulation;
#[cfg(feature = "vla")]
pub mod vla;

#[cfg(any(feature = "images", feature = "ms"))]
type TaskHandler = fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>;

/// Single-surface binaries and native tasks share these handlers in protocol order.
#[cfg(any(feature = "images", feature = "ms"))]
struct TaskFamily {
    handlers: &'static [(&'static str, TaskHandler)],
    contract: fn() -> casa_contracts::TaskProviderContract,
}

#[cfg(any(feature = "images", feature = "ms"))]
impl TaskFamily {
    fn surfaces(&self) -> impl Iterator<Item = &'static str> {
        self.handlers.iter().map(|&(name, _)| name)
    }

    fn handler(&self, surface: &str) -> Option<TaskHandler> {
        self.handlers
            .iter()
            .find_map(|&(name, run)| (name == surface).then_some(run))
    }

    fn front_end(&self, program: &str) -> Result<TaskFrontEnd<TaskHandler>, String> {
        let run = self
            .handler(program)
            .ok_or_else(|| format!("unknown task {program:?}"))?;
        TaskFrontEnd::new_with_deferred_schema(program, (self.contract)(), &[program], run)
    }
}

#[cfg(all(test, any(feature = "images", feature = "ms")))]
fn assert_task_order(bundle: &casa_contracts::TaskProviderContract) -> Vec<&str> {
    bundle.validate().expect("valid task provider");
    let names: Vec<_> = bundle
        .semantic
        .operations
        .iter()
        .map(|op| op.name.as_str())
        .collect();
    let surfaces: Vec<_> = bundle
        .parameter_surfaces
        .iter()
        .map(|s| s.surface.id())
        .collect();
    assert_eq!(surfaces, names);
    // The independently declared request and result enums define the wire order.
    for schema in [
        &bundle.semantic.request_schema,
        &bundle.semantic.result_schema,
    ] {
        let schema = serde_json::to_value(schema).unwrap();
        let kinds: Vec<_> = schema["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["properties"]["kind"]["enum"][0].as_str().unwrap())
            .collect();
        assert_eq!(kinds, names);
    }
    names
}
