// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host projection for the native simanalyze application.
use super::{SimobserveTaskParameters, SimobserveTaskRequest, SimobserveTaskResult, run_report};
use crate::provider;
use crate::{CasaValue, TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};
use casa_contracts::{ProviderProtocolDescriptor, TaskProviderContract};
use casa_simulation::simanalyze::{SimanalyzeRequest, simanalyze_with_controls};
use casa_simulation::{ExecutionControls, SessionResources};
use std::time::Instant;

/// simanalyze's native task protocol.
pub fn simanalyze_protocol_descriptor() -> ProviderProtocolDescriptor {
    provider::protocol("casa_simanalyze_task", 1)
}
/// simanalyze uses the shared simulation request, report and artifact shapes.
pub fn simanalyze_task_schema_bundle() -> TaskProviderContract {
    provider::one_shot::<SimobserveTaskRequest, SimobserveTaskResult>(
        simanalyze_protocol_descriptor(),
        &["simanalyze"],
    )
}
/// The simanalyze command-line and Python task host.
pub fn simanalyze_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "simanalyze",
        simanalyze_task_schema_bundle(),
        &["simanalyze"],
        run,
    )
    .expect("simanalyze contract")
}
pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let started = Instant::now();
    let resources = SessionResources::from_controls(&ExecutionControls::default())
        .map_err(|error| TaskFailure::execution(error.to_string()))?;
    let request = SimanalyzeRequest {
        workspace: Some(task.workspace().to_path_buf()),
        parameters: task.plain_values(),
        resources,
    };
    let payload = super::plot_payload(task);
    let cancel = super::cancellation(task);
    let (outcome, plots) = super::with_figures(payload.as_deref(), |sink| {
        simanalyze_with_controls(&request, sink, &cancel)
    })
    .map_err(|error| super::simulation_failure(&cancel, error))?;
    let products = casa_simulation::simobserve::SimobserveOutcome {
        stem: outcome.stem,
        directory: outcome.directory,
        products: outcome.products,
        warnings: outcome.warnings,
    };
    let report = run_report(
        SimobserveTaskParameters(request.parameters),
        products,
        plots,
        started,
    );
    TaskSuccess::new(CasaValue::None, &report)
}
