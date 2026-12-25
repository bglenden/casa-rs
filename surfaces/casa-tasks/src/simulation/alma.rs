// SPDX-License-Identifier: LGPL-3.0-or-later
//! Host projection for the native simalma application.
use super::{SimobserveTaskParameters, SimobserveTaskRequest, SimobserveTaskResult, run_report};
use crate::provider;
use crate::{CasaValue, TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};
use casa_contracts::{ProviderProtocolDescriptor, TaskProviderContract};
use casa_simulation::simalma::{SimalmaRequest, simalma_with_controls};
use casa_simulation::{ExecutionControls, SessionResources, SimulatorOptions};
use std::time::Instant;

/// simalma's native task protocol.
pub fn simalma_protocol_descriptor() -> ProviderProtocolDescriptor {
    provider::protocol("casa_simalma_task", 1)
}
/// simalma uses the shared simulation request, report and artifact shapes.
pub fn simalma_task_schema_bundle() -> TaskProviderContract {
    provider::one_shot::<SimobserveTaskRequest, SimobserveTaskResult>(
        simalma_protocol_descriptor(),
        &["simalma"],
    )
}
/// The simalma command-line and Python task host.
pub fn simalma_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "simalma",
        simalma_task_schema_bundle(),
        &["simalma"],
        run,
    )
    .expect("simalma contract")
}
pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let started = Instant::now();
    let parameters = task.plain_values();
    let resources = SessionResources::from_controls(&ExecutionControls::default())
        .map_err(|error| TaskFailure::execution(error.to_string()))?;
    let mut execution_parameters = parameters.clone();
    task.resolve_file_values(&mut execution_parameters, &["skymodel", "complist"]);
    let request = SimalmaRequest {
        workspace: task.workspace().to_path_buf(),
        parameters: execution_parameters,
        options: SimulatorOptions::from_system(resources)
            .map_err(|error| TaskFailure::execution(error.to_string()))?,
        data_roots: super::data_roots().map_err(TaskFailure::execution)?,
    };
    let payload = super::plot_payload(task);
    let cancel = super::cancellation(task);
    let (outcome, plots) = super::with_figures(payload.as_deref(), |sink| {
        simalma_with_controls(&request, sink, &cancel)
    })
    .map_err(|error| super::simulation_failure(&cancel, error))?;
    let report = run_report(
        SimobserveTaskParameters(parameters),
        outcome,
        plots,
        started,
    );
    TaskSuccess::new(CasaValue::None, &report)
}
