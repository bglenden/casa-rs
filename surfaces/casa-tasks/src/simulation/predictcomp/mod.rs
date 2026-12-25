// SPDX-License-Identifier: LGPL-3.0-or-later
//! `predictcomp` task adapter and schema bundle.

use crate::provider;
use casa_contracts::TaskProviderContract;
use serde_json::Map;

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

mod task;
pub(crate) use task::run;

/// Return `predictcomp`'s task provider schema bundle.
pub fn predictcomp_task_schema_bundle() -> TaskProviderContract {
    provider::one_shot::<Map<String, serde_json::Value>, task::PredictcompReport>(
        provider::protocol("casa_predictcomp_task", 1),
        &["predictcomp"],
    )
}

/// The `predictcomp` command-line and Python task host.
pub fn predictcomp_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "predictcomp",
        predictcomp_task_schema_bundle(),
        &["predictcomp"],
        task::run,
    )
    .expect("the predictcomp contract carries its surface")
}
