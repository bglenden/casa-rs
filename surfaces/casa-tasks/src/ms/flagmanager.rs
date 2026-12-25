// SPDX-License-Identifier: LGPL-3.0-or-later
//! `flagmanager` - native CASA-style flag-version management, on the shared
//! task front end.

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};
use casa_contracts::CasaValue;
use casa_flagging::{
    FlagMerge, FlaggingError, delete_flag_version, flag_version_ms_path, initialize_flag_versions,
    list_flag_versions, rename_flag_version, rename_flag_version_for_task, restore_flag_version,
    save_disk_flag_version,
};
use casa_ms::MeasurementSet;

use super::casa_return::flagmanager_list_record;
use super::task_contract::{
    FlagManagerMutationResult, FlagManagerTaskRequest, FlagManagerTaskResult,
    flagmanager_task_schema_bundle,
};

/// Build the `flagmanager` CLI and schema-backed task front end.
pub fn task_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "flagmanager",
        flagmanager_task_schema_bundle(),
        &["flagmanager"],
        run,
    )
    .expect("the flagmanager contract carries its surface")
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.path("vis")?;
    let request = FlagManagerTaskRequest {
        vis: vis.clone(),
        mode: task.required_text("mode")?.to_ascii_lowercase(),
        versionname: task.text("versionname")?.filter(|name| !name.is_empty()),
        oldname: task.text("oldname")?.filter(|name| !name.is_empty()),
        comment: task.text("comment")?,
        merge: parse_merge(&task.required_text("merge")?)?,
    };
    let result = execute(request)?;
    // CASA's `list` returns the versions; the other modes return None.
    let value = match &result {
        FlagManagerTaskResult::Versions(versions) => flagmanager_list_record(versions, &vis),
        FlagManagerTaskResult::Mutation(_) => CasaValue::None,
    };
    TaskSuccess::pretty_report(value, &result)
}

fn parse_merge(text: &str) -> Result<FlagMerge, TaskFailure> {
    match text.to_ascii_lowercase().as_str() {
        "replace" => Ok(FlagMerge::Replace),
        "or" => Ok(FlagMerge::Or),
        "and" => Ok(FlagMerge::And),
        _ => Err(TaskFailure::validation(format!(
            "parameter \"merge\" must be replace, or or and, found {text:?}"
        ))
        .at("merge")),
    }
}

fn execute(request: FlagManagerTaskRequest) -> Result<FlagManagerTaskResult, TaskFailure> {
    if casa_ms::observation_io::is_msv4_store(&request.vis) {
        #[cfg(unix)]
        return execute_msv4(request);
        #[cfg(not(unix))]
        return Err(TaskFailure::validation("MSv4 flag versions require a Unix host").at("vis"));
    }
    let failed = |error: casa_flagging::FlaggingError| TaskFailure::execution(error.to_string());
    let require_version = |message| {
        request
            .versionname
            .clone()
            .ok_or_else(|| TaskFailure::validation(message).at("versionname"))
    };
    let vis = if request.mode == "rename" {
        request.vis.clone()
    } else {
        flag_version_ms_path(&request.vis)
    };
    let mut ms =
        MeasurementSet::open(vis).map_err(|error| TaskFailure::execution(error.to_string()))?;
    match request.mode.as_str() {
        "list" => {
            initialize_flag_versions(&ms).map_err(failed)?;
            Ok(FlagManagerTaskResult::Versions(
                list_flag_versions(&ms).map_err(failed)?,
            ))
        }
        "save" => {
            let name = require_version("Illegal empty versionname: ''")?;
            let comment = request.comment.as_deref().unwrap_or("");
            keep_existing_version(&ms, &name)?;
            save_disk_flag_version(&ms, &name, comment, request.merge).map_err(failed)?;
            mutation("save", Some(name), None)
        }
        "restore" => {
            let name = require_version("Illegal versionname: ''")?;
            initialize_flag_versions(&ms).map_err(failed)?;
            if !list_flag_versions(&ms)
                .map_err(failed)?
                .iter()
                .skip(1)
                .any(|entry| entry.name == name)
            {
                return Err(failed(casa_flagging::FlaggingError::MissingFlagVersion {
                    version: name,
                })
                .at("versionname"));
            }
            restore_flag_version(&mut ms, &name, request.merge).map_err(|error| match error {
                casa_flagging::FlaggingError::MissingFlagVersion { .. } => {
                    failed(error).at("versionname")
                }
                error => failed(error),
            })?;
            mutation("restore", Some(name), None)
        }
        "delete" => {
            let name = require_version("Illegal versionname: ''")?;
            delete_flag_version(&ms, &name).map_err(failed)?;
            mutation("delete", Some(name), None)
        }
        "rename" => {
            let name = request.versionname.ok_or_else(|| {
                TaskFailure::validation("Illegal versionname: ''").at("versionname")
            })?;
            let old = request
                .oldname
                .ok_or_else(|| TaskFailure::validation("Illegal oldname: ''").at("oldname"))?;
            let comment = request.comment.as_deref().unwrap_or("");
            rename_flag_version_for_task(&ms, &old, &name, comment).map_err(
                |error| match error {
                    FlaggingError::FlagVersionRenameArgument { parameter, message } => {
                        TaskFailure::validation(message).at(parameter)
                    }
                    error => failed(error),
                },
            )?;
            mutation("rename", Some(name), Some(old))
        }
        other => Err(TaskFailure::validation(format!(
            "unsupported flagmanager mode {other:?}; expected list, save, restore, delete or rename"
        ))
        .at("mode")),
    }
}

#[cfg(unix)]
fn execute_msv4(request: FlagManagerTaskRequest) -> Result<FlagManagerTaskResult, TaskFailure> {
    let failed = |error: casa_ms::observation_io::ObservationError| {
        TaskFailure::execution(error.to_string())
    };
    let mut store = casa_ms::observation_io::Msv4FlagVersions::open(&request.vis)
        .map_err(|error| failed(error).at("vis"))?;
    if request.mode == "list" {
        return store
            .list()
            .map(FlagManagerTaskResult::Versions)
            .map_err(failed);
    }
    if !matches!(
        request.mode.as_str(),
        "save" | "restore" | "delete" | "rename"
    ) {
        return Err(TaskFailure::validation(format!(
            "unsupported flagmanager mode {:?}; expected list, save, restore, delete or rename",
            request.mode
        ))
        .at("mode"));
    }
    let name = request
        .versionname
        .ok_or_else(|| TaskFailure::validation("Illegal versionname: ''").at("versionname"))?;
    let comment = request.comment.as_deref().unwrap_or("");
    match request.mode.as_str() {
        "save" => {
            store
                .save(&name, comment)
                .map_err(|error| failed(error).at("versionname"))?;
        }
        "restore" => store
            .restore(&name, request.merge)
            .map_err(|error| failed(error).at("versionname"))?,
        "delete" => store
            .delete(&name)
            .map_err(|error| failed(error).at("versionname"))?,
        "rename" => {
            let old = request
                .oldname
                .as_deref()
                .ok_or_else(|| TaskFailure::validation("Illegal oldname: ''").at("oldname"))?;
            store.rename(old, &name, comment).map_err(failed)?;
        }
        _ => unreachable!("validated flag version mode"),
    }
    mutation(
        &request.mode,
        Some(name),
        request.oldname.filter(|_| request.mode == "rename"),
    )
}

fn mutation(
    mode: &str,
    versionname: Option<String>,
    oldname: Option<String>,
) -> Result<FlagManagerTaskResult, TaskFailure> {
    Ok(FlagManagerTaskResult::Mutation(FlagManagerMutationResult {
        mode: mode.to_owned(),
        versionname,
        oldname,
    }))
}

/// CASA's task keeps a version that a save would replace: it is renamed
/// `<name>.old.<seconds since 1970>` first, so the save adds a new version
/// and the old flags stay restorable (`task_flagmanager.py`). CASA writes
/// the new comment onto the renamed version; casa-rs keeps its own (see
/// `docs/CASA (C++) bugs.md`).
fn keep_existing_version(ms: &MeasurementSet, name: &str) -> Result<(), TaskFailure> {
    let failed = |error: casa_flagging::FlaggingError| TaskFailure::execution(error.to_string());
    // `main`, the working copy, is listed but is no saved version.
    let Some(existing) = list_flag_versions(ms)
        .map_err(failed)?
        .into_iter()
        .skip(1)
        .find(|version| version.name == name)
    else {
        return Ok(());
    };
    let kept = existing.retirement_name();
    tracing::warn!("Version name '{name}' already exist. Will rename it to {kept}");
    rename_flag_version(ms, name, &kept, &existing.comment).map_err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_bundle_embeds_flagmanager_parameter_contract() {
        let bundle = flagmanager_task_schema_bundle();
        assert_eq!(bundle.protocol.protocol_name, "casa_ms_flagmanager_task");
        assert_eq!(bundle.parameter_surfaces.len(), 1);
        assert_eq!(bundle.parameter_surfaces[0].surface.id(), "flagmanager");
        bundle.validate().expect("valid flagmanager provider");
    }
}
