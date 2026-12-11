// SPDX-License-Identifier: LGPL-3.0-or-later
//! The native Multi-MS applycal worker accepts every member together.

use super::*;
use casa_calibration::apply::{
    ApplyExecutionError, ApplyPartitionScratch, ApplyTableSnapshot, PreparedApplyPartition,
};
#[cfg(feature = "solve-test-hooks")]
use casa_calibration::solve_test_hooks::{Checkpoint, observe};
use casa_core::cancellation::Cancellation;
use casa_tables::{TablePartNames, TableWriteLock};
use std::collections::BTreeMap;

struct Member {
    session: ParameterSession,
    prepared: Result<PreparedApplyPartition, String>,
}

pub(super) fn execute(
    task: &TaskInvocation<'_>,
    request: &ExecuteApplyTaskRequest,
    cancellation: &Cancellation,
) -> Result<Option<ApplyMultiMsReport>, TaskFailure> {
    let path = &request.measurement_set;
    if !is_multi_ms(path) {
        return Ok(None);
    }
    check(cancellation)?;
    let root = canonical(path)?;
    let aggregate = ApplyTableSnapshot::capture(&root).map_err(failure)?;
    let parts = read_partitions(path)?;
    let physical = parts
        .iter()
        .map(|part| canonical(part))
        .collect::<Result<Vec<_>, _>>()?;
    let mut snapshots = BTreeMap::from([(root.clone(), aggregate)]);
    for member in &physical {
        check(cancellation)?;
        let snapshot = ApplyTableSnapshot::capture(member).map_err(failure)?;
        let layout = Table::immediate_part_names(member, member)
            .map_err(|error| TaskFailure::execution(error.to_string()))?;
        if snapshots.contains_key(member) || !matches!(layout, TablePartNames::Plain(_)) {
            return Err(TaskFailure::execution(format!(
                "Multi-MS applycal requires distinct physical partitions: {}",
                member.display()
            )));
        }
        snapshots.insert(member.clone(), snapshot);
    }

    let members = prepare(task, request, &parts, &physical, cancellation)?;
    #[cfg(feature = "solve-test-hooks")]
    observe(Checkpoint::MmsBeforeCommit);
    let locks = snapshots
        .into_iter()
        .map(|(path, snapshot)| {
            let lock = snapshot.lock(&path, cancellation).map_err(failure)?;
            Ok((path, lock))
        })
        .collect::<Result<BTreeMap<_, _>, TaskFailure>>()?;
    for (alias, physical) in std::iter::once((path, &root)).chain(parts.iter().zip(&physical)) {
        let current = canonical(alias)?;
        if &current != physical || !locks[physical].matches_table_path(&current) {
            return Err(TaskFailure::execution(format!(
                "Multi-MS table path changed during applycal calculation: {}",
                alias.display()
            )));
        }
    }
    // Accept the aggregate before the first durable action. Once accepted,
    // all members and successful per-member HISTORY finish even after SIGINT.
    check(cancellation)?;
    let backup = save_backup(request, &physical)?;
    let reports = publish(task, parts, physical, members, locks);
    Ok(Some(ApplyMultiMsReport {
        measurement_set: path.clone(),
        flag_backup_version: backup,
        partitions: reports,
    }))
}

fn prepare(
    task: &TaskInvocation<'_>,
    request: &ExecuteApplyTaskRequest,
    parts: &[PathBuf],
    physical: &[PathBuf],
    cancellation: &Cancellation,
) -> Result<Vec<Member>, TaskFailure> {
    let mut scratch =
        ApplyPartitionScratch::from_system_memory(std::env::temp_dir()).map_err(failure)?;
    let base = partition_session(
        task,
        request.flagbackup && request.apply_mode.writes_flags(),
    )?;
    let mut members = Vec::with_capacity(parts.len());
    for (part, path) in parts.iter().zip(physical) {
        check(cancellation)?;
        #[cfg(feature = "solve-test-hooks")]
        observe(Checkpoint::MmsPartitionStarted(members.len()));
        let mut session = base.clone();
        set_partition(&mut session, part)?;
        let prepared = match partition_request(&task.with_session(&session)) {
            Ok(member) => match member.prepare_partition(path, &mut scratch, cancellation) {
                Ok(prepared) => Ok(prepared),
                Err(error) => match *error {
                    error @ (ApplyExecutionError::OpenMeasurementSet { .. }
                    | ApplyExecutionError::StageSelectedRows(_)
                    | ApplyExecutionError::Interrupted) => return Err(failure(error)),
                    error => Err(error.to_string()),
                },
            },
            Err(error) => Err(error),
        };
        #[cfg(feature = "solve-test-hooks")]
        observe(Checkpoint::MmsPartitionPrepared(members.len()));
        members.push(Member { session, prepared });
    }
    Ok(members)
}

fn publish(
    task: &TaskInvocation<'_>,
    parts: Vec<PathBuf>,
    physical: Vec<PathBuf>,
    members: Vec<Member>,
    mut locks: BTreeMap<PathBuf, TableWriteLock>,
) -> Vec<ApplyPartitionReport> {
    let reports: Vec<_> = parts
        .into_iter()
        .zip(physical)
        .zip(members)
        .map(|((part, path), member)| {
            let lock = locks.get_mut(&path).expect("accepted partition lock");
            let result = member
                .prepared
                .and_then(|prepared| prepared.publish(lock).map_err(|error| error.to_string()));
            (part, path, result, member.session)
        })
        .collect();
    // Release MAIN before HISTORY, which is a separately locked subtable.
    let reports: Vec<_> = reports
        .into_iter()
        .map(|(part, path, result, session)| {
            let released = locks
                .remove(&path)
                .expect("accepted partition lock")
                .release()
                .map_err(|error| error.to_string());
            (
                partition_report(part, result.and_then(|report| released.map(|()| report))),
                path,
                session,
            )
        })
        .collect();
    drop(locks);
    #[cfg(feature = "solve-test-hooks")]
    observe(Checkpoint::MmsMainCommitted);
    reports
        .into_iter()
        .map(|(report, physical, session)| {
            if report.result.is_ok() {
                super::super::history::record_applycal(&task.with_session(&session), &physical);
            }
            report
        })
        .collect()
}

fn canonical(path: &Path) -> Result<PathBuf, TaskFailure> {
    path.canonicalize().map_err(|error| {
        TaskFailure::execution(format!("open Multi-MS table {}: {error}", path.display()))
    })
}

fn check(cancellation: &Cancellation) -> Result<(), TaskFailure> {
    if cancellation.is_cancelled() {
        return Err(TaskFailure::interrupted("applycal interrupted"));
    }
    Ok(())
}

fn failure(error: ApplyExecutionError) -> TaskFailure {
    match error {
        ApplyExecutionError::Interrupted => TaskFailure::interrupted("applycal interrupted"),
        error => TaskFailure::execution(error.to_string()),
    }
}
