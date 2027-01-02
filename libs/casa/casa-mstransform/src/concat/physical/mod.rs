// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical MSv2 merge for inputs which cannot share an observation grid.
//! Edits go to private copies; donors with complete scratch columns are read in place.

mod columns;
mod ephemeris;
mod input;

use std::collections::BTreeMap;
use std::path::Path;

use super::{ConcatReport, ConcatRequest, invalid};
use crate::tool_concatenate::{
    PhysicalConcatenation, TestConcatenation,
    publication::{append_physical, append_physical_readonly_donor},
};
use crate::transform::task_history::append_history_messages;
use casa_ms::observation_io::creation::{
    CreationInput, Loss, Msv2InputMapping, Replacement, Stage, write_msv2_ancillary,
};
use casa_ms::{MeasurementSetTimeRange, held_subtable_reader};
use casa_observation::{MergeTolerance, ObservationError};
use casa_tables::{Table, TableOptions, TableWriteLock, publication::copy_locked_table_tree};
use input::Source;

pub(super) use input::required;

pub(super) fn requires_physical_loss(loss: &Loss) -> bool {
    match loss {
        Loss::FlagCategories => true,
        Loss::Table(name) => {
            input::supported(name) && !matches!(name.as_str(), "HISTORY" | "SORTED_TABLE")
        }
        _ => false,
    }
}

fn storage(error: impl std::error::Error + Send + Sync + 'static) -> ObservationError {
    ObservationError::Storage(Box::new(error))
}

pub(super) fn time_range(path: &Path) -> Result<MeasurementSetTimeRange, ObservationError> {
    let main = held_subtable_reader(path).map_err(storage)?;
    casa_ms::MeasurementSet::with_open_main(main, path.to_owned(), &Default::default())
        .and_then(|ms| ms.probe_time_range())
        .map_err(storage)
}

#[cfg(unix)]
fn directory_inode(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path)
        .ok()
        .filter(|meta| meta.is_dir())
        .map(|meta| (meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn directory_inode(_path: &Path) -> Option<(u64, u64)> {
    None
}

fn stage_holds_displaced_foreign(path: &Path, expected_inode: Option<(u64, u64)>) -> bool {
    match (expected_inode, directory_inode(path)) {
        (Some(expected), Some(actual)) => actual != expected,
        _ => false,
    }
}

pub(super) fn write(
    request: &ConcatRequest,
    output: &Path,
    destination_exists: bool,
    inputs: &[CreationInput],
    tolerance: MergeTolerance,
) -> Result<ConcatReport, ObservationError> {
    let replacement = destination_exists
        .then(|| Replacement::hold(output))
        .transpose()?;
    let stage = Stage::reserve(output, "concat")?;
    let mut report = match build(stage.path(), request, inputs, tolerance) {
        Ok(report) => report,
        Err(err) => {
            stage.remove();
            return Err(err);
        }
    };
    let staged_inode = directory_inode(stage.path());
    if let Some(old) = replacement {
        match old.publish(stage.path()) {
            Ok(leftover) => {
                if let Some(leftover) = leftover {
                    report.notices.push(format!(
                        "previous output retained at {}",
                        leftover.display()
                    ));
                }
                stage.release();
                Ok(report)
            }
            Err(err) => {
                // Only remove the stage if it still holds our staged output (or was
                // already cleared). Preserve any foreign directory displaced during
                // a failed rollback (PublishOutcome::PreserveStage).
                if !stage_holds_displaced_foreign(stage.path(), staged_inode) {
                    stage.remove();
                }
                Err(err)
            }
        }
    } else {
        match stage.publish_new(output) {
            Ok(()) => {
                stage.release();
                Ok(report)
            }
            Err(err) => {
                stage.remove();
                Err(err)
            }
        }
    }
}

fn build(
    destination: &Path,
    request: &ConcatRequest,
    inputs: &[CreationInput],
    tolerance: MergeTolerance,
) -> Result<ConcatReport, ObservationError> {
    let parent = destination.parent().expect("reserved directory");
    let sources = inputs
        .iter()
        .map(Source::open)
        .collect::<Result<Vec<_>, _>>()?;
    let scratch = columns::validated_union(&sources)?;
    let first = &sources[0];
    copy_locked_table_tree(first.path(), destination).map_err(storage)?;
    columns::invalidate_sort(destination)?;
    columns::complete(destination, scratch)?;
    columns::scale(destination, first.input.weight_scale as f32)?;
    ephemeris::combine(destination, &sources, &request.forcesingleephemfield)?;
    let mut mappings = vec![first.identity()?];
    for source in &sources[1..] {
        let settings = PhysicalConcatenation {
            metadata: TestConcatenation {
                frequency_hz: tolerance.frequency_hz,
                direction_rad: tolerance.direction_rad,
                respect_name: request.respectname,
                frequency_text: "1Hz",
                direction_text: "1mas",
                attached_name: &request.concatvis,
                donor_name: &source.path().to_string_lossy(),
            },
            weight_scale: source.input.weight_scale as f32,
            // Stream POINTING with the ancillary tables after the IDs are known.
            handling: 2,
            output: None,
        };
        let map = if columns::missing_scratch(&source.main, scratch) {
            let private = tempfile::tempdir_in(parent).map_err(storage)?;
            let donor = private.path().join("donor.ms");
            copy_locked_table_tree(source.path(), &donor).map_err(storage)?;
            columns::complete(&donor, scratch)?;
            append_physical(destination, &donor, &settings, &mut BTreeMap::new())
                .map_err(storage)?
        } else {
            // Donor already has every required scratch column; append directly
            // under read locks without writing a full private donor copy.
            append_physical_readonly_donor(
                destination,
                source.path(),
                &settings,
                &mut BTreeMap::new(),
            )
            .map_err(storage)?
        };
        mappings.push(Msv2InputMapping::new(
            source.path(),
            &source.main,
            ids(map.antennas)?,
            ids(map.windows)?,
            ids(map.observations)?,
        ));
    }
    ancillary(destination, &mappings, request.copypointing)?;
    append_history_messages(
        destination,
        "concat",
        [serde_json::to_string(request).map_err(storage)?],
    )
    .map_err(storage)?;
    let written = Table::open(TableOptions::new(destination))
        .map_err(storage)?
        .row_count();
    let rows = sources
        .iter()
        .try_fold(0usize, |acc, s| acc.checked_add(s.main.row_count()))
        .ok_or_else(|| invalid("concat row count overflows usize"))?;
    if rows != written {
        return Err(invalid(format!(
            "concat wrote {written} rows, expected {rows}"
        )));
    }
    Ok(ConcatReport {
        concatvis: request.concatvis.clone(),
        inputs: inputs.iter().map(|i| i.path.clone()).collect(),
        rows,
        samples: rows,
        batches: sources.len(),
        notices: Vec::new(),
    })
}

fn ids(values: Vec<usize>) -> Result<Vec<i32>, ObservationError> {
    values
        .into_iter()
        .map(|value| i32::try_from(value).map_err(storage))
        .collect()
}

fn ancillary(
    destination: &Path,
    mappings: &[Msv2InputMapping<'_>],
    pointing: bool,
) -> Result<(), ObservationError> {
    let parent = destination.parent().expect("reserved directory");
    let tables = tempfile::tempdir_in(parent).map_err(storage)?;
    let old = tempfile::tempdir_in(parent).map_err(storage)?;
    let mut lock = TableWriteLock::acquire_to_reread(destination, 1).map_err(storage)?;
    let mut main = Table::open(TableOptions::new(destination)).map_err(storage)?;
    write_msv2_ancillary(main.keywords_mut(), tables.path(), mappings, pointing)?;
    // Remove stale legacy separated ASDM directories (and any managed ASDM
    // directories no longer referenced by MAIN) copied from the first input.
    for entry in destination.read_dir().map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if (casa_ms::observation_io::creation::is_asdm_managed_table(name_str)
            || name_str.starts_with("CASA_RS_INPUT_"))
            && main.keywords().get(name_str).is_none()
        {
            std::fs::rename(entry.path(), old.path().join(&name)).map_err(storage)?;
        }
    }
    for entry in tables.path().read_dir().map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let target = destination.join(entry.file_name());
        if target.exists() {
            std::fs::rename(&target, old.path().join(entry.file_name())).map_err(storage)?;
        }
        std::fs::rename(entry.path(), target).map_err(storage)?;
    }
    main.save_keywords_atomically(destination)
        .map_err(storage)?;
    lock.record_write();
    lock.release().map_err(storage)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn stage_holds_displaced_foreign_distinguishes_same_vs_replaced_directory() {
        let root = tempfile::tempdir().unwrap();
        let staged = root.path().join("staged.ms");
        let foreign = root.path().join("foreign.ms");
        std::fs::create_dir(&staged).unwrap();
        std::fs::create_dir(&foreign).unwrap();

        let original_inode = directory_inode(&staged);
        assert!(original_inode.is_some());
        assert!(!stage_holds_displaced_foreign(&staged, original_inode));

        std::fs::remove_dir(&staged).unwrap();
        assert!(!stage_holds_displaced_foreign(&staged, original_inode));

        std::fs::rename(&foreign, &staged).unwrap();
        assert!(stage_holds_displaced_foreign(&staged, original_inode));
    }
}
