// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical MSv2 merge for inputs which cannot share an observation grid.
//! All edits, including the tool's donor HISTORY, go to private copies.

mod columns;
mod ephemeris;
mod input;

use std::collections::BTreeMap;
use std::path::Path;

use super::{ConcatReport, ConcatRequest, invalid};
use crate::tool_concatenate::{
    PhysicalConcatenation, TestConcatenation, publication::append_physical,
};
use crate::transform::task_history::append_history_messages;
use casa_ms::observation_io::creation::{
    CreationInput, Msv2InputMapping, Replacement, Stage, write_msv2_ancillary,
};
use casa_ms::{MeasurementSetTimeRange, held_subtable_reader};
use casa_observation::{MergeTolerance, ObservationError};
use casa_tables::{Table, TableOptions, TableWriteLock, publication::copy_locked_table_tree};
use input::Source;

pub(super) use input::required;

fn storage(error: impl std::error::Error + Send + Sync + 'static) -> ObservationError {
    ObservationError::Storage(Box::new(error))
}

pub(super) fn time_range(path: &Path) -> Result<MeasurementSetTimeRange, ObservationError> {
    let main = held_subtable_reader(path).map_err(storage)?;
    casa_ms::MeasurementSet::with_open_main(main, path.to_owned(), &Default::default())
        .and_then(|ms| ms.probe_time_range())
        .map_err(storage)
}

pub(super) fn write(
    request: &ConcatRequest,
    inputs: &[CreationInput],
    tolerance: MergeTolerance,
) -> Result<ConcatReport, ObservationError> {
    let output = &request.concatvis;
    let replacement = output
        .exists()
        .then(|| Replacement::hold(output))
        .transpose()?;
    let stage = Stage::reserve(output, "concat")?;
    let result = build(stage.path(), request, inputs, tolerance).and_then(|mut report| {
        if let Some(old) = replacement {
            if let Some(leftover) = old.publish(stage.path())? {
                report.notices.push(format!(
                    "previous output retained at {}",
                    leftover.display()
                ));
            }
        } else {
            stage.publish_new(output)?;
        }
        Ok(report)
    });
    if result.is_ok() {
        stage.release();
    } else {
        stage.remove();
    }
    result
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
    let mut mappings = Vec::with_capacity(sources.len());
    mappings.push(first.identity()?);
    let mut prepared_donors = Vec::new();
    let scratch_and_dest = || -> Result<(), ObservationError> {
        copy_locked_table_tree(first.path(), destination).map_err(storage)?;
        columns::invalidate_sort(destination)?;
        columns::complete(destination, scratch)?;
        columns::scale(destination, first.input.weight_scale as f32)
    };
    if sources.len() >= 2 {
        // Double-buffer staging: prepare donor[1] while destination is copied
        // and normalized, keeping at most one extra private donor tree on disk.
        let next_path = sources[1].path();
        let (dest_result, first_donor) = std::thread::scope(|scope| {
            let donor_handle = scope.spawn(move || prepare_donor(parent, next_path, scratch));
            let dest_result = scratch_and_dest();
            let first_donor = donor_handle
                .join()
                .map_err(|_| invalid("physical concat donor staging thread panicked"))?;
            Ok::<_, ObservationError>((dest_result, first_donor))
        })?;
        dest_result?;
        prepared_donors.push(first_donor?);
    } else {
        scratch_and_dest()?;
    }
    ephemeris::combine(destination, &sources, &request.forcesingleephemfield)?;
    for idx in 1..sources.len() {
        let (_private, donor) = prepared_donors.pop().expect("prefetched donor");
        let source = &sources[idx];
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
        let (map_result, next_donor) = if let Some(next_source) = sources.get(idx + 1) {
            let next_path = next_source.path();
            std::thread::scope(|scope| {
                let donor_handle = scope.spawn(move || prepare_donor(parent, next_path, scratch));
                let map_result =
                    append_physical(destination, &donor, &settings, &mut BTreeMap::new())
                        .map_err(storage);
                let next_donor = donor_handle
                    .join()
                    .map_err(|_| invalid("physical concat donor staging thread panicked"))?;
                Ok::<_, ObservationError>((map_result, Some(next_donor)))
            })?
        } else {
            (
                append_physical(destination, &donor, &settings, &mut BTreeMap::new())
                    .map_err(storage),
                None,
            )
        };
        let map = map_result?;
        if let Some(next_donor) = next_donor {
            prepared_donors.push(next_donor?);
        }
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
    let rows = sources.iter().map(|s| s.main.row_count()).sum::<usize>();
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

fn prepare_donor(
    parent: &Path,
    source_path: &Path,
    scratch: [bool; 2],
) -> Result<(tempfile::TempDir, std::path::PathBuf), ObservationError> {
    let private = tempfile::tempdir_in(parent).map_err(storage)?;
    let donor = private.path().join("donor.ms");
    copy_locked_table_tree(source_path, &donor).map_err(storage)?;
    columns::complete(&donor, scratch)?;
    Ok((private, donor))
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
