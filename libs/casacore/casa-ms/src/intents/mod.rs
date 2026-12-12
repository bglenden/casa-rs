// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation intent assignment (`defintent`) on MeasurementSet v2 tables.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_tables::publication::{copy_locked_table_tree, rename_without_replacing};
use casa_tables::{TableOptions, TableWriteLock};

use crate::selection::columns::load_i32_column;
use crate::selection::{RowGrammar, resolve_row_indices_with_grammar};
use crate::write_session::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
    MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
    MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
    MeasurementSetWriteSession,
};
use crate::{
    MeasurementSet, MsError, MsReadPlan, MsResult, MsSelection, MsSelectionIoBudget, SubtableId,
};

const UNSPECIFIED_INTENT: &str = "UNSPECIFIED(DEFINTENT)";

/// How `defintent` applies a requested intent string to selected MAIN rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefintentMode {
    /// Replace the state assignment of selected rows with `intent` (reusing
    /// an existing matching `STATE.OBS_MODE` row when present).
    Set,
    /// Append `,intent` to each selected row's existing `STATE.OBS_MODE`,
    /// reusing any matching `STATE.OBS_MODE` row.
    Append,
}

/// Request parameters for [`apply_defintent`].
#[derive(Debug, Clone)]
pub struct DefintentRequest {
    /// Source MeasurementSet path.
    pub vis: PathBuf,
    /// Destination MeasurementSet path. May equal `vis` for an in-place edit.
    pub outputvis: PathBuf,
    /// Intent label to set or append.
    pub intent: String,
    /// Replacement vs append behavior.
    pub mode: DefintentMode,
    /// Optional CASA scan selection expression.
    pub scan: Option<String>,
    /// Optional CASA field selection expression.
    pub field: Option<String>,
    /// Optional CASA observation ID selection expression.
    pub obsid: Option<String>,
}

/// Summary of a completed [`apply_defintent`] operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefintentReport {
    /// Number of MAIN rows matching the selection criteria.
    pub matched_rows: usize,
    /// Total rows in the resulting `STATE` subtable.
    pub state_rows: usize,
}

/// Apply `defintent` to a MeasurementSet, either editing `vis` in place (when
/// `outputvis == vis`) or writing a new MeasurementSet atomically to `outputvis`.
///
/// # Errors
/// Returns an error if `vis` or `intent` is empty, `outputvis` is empty or
/// already exists (when distinct from `vis`), the selection fails, or updating
/// `STATE`/`MAIN` fails.
pub fn apply_defintent(request: &DefintentRequest) -> MsResult<DefintentReport> {
    if request.vis.as_os_str().is_empty() || !request.vis.is_dir() {
        return Err(MsError::InvalidInput(format!(
            "vis must name an existing MeasurementSet directory: {}",
            request.vis.display()
        )));
    }
    if request.intent.is_empty() {
        return Err(MsError::InvalidInput(
            "intent must be non-empty".to_string(),
        ));
    }
    if request.outputvis.as_os_str().is_empty() {
        return Err(MsError::InvalidInput(
            "outputvis must be specified".to_string(),
        ));
    }

    let in_place = same_path(&request.vis, &request.outputvis)?;
    if in_place {
        return mutate_ms_defintent(&request.outputvis, request);
    }

    if request.outputvis.try_exists().map_err(io_err)? {
        return Err(MsError::InvalidInput(format!(
            "outputvis already exists: {}",
            request.outputvis.display()
        )));
    }

    let parent = request
        .outputvis
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let staging_dir = tempfile::tempdir_in(parent).map_err(io_err)?;
    let staged_ms = staging_dir.path().join("defintent.ms");
    copy_locked_table_tree(&request.vis, &staged_ms).map_err(io_err)?;
    let report = mutate_ms_defintent(&staged_ms, request)?;
    rename_without_replacing(&staged_ms, &request.outputvis).map_err(io_err)?;
    Ok(report)
}

fn same_path(left: &Path, right: &Path) -> MsResult<bool> {
    if left == right {
        return Ok(true);
    }
    match (left.canonicalize(), right.canonicalize()) {
        (Ok(a), Ok(b)) => Ok(a == b),
        _ => Ok(false),
    }
}

fn mutate_ms_defintent(ms_path: &Path, request: &DefintentRequest) -> MsResult<DefintentReport> {
    let mut main_lock = TableWriteLock::acquire_to_reread(ms_path, 0)?;
    let result = mutate_ms_defintent_under_lock(ms_path, request, &mut main_lock);
    let released = main_lock.release();
    let report = result?;
    released?;
    Ok(report)
}

fn mutate_ms_defintent_under_lock(
    ms_path: &Path,
    request: &DefintentRequest,
    main_lock: &mut TableWriteLock,
) -> MsResult<DefintentReport> {
    let mut ms = MeasurementSet::open_under_write_lock(ms_path, main_lock)?;
    let total_rows = ms.row_count();
    let selected_rows = resolve_selected_rows(&ms, request, total_rows)?;
    let matched_rows = selected_rows.len();

    let state_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::State)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("STATE".into()))?;

    let state_rows = match request.mode {
        DefintentMode::Set => apply_set_mode(
            &mut ms,
            main_lock,
            &state_path,
            &request.intent,
            &selected_rows,
        )?,
        DefintentMode::Append => apply_append_mode(
            &mut ms,
            main_lock,
            &state_path,
            &request.intent,
            &selected_rows,
        )?,
    };

    Ok(DefintentReport {
        matched_rows,
        state_rows,
    })
}

fn resolve_selected_rows(
    ms: &MeasurementSet,
    request: &DefintentRequest,
    total_rows: usize,
) -> MsResult<Vec<usize>> {
    let scan = request.scan.as_deref().filter(|s| !s.is_empty());
    let field = request.field.as_deref().filter(|s| !s.is_empty());
    let obsid = request.obsid.as_deref().filter(|s| !s.is_empty());
    if scan.is_none() && field.is_none() && obsid.is_none() {
        return Ok((0..total_rows).collect());
    }
    let selection = MsSelection {
        scan: scan.map(ToOwned::to_owned),
        field: field.map(ToOwned::to_owned),
        observation: obsid.map(ToOwned::to_owned),
        ..MsSelection::default()
    };
    resolve_row_indices_with_grammar(ms, &selection, RowGrammar::Transform)
}

fn read_state_obs_modes(table: &casa_tables::Table) -> MsResult<Vec<String>> {
    let count = table.row_count();
    let mut modes = Vec::with_capacity(count);
    for row in 0..count {
        let mode = match table.cell_accessor(row, "OBS_MODE")?.scalar()? {
            ScalarValue::String(s) => s.clone(),
            other => {
                return Err(MsError::ColumnTypeMismatch {
                    column: "OBS_MODE".into(),
                    table: "STATE".into(),
                    expected: "String".into(),
                    found: format!("{:?}", other.primitive_type()),
                });
            }
        };
        modes.push(mode);
    }
    Ok(modes)
}

fn state_row_record(
    template: Option<&casa_tables::Table>,
    template_row: Option<usize>,
    obs_mode: &str,
) -> MsResult<RecordValue> {
    let (sig, reference, cal, load, sub_scan, flag_row) = if let (Some(table), Some(row)) =
        (template, template_row)
        && row < table.row_count()
    {
        let sig = matches!(
            table.cell_accessor(row, "SIG")?.scalar()?,
            ScalarValue::Bool(true)
        );
        let reference = matches!(
            table.cell_accessor(row, "REF")?.scalar()?,
            ScalarValue::Bool(true)
        );
        let cal = match table.cell_accessor(row, "CAL")?.scalar()? {
            ScalarValue::Float64(v) => *v,
            _ => 0.0,
        };
        let load = match table.cell_accessor(row, "LOAD")?.scalar()? {
            ScalarValue::Float64(v) => *v,
            _ => 0.0,
        };
        let sub_scan = match table.cell_accessor(row, "SUB_SCAN")?.scalar()? {
            ScalarValue::Int32(v) => *v,
            _ => 0,
        };
        let flag_row = matches!(
            table.cell_accessor(row, "FLAG_ROW")?.scalar()?,
            ScalarValue::Bool(true)
        );
        (sig, reference, cal, load, sub_scan, flag_row)
    } else {
        (false, false, 0.0, 0.0, 0, false)
    };
    Ok(RecordValue::new(vec![
        RecordField::new("CAL", Value::Scalar(ScalarValue::Float64(cal))),
        RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(flag_row))),
        RecordField::new("LOAD", Value::Scalar(ScalarValue::Float64(load))),
        RecordField::new(
            "OBS_MODE",
            Value::Scalar(ScalarValue::String(obs_mode.to_owned())),
        ),
        RecordField::new("REF", Value::Scalar(ScalarValue::Bool(reference))),
        RecordField::new("SIG", Value::Scalar(ScalarValue::Bool(sig))),
        RecordField::new("SUB_SCAN", Value::Scalar(ScalarValue::Int32(sub_scan))),
    ]))
}

fn apply_set_mode(
    ms: &mut MeasurementSet,
    main_lock: &mut TableWriteLock,
    state_path: &Path,
    intent: &str,
    selected_rows: &[usize],
) -> MsResult<usize> {
    let mut state_lock = TableWriteLock::acquire_to_reread(state_path, 0)?;
    let mut state_table = state_lock.open_table(TableOptions::new(state_path))?;
    let modes = read_state_obs_modes(&state_table)?;
    let (target_state_id, total_states) =
        if let Some(pos) = modes.iter().rposition(|existing| existing == intent) {
            (pos as i32, modes.len())
        } else {
            let mut rows_to_add = Vec::new();
            if modes.is_empty() {
                rows_to_add.push(state_row_record(None, None, UNSPECIFIED_INTENT)?);
            }
            rows_to_add.push(state_row_record(None, None, intent)?);
            let new_id = modes.len() + rows_to_add.len() - 1;
            let total = modes.len() + rows_to_add.len();
            for row in rows_to_add {
                state_table.add_row(row)?;
            }
            state_lock.record_write();
            state_table
                .prepare_write()
                .using_write_lock(Some(&state_lock))
                .save(crate::ms::measurement_set_table_options(state_path))?;
            (new_id as i32, total)
        };
    state_lock.release()?;

    if !selected_rows.is_empty() {
        update_main_state_ids(ms, main_lock, selected_rows, |_old| target_state_id)?;
    }
    Ok(total_states)
}

fn apply_append_mode(
    ms: &mut MeasurementSet,
    main_lock: &mut TableWriteLock,
    state_path: &Path,
    intent: &str,
    selected_rows: &[usize],
) -> MsResult<usize> {
    if selected_rows.is_empty() {
        return Ok(ms.state()?.row_count());
    }

    let distinct_old = collect_distinct_state_ids(ms, selected_rows)?;
    let mut state_lock = TableWriteLock::acquire_to_reread(state_path, 0)?;
    let mut state_table = state_lock.open_table(TableOptions::new(state_path))?;
    let mut modes = read_state_obs_modes(&state_table)?;
    let mut id_map = BTreeMap::<i32, i32>::new();
    let mut added_any = false;

    for old_id in distinct_old {
        let old_row = usize::try_from(old_id).ok().filter(|&r| r < modes.len());
        let new_intent = match old_row {
            Some(row) if modes[row] != UNSPECIFIED_INTENT && !modes[row].is_empty() => {
                format!("{},{intent}", modes[row])
            }
            _ => intent.to_owned(),
        };
        if let Some(pos) = modes.iter().rposition(|existing| existing == &new_intent) {
            id_map.insert(old_id, pos as i32);
        } else {
            if modes.is_empty() {
                state_table.add_row(state_row_record(None, None, UNSPECIFIED_INTENT)?)?;
                modes.push(UNSPECIFIED_INTENT.to_owned());
            }
            let record = state_row_record(Some(&state_table), old_row, &new_intent)?;
            let new_id = modes.len() as i32;
            state_table.add_row(record)?;
            modes.push(new_intent);
            id_map.insert(old_id, new_id);
            added_any = true;
        }
    }

    let total_states = modes.len();
    if added_any {
        state_lock.record_write();
        state_table
            .prepare_write()
            .using_write_lock(Some(&state_lock))
            .save(crate::ms::measurement_set_table_options(state_path))?;
    }
    state_lock.release()?;

    update_main_state_ids(ms, main_lock, selected_rows, |old| {
        id_map.get(&old).copied().unwrap_or(old)
    })?;
    Ok(total_states)
}

fn collect_distinct_state_ids(
    ms: &MeasurementSet,
    selected_rows: &[usize],
) -> MsResult<BTreeSet<i32>> {
    let plan = MsSelectionIoBudget::from_system_memory(1, size_of::<i32>(), None)
        .and_then(|budget| MsReadPlan::new(selected_rows.len(), budget))
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let block = plan.rows_per_block.clamp(1, 32_768);
    let mut ids = BTreeSet::new();
    for chunk in selected_rows.chunks(block) {
        let states = load_i32_column(ms.main_table(), "STATE_ID", chunk)?;
        ids.extend(states);
    }
    Ok(ids)
}

fn update_main_state_ids(
    ms: &mut MeasurementSet,
    main_lock: &mut TableWriteLock,
    selected_rows: &[usize],
    map_state: impl Fn(i32) -> i32,
) -> MsResult<()> {
    let plan = MsSelectionIoBudget::from_system_memory(1, size_of::<i32>(), None)
        .and_then(|budget| MsReadPlan::new(selected_rows.len(), budget))
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let block = plan.rows_per_block.clamp(1, 32_768);
    for chunk in selected_rows.chunks(block) {
        let current = load_i32_column(ms.main_table(), "STATE_ID", chunk)?;
        let updated: Vec<ScalarValue> = current
            .into_iter()
            .map(|old| ScalarValue::Int32(map_state(old)))
            .collect();
        let row_vec = chunk.to_vec();
        let write_plan = MeasurementSetWritePlan::selected_row_mutation(
            row_vec.clone(),
            vec![MeasurementSetWriteColumnPlan {
                name: "STATE_ID".to_string(),
                bytes_per_row: size_of::<i32>(),
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources::from_system_memory(1)
                .map_err(|error| MsError::InvalidInput(error.to_string()))?,
        )
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        MeasurementSetWriteSession::mutate_selected_rows_with_lock(
            ms,
            write_plan,
            main_lock,
            |session, measurement_set| {
                session.write_mutation_batch(
                    measurement_set,
                    MeasurementSetMutationBatch {
                        row_indices: row_vec,
                        columns: vec![MeasurementSetMutationColumnBatch {
                            name: "STATE_ID".to_string(),
                            values: MeasurementSetMutationColumnValues::Scalars(updated),
                        }],
                    },
                )
            },
        )
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    }
    Ok(())
}

fn io_err(error: std::io::Error) -> MsError {
    MsError::InvalidInput(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_small_ms(dir: &Path) -> PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mssel_test_small.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(dir)
        .unwrap();
        dir.join("mssel_test_small.ms")
    }

    #[test]
    fn defintent_set_append_and_multi_append_match_casa_behavior() {
        let tmp = tempfile::tempdir().unwrap();
        let vis = extract_small_ms(tmp.path());
        let out1 = tmp.path().join("out1.ms");
        let out2 = tmp.path().join("out2.ms");

        // Append on field 0 creates a new STATE row with ",testintent"
        let r1 = apply_defintent(&DefintentRequest {
            vis: vis.clone(),
            outputvis: out1.clone(),
            intent: "testintent".into(),
            mode: DefintentMode::Append,
            scan: None,
            field: Some("0".into()),
            obsid: None,
        })
        .unwrap();
        assert!(r1.matched_rows > 0);
        let ms1 = MeasurementSet::open(&out1).unwrap();
        let state1 = ms1.state().unwrap();
        let last_row = state1.row_count() - 1;
        let appended_mode = match state1
            .table()
            .cell_accessor(last_row, "OBS_MODE")
            .unwrap()
            .scalar()
            .unwrap()
        {
            ScalarValue::String(s) => s.clone(),
            other => panic!("unexpected scalar {other:?}"),
        };
        assert!(
            appended_mode.ends_with(",testintent"),
            "got {appended_mode}"
        );

        // Set mode on field 0 creates/assigns exact "manual_intent"
        let r2 = apply_defintent(&DefintentRequest {
            vis: out1.clone(),
            outputvis: out2.clone(),
            intent: "manual_intent".into(),
            mode: DefintentMode::Set,
            scan: None,
            field: Some("0".into()),
            obsid: None,
        })
        .unwrap();
        assert_eq!(r2.matched_rows, r1.matched_rows);
        let ms2 = MeasurementSet::open(&out2).unwrap();
        let state2 = ms2.state().unwrap();
        assert_eq!(state2.row_count(), r2.state_rows);
        let set_id = (state2.row_count() - 1) as i32;
        assert_eq!(
            state2
                .table()
                .cell_accessor(set_id as usize, "OBS_MODE")
                .unwrap()
                .scalar()
                .unwrap(),
            &ScalarValue::String("manual_intent".into())
        );

        // Selecting field 0 rows confirms they all hold set_id
        let rows_f0 = resolve_row_indices_with_grammar(
            &ms2,
            &MsSelection {
                field: Some("0".into()),
                ..MsSelection::default()
            },
            RowGrammar::Transform,
        )
        .unwrap();
        let state_ids = load_i32_column(ms2.main_table(), "STATE_ID", &rows_f0).unwrap();
        assert!(state_ids.iter().all(|&id| id == set_id));
    }

    #[test]
    fn defintent_refuses_existing_outputvis_when_distinct() {
        let tmp = tempfile::tempdir().unwrap();
        let vis = extract_small_ms(tmp.path());
        let existing = tmp.path().join("existing.ms");
        std::fs::create_dir(&existing).unwrap();
        let err = apply_defintent(&DefintentRequest {
            vis,
            outputvis: existing,
            intent: "testintent".into(),
            mode: DefintentMode::Set,
            scan: None,
            field: None,
            obsid: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("already exists"));
    }
}
