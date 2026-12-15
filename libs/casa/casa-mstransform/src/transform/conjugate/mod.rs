// SPDX-License-Identifier: LGPL-3.0-or-later
//! Conjugate complex visibility columns of a MeasurementSet (`conjugatevis`).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::observation_io::creation::Stage;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::{
    MeasurementSet, MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
    MeasurementSetWriteSession, MsError, VisibilityWriteDestination,
    maximum_visibility_cell_elements,
};
use casa_tables::publication::{
    check_write_access, copy_locked_table_tree, exchange_directories,
    lock_table_tree_for_replacement, rename_without_replacing,
};
use casa_tables::{Table, TableOptions};
use rayon::prelude::*;

use super::multi_ms;
use super::task_history::{TransformTaskHistory, append_task_history};
use super::{MsTransformError, scalar_i32};

/// Configuration for [`conjugate_vis`].
#[derive(Debug, Clone)]
pub struct ConjugateVisOptions {
    /// Input MeasurementSet (or Multi-MS) path.
    pub input_ms: PathBuf,
    /// Spectral window indices to conjugate. Empty selects all SPWs.
    pub spw_list: Vec<i32>,
    /// Output MeasurementSet path. When `None` or empty, defaults to
    /// `conjugated_<input_basename>` beside the input MS.
    pub output_ms: Option<PathBuf>,
    /// Allow replacing an existing `output_ms`.
    pub overwrite: bool,
    /// Optional HISTORY entry to append to the output MS.
    pub history: Option<TransformTaskHistory>,
}

/// Report returned by [`conjugate_vis`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConjugateVisReport {
    /// Output MeasurementSet path created or overwritten.
    pub output_ms: PathBuf,
    /// Columns conjugated (e.g., `["DATA", "CORRECTED_DATA"]`).
    pub conjugated_columns: Vec<String>,
    /// Number of MAIN rows conjugated across all tables.
    pub conjugated_rows: usize,
}

/// Copy `input_ms` to `output_ms` and negate the imaginary parts of complex
/// visibility columns (`DATA`, `CORRECTED_DATA`) for the requested spectral
/// windows (`spw_list`).
///
/// Mirrors CASA 6.7.6.14's `conjugatevis` task:
/// - `FLOAT_DATA` (if present) is real-valued and remains unchanged.
/// - `MODEL_DATA` is left untouched, matching CASA `task_conjugatevis.py`.
///
/// # Errors
/// Returns an error if `input_ms` cannot be opened, any requested SPW ID is
/// outside `-1..=max_spw`, `output_ms` is whitespace-only or already exists
/// without `overwrite`, or writing/publishing fails.
pub fn conjugate_vis(
    options: &ConjugateVisOptions,
) -> Result<ConjugateVisReport, MsTransformError> {
    let output_ms = resolve_output_path(&options.input_ms, options.output_ms.as_deref())?;
    let input = MeasurementSet::open(&options.input_ms).map_err(|source| {
        MsTransformError::OpenMeasurementSet {
            path: options.input_ms.display().to_string(),
            source,
        }
    })?;
    let spw_table =
        input
            .spectral_window()
            .map_err(|source| MsTransformError::SpectralMetadata {
                path: options.input_ms.display().to_string(),
                reason: source.to_string(),
            })?;
    let max_spw = i32::try_from(spw_table.row_count())
        .unwrap_or(i32::MAX)
        .saturating_sub(1);
    for &spw in &options.spw_list {
        if spw < -1 || spw > max_spw {
            return Err(MsTransformError::Spectrum(format!(
                "Error: max valid spw id is {max_spw}"
            )));
        }
    }
    let ddids = selected_ddids(&input, &options.spw_list, &options.input_ms)?;
    drop(input);

    let exists = output_ms.symlink_metadata().is_ok();
    if exists && !options.overwrite {
        return Err(MsTransformError::PrepareOutput {
            path: output_ms.display().to_string(),
            reason: format!(
                "outputvis {} exists and you did not permit overwrite",
                output_ms.display()
            ),
        });
    }
    if exists {
        check_replacement_target(&output_ms)?;
    }

    if let Some(parent) = output_ms
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| MsTransformError::PrepareOutput {
            path: output_ms.display().to_string(),
            reason: error.to_string(),
        })?;
    }

    let stage = Stage::reserve(&output_ms, "casa-rs-conjugate").map_err(|error| {
        MsTransformError::PrepareOutput {
            path: output_ms.display().to_string(),
            reason: error.to_string(),
        }
    })?;
    let result = stage_and_conjugate(
        &options.input_ms,
        stage.path(),
        ddids.as_ref(),
        options.history.as_ref(),
    );
    let report = match result {
        Ok(mut report) => {
            publish_output(&stage, &output_ms, options.overwrite)?;
            report.output_ms = output_ms;
            Ok(report)
        }
        Err(error) => Err(error),
    };
    stage.remove();
    report
}

fn resolve_output_path(
    input_ms: &Path,
    output_ms: Option<&Path>,
) -> Result<PathBuf, MsTransformError> {
    match output_ms {
        None => Ok(default_output_path(input_ms)),
        Some(path) => {
            let text = path.to_string_lossy();
            if text.is_empty() {
                return Ok(default_output_path(input_ms));
            }
            if text.split_whitespace().next().is_none() {
                return Err(MsTransformError::PrepareOutput {
                    path: text.into_owned(),
                    reason: "parameter outputvis is invalid".into(),
                });
            }
            Ok(path.to_path_buf())
        }
    }
}

fn default_output_path(input_ms: &Path) -> PathBuf {
    let Some(name) = input_ms.file_name().map(|name| name.to_string_lossy()) else {
        return PathBuf::from(format!("conjugated_{}", input_ms.display()));
    };
    let conjugated = format!("conjugated_{name}");
    match input_ms.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(parent) => parent.join(conjugated),
        None => PathBuf::from(conjugated),
    }
}

fn selected_ddids(
    input: &MeasurementSet,
    spw_list: &[i32],
    input_path: &Path,
) -> Result<Option<BTreeSet<i32>>, MsTransformError> {
    if spw_list.is_empty() {
        return Ok(None);
    }
    let ddid_table =
        input
            .data_description()
            .map_err(|source| MsTransformError::SpectralMetadata {
                path: input_path.display().to_string(),
                reason: format!("Error reading DATA_DESCRIPTION table: {source}"),
            })?;
    let wanted: BTreeSet<i32> = spw_list.iter().copied().collect();
    let mut ddids = BTreeSet::new();
    for row in 0..ddid_table.row_count() {
        let spw_id = ddid_table.spectral_window_id(row).map_err(|source| {
            MsTransformError::SpectralMetadata {
                path: input_path.display().to_string(),
                reason: format!("Error reading DATA_DESCRIPTION table: {source}"),
            }
        })?;
        if wanted.contains(&spw_id) {
            ddids.insert(row as i32);
        }
    }
    Ok(Some(ddids))
}

fn stage_and_conjugate(
    input_ms: &Path,
    staged: &Path,
    ddids: Option<&BTreeSet<i32>>,
    history: Option<&TransformTaskHistory>,
) -> Result<ConjugateVisReport, MsTransformError> {
    if let Some(members) = multi_ms::members(input_ms)? {
        copy_mms_tree(input_ms, staged, &members)?;
        let staged_members = multi_ms::members(staged)?.unwrap_or_default();
        let mut conjugated_columns = BTreeSet::new();
        let mut conjugated_rows = 0usize;
        for member in &staged_members {
            let (cols, rows) = conjugate_single_ms(member, ddids)?;
            conjugated_columns.extend(cols);
            conjugated_rows += rows;
        }
        if let Some(history) = history {
            append_task_history(staged, history)?;
        }
        Ok(ConjugateVisReport {
            output_ms: staged.to_path_buf(),
            conjugated_columns: conjugated_columns.into_iter().collect(),
            conjugated_rows,
        })
    } else {
        let canonical =
            input_ms
                .canonicalize()
                .map_err(|error| MsTransformError::PrepareOutput {
                    path: staged.display().to_string(),
                    reason: error.to_string(),
                })?;
        copy_locked_table_tree(&canonical, staged).map_err(|error| {
            MsTransformError::PrepareOutput {
                path: staged.display().to_string(),
                reason: error.to_string(),
            }
        })?;
        let (conjugated_columns, conjugated_rows) = conjugate_single_ms(staged, ddids)?;
        if let Some(history) = history {
            append_task_history(staged, history)?;
        }
        Ok(ConjugateVisReport {
            output_ms: staged.to_path_buf(),
            conjugated_columns,
            conjugated_rows,
        })
    }
}

fn copy_mms_tree(
    source_root: &Path,
    dest_root: &Path,
    members: &[PathBuf],
) -> Result<(), MsTransformError> {
    let io_err = |error: std::io::Error| MsTransformError::PrepareOutput {
        path: dest_root.display().to_string(),
        reason: error.to_string(),
    };
    let canonical = source_root.canonicalize().map_err(io_err)?;
    copy_locked_table_tree(&canonical, dest_root).map_err(io_err)?;
    for member in members {
        let member_canon = member.canonicalize().map_err(io_err)?;
        let relative =
            member_canon
                .strip_prefix(&canonical)
                .map_err(|_| MsTransformError::PrepareOutput {
                    path: dest_root.display().to_string(),
                    reason: format!(
                        "Multi-MS member {} lies outside {}",
                        member.display(),
                        source_root.display()
                    ),
                })?;
        let target = dest_root.join(relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(io_err)?;
        }
        copy_locked_table_tree(&member_canon, &target).map_err(io_err)?;
    }
    Ok(())
}

fn conjugate_single_ms(
    ms_path: &Path,
    ddids: Option<&BTreeSet<i32>>,
) -> Result<(Vec<String>, usize), MsTransformError> {
    let mut ms =
        MeasurementSet::open(ms_path).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: ms_path.display().to_string(),
            source,
        })?;
    let total_rows = ms.row_count();
    let target_rows = matching_rows(ms.main_table(), total_rows, ddids, ms_path)?;

    let present_complex: Vec<&'static str> = [
        OptionalMainColumn::Data.name(),
        OptionalMainColumn::CorrectedData.name(),
    ]
    .into_iter()
    .filter(|name| {
        ms.main_table()
            .schema()
            .is_some_and(|schema| schema.contains_column(name))
    })
    .collect();

    let mut reported_columns: Vec<String> = present_complex
        .iter()
        .map(|name| (*name).to_string())
        .collect();
    if ms
        .main_table()
        .schema()
        .is_some_and(|schema| schema.contains_column(OptionalMainColumn::FloatData.name()))
    {
        reported_columns.push(OptionalMainColumn::FloatData.name().to_string());
    }

    if target_rows.is_empty() || present_complex.is_empty() {
        return Ok((reported_columns, target_rows.len()));
    }

    let conjugated_rows = target_rows.len();
    let elements =
        maximum_visibility_cell_elements(&ms).map_err(|error| write_err(ms_path, error))?;
    let destinations = present_complex
        .iter()
        .map(|name| VisibilityWriteDestination::new(ms.main_table(), name))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| write_err(ms_path, error))?;
    let columns: Vec<MeasurementSetWriteColumnPlan> = destinations
        .iter()
        .flat_map(|destination| destination.plans(elements, false))
        .collect();
    let resources = MeasurementSetWriteResources::from_system_memory(1)
        .map_err(|error| write_err(ms_path, error))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(target_rows, columns, resources)
        .map_err(|error| write_err(ms_path, error))?;

    MeasurementSetWriteSession::mutate_selected_rows(
        &mut ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                let rows = session.next_mutation_rows().map_err(as_ms_err)?.to_vec();
                if rows.is_empty() {
                    break;
                }
                let batch = conjugate_batch(ms.main_table(), rows, &destinations)?;
                session.write_mutation_batch(ms, batch).map_err(as_ms_err)?;
            }
            Ok(())
        },
    )
    .map_err(|error| write_err(ms_path, error))?;

    Ok((reported_columns, conjugated_rows))
}

fn matching_rows(
    main: &Table,
    total_rows: usize,
    ddids: Option<&BTreeSet<i32>>,
    ms_path: &Path,
) -> Result<Vec<usize>, MsTransformError> {
    let Some(ddids) = ddids else {
        return Ok((0..total_rows).collect());
    };
    if ddids.is_empty() || total_rows == 0 {
        return Ok(Vec::new());
    }
    let values = main
        .column_accessor("DATA_DESC_ID")
        .and_then(|column| column.scalar_cells_owned())
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: ms_path.display().to_string(),
            source: Box::new(source),
        })?;
    let mut selected = Vec::new();
    for (row, value) in values.into_iter().enumerate() {
        let ddid = scalar_i32(value.as_ref(), "DATA_DESC_ID", row)?;
        if ddids.contains(&ddid) {
            selected.push(row);
        }
    }
    Ok(selected)
}

fn conjugate_batch(
    table: &Table,
    rows: Vec<usize>,
    destinations: &[VisibilityWriteDestination<'_>],
) -> Result<MeasurementSetMutationBatch, MsError> {
    let mut columns: Vec<MeasurementSetMutationColumnBatch> =
        Vec::with_capacity(destinations.len());
    for destination in destinations {
        let mut cells: Vec<ArrayValue> = table
            .column_accessor(destination.name())?
            .array_cells_owned_uncached(&rows)?
            .into_iter()
            .enumerate()
            .map(|(slot, value)| {
                value.ok_or_else(|| {
                    MsError::InvalidInput(format!(
                        "missing visibility cell in {} at row {}",
                        destination.name(),
                        rows[slot]
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        cells.par_iter_mut().for_each(conjugate_array);
        columns.extend(destination.batch(table, &rows, cells, None)?);
    }
    Ok(MeasurementSetMutationBatch {
        row_indices: rows,
        columns,
    })
}

fn conjugate_array(cell: &mut ArrayValue) {
    match cell {
        ArrayValue::Complex32(array) => {
            for value in array.iter_mut() {
                *value = Complex32::new(value.re, -value.im);
            }
        }
        ArrayValue::Complex64(array) => {
            for value in array.iter_mut() {
                *value = Complex64::new(value.re, -value.im);
            }
        }
        _ => {}
    }
}

fn check_replacement_target(output: &Path) -> Result<(), MsTransformError> {
    let meta = output
        .symlink_metadata()
        .map_err(|error| MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: error.to_string(),
        })?;
    if !meta.is_dir() {
        return Err(MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: "conjugatevis overwrite requires an existing MeasurementSet directory".into(),
        });
    }
    if output.join("table.dat").is_file() {
        check_write_access(output).map_err(|error| MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: error.to_string(),
        })?;
        Table::open(TableOptions::new(output)).map_err(|error| {
            MsTransformError::MutateMeasurementSet {
                path: output.display().to_string(),
                source: Box::new(error),
            }
        })?;
    }
    Ok(())
}

fn publish_output(stage: &Stage, output: &Path, overwrite: bool) -> Result<(), MsTransformError> {
    let publish_err = |error: std::io::Error| MsTransformError::PrepareOutput {
        path: output.display().to_string(),
        reason: error.to_string(),
    };
    match rename_without_replacing(stage.path(), output) {
        Ok(()) => Ok(()),
        Err(error) if overwrite && error.kind() == std::io::ErrorKind::AlreadyExists => {
            if output.join("table.dat").is_file() {
                let _guards = lock_table_tree_for_replacement(output).map_err(|err| {
                    MsTransformError::PrepareOutput {
                        path: output.display().to_string(),
                        reason: err.to_string(),
                    }
                })?;
                exchange_directories(stage.path(), output).map_err(publish_err)
            } else {
                exchange_directories(stage.path(), output).map_err(publish_err)
            }
        }
        Err(error) => Err(publish_err(error)),
    }
}

fn write_err(path: &Path, error: impl std::fmt::Display) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}

fn as_ms_err(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::MeasurementSetBuilder;
    use ndarray::{ArrayD, IxDyn};

    fn create_test_ms(path: &Path) {
        let builder = MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::CorrectedData);
        let mut ms = MeasurementSet::create(path, builder).unwrap();
        for spw_idx in 0..2 {
            let mut spw_row = RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new(
                    "NAME",
                    Value::Scalar(ScalarValue::String(format!("SPW{spw_idx}"))),
                ),
                RecordField::new(
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.4e9, 1.401e9]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1e6, 1e6]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1e6, 1e6]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![1e6, 1e6]).unwrap(),
                    )),
                ),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.4e9))),
                RecordField::new("TOTAL_BANDWIDTH", Value::Scalar(ScalarValue::Float64(2e6))),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String("".into())),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.subtable_mut(casa_ms::SubtableId::SpectralWindow)
                .unwrap()
                .add_row(std::mem::take(&mut spw_row))
                .unwrap();
            let dd_row = RecordValue::new(vec![
                RecordField::new(
                    "SPECTRAL_WINDOW_ID",
                    Value::Scalar(ScalarValue::Int32(spw_idx)),
                ),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.subtable_mut(casa_ms::SubtableId::DataDescription)
                .unwrap()
                .add_row(dd_row)
                .unwrap();
        }
        let pol_row = RecordValue::new(vec![
            RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new(
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![5]).unwrap(),
                )),
            ),
            RecordField::new(
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0, 0]).unwrap(),
                )),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        ms.subtable_mut(casa_ms::SubtableId::Polarization)
            .unwrap()
            .add_row(pol_row)
            .unwrap();
        for (row, ddid) in [0_i32, 1].into_iter().enumerate() {
            let val = Complex32::new(1.0 + row as f32, 2.0 + row as f32);
            let data = ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![val, val]).unwrap(),
            );
            let corr = ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![val * 2.0, val * 2.0]).unwrap(),
            );
            let flags = ArrayValue::Bool(
                ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![false, false]).unwrap(),
            );
            let main_row = RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(5e9))),
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(ddid))),
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0; 3]).unwrap(),
                    )),
                ),
                RecordField::new("DATA", Value::Array(data)),
                RecordField::new("CORRECTED_DATA", Value::Array(corr)),
                RecordField::new("FLAG", Value::Array(flags)),
                RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[1]), vec![1.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[1]), vec![1.0]).unwrap(),
                    )),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(5e9))),
            ]);
            ms.main_table_mut().add_row(main_row).unwrap();
        }
        ms.save().unwrap();
    }

    #[test]
    fn conjugate_vis_conjugates_selected_spws_and_handles_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.ms");
        create_test_ms(&input);

        let output = dir.path().join("conj.ms");
        let report = conjugate_vis(&ConjugateVisOptions {
            input_ms: input.clone(),
            spw_list: vec![0],
            output_ms: Some(output.clone()),
            overwrite: false,
            history: None,
        })
        .unwrap();
        assert_eq!(report.conjugated_rows, 1);

        let out_ms = MeasurementSet::open(&output).unwrap();
        let data = out_ms
            .main_table()
            .column_accessor("DATA")
            .unwrap()
            .array_cells_owned(&[0, 1])
            .unwrap();
        let ArrayValue::Complex32(row0) = data[0].as_ref().unwrap() else {
            panic!("expected complex");
        };
        let ArrayValue::Complex32(row1) = data[1].as_ref().unwrap() else {
            panic!("expected complex");
        };
        assert_eq!(row0[[0, 0]], Complex32::new(1.0, -2.0));
        assert_eq!(row1[[0, 0]], Complex32::new(2.0, 3.0));

        // Refuse overwrite when false.
        let err = conjugate_vis(&ConjugateVisOptions {
            input_ms: input.clone(),
            spw_list: vec![],
            output_ms: Some(output.clone()),
            overwrite: false,
            history: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("overwrite"));

        // Overwrite with all SPWs when true.
        let report2 = conjugate_vis(&ConjugateVisOptions {
            input_ms: input.clone(),
            spw_list: vec![],
            output_ms: Some(output.clone()),
            overwrite: true,
            history: None,
        })
        .unwrap();
        assert_eq!(report2.conjugated_rows, 2);

        // Reject out-of-range SPW ID.
        let err = conjugate_vis(&ConjugateVisOptions {
            input_ms: input,
            spw_list: vec![5],
            output_ms: Some(dir.path().join("bad.ms")),
            overwrite: false,
            history: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("max valid spw id is 1"));
    }
}
