// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stream native MSv2 cells into a private append stage.
use std::path::Path;
use std::sync::{Arc, Mutex};

mod paths;
mod sources;

#[cfg(test)]
mod tests;

pub use paths::copy_tree;

use super::column_blocks::Failure;
use casa_observation::ObservationError;

use casa_tables::{
    ColumnOverrides, ColumnType, DataManagerKind, GeneratedArrayColumn, GeneratedScalarColumn,
    Table, TableOptions,
};

fn error(value: impl std::fmt::Display) -> ObservationError {
    ObservationError::Storage(format!("append simulated observations: {value}").into())
}

struct RowsCopy<R> {
    template: Table,
    columns: ColumnOverrides,
    failed: Arc<Failure>,
    _reservation: R,
}

impl<R: Send + 'static> RowsCopy<R> {
    fn new(
        left: &Path,
        right: &Path,
        skip: usize,
        reserve: impl Fn(&'static str, usize) -> Result<R, ObservationError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> Result<Self, ObservationError> {
        // Every output column comes from an override. A metadata construction
        // table prevents save() from materializing the input's generic rows.
        let text_bound = sources::text_bound(left)?.max(sources::text_bound(right)?);
        let template =
            Table::open_metadata_for_construction(TableOptions::new(left), 0).map_err(error)?;
        let left = Arc::new(Table::open(TableOptions::new(left)).map_err(error)?);
        let right = Arc::new(Table::open(TableOptions::new(right)).map_err(error)?);
        let reservation = sources::admit_copy(&template, &left, &right, text_bound, &reserve)?;
        let first = left.row_count();
        let rows = first
            .checked_add(
                right
                    .row_count()
                    .checked_sub(skip)
                    .ok_or_else(|| error("invalid appended row range"))?,
            )
            .ok_or_else(|| error("appended row count overflows usize"))?;
        let failed = Arc::new(Failure::default());
        let mut columns = ColumnOverrides::for_row_count(rows);
        for column in template
            .schema()
            .ok_or_else(|| error("table has no schema"))?
            .columns()
        {
            let name = column.name().to_string();
            let (a, b, failure) = (Arc::clone(&left), Arc::clone(&right), Arc::clone(&failed));
            let source = move |row: usize| {
                if row < first {
                    (Arc::clone(&a), row)
                } else {
                    (Arc::clone(&b), row - first + skip)
                }
            };
            match column.column_type() {
                ColumnType::Array(_) => {
                    let key = name.clone();
                    let reserve = reserve.clone();
                    let cache = Mutex::new(sources::Block::default());
                    columns.insert_generated_array(
                        name,
                        GeneratedArrayColumn::new(rows, move |row| {
                            if failure.is_failed() {
                                return None;
                            }
                            let (table, row) = source(row);
                            if !table
                                .schema()
                                .is_some_and(|schema| schema.contains_column(&key))
                            {
                                return None;
                            }
                            match sources::array(&table, &key, row, &cache, &reserve) {
                                Ok(value) => value,
                                Err(value) => {
                                    failure.record(value);
                                    None
                                }
                            }
                        }),
                    );
                }
                ColumnType::Scalar => {
                    let key = name.clone();
                    let cache = Mutex::new(sources::Block::default());
                    columns.insert_generated_scalar(
                        name,
                        GeneratedScalarColumn::new(rows, move |row| {
                            if failure.is_failed() {
                                return None;
                            }
                            let (table, row) = source(row);
                            if !table
                                .schema()
                                .is_some_and(|schema| schema.contains_column(&key))
                            {
                                return None;
                            }
                            match sources::scalar(&table, &key, row, &cache) {
                                Ok(value) => value,
                                Err(value) => {
                                    failure.record(error(value));
                                    None
                                }
                            }
                        }),
                    );
                }
                ColumnType::Record => {
                    return Err(error(
                        "record-valued MAIN columns cannot be appended (#1294)",
                    ));
                }
            }
        }
        Ok(Self {
            template,
            columns,
            failed,
            _reservation: reservation,
        })
    }

    fn save(mut self, output: &Path) -> Result<(), ObservationError> {
        let saved = self.template.prepare_write().save_with_column_overrides(
            TableOptions::new(output).with_data_manager(DataManagerKind::StandardStMan),
            &Default::default(),
            &self.columns,
        );
        if let Some(failure) = self.failed.take() {
            return Err(failure);
        }
        saved.map_err(error)
    }
}

/// Concatenate stored cells without recalculating flags, weights or sigma.
/// Reads bypass the row cache and keep a bounded block per column.
fn join_table<R: Send + 'static>(
    left: &Path,
    right: &Path,
    skip: usize,
    output: &Path,
    reserve: impl Fn(&'static str, usize) -> Result<R, ObservationError> + Clone + Send + Sync + 'static,
) -> Result<(), ObservationError> {
    RowsCopy::new(left, right, skip, reserve)?.save(output)
}

fn is_replaceable_table_file(entry: &std::fs::DirEntry) -> Result<bool, ObservationError> {
    let name = entry.file_name();
    if name == "table.lock" || !name.to_str().is_some_and(|n| n.starts_with("table.")) {
        return Ok(false);
    }
    Ok(!entry.file_type().map_err(error)?.is_dir())
}

fn replace_table_files(
    staged: &Path,
    target: &Path,
    backup: &Path,
) -> Result<(), ObservationError> {
    std::fs::create_dir(backup).map_err(error)?;
    let mut old_names = Vec::new();
    for entry in std::fs::read_dir(target).map_err(error)? {
        let entry = entry.map_err(error)?;
        if is_replaceable_table_file(&entry)? {
            old_names.push(entry.file_name());
        }
    }
    let mut new_names = Vec::new();
    for entry in std::fs::read_dir(staged).map_err(error)? {
        let entry = entry.map_err(error)?;
        if is_replaceable_table_file(&entry)? {
            new_names.push(entry.file_name());
        }
    }
    let mut backed_up = Vec::with_capacity(old_names.len());
    let mut installed = Vec::with_capacity(new_names.len());
    let swap = (|| -> Result<(), ObservationError> {
        for name in &old_names {
            std::fs::rename(target.join(name), backup.join(name)).map_err(error)?;
            backed_up.push(name);
        }
        for name in &new_names {
            std::fs::rename(staged.join(name), target.join(name)).map_err(error)?;
            installed.push(name);
        }
        Ok(())
    })();
    if swap.is_err() {
        for name in installed.into_iter().rev() {
            let _ = std::fs::remove_file(target.join(name));
        }
        for name in backed_up.into_iter().rev() {
            let _ = std::fs::rename(backup.join(name), target.join(name));
        }
    }
    swap
}

/// Initialize the MODEL_DATA and CORRECTED_DATA roles selected by `present`.
///
/// `path` is an existing private table. `shape` has two dimensions when
/// either scratch role is selected. Its zero array is admitted separately
/// for each selected role, and its grant stays live through the save.
///
/// # Errors
/// A shape is invalid, a bound is rejected, or the table cannot be read or saved.
pub fn initialize_scratch<R: Send + 'static>(
    path: &Path,
    present: [bool; 2],
    shape: &[usize],
    reserve: impl Fn(&'static str, usize) -> Result<R, ObservationError> + Clone + Send + Sync + 'static,
) -> Result<(), ObservationError> {
    use casa_core::{ArrayValue, Complex32, PrimitiveType};
    use casa_tables::ColumnSchema;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};
    if !present.into_iter().any(|present| present) {
        return Ok(());
    }
    let mut scratch_grants = [None, None];
    let [correlations, channels] = shape else {
        return Err(error("append scratch shape must have two dimensions"));
    };
    if *correlations > i32::MAX as usize || *channels > i32::MAX as usize {
        return Err(error(
            "append scratch dimensions exceed the stored i32 shape",
        ));
    }
    // Even an empty array must have representable dimensions and strides.
    let Some(capacity) = (*correlations)
        .max(1)
        .checked_mul((*channels).max(1))
        .and_then(|elements| elements.checked_mul(size_of::<Complex32>()))
        .filter(|&bytes| bytes <= isize::MAX as usize)
    else {
        return Err(error("append scratch allocation size overflows"));
    };
    let bytes = if *correlations == 0 || *channels == 0 {
        0
    } else {
        capacity
    };
    let target_dir = std::fs::canonicalize(path).map_err(error)?;
    let parent = target_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let rows = Table::rows_on_disk(&target_dir).map_err(error)?;
    let mut copy = RowsCopy::new(&target_dir, &target_dir, rows, reserve.clone())?;
    for ((name, present), grant) in ["MODEL_DATA", "CORRECTED_DATA"]
        .into_iter()
        .zip(present)
        .zip(&mut scratch_grants)
    {
        if !present {
            continue;
        }
        *grant = Some(reserve(
            "initializing appended simulator scratch columns",
            bytes,
        )?);
        copy.template
            .add_column(
                ColumnSchema::array_variable(name, PrimitiveType::Complex32, Some(2)),
                None,
            )
            .map_err(error)?;
        copy.columns.insert_generated_array(
            name,
            GeneratedArrayColumn::constant(
                rows,
                Some(ArrayValue::Complex32(ArrayD::from_elem(
                    IxDyn(shape).f(),
                    Complex32::new(0., 0.),
                ))),
            ),
        );
    }
    // Stage into a sibling directory on the same filesystem so a mid-save
    // generator error (e.g. OOM on an oversized cell) never overwrites `path`.
    let stage_root = tempfile::Builder::new()
        .prefix(".append-scratch-")
        .tempdir_in(parent)
        .map_err(error)?;
    let staged = stage_root.path().join("table");
    copy.save(&staged)?;
    replace_table_files(&staged, &target_dir, &stage_root.path().join("backup"))
}

/// Write a private MSv2 with the old MAIN and POINTING followed by the
/// segment's rows. Append only the segment's new OBSERVATION and STATE tails.
///
/// The segment's MAIN and POINTING contain only new rows. Their references
/// must already use the final combined subtable row IDs. Its OBSERVATION and STATE must begin with the
/// old tables' rows in the same ID order. The copy skips each prefix by its
/// old row count and checks that the donor has enough rows. It compares no
/// prefix cells and does no foreign-key remapping or validation.
///
/// The caller keeps both input trees stable and publishes the completed
/// stage. The output's parent must exist, and the caller owns any partial
/// stage on I/O failure. Grants stay live for the storage they admit.
///
/// # Errors
/// An existing or overlapping destination, directory cycle, rejected bound,
/// short donor prefix, or a source, donor or stage I/O failure.
pub fn merge<R: Send + 'static>(
    old: &Path,
    segment: &Path,
    output: &Path,
    reserve: impl Fn(&'static str, usize) -> Result<R, ObservationError> + Clone + Send + Sync + 'static,
) -> Result<(), ObservationError> {
    let output = paths::create_output(output, &[old, segment])?;
    // Copy every subtable directory first (including POINTING, OBSERVATION,
    // and STATE) so non-table sidecar files are retained and `join_table`
    // sees any existing MultiFile `table.dat` layout and refuses to silently
    // rewrite a MultiFile subtable into separate storage files.
    for entry in std::fs::read_dir(old).map_err(error)? {
        let entry = entry.map_err(error)?;
        let name = entry.file_name();
        if name == "table.lock" {
            continue;
        }
        let path = entry.path();
        if std::fs::metadata(&path).map_err(error)?.is_dir() {
            let target = output.join(&name);
            std::fs::create_dir(&target).map_err(error)?;
            paths::copy_contents(&path, &target)?;
        }
    }
    join_table(old, segment, 0, &output, reserve.clone())?;
    for name in ["POINTING", "OBSERVATION", "STATE"] {
        let source = old.join(name);
        let skip = if name == "POINTING" {
            0
        } else {
            Table::rows_on_disk(&source).map_err(error)?
        };
        join_table(
            &source,
            &segment.join(name),
            skip,
            &output.join(name),
            reserve.clone(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod unit_tests {
    use std::fs;
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    use super::*;

    #[test]
    fn initialize_scratch_leaves_table_untouched_when_mid_save_oversized_cell_fails() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("private.ms");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "EXTRA",
            PrimitiveType::Float64,
            Some(1),
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for value in [1.0f64, 2.0, 3.0] {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "EXTRA",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                        IxDyn(&[16_384]),
                        value,
                    ))),
                )]))
                .unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let before_dat = fs::read(path.join("table.dat")).unwrap();
        let oversized_calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&oversized_calls);

        let err = initialize_scratch(&path, [true, false], &[2, 2], move |phase, _| {
            if phase == "copying an oversized simulated cell" {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                return Err(ObservationError::Storage(Box::new(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "refused mid-save",
                ))));
            }
            Ok(())
        })
        .unwrap_err();

        let ObservationError::Storage(inner) = err else {
            panic!("expected typed OutOfMemory storage error");
        };
        assert_eq!(
            inner.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::OutOfMemory,
        );
        // Short-circuiting stops further oversized-cell reserves after row 0 fails.
        assert_eq!(oversized_calls.load(Ordering::SeqCst), 1);
        // Original table on disk must be completely unchanged.
        assert_eq!(fs::read(path.join("table.dat")).unwrap(), before_dat);
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert!(!reopened.schema().unwrap().contains_column("MODEL_DATA"));
        assert_eq!(reopened.row_count(), 3);
    }

    #[test]
    fn initialize_scratch_noops_when_no_roles_requested() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("never-touched");
        initialize_scratch(&missing, [false, false], &[], |_, _| -> Result<(), _> {
            panic!("no-op must not reserve memory")
        })
        .unwrap();
    }
}
