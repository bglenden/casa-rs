// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stream native MSv2 cells into a private append stage.
use std::path::Path;
use std::sync::{Arc, Mutex};

mod paths;
mod sources;

#[cfg(test)]
mod tests;

pub use paths::copy_tree;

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
    failed: Arc<Mutex<Option<ObservationError>>>,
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
        let failed = Arc::new(Mutex::new(None));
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
                                    failure
                                        .lock()
                                        .expect("append read error")
                                        .get_or_insert(value);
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
                                    failure
                                        .lock()
                                        .expect("append read error")
                                        .get_or_insert_with(|| error(value));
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
        self.template
            .prepare_write()
            .save_with_column_overrides(
                TableOptions::new(output).with_data_manager(DataManagerKind::StandardStMan),
                &Default::default(),
                &self.columns,
            )
            .map_err(error)?;
        if let Some(failure) = self.failed.lock().expect("append read error").take() {
            return Err(failure);
        }
        Ok(())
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
    let mut scratch_grants = [None, None];
    let bytes = if present.into_iter().any(|present| present) {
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
        if *correlations == 0 || *channels == 0 {
            0
        } else {
            capacity
        }
    } else {
        0
    };
    let rows = Table::rows_on_disk(path).map_err(error)?;
    let mut copy = RowsCopy::new(path, path, rows, reserve.clone())?;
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
    copy.save(path)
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
    for entry in std::fs::read_dir(old).map_err(error)? {
        let entry = entry.map_err(error)?;
        if entry.file_name() != "table.lock" && entry.path().is_dir() {
            let target = output.join(entry.file_name());
            std::fs::create_dir(&target).map_err(error)?;
            paths::copy_contents(&entry.path(), &target)?;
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
