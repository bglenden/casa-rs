// SPDX-License-Identifier: LGPL-3.0-or-later
//! Append native acquisitions with unchanged metadata IDs and encoded cells.

use std::{fs, path::Path};

use casa_core::{RecordField, RecordValue, Value};
use casa_observation::ObservationError;
use casa_tables::{
    ArrayShapeContract, ColumnType, PreparedTableEdit, RecordAppendOptions, Table, TableOptions,
    TableUseLock, TableWriteLock,
};

use super::super::msv2::held::{loaded_bytes, table_opening_bytes};
use super::super::msv2::packed::Msv2PackedGeneration;
use crate::observation_io::update::storage;
use crate::{SubtableId, ms::subtable_path_from_main};

/// A locked native append to an MSv2 with existing observation metadata and
/// independently tiled visibilities. The donor uses the destination's IDs.
pub struct Msv2EncodedAppend {
    main: Table,
    pointing: Table,
    main_lock: TableWriteLock,
    pointing_lock: TableWriteLock,
    _geometry: Vec<TableUseLock>,
    encoded: Vec<&'static str>,
}

impl Msv2EncodedAppend {
    /// Reservation for holding MAIN and its local POINTING table.
    pub fn opening_bytes(path: &Path) -> usize {
        ["POINTING", "OBSERVATION", "STATE"]
            .into_iter()
            .fold(table_opening_bytes(path), |bytes, table| {
                bytes.saturating_add(table_opening_bytes(&path.join(table)))
            })
    }

    /// Bind to the openfromms metadata generation. A layout outside this
    /// encoded profile returns `None` before making changes.
    ///
    /// # Errors
    /// A referenced table disappeared, changed generation or cannot be locked.
    pub fn open(
        path: &Path,
        rows: usize,
        generation: &Msv2PackedGeneration,
        observations: usize,
        states: usize,
        scratch: [bool; 2],
    ) -> Result<Option<Self>, ObservationError> {
        if path.is_symlink() {
            return Ok(None);
        }
        let main_lock = TableWriteLock::acquire(path, 1).map_err(storage)?;
        let (main, geometry) =
            Msv2PackedGeneration::lock_main(&main_lock, rows, Some(generation)).map_err(storage)?;
        let mut encoded = vec!["DATA", "FLAG", "FLAG_CATEGORY", "WEIGHT", "SIGMA"];
        encoded.extend(
            ["MODEL_DATA", "CORRECTED_DATA"]
                .into_iter()
                .zip(scratch)
                .filter_map(|(name, active)| active.then_some(name)),
        );
        if !encoded_profile(&main, &encoded) {
            return Ok(None);
        }
        for (id, expected) in [
            (SubtableId::Observation, observations),
            (SubtableId::State, states),
        ] {
            let Some(subtable) = subtable_path_from_main(&main, path, id) else {
                return Ok(None);
            };
            if subtable != path.join(id.name())
                || Table::rows_on_disk(&subtable).map_err(storage)? != expected
            {
                return Ok(None);
            }
        }
        let Some(pointing_path) = subtable_path_from_main(&main, path, SubtableId::Pointing) else {
            return Ok(None);
        };
        if pointing_path != path.join("POINTING") || pointing_path.is_symlink() {
            return Ok(None);
        }
        let pointing_lock =
            TableWriteLock::acquire_to_reread(&pointing_path, 1).map_err(storage)?;
        let pointing = Table::open(TableOptions::new(pointing_path)).map_err(storage)?;
        if pointing.data_manager_info().iter().any(|manager| {
            !matches!(
                manager.dm_type.as_str(),
                "StandardStMan" | "IncrementalStMan"
            )
        }) {
            return Ok(None);
        }
        Ok(Some(Self {
            main,
            pointing,
            main_lock,
            pointing_lock,
            _geometry: geometry,
            encoded,
        }))
    }

    /// Workspace to stage the existing non-encoded MAIN and POINTING
    /// records. Select this edit only if the destination's part fits
    /// before rendering a donor.
    ///
    /// # Errors
    /// The destination's persisted manager lengths cannot be read.
    pub fn target_workspace_bytes(&self) -> Result<usize, ObservationError> {
        let main = record_bytes(self.main.row_count(), 17);
        let pointing = loaded_bytes(&self.pointing).saturating_mul(RECORD_COPIES);
        let indirect = repeated_pointing_values(&self.pointing)?;
        let layout = manager_workspace(self.main_lock.path())?;
        Ok(main
            .saturating_add(pointing)
            .saturating_add(indirect)
            .saturating_add(layout))
    }

    /// Additional workspace for holding the donor descriptions, selected
    /// cells and staged changes. Visibility payloads are copied in storage.
    ///
    /// # Errors
    /// The donor's dimensions or persisted manager lengths cannot be read.
    pub fn donor_workspace_bytes(&self, donor: &Path) -> Result<usize, ObservationError> {
        let donor_rows = Table::rows_on_disk(donor).map_err(storage)?;
        let pointing = Table::rows_on_disk(&donor.join("POINTING")).map_err(storage)?;
        let pointing_columns = self
            .pointing
            .schema()
            .map_or(0, |schema| schema.columns().len());
        Ok(Self::opening_bytes(donor)
            .saturating_add(record_bytes(donor_rows, 17))
            .saturating_add(record_bytes(pointing, pointing_columns))
            .saturating_add(manager_workspace(donor)?))
    }

    /// Publish the donor's acquisitions and corresponding pointing records.
    /// If either table cannot commit, completed parts are rolled back. A
    /// donor whose encoded groups are incompatible leaves both unchanged.
    ///
    /// # Errors
    /// The staged donor, native locks or publication cannot be used.
    pub fn append(mut self, donor: &Path) -> Result<bool, ObservationError> {
        let donor_pointing = donor.join("POINTING");
        let _donor_main_lock = TableUseLock::hold_read(donor).map_err(storage)?;
        let _donor_pointing_lock = TableUseLock::hold_read(&donor_pointing).map_err(storage)?;
        let main = Table::open(TableOptions::new(donor)).map_err(storage)?;
        let pointing = Table::open(TableOptions::new(donor_pointing)).map_err(storage)?;
        let layout = self
            .main
            .plan_encoded_array_append(&main, &self.encoded)
            .map_err(storage)?;
        if layout.columns().count() != self.encoded.len()
            || !same_columns(&self.main, &main)
            || !same_columns(&self.pointing, &pointing)
            || !same_measures(
                &self.main,
                &main,
                &["UVW", "TIME", "TIME_CENTROID", "EXPOSURE", "INTERVAL"],
            )
            || !same_measures(
                &self.pointing,
                &pointing,
                &["DIRECTION", "TARGET", "TIME", "TIME_ORIGIN", "INTERVAL"],
            )
        {
            return Ok(false);
        }
        let main = remaining_records(&main, &self.encoded).map_err(storage)?;
        let mut edits = Vec::with_capacity(2);
        if pointing.row_count() != 0 {
            edits.push(
                self.pointing
                    .prepare_record_append(
                        pointing.rows().map_err(storage)?,
                        &mut self.pointing_lock,
                    )
                    .map_err(storage)?,
            );
        }
        edits.push(
            self.main
                .prepare_record_append_with_options(
                    &main,
                    RecordAppendOptions {
                        encoded_arrays: Some(&layout),
                        ..Default::default()
                    },
                    &mut self.main_lock,
                )
                .map_err(storage)?,
        );
        publish(edits)?;
        Ok(true)
    }
}

// Three copies cover the selected records, projection with edits, and
// manager encoding. A field also holds its name and small array payload.
const RECORD_COPIES: usize = 3;

fn record_bytes(rows: usize, columns: usize) -> usize {
    rows.saturating_mul(columns)
        .saturating_mul(size_of::<RecordField>() + 96)
        .saturating_mul(RECORD_COPIES)
}

fn size_if_present(path: &Path) -> Result<usize, ObservationError> {
    match fs::metadata(path) {
        Ok(file) => Ok(usize::try_from(file.len()).unwrap_or(usize::MAX)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(storage(error)),
    }
}

fn repeated_pointing_values(table: &Table) -> Result<usize, ObservationError> {
    let path = table.path().expect("persistent POINTING table");
    let mut payload = 0usize;
    for manager in table.data_manager_info() {
        // An ISM can reference one indirect array (or string) from multiple
        // rows. A full manager edit materializes a value for each occurrence.
        let arrays = size_if_present(&path.join(format!("table.f{}i", manager.seq_nr)))?;
        let strings = if manager.dm_type == "IncrementalStMan"
            && manager.columns.iter().any(|name| name == "NAME")
        {
            size_if_present(&path.join(format!("table.f{}", manager.seq_nr)))?
        } else {
            0
        };
        payload = payload.saturating_add(arrays).saturating_add(strings);
    }
    Ok(payload
        .saturating_mul(table.row_count())
        .saturating_mul(RECORD_COPIES))
}

fn manager_workspace(path: &Path) -> Result<usize, ObservationError> {
    let mut bytes = 0usize;
    for entry in fs::read_dir(path).map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name();
        // The tiled planner holds the directory's payload names while
        // splicing new cube headers rather than opening old payload files.
        bytes = bytes.saturating_add(name.len() + 128);
        if name
            .to_str()
            .and_then(|name| name.strip_prefix("table.f"))
            .is_some_and(|seq| !seq.is_empty() && seq.bytes().all(|byte| byte.is_ascii_digit()))
        {
            bytes = bytes.saturating_add(size_if_present(&entry.path())?.saturating_mul(8));
        }
    }
    Ok(bytes)
}

fn encoded_profile(table: &Table, encoded: &[&str]) -> bool {
    let Some(schema) = table.schema() else {
        return false;
    };
    if schema.columns().len() != 17 + encoded.len() {
        return false;
    }
    schema.columns().iter().all(|column| {
        let name = column.name();
        let Some(manager) = table
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns.iter().any(|stored| stored == name))
        else {
            return false;
        };
        if encoded.contains(&name) {
            manager.dm_type == "TiledShapeStMan" && manager.columns.len() == 1
        } else {
            matches!(
                manager.dm_type.as_str(),
                "StandardStMan" | "IncrementalStMan"
            ) || name == "UVW" && manager.dm_type == "TiledColumnStMan"
        }
    })
}

fn same_columns(left: &Table, right: &Table) -> bool {
    let (Some(left), Some(right)) = (left.schema(), right.schema()) else {
        return false;
    };
    left.columns().len() == right.columns().len()
        && left.columns().iter().all(|column| {
            right.column(column.name()).is_some_and(|other| {
                column.data_type() == other.data_type()
                    && (column.column_type() == other.column_type()
                        || matches!(
                            column.column_type(),
                            ColumnType::Array(ArrayShapeContract::Variable { ndim: None })
                        ) && matches!(other.column_type(), ColumnType::Array(_)))
            })
        })
}

fn same_measures(left: &Table, right: &Table, columns: &[&str]) -> bool {
    columns.iter().all(|column| {
        ["QuantumUnits", "MEASINFO"].into_iter().all(|key| {
            left.column_keywords(column)
                .and_then(|record| record.get(key))
                == right
                    .column_keywords(column)
                    .and_then(|record| record.get(key))
        })
    })
}

fn remaining_records(
    table: &Table,
    encoded: &[&str],
) -> Result<Vec<RecordValue>, casa_tables::TableError> {
    let schema = table
        .schema()
        .ok_or(casa_tables::TableError::PreparedRowRequiresSchema)?;
    let columns: Vec<_> = schema
        .columns()
        .iter()
        .map(|col| col.name())
        .filter(|name| !encoded.contains(name))
        .collect();
    let mut reader = table.row_accessor().prepare(&columns)?;
    (0..table.row_count())
        .map(|row| {
            reader.load(row)?;
            let fields = columns
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    let value = if *name == "UVW" {
                        Value::Array(reader.array_at(index)?.clone())
                    } else {
                        Value::Scalar(reader.scalar_at(index)?.clone())
                    };
                    Ok(RecordField::new(*name, value))
                })
                .collect::<Result<_, casa_tables::TableError>>()?;
            Ok(RecordValue::new(fields))
        })
        .collect()
}

fn publish(mut edits: Vec<PreparedTableEdit<'_>>) -> Result<(), ObservationError> {
    let result = edits
        .iter_mut()
        .try_for_each(PreparedTableEdit::publish)
        .and_then(|()| {
            edits
                .iter_mut()
                .try_for_each(PreparedTableEdit::synchronize)
        });
    if let Err(error) = result {
        let recovery: Vec<_> = edits
            .into_iter()
            .rev()
            .filter_map(|edit| edit.restore().err())
            .collect();
        return if recovery.is_empty() {
            Err(storage(error))
        } else {
            Err(storage(casa_tables::TableError::Storage(format!(
                "{error}; row edit recovery failed: {recovery:?}"
            ))))
        };
    }
    Ok(())
}
