// SPDX-License-Identifier: LGPL-3.0-or-later
//! Append native acquisitions with unchanged metadata IDs and encoded cells.

use std::{fs, path::Path};

use casa_core::{RecordField, RecordValue, Value};
use casa_observation::ObservationError;
use casa_tables::{
    ArrayShapeContract, ColumnType, PreparedTableEdit, RecordAppendOptions, Table, TableOptions,
    TableUseLock, TableWriteLock,
    publication::{private_table_file_metadata, table_manager_file_sequence},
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
    encoded: Vec<&'static str>,
    // Drop locks in reverse acquisition order: geometry read locks first,
    // then the related POINTING write lock, then MAIN's write lock last.
    _geometry: Vec<TableUseLock>,
    pointing_lock: TableWriteLock,
    main_lock: TableWriteLock,
}

impl Msv2EncodedAppend {
    /// Reserve the target's ordinary, private MAIN and POINTING
    /// descriptors and manager headers before opening them.
    /// A missing, packed or aliased layout takes the streamed route.
    ///
    /// # Errors
    /// A storage entry cannot be inspected.
    pub fn opening_bytes(path: &Path) -> Result<Option<usize>, ObservationError> {
        let pointing = path.join("POINTING");
        let Some(main_managers) = private_manager_opening(path)? else {
            return Ok(None);
        };
        let Some(pointing_managers) = private_manager_opening(&pointing)? else {
            return Ok(None);
        };
        Ok(Some(
            description_bytes(path)
                .saturating_add(main_managers)
                .saturating_add(pointing_managers),
        ))
    }

    /// Bind to the openfromms metadata generation. A layout outside this
    /// encoded profile, or a layout that grew beyond the caller's opening
    /// reservation before the locks were taken, returns `None`.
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
        opening_bytes: usize,
    ) -> Result<Option<Self>, ObservationError> {
        let pointing_dir = path.join("POINTING");
        if path_is_symlink(path) || path_is_symlink(&pointing_dir) {
            return Ok(None);
        }
        let main_lock = TableWriteLock::acquire(path, 1).map_err(storage)?;
        let pointing_lock = main_lock
            .acquire_related_to_reread(&pointing_dir, 1)
            .map_err(storage)?;
        if Self::opening_bytes(path)?.is_none_or(|bytes| bytes > opening_bytes) {
            return Ok(None);
        }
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
                || path_is_symlink(&subtable)
                || Table::rows_on_disk(&subtable).map_err(storage)? != expected
            {
                return Ok(None);
            }
        }
        let Some(pointing_path) = subtable_path_from_main(&main, path, SubtableId::Pointing) else {
            return Ok(None);
        };
        if pointing_path != pointing_dir || path_is_symlink(&pointing_path) {
            return Ok(None);
        }
        if !pointing_lock.matches_table_path(&pointing_path) {
            return Err(storage(casa_tables::TableError::Storage(format!(
                "{} was replaced before opening",
                pointing_path.display()
            ))));
        }
        let pointing = pointing_lock
            .open_table(TableOptions::new(&pointing_path))
            .map_err(storage)?;
        if !pointing_lock.matches_table_path(&pointing_path) {
            return Err(storage(casa_tables::TableError::Storage(format!(
                "{} was replaced while opening",
                pointing_path.display()
            ))));
        }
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
            encoded,
            _geometry: geometry,
            pointing_lock,
            main_lock,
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

    /// The donor's staged scalar and UVW records are known from its row
    /// count before it is rendered. Use this with the target workspace to
    /// discard too-large prepared edits early.
    pub fn minimum_donor_row_bytes(donor_rows: usize) -> usize {
        record_bytes(donor_rows, 17)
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
        Ok(description_bytes(donor)
            .saturating_add(Self::minimum_donor_row_bytes(donor_rows))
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
        if path_is_symlink(donor) || path_is_symlink(&donor_pointing) {
            return Ok(false);
        }
        let _donor_main_lock = TableUseLock::hold_read(donor).map_err(storage)?;
        let _donor_pointing_lock = TableUseLock::hold_read(&donor_pointing).map_err(storage)?;
        let main = Table::open(TableOptions::new(donor)).map_err(storage)?;
        let pointing = Table::open(TableOptions::new(&donor_pointing)).map_err(storage)?;
        if !_donor_main_lock.matches_directory(donor)
            || !_donor_pointing_lock.matches_directory(&donor_pointing)
        {
            return Err(storage(casa_tables::TableError::Storage(format!(
                "donor {} changed while opening",
                donor.display()
            ))));
        }
        let layout = self
            .main
            .plan_encoded_array_append(&main, &self.encoded)
            .map_err(storage)?;
        if layout.columns().count() != self.encoded.len()
            || !same_columns(&self.main, &main)
            || !same_columns(&self.pointing, &pointing)
            || !same_measures(&self.main, &main)
            || !same_measures(&self.pointing, &pointing)
        {
            return Ok(false);
        }
        if private_manager_opening(self.main_lock.path())?.is_none()
            || private_manager_opening(self.pointing_lock.path())?.is_none()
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
        if !main.is_empty() {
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
        }
        if !edits.is_empty() {
            publish(edits)?;
        }
        Ok(true)
    }
}

fn path_is_symlink(path: &Path) -> bool {
    // Strip trailing separators and `.` components so POSIX `lstat("link/")`
    // inspects the link itself rather than following it into the target.
    let normalized: std::path::PathBuf = path.components().collect();
    fs::symlink_metadata(&normalized).is_ok_and(|metadata| metadata.file_type().is_symlink())
}

fn description_bytes(path: &Path) -> usize {
    ["POINTING", "OBSERVATION", "STATE"]
        .into_iter()
        .fold(table_opening_bytes(path), |bytes, table| {
            bytes.saturating_add(table_opening_bytes(&path.join(table)))
        })
}

fn private_manager_opening(path: &Path) -> Result<Option<usize>, ObservationError> {
    if path_is_symlink(path) || !path.join("table.dat").is_file() {
        return Ok(None);
    }
    let mut bytes = 0usize;
    let mut saw_table_dat = false;
    for entry in fs::read_dir(path).map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let name = entry.file_name();
        if name == "table.mf" {
            // The valid MultiFile layout shares one packed backing store
            // even though the descriptor reports ordinary manager kinds.
            return Ok(None);
        }
        if table_manager_file_sequence(&name).is_some()
            || name == "table.dat"
            || name == "table.lock"
        {
            let metadata = match private_table_file_metadata(&entry.path()) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => return Ok(None),
                Err(error) => return Err(storage(error)),
            };
            if name == "table.dat" {
                saw_table_dat = true;
            }
            // The manager's primary file holds the tiled shapes and row
            // mapping. The payloads use a suffix and stay on disk.
            if primary_manager_file(&name) {
                bytes = bytes.saturating_add(
                    usize::try_from(metadata.len())
                        .unwrap_or(usize::MAX)
                        .saturating_mul(8),
                );
            }
        }
    }
    Ok(saw_table_dat.then_some(bytes))
}

fn primary_manager_file(name: &std::ffi::OsStr) -> bool {
    name.to_str()
        .and_then(|name| name.strip_prefix("table.f"))
        .is_some_and(|seq| !seq.is_empty() && seq.bytes().all(|byte| byte.is_ascii_digit()))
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
        bytes = bytes.saturating_add(name.len().saturating_add(128));
        if primary_manager_file(&name) {
            bytes = bytes.saturating_add(size_if_present(&entry.path())?.saturating_mul(8));
        }
    }
    Ok(bytes)
}

fn encoded_profile(table: &Table, encoded: &[&str]) -> bool {
    let Some(schema) = table.schema() else {
        return false;
    };
    if schema.columns().len() != 17 + encoded.len()
        || !encoded.iter().all(|name| schema.contains_column(name))
        || !schema.contains_column("UVW")
    {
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
            matches!(column.column_type(), ColumnType::Array(_))
                && manager.dm_type == "TiledShapeStMan"
                && manager.columns.len() == 1
        } else if name == "UVW" {
            matches!(column.column_type(), ColumnType::Array(_))
                && matches!(
                    manager.dm_type.as_str(),
                    "StandardStMan" | "IncrementalStMan" | "TiledColumnStMan"
                )
        } else {
            matches!(column.column_type(), ColumnType::Scalar)
                && matches!(
                    manager.dm_type.as_str(),
                    "StandardStMan" | "IncrementalStMan"
                )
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

fn same_measures(left: &Table, right: &Table) -> bool {
    let Some(schema) = left.schema() else {
        return false;
    };
    schema.columns().iter().all(|column| {
        let name = column.name();
        ["QuantumUnits", "MEASINFO", "UNIT"].into_iter().all(|key| {
            left.column_keywords(name)
                .and_then(|record| record.get(key))
                == right
                    .column_keywords(name)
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
        .filter(|col| !encoded.contains(&col.name()))
        .collect();
    let names: Vec<_> = columns.iter().map(|col| col.name()).collect();
    let mut reader = table.row_accessor().prepare(&names)?;
    (0..table.row_count())
        .map(|row| {
            reader.load(row)?;
            let fields = columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    let value = match column.column_type() {
                        ColumnType::Array(_) => Value::Array(reader.array_at(index)?.clone()),
                        ColumnType::Scalar => Value::Scalar(reader.scalar_at(index)?.clone()),
                        ColumnType::Record => {
                            return Err(casa_tables::TableError::Storage(format!(
                                "encoded append does not support record column {}",
                                column.name()
                            )));
                        }
                    };
                    Ok(RecordField::new(column.name(), value))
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_core::{ArrayValue, Complex32, PrimitiveType};
    use casa_tables::{ColumnBinding, ColumnSchema, DataManagerKind, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    use super::*;

    fn shape_map(path: &Path, varying: bool) {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Complex32,
            Some(2),
        )])
        .unwrap();
        let mut main = Table::with_schema(schema);
        for row in 0..4096 {
            let channels = if varying { 1 + row % 16 } else { 1 };
            main.add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                    IxDyn(&[1, channels]),
                    Complex32::default(),
                ))),
            )]))
            .unwrap();
        }
        let bindings = HashMap::from([(
            "DATA".into(),
            ColumnBinding {
                data_manager: DataManagerKind::TiledShapeStMan,
                tile_shape: None,
            },
        )]);
        main.save_with_bindings(TableOptions::new(path), &bindings)
            .unwrap();
        let pointing = Table::with_schema(TableSchema::new(Vec::new()).unwrap());
        pointing
            .save(TableOptions::new(path.join("POINTING")))
            .unwrap();
    }

    #[test]
    fn opening_uses_cube_map_bytes_even_with_identical_descriptors() {
        let root = tempfile::tempdir().unwrap();
        let constant = root.path().join("single");
        let varying = root.path().join("mapped");
        shape_map(&constant, false);
        shape_map(&varying, true);
        let limit_before_headers = description_bytes(&varying);
        assert_eq!(description_bytes(&constant), limit_before_headers);
        let old_bytes = Msv2EncodedAppend::opening_bytes(&constant)
            .unwrap()
            .unwrap();
        let new_bytes = Msv2EncodedAppend::opening_bytes(&varying).unwrap().unwrap();
        let header_len = |path: &Path| {
            fs::read_dir(path)
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| primary_manager_file(&entry.file_name()))
                .map(|entry| entry.metadata().unwrap().len() as usize)
                .sum::<usize>()
        };
        let constant_header = header_len(&constant);
        let varying_header = header_len(&varying);
        assert!(varying_header > 32 << 10, "{varying_header}");
        assert_eq!(
            new_bytes - old_bytes,
            8 * (varying_header - constant_header)
        );
        assert!(new_bytes > limit_before_headers + (256 << 10));
        assert_eq!(
            Table::open(TableOptions::new(varying)).unwrap().row_count(),
            4096
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_and_opening_bytes_reject_symlink_without_locking_target() {
        use std::os::unix::fs::symlink;
        use std::path::PathBuf;

        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        shape_map(&target, false);
        let link = root.path().join("linked.ms");
        symlink(&target, &link).unwrap();
        let link_trailing = PathBuf::from(format!("{}/", link.display()));
        assert!(Msv2EncodedAppend::opening_bytes(&link).unwrap().is_none());
        assert!(
            Msv2EncodedAppend::opening_bytes(&link_trailing)
                .unwrap()
                .is_none()
        );

        let foreign = root.path().join("foreign_pointing");
        Table::with_schema(TableSchema::new(Vec::new()).unwrap())
            .save(TableOptions::new(&foreign))
            .unwrap();
        let ms = root.path().join("ms_with_symlink_pointing");
        shape_map(&ms, false);
        fs::remove_dir_all(ms.join("POINTING")).unwrap();
        symlink(&foreign, ms.join("POINTING")).unwrap();
        assert!(Msv2EncodedAppend::opening_bytes(&ms).unwrap().is_none());

        // `open` rejects symlinked MS (including trailing slash) or POINTING before locking.
        let generation = Msv2PackedGeneration::capture(&target).unwrap();
        let _ = fs::remove_file(foreign.join("table.lock"));
        assert!(
            Msv2EncodedAppend::open(&link, 4096, &generation, 0, 0, [false, false], usize::MAX)
                .unwrap()
                .is_none()
        );
        assert!(
            Msv2EncodedAppend::open(
                &link_trailing,
                4096,
                &generation,
                0,
                0,
                [false, false],
                usize::MAX
            )
            .unwrap()
            .is_none()
        );
        assert!(
            Msv2EncodedAppend::open(&ms, 4096, &generation, 0, 0, [false, false], usize::MAX)
                .unwrap()
                .is_none()
        );
        assert!(
            !foreign.join("table.lock").exists(),
            "open() must not lock through a symlinked POINTING directory"
        );
    }

    #[test]
    fn encoded_profile_validates_encoded_presence_and_column_types() {
        let root = tempfile::tempdir().unwrap();
        let encoded = ["DATA", "FLAG", "FLAG_CATEGORY", "WEIGHT", "SIGMA"];

        // 22 columns total (17 + 5) but missing FLAG_CATEGORY (replaced by extra scalar).
        let mut missing_encoded_cols: Vec<ColumnSchema> = (0..17)
            .map(|k| ColumnSchema::scalar(format!("S{k}"), PrimitiveType::Int32))
            .collect();
        missing_encoded_cols.push(ColumnSchema::array_fixed(
            "UVW",
            PrimitiveType::Float64,
            vec![3],
        ));
        for name in ["DATA", "FLAG", "WEIGHT", "SIGMA"] {
            missing_encoded_cols.push(ColumnSchema::array_variable(
                name,
                PrimitiveType::Float32,
                Some(2),
            ));
        }
        let path_missing = root.path().join("missing_encoded");
        let bindings: HashMap<String, ColumnBinding> = ["DATA", "FLAG", "WEIGHT", "SIGMA"]
            .into_iter()
            .map(|n| {
                (
                    n.into(),
                    ColumnBinding {
                        data_manager: DataManagerKind::TiledShapeStMan,
                        tile_shape: None,
                    },
                )
            })
            .collect();
        Table::with_schema(TableSchema::new(missing_encoded_cols).unwrap())
            .save_with_bindings(TableOptions::new(&path_missing), &bindings)
            .unwrap();
        let table_missing = Table::open(TableOptions::new(&path_missing)).unwrap();
        assert!(!encoded_profile(&table_missing, &encoded));

        // 22 columns with all 5 encoded + UVW, but one of the 16 others is an Array column.
        let mut extra_array_cols: Vec<ColumnSchema> = (0..15)
            .map(|k| ColumnSchema::scalar(format!("S{k}"), PrimitiveType::Int32))
            .collect();
        extra_array_cols.push(ColumnSchema::array_variable(
            "EXTRA_ARR",
            PrimitiveType::Float32,
            Some(1),
        ));
        extra_array_cols.push(ColumnSchema::array_fixed(
            "UVW",
            PrimitiveType::Float64,
            vec![3],
        ));
        for name in encoded {
            extra_array_cols.push(ColumnSchema::array_variable(
                name,
                PrimitiveType::Float32,
                Some(2),
            ));
        }
        let path_extra = root.path().join("extra_array");
        let bindings: HashMap<String, ColumnBinding> = encoded
            .into_iter()
            .map(|n| {
                (
                    n.into(),
                    ColumnBinding {
                        data_manager: DataManagerKind::TiledShapeStMan,
                        tile_shape: None,
                    },
                )
            })
            .collect();
        Table::with_schema(TableSchema::new(extra_array_cols).unwrap())
            .save_with_bindings(TableOptions::new(&path_extra), &bindings)
            .unwrap();
        let table_extra = Table::open(TableOptions::new(&path_extra)).unwrap();
        assert!(!encoded_profile(&table_extra, &encoded));
    }

    #[test]
    fn same_measures_checks_visibility_units_and_optional_pointing_columns() {
        let root = tempfile::tempdir().unwrap();
        let make = |dir: &str, col: &str, key: &str, val: &str| {
            let path = root.path().join(dir);
            let mut table = Table::with_schema(
                TableSchema::new(vec![ColumnSchema::array_variable(
                    col,
                    PrimitiveType::Float64,
                    Some(2),
                )])
                .unwrap(),
            );
            table.set_column_keywords(
                col,
                RecordValue::new(vec![RecordField::new(
                    key,
                    Value::Scalar(casa_core::ScalarValue::String(val.to_string())),
                )]),
            );
            table.save(TableOptions::new(&path)).unwrap();
            Table::open(TableOptions::new(&path)).unwrap()
        };
        let jy = make("jy", "DATA", "UNIT", "Jy");
        let k = make("k", "DATA", "UNIT", "K");
        assert!(same_measures(&jy, &jy));
        assert!(!same_measures(&jy, &k));

        let rad = make("rad", "POINTING_OFFSET", "QuantumUnits", "rad");
        let deg = make("deg", "POINTING_OFFSET", "QuantumUnits", "deg");
        assert!(!same_measures(&rad, &deg));
    }

    #[test]
    fn private_manager_opening_rejects_multifile_and_hardlinked_control() {
        let root = tempfile::tempdir().unwrap();
        let mf = root.path().join("mf");
        shape_map(&mf, false);
        fs::write(mf.join("table.mf"), b"packed").unwrap();
        assert!(private_manager_opening(&mf).unwrap().is_none());

        #[cfg(unix)]
        {
            let linked = root.path().join("hardlinked");
            shape_map(&linked, false);
            fs::hard_link(linked.join("table.dat"), root.path().join("alias.dat")).unwrap();
            assert!(private_manager_opening(&linked).unwrap().is_none());
        }
    }

    #[test]
    fn append_skips_empty_donor_main_without_error() {
        use std::collections::BTreeMap;

        use crate::builder::MeasurementSetBuilder;
        use crate::observation_io::creation::msv2_writer::{
            Msv2MainWriter, msv2_array_columns, msv2_main_plan,
        };
        use crate::write_session::{MeasurementSetWritePlan, standard_main_scalar_column_plans};
        use crate::{MeasurementSet, OptionalMainColumn, SubtableColumnOverrides};

        let make_ms = |path: &Path, rows: usize| {
            let mut ms = MeasurementSet::create_staged(
                path,
                MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
            )
            .unwrap();
            let by_shape = BTreeMap::from([((2usize, 1usize), rows.max(1))]);
            let cols = msv2_array_columns(&by_shape, &["DATA"], "", 1).unwrap();
            let resources = MeasurementSetWritePlan::variable_array_creation_resources(
                cols.len(),
                standard_main_scalar_column_plans().len(),
                4096,
            )
            .unwrap();
            let plan = msv2_main_plan(rows, cols, resources).unwrap();
            let mut writer = Msv2MainWriter::start(path, plan).unwrap();
            if rows > 0 {
                let s = &mut writer.session;
                let data_col = s.array_column("DATA").unwrap();
                let flag_col = s.array_column("FLAG").unwrap();
                let fc_col = s.array_column("FLAG_CATEGORY").unwrap();
                let uvw_col = s.array_column("UVW").unwrap();
                let w_col = s.array_column("WEIGHT").unwrap();
                let sig_col = s.array_column("SIGMA").unwrap();
                s.push_complex32_rows(
                    data_col,
                    &[2, 1],
                    rows,
                    &vec![Complex32::default(); 2 * rows],
                )
                .unwrap();
                s.push_bool_rows(flag_col, &[2, 1], rows, &vec![false; 2 * rows])
                    .unwrap();
                s.push_undefined_rows(fc_col, rows).unwrap();
                s.push_f64_rows(uvw_col, &[3], rows, &vec![0.0; 3 * rows])
                    .unwrap();
                s.push_f32_rows(w_col, &[2], rows, &vec![1.0; 2 * rows])
                    .unwrap();
                s.push_f32_rows(sig_col, &[2], rows, &vec![1.0; 2 * rows])
                    .unwrap();
                for name in [
                    "ANTENNA1",
                    "ANTENNA2",
                    "ARRAY_ID",
                    "DATA_DESC_ID",
                    "FEED1",
                    "FEED2",
                    "FIELD_ID",
                    "OBSERVATION_ID",
                    "PROCESSOR_ID",
                    "SCAN_NUMBER",
                    "STATE_ID",
                ] {
                    let col = s.scalar_column(name).unwrap();
                    s.push_repeated_scalar(col, Some(casa_core::ScalarValue::Int32(0)), rows)
                        .unwrap();
                }
                for name in ["EXPOSURE", "INTERVAL", "TIME", "TIME_CENTROID"] {
                    let col = s.scalar_column(name).unwrap();
                    s.push_repeated_scalar(col, Some(casa_core::ScalarValue::Float64(0.0)), rows)
                        .unwrap();
                }
                let flag_row = s.scalar_column("FLAG_ROW").unwrap();
                s.push_repeated_scalar(flag_row, Some(casa_core::ScalarValue::Bool(false)), rows)
                    .unwrap();
            }
            writer
                .finish_with_subtables(&mut ms, &SubtableColumnOverrides::default())
                .unwrap();
        };

        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target.ms");
        let donor = root.path().join("donor.ms");
        make_ms(&target, 1);

        // Build a matching 0-row donor MAIN + POINTING with identical schema,
        // column keywords, and TiledShapeStMan bindings.
        let target_main = Table::open(TableOptions::new(&target)).unwrap();
        let target_schema = target_main.schema().unwrap().clone();
        let mut donor_main = Table::with_schema(target_schema.clone());
        for col in target_schema.columns() {
            if let Some(kw) = target_main.column_keywords(col.name()) {
                donor_main.set_column_keywords(col.name(), kw.clone());
            }
        }
        let bindings: HashMap<String, ColumnBinding> =
            ["DATA", "FLAG", "FLAG_CATEGORY", "WEIGHT", "SIGMA"]
                .into_iter()
                .map(|name| {
                    (
                        name.into(),
                        ColumnBinding {
                            data_manager: DataManagerKind::TiledShapeStMan,
                            tile_shape: None,
                        },
                    )
                })
                .collect();
        donor_main
            .save_with_bindings(TableOptions::new(&donor), &bindings)
            .unwrap();
        let target_pointing = Table::open(TableOptions::new(target.join("POINTING"))).unwrap();
        let pointing_schema = target_pointing.schema().unwrap().clone();
        let mut donor_pointing = Table::with_schema(pointing_schema.clone());
        for col in pointing_schema.columns() {
            if let Some(kw) = target_pointing.column_keywords(col.name()) {
                donor_pointing.set_column_keywords(col.name(), kw.clone());
            }
        }
        donor_pointing
            .save(TableOptions::new(donor.join("POINTING")))
            .unwrap();

        let generation = Msv2PackedGeneration::capture(&target).unwrap();
        let opening = Msv2EncodedAppend::opening_bytes(&target).unwrap().unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            use std::path::PathBuf;

            let donor_link = root.path().join("donor_link.ms");
            symlink(&donor, &donor_link).unwrap();
            let donor_link_slash = PathBuf::from(format!("{}/", donor_link.display()));
            let _ = fs::remove_file(donor.join("table.lock"));
            let append =
                Msv2EncodedAppend::open(&target, 1, &generation, 0, 0, [false, false], opening)
                    .unwrap()
                    .expect("target matches encoded profile");
            assert!(!append.append(&donor_link_slash).unwrap());
            assert!(
                !donor.join("table.lock").exists(),
                "append() must reject symlinked donor before acquiring read lock"
            );
        }

        let append =
            Msv2EncodedAppend::open(&target, 1, &generation, 0, 0, [false, false], opening)
                .unwrap()
                .expect("target matches encoded profile");
        assert!(append.append(&donor).unwrap());
        assert_eq!(
            Table::open(TableOptions::new(&target)).unwrap().row_count(),
            1
        );
    }
}
