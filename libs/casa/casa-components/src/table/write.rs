// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing a component list as CASA's `createTable` and `writeTable` do: a
//! new table is staged and published complete, and an existing one is
//! rewritten in place under its write lock (ADR-0008).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use casa_core::{ArrayValue, RecordValue, Value};
use casa_measures::table_measures::{MeasureType, TableMeasDesc};
use casa_tables::table_quantum::TableQuantumDesc;
use casa_tables::{
    ColumnBinding, DataManagerKind, Table, TableError, TableInfo, TableOptions, TableWriteLock,
};

use super::measures::casacore_angles;
use super::spectral_record::spectral_record;
use super::{
    DIRECTION_ERROR, DIRECTION_ERROR_UNITS, DIRECTION_FRAME, FLUX, FLUX_ERROR, FLUX_POLARISATION,
    FLUX_UNIT, FREQUENCY_ERROR, FREQUENCY_ERROR_UNITS, FREQUENCY_FRAME, LABEL, OPTIONAL_PARAMETERS,
    OPTIONAL_PARAMETERS_TILE, REFERENCE_DIRECTION, REFERENCE_FREQUENCY, SHAPE, SHAPE_ERROR,
    SHAPE_PARAMETERS, SPECTRAL_ERROR, SPECTRAL_PARAMETERS, SPECTRAL_RECORD, SPECTRUM_SHAPE,
    TABLE_INFO_README, TABLE_INFO_TYPE, component_list_schema, field, real, reals, string,
};
use crate::component::SkyComponent;
use crate::component_type::ShapeType;
use crate::error::{ComponentError, ComponentListError};
use crate::list::ComponentList;

static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// Whether `path` already has a directory entry, including a dangling symlink.
fn path_exists(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}

/// Write `list` as a new component-list table at `path`.
pub(crate) fn write_component_list(
    list: &ComponentList,
    path: &Path,
    spectral_records: &BTreeMap<usize, RecordValue>,
) -> Result<(), ComponentListError> {
    if path_exists(path) {
        return Err(ComponentListError::Exists(path.to_path_buf()));
    }
    let staging = staged(list, path, spectral_records)?;
    publish(&staging, path)
}

/// Rewrite the component-list table at `path` with `list`, as CASA's
/// `writeTable` rewrites a list it has open for update: in place, under
/// casacore's write lock on the table (ADR-0008). The lock is waited for
/// while another process holds it, and the table keeps its directory and
/// `table.lock`, so a process holding it open re-reads it when the write is
/// announced. A table that does not exist is created, as a new one is.
pub(crate) fn rewrite_component_list(
    list: &ComponentList,
    path: &Path,
    spectral_records: &BTreeMap<usize, RecordValue>,
) -> Result<(), ComponentListError> {
    if !path_exists(path) {
        return write_component_list(list, path, spectral_records);
    }
    let table_error = |source| ComponentListError::Table {
        path: path.to_path_buf(),
        source,
    };
    let optional_parameters = has_limb_darkened_disk(list);
    // Built first, so that a component CASA could not write is refused
    // before the table is locked or touched.
    let mut table = build_table(list, path, spectral_records, optional_parameters)?;
    // Rewriting replaces every row from memory and re-reads table keywords
    // under the lock, so a write published while waiting is not stale.
    let lock = TableWriteLock::acquire_to_reread(path, 0).map_err(table_error)?;
    // Read the current keyword record only after acquiring the write lock:
    // another writer may have updated it since this list was opened. CASA's
    // writeTable replaces the component rows without dropping those values.
    let existing = Table::open_metadata_only(TableOptions::new(path)).map_err(table_error)?;
    *table.keywords_mut() = existing.keywords().clone();
    let saved = save(&mut table, path, optional_parameters, Some(&lock));
    let released = lock.release();
    saved.and(released).map_err(table_error)
}

/// `list` built and saved as a table in a staging directory beside `path`.
fn staged(
    list: &ComponentList,
    path: &Path,
    spectral_records: &BTreeMap<usize, RecordValue>,
) -> Result<PathBuf, ComponentListError> {
    let optional_parameters = has_limb_darkened_disk(list);
    let mut table = build_table(list, path, spectral_records, optional_parameters)?;
    let staging = prepare_staging(path)?;
    let saved = save(&mut table, &staging, optional_parameters, None);
    if let Err(source) = saved {
        let _ = fs::remove_dir_all(&staging);
        return Err(ComponentListError::Table {
            path: path.to_path_buf(),
            source,
        });
    }
    Ok(staging)
}

/// CASA describes `Optional_Parameters` once a limb-darkened disk has been
/// added to the list.
fn has_limb_darkened_disk(list: &ComponentList) -> bool {
    list.iter()
        .any(|component| component.shape().shape_type() == ShapeType::LimbDarkenedDisk)
}

/// The in-memory table: `createTable`'s description, keywords and table
/// info, and one row per component as `writeTable` fills it.
fn build_table(
    list: &ComponentList,
    path: &Path,
    spectral_records: &BTreeMap<usize, RecordValue>,
    optional_parameters: bool,
) -> Result<Table, ComponentListError> {
    let table_error = |source| ComponentListError::Table {
        path: path.to_path_buf(),
        source,
    };
    let mut table = Table::with_schema(component_list_schema(optional_parameters));
    table.set_info(TableInfo {
        table_type: TABLE_INFO_TYPE.to_string(),
        sub_type: String::new(),
        readme: TABLE_INFO_README
            .iter()
            .map(|line| (*line).to_string())
            .collect(),
    });
    write_measure_keywords(&mut table).map_err(table_error)?;
    for (index, component) in list.iter().enumerate() {
        let mut row = component_row(component, optional_parameters).map_err(|source| {
            ComponentListError::Unwritable {
                path: path.to_path_buf(),
                index,
                source,
            }
        })?;
        if let Some(record) = spectral_records.get(&index) {
            row.upsert(SPECTRAL_RECORD, Value::Record(record.clone()));
        }
        table.add_row(row).map_err(table_error)?;
    }
    Ok(table)
}

/// The measure and quantum keywords `createTable` writes, in its order:
/// casacore's `TableMeasDesc::write` puts `QuantumUnits` before `MEASINFO`,
/// and the error columns name their units columns (`VariableUnits`).
fn write_measure_keywords(table: &mut Table) -> Result<(), TableError> {
    TableQuantumDesc::with_units(REFERENCE_DIRECTION, &["rad", "rad"]).write(table)?;
    TableMeasDesc::new_variable_string(
        REFERENCE_DIRECTION,
        MeasureType::Direction,
        DIRECTION_FRAME,
    )
    .write(table)?;
    TableQuantumDesc::with_variable_units(DIRECTION_ERROR, DIRECTION_ERROR_UNITS).write(table)?;
    TableQuantumDesc::with_units(REFERENCE_FREQUENCY, &["Hz"]).write(table)?;
    TableMeasDesc::new_variable_string(
        REFERENCE_FREQUENCY,
        MeasureType::Frequency,
        FREQUENCY_FRAME,
    )
    .write(table)?;
    TableQuantumDesc::with_variable_units(FREQUENCY_ERROR, FREQUENCY_ERROR_UNITS).write(table)
}

/// One row, as `writeTable` fills it for `component`.
fn component_row(
    component: &SkyComponent,
    optional_parameters: bool,
) -> Result<RecordValue, ComponentError> {
    let flux = component.flux();
    let shape = component.shape();
    let direction_error = shape.direction_error();
    let spectrum = component.spectrum();
    let frequency = spectrum.reference_frequency();
    let frequency_error = spectrum.reference_frequency_error();
    let mut fields = vec![
        field(
            FLUX,
            Value::Array(ArrayValue::from_complex64_vec(flux.values().to_vec())),
        ),
        field(FLUX_UNIT, string(flux.unit().name())),
        field(FLUX_POLARISATION, string(flux.polarisation().casa_name())),
        field(
            FLUX_ERROR,
            Value::Array(ArrayValue::from_complex64_vec(flux.errors().to_vec())),
        ),
        field(SHAPE, string(shape.shape_type().casa_name())),
        field(
            REFERENCE_DIRECTION,
            reals(casacore_angles(shape.reference_direction()).to_vec()),
        ),
        field(
            DIRECTION_FRAME,
            string(shape.reference_direction().refer().as_str()),
        ),
        // `writeTable` puts the latitude error first.
        field(
            DIRECTION_ERROR,
            reals(vec![
                direction_error.latitude().value(),
                direction_error.longitude().value(),
            ]),
        ),
        field(
            DIRECTION_ERROR_UNITS,
            Value::Array(ArrayValue::from_string_vec(vec![
                direction_error.latitude().unit().name().to_string(),
                direction_error.longitude().unit().name().to_string(),
            ])),
        ),
        field(SHAPE_PARAMETERS, reals(shape.parameters())),
        field(SHAPE_ERROR, reals(shape.errors())),
        field(SPECTRUM_SHAPE, string(spectrum.spectral_type().casa_name())),
        field(REFERENCE_FREQUENCY, real(frequency.hz())),
        field(FREQUENCY_FRAME, string(frequency.refer().as_str())),
        field(FREQUENCY_ERROR, real(frequency_error.value())),
        field(FREQUENCY_ERROR_UNITS, string(frequency_error.unit().name())),
        field(SPECTRAL_PARAMETERS, reals(spectrum.parameters())),
        field(SPECTRAL_ERROR, reals(spectrum.errors())),
        field(LABEL, string(component.label())),
    ];
    // CASA fills Optional_Parameters only for limb-darkened disks, leaving the
    // other rows' cells undefined. An empty vector is left undefined too: CASA
    // reads a defined cell's first value as the exponent.
    if optional_parameters
        && shape.shape_type() == ShapeType::LimbDarkenedDisk
        && !component.optional_parameters().is_empty()
    {
        fields.push(field(
            OPTIONAL_PARAMETERS,
            reals(component.optional_parameters().to_vec()),
        ));
    }
    fields.push(field(
        SPECTRAL_RECORD,
        Value::Record(spectral_record(spectrum)?),
    ));
    Ok(RecordValue::new(fields))
}

/// Save into `staging`: every column in one `StandardStMan`, as CASA's
/// default binding, and `Optional_Parameters` in a `TiledCellStMan` with
/// one-element tiles, as `createTable` binds it.
fn save(
    table: &mut Table,
    staging: &Path,
    optional_parameters: bool,
    lock: Option<&TableWriteLock>,
) -> Result<(), TableError> {
    let mut bindings = HashMap::new();
    if optional_parameters {
        bindings.insert(
            OPTIONAL_PARAMETERS.to_string(),
            ColumnBinding {
                data_manager: DataManagerKind::TiledCellStMan,
                tile_shape: Some(OPTIONAL_PARAMETERS_TILE.to_vec()),
            },
        );
    }
    table
        .prepare_write()
        .using_write_lock(lock)
        .save_with_bindings(
            TableOptions::new(staging).with_data_manager(DataManagerKind::StandardStMan),
            &bindings,
        )
}

/// Reserve a staging directory beside `path` (ADR-0008: a new table is built
/// out of sight and published complete).
fn prepare_staging(path: &Path) -> Result<PathBuf, ComponentListError> {
    let publish_error = |reason: String| ComponentListError::Publish {
        path: path.to_path_buf(),
        reason,
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path
        .file_name()
        .ok_or_else(|| publish_error("the output path must name a table".to_string()))?
        .to_string_lossy();
    let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let staging = parent.join(format!(
        ".{name}.casa-rs-incomplete-{}-{seq}",
        std::process::id()
    ));
    fs::create_dir(&staging).map_err(|error| {
        publish_error(format!(
            "cannot reserve staging path {} (an interrupted or concurrent write may exist): {error}",
            staging.display()
        ))
    })?;
    Ok(staging)
}

/// Move the finished table into place, refusing a destination that
/// appeared meanwhile.
fn publish(staging: &Path, path: &Path) -> Result<(), ComponentListError> {
    if path_exists(path) {
        let _ = fs::remove_dir_all(staging);
        return Err(ComponentListError::Exists(path.to_path_buf()));
    }
    fs::rename(staging, path).map_err(|error| {
        let _ = fs::remove_dir_all(staging);
        ComponentListError::Publish {
            path: path.to_path_buf(),
            reason: format!("cannot publish {}: {error}", staging.display()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flux::Flux;
    use crate::shape::{ComponentShape, Ellipse, EllipseErrors, ShapeKind};
    use crate::spectrum::{SpectralKind, SpectralModel, TabularSpectrum};
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};

    #[cfg(unix)]
    #[test]
    fn write_refuses_dangling_symlink_as_exists_without_leaving_staging() {
        let scratch = tempfile::tempdir().expect("scratch");
        let link = scratch.path().join("dangling.cl");
        std::os::unix::fs::symlink(scratch.path().join("nowhere"), &link).expect("symlink");
        let err = ComponentList::new().write_table(&link).unwrap_err();
        assert!(matches!(err, ComponentListError::Exists(_)), "{err}");
        let entries: Vec<_> = fs::read_dir(scratch.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, ["dangling.cl"]);
    }

    #[test]
    fn unwritable_component_refuses_before_touching_existing_or_creating_staging() {
        let scratch = tempfile::tempdir().expect("scratch");
        let path = scratch.path().join("bad.cl");
        let mut bad = ComponentList::new();
        bad.push(SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000)),
            SpectralModel::new(
                MFrequency::new(1.4e9, FrequencyRef::LSRK),
                SpectralKind::Tabular(
                    TabularSpectrum::new(
                        FrequencyRef::BARY,
                        vec![1.0e9, 2.0e9],
                        vec![[1.0, 0.0, 0.0, 0.0]; 2],
                    )
                    .unwrap(),
                ),
            ),
        ));
        assert!(matches!(
            bad.write_table(&path),
            Err(ComponentListError::Unwritable { index: 0, .. })
        ));
        assert!(fs::read_dir(scratch.path()).unwrap().next().is_none());

        // Existing table remains untouched when rewrite is refused.
        let mut good = ComponentList::new();
        good.push(SkyComponent::new(
            Flux::stokes_jy(2.5, 0.0, 0.0, 0.0),
            ComponentShape::new(
                MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
                ShapeKind::LimbDarkenedDisk {
                    axes: Ellipse::new(2.0e-4, 1.0e-4, 0.0).unwrap(),
                    errors: EllipseErrors::default(),
                },
            )
            .unwrap(),
            SpectralModel::constant(MFrequency::new(1.4e9, FrequencyRef::LSRK)),
        ));
        good.write_table(&path).expect("write good");
        assert!(matches!(
            bad.rewrite_table(&path),
            Err(ComponentListError::Unwritable { index: 0, .. })
        ));
        let back = ComponentList::read_table(&path).expect("read unchanged");
        assert_eq!(back.get(0).unwrap().flux().values()[0].re, 2.5);
    }
}
