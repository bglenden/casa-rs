// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reading a component list as `ComponentList::readTable` does.

use std::path::Path;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::MeasureType;
use casa_tables::{Table, TableOptions};
use num_complex::Complex64;

use super::measures::{
    MeasureColumn, QuantumColumn, array_f64, cell, cell_error, fixed_real_array, quantity,
    scalar_f64,
};
use super::spectral_record::apply_spectral_record;
use super::{
    DIRECTION_ERROR, FLUX, FLUX_ERROR, FLUX_POLARISATION, FLUX_UNIT, FREQUENCY_ERROR, LABEL,
    OPTIONAL_PARAMETERS, REFERENCE_DIRECTION, REFERENCE_FREQUENCY, SHAPE, SHAPE_ERROR,
    SHAPE_PARAMETERS, SPECTRAL_ERROR, SPECTRAL_PARAMETERS, SPECTRAL_RECORD, SPECTRUM_SHAPE,
};
use crate::component::SkyComponent;
use crate::component_type::{Polarisation, ShapeType, SpectralType};
use crate::error::{ComponentError, ComponentListError};
use crate::flux::Flux;
use crate::list::ComponentList;
use crate::shape::{ComponentShape, DirectionError};
use crate::spectrum::{SpectralKind, SpectralModel};

/// The columns `readTable` attaches unconditionally; a table without one is
/// not a component list.
const REQUIRED_COLUMNS: [&str; 10] = [
    FLUX,
    FLUX_UNIT,
    FLUX_POLARISATION,
    SHAPE,
    REFERENCE_DIRECTION,
    SHAPE_PARAMETERS,
    SPECTRUM_SHAPE,
    REFERENCE_FREQUENCY,
    SPECTRAL_PARAMETERS,
    LABEL,
];

/// Bytes charged to a row while it lives materialized in memory (used for one
/// active batch when batched, or all rows when unbatched).
const READ_ROW_BYTES: u64 = 10 * 1024;

/// Bytes charged per formed `SkyComponent` beside variable payloads covered
/// by the table's files (`size_of::<SkyComponent>()` plus fixed strings and
/// allocator overhead).
const FORMED_COMPONENT_BYTES: u64 = 1024;

/// Keep the source rows for at most this many components at a time.
const READ_BATCH_ROWS: usize = 256;

/// Read the component list at `path`.
pub(crate) fn read_component_list(path: &Path) -> Result<ComponentList, ComponentListError> {
    let table = open(path)?;
    let layout = ListLayout::attach(&table, path)?;
    let count = table.row_count();
    let can_batch = count > READ_BATCH_ROWS
        && table
            .can_project_rows()
            .map_err(|source| ComponentListError::Table {
                path: path.to_path_buf(),
                source,
            })?;
    let mut components = Vec::with_capacity(count.min(READ_BATCH_ROWS));
    if !can_batch {
        let reader = ListReader {
            table: &table,
            path,
            layout: &layout,
        };
        for row in 0..count {
            components.push(reader.component(row)?);
        }
        return Ok(components.into());
    }
    let mut indices = Vec::with_capacity(READ_BATCH_ROWS);
    for start in (0..count).step_by(READ_BATCH_ROWS) {
        indices.clear();
        indices.extend(start..(start + READ_BATCH_ROWS).min(count));
        let batch = table
            .to_memory_rows(&indices)
            .map_err(|source| ComponentListError::Table {
                path: path.to_path_buf(),
                source,
            })?;
        let reader = ListReader {
            table: &batch,
            path,
            layout: &layout,
        };
        for row in 0..indices.len() {
            let component = reader.component(row).map_err(|mut error| {
                match &mut error {
                    ComponentListError::Cell { row, .. }
                    | ComponentListError::Component { row, .. } => *row += start,
                    _ => {}
                }
                error
            })?;
            components.push(component);
        }
    }
    Ok(components.into())
}

/// The most reading the list at `path` holds: retained metadata, the formed
/// components, one active batch (or all rows if unbatched), and file payloads.
pub(crate) fn read_bytes(path: &Path) -> Result<u64, ComponentListError> {
    let table_error = |source| ComponentListError::Table {
        path: path.to_path_buf(),
        source,
    };
    let table = Table::open(TableOptions::new(path)).map_err(table_error)?;
    let rows = table.row_count() as u64;
    let on_disk: u64 = std::fs::read_dir(path)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok()?.metadata().ok())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.len())
        .fold(0u64, u64::saturating_add);
    let retained = table.retained_read_metadata_bytes().unwrap_or(0) as u64;
    let can_batch =
        rows > READ_BATCH_ROWS as u64 && table.can_project_rows().map_err(table_error)?;
    if can_batch {
        Ok(retained
            .saturating_mul(2)
            .saturating_add(rows.saturating_mul(FORMED_COMPONENT_BYTES))
            .saturating_add((READ_BATCH_ROWS as u64).saturating_mul(READ_ROW_BYTES))
            .saturating_add(on_disk.saturating_mul(2)))
    } else {
        Ok(retained
            .saturating_add(rows.saturating_mul(READ_ROW_BYTES))
            .saturating_add(on_disk.saturating_mul(2)))
    }
}

/// Open the table read-only, holding casacore's read lock while it is read
/// (CASA opens it with the default `AutoLocking`).
fn open(path: &Path) -> Result<Table, ComponentListError> {
    let table_error = |source| ComponentListError::Table {
        path: path.to_path_buf(),
        source,
    };
    #[cfg(unix)]
    {
        use casa_tables::{LockMode, LockOptions};
        Table::open_with_lock(
            TableOptions::new(path),
            LockOptions::new(LockMode::AutoLocking),
        )
        .map_err(table_error)
    }
    #[cfg(not(unix))]
    {
        Table::open(TableOptions::new(path)).map_err(table_error)
    }
}

/// The optional columns: old component lists lack the error columns and
/// `Spectral_Record`, and only lists with a limb-darkened disk have
/// `Optional_Parameters`.
struct OptionalColumns {
    flux_error: bool,
    direction_error: Option<QuantumColumn>,
    shape_error: bool,
    frequency_error: Option<QuantumColumn>,
    spectral_error: bool,
    spectral_record: bool,
    optional_parameters: bool,
}

/// Schema-derived column metadata attached once per table and reused across
/// projected row batches.
struct ListLayout {
    direction: MeasureColumn,
    frequency: MeasureColumn,
    optional: OptionalColumns,
}

impl ListLayout {
    fn attach(table: &Table, path: &Path) -> Result<Self, ComponentListError> {
        let has = |column: &str| {
            table
                .schema()
                .is_some_and(|schema| schema.contains_column(column))
        };
        if let Some(column) = REQUIRED_COLUMNS.into_iter().find(|column| !has(column)) {
            return Err(ComponentListError::MissingColumn {
                path: path.to_path_buf(),
                column,
            });
        }
        let direction_error = has(DIRECTION_ERROR)
            .then(|| QuantumColumn::attach(table, path, DIRECTION_ERROR))
            .transpose()?;
        let frequency_error = has(FREQUENCY_ERROR)
            .then(|| QuantumColumn::attach(table, path, FREQUENCY_ERROR))
            .transpose()?;
        Ok(Self {
            direction: MeasureColumn::attach(
                table,
                path,
                REFERENCE_DIRECTION,
                MeasureType::Direction,
            )?,
            frequency: MeasureColumn::attach(
                table,
                path,
                REFERENCE_FREQUENCY,
                MeasureType::Frequency,
            )?,
            optional: OptionalColumns {
                flux_error: has(FLUX_ERROR),
                direction_error,
                shape_error: has(SHAPE_ERROR),
                frequency_error,
                spectral_error: has(SPECTRAL_ERROR),
                spectral_record: has(SPECTRAL_RECORD),
                optional_parameters: has(OPTIONAL_PARAMETERS),
            },
        })
    }
}

struct ListReader<'a> {
    table: &'a Table,
    path: &'a Path,
    layout: &'a ListLayout,
}

impl<'a> ListReader<'a> {
    /// The component in `row`, built in `readTable`'s order.
    fn component(&self, row: usize) -> Result<SkyComponent, ComponentListError> {
        let flux = self.flux(row)?;
        let shape = self.shape(row)?;
        let spectrum = self.spectrum(row)?;
        let mut component =
            SkyComponent::new(flux, shape, spectrum).with_label(self.string(row, LABEL)?);
        if self.layout.optional.optional_parameters
            && component.shape().shape_type() == ShapeType::LimbDarkenedDisk
            && self.defined(row, OPTIONAL_PARAMETERS)?
        {
            component.set_optional_parameters(self.reals(row, OPTIONAL_PARAMETERS)?);
        }
        Ok(component)
    }

    fn flux(&self, row: usize) -> Result<Flux, ComponentListError> {
        let values = self.complex4(row, FLUX)?;
        let unit = self.string(row, FLUX_UNIT)?;
        let polarisation = Polarisation::parse_casa(&self.string(row, FLUX_POLARISATION)?)
            .map_err(|source| self.refused(row, source))?;
        let mut flux =
            Flux::new(values, &unit, polarisation).map_err(|source| self.refused(row, source))?;
        if self.layout.optional.flux_error {
            flux.set_errors(self.complex4(row, FLUX_ERROR)?);
        }
        Ok(flux)
    }

    fn shape(&self, row: usize) -> Result<ComponentShape, ComponentListError> {
        let shape_type = ShapeType::parse_casa(&self.string(row, SHAPE)?)
            .map_err(|source| self.refused(row, source))?;
        let direction = self
            .layout
            .direction
            .direction(self.table, self.path, row)?;
        let parameters = self.reals(row, SHAPE_PARAMETERS)?;
        let errors = if self.layout.optional.shape_error {
            Some(self.reals(row, SHAPE_ERROR)?)
        } else {
            None
        };
        if shape_type != ShapeType::Point {
            let what = shape_type.casa_name();
            if parameters.len() != 3 {
                return Err(self.refused(
                    row,
                    ComponentError::ParameterCount {
                        what,
                        expected: 3,
                        actual: parameters.len(),
                    },
                ));
            }
            if let Some(errors) = &errors {
                if errors.len() != 3 {
                    return Err(self.refused(
                        row,
                        ComponentError::ParameterCount {
                            what,
                            expected: 3,
                            actual: errors.len(),
                        },
                    ));
                }
                for &error in errors {
                    if !error.is_finite() || error < 0.0 {
                        return Err(self.refused(
                            row,
                            ComponentError::BadError {
                                what: "shape error",
                                kind: "angle",
                                value: error,
                                unit: "rad".to_string(),
                            },
                        ));
                    }
                }
            }
        }
        let mut shape =
            ComponentShape::from_parameters(shape_type, direction, &parameters, errors.as_deref())
                .map_err(|source| self.refused(row, source))?;
        if let Some(units_column) = &self.layout.optional.direction_error {
            shape.set_direction_error(self.direction_error(row, units_column)?);
        }
        Ok(shape)
    }

    /// `Direction_Error` holds `[latitude, longitude]`, each in its own unit.
    fn direction_error(
        &self,
        row: usize,
        units_column: &QuantumColumn,
    ) -> Result<DirectionError, ComponentListError> {
        let [latitude, longitude] = self.real2(row, DIRECTION_ERROR)?;
        let [lat_unit, lon_unit] = units_column.units::<2>(self.table, self.path, row)?;
        DirectionError::new(
            quantity(self.path, row, DIRECTION_ERROR, latitude, lat_unit)?,
            quantity(self.path, row, DIRECTION_ERROR, longitude, lon_unit)?,
        )
        .map_err(|source| self.refused(row, source))
    }

    /// The spectrum: the record first, then the reference frequency, its
    /// error, the parameters and their errors from their columns.
    fn spectrum(&self, row: usize) -> Result<SpectralModel, ComponentListError> {
        let spectral_type = SpectralType::parse_casa(&self.string(row, SPECTRUM_SHAPE)?)
            .map_err(|source| self.refused(row, source))?;
        let mut kind = SpectralKind::casa_default(spectral_type);
        if self.layout.optional.spectral_record && self.defined(row, SPECTRAL_RECORD)? {
            let record = self
                .table
                .record_cell(row, SPECTRAL_RECORD)
                .map_err(|source| ComponentListError::Table {
                    path: self.path.to_path_buf(),
                    source,
                })?;
            apply_spectral_record(&mut kind, &record)
                .map_err(|source| self.refused(row, source))?;
        }
        let frequency = self
            .layout
            .frequency
            .frequency(self.table, self.path, row)?;
        let mut spectrum = SpectralModel::new(frequency, kind);
        if let Some(units_column) = &self.layout.optional.frequency_error {
            let value = self.real(row, FREQUENCY_ERROR)?;
            let [unit] = units_column.units::<1>(self.table, self.path, row)?;
            spectrum
                .set_reference_frequency_error(quantity(
                    self.path,
                    row,
                    FREQUENCY_ERROR,
                    value,
                    unit,
                )?)
                .map_err(|source| self.refused(row, source))?;
        }
        let parameters = self.reals(row, SPECTRAL_PARAMETERS)?;
        if spectral_type == SpectralType::SpectralIndex && parameters.len() != 1 {
            return Err(self.refused(
                row,
                ComponentError::ParameterCount {
                    what: "spectral index parameters",
                    expected: 1,
                    actual: parameters.len(),
                },
            ));
        }
        spectrum
            .set_parameters(&parameters)
            .map_err(|source| self.refused(row, source))?;
        if self.layout.optional.spectral_error {
            let errors = self.reals(row, SPECTRAL_ERROR)?;
            // `readTable` reads the errors into the parameters' vector, which
            // `ArrayColumn::get` resizes only when it is empty.
            if !parameters.is_empty() && errors.len() != parameters.len() {
                return Err(cell_error(
                    self.path,
                    row,
                    SPECTRAL_ERROR,
                    format!(
                        "{} errors for {} spectral parameters",
                        errors.len(),
                        parameters.len()
                    ),
                ));
            }
            spectrum
                .set_errors(&errors)
                .map_err(|source| self.refused(row, source))?;
        }
        Ok(spectrum)
    }

    fn refused(&self, row: usize, source: ComponentError) -> ComponentListError {
        ComponentListError::Component {
            path: self.path.to_path_buf(),
            row,
            source,
        }
    }

    fn defined(&self, row: usize, column: &str) -> Result<bool, ComponentListError> {
        self.table
            .cell_accessor(row, column)
            .and_then(|cell| cell.is_defined())
            .map_err(|source| ComponentListError::Table {
                path: self.path.to_path_buf(),
                source,
            })
    }

    fn string(&self, row: usize, column: &str) -> Result<String, ComponentListError> {
        match cell(self.table, self.path, row, column)? {
            Value::Scalar(ScalarValue::String(text)) => Ok(text.clone()),
            _ => Err(cell_error(
                self.path,
                row,
                column,
                "expected a string".to_string(),
            )),
        }
    }

    fn real(&self, row: usize, column: &str) -> Result<f64, ComponentListError> {
        match cell(self.table, self.path, row, column)? {
            Value::Scalar(scalar) => scalar_f64(scalar),
            _ => None,
        }
        .ok_or_else(|| cell_error(self.path, row, column, "expected a real number".to_string()))
    }

    fn real2(&self, row: usize, column: &str) -> Result<[f64; 2], ComponentListError> {
        match cell(self.table, self.path, row, column)? {
            Value::Array(array) => fixed_real_array::<2>(array, self.path, row, column),
            _ => Err(cell_error(
                self.path,
                row,
                column,
                "expected a real array".to_string(),
            )),
        }
    }

    fn reals(&self, row: usize, column: &str) -> Result<Vec<f64>, ComponentListError> {
        match cell(self.table, self.path, row, column)? {
            Value::Array(array) => array_f64(array),
            _ => None,
        }
        .ok_or_else(|| cell_error(self.path, row, column, "expected a real array".to_string()))
    }

    fn complex4(&self, row: usize, column: &str) -> Result<[Complex64; 4], ComponentListError> {
        fn collect(mut iter: impl Iterator<Item = Complex64>) -> [Complex64; 4] {
            std::array::from_fn(|_| iter.next().expect("checked len 4"))
        }
        let len = match cell(self.table, self.path, row, column)? {
            Value::Array(ArrayValue::Complex64(values)) if values.len() == 4 => {
                return Ok(collect(values.iter().copied()));
            }
            Value::Array(ArrayValue::Complex32(values)) if values.len() == 4 => {
                return Ok(collect(values.iter().map(|value| {
                    Complex64::new(f64::from(value.re), f64::from(value.im))
                })));
            }
            Value::Array(ArrayValue::Complex64(values)) => values.len(),
            Value::Array(ArrayValue::Complex32(values)) => values.len(),
            _ => {
                return Err(cell_error(
                    self.path,
                    row,
                    column,
                    "expected a complex array".to_string(),
                ));
            }
        };
        Err(cell_error(
            self.path,
            row,
            column,
            format!("expected 4 values, got {len}"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shape::{Ellipse, EllipseErrors, ShapeKind};
    use crate::spectrum::SpectralIndex;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};
    use casa_tables::DataManagerKind;

    fn write_sample_table(path: &Path) {
        let mut list = ComponentList::new();
        let dir = MDirection::from_angles(0.5, -0.25, DirectionRef::J2000);
        let shape = ComponentShape::new(
            dir,
            ShapeKind::Gaussian {
                axes: Ellipse::new(2.0e-4, 1.0e-4, 0.2).unwrap(),
                errors: EllipseErrors::default(),
            },
        )
        .unwrap();
        let spectrum = SpectralModel::new(
            MFrequency::new(1.4e9, FrequencyRef::LSRK),
            SpectralKind::SpectralIndex(SpectralIndex::new(-0.7)),
        );
        list.push(SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            shape,
            spectrum,
        ));
        list.write_table(path).expect("write sample");
    }

    fn mutate_and_save(src: &Path, dst: &Path, alter: impl FnOnce(&mut Table)) {
        let mut table = Table::open(TableOptions::new(src)).expect("open");
        alter(&mut table);
        table
            .save(TableOptions::new(dst).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save mutated");
    }

    #[test]
    fn rejects_invalid_shape_errors_and_excess_parameter_lengths() {
        let scratch = tempfile::tempdir().expect("scratch");
        let base = scratch.path().join("base.cl");
        write_sample_table(&base);

        for (name, bad_errors) in [
            ("neg", vec![-0.1, 0.0, 0.0]),
            ("nan", vec![f64::NAN, 0.0, 0.0]),
            ("inf", vec![f64::INFINITY, 0.0, 0.0]),
            ("four", vec![0.0, 0.0, 0.0, 0.0]),
        ] {
            let path = scratch.path().join(format!("shape_err_{name}.cl"));
            mutate_and_save(&base, &path, |table| {
                table
                    .cell_accessor_mut(0, SHAPE_ERROR)
                    .unwrap()
                    .set(Value::Array(ArrayValue::from_f64_vec(bad_errors)))
                    .unwrap();
            });
            assert!(
                read_component_list(&path).is_err(),
                "expected error for Shape_Error {name}"
            );
        }

        let extra_shape = scratch.path().join("extra_shape_params.cl");
        mutate_and_save(&base, &extra_shape, |table| {
            table
                .cell_accessor_mut(0, SHAPE_PARAMETERS)
                .unwrap()
                .set(Value::Array(ArrayValue::from_f64_vec(vec![
                    2.0e-4, 1.0e-4, 0.2, 0.5,
                ])))
                .unwrap();
        });
        assert!(read_component_list(&extra_shape).is_err());

        let extra_si = scratch.path().join("extra_si_params.cl");
        mutate_and_save(&base, &extra_si, |table| {
            table
                .cell_accessor_mut(0, SPECTRAL_PARAMETERS)
                .unwrap()
                .set(Value::Array(ArrayValue::from_f64_vec(vec![-0.7, 99.0])))
                .unwrap();
        });
        assert!(read_component_list(&extra_si).is_err());
    }

    #[test]
    fn rejects_measure_variable_units_malformed_quantum_units_and_missing_companion_columns() {
        let scratch = tempfile::tempdir().expect("scratch");
        let base = scratch.path().join("base.cl");
        write_sample_table(&base);

        // VariableUnits on Reference_Frequency must not silently fall back to Hz.
        let var_units = scratch.path().join("var_units.cl");
        mutate_and_save(&base, &var_units, |table| {
            let mut kw = table.column_keywords(REFERENCE_FREQUENCY).unwrap().clone();
            kw.remove("QuantumUnits");
            kw.upsert(
                "VariableUnits",
                Value::Scalar(ScalarValue::String("Frequency_Error_Units".into())),
            );
            table.set_column_keywords(REFERENCE_FREQUENCY, kw);
        });
        assert!(matches!(
            read_component_list(&var_units),
            Err(ComponentListError::ColumnKeywords { .. })
        ));

        // Malformed QuantumUnits type must not silently fall back to Hz.
        let bad_qu = scratch.path().join("bad_qu.cl");
        mutate_and_save(&base, &bad_qu, |table| {
            let mut kw = table.column_keywords(REFERENCE_FREQUENCY).unwrap().clone();
            kw.upsert("QuantumUnits", Value::Scalar(ScalarValue::Int32(42)));
            table.set_column_keywords(REFERENCE_FREQUENCY, kw);
        });
        assert!(matches!(
            read_component_list(&bad_qu),
            Err(ComponentListError::ColumnKeywords { .. })
        ));

        // 0-row table with unknown MEASINFO.VarRefCol or VariableUnits column.
        let empty = scratch.path().join("empty.cl");
        ComponentList::new().write_table(&empty).expect("empty");

        let bad_varref = scratch.path().join("empty_bad_varref.cl");
        mutate_and_save(&empty, &bad_varref, |table| {
            let mut kw = table.column_keywords(REFERENCE_DIRECTION).unwrap().clone();
            if let Some(Value::Record(mi)) = kw.get_mut("MEASINFO") {
                mi.upsert(
                    "VarRefCol",
                    Value::Scalar(ScalarValue::String("NoSuchCol".into())),
                );
            }
            table.set_column_keywords(REFERENCE_DIRECTION, kw);
        });
        assert!(matches!(
            read_component_list(&bad_varref),
            Err(ComponentListError::ColumnKeywords { .. })
        ));

        let bad_varunits = scratch.path().join("empty_bad_varunits.cl");
        mutate_and_save(&empty, &bad_varunits, |table| {
            let mut kw = table.column_keywords(DIRECTION_ERROR).unwrap().clone();
            kw.upsert(
                "VariableUnits",
                Value::Scalar(ScalarValue::String("NoSuchCol".into())),
            );
            table.set_column_keywords(DIRECTION_ERROR, kw);
        });
        assert!(matches!(
            read_component_list(&bad_varunits),
            Err(ComponentListError::ColumnKeywords { .. })
        ));
    }

    #[test]
    fn ignores_optional_parameters_on_non_limb_darkened_rows() {
        let scratch = tempfile::tempdir().expect("scratch");
        let path = scratch.path().join("mixed_opt.cl");
        let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let mut list = ComponentList::new();
        list.push(
            SkyComponent::new(
                Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
                ComponentShape::new(
                    dir.clone(),
                    ShapeKind::LimbDarkenedDisk {
                        axes: Ellipse::new(2.0e-4, 1.0e-4, 0.0).unwrap(),
                        errors: EllipseErrors::default(),
                    },
                )
                .unwrap(),
                SpectralModel::constant(MFrequency::new(1.4e9, FrequencyRef::LSRK)),
            )
            .with_optional_parameters(vec![0.5]),
        );
        list.push(SkyComponent::new(
            Flux::stokes_jy(1.0, 0.0, 0.0, 0.0),
            ComponentShape::point(dir),
            SpectralModel::constant(MFrequency::new(1.4e9, FrequencyRef::LSRK)),
        ));
        list.write_table(&path).expect("write");

        let mutated = scratch.path().join("opt_on_point.cl");
        mutate_and_save(&path, &mutated, |table| {
            table
                .cell_accessor_mut(1, OPTIONAL_PARAMETERS)
                .unwrap()
                .set(Value::Array(ArrayValue::from_f64_vec(vec![0.9])))
                .unwrap();
        });
        let read = read_component_list(&mutated).expect("read");
        assert_eq!(read.get(0).unwrap().optional_parameters(), &[0.5]);
        assert!(read.get(1).unwrap().optional_parameters().is_empty());
    }
}
