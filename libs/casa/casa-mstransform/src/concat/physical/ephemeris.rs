// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA concatephem.py joins regular grids before the normal FIELD match.
//! Keep the earlier samples on overlap and fill integral gaps with dummy rows.

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::{
    find_ephemeris_in_field, held_subtable_reader,
    subtables::{MsField, get_f64},
};
use casa_observation::ObservationError;
use casa_tables::{ColumnType, Table, TableOptions};
use serde_json::Value as Selector;

use super::{Source, invalid, storage};

const COLUMNS: [&str; 7] = ["MJD", "RA", "DEC", "Rho", "RadVel", "diskLong", "diskLat"];

pub(super) fn combine(
    destination: &Path,
    inputs: &[Source<'_>],
    selection: &Selector,
) -> Result<(), ObservationError> {
    if !super::super::has_forced_ephem_fields(selection) {
        return Ok(());
    }
    if inputs.is_empty() {
        return Err(invalid("forcesingleephemfield requires at least one input"));
    }
    let fields = selection
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(selection));
    let mut seen_targets = BTreeSet::new();
    for field in fields {
        let paths = inputs
            .iter()
            .map(|i| resolve(i.path(), field))
            .collect::<Result<Vec<_>, _>>()?;
        let name = single_component_name(&paths[0])?;
        let target = destination.join("FIELD").join(name);
        if !seen_targets.insert(target.clone()) {
            continue;
        }
        let meta = std::fs::symlink_metadata(&target).map_err(storage)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(invalid(format!(
                "forcesingleephemfield target {} is not a local ephemeris directory",
                target.display()
            )));
        }
        join(&target, &paths[1..])?;
    }
    Ok(())
}

fn single_component_name(path: &Path) -> Result<&std::ffi::OsStr, ObservationError> {
    let name = path
        .file_name()
        .ok_or_else(|| invalid("ephemeris path has no file name"))?;
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(segment)), None) if segment == name => Ok(name),
        _ => Err(invalid("ephemeris table name is not a single path segment")),
    }
}

fn resolve(input: &Path, field: &Selector) -> Result<PathBuf, ObservationError> {
    let dir = input.join("FIELD");
    let table = held_subtable_reader(&dir).map_err(storage)?;
    let fields = MsField::new(&table);
    let missing = || {
        invalid(format!(
            "forcesingleephemfield: missing ephemeris for {field} in {}",
            input.display()
        ))
    };
    let row = if let Some(id) = field.as_u64() {
        usize::try_from(id).map_err(storage)?
    } else if let Some(name) = field.as_str().filter(|s| !s.is_empty()) {
        let mut index = None;
        for i in 0..fields.row_count() {
            if fields.name(i).map_err(storage)? == name {
                index = Some(i);
                break;
            }
        }
        index.ok_or_else(missing)?
    } else {
        return Err(invalid(
            "forcesingleephemfield expects a name, non-negative field ID or list",
        ));
    };
    if row >= fields.row_count() {
        return Err(missing());
    }
    let id = fields
        .ephemeris_id(row)
        .map_err(storage)?
        .filter(|id| *id >= 0)
        .ok_or_else(missing)?;
    find_ephemeris_in_field(&dir, id).map_err(storage)
}

struct Grid {
    first: f64,
    last: f64,
    step: f64,
}

impl Grid {
    fn read(table: &Table) -> Result<Self, ObservationError> {
        if table.row_count() < 2
            || !table.schema().is_some_and(|s| {
                s.columns().len() == COLUMNS.len()
                    && COLUMNS.iter().all(|name| {
                        s.column(name).is_some_and(|col| {
                            *col.column_type() == ColumnType::Scalar
                                && col.data_type() == Some(PrimitiveType::Float64)
                        })
                    })
            })
        {
            return Err(invalid(
                "expected at least two rows of the seven-column Float64 CASA ephemeris (#2782)",
            ));
        }
        let first = get_f64(table, 0, "MJD").map_err(storage)?;
        let step = get_f64(table, 1, "MJD").map_err(storage)? - first;
        if !first.is_finite() || !step.is_finite() || step <= 0.0 {
            return Err(invalid("invalid ephemeris MJD step"));
        }
        for (name, expected) in [("MJD0", first - step), ("dMJD", step)] {
            if let Some(value) = table.keywords().get(name) {
                let Value::Scalar(ScalarValue::Float64(actual)) = value else {
                    return Err(invalid(format!("invalid ephemeris {name}")));
                };
                if !actual.is_finite()
                    || (expected - actual).abs() > (step * 1e-6).min(0.1 / 86_400.)
                {
                    return Err(invalid(format!(
                        "ephemeris {name} disagrees with its time grid"
                    )));
                }
            }
        }
        let mut last = first;
        for row in 1..table.row_count() {
            let current = get_f64(table, row, "MJD").map_err(storage)?;
            if !current.is_finite() || !same_step(step, current - last) {
                return Err(invalid("ephemeris is not regularly sampled"));
            }
            last = current;
        }
        Ok(Self { first, last, step })
    }

    fn offset(&self, next: &Self) -> Result<isize, ObservationError> {
        if self.first > next.first || !same_step(self.step, next.step) {
            return Err(invalid(
                "ephemerides have different time steps or are out of order",
            ));
        }
        let gap = (next.first - self.last) / next.step - 1.0;
        if !gap.is_finite() || (gap.round() - gap).abs() >= 1e-4 || gap.abs() > i32::MAX as f64 {
            return Err(invalid(
                "ephemerides must align on a common representable MJD grid",
            ));
        }
        Ok(gap.round() as isize)
    }
}

fn same_step(step: f64, other: f64) -> bool {
    let diff = (step - other).abs();
    diff < 0.1 / 86_400. && diff < other * 1e-6
}

fn join(target: &Path, donors: &[PathBuf]) -> Result<(), ObservationError> {
    let mut output = Table::open(TableOptions::new(target)).map_err(storage)?;
    let mut grid = Grid::read(&output)?;
    for donor in donors {
        let table = held_subtable_reader(donor).map_err(storage)?;
        let next = Grid::read(&table)?;
        for key in [
            "NAME",
            "GeoDist",
            "GeoLat",
            "GeoLong",
            "obsloc",
            "posrefsys",
        ] {
            if table.keywords().get(key) != output.keywords().get(key) {
                return Err(invalid(format!("incompatible ephemeris {key}")));
            }
        }
        for col in COLUMNS {
            let out_units = output
                .column_keywords(col)
                .and_then(|kw| kw.get("QuantumUnits"));
            let donor_units = table
                .column_keywords(col)
                .and_then(|kw| kw.get("QuantumUnits"));
            if donor_units != out_units {
                return Err(invalid(format!("incompatible ephemeris {col} units")));
            }
        }
        let offset = grid.offset(&next)?;
        if next.last <= grid.last {
            continue;
        }
        let gap = offset.max(0) as usize;
        let skip = (-offset).max(0) as usize;
        let donor_rows = table.row_count().saturating_sub(skip);
        if gap == 0 && donor_rows == 0 {
            continue;
        }
        let count = gap
            .checked_add(donor_rows)
            .ok_or_else(|| invalid("combined ephemeris row count overflows usize"))?;
        if count > i32::MAX as usize - output.row_count().min(i32::MAX as usize) {
            return Err(invalid("combined ephemeris exceeds the table row limit"));
        }
        // An integral time gap can describe billions of dummy records.
        // Check the minimum payload against this volume before filling it.
        let bytes = (count as u64)
            .checked_mul((COLUMNS.len() * size_of::<f64>()) as u64)
            .ok_or_else(|| invalid("combined ephemeris size overflows u64"))?;
        if bytes > fs2::available_space(target).map_err(storage)? {
            return Err(invalid(
                "insufficient disk space for the combined ephemeris",
            ));
        }
        for start in (0..count).step_by(4096) {
            let mut rows = Vec::new();
            for index in start..count.min(start + 4096) {
                if index < gap {
                    rows.push(dummy(grid.last + next.step * (index + 1) as f64));
                } else {
                    rows.push(
                        table
                            .row_accessor()
                            .row(skip + index - gap)
                            .map_err(storage)?
                            .clone(),
                    );
                }
            }
            output.append_records_in_place(&rows).map_err(storage)?;
        }
        grid.last = next.last;
    }
    Ok(())
}

fn dummy(mjd: f64) -> RecordValue {
    RecordValue::new(
        COLUMNS
            .iter()
            .map(|&name| {
                let value = if name == "MJD" { mjd } else { 0.0 };
                RecordField::new(name, Value::Scalar(ScalarValue::Float64(value)))
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::ArrayValue;
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    fn samples(times: &[f64], ra: f64) -> Table {
        let schema = TableSchema::new(
            COLUMNS
                .iter()
                .map(|&name| ColumnSchema::scalar(name, PrimitiveType::Float64))
                .collect(),
        )
        .unwrap();
        let mut table = Table::with_schema(schema);
        for &time in times {
            let mut row = dummy(time);
            row.upsert("RA", Value::Scalar(ScalarValue::Float64(ra)));
            table.add_row(row).unwrap();
        }
        table
    }

    #[test]
    fn regular_grid_preserves_earlier_overlap_and_inserts_only_whole_missing_samples() {
        let dir = tempfile::tempdir().unwrap();
        let tables = ["base", "overlap", "contained", "gap"].map(|name| dir.path().join(name));
        for (path, rows) in tables.iter().zip([
            samples(&[5., 6.], 11.),
            samples(&[6., 7., 8.], 12.),
            samples(&[7., 8.], 13.),
            samples(&[11., 12.], 14.),
        ]) {
            rows.save(TableOptions::new(path)).unwrap();
        }
        join(&tables[0], &tables[1..]).unwrap();
        let result = Table::open(TableOptions::new(&tables[0])).unwrap();
        assert_eq!(result.row_count(), 8);
        for (i, ra) in [11., 11., 12., 12., 0., 0., 14., 14.]
            .into_iter()
            .enumerate()
        {
            assert_eq!(get_f64(&result, i, "MJD").unwrap(), 5. + i as f64);
            assert_eq!(get_f64(&result, i, "RA").unwrap(), ra);
        }
    }

    #[test]
    fn reject_inconsistent_steps_epochs_metadata_and_nonintegral_offsets() {
        for times in [
            &[1.][..],
            &[1., 1.],
            &[2., 1.],
            &[1., 2., 4.],
            &[1., 2., f64::NAN],
        ] {
            assert!(Grid::read(&samples(times, 0.)).is_err());
        }
        let base = Grid::read(&samples(&[1., 2.], 0.)).unwrap();
        for times in [[0., 1.], [3., 5.], [2.5, 3.5], [3e9, 3e9 + 1.]] {
            let next = Grid::read(&samples(&times, 0.)).unwrap();
            assert!(base.offset(&next).is_err());
        }
        for key in ["dMJD", "MJD0"] {
            let mut invalid = samples(&[1., 2.], 0.);
            invalid
                .keywords_mut()
                .upsert(key, Value::Scalar(ScalarValue::Float64(2.)));
            assert!(Grid::read(&invalid).is_err());
        }
    }

    #[test]
    fn reject_mismatched_column_units_and_non_float64_columns() {
        let dir = tempfile::tempdir().unwrap();
        let deg_path = dir.path().join("deg.tab");
        let rad_path = dir.path().join("rad.tab");
        let mut deg = samples(&[5., 6.], 180.0);
        let mut rad = samples(&[7., 8.], std::f64::consts::PI);
        let unit_kw = |u: &str| {
            let mut kw = RecordValue::default();
            kw.upsert(
                "QuantumUnits",
                Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![u.to_string()]).unwrap(),
                )),
            );
            kw
        };
        deg.set_column_keywords("RA", unit_kw("deg"));
        rad.set_column_keywords("RA", unit_kw("rad"));
        deg.save(TableOptions::new(&deg_path)).unwrap();
        rad.save(TableOptions::new(&rad_path)).unwrap();
        let err = join(&deg_path, &[rad_path]).unwrap_err().to_string();
        assert!(err.contains("incompatible ephemeris RA units"), "{err}");

        let bad_schema = TableSchema::new(
            COLUMNS
                .iter()
                .map(|&name| {
                    let ty = if name == "RA" {
                        PrimitiveType::Float32
                    } else {
                        PrimitiveType::Float64
                    };
                    ColumnSchema::scalar(name, ty)
                })
                .collect(),
        )
        .unwrap();
        let mut bad = Table::with_schema(bad_schema);
        for mjd in [5.0, 6.0] {
            let fields = COLUMNS
                .iter()
                .map(|&name| {
                    let value = if name == "MJD" {
                        Value::Scalar(ScalarValue::Float64(mjd))
                    } else if name == "RA" {
                        Value::Scalar(ScalarValue::Float32(0.0))
                    } else {
                        Value::Scalar(ScalarValue::Float64(0.0))
                    };
                    RecordField::new(name, value)
                })
                .collect();
            bad.add_row(RecordValue::new(fields)).unwrap();
        }
        assert!(Grid::read(&bad).is_err());
    }

    #[test]
    fn drift_skip_beyond_donor_does_not_desync_grid_last() {
        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("base.tab");
        let drift_path = dir.path().join("drift.tab");
        let next_path = dir.path().join("next.tab");
        samples(&[5.0, 6.0, 7.0], 11.0)
            .save(TableOptions::new(&base_path))
            .unwrap();
        // Same 3 rows with tiny positive step drift within tolerance: skip == 3 == row_count.
        samples(&[5.0, 6.0 + 1e-12, 7.0 + 2e-12], 12.0)
            .save(TableOptions::new(&drift_path))
            .unwrap();
        samples(&[8.0, 9.0], 13.0)
            .save(TableOptions::new(&next_path))
            .unwrap();

        join(&base_path, &[drift_path, next_path]).unwrap();
        let result = Table::open(TableOptions::new(&base_path)).unwrap();
        assert_eq!(result.row_count(), 5);
        for (i, (mjd, ra)) in [
            (5.0, 11.0),
            (6.0, 11.0),
            (7.0, 11.0),
            (8.0, 13.0),
            (9.0, 13.0),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(get_f64(&result, i, "MJD").unwrap(), mjd);
            assert_eq!(get_f64(&result, i, "RA").unwrap(), ra);
        }
    }
}
