// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessors for TIME and TIME_CENTROID columns.
//!
//! Returns values as [`MEpoch`] with the column reference reconstructed from
//! `MEASINFO` (fixed or variable per-row) when present, falling back to `UTC`
//! for legacy/in-memory tables without measure metadata, and scaling
//! `QuantumUnits` to seconds.
//!
//! Cf. C++ `MSMainColumns::timeMeas()`.

use casa_core::measures::{EpochRef, MEpoch};
use casa_measures::table_measures::MeasureType;
use casa_tables::Table;

use crate::error::MsResult;
use crate::subtables::get_f64;

use super::ColumnMeasureRef;

/// Seconds per day, for MJD conversion.
const SECONDS_PER_DAY: f64 = 86400.0;

/// Typed accessor for the TIME column of the MS main table.
///
/// Values are returned as [`MEpoch`] using the column's epoch reference (fixed
/// or variable per-row) and `QuantumUnits` when present.
pub struct TimeColumn<'a> {
    table: &'a Table,
    column: &'static str,
    reference: ColumnMeasureRef,
}

impl<'a> TimeColumn<'a> {
    /// Create a TIME column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            column: "TIME",
            reference: ColumnMeasureRef::read(table, "MAIN", "TIME", MeasureType::Epoch),
        }
    }

    /// Create a TIME_CENTROID column accessor.
    pub fn centroid(table: &'a Table) -> Self {
        Self {
            table,
            column: "TIME_CENTROID",
            reference: ColumnMeasureRef::read(table, "MAIN", "TIME_CENTROID", MeasureType::Epoch),
        }
    }

    /// Read the time as an [`MEpoch`] for the given row.
    pub fn get_epoch(&self, row: usize) -> MsResult<MEpoch> {
        let mjd_seconds = self.get_mjd_seconds(row)?;
        let refer =
            self.reference
                .resolve(self.table, row, EpochRef::UTC, EpochRef::from_casacore_code)?;
        let mjd_days = mjd_seconds / SECONDS_PER_DAY;
        Ok(MEpoch::from_mjd(mjd_days, refer))
    }

    /// Read the raw MJD seconds value for the given row (scaled from `QuantumUnits` if declared).
    pub fn get_mjd_seconds(&self, row: usize) -> MsResult<f64> {
        let value = get_f64(self.table, row, self.column)?;
        let scale = super::quantum_unit_scales(self.table, self.column, row, ["s"])?[0];
        Ok(value * scale)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::error::MsError;
    use crate::schema;
    use crate::test_helpers::{default_value, default_value_for_def};
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_measures::table_measures::{MeasureType, TableMeasDesc};
    use casa_tables::table_quantum::TableQuantumDesc;
    use casa_tables::{ColumnSchema, TableSchema};

    #[test]
    fn read_time_as_epoch() {
        let schema =
            build_table_schema(schema::main_table::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);

        let mjd_sec = 59000.0 * SECONDS_PER_DAY;

        let fields: Vec<RecordField> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .map(|c| {
                if c.name == "TIME" || c.name == "TIME_CENTROID" {
                    RecordField::new(c.name, Value::Scalar(ScalarValue::Float64(mjd_sec)))
                } else {
                    RecordField::new(c.name, default_value_for_def(c))
                }
            })
            .collect();
        table.add_row(RecordValue::new(fields)).unwrap();

        let time_col = TimeColumn::new(&table);
        let epoch = time_col.get_epoch(0).unwrap();
        assert_eq!(epoch.refer(), EpochRef::UTC);
        assert!((epoch.value().as_mjd() - 59000.0).abs() < 1e-10);

        let mjd_s = time_col.get_mjd_seconds(0).unwrap();
        assert!((mjd_s - mjd_sec).abs() < 1e-6);

        // Verify default_value helper returns the right thing
        let dv = default_value("TIME");
        assert!(matches!(dv, Value::Scalar(ScalarValue::Float64(_))));
    }

    #[test]
    fn read_time_respects_fixed_measinfo_reference() {
        let schema =
            build_table_schema(schema::main_table::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);
        TableMeasDesc::new_fixed("TIME", MeasureType::Epoch, "TAI")
            .write(&mut table)
            .expect("write TAI measinfo");

        let mjd_sec = 59000.0 * SECONDS_PER_DAY;
        let fields: Vec<RecordField> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .map(|c| {
                if c.name == "TIME" || c.name == "TIME_CENTROID" {
                    RecordField::new(c.name, Value::Scalar(ScalarValue::Float64(mjd_sec)))
                } else {
                    RecordField::new(c.name, default_value_for_def(c))
                }
            })
            .collect();
        table.add_row(RecordValue::new(fields)).unwrap();

        let time_col = TimeColumn::new(&table);
        let epoch = time_col.get_epoch(0).unwrap();
        assert_eq!(epoch.refer(), EpochRef::TAI);
    }

    #[test]
    fn read_time_respects_variable_ref_quantum_units_and_rejects_bad_measinfo() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("TIME_REF", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        TableMeasDesc::new_variable_int(
            "TIME",
            MeasureType::Epoch,
            "TIME_REF",
            vec!["UTC".into(), "TAI".into()],
            vec![6, 7],
        )
        .unwrap()
        .write(&mut table)
        .unwrap();
        TableQuantumDesc::with_unit("TIME", "d")
            .write(&mut table)
            .unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(60000.5))),
                RecordField::new("TIME_REF", Value::Scalar(ScalarValue::Int32(6))),
            ]))
            .unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(60001.0))),
                RecordField::new("TIME_REF", Value::Scalar(ScalarValue::Int32(7))),
            ]))
            .unwrap();

        let col = TimeColumn::new(&table);
        let e0 = col.get_epoch(0).unwrap();
        assert_eq!(e0.refer(), EpochRef::UTC);
        assert!((e0.value().as_mjd() - 60000.5).abs() < 1e-12);
        let e1 = col.get_epoch(1).unwrap();
        assert_eq!(e1.refer(), EpochRef::TAI);
        assert!((e1.value().as_mjd() - 60001.0).abs() < 1e-12);

        TableMeasDesc::new_fixed("TIME", MeasureType::Direction, "J2000")
            .write(&mut table)
            .unwrap();
        let err = TimeColumn::new(&table).get_epoch(0).unwrap_err();
        assert!(matches!(
            err,
            MsError::ColumnTypeMismatch { expected, .. } if expected == "epoch measure"
        ));
    }
}
