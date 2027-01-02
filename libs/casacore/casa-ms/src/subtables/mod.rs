// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrappers for MS subtables.
//!
//! Each subtable wrapper holds a reference to the underlying [`Table`] and
//! provides typed accessor methods for the columns defined in the
//! corresponding schema module.
//!
//! Immutable wrappers (`Ms*<'a>`) provide read access; mutable wrappers
//! (`Ms*Mut<'a>`) additionally support write operations.

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::Table;

use crate::column_def::ColumnDef;
use crate::error::{MsError, MsResult};
use crate::schema::SubtableId;

/// Resolve a logical row across the ordered parts of a linked MS subtable.
///
/// # Errors
/// The row must belong to one of the supplied parts.
pub fn linked_subtable_row(
    tables: &[Table],
    row: usize,
    id: SubtableId,
) -> MsResult<(&Table, usize)> {
    let mut local = row;
    for table in tables {
        if local < table.row_count() {
            return Ok((table, local));
        }
        local -= table.row_count();
    }
    Err(MsError::InvalidIndex {
        context: id.name().into(),
        index: row,
        max: row - local,
    })
}

macro_rules! define_generic_subtable {
    ($read_ty:ident, $write_ty:ident, $id:ident) => {
        #[doc = concat!("Read-only wrapper for [`crate::schema::SubtableId::", stringify!($id), "`].")]
        pub struct $read_ty<'a> {
            table: &'a casa_tables::Table,
        }

        impl<'a> $read_ty<'a> {
            /// Wrap an existing table as this MS subtable.
            pub fn new(table: &'a casa_tables::Table) -> Self {
                Self { table }
            }

            /// Number of rows in the subtable.
            pub fn row_count(&self) -> usize {
                self.table.row_count()
            }

            /// Access the underlying table.
            pub fn table(&self) -> &casa_tables::Table {
                self.table
            }

            /// Read an `i32` scalar column by name.
            pub fn i32(&self, row: usize, col: &str) -> crate::MsResult<i32> {
                crate::subtables::get_i32(self.table, row, col)
            }

            /// Read an optional `i32` scalar column by name.
            pub fn optional_i32(&self, row: usize, col: &str) -> crate::MsResult<Option<i32>> {
                crate::subtables::optional_i32(self.table, row, col)
            }

            /// Read an `f64` scalar column by name.
            pub fn f64(&self, row: usize, col: &str) -> crate::MsResult<f64> {
                crate::subtables::get_f64(self.table, row, col)
            }

            /// Read an optional `f64` scalar column by name.
            pub fn optional_f64(&self, row: usize, col: &str) -> crate::MsResult<Option<f64>> {
                crate::subtables::optional_f64(self.table, row, col)
            }

            /// Read a `bool` scalar column by name.
            pub fn bool(&self, row: usize, col: &str) -> crate::MsResult<bool> {
                crate::subtables::get_bool(self.table, row, col)
            }

            /// Read an optional `bool` scalar column by name.
            pub fn optional_bool(&self, row: usize, col: &str) -> crate::MsResult<Option<bool>> {
                crate::subtables::optional_bool(self.table, row, col)
            }

            /// Read a `String` scalar column by name.
            pub fn string(&self, row: usize, col: &str) -> crate::MsResult<String> {
                crate::subtables::get_string(self.table, row, col)
            }

            /// Read an optional `String` scalar column by name.
            pub fn optional_string(
                &self,
                row: usize,
                col: &str,
            ) -> crate::MsResult<Option<String>> {
                crate::subtables::optional_string(self.table, row, col)
            }

            /// Read an array column by name.
            pub fn array(&self, row: usize, col: &str) -> crate::MsResult<&casa_core::ArrayValue> {
                crate::subtables::get_array(self.table, row, col)
            }

            /// Read an optional array column by name.
            pub fn optional_array(
                &self,
                row: usize,
                col: &str,
            ) -> crate::MsResult<Option<&casa_core::ArrayValue>> {
                crate::subtables::optional_array(self.table, row, col)
            }
        }

        impl crate::subtables::SubTable for $read_ty<'_> {
            fn id() -> crate::schema::SubtableId {
                crate::schema::SubtableId::$id
            }
            fn table(&self) -> &casa_tables::Table {
                self.table
            }
        }

        #[doc = concat!("Mutable wrapper for [`crate::schema::SubtableId::", stringify!($id), "`].")]
        pub struct $write_ty<'a> {
            table: &'a mut casa_tables::Table,
        }

        impl<'a> $write_ty<'a> {
            /// Wrap an existing mutable table as this MS subtable.
            pub fn new(table: &'a mut casa_tables::Table) -> Self {
                Self { table }
            }

            /// Number of rows in the subtable.
            pub fn row_count(&self) -> usize {
                self.table.row_count()
            }

            /// View the table through the read-only wrapper.
            pub fn as_ref(&self) -> $read_ty<'_> {
                $read_ty { table: self.table }
            }

            /// Access the underlying mutable table.
            pub fn table_mut(&mut self) -> &mut casa_tables::Table {
                self.table
            }

            /// Set an `i32` scalar column by name.
            pub fn set_i32(&mut self, row: usize, col: &str, value: i32) -> crate::MsResult<()> {
                crate::subtables::set_scalar(
                    self.table,
                    row,
                    col,
                    casa_core::ScalarValue::Int32(value),
                )
            }

            /// Set an `f64` scalar column by name.
            pub fn set_f64(&mut self, row: usize, col: &str, value: f64) -> crate::MsResult<()> {
                crate::subtables::set_scalar(
                    self.table,
                    row,
                    col,
                    casa_core::ScalarValue::Float64(value),
                )
            }

            /// Set a `bool` scalar column by name.
            pub fn set_bool(&mut self, row: usize, col: &str, value: bool) -> crate::MsResult<()> {
                crate::subtables::set_scalar(
                    self.table,
                    row,
                    col,
                    casa_core::ScalarValue::Bool(value),
                )
            }

            /// Set a `String` scalar column by name.
            pub fn set_string(
                &mut self,
                row: usize,
                col: &str,
                value: impl Into<String>,
            ) -> crate::MsResult<()> {
                crate::subtables::set_scalar(
                    self.table,
                    row,
                    col,
                    casa_core::ScalarValue::String(value.into()),
                )
            }

            /// Set an array column by name.
            pub fn set_array(
                &mut self,
                row: usize,
                col: &str,
                value: casa_core::ArrayValue,
            ) -> crate::MsResult<()> {
                crate::subtables::set_array(self.table, row, col, value)
            }
        }

        impl crate::subtables::SubTable for $write_ty<'_> {
            fn id() -> crate::schema::SubtableId {
                crate::schema::SubtableId::$id
            }
            fn table(&self) -> &casa_tables::Table {
                self.table
            }
        }
    };
}

pub(crate) use define_generic_subtable;

pub mod antenna;
pub mod data_description;
pub mod doppler;
pub mod feed;
pub mod field;
pub mod flag_cmd;
pub mod freq_offset;
pub mod history;
pub(crate) mod measured_columns;
mod metadata_field;
mod metadata_measure;
pub use metadata_field::FieldDirectionColumn;
pub use metadata_field::FieldDirectionPolynomial;
pub(crate) use metadata_field::direction_radians;
pub use metadata_measure::MetadataDirection;
pub use metadata_measure::epoch_reference;
pub mod observation;
pub mod pointing;
pub mod polarization;
pub mod processor;
pub mod source;
pub mod spectral_window;
pub mod state;
pub mod syscal;
pub mod weather;

pub use antenna::{MsAntenna, MsAntennaMut, antenna_observatory_offsets};
pub use data_description::{MsDataDescription, MsDataDescriptionMut};
pub use doppler::{MsDoppler, MsDopplerMut};
pub use feed::{MsFeed, MsFeedMut};
pub use field::{MsField, MsFieldMut};
pub use flag_cmd::{MsFlagCmd, MsFlagCmdMut};
pub use freq_offset::{MsFreqOffset, MsFreqOffsetMut};
pub use history::{MsHistory, MsHistoryMut};
pub use observation::{MsObservation, MsObservationMut};
pub use pointing::{MsPointing, MsPointingMut};
pub use polarization::{MsPolarization, MsPolarizationMut};
pub use processor::{MsProcessor, MsProcessorMut};
pub use source::{MsSource, MsSourceMut};
pub use spectral_window::{MsSpectralWindow, MsSpectralWindowMut};
pub use state::{MsState, MsStateMut};
pub use syscal::{MsSysCal, MsSysCalMut};
pub use weather::{MsWeather, MsWeatherMut};

/// Trait implemented by all typed subtable wrappers.
///
/// Provides access to the subtable identity, schema metadata, and the
/// underlying table. This is the Rust equivalent of C++ `MSTable<T>`.
pub trait SubTable {
    /// The subtable identity.
    fn id() -> SubtableId;
    /// Required column definitions for this subtable.
    fn required_columns() -> &'static [ColumnDef] {
        crate::schema::required_columns(Self::id())
    }

    /// Optional column definitions for this subtable.
    fn optional_columns() -> &'static [ColumnDef] {
        crate::schema::optional_columns(Self::id())
    }

    /// Reference to the underlying table.
    fn table(&self) -> &Table;
}

/// Extract an `i32` from a scalar cell.
pub fn get_i32(table: &Table, row: usize, col: &str) -> MsResult<i32> {
    match table.cell_accessor(row, col)?.scalar()? {
        &ScalarValue::Int32(v) => Ok(v),
        other => Err(MsError::ColumnTypeMismatch {
            column: col.to_string(),
            table: "subtable".to_string(),
            expected: "Int32".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Extract an `f64` from a scalar cell.
pub fn get_f64(table: &Table, row: usize, col: &str) -> MsResult<f64> {
    match table.cell_accessor(row, col)?.scalar()? {
        &ScalarValue::Float64(v) => Ok(v),
        other => Err(MsError::ColumnTypeMismatch {
            column: col.to_string(),
            table: "subtable".to_string(),
            expected: "Float64".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Extract a `bool` from a scalar cell.
pub fn get_bool(table: &Table, row: usize, col: &str) -> MsResult<bool> {
    match table.cell_accessor(row, col)?.scalar()? {
        &ScalarValue::Bool(v) => Ok(v),
        other => Err(MsError::ColumnTypeMismatch {
            column: col.to_string(),
            table: "subtable".to_string(),
            expected: "Bool".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Copy the string stored in a scalar cell.
pub fn get_string(table: &Table, row: usize, col: &str) -> MsResult<String> {
    match table.cell_accessor(row, col)?.scalar()? {
        ScalarValue::String(v) => Ok(v.clone()),
        other => Err(MsError::ColumnTypeMismatch {
            column: col.to_string(),
            table: "subtable".to_string(),
            expected: "String".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Extract an array cell reference.
pub fn get_array<'a>(table: &'a Table, row: usize, col: &str) -> MsResult<&'a ArrayValue> {
    Ok(table.cell_accessor(row, col)?.array()?)
}

fn check_row_bounds(table: &Table, row: usize, col: &str) -> MsResult<()> {
    if row >= table.row_count() {
        return Err(MsError::InvalidIndex {
            context: col.into(),
            index: row,
            max: table.row_count(),
        });
    }
    Ok(())
}

/// Extract an optional `i32` from a scalar cell.
pub(crate) fn optional_i32(table: &Table, row: usize, col: &str) -> MsResult<Option<i32>> {
    if !has_column(table, col) {
        check_row_bounds(table, row, col)?;
        return Ok(None);
    }
    Ok(Some(get_i32(table, row, col)?))
}

/// Extract an optional `f64` from a scalar cell.
pub(crate) fn optional_f64(table: &Table, row: usize, col: &str) -> MsResult<Option<f64>> {
    if !has_column(table, col) {
        check_row_bounds(table, row, col)?;
        return Ok(None);
    }
    Ok(Some(get_f64(table, row, col)?))
}

/// Extract an optional `bool` from a scalar cell.
pub(crate) fn optional_bool(table: &Table, row: usize, col: &str) -> MsResult<Option<bool>> {
    if !has_column(table, col) {
        check_row_bounds(table, row, col)?;
        return Ok(None);
    }
    Ok(Some(get_bool(table, row, col)?))
}

/// Extract an optional `String` from a scalar cell.
pub(crate) fn optional_string(table: &Table, row: usize, col: &str) -> MsResult<Option<String>> {
    if !has_column(table, col) {
        check_row_bounds(table, row, col)?;
        return Ok(None);
    }
    Ok(Some(get_string(table, row, col)?))
}

/// Extract an optional array cell reference.
pub(crate) fn optional_array<'a>(
    table: &'a Table,
    row: usize,
    col: &str,
) -> MsResult<Option<&'a ArrayValue>> {
    if !has_column(table, col) {
        check_row_bounds(table, row, col)?;
        return Ok(None);
    }
    if !table.is_cell_defined(row, col)? {
        return Ok(None);
    }
    Ok(Some(get_array(table, row, col)?))
}

/// Check if a column exists in the table's schema.
pub(crate) fn has_column(table: &Table, col: &str) -> bool {
    table.schema().is_some_and(|s| s.contains_column(col))
}

/// Set a scalar cell.
pub(crate) fn set_scalar(
    table: &mut Table,
    row: usize,
    col: &str,
    value: ScalarValue,
) -> MsResult<()> {
    table
        .cell_accessor_mut(row, col)?
        .set(Value::Scalar(value))?;
    Ok(())
}

/// Set an array cell.
pub(crate) fn set_array(
    table: &mut Table,
    row: usize,
    col: &str,
    value: ArrayValue,
) -> MsResult<()> {
    table
        .cell_accessor_mut(row, col)?
        .set(Value::Array(value))?;
    Ok(())
}

pub use measured_columns::{TimeColumn, antenna_position};
