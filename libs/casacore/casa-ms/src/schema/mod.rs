// SPDX-License-Identifier: LGPL-3.0-or-later
//! MS table and subtable schema definitions.
//!
//! Each submodule exports `REQUIRED_COLUMNS` and `OPTIONAL_COLUMNS` arrays
//! of `ColumnDef` constants. The
//! [`main_table`] module additionally exports keyword definitions.
//!
//! The [`SubtableId`] enum identifies the 17 MS subtables (12 required,
//! 5 optional) and provides `name()` / `is_required()` accessors.

pub(crate) mod casacore_order;
mod subtable_id;

pub use crate::virtual_model::ft_record;

pub mod antenna;
pub mod data_description;
pub mod doppler;
pub mod feed;
pub mod field;
pub mod flag_cmd;
pub mod freq_offset;
pub mod history;
pub mod main_table;
pub mod observation;
pub mod pointing;
pub mod polarization;
pub mod processor;
pub mod source;
pub mod spectral_window;
pub mod state;
pub mod syscal;
pub mod weather;

pub use subtable_id::SubtableId;

use casa_tables::{ColumnSchema, SchemaError, TableSchema};

use crate::column_def::{ColumnDef, required_column_schema};

/// Return the required columns for a given subtable.
pub fn required_columns(id: SubtableId) -> &'static [ColumnDef] {
    match id {
        SubtableId::Antenna => antenna::REQUIRED_COLUMNS,
        SubtableId::DataDescription => data_description::REQUIRED_COLUMNS,
        SubtableId::Feed => feed::REQUIRED_COLUMNS,
        SubtableId::Field => field::REQUIRED_COLUMNS,
        SubtableId::FlagCmd => flag_cmd::REQUIRED_COLUMNS,
        SubtableId::History => history::REQUIRED_COLUMNS,
        SubtableId::Observation => observation::REQUIRED_COLUMNS,
        SubtableId::Pointing => pointing::REQUIRED_COLUMNS,
        SubtableId::Polarization => polarization::REQUIRED_COLUMNS,
        SubtableId::Processor => processor::REQUIRED_COLUMNS,
        SubtableId::SpectralWindow => spectral_window::REQUIRED_COLUMNS,
        SubtableId::State => state::REQUIRED_COLUMNS,
        SubtableId::Doppler => doppler::REQUIRED_COLUMNS,
        SubtableId::FreqOffset => freq_offset::REQUIRED_COLUMNS,
        SubtableId::Source => source::REQUIRED_COLUMNS,
        SubtableId::SysCal => syscal::REQUIRED_COLUMNS,
        SubtableId::Weather => weather::REQUIRED_COLUMNS,
    }
}

/// The required columns of subtable `id` in the order casacore lays them
/// out ([`casacore_order`]), the order a created subtable has.
pub(crate) fn required_columns_in_casacore_order(id: SubtableId) -> Vec<ColumnDef> {
    let order = casacore_order::column_order(id);
    let mut columns = required_columns(id).to_vec();
    columns.sort_by_key(|column| order.iter().position(|name| *name == column.name));
    columns
}

/// The initial descriptor of a standard MS subtable.
pub(crate) fn required_subtable_schema(id: SubtableId) -> Result<TableSchema, SchemaError> {
    let columns = required_columns_in_casacore_order(id)
        .iter()
        .map(|definition| {
            if id == SubtableId::Pointing && definition.name == "TARGET" {
                // MSPointing leaves TARGET's storage rank unspecified.
                // Pointing calculations validate the polynomial shape separately.
                Ok(ColumnSchema::array_variable(
                    definition.name,
                    definition.data_type,
                    None,
                ))
            } else {
                required_column_schema(definition)
            }
        })
        .collect::<Result<_, _>>()?;
    TableSchema::new(columns)
}

/// Return the optional columns for a given subtable.
pub fn optional_columns(id: SubtableId) -> &'static [ColumnDef] {
    match id {
        SubtableId::Antenna => antenna::OPTIONAL_COLUMNS,
        SubtableId::DataDescription => data_description::OPTIONAL_COLUMNS,
        SubtableId::Feed => feed::OPTIONAL_COLUMNS,
        SubtableId::Field => field::OPTIONAL_COLUMNS,
        SubtableId::FlagCmd => flag_cmd::OPTIONAL_COLUMNS,
        SubtableId::History => history::OPTIONAL_COLUMNS,
        SubtableId::Observation => observation::OPTIONAL_COLUMNS,
        SubtableId::Pointing => pointing::OPTIONAL_COLUMNS,
        SubtableId::Polarization => polarization::OPTIONAL_COLUMNS,
        SubtableId::Processor => processor::OPTIONAL_COLUMNS,
        SubtableId::SpectralWindow => spectral_window::OPTIONAL_COLUMNS,
        SubtableId::State => state::OPTIONAL_COLUMNS,
        SubtableId::Doppler => doppler::OPTIONAL_COLUMNS,
        SubtableId::FreqOffset => freq_offset::OPTIONAL_COLUMNS,
        SubtableId::Source => source::OPTIONAL_COLUMNS,
        SubtableId::SysCal => syscal::OPTIONAL_COLUMNS,
        SubtableId::Weather => weather::OPTIONAL_COLUMNS,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;

    #[test]
    fn all_subtable_schemas_build() {
        use SubtableId::*;

        for &id in SubtableId::ALL_REQUIRED
            .iter()
            .chain(SubtableId::ALL_OPTIONAL)
        {
            let counts = match id {
                Antenna => (8, 3),
                DataDescription => (3, 1),
                Feed => (12, 2),
                Field => (9, 1),
                FlagCmd => (8, 0),
                History => (9, 0),
                Observation => (9, 0),
                Pointing => (9, 6),
                Polarization => (4, 0),
                Processor => (5, 1),
                SpectralWindow => (14, 6),
                State => (7, 0),
                Doppler => (4, 0),
                FreqOffset => (7, 0),
                Source => (10, 6),
                SysCal => (5, 20),
                Weather => (3, 16),
            };
            let required = required_columns(id);
            let optional = optional_columns(id);
            assert_eq!((required.len(), optional.len()), counts, "{id}");
            build_table_schema(required).unwrap_or_else(|e| panic!("{id}: {e}"));
            build_table_schema(&[required, optional].concat())
                .unwrap_or_else(|e| panic!("{id} with optional columns: {e}"));
            let schema = required_subtable_schema(id).unwrap();
            let names: Vec<_> = schema.columns().iter().map(ColumnSchema::name).collect();
            assert_eq!(names, casacore_order::column_order(id), "{id}");
        }
    }

    #[test]
    fn required_interop_columns_have_the_expected_types_and_units() {
        use crate::column_def::ColumnKind::{FixedArray, Scalar, VariableArray};
        use SubtableId::*;
        use casa_core::PrimitiveType::{Float64, Int32};

        let vector = VariableArray { ndim: 1 };
        let matrix = VariableArray { ndim: 2 };
        let xyz = FixedArray { shape: &[3] };
        for (id, name, ty, kind, unit) in [
            (Antenna, "POSITION", Float64, xyz, "m"),
            (Antenna, "DISH_DIAMETER", Float64, Scalar, "m"),
            (SpectralWindow, "CHAN_FREQ", Float64, vector, "Hz"),
            (SpectralWindow, "MEAS_FREQ_REF", Int32, Scalar, ""),
            (Field, "PHASE_DIR", Float64, matrix, "rad"),
            (Field, "DELAY_DIR", Float64, matrix, "rad"),
            (Field, "REFERENCE_DIR", Float64, matrix, "rad"),
            (Polarization, "CORR_TYPE", Int32, vector, ""),
            (Polarization, "CORR_PRODUCT", Int32, matrix, ""),
        ] {
            let col = required_columns(id)
                .iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("missing {id}.{name}"));
            assert_eq!(
                (col.data_type, col.column_kind, col.unit),
                (ty, kind, unit),
                "{id}.{name}"
            );
        }
    }
}
