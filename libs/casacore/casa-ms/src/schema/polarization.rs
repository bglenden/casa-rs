// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the POLARIZATION subtable.
//!
//! Cf. C++ `MSPolarizationEnums.h`.

use casa_core::PrimitiveType::{Bool, Int32};

use crate::column_def::ColumnDef;

/// Required columns of the POLARIZATION subtable (4 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::variable(
        "CORR_PRODUCT",
        Int32,
        2,
        "Indices describing receptors of feed going into correlation",
    ),
    ColumnDef::variable(
        "CORR_TYPE",
        Int32,
        1,
        "The polarization type for each correlation product, as a Stokes enum",
    ),
    ColumnDef::scalar("FLAG_ROW", Bool, "Row flag"),
    ColumnDef::scalar("NUM_CORR", Int32, "Number of correlation products"),
];

/// Optional columns of the POLARIZATION subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
