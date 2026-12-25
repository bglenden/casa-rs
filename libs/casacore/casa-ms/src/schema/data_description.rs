// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the DATA_DESCRIPTION subtable.
//!
//! Cf. C++ `MSDataDescEnums.h`.

use casa_core::PrimitiveType::{Bool, Int32};

use crate::column_def::ColumnDef;

/// Required columns of the DATA_DESCRIPTION subtable (3 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("FLAG_ROW", Bool, "Flag this row"),
    ColumnDef::scalar("POLARIZATION_ID", Int32, "Pointer to polarization table"),
    ColumnDef::scalar(
        "SPECTRAL_WINDOW_ID",
        Int32,
        "Pointer to spectral window table",
    ),
];

/// Optional columns of the DATA_DESCRIPTION subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] =
    &[ColumnDef::scalar("LAG_ID", Int32, "Pointer to lag table")];
