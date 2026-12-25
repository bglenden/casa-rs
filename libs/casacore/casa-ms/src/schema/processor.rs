// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the PROCESSOR subtable.
//!
//! Cf. C++ `MSProcessorEnums.h`.

use casa_core::PrimitiveType::{Bool, Int32, String};

use crate::column_def::ColumnDef;

/// Required columns of the PROCESSOR subtable (5 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("FLAG_ROW", Bool, "Row flag"),
    ColumnDef::scalar("MODE_ID", Int32, "Processor mode id"),
    ColumnDef::scalar("SUB_TYPE", String, "Processor sub type"),
    ColumnDef::scalar("TYPE", String, "Processor type"),
    ColumnDef::scalar("TYPE_ID", Int32, "Processor type id"),
];

/// Optional columns of the PROCESSOR subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] =
    &[ColumnDef::scalar("PASS_ID", Int32, "Processor pass number")];
