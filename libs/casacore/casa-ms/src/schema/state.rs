// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the STATE subtable.
//!
//! Cf. C++ `MSStateEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};

use crate::column_def::ColumnDef;

/// Required columns of the STATE subtable (7 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("CAL", Float64, "Noise calibration temperature").with_unit("K"),
    ColumnDef::scalar("FLAG_ROW", Bool, "Row flag"),
    ColumnDef::scalar("LOAD", Float64, "Load temperature").with_unit("K"),
    ColumnDef::scalar("OBS_MODE", String, "Observing mode, e.g. OFF_SPECTRUM"),
    ColumnDef::scalar("REF", Bool, "True for a reference observation"),
    ColumnDef::scalar("SIG", Bool, "True if the source signal is being observed"),
    ColumnDef::scalar(
        "SUB_SCAN",
        Int32,
        "Sub scan number, relative to scan number",
    ),
];

/// Optional columns of the STATE subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
