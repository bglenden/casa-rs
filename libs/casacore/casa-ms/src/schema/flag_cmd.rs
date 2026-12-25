// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the FLAG_CMD subtable.
//!
//! Cf. C++ `MSFlagCmdEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the FLAG_CMD subtable (8 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar(
        "APPLIED",
        Bool,
        "True if flag has been applied to main table",
    ),
    ColumnDef::scalar("COMMAND", String, "Flagging command string"),
    ColumnDef::scalar(
        "INTERVAL",
        Float64,
        "Time interval for which this flag command applies",
    )
    .with_unit("s"),
    ColumnDef::scalar("LEVEL", Int32, "Flag level - revision level"),
    ColumnDef::scalar("REASON", String, "Flag reason, user specified"),
    ColumnDef::scalar("SEVERITY", Int32, "Severity code (0-10)"),
    ColumnDef::scalar(
        "TIME",
        Float64,
        "Midpoint of interval for which this flag command applies",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
    ColumnDef::scalar("TYPE", String, "Type of flag command (FLAG or UNFLAG)"),
];

/// Optional columns of the FLAG_CMD subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
