// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the HISTORY subtable.
//!
//! Cf. C++ `MSHistoryEnums.h`.

use casa_core::PrimitiveType::{Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the HISTORY subtable (9 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("APPLICATION", String, "Application name"),
    ColumnDef::variable("APP_PARAMS", String, 1, "Application parameters"),
    ColumnDef::variable("CLI_COMMAND", String, 1, "CLI command sequence"),
    ColumnDef::scalar("MESSAGE", String, "Log message"),
    ColumnDef::scalar("OBJECT_ID", Int32, "Originating ObjectID"),
    ColumnDef::scalar(
        "OBSERVATION_ID",
        Int32,
        "Observation id (index in OBSERVATION table)",
    ),
    ColumnDef::scalar(
        "ORIGIN",
        String,
        "(Source code) origin from which message originated",
    ),
    ColumnDef::scalar(
        "PRIORITY",
        String,
        "Message priority (DEBUGGING, WARN, NORMAL, SEVERE)",
    ),
    ColumnDef::scalar("TIME", Float64, "Timestamp of message")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the HISTORY subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
