// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the OBSERVATION subtable.
//!
//! Cf. C++ `MSObservationEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the OBSERVATION subtable (9 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("FLAG_ROW", Bool, "Row flag"),
    ColumnDef::variable("LOG", String, 1, "Observing log"),
    ColumnDef::scalar("OBSERVER", String, "Name of observer(s)"),
    ColumnDef::scalar("PROJECT", String, "Project identification string"),
    ColumnDef::scalar(
        "RELEASE_DATE",
        Float64,
        "Release date when data becomes public",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
    ColumnDef::variable("SCHEDULE", String, 1, "Observing schedule"),
    ColumnDef::scalar("SCHEDULE_TYPE", String, "Observing schedule type"),
    ColumnDef::scalar("TELESCOPE_NAME", String, "Telescope Name (e.g. WSRT, VLBA)"),
    ColumnDef::fixed("TIME_RANGE", Float64, &[2], "Start and end of observation")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the OBSERVATION subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
