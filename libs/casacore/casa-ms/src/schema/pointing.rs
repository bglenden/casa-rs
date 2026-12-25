// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the POINTING subtable.
//!
//! Cf. C++ `MSPointingEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the POINTING subtable (9 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA_ID", Int32, "Antenna Id"),
    ColumnDef::variable(
        "DIRECTION",
        Float64,
        2,
        "Antenna pointing direction as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("INTERVAL", Float64, "Time interval").with_unit("s"),
    ColumnDef::scalar("NAME", String, "Pointing position name"),
    ColumnDef::scalar("NUM_POLY", Int32, "Series order"),
    ColumnDef::variable(
        "TARGET",
        Float64,
        2,
        "Target direction as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("TIME", Float64, "Time interval midpoint")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
    ColumnDef::scalar(
        "TIME_ORIGIN",
        Float64,
        "Time origin for the directions and rates",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
    ColumnDef::scalar("TRACKING", Bool, "Tracking flag - True if on position"),
];

/// Optional columns of the POINTING subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::fixed("ENCODER", Float64, &[2], "Encoder values")
        .with_unit("rad")
        .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("ON_SOURCE", Bool, "On source flag"),
    ColumnDef::scalar("OVER_THE_TOP", Bool, "The antenna is driven past zenith"),
    ColumnDef::scalar("POINTING_MODEL_ID", Int32, "Pointing model id"),
    ColumnDef::variable(
        "POINTING_OFFSET",
        Float64,
        2,
        "A priori pointing corrections as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::variable(
        "SOURCE_OFFSET",
        Float64,
        2,
        "Offset from source as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
];
