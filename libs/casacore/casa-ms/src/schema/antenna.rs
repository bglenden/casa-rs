// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the ANTENNA subtable.
//!
//! Cf. C++ `MSAntennaEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the ANTENNA subtable (8 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("DISH_DIAMETER", Float64, "Physical diameter of dish").with_unit("m"),
    ColumnDef::scalar("FLAG_ROW", Bool, "Flag for this row"),
    ColumnDef::scalar("MOUNT", String, "Mount type e.g. alt-az, equatorial, etc."),
    ColumnDef::scalar("NAME", String, "Antenna name, e.g. VLA22, CA03"),
    ColumnDef::fixed(
        "OFFSET",
        Float64,
        &[3],
        "Axes offset of mount to FEED REFERENCE point",
    )
    .with_unit("m")
    .with_measure(Some(MeasureType::Position), "ITRF"),
    ColumnDef::fixed(
        "POSITION",
        Float64,
        &[3],
        "Antenna X,Y,Z phase reference position",
    )
    .with_unit("m")
    .with_measure(Some(MeasureType::Position), "ITRF"),
    ColumnDef::scalar("STATION", String, "Station (antenna pad) name"),
    ColumnDef::scalar("TYPE", String, "Antenna type (e.g. GROUND-BASED)"),
];

/// Optional columns of the ANTENNA subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::fixed(
        "MEAN_ORBIT",
        Float64,
        &[6],
        "Mean Keplerian orbital elements",
    ),
    ColumnDef::scalar("ORBIT_ID", Int32, "Index into optional ORBIT table"),
    ColumnDef::scalar(
        "PHASED_ARRAY_ID",
        Int32,
        "Index into optional PHASED_ARRAY table",
    ),
];
