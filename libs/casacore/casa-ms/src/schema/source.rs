// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the SOURCE subtable.
//!
//! Cf. C++ `MSSourceEnums.h`.

use casa_core::PrimitiveType::{Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the SOURCE subtable (10 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar(
        "CALIBRATION_GROUP",
        Int32,
        "Number of grouping for calibration purpose",
    ),
    ColumnDef::scalar(
        "CODE",
        String,
        "Special characteristics of source, e.g. Bandpass calibrator",
    ),
    ColumnDef::fixed("DIRECTION", Float64, &[2], "Direction (e.g. RA, DEC)")
        .with_unit("rad")
        .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar(
        "INTERVAL",
        Float64,
        "Interval of time for which this set of parameters is accurate",
    )
    .with_unit("s"),
    ColumnDef::scalar(
        "NAME",
        String,
        "Name of source as given during observations",
    ),
    ColumnDef::scalar("NUM_LINES", Int32, "Number of spectral lines"),
    ColumnDef::fixed("PROPER_MOTION", Float64, &[2], "Proper motion").with_unit("rad/s"),
    ColumnDef::scalar("SOURCE_ID", Int32, "Source id"),
    ColumnDef::scalar(
        "SPECTRAL_WINDOW_ID",
        Int32,
        "ID for this spectral window setup",
    ),
    ColumnDef::scalar(
        "TIME",
        Float64,
        "Midpoint of time for which this set of parameters is accurate",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the SOURCE subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::fixed(
        "POSITION",
        Float64,
        &[3],
        "Position (e.g. for solar system objects)",
    )
    .with_unit("m")
    .with_measure(Some(MeasureType::Position), "ITRF"),
    ColumnDef::scalar("PULSAR_ID", Int32, "Pulsar Id"),
    ColumnDef::variable("REST_FREQUENCY", Float64, 1, "Line rest frequency")
        .with_unit("Hz")
        .with_measure(Some(MeasureType::Frequency), "REST"),
    // String is a placeholder here. The MS writer stores SOURCE_MODEL as a record.
    ColumnDef::scalar("SOURCE_MODEL", String, "Component Source Model"),
    ColumnDef::variable("SYSVEL", Float64, 1, "Systemic velocity at reference")
        .with_unit("m/s")
        .with_measure(Some(MeasureType::RadialVelocity), "LSRK"),
    ColumnDef::variable("TRANSITION", String, 1, "Line Transition name"),
];
