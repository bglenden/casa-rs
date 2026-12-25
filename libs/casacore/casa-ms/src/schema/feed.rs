// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the FEED subtable.
//!
//! Cf. C++ `MSFeedEnums.h`.

use casa_core::PrimitiveType::{Complex32, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the FEED subtable (12 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA_ID", Int32, "ID of antenna in this array"),
    ColumnDef::scalar("BEAM_ID", Int32, "Id for BEAM model"),
    ColumnDef::variable(
        "BEAM_OFFSET",
        Float64,
        2,
        "Beam position offset (on sky but in antenna reference frame)",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("FEED_ID", Int32, "Feed id"),
    ColumnDef::scalar(
        "INTERVAL",
        Float64,
        "Interval for which this set of parameters is accurate",
    )
    .with_unit("s"),
    ColumnDef::scalar(
        "NUM_RECEPTORS",
        Int32,
        "Number of receptors on this feed (probably 1 or 2)",
    ),
    ColumnDef::variable(
        "POL_RESPONSE",
        Complex32,
        2,
        "D-matrix i.e. leakage between two receptors",
    ),
    ColumnDef::variable(
        "POLARIZATION_TYPE",
        String,
        1,
        "Type of polarization to which a given RECEPTOR responds",
    ),
    ColumnDef::fixed(
        "POSITION",
        Float64,
        &[3],
        "Position of feed relative to feed reference position",
    )
    .with_unit("m")
    .with_measure(Some(MeasureType::Position), "ITRF"),
    ColumnDef::variable(
        "RECEPTOR_ANGLE",
        Float64,
        1,
        "The reference angle for polarization",
    )
    .with_unit("rad"),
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

/// Optional columns of the FEED subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("FOCUS_LENGTH", Float64, "Focus length").with_unit("m"),
    ColumnDef::scalar(
        "PHASED_FEED_ID",
        Int32,
        "Index into optional PHASED_FEED table",
    ),
];
