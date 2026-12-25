// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the FIELD subtable.
//!
//! Cf. C++ `MSFieldEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the FIELD subtable (9 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar(
        "CODE",
        String,
        "Special characteristics of field, e.g. Bandpass calibrator",
    ),
    ColumnDef::variable(
        "DELAY_DIR",
        Float64,
        2,
        "Direction of delay center (e.g. RA, DEC) as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("FLAG_ROW", Bool, "Row Flag"),
    ColumnDef::scalar("NAME", String, "Name of this field"),
    ColumnDef::scalar("NUM_POLY", Int32, "Polynomial order of *_DIR columns"),
    ColumnDef::variable(
        "PHASE_DIR",
        Float64,
        2,
        "Direction of phase center (e.g. RA, DEC) as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::variable(
        "REFERENCE_DIR",
        Float64,
        2,
        "Direction of REFERENCE Center (e.g. RA, DEC) as polynomial in time",
    )
    .with_unit("rad")
    .with_measure(Some(MeasureType::Direction), "J2000"),
    ColumnDef::scalar("SOURCE_ID", Int32, "Source id"),
    ColumnDef::scalar("TIME", Float64, "Time origin for direction and rate")
        .with_unit("s")
        .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the FIELD subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[ColumnDef::scalar(
    "EPHEMERIS_ID",
    Int32,
    "Ephemeris id, index into EPHEMERIS table",
)];
