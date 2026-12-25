// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the FREQ_OFFSET subtable.
//!
//! Cf. C++ `MSFreqOffsetEnums.h`.

use casa_core::PrimitiveType::{Float64, Int32};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the FREQ_OFFSET subtable (7 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA1", Int32, "Antenna 1"),
    ColumnDef::scalar("ANTENNA2", Int32, "Antenna 2"),
    ColumnDef::scalar("FEED_ID", Int32, "Feed id"),
    ColumnDef::scalar("INTERVAL", Float64, "Time interval").with_unit("s"),
    ColumnDef::scalar("OFFSET", Float64, "Frequency offset").with_unit("Hz"),
    ColumnDef::scalar("SPECTRAL_WINDOW_ID", Int32, "Spectral window id"),
    ColumnDef::scalar(
        "TIME",
        Float64,
        "Midpoint of time for which this set of parameters is accurate",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the FREQ_OFFSET subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
