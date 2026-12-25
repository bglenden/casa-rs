// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the SYSCAL subtable.
//!
//! Cf. C++ `MSSysCalEnums.h`.

use casa_core::PrimitiveType::{Bool, Float32, Float64, Int32};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the SYSCAL subtable (5 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA_ID", Int32, "Antenna Id"),
    ColumnDef::scalar("FEED_ID", Int32, "Feed id"),
    ColumnDef::scalar("INTERVAL", Float64, "Interval for which data is relevant").with_unit("s"),
    ColumnDef::scalar("SPECTRAL_WINDOW_ID", Int32, "Spectral window id"),
    ColumnDef::scalar(
        "TIME",
        Float64,
        "Midpoint of time for which data is relevant",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the SYSCAL subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar(
        "PHASE_DIFF",
        Float32,
        "Phase difference between receptor 2 and receptor 1",
    )
    .with_unit("rad"),
    ColumnDef::scalar("PHASE_DIFF_FLAG", Bool, "Flag for PHASE_DIFF"),
    ColumnDef::variable("TANT", Float32, 1, "Antenna temperature").with_unit("K"),
    ColumnDef::scalar("TANT_FLAG", Bool, "Flag for TANT"),
    ColumnDef::variable("TANT_SPECTRUM", Float32, 2, "Antenna temperature spectrum").with_unit("K"),
    ColumnDef::variable(
        "TANT_TSYS",
        Float32,
        1,
        "Ratio of antenna temperature to system temperature",
    ),
    ColumnDef::scalar("TANT_TSYS_FLAG", Bool, "Flag for TANT_TSYS"),
    ColumnDef::variable(
        "TANT_TSYS_SPECTRUM",
        Float32,
        2,
        "Spectrum of Tant/Tsys ratio",
    ),
    ColumnDef::variable("TCAL", Float32, 1, "Calibration temperature").with_unit("K"),
    ColumnDef::scalar("TCAL_FLAG", Bool, "Flag for TCAL"),
    ColumnDef::variable(
        "TCAL_SPECTRUM",
        Float32,
        2,
        "Calibration temperature spectrum",
    )
    .with_unit("K"),
    ColumnDef::variable("TRX", Float32, 1, "Receiver temperature").with_unit("K"),
    ColumnDef::scalar("TRX_FLAG", Bool, "Flag for TRX"),
    ColumnDef::variable("TRX_SPECTRUM", Float32, 2, "Receiver temperature spectrum").with_unit("K"),
    ColumnDef::variable("TSKY", Float32, 1, "Sky temperature").with_unit("K"),
    ColumnDef::scalar("TSKY_FLAG", Bool, "Flag for TSKY"),
    ColumnDef::variable("TSKY_SPECTRUM", Float32, 2, "Sky temperature spectrum").with_unit("K"),
    ColumnDef::variable("TSYS", Float32, 1, "System temperature").with_unit("K"),
    ColumnDef::scalar("TSYS_FLAG", Bool, "Flag for TSYS"),
    ColumnDef::variable("TSYS_SPECTRUM", Float32, 2, "System temperature spectrum").with_unit("K"),
];
