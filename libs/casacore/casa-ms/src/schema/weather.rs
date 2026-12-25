// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the WEATHER subtable.
//!
//! Cf. C++ `MSWeatherEnums.h`.

use casa_core::PrimitiveType::{Bool, Float32, Float64, Int32};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the WEATHER subtable (3 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("ANTENNA_ID", Int32, "Antenna number"),
    ColumnDef::scalar("INTERVAL", Float64, "Interval over which data is relevant").with_unit("s"),
    ColumnDef::scalar(
        "TIME",
        Float64,
        "An MEpoch specifying the midpoint of the time for which data is relevant",
    )
    .with_unit("s")
    .with_measure(Some(MeasureType::Epoch), "UTC"),
];

/// Optional columns of the WEATHER subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("DEW_POINT", Float32, "Dew point").with_unit("K"),
    ColumnDef::scalar("DEW_POINT_FLAG", Bool, "Flag for dew point"),
    ColumnDef::scalar("H2O", Float32, "Average column density of water-vapor").with_unit("m-2"),
    ColumnDef::scalar("H2O_FLAG", Bool, "Flag for H2O"),
    ColumnDef::scalar(
        "IONOS_ELECTRON",
        Float32,
        "Average column density of electrons",
    )
    .with_unit("m-2"),
    ColumnDef::scalar("IONOS_ELECTRON_FLAG", Bool, "Flag for IONOS_ELECTRON"),
    ColumnDef::scalar("PRESSURE", Float32, "Ambient atmospheric pressure").with_unit("hPa"),
    ColumnDef::scalar("PRESSURE_FLAG", Bool, "Flag for pressure"),
    ColumnDef::scalar("REL_HUMIDITY", Float32, "Ambient relative humidity").with_unit("%"),
    ColumnDef::scalar("REL_HUMIDITY_FLAG", Bool, "Flag for rel humidity"),
    ColumnDef::scalar(
        "TEMPERATURE",
        Float32,
        "Ambient air temperature for antenna",
    )
    .with_unit("K"),
    ColumnDef::scalar("TEMPERATURE_FLAG", Bool, "Flag for temperature"),
    ColumnDef::scalar("WIND_DIRECTION", Float32, "Average wind direction").with_unit("rad"),
    ColumnDef::scalar("WIND_DIRECTION_FLAG", Bool, "Flag for wind direction"),
    ColumnDef::scalar("WIND_SPEED", Float32, "Average wind speed").with_unit("m/s"),
    ColumnDef::scalar("WIND_SPEED_FLAG", Bool, "Flag for wind speed"),
];
