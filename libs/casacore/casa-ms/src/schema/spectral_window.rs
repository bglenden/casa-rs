// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the SPECTRAL_WINDOW subtable.
//!
//! Cf. C++ `MSSpWindowEnums.h`.

use casa_core::PrimitiveType::{Bool, Float64, Int32, String};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the SPECTRAL_WINDOW subtable (14 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::variable(
        "CHAN_FREQ",
        Float64,
        1,
        "Center frequencies for each channel in the data matrix",
    )
    .with_unit("Hz")
    .with_measure(Some(MeasureType::Frequency), ""),
    ColumnDef::variable("CHAN_WIDTH", Float64, 1, "Channel width for each channel").with_unit("Hz"),
    ColumnDef::variable(
        "EFFECTIVE_BW",
        Float64,
        1,
        "Effective noise bandwidth of each channel",
    )
    .with_unit("Hz"),
    ColumnDef::scalar("FLAG_ROW", Bool, "Row flag"),
    ColumnDef::scalar("FREQ_GROUP", Int32, "Frequency group"),
    ColumnDef::scalar("FREQ_GROUP_NAME", String, "Frequency group name"),
    ColumnDef::scalar("IF_CONV_CHAIN", Int32, "The IF conversion chain number"),
    ColumnDef::scalar("MEAS_FREQ_REF", Int32, "Frequency Measure reference"),
    ColumnDef::scalar("NAME", String, "Spectral window name"),
    ColumnDef::scalar("NET_SIDEBAND", Int32, "Net sideband"),
    ColumnDef::scalar("NUM_CHAN", Int32, "Number of spectral channels"),
    ColumnDef::scalar("REF_FREQUENCY", Float64, "The reference frequency")
        .with_unit("Hz")
        .with_measure(Some(MeasureType::Frequency), ""),
    ColumnDef::variable(
        "RESOLUTION",
        Float64,
        1,
        "The effective noise bandwidth for each channel",
    )
    .with_unit("Hz"),
    ColumnDef::scalar(
        "TOTAL_BANDWIDTH",
        Float64,
        "The total bandwidth for this window",
    )
    .with_unit("Hz"),
];

/// Optional columns of the SPECTRAL_WINDOW subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[
    ColumnDef::variable(
        "ASSOC_NATURE",
        String,
        1,
        "Nature of association with other spectral window",
    ),
    ColumnDef::variable("ASSOC_SPW_ID", Int32, 1, "Associated spectral window id"),
    ColumnDef::scalar("BBC_NO", Int32, "Baseband converter number"),
    ColumnDef::scalar("BBC_SIDEBAND", Int32, "BBC sideband"),
    ColumnDef::scalar("DOPPLER_ID", Int32, "Doppler id, pointer to DOPPLER table"),
    ColumnDef::scalar("RECEIVER_ID", Int32, "Receiver id for this spectral window"),
];
