// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column definitions for the DOPPLER subtable.
//!
//! Cf. C++ `MSDopplerEnums.h`.

use casa_core::PrimitiveType::{Float64, Int32};
use casa_measures::table_measures::MeasureType;

use crate::column_def::ColumnDef;

/// Required columns of the DOPPLER subtable (4 columns).
pub const REQUIRED_COLUMNS: &[ColumnDef] = &[
    ColumnDef::scalar("DOPPLER_ID", Int32, "Doppler tracking id"),
    ColumnDef::scalar("SOURCE_ID", Int32, "Source id, pointer to SOURCE table"),
    ColumnDef::scalar(
        "TRANSITION_ID",
        Int32,
        "Transition id, index into list of transitions in SOURCE",
    ),
    ColumnDef::scalar("VELDEF", Float64, "Velocity definition of Doppler shift")
        .with_unit("m/s")
        .with_measure(Some(MeasureType::Doppler), "RADIO"),
];

/// Optional columns of the DOPPLER subtable.
pub const OPTIONAL_COLUMNS: &[ColumnDef] = &[];
