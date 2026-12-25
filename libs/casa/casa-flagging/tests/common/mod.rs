// SPDX-License-Identifier: LGPL-3.0-or-later

#[path = "../../../../casacore/casa-ms/tests/common/ms_fixture.rs"]
mod ms_fixture;

#[cfg(feature = "msv4")]
pub use casa_ms::subtable_rows::row_from_defs as make_subtable_row;
pub use ms_fixture::{
    NUM_CHAN, NUM_CORR, TIME_BASE_SECONDS, add_main_row, create_msexplore_averaging_fixture_ms,
    create_msexplore_fixture_in_memory, create_msexplore_fixture_ms,
    create_two_polarization_fixture_ms,
};
