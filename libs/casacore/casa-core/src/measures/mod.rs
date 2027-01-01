// SPDX-License-Identifier: LGPL-3.0-or-later
//! Astronomical measures: typed physical quantities with reference frames.
//!
//! This module provides the casacore *measures* system — physical quantities
//! (epochs, positions, directions, frequencies, radial velocities, Doppler
//! shifts, Earth magnetic fields, baselines, and UVW coordinates) that carry
//! both a numeric value and a reference frame. Reference-frame conversions
//! use the IAU SOFA algorithms via the [`sofars`] crate together with
//! casacore's own IAU 1976/1980/1982 and FK4 series where CASA parity
//! requires them.
//!
//! ## Key types
//!
//! - [`MEpoch`] — a time instant in one of 12 time scales (UTC, TAI, TT, etc.),
//!   equivalent to C++ `casa::MEpoch`.
//! - [`MPosition`] — a 3D position in ITRF or WGS84, equivalent to C++
//!   `casa::MPosition`.
//! - [`MDirection`](direction::MDirection) — a sky direction in J2000, GALACTIC,
//!   etc., equivalent to C++ `casa::MDirection`.
//! - [`MEarthMagnetic`] — an Earth magnetic
//!   field vector tagged with a reference frame, equivalent to C++
//!   `casa::MEarthMagnetic`.
//! - [`MFrequency`](frequency::MFrequency) — a spectral frequency in LSRK,
//!   BARY, TOPO, etc., equivalent to C++ `casa::MFrequency`.
//! - [`MDoppler`](doppler::MDoppler) — a Doppler shift in RADIO, Z, BETA, etc.,
//!   equivalent to C++ `casa::MDoppler`.
//! - [`MeasFrame`] — conversion context carrying epoch, position, direction,
//!   and UT1−UTC offset.
//! - [`MjdHighPrec`] — high-precision Modified Julian Date (day + fraction),
//!   equivalent to C++ `MVEpoch`.
//! - [`UvwMachine`] — the rotation of UVW coordinates between two phase
//!   centres and reference frames, equivalent to C++ `casa::UVWMachine`.
//!
//! ## Record serialization
//!
//! The [`record`] submodule provides `to_record` / `from_record` functions
//! that produce [`RecordValue`](crate::RecordValue) in the same layout as C++
//! `MeasureHolder`, ensuring on-disk compatibility.
//!
//! ## Examples
//!
//! ```no_run
//! use std::sync::Arc;
//! use casa_core::measures::{MEpoch, EpochRef, MeasFrame, MeasuresProvider};
//!
//! # fn application_measures_provider() -> Arc<dyn MeasuresProvider> {
//! #     todo!("open and inject the application's measures runtime")
//! # }
//!
//! // Convert J2000.0 from UTC to TAI
//! let utc = MEpoch::from_mjd(51544.5, EpochRef::UTC);
//! let frame = MeasFrame::new().with_measures(application_measures_provider());
//! let tai = utc.convert_to(EpochRef::TAI, &frame).unwrap();
//! let diff_s = (tai.value().as_mjd() - utc.value().as_mjd()) * 86400.0;
//! assert!((diff_s - 32.0).abs() < 0.01);
//! ```

mod casacore_aberration;
mod casacore_frames;
mod casacore_nutation;
mod casacore_sidereal;

pub mod baseline;
pub mod direction;
pub mod doppler;
pub mod earth_magnetic;
pub mod ephemeris;
pub mod epoch;
pub mod error;
pub mod frame;
pub mod frequency;
pub mod frequency_conversion;
pub mod position;
pub mod provider;
pub mod radial_velocity;
pub mod record;
pub mod uvw;
pub mod uvw_machine;
pub mod views;

mod position_angle;

// Re-exports for convenience.
pub use baseline::UvwFrame;
pub use earth_magnetic::{
    EarthMagneticRef, IgrfSample, MEarthMagnetic, calculate_igrf, calculate_igrf_at_shell_offset,
    ionospheric_pierce_point,
};
pub use epoch::{EpochRef, MEpoch, MjdHighPrec};
pub use error::MeasureError;
pub use frame::{IauModel, MeasFrame};
pub use frequency_conversion::PreparedFrequencyConversion;
pub use position::{MPosition, PositionRef};
pub use provider::{
    EopValues, MeasuresProvider, MeasuresProviderState, NamedSourceDirection, ObservatoryPosition,
};
pub use record::{
    direction_from_record, direction_to_record, doppler_from_record, doppler_to_record,
    epoch_from_record, epoch_to_record, frequency_from_record, frequency_to_record,
    position_from_record, position_from_record_preserving_offset, position_to_record,
    radial_velocity_from_record, radial_velocity_from_record_in_frame, radial_velocity_to_record,
};
pub use uvw::MUvw;
pub use uvw_machine::UvwMachine;
pub use views::{EpochView, FrequencyView, UvwView};
