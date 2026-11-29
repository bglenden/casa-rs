// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stored autocorrelation coordinates and the selected antenna's pointing.

#[cfg(feature = "msv4")]
mod msv4;
mod native;

use std::path::Path;

use casa_core::measures::direction::DirectionRef;
use casa_observation::{AntennaId, AntennaPointing};

use super::{ObservationError, creation::default_memory_bytes};
use crate::{MeasurementSet, selection::MsSelection};

/// One acquired and displayed autocorrelation in the PlotMS iterator.
pub struct Acquisition {
    /// Integration centre in seconds from the plot's time origin.
    pub time_s: f64,
    /// Stored numeric scan.
    pub scan: i32,
    /// Field ID in the source catalogue.
    pub field: i32,
}

/// Coordinates for a nonaveraged, single-window antenna pointing export.
/// No physical row positions, data-description IDs or visibility values leave
/// the adapter. This profile has one selected autocorrelation per iterator
/// buffer, so the displayed channel and correlation are both the first.
pub struct PointingPlot {
    /// Exact source antenna row or catalogue ID.
    pub antenna: u32,
    /// Antenna label for the verbose text column, with its pad.
    pub antenna_label: String,
    /// The selected window's source identifier.
    pub window: u32,
    /// Frequency of the first channel, in Hz.
    pub frequency_hz: f64,
    /// First correlation's casacore Stokes code.
    pub correlation: i32,
    /// Source observing session ID.
    pub observation: u32,
    /// The origin of the acquired and pointing times, in MJD seconds.
    pub time_origin_mjd_s: f64,
    /// Constant, J2000 beam pointing samples in the same time system.
    pub pointing: AntennaPointing,
    /// Autocorrelations in plot iterator order.
    pub acquisitions: Vec<Acquisition>,
}

/// Read the single-window profile from an already opened native MS, using
/// its normal row selector. `None` leaves a broader native profile to the
/// existing PlotMS iterator.
/// # Errors
/// The memory grant cannot hold the selected coordinates or a required
/// native cell cannot be read.
pub fn read_native(
    ms: &MeasurementSet,
    selection: &MsSelection,
    name: &str,
) -> Result<Option<PointingPlot>, ObservationError> {
    native::read(ms, selection, name, default_memory_bytes()?)
}

/// Read the base group of a single-dataset MSv4 processing set, and just the
/// named antenna's beam pointing and autocorrelation coordinates.
/// # Errors
/// The dataset exceeds the memory grant, changes generation, or lacks the
/// simple pointing, acquisition, or axis metadata requested by this profile.
pub fn read_msv4(path: &Path, name: &str) -> Result<PointingPlot, ObservationError> {
    #[cfg(feature = "msv4")]
    {
        msv4::read(path, name, default_memory_bytes()?)
    }
    #[cfg(not(feature = "msv4"))]
    {
        let _ = (path, name);
        Err(unavailable("MSv4 antenna pointing in this build"))
    }
}

fn single_track(
    mut series: casa_observation::PointingSeries,
    antenna: AntennaId,
) -> Option<AntennaPointing> {
    if !series.store_has_pointing || series.frame != DirectionRef::J2000 || series.terms != 1 {
        return None;
    }
    let track = series.antennas.remove(&antenna)?;
    (track.times_s().len() >= 4 && track.times_s().windows(2).all(|pair| pair[0] < pair[1]))
        .then_some(track)
}

fn grant(required: usize, budget: usize) -> Result<(), ObservationError> {
    if required > budget {
        Err(ObservationError::OverBudget {
            what: "PlotMS antenna pointing coordinates",
            required,
            budget,
        })
    } else {
        Ok(())
    }
}

fn unavailable(what: &'static str) -> ObservationError {
    ObservationError::Unsupported { what }
}
