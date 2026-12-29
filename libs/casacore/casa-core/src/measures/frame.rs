// SPDX-License-Identifier: LGPL-3.0-or-later
//! Conversion context for measure transformations.
//!
//! [`MeasFrame`] collects the auxiliary data needed by measure reference-frame
//! conversions — an epoch, an observatory position, the UT1−UTC offset,
//! and optionally an IERS EOP table for automatic dUT1/polar-motion lookup.
//!
//! It mirrors C++ `MeasFrame` but stores only the subset of fields relevant to
//! MEpoch, MPosition, MDirection, and MFrequency conversions.

use std::sync::{Arc, Mutex};

use super::direction::MDirection;
use super::epoch::MEpoch;
use super::error::MeasureError;
use super::position::MPosition;
use super::provider::MeasuresProvider;
use super::radial_velocity::MRadialVelocity;

/// IAU precession/nutation model selection.
///
/// Controls which IAU precession and nutation models are used for
/// direction conversions (J2000 ↔ JMEAN ↔ JTRUE ↔ APP) and
/// ITRF transformations.
///
/// The default is [`Iau1976_1980`](IauModel::Iau1976_1980), matching C++
/// casacore's `Precession::STANDARD` (IAU 1976) and `Nutation::STANDARD`
/// (IAU 1980).
///
/// # Example
///
/// ```
/// use casa_core::measures::{MeasFrame, IauModel};
///
/// // Match C++ casacore defaults (IAU 1976/1980)
/// let frame = MeasFrame::new();
///
/// // Use modern IAU 2006/2000A models
/// let frame = MeasFrame::new().with_iau_model(IauModel::Iau2006_2000A);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IauModel {
    /// IAU 1976 precession (Lieske) + IAU 1980 nutation (Wahr).
    ///
    /// This is the default, matching C++ casacore's `Precession::STANDARD`
    /// and `Nutation::STANDARD`. Uses GMST82 + equation of equinoxes (1994)
    /// for sidereal time, and the equinox-based celestial-to-terrestrial
    /// matrix for ITRF.
    #[default]
    Iau1976_1980,

    /// IAU 2006 precession (Capitaine) + IAU 2000A nutation (Mathews).
    ///
    /// The modern standard adopted by IAU Resolution B1 (2006). Uses
    /// GST06A for sidereal time and the CIO-based celestial-to-terrestrial
    /// matrix for ITRF. More accurate than IAU 1976/1980 but produces
    /// slightly different results (~0.01 arcsec at J2000, growing with time).
    Iau2006_2000A,
}

/// Context data required by measure conversions.
///
/// Many epoch conversions (e.g. UTC ↔ UT1, GMST1 ↔ LMST) need external data
/// that is not part of the measure value itself. `MeasFrame` bundles these
/// together, following the same pattern as C++ `casa::MeasFrame`.
///
/// # EOP data
///
/// Attach an explicit measures provider via
/// [`with_measures`](MeasFrame::with_measures) to enable automatic dUT1 and
/// polar-motion lookup. Explicit [`with_dut1`](MeasFrame::with_dut1) values
/// take priority over provider lookups.
///
/// # Builder pattern
///
/// ```
/// use casa_core::measures::MeasFrame;
///
/// let frame = MeasFrame::new()
///     .with_dut1(0.3);  // explicit override takes priority
/// ```
#[derive(Debug, Clone)]
pub struct MeasFrame {
    epoch: Option<MEpoch>,
    position: Option<MPosition>,
    pub(super) setjy_default_observer: bool,
    direction: Option<MDirection>,
    direction_distance_m: f64,
    radial_velocity: Option<MRadialVelocity>,
    dut1_seconds: Option<f64>,
    measures: Option<Arc<dyn MeasuresProvider>>,
    iau_model: IauModel,
    cache: FrameCache,
}

/// Reusable derived state for repeated conversions against the same frame.
///
/// Casacore keeps comparable intermediate state inside its conversion engine.
/// We keep the public builder immutable and hide the reusable state behind
/// interior mutability so repeated conversions can reuse the same epoch/frame
/// derivatives without recomputing them on every call.
#[derive(Debug, Default)]
struct FrameCache {
    tt_jd: Mutex<Option<(f64, f64)>>,
    ut1_jd: Mutex<Option<(f64, f64)>>,
    gast: Mutex<Option<f64>>,
    precession: Mutex<Option<[[f64; 3]; 3]>>,
    nutation: Mutex<Option<[[f64; 3]; 3]>>,
    earth_velocity_au_per_day: Mutex<Option<([f64; 3], f64)>>,
    earth_velocity_ms: Mutex<Option<[f64; 3]>>,
    direction_app: Mutex<Option<[f64; 3]>>,
    direction_j2000: Mutex<Option<[f64; 3]>>,
}

impl Clone for FrameCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

// Compare the two-part dates and every origin without rounding to a single MJD.
fn same_epoch(mut a: &MEpoch, mut b: &MEpoch) -> bool {
    loop {
        if a.value() != b.value() || a.refer() != b.refer() || a.is_razing() != b.is_razing() {
            return false;
        }
        match (a.offset(), b.offset()) {
            (Some(left), Some(right)) => (a, b) = (left, right),
            (None, None) => return true,
            _ => return false,
        }
    }
}

impl MeasFrame {
    /// Creates an empty frame with no context data set.
    pub fn new() -> Self {
        Self {
            epoch: None,
            position: None,
            setjy_default_observer: false,
            direction: None,
            direction_distance_m: 0.0,
            radial_velocity: None,
            dut1_seconds: None,
            measures: None,
            iau_model: IauModel::default(),
            cache: FrameCache::default(),
        }
    }

    /// Sets the reference epoch and returns `self` (builder pattern).
    ///
    /// Changing the epoch refreshes time-dependent conversions. As in
    /// casacore's MCFrame::resetEpoch, a resolved J2000 direction remains
    /// in use until the direction is set again.
    pub fn with_epoch(mut self, epoch: MEpoch) -> Self {
        if self
            .epoch
            .as_ref()
            .is_some_and(|previous| !same_epoch(previous, &epoch))
        {
            self.cache = FrameCache {
                direction_j2000: self.cache.direction_j2000,
                ..FrameCache::default()
            };
        }
        self.epoch = Some(epoch);
        self
    }

    /// Sets the observatory position and returns `self` (builder pattern).
    pub fn with_position(mut self, position: MPosition) -> Self {
        self.position = Some(position);
        self.setjy_default_observer = false;
        self
    }

    /// Use the unconfigured CASA setjy observer for manual point spectra.
    ///
    /// Only frequency conversion reproduces the legacy diurnal correction at
    /// the Cartesian origin. An explicit [`Self::with_position`] clears it.
    pub fn with_setjy_default_observer(mut self) -> Self {
        self.position = Some(MPosition::new_itrf(0., 0., 0.));
        self.setjy_default_observer = true;
        self
    }

    /// Sets the observation direction and returns `self` (builder pattern).
    ///
    /// The direction is used by frequency conversions to compute the radial
    /// velocity component along the line of sight.
    pub fn with_direction(mut self, direction: MDirection) -> Self {
        self.direction = Some(direction);
        self.direction_distance_m = 0.0;
        *self.cache.direction_app.get_mut().unwrap() = None;
        *self.cache.direction_j2000.get_mut().unwrap() = None;
        self
    }

    /// Set an evaluated ephemeris direction and its range at the frame epoch.
    ///
    /// Consumers can convert independently to geocentric apparent place
    /// and J2000, applying observer parallax whenever the conversion crosses
    /// the APP/TOPO boundary.
    pub fn with_ephemeris_direction(self, direction: MDirection, distance_m: f64) -> Self {
        let mut frame = self.with_direction(direction);
        frame.direction_distance_m = distance_m;
        frame
    }

    /// Sets the source radial velocity and returns `self` (builder pattern).
    ///
    /// The radial velocity is used by frequency conversions involving the REST
    /// frame to compute the Doppler shift to the source rest frame.
    pub fn with_radial_velocity(mut self, rv: MRadialVelocity) -> Self {
        self.radial_velocity = Some(rv);
        self
    }

    /// Sets an explicit UT1−UTC offset in seconds (builder pattern).
    ///
    /// This value takes priority over EOP table lookups in [`dut1_for_mjd`].
    /// It is useful when you know the exact dUT1 for your epoch, or for
    /// testing against a specific value.
    ///
    /// [`dut1_for_mjd`]: MeasFrame::dut1_for_mjd
    pub fn with_dut1(mut self, dut1_seconds: f64) -> Self {
        self.dut1_seconds = Some(dut1_seconds);
        self
    }

    /// Selects the IAU precession/nutation model (builder pattern).
    ///
    /// Default is [`IauModel::Iau1976_1980`], matching C++ casacore.
    pub fn with_iau_model(mut self, model: IauModel) -> Self {
        self.iau_model = model;
        self
    }

    /// Attaches an explicit provider for runtime measure-conversion data.
    ///
    /// The table is used by [`dut1_for_mjd`] and [`polar_motion_for_mjd`]
    /// to interpolate values at any epoch within the table range.
    ///
    /// [`dut1_for_mjd`]: MeasFrame::dut1_for_mjd
    /// [`polar_motion_for_mjd`]: MeasFrame::polar_motion_for_mjd
    pub fn with_measures(mut self, measures: Arc<dyn MeasuresProvider>) -> Self {
        self.measures = Some(measures);
        self
    }

    /// Attach a provider used for EOP and any other available runtime inputs.
    pub fn with_eop(self, provider: Arc<dyn MeasuresProvider>) -> Self {
        self.with_measures(provider)
    }

    /// Returns the reference epoch, if set.
    pub fn epoch(&self) -> Option<&MEpoch> {
        self.epoch.as_ref()
    }

    /// Returns the observatory position, if set.
    pub fn position(&self) -> Option<&MPosition> {
        self.position.as_ref()
    }

    /// Returns the observation direction, if set.
    pub fn direction(&self) -> Option<&MDirection> {
        self.direction.as_ref()
    }

    pub(crate) fn direction_in(
        &self,
        target: super::direction::DirectionRef,
        what: &'static str,
    ) -> Result<MDirection, MeasureError> {
        self.direction()
            .ok_or(MeasureError::MissingFrameData { what })?
            .convert_with_parallax(target, self, self.direction_distance_m)
    }

    /// Returns the source radial velocity, if set.
    pub fn radial_velocity(&self) -> Option<&MRadialVelocity> {
        self.radial_velocity.as_ref()
    }

    /// Returns the selected IAU precession/nutation model.
    pub fn iau_model(&self) -> IauModel {
        self.iau_model
    }

    /// Returns the explicit UT1−UTC offset in seconds, if set.
    ///
    /// Prefer [`dut1_for_mjd`] which also consults the EOP table.
    ///
    /// [`dut1_for_mjd`]: MeasFrame::dut1_for_mjd
    pub fn dut1_seconds(&self) -> Option<f64> {
        self.dut1_seconds
    }

    /// Returns the attached measures-data provider, if any.
    pub fn measures(&self) -> Option<&dyn MeasuresProvider> {
        self.measures.as_deref()
    }

    /// Get dUT1 (UT1−UTC) for a given MJD.
    ///
    /// Priority:
    /// 1. Explicit [`with_dut1()`](MeasFrame::with_dut1) override
    /// 2. EOP table interpolation at the given MJD
    /// 3. `None`
    pub fn dut1_for_mjd(&self, mjd: f64) -> Result<Option<f64>, MeasureError> {
        // Explicit override wins
        if let Some(dut1) = self.dut1_seconds {
            return Ok(Some(dut1));
        }
        if let Some(provider) = &self.measures {
            return provider
                .eop_values(mjd)
                .map(|values| values.map(|value| value.dut1_seconds))
                .map_err(|reason| MeasureError::ModelError {
                    model: "IERS EOP",
                    reason,
                });
        }
        Ok(None)
    }

    /// Get polar motion (xp, yp) in arcseconds for a given MJD.
    ///
    /// Returns `None` if no EOP table is attached or the MJD is outside
    /// the table range.
    pub fn polar_motion_for_mjd(&self, mjd: f64) -> Result<Option<(f64, f64)>, MeasureError> {
        let Some(provider) = &self.measures else {
            return Ok(None);
        };
        provider
            .eop_values(mjd)
            .map(|values| values.map(|value| (value.x_arcsec, value.y_arcsec)))
            .map_err(|reason| MeasureError::ModelError {
                model: "IERS EOP",
                reason,
            })
    }

    pub(crate) fn cached_tt_jd<F>(&self, compute: F) -> Result<(f64, f64), MeasureError>
    where
        F: FnOnce() -> Result<(f64, f64), MeasureError>,
    {
        if let Some(value) = *self.cache.tt_jd.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.tt_jd.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_ut1_jd<F>(&self, compute: F) -> Result<(f64, f64), MeasureError>
    where
        F: FnOnce() -> Result<(f64, f64), MeasureError>,
    {
        if let Some(value) = *self.cache.ut1_jd.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.ut1_jd.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_gast<F>(&self, compute: F) -> Result<f64, MeasureError>
    where
        F: FnOnce() -> Result<f64, MeasureError>,
    {
        if let Some(value) = *self.cache.gast.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.gast.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_precession<F>(&self, compute: F) -> Result<[[f64; 3]; 3], MeasureError>
    where
        F: FnOnce() -> Result<[[f64; 3]; 3], MeasureError>,
    {
        if let Some(value) = *self.cache.precession.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.precession.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_nutation<F>(&self, compute: F) -> Result<[[f64; 3]; 3], MeasureError>
    where
        F: FnOnce() -> Result<[[f64; 3]; 3], MeasureError>,
    {
        if let Some(value) = *self.cache.nutation.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.nutation.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_earth_velocity_au_per_day<F>(
        &self,
        compute: F,
    ) -> Result<([f64; 3], f64), MeasureError>
    where
        F: FnOnce() -> Result<([f64; 3], f64), MeasureError>,
    {
        if let Some(value) = *self.cache.earth_velocity_au_per_day.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.earth_velocity_au_per_day.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_earth_velocity_ms<F>(&self, compute: F) -> Result<[f64; 3], MeasureError>
    where
        F: FnOnce() -> Result<[f64; 3], MeasureError>,
    {
        if let Some(value) = *self.cache.earth_velocity_ms.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.earth_velocity_ms.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn with_cached_earth_velocity_ms(self, velocity_ms: [f64; 3]) -> Self {
        *self.cache.earth_velocity_ms.lock().unwrap() = Some(velocity_ms);
        self
    }

    pub(crate) fn cached_direction_j2000<F>(&self, compute: F) -> Result<[f64; 3], MeasureError>
    where
        F: FnOnce() -> Result<[f64; 3], MeasureError>,
    {
        if let Some(value) = *self.cache.direction_j2000.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.direction_j2000.lock().unwrap() = Some(value);
        Ok(value)
    }

    pub(crate) fn cached_direction_app<F>(&self, compute: F) -> Result<[f64; 3], MeasureError>
    where
        F: FnOnce() -> Result<[f64; 3], MeasureError>,
    {
        if let Some(value) = *self.cache.direction_app.lock().unwrap() {
            return Ok(value);
        }
        let value = compute()?;
        *self.cache.direction_app.lock().unwrap() = Some(value);
        Ok(value)
    }
}

impl Default for MeasFrame {
    fn default() -> Self {
        Self::new()
    }
}
