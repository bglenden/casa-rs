// SPDX-License-Identifier: LGPL-3.0-or-later
// Ported from ATM's ATMSkyStatus.cc (`RT`, `RTRJ` and their accessors),
// (c) Instituto de Estructura de la Materia, Pardo et al.,
// LGPL-2.1-or-later.
//! The sky's brightness through the atmosphere (ATM's `SkyStatus`, forward
//! radiative transfer only).
//!
//! Along a line of sight of airmass m, layer j of opacity τⱼ (its dry
//! opacity plus its wet opacity scaled to the water column) at temperature
//! Tⱼ adds B(Tⱼ)·e^(−m Σ_{i<j} τᵢ)·(1 − e^(−m τⱼ)) to the radiance, where
//! B(T) = 1/(e^(hν/kT) − 1) is the Planck occupation. The background at
//! T_bg is attenuated by the whole column. A receiver with sky coupling η
//! sees η times that plus (1 − η)·B(T_spill) from its spillover. The
//! equivalent blackbody temperature is the T with B(T) equal to the
//! radiance, T_ebb = (hν/k) / ln(1 + 1/radiance); the Rayleigh–Jeans
//! temperature is (hν/k)·radiance.
//!
//! ATM's `SkyStatus` keeps a user water column, airmass and background
//! temperature as state and offers dozens of overloads that default some
//! of them. Here every condition is an explicit field of [`Sky`]. The
//! water-vapour retrievals from radiometers and FTS spectra, and the
//! sky-coupling retrievals, are not ported.

use crate::AtmosphereError;
use crate::absorption::{AbsorptionChannel, AbsorptionProfile};

/// h/k in K/GHz, as ATM's radiative transfer writes it.
const H_OVER_K: f64 = 0.04799274551;

/// The conditions a sky brightness is computed for.
///
/// ATM's defaults differ by accessor. Its `SkyStatus` starts with a 1 mm
/// water column (CASA's `at` tool resets it to the profile's own column),
/// airmass 1 and a 2.73 K background. The per-channel `getTebbSky`
/// overloads default to coupling 1 and a 100 K spillover; the window
/// averages `getAverageTebbSky` to coupling 1 and the ground temperature.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sky {
    /// Zenith precipitable water column, metres.
    pub water_column_m: f64,
    /// Airmass of the line of sight (1 at the zenith).
    pub airmass: f64,
    /// Fraction of the beam on the sky (the rest sees the spillover).
    pub sky_coupling: f64,
    /// Temperature of the spillover, kelvin.
    pub spill_temperature_k: f64,
    /// Temperature of the sky background beyond the atmosphere, kelvin.
    pub background_temperature_k: f64,
}

impl Sky {
    /// The conditions of ATM's per-channel `getTebbSky(spwid, nc, wh2o)`:
    /// the zenith, perfect coupling, a 100 K spillover and a 2.73 K
    /// background.
    #[must_use]
    pub fn zenith(water_column_m: f64) -> Self {
        Self {
            water_column_m,
            airmass: 1.0,
            sky_coupling: 1.0,
            spill_temperature_k: 100.0,
            background_temperature_k: 2.73,
        }
    }

    /// ATM's checks before radiative transfer: a finite non-negative water
    /// column, a finite airmass of at least 1, a finite background temperature
    /// of at least 0 K, a spillover between 0 and 350 K, and a finite coupling
    /// (between 0 and 1 for a single channel).
    fn validate(&self, check_coupling: bool) -> Result<(), AtmosphereError> {
        let invalid = |what: String| Err(AtmosphereError::InvalidParameter(what));
        if !self.water_column_m.is_finite() || self.water_column_m < 0.0 {
            return invalid(format!(
                "water column {} m is negative or not finite",
                self.water_column_m
            ));
        }
        if !self.sky_coupling.is_finite()
            || (check_coupling && !(0.0..=1.0).contains(&self.sky_coupling))
        {
            return invalid(format!(
                "sky coupling {} is outside 0 to 1",
                self.sky_coupling
            ));
        }
        if !self.airmass.is_finite() || self.airmass < 1.0 {
            return invalid(format!("airmass {} is below 1 or not finite", self.airmass));
        }
        if !(0.0..=350.0).contains(&self.spill_temperature_k) {
            return invalid(format!(
                "spillover temperature {} K is outside 0 to 350 K",
                self.spill_temperature_k
            ));
        }
        if !self.background_temperature_k.is_finite() || self.background_temperature_k < 0.0 {
            return invalid(format!(
                "background temperature {} K is negative or not finite",
                self.background_temperature_k
            ));
        }
        Ok(())
    }
}

/// The Planck occupation 1/(e^(hν/kT) − 1) at `frequency_ghz`, using `exp_m1`
/// to avoid catastrophic cancellation at low frequencies.
fn occupation(frequency_ghz: f64, temperature_k: f64) -> f64 {
    1.0 / (H_OVER_K * frequency_ghz / temperature_k).exp_m1()
}

/// Equivalent blackbody temperature from Planck occupation, using `ln_1p` to
/// avoid cancellation in the Rayleigh–Jeans limit.
fn tebb_from_radiance(frequency_ghz: f64, radiance: f64) -> f64 {
    H_OVER_K * frequency_ghz / (1.0 / radiance).ln_1p()
}

/// Rayleigh–Jeans temperature from Planck occupation.
fn trj_from_radiance(frequency_ghz: f64, radiance: f64) -> f64 {
    H_OVER_K * frequency_ghz * radiance
}

impl<C: AbsorptionChannel> AbsorptionProfile<C> {
    /// Ratio of requested `water_column_m` to the profile's own ground water
    /// column, returning `0.0` for a dry line of sight and refusing to scale
    /// a zero-water profile to a positive water column.
    fn water_ratio(&self, water_column_m: f64) -> Result<f64, AtmosphereError> {
        if water_column_m == 0.0 {
            Ok(0.0)
        } else if self.ground_water_column_m() == 0.0 {
            Err(AtmosphereError::InvalidParameter(format!(
                "cannot scale a dry profile (0 m ground water) to {water_column_m} m"
            )))
        } else {
            Ok(water_column_m / self.ground_water_column_m())
        }
    }

    /// The radiance (Planck occupation) the receiver sees in `channel`:
    /// ATM's `RT` before it converts to a temperature.
    fn radiance(&self, channel: usize, sky: &Sky, ratio: f64) -> f64 {
        let column = &self.channels()[channel];
        let frequency_ghz = 1.0e-9 * column.frequency_hz();
        let airmass = sky.airmass;
        let mut radiance = 0.0;
        let mut opacity = 0.0;
        for (j, layer) in self.atmosphere().layers().iter().enumerate() {
            let totals = column.layer_totals(j);
            let tau =
                (totals.wet_absorption() * ratio + totals.dry_absorption()) * layer.thickness_m;
            radiance += occupation(frequency_ghz, layer.temperature_k)
                * (-opacity * airmass).exp()
                * -(-airmass * tau).exp_m1();
            opacity += tau;
        }
        sky.sky_coupling
            * (radiance
                + occupation(frequency_ghz, sky.background_temperature_k)
                    * (-opacity * airmass).exp())
            + occupation(frequency_ghz, sky.spill_temperature_k) * (1.0 - sky.sky_coupling)
    }

    /// The sky's equivalent blackbody temperature in `channel`, kelvin
    /// (ATM's `getTebbSky`).
    ///
    /// # Errors
    ///
    /// [`AtmosphereError::InvalidParameter`] for a negative or non-finite
    /// water column, an airmass below 1 or non-finite, a coupling outside 0
    /// to 1, a spillover outside 0 to 350 K, a negative or non-finite
    /// background temperature, or a positive water column on a dry profile
    /// (where ATM returns −999 K or NaN).
    pub fn tebb_sky(&self, channel: usize, sky: &Sky) -> Result<f64, AtmosphereError> {
        sky.validate(true)?;
        let ratio = self.water_ratio(sky.water_column_m)?;
        Ok(self.tebb(channel, sky, ratio))
    }

    fn tebb(&self, channel: usize, sky: &Sky, ratio: f64) -> f64 {
        let frequency_ghz = 1.0e-9 * self.channels()[channel].frequency_hz();
        tebb_from_radiance(frequency_ghz, self.radiance(channel, sky, ratio))
    }

    /// The sky's Rayleigh–Jeans temperature in `channel`, kelvin (ATM's
    /// `getTrjSky`).
    ///
    /// # Errors
    ///
    /// As [`AbsorptionProfile::tebb_sky`].
    pub fn trj_sky(&self, channel: usize, sky: &Sky) -> Result<f64, AtmosphereError> {
        sky.validate(true)?;
        let ratio = self.water_ratio(sky.water_column_m)?;
        Ok(self.trj(channel, sky, ratio))
    }

    fn trj(&self, channel: usize, sky: &Sky, ratio: f64) -> f64 {
        let frequency_ghz = 1.0e-9 * self.channels()[channel].frequency_hz();
        trj_from_radiance(frequency_ghz, self.radiance(channel, sky, ratio))
    }

    /// The equivalent blackbody temperature averaged over spectral window
    /// `window`, kelvin (ATM's `getAverageTebbSky`): the mean of the
    /// channels' temperatures. Like ATM, it does not restrict finite coupling
    /// to 0..=1.
    ///
    /// # Errors
    ///
    /// As [`AbsorptionProfile::tebb_sky`], less the 0..=1 coupling range check.
    ///
    /// # Panics
    ///
    /// If `window` is not a window of the grid.
    pub fn average_tebb_sky(&self, window: usize, sky: &Sky) -> Result<f64, AtmosphereError> {
        sky.validate(false)?;
        let ratio = self.water_ratio(sky.water_column_m)?;
        Ok(self.channel_mean(window, |channel| self.tebb(channel, sky, ratio)))
    }

    /// The Rayleigh–Jeans temperature averaged over spectral window
    /// `window`, kelvin (ATM's `getAverageTrjSky`).
    ///
    /// # Errors
    ///
    /// As [`AbsorptionProfile::average_tebb_sky`].
    ///
    /// # Panics
    ///
    /// If `window` is not a window of the grid.
    pub fn average_trj_sky(&self, window: usize, sky: &Sky) -> Result<f64, AtmosphereError> {
        sky.validate(false)?;
        let ratio = self.water_ratio(sky.water_column_m)?;
        Ok(self.channel_mean(window, |channel| self.trj(channel, sky, ratio)))
    }

    /// Channel `channel`'s line of sight under `sky`'s conditions, prepared
    /// for the sky temperature at many airmasses ([`SkyColumn`]); `sky`'s
    /// airmass is not used.
    ///
    /// # Errors
    ///
    /// As [`AbsorptionProfile::tebb_sky`], less the airmass.
    pub fn sky_column(&self, channel: usize, sky: &Sky) -> Result<SkyColumn, AtmosphereError> {
        Sky {
            airmass: 1.0,
            ..*sky
        }
        .validate(true)?;
        let ratio = self.water_ratio(sky.water_column_m)?;
        let column = &self.channels()[channel];
        let frequency_ghz = 1.0e-9 * column.frequency_hz();
        let (opacity, occupations) = self
            .atmosphere()
            .layers()
            .iter()
            .enumerate()
            .map(|(j, layer)| {
                let totals = column.layer_totals(j);
                (
                    (totals.wet_absorption() * ratio + totals.dry_absorption()) * layer.thickness_m,
                    occupation(frequency_ghz, layer.temperature_k),
                )
            })
            .unzip();
        Ok(SkyColumn {
            frequency_ghz,
            opacity,
            occupation: occupations,
            sky_coupling: sky.sky_coupling,
            background: occupation(frequency_ghz, sky.background_temperature_k),
            spill: occupation(frequency_ghz, sky.spill_temperature_k),
        })
    }

    /// ATM's `RT` over a window: each channel's value divided by the
    /// channel count, summed.
    fn channel_mean(&self, window: usize, value: impl Fn(usize) -> f64) -> f64 {
        let first = self
            .grid()
            .flat_index(window, 0)
            .expect("a spectral window of the grid");
        let count = self.grid().windows()[window].num_channels();
        (first..first + count).fold(0.0, |sum, channel| sum + value(channel) / count as f64)
    }
}

/// One channel's line of sight under fixed conditions (water column,
/// coupling, spillover and background), prepared for the sky temperature
/// at many airmasses ([`AbsorptionProfile::sky_column`]).
///
/// It keeps each layer's zenith opacity and Planck occupation, so a
/// temperature costs one exponential per layer: the transmission through
/// the layers below is carried as a product. That agrees with
/// [`AbsorptionProfile::tebb_sky`] to rounding. A caller evaluating many
/// lines of sight per channel (the simulator's `tsys-atm` noise, one per
/// antenna and integration) prepares a column once per channel.
#[derive(Clone, Debug, PartialEq)]
pub struct SkyColumn {
    frequency_ghz: f64,
    /// Each layer's zenith opacity, from the ground up.
    opacity: Vec<f64>,
    /// Each layer's Planck occupation.
    occupation: Vec<f64>,
    sky_coupling: f64,
    /// The background's occupation.
    background: f64,
    /// The spillover's occupation.
    spill: f64,
}

impl SkyColumn {
    /// The heap bytes a column of `layers` layers keeps.
    #[must_use]
    pub const fn heap_bytes(layers: usize) -> u64 {
        (layers as u64).saturating_mul(2 * size_of::<f64>() as u64)
    }

    /// The zenith opacity of the whole column.
    #[must_use]
    pub fn zenith_opacity(&self) -> f64 {
        self.opacity.iter().sum()
    }

    /// The radiance (Planck occupation) seen at `airmass`.
    fn radiance(&self, airmass: f64) -> f64 {
        let mut radiance = 0.0;
        let mut transmission = 1.0;
        for (&tau, &occupation) in self.opacity.iter().zip(&self.occupation) {
            let x = airmass * tau;
            let (atten, layer) = if x < 0.5 {
                let atten = -(-x).exp_m1();
                (atten, 1.0 - atten)
            } else {
                let layer = (-x).exp();
                (1.0 - layer, layer)
            };
            radiance += occupation * transmission * atten;
            transmission *= layer;
        }
        self.sky_coupling * (radiance + self.background * transmission)
            + self.spill * (1.0 - self.sky_coupling)
    }

    /// The sky's Rayleigh–Jeans temperature at `airmass`, kelvin.
    ///
    /// The caller supplies an airmass of at least one.
    #[must_use]
    pub fn trj(&self, airmass: f64) -> f64 {
        trj_from_radiance(self.frequency_ghz, self.radiance(airmass))
    }

    /// The sky's equivalent blackbody temperature at `airmass`, kelvin, as
    /// [`AbsorptionProfile::tebb_sky`] gives it. The airmass is not checked
    /// (ATM refuses one below 1).
    #[must_use]
    pub fn tebb(&self, airmass: f64) -> f64 {
        tebb_from_radiance(self.frequency_ghz, self.radiance(airmass))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AtmosphereProfile, ChannelTotals, ProfileParameters, SpectralGrid};

    fn dry_profile() -> AbsorptionProfile<ChannelTotals> {
        let atmosphere = AtmosphereProfile::new(&ProfileParameters {
            relative_humidity_percent: 0.0,
            ..ProfileParameters::default()
        })
        .expect("dry profile");
        let mut grid = SpectralGrid::new();
        grid.add_channels(&[90.0e9, 183.31e9], 0).expect("grid");
        AbsorptionProfile::new_totals(atmosphere, grid)
    }

    #[test]
    fn dry_profile_sky_temperatures_match_sky_column_and_reject_positive_water() {
        let profile = dry_profile();
        let zero = Sky::zenith(0.0);
        for channel in 0..2 {
            let column = profile.sky_column(channel, &zero).expect("dry column");
            let tebb = profile.tebb_sky(channel, &zero).expect("dry tebb");
            let trj = profile.trj_sky(channel, &zero).expect("dry trj");
            assert!(tebb.is_finite() && trj.is_finite());
            assert!((tebb / column.tebb(1.0) - 1.0).abs() < 1e-13);
            assert!((trj / column.trj(1.0) - 1.0).abs() < 1e-13);
        }
        assert!(
            profile
                .average_tebb_sky(0, &zero)
                .expect("avg tebb")
                .is_finite()
        );
        assert!(
            profile
                .average_trj_sky(0, &zero)
                .expect("avg trj")
                .is_finite()
        );

        // Scaling a 0-water reference profile to a positive water column must error.
        let wet = Sky::zenith(1.0e-3);
        assert!(profile.tebb_sky(0, &wet).is_err());
        assert!(profile.trj_sky(0, &wet).is_err());
        assert!(profile.average_tebb_sky(0, &wet).is_err());
        assert!(profile.average_trj_sky(0, &wet).is_err());
        assert!(profile.sky_column(0, &wet).is_err());
    }

    #[test]
    fn sky_validation_rejects_non_finite_and_negative_background() {
        let atmosphere = AtmosphereProfile::new(&ProfileParameters::default()).expect("profile");
        let profile =
            AbsorptionProfile::new_totals(atmosphere, SpectralGrid::single(230.0e9).expect("grid"));
        let good = Sky::zenith(1.0e-3);
        for bad in [
            Sky {
                water_column_m: f64::INFINITY,
                ..good
            },
            Sky {
                airmass: f64::INFINITY,
                ..good
            },
            Sky {
                background_temperature_k: f64::NAN,
                ..good
            },
            Sky {
                background_temperature_k: f64::INFINITY,
                ..good
            },
            Sky {
                background_temperature_k: -1.0,
                ..good
            },
            Sky {
                sky_coupling: f64::NAN,
                ..good
            },
            Sky {
                sky_coupling: f64::INFINITY,
                ..good
            },
        ] {
            assert!(profile.tebb_sky(0, &bad).is_err(), "{bad:?}");
            assert!(profile.trj_sky(0, &bad).is_err(), "{bad:?}");
            assert!(profile.average_tebb_sky(0, &bad).is_err(), "{bad:?}");
            assert!(profile.average_trj_sky(0, &bad).is_err(), "{bad:?}");
        }

        // 0 K background and 0 K spillover are physically valid finite limits.
        let cold = Sky {
            background_temperature_k: 0.0,
            spill_temperature_k: 0.0,
            ..good
        };
        assert!(
            profile
                .tebb_sky(0, &cold)
                .expect("0 K bg/spill")
                .is_finite()
        );
    }

    #[test]
    fn low_frequency_planck_roundtrip_avoids_cancellation() {
        // Zero-layer atmosphere: sky temperature must equal background temperature
        // even at 1 kHz (where h*nu/kT ~ 1.76e-8 would cancel severely in exp()-1).
        let atmosphere = AtmosphereProfile::new(&ProfileParameters {
            altitude_m: 5_000.0,
            top_altitude_km: 5.001,
            ..ProfileParameters::default()
        })
        .expect("zero-layer profile");
        let grid = SpectralGrid::single(1_000.0).expect("1 kHz");
        let profile = AbsorptionProfile::new_totals(atmosphere, grid);
        let sky = Sky::zenith(0.0);
        let tebb = profile.tebb_sky(0, &sky).expect("tebb");
        assert!(
            (tebb / sky.background_temperature_k - 1.0).abs() < 1e-13,
            "1 kHz tebb={tebb} vs {}",
            sky.background_temperature_k
        );
        let col = profile.sky_column(0, &sky).expect("col");
        assert!((col.tebb(1.0) / sky.background_temperature_k - 1.0).abs() < 1e-13);
    }

    #[test]
    fn sky_column_heap_bytes_saturates() {
        assert_eq!(SkyColumn::heap_bytes(0), 0);
        assert_eq!(SkyColumn::heap_bytes(usize::MAX), u64::MAX);
    }
}
