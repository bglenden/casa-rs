// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reader for the NRAO brightness temperature and asteroid flux model tables.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use casa_ms::MsResult;

use super::interpolate::{average_over_band, interpolate};
use crate::ft::invalid;

const PLANCK: f64 = 6.626_075_5e-34;
const BOLTZMANN: f64 = 1.380_657_798_751_064_7e-23;
const LIGHT_SPEED: f64 = 299_792_458.;
const BACKGROUND_K: f64 = 2.725;

pub(super) struct Brightness {
    frequency_hz: Vec<f64>,
    brightness: Vec<f64>,
    pub(super) absolute_flux: bool,
}

impl Brightness {
    pub(super) fn read(root: &Path, body: &str, mjd: f64) -> MsResult<Self> {
        match body {
            "Mars" => Self::read_time(&root.join("Mars_Tb_time.dat"), mjd, false)?
                .ok_or_else(|| invalid("the Mars brightness model does not cover the epoch")),
            "Ceres" | "Pallas" | "Vesta" => {
                if let Some(model) =
                    Self::read_time(&root.join(format!("{body}_fd_time.dat")), mjd, true)?
                {
                    Ok(model)
                } else {
                    Self::read_static(&root.join(format!("{body}_Tb.dat")))
                }
            }
            _ => Self::read_static(&root.join(format!("{body}_Tb.dat"))),
        }
    }

    pub(super) fn sample(&self, band: [f64; 2]) -> Option<f64> {
        average_over_band(&self.frequency_hz, &self.brightness, band)
    }

    #[cfg(test)]
    pub(super) fn read_static_for_test(path: &Path) -> MsResult<Self> {
        Self::read_static(path)
    }

    fn read_static(path: &Path) -> MsResult<Self> {
        let mut frequency_hz = Vec::new();
        let mut brightness = Vec::new();
        for line in open(path)?.lines() {
            let line = line.map_err(invalid)?;
            if line.trim().is_empty() {
                continue;
            }
            let mut fields = line.split_whitespace();
            let frequency = number(fields.next())? * 1e9;
            let temperature = number(fields.next())?;
            if !frequency.is_finite() || frequency <= 0. || temperature <= 0. {
                return Err(invalid(
                    "Solar System brightness model requires positive finite frequencies and temperatures",
                ));
            }
            let value = planck(frequency, temperature);
            if !value.is_finite() {
                return Err(invalid(
                    "Solar System brightness value overflowed finite precision",
                ));
            }
            frequency_hz.push(frequency);
            brightness.push(value);
        }
        validate_frequencies(&frequency_hz)?;
        Ok(Self {
            frequency_hz,
            brightness,
            absolute_flux: false,
        })
    }

    fn read_time(path: &Path, mjd: f64, absolute_flux: bool) -> MsResult<Option<Self>> {
        if !mjd.is_finite() {
            return Err(invalid("Solar System epoch must be finite"));
        }
        let mut lines = open(path)?.lines();
        let header = lines
            .next()
            .transpose()
            .map_err(invalid)?
            .ok_or_else(|| invalid("empty Solar System model"))?;
        let frequency_hz = header
            .split_whitespace()
            .map(|value| number(Some(value)).map(|freq| freq * 1e9))
            .collect::<MsResult<Vec<_>>>()?;
        validate_frequencies(&frequency_hz)?;
        // Only the interpolation neighborhood is needed. Asteroid files can
        // contain hundreds of thousands of epochs.
        let mut records = VecDeque::with_capacity(22);
        let mut covered = false;
        let mut previous = f64::NEG_INFINITY;
        let mut later = 0;
        for line in lines {
            let line = line.map_err(invalid)?;
            if line.trim().is_empty() {
                continue;
            }
            let date = number(line.split_whitespace().nth(5))?;
            if date <= previous {
                return Err(invalid("Solar System model epochs are not increasing"));
            }
            if date > mjd && records.is_empty() {
                return Ok(None);
            }
            previous = date;
            if date >= mjd {
                covered = true;
                later += 1;
            } else if records.len() == 11 {
                records.pop_front();
            }
            records.push_back((date, line));
            if later == 11 {
                break;
            }
        }
        if !covered {
            return Err(invalid("the Solar System model does not cover the epoch"));
        }
        let times: Vec<_> = records.iter().map(|&(time, _)| time).collect();
        let mut by_frequency = vec![Vec::with_capacity(times.len()); frequency_hz.len()];
        for (_, line) in records {
            let mut fields = line.split_whitespace().skip(6);
            for values in &mut by_frequency {
                values.push(number(fields.next())?);
            }
        }
        let brightness = frequency_hz
            .iter()
            .zip(by_frequency)
            .map(|(&frequency, values)| {
                let value = interpolate(&times, &values, mjd);
                if absolute_flux {
                    if !value.is_finite() || value < 0. {
                        return Err(invalid("invalid Solar System flux density value"));
                    }
                    Ok(value)
                } else {
                    if !value.is_finite() || value <= 0. {
                        return Err(invalid("invalid Solar System brightness temperature"));
                    }
                    let intensity = planck(frequency, value);
                    if !intensity.is_finite() {
                        return Err(invalid(
                            "Solar System brightness value overflowed finite precision",
                        ));
                    }
                    Ok(intensity)
                }
            })
            .collect::<MsResult<Vec<_>>>()?;
        Ok(Some(Self {
            frequency_hz,
            brightness,
            absolute_flux,
        }))
    }
}

fn open(path: &Path) -> MsResult<BufReader<File>> {
    File::open(path)
        .map(BufReader::new)
        .map_err(|error| invalid(format!("cannot open {}: {error}", path.display())))
}

fn number(text: Option<&str>) -> MsResult<f64> {
    text.and_then(|s| s.parse::<f64>().ok())
        .filter(|x| x.is_finite())
        .ok_or_else(|| invalid("invalid numeric value in Solar System model"))
}

fn validate_frequencies(hz: &[f64]) -> MsResult<()> {
    if hz.len() < 2
        || hz.iter().any(|f| !f.is_finite() || *f <= 0.)
        || hz.windows(2).any(|f| f[0] >= f[1])
    {
        return Err(invalid(
            "Solar System model frequencies are not positive and increasing",
        ));
    }
    Ok(())
}

fn planck(hz: f64, temperature: f64) -> f64 {
    let activation = PLANCK * hz / BOLTZMANN;
    let x_target = activation / temperature;
    let x_bg = activation / BACKGROUND_K;
    if x_target == 0. || x_bg == 0. {
        return 2. * BOLTZMANN * (temperature - BACKGROUND_K) * (hz / LIGHT_SPEED).powi(2);
    }
    let term_target = x_target.exp_m1().recip();
    let term_bg = x_bg.exp_m1().recip();
    let diff = term_target - term_bg;
    if diff == 0. {
        return 0.;
    }
    2. * PLANCK * hz.powi(3) / LIGHT_SPEED.powi(2) * diff
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn planck_handles_rayleigh_jeans_and_wien_limits_without_nan() {
        // Normal ALMA frequency matches standard CMB-subtracted Planck law.
        let b100 = planck(100e9, 200.0);
        assert!(b100.is_finite() && b100 > 0.);
        // Ultra-low frequency uses Rayleigh-Jeans without Inf - Inf NaN.
        let b_low = planck(1e-300, 200.0);
        assert!(b_low.is_finite() && b_low >= 0.);
        // Extreme high frequency yields 0.0 without Inf * 0.0 NaN.
        let b_high = planck(1e110, 200.0);
        assert_eq!(b_high, 0.);
    }

    #[test]
    fn brightness_validates_static_and_time_tables_and_edge_epochs() {
        let dir = tempfile::tempdir().unwrap();

        // Static table rejects non-positive temperatures and frequency * 1e9 overflow.
        let bad_temp = dir.path().join("bad_temp.dat");
        std::fs::write(&bad_temp, "30.0 0.0\n100.0 200.0\n").unwrap();
        assert!(Brightness::read_static(&bad_temp).is_err());

        let bad_freq = dir.path().join("bad_freq.dat");
        std::fs::write(&bad_freq, "30.0 200.0\n1e305 200.0\n").unwrap();
        assert!(Brightness::read_static(&bad_freq).is_err());

        // Time-variable table handles boundary epochs (start & end) cleanly without
        // CASA 6.7.7-19's negative-index wrap-around or end-of-file IndexError.
        let mars_path = dir.path().join("Mars_Tb_time.dat");
        let mut content = String::from("30.0 100.0 200.0\n");
        for i in 0..15 {
            let mjd = 55197.0 + i as f64;
            content.push_str(&format!(
                "2010 01 {:02} 00 00 {mjd:.5} 190.0 200.0 210.0\n",
                i + 1
            ));
        }
        std::fs::write(&mars_path, content).unwrap();
        let at_start = Brightness::read(dir.path(), "Mars", 55197.05).unwrap();
        let at_end = Brightness::read(dir.path(), "Mars", 55210.95).unwrap();
        let s_start = at_start.sample([95e9, 105e9]).unwrap();
        let s_end = at_end.sample([95e9, 105e9]).unwrap();
        assert!((s_start - s_end).abs() / s_start < 1e-12);

        // Asteroid fallback before first epoch in *_fd_time.dat uses static *_Tb.dat.
        let ceres_fd = dir.path().join("Ceres_fd_time.dat");
        std::fs::write(
            &ceres_fd,
            "30.0 100.0\n2014 01 01 00 00 56658.0 0.05 0.5\n2014 01 02 00 00 56659.0 0.06 0.6\n",
        )
        .unwrap();
        let ceres_tb = dir.path().join("Ceres_Tb.dat");
        std::fs::write(&ceres_tb, "30.0 180.0\n100.0 180.0\n").unwrap();
        let fallback = Brightness::read(dir.path(), "Ceres", 56000.0).unwrap();
        assert!(!fallback.absolute_flux);
        let timed = Brightness::read(dir.path(), "Ceres", 56658.5).unwrap();
        assert!(timed.absolute_flux);
        // Past last epoch errors instead of silently falling back.
        assert!(Brightness::read(dir.path(), "Ceres", 56660.0).is_err());
    }
}
