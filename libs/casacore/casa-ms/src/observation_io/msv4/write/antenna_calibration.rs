// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stage native XRADIO gain_curve_xds and system_calibration_xds on a private copy.

use super::super::Msv4Observation;
use super::*;
use std::path::Path;

/// One station's common gain polynomial and two receptor sensitivities.
pub struct AntennaGainCurve {
    /// CASA gain curve type, for example POWER(EL).
    pub kind: String,
    /// Polynomial coefficients starting at order zero.
    pub coefficients: Vec<f64>,
    /// Receptor sensitivities in K/Jy.
    pub sensitivities: [f64; 2],
}

/// Two-receptor system temperatures on a common native time axis.
pub struct SystemTemperatures {
    /// Increasing UTC epochs, seconds since MJD zero.
    pub times: Vec<f64>,
    /// Antenna-major then time-major pairs, in K.
    pub temperatures: Vec<[f64; 2]>,
}

impl Msv4Observation {
    /// First and last integration epochs of a partition in MJD seconds.
    ///
    /// # Errors
    ///
    /// Returns an error if `id` is absent or the partition's time axis is empty
    /// or contains non-finite values.
    pub fn integration_extent(&self, id: PartitionId) -> Result<[f64; 2], ObservationError> {
        let (dataset, part) = self.dataset(id)?;
        let Some(&first) = dataset.times.first() else {
            return Err(request_error("Empty MSv4 time axis"));
        };
        let mut min = first;
        let mut max = first;
        for &time in &dataset.times {
            if !time.is_finite() {
                return Err(request_error("Non-finite MSv4 time axis"));
            }
            min = min.min(time);
            max = max.max(time);
        }
        let day_s = part.time_origin.day() * 86_400.;
        let frac_s = part.time_origin.frac() * 86_400.;
        Ok([(day_s + min) + frac_s, (day_s + max) + frac_s])
    }

    /// Copy a single partition to a fresh, private stage and add station calibration.
    /// The caller publishes the directory only after success. Station data must
    /// be in catalogue order. Existing calibration datasets are never replaced.
    ///
    /// # Errors
    ///
    /// Returns an error when the observation does not have one complete
    /// two-receptor partition, any calibration array is malformed or non-finite,
    /// an existing calibration dataset would be overwritten, or storage fails.
    pub fn stage_antenna_calibration(
        &self,
        destination: &Path,
        gains: Option<(&[AntennaGainCurve], &str, f64)>,
        temperatures: Option<&SystemTemperatures>,
    ) -> Result<(), ObservationError> {
        let [dataset] = self.datasets.as_slice() else {
            return Err(request_error("ANTAB needs one MSv4 partition (#2599)"));
        };
        let count = dataset.antennas.len();
        if count == 0
            || count != self.catalogue.antennas.len()
            || dataset
                .antennas
                .iter()
                .enumerate()
                .any(|(i, (_, id))| id.0 as usize != i)
        {
            return Err(request_error(
                "ANTAB requires a complete MSv4 antenna axis (#2599)",
            ));
        }
        let path = &dataset.path;
        let labels = super::super::metadata::open_array(
            &self.store,
            &format!("{path}/antenna_xds/receptor_label"),
        )?;
        if labels.shape() != [2] {
            return Err(request_error("ANTAB requires two receptors (#2599)"));
        }
        // Validate all station calibration inputs before copying the store.
        let validated_gains = gains
            .map(|(curves, date, interval)| {
                let terms = validate_gains(count, curves, interval)?;
                Ok::<_, ObservationError>((curves, terms, date, interval))
            })
            .transpose()?;
        let validated_times = temperatures
            .map(|temps| validate_temperatures(count, temps))
            .transpose()?;

        super::super::copy_held_msv4(&self.directory, destination, false)?;
        let mut stage_guard = StageCleanup(Some(destination));
        let store = Arc::new(FilesystemStore::new(destination).map_err(storage)?);
        let group = |name: &str, attributes: Value| -> Result<String, ObservationError> {
            let node = format!("{path}/{name}_xds");
            let root = destination.join(self.dataset_name(PartitionId(0)));
            let dst = root.join(format!("{name}_xds"));
            match std::fs::symlink_metadata(&dst) {
                Ok(_) => {
                    return Err(request_error(format!(
                        "Existing {name}_xds requires MSv2 for ANTAB updates (#2599)"
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(storage(error)),
            }
            create_group(&store, &node, attributes)?;
            let antenna = root.join("antenna_xds");
            for axis in [
                "antenna_name",
                "station_name",
                "mount",
                "telescope_name",
                "receptor_label",
                "polarization_type",
            ] {
                super::super::copy_held_msv4(
                    &std::fs::File::open(antenna.join(axis)).map_err(storage)?,
                    &dst.join(axis),
                    false,
                )?;
            }
            Ok(node)
        };
        if let Some((curves, terms, date, interval)) = validated_gains {
            let node = group(
                "gain_curve",
                json!({"type":"gain_curve","measured_date":date}),
            )?;
            write_gains(&store, &node, count, terms, curves, interval)?;
        }
        if let (Some(temps), Some(times)) = (temperatures, validated_times) {
            let node = group("system_calibration", json!({"type":"system_calibration"}))?;
            coordinate(
                &store,
                &format!("{node}/time_system_cal"),
                json!("float64"),
                json!(0.),
                "time_system_cal",
                &times,
                json!({"type":"time","units":"s","format":"unix","scale":"utc"}),
            )?;
            variable(
                &store,
                &format!("{node}/TSYS"),
                &[count as u64, times.len() as u64, 2],
                &["antenna_name", "time_system_cal", "receptor_label"],
                temps.temperatures.as_flattened(),
                json!({"type":"quantity","units":"K"}),
            )?;
        }
        stage_guard.disarm();
        Ok(())
    }
}

/// Removes a newly created private stage directory if population fails.
struct StageCleanup<'a>(Option<&'a Path>);

impl StageCleanup<'_> {
    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for StageCleanup<'_> {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

fn validate_gains(
    count: usize,
    curves: &[AntennaGainCurve],
    interval: f64,
) -> Result<usize, ObservationError> {
    let terms = curves.first().map_or(0, |row| row.coefficients.len());
    if curves.len() != count
        || terms == 0
        || curves.iter().any(|row| row.coefficients.len() != terms)
    {
        return Err(request_error(
            "ANTAB requires one common polynomial order for all stations (#2599)",
        ));
    }
    if count
        .checked_mul(terms)
        .and_then(|n| n.checked_mul(2))
        .is_none()
    {
        return Err(request_error("ANTAB gain curve shape overflows usize"));
    }
    if !interval.is_finite()
        || curves.iter().any(|row| {
            row.coefficients.iter().any(|v| !v.is_finite())
                || row.sensitivities.iter().any(|v| !v.is_finite())
        })
    {
        return Err(request_error("Non-finite ANTAB data"));
    }
    Ok(terms)
}

fn validate_temperatures(
    count: usize,
    temps: &SystemTemperatures,
) -> Result<Vec<f64>, ObservationError> {
    let times = temps
        .times
        .iter()
        .map(|v| v - UNIX_EPOCH_MJD * 86_400.)
        .collect::<Vec<_>>();
    if times.is_empty()
        || times.windows(2).any(|p| p[0] >= p[1])
        || times.iter().any(|v| !v.is_finite())
        || count.checked_mul(times.len()) != Some(temps.temperatures.len())
    {
        return Err(request_error(
            "ANTAB requires a rectangular station/time grid (#2599)",
        ));
    }
    if temps
        .temperatures
        .as_flattened()
        .iter()
        .any(|v| !v.is_finite())
    {
        return Err(request_error("Non-finite ANTAB data"));
    }
    Ok(times)
}

fn write_gains(
    store: &Arc<FilesystemStore>,
    node: &str,
    count: usize,
    terms: usize,
    curves: &[AntennaGainCurve],
    interval: f64,
) -> Result<(), ObservationError> {
    let antennas = count as u64;
    let order = (0..terms as i64).collect::<Vec<_>>();
    coordinate(
        store,
        &format!("{node}/poly_term"),
        json!("int64"),
        json!(0),
        "poly_term",
        &order,
        json!({}),
    )?;
    let kinds = curves
        .iter()
        .map(|row| row.kind.clone())
        .collect::<Vec<_>>();
    strings(
        store,
        &format!("{node}/gain_curve_type"),
        &[antennas],
        &["antenna_name"],
        &kinds,
    )?;
    let coefficients = curves
        .iter()
        .flat_map(|row| row.coefficients.iter().flat_map(|&v| [v, v]))
        .collect::<Vec<_>>();
    variable(
        store,
        &format!("{node}/GAIN_CURVE"),
        &[antennas, terms as u64, 2],
        &["antenna_name", "poly_term", "receptor_label"],
        &coefficients,
        json!({}),
    )?;
    let sensitivity = curves
        .iter()
        .flat_map(|row| row.sensitivities)
        .collect::<Vec<_>>();
    variable(
        store,
        &format!("{node}/GAIN_CURVE_SENSITIVITY"),
        &[antennas, 2],
        &["antenna_name", "receptor_label"],
        &sensitivity,
        json!({"type":"quantity","units":"K/Jy"}),
    )?;
    variable(
        store,
        &format!("{node}/GAIN_CURVE_INTERVAL"),
        &[antennas],
        &["antenna_name"],
        &vec![interval; count],
        json!({"type":"quantity","units":"s"}),
    )
}

fn variable(
    store: &Arc<FilesystemStore>,
    path: &str,
    shape: &[u64],
    dimensions: &[&str],
    values: &[f64],
    attributes: Value,
) -> Result<(), ObservationError> {
    if values.iter().any(|v| !v.is_finite()) {
        return Err(request_error("Non-finite ANTAB data"));
    }
    let mut chunks = shape.to_vec();
    chunks[0] = 1;
    if chunks.len() > 1 {
        chunks[1] = chunks[1].min(4096);
    }
    let array = create_array(
        store,
        path,
        ArraySpec {
            shape,
            chunks: &chunks,
            data_type: json!("float64"),
            codecs: codecs(Msv4Codec::None, 8),
            fill: json!("NaN"),
            dimensions,
            attributes,
        },
    )?;
    array
        .store_array_subset_opt(
            &ArraySubset::new_with_shape(shape.to_vec()),
            values,
            &super::super::codec_options(),
        )
        .map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_gains_and_temperatures_reject_invalid_inputs_upfront() {
        let valid_curve = AntennaGainCurve {
            kind: "POWER(EL)".into(),
            coefficients: vec![1.0, 0.0],
            sensitivities: [1.0, 1.0],
        };
        assert_eq!(
            validate_gains(1, std::slice::from_ref(&valid_curve), 60.0).expect("valid"),
            2
        );
        assert!(validate_gains(2, std::slice::from_ref(&valid_curve), 60.0).is_err());
        assert!(validate_gains(1, std::slice::from_ref(&valid_curve), f64::NAN).is_err());

        let nan_coeff = AntennaGainCurve {
            kind: "POWER(EL)".into(),
            coefficients: vec![f64::INFINITY],
            sensitivities: [1.0, 1.0],
        };
        assert!(validate_gains(1, &[nan_coeff], 60.0).is_err());

        let bad_temps = SystemTemperatures {
            times: vec![
                UNIX_EPOCH_MJD * 86_400.0 + 10.0,
                UNIX_EPOCH_MJD * 86_400.0 + 10.0,
            ],
            temperatures: vec![[30.0, 31.0], [32.0, 33.0]],
        };
        assert!(validate_temperatures(1, &bad_temps).is_err());

        let nan_temps = SystemTemperatures {
            times: vec![UNIX_EPOCH_MJD * 86_400.0 + 10.0],
            temperatures: vec![[30.0, f64::NAN]],
        };
        assert!(validate_temperatures(1, &nan_temps).is_err());
    }

    #[test]
    fn stage_cleanup_guard_removes_created_dir_only_while_armed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let leaked = dir.path().join("leaked");
        std::fs::create_dir(&leaked).expect("dir");
        {
            let _guard = StageCleanup(Some(&leaked));
        }
        assert!(!leaked.exists());

        let kept = dir.path().join("kept");
        std::fs::create_dir(&kept).expect("dir");
        {
            let mut guard = StageCleanup(Some(&kept));
            guard.disarm();
        }
        assert!(kept.exists());
    }
}
