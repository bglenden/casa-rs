// SPDX-License-Identifier: LGPL-3.0-or-later
//! XRADIO phase_calibration_xds for native (non-interpolated) VLBI tones.

use super::metadata::{
    array_strings, chunk_bytes, invalid, open_array, require_layout, require_units, storage,
    time_reference,
};
use super::read::Msv4Observation;
use casa_observation::{ObservationError, PartitionId};
use ndarray::{Array2, Array4};
use num_complex::{Complex32, Complex64};
use zarrs::array::ArraySubset;

/// A partition's pulse calibration, indexed by antenna, time, receptor and tone.
pub struct PhaseCalibration {
    /// Catalogue antenna indices in the dataset's own order.
    pub antennas: Vec<usize>,
    /// Native phase-cal epochs in UTC seconds since MJD zero.
    pub epochs: Vec<f64>,
    /// Cable delay in seconds per antenna and epoch.
    pub cables: Array2<f64>,
    /// Tone frequencies in Hz.
    pub frequencies: Array4<f64>,
    /// Complex tone measurements.
    pub phasors: Array4<Complex64>,
}

impl Msv4Observation {
    /// Read a two-receptor phase calibration group with its own time axis.
    /// The budget covers decoded coordinates, tone cubes and a codec chunk.
    ///
    /// # Errors
    ///
    /// Returns [`ObservationError::InvalidStore`] for missing/malformed arrays,
    /// inconsistent shapes, non-finite or non-increasing epochs, or unknown/repeated
    /// antennas; [`ObservationError::Unsupported`] for variable-width antenna names;
    /// [`ObservationError::OverBudget`] when the required workspace exceeds `budget`;
    /// or [`ObservationError::Storage`] on Zarr I/O failures.
    pub fn phase_calibration(
        &self,
        id: PartitionId,
        budget: usize,
    ) -> Result<PhaseCalibration, ObservationError> {
        let (dataset, _) = self.dataset(id)?;
        let group = format!("{}/phase_calibration_xds", dataset.path);
        let array = |name: &str| open_array(&self.store, &format!("{group}/{name}"));
        let names = array("antenna_name")?;
        let time = array("time_phase_cal")?;
        let cable = array("PHASE_CAL_CABLE_CAL")?;
        let frequency = array("PHASE_CAL_TONE_FREQUENCY")?;
        let phase = array("PHASE_CAL")?;
        let axes = [
            "antenna_name",
            "time_phase_cal",
            "receptor_label",
            "tone_label",
        ];
        require_layout(&time, "time_phase_cal", "float64", &axes[1..2])?;
        require_layout(&cable, "PHASE_CAL_CABLE_CAL", "float64", &axes[..2])?;
        require_layout(&frequency, "PHASE_CAL_TONE_FREQUENCY", "float64", &axes)?;
        require_units(cable.attributes(), "s", "PHASE_CAL_CABLE_CAL")?;
        require_units(frequency.attributes(), "Hz", "PHASE_CAL_TONE_FREQUENCY")?;
        let (_, origin) = time_reference(time.attributes(), "time_phase_cal")?;
        let name_width = names
            .data_type()
            .fixed_size()
            .ok_or(ObservationError::Unsupported {
                what: "variable-width MSv4 phase calibration antenna names (#2599)",
            })?;
        require_layout(&names, "antenna_name", "fixed_length_utf32", &axes[..1])?;
        let narrow = phase.data_type().fixed_size() == Some(8);
        require_layout(
            &phase,
            "PHASE_CAL",
            if narrow { "complex64" } else { "complex128" },
            &axes,
        )?;
        let &[a, t, 2, n] = phase.shape() else {
            return Err(invalid("PHASE_CAL requires two receptor streams"));
        };
        if a == 0
            || t == 0
            || n == 0
            || names.shape() != [a]
            || time.shape() != [t]
            || cable.shape() != [a, t]
            || frequency.shape() != phase.shape()
            || a > self.catalogue.antennas.len() as u64
        {
            return Err(invalid("Inconsistent phase-calibration dimensions"));
        }
        let chunk = [&names, &time, &cable, &frequency, &phase]
            .into_iter()
            .map(chunk_bytes)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .unwrap_or(0);
        let (a_len, t_len, n_len) =
            checked_dimensions_and_budget((a, t, n), name_width, chunk, budget)?;
        let mut antennas = Vec::with_capacity(a_len);
        for name in array_strings(&names)? {
            let antenna = self
                .catalogue
                .antennas
                .iter()
                .position(|entry| entry.name == name)
                .ok_or_else(|| invalid(format!("Unknown phase calibration antenna {name}")))?;
            if antennas.contains(&antenna) {
                return Err(invalid(format!(
                    "Repeated phase calibration antenna {name}"
                )));
            }
            antennas.push(antenna);
        }
        let mut epochs: Vec<f64> = time
            .retrieve_array_subset_opt(&ArraySubset::new_with_shape(vec![t]), &self.options)
            .map_err(storage)?;
        let strictly_increasing_finite = |values: &[f64]| {
            values.iter().all(|v| v.is_finite()) && values.windows(2).all(|p| p[0] < p[1])
        };
        if !strictly_increasing_finite(&epochs) {
            return Err(invalid(
                "Expected strictly increasing phase calibration epochs",
            ));
        }
        let origin_s = origin.day() * 86_400.0 + origin.frac() * 86_400.0;
        for epoch in &mut epochs {
            *epoch += origin_s;
        }
        if !strictly_increasing_finite(&epochs) {
            return Err(invalid(
                "Expected finite strictly increasing phase calibration epochs after MJD shift",
            ));
        }
        let cables: Vec<f64> = cable
            .retrieve_array_subset_opt(&ArraySubset::new_with_shape(vec![a, t]), &self.options)
            .map_err(storage)?;
        let cube = ArraySubset::new_with_shape(phase.shape().to_vec());
        let frequencies: Vec<f64> = frequency
            .retrieve_array_subset_opt(&cube, &self.options)
            .map_err(storage)?;
        let values: Vec<Complex64> = if narrow {
            phase
                .retrieve_array_subset_opt::<Vec<Complex32>>(&cube, &self.options)
                .map_err(storage)?
                .into_iter()
                .map(|value| Complex64::new(f64::from(value.re), f64::from(value.im)))
                .collect()
        } else {
            phase
                .retrieve_array_subset_opt(&cube, &self.options)
                .map_err(storage)?
        };
        let shape = (a_len, t_len, 2, n_len);
        Ok(PhaseCalibration {
            antennas,
            epochs,
            cables: Array2::from_shape_vec((shape.0, shape.1), cables).map_err(storage)?,
            frequencies: Array4::from_shape_vec(shape, frequencies).map_err(storage)?,
            phasors: Array4::from_shape_vec(shape, values).map_err(storage)?,
        })
    }
}

fn checked_dimensions_and_budget(
    (a, t, n): (u64, u64, u64),
    name_width: usize,
    chunk: usize,
    budget: usize,
) -> Result<(usize, usize, usize), ObservationError> {
    let over_or_invalid = |reason: &str| {
        if budget < usize::MAX {
            ObservationError::OverBudget {
                what: "MSv4 phase calibration",
                required: usize::MAX,
                budget,
            }
        } else {
            invalid(reason)
        }
    };
    let a_len = usize::try_from(a)
        .map_err(|_| over_or_invalid("Phase calibration antenna count overflows memory"))?;
    let t_len = usize::try_from(t)
        .map_err(|_| over_or_invalid("Phase calibration epoch count overflows memory"))?;
    let n_len = usize::try_from(n)
        .map_err(|_| over_or_invalid("Phase calibration tone count overflows memory"))?;
    let cube_elems = a_len
        .checked_mul(t_len)
        .and_then(|v| v.checked_mul(2))
        .and_then(|v| v.checked_mul(n_len))
        .ok_or_else(|| over_or_invalid("Phase calibration cube exceeds addressable memory"))?;
    let required = cube_elems
        .checked_mul(32)
        .and_then(|bytes| {
            a_len
                .checked_mul(name_width.checked_mul(2)?.checked_add(128)?)?
                .checked_add(bytes)
        })
        .and_then(|bytes| {
            a_len
                .checked_mul(t_len)?
                .checked_mul(16)?
                .checked_add(bytes)
        })
        .and_then(|bytes| bytes.checked_add(chunk));
    match required {
        Some(required) if required <= budget => Ok((a_len, t_len, n_len)),
        Some(required) => Err(ObservationError::OverBudget {
            what: "MSv4 phase calibration",
            required,
            budget,
        }),
        None => Err(over_or_invalid(
            "Phase calibration workspace exceeds addressable memory",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use serde_json::json;
    use zarrs::array::{ArrayBuilder, data_type};
    use zarrs::filesystem::FilesystemStore;

    use super::*;

    fn unpack_trial(root: &std::path::Path) -> std::path::PathBuf {
        let trial = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(trial.as_slice()))
            .unpack(root)
            .unwrap();
        root.join("ms_trial.ps.zarr")
    }

    fn seed_phase_cal(store_path: &std::path::Path, epochs: &[f64]) -> std::path::PathBuf {
        let dataset = store_path.join("ms_trial_0");
        let group = dataset.join("phase_calibration_xds");
        fs::create_dir_all(&group).unwrap();
        // Copy antenna_name from antenna_xds.
        let src_ant = dataset.join("antenna_xds/antenna_name");
        let dst_ant = group.join("antenna_name");
        fs::create_dir_all(dst_ant.join("c")).unwrap();
        fs::copy(src_ant.join("zarr.json"), dst_ant.join("zarr.json")).unwrap();
        fs::copy(src_ant.join("c/0"), dst_ant.join("c/0")).unwrap();

        let files = Arc::new(FilesystemStore::new(&group).unwrap());
        let axes = [
            "antenna_name",
            "time_phase_cal",
            "receptor_label",
            "tone_label",
        ];
        let mut time = ArrayBuilder::new(
            vec![epochs.len() as u64],
            vec![epochs.len() as u64],
            data_type::float64(),
            0.0_f64,
        );
        time.attributes_mut().insert("units".into(), "s".into());
        time.attributes_mut().insert("format".into(), "unix".into());
        time.attributes_mut().insert("scale".into(), "utc".into());
        let time_arr = time
            .dimension_names(Some(["time_phase_cal"]))
            .build(files.clone(), "/time_phase_cal")
            .unwrap();
        time_arr.store_metadata().unwrap();
        time_arr.store_chunk(&[0], epochs).unwrap();

        let t = epochs.len() as u64;
        for (name, rank, units) in [
            ("/PHASE_CAL_CABLE_CAL", 2, "s"),
            ("/PHASE_CAL_TONE_FREQUENCY", 4, "Hz"),
            ("/PHASE_CAL", 4, ""),
        ] {
            let shape = [5, t, 2, 2][..rank].to_vec();
            let mut array = if units.is_empty() {
                ArrayBuilder::new(
                    shape.clone(),
                    shape,
                    data_type::complex64(),
                    [1.0_f32.into(), 0.0_f32.into()],
                )
            } else {
                let mut array =
                    ArrayBuilder::new(shape.clone(), shape, data_type::float64(), 0.0_f64);
                array.attributes_mut().insert("units".into(), units.into());
                array
            };
            array
                .dimension_names(Some(axes[..rank].iter().copied()))
                .build(files.clone(), name)
                .unwrap()
                .store_metadata()
                .unwrap();
        }
        group
    }

    #[test]
    fn phase_calibration_rejects_epochs_collapsing_after_mjd_shift() {
        let scratch = tempfile::tempdir().unwrap();
        let store = unpack_trial(scratch.path());
        seed_phase_cal(&store, &[0.0, 1.0e-10]);
        let obs = Msv4Observation::open(&store).unwrap();
        assert!(matches!(
            obs.phase_calibration(PartitionId(0), 128 << 20),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("MJD shift")
        ));
    }

    #[test]
    fn phase_calibration_validates_antenna_layout_before_budget() {
        let scratch = tempfile::tempdir().unwrap();
        let store = unpack_trial(scratch.path());
        let group = seed_phase_cal(&store, &[10.0, 20.0]);
        let meta_path = group.join("antenna_name/zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
        doc["dimension_names"] = json!(["wrong_axis"]);
        fs::write(&meta_path, serde_json::to_vec(&doc).unwrap()).unwrap();

        let obs = Msv4Observation::open(&store).unwrap();
        assert!(matches!(
            obs.phase_calibration(PartitionId(0), 0),
            Err(ObservationError::InvalidStore { reason }) if reason.contains("wrong_axis")
        ));
    }

    #[test]
    fn checked_dimensions_and_budget_blocks_overflow_even_at_usize_max() {
        let huge = (u64::MAX / 2, 10_u64, 10_u64);
        assert!(matches!(
            checked_dimensions_and_budget(huge, 16, 64, 128 << 20),
            Err(ObservationError::OverBudget { .. })
        ));
        assert!(matches!(
            checked_dimensions_and_budget(huge, 16, 64, usize::MAX),
            Err(ObservationError::InvalidStore { .. })
        ));
    }
}
