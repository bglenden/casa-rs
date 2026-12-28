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
        let name_width = names
            .data_type()
            .fixed_size()
            .ok_or(ObservationError::Unsupported {
                what: "variable-width MSv4 phase calibration antenna names (#2599)",
            })?;
        let required = phase
            .shape()
            .iter()
            .fold(32usize, |bytes, &len| {
                bytes.saturating_mul(usize::try_from(len).unwrap_or(usize::MAX))
            })
            .saturating_add(
                (a as usize).saturating_mul(name_width.saturating_mul(2).saturating_add(128)),
            )
            .saturating_add((a as usize).saturating_mul(t as usize).saturating_mul(16))
            .saturating_add(chunk);
        if required > budget {
            return Err(ObservationError::OverBudget {
                what: "MSv4 phase calibration",
                required,
                budget,
            });
        }
        require_layout(&names, "antenna_name", "fixed_length_utf32", &axes[..1])?;
        let mut antennas = Vec::new();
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
        if epochs.iter().any(|v| !v.is_finite()) || epochs.windows(2).any(|p| p[0] >= p[1]) {
            return Err(invalid(
                "Expected strictly increasing phase calibration epochs",
            ));
        }
        for epoch in &mut epochs {
            *epoch += origin.as_mjd() * 86400.;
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
        let shape = (a as usize, t as usize, 2, n as usize);
        Ok(PhaseCalibration {
            antennas,
            epochs,
            cables: Array2::from_shape_vec((shape.0, shape.1), cables).map_err(storage)?,
            frequencies: Array4::from_shape_vec(shape, frequencies).map_err(storage)?,
            phasors: Array4::from_shape_vec(shape, values).map_err(storage)?,
        })
    }
}
