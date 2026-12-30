// SPDX-License-Identifier: LGPL-3.0-or-later
//! Accumulate and write exposure-weighted sky spectra.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_tables::TableColumn;
use ndarray::{ArrayD, Axis, IxDyn, ShapeBuilder};
use num_complex::ComplexFloat;

use crate::constants::*;
use crate::output::CalibrationOutputMode;
use crate::session::scan_timing::ScanTiming;
use crate::table_maintenance::write_standard_calibration_subtables;
use crate::writer::{
    CalibrationTableDescriptor, CalibrationTableWriter, new_calibration_table_schema,
};

/// Position-switch timestamps exclude samples with every cell flagged.
/// The continuous-map solver includes their time and exposure in its group.
#[derive(Clone, Copy)]
pub(super) enum ReferenceTimestamp {
    UnflaggedCells,
    AllIntegrations,
}

#[derive(Default)]
struct Integrations {
    count: usize,
    time_sum: f64,
    exposure_sum: f64,
}

impl Integrations {
    fn add(&mut self, time: f64, exposure: f64) {
        self.count += 1;
        self.time_sum += time;
        self.exposure_sum += exposure;
    }
}

pub(super) struct SkySpectrum {
    spw: usize,
    shape: [usize; 2],
    signal: Vec<f32>,
    exposure: Vec<f32>,
    all: Integrations,
    usable: Integrations,
}

impl SkySpectrum {
    pub(super) fn new(spw: usize, template: &ArrayD<f32>) -> Self {
        let shape = match template.shape() {
            &[correlations, channels] => [correlations, channels],
            _ => [0, 0],
        };
        Self::from_shape(spw, shape)
    }

    pub(super) fn from_shape(spw: usize, shape: [usize; 2]) -> Self {
        let len = shape[0].saturating_mul(shape[1]);
        Self {
            spw,
            shape,
            signal: vec![0.0; len],
            exposure: vec![0.0; len],
            all: Integrations::default(),
            usable: Integrations::default(),
        }
    }

    pub(super) fn add(
        &mut self,
        data: &ArrayD<f32>,
        flags: &ArrayD<bool>,
        time: f64,
        exposure: f64,
    ) -> Result<(), String> {
        if data.ndim() != 2
            || data.shape() != self.shape
            || data.shape() != flags.shape()
            || !(1..=2).contains(&self.shape[0])
        {
            return Err("Sky calibration data and FLAG shapes disagree.".into());
        }
        if crate::execute::fortran_2d_shape(data) == Some(self.shape)
            && crate::execute::fortran_2d_shape(flags) == Some(self.shape)
            && let (Some(data_slice), Some(flag_slice)) =
                (data.as_slice_memory_order(), flags.as_slice_memory_order())
        {
            return self.add_slice(self.shape, data_slice, flag_slice, time, exposure);
        }
        self.all.add(time, exposure);
        let weight = exposure as f32;
        let [correlations, channels] = self.shape;
        let mut has_usable_channel = false;
        for ch in 0..channels {
            let base = ch * correlations;
            for corr in 0..correlations {
                if !flags[[corr, ch]] {
                    self.signal[base + corr] += weight * data[[corr, ch]];
                    self.exposure[base + corr] += weight;
                    has_usable_channel = true;
                }
            }
        }
        if has_usable_channel {
            self.usable.add(time, exposure);
        }
        Ok(())
    }

    /// Accumulate one Fortran-ordered `[n_corr, n_chan]` power slice and bool flag slice.
    pub(super) fn add_slice(
        &mut self,
        shape: [usize; 2],
        data: &[impl ComplexFloat<Real = f32>],
        flags: &[bool],
        time: f64,
        exposure: f64,
    ) -> Result<(), String> {
        if self.shape != shape
            || !(1..=2).contains(&shape[0])
            || data.len() != self.signal.len()
            || flags.len() != self.signal.len()
        {
            return Err("Sky calibration data and FLAG shapes disagree.".into());
        }
        self.all.add(time, exposure);
        let weight = exposure as f32;
        let mut has_usable_channel = false;
        for ((sig, exp), (&power, &flagged)) in self
            .signal
            .iter_mut()
            .zip(&mut self.exposure)
            .zip(data.iter().zip(flags))
        {
            if !flagged {
                *sig += weight * power.re();
                *exp += weight;
                has_usable_channel = true;
            }
        }
        if has_usable_channel {
            self.usable.add(time, exposure);
        }
        Ok(())
    }

    /// Accumulate one Fortran-ordered `[n_corr, n_chan]` power slice with casacore
    /// LSB-first packed-bit flags.
    pub(super) fn add_packed_flags_slice(
        &mut self,
        shape: [usize; 2],
        data: &[impl ComplexFloat<Real = f32>],
        packed_flags: &[u8],
        time: f64,
        exposure: f64,
    ) -> Result<(), String> {
        let len = self.signal.len();
        if self.shape != shape
            || !(1..=2).contains(&shape[0])
            || data.len() != len
            || packed_flags.len().saturating_mul(8) < len
        {
            return Err("Sky calibration data and FLAG shapes disagree.".into());
        }
        self.all.add(time, exposure);
        let weight = exposure as f32;
        let mut has_usable_channel = false;
        let full_bytes = len / 8;
        for (byte_idx, &bits) in packed_flags[..full_bytes].iter().enumerate() {
            if bits == 0xFF {
                continue;
            }
            let base = byte_idx * 8;
            if bits == 0 {
                has_usable_channel = true;
                for k in 0..8 {
                    self.signal[base + k] += weight * data[base + k].re();
                    self.exposure[base + k] += weight;
                }
            } else {
                for k in 0..8 {
                    if (bits & (1u8 << k)) == 0 {
                        self.signal[base + k] += weight * data[base + k].re();
                        self.exposure[base + k] += weight;
                        has_usable_channel = true;
                    }
                }
            }
        }
        let rem_base = full_bytes * 8;
        if rem_base < len {
            let bits = packed_flags[full_bytes];
            for k in 0..(len - rem_base) {
                if (bits & (1u8 << k)) == 0 {
                    self.signal[rem_base + k] += weight * data[rem_base + k].re();
                    self.exposure[rem_base + k] += weight;
                    has_usable_channel = true;
                }
            }
        }
        if has_usable_channel {
            self.usable.add(time, exposure);
        }
        Ok(())
    }

    fn finish(
        mut self,
        antenna: i32,
        scans: &ScanTiming,
        channel_width: f64,
        average: ReferenceTimestamp,
    ) -> RecordValue {
        let stamps =
            if matches!(average, ReferenceTimestamp::UnflaggedCells) && self.usable.count > 0 {
                &self.usable
            } else {
                &self.all
            };
        let time = stamps.time_sum / stamps.count as f64;
        let interval = stamps.exposure_sum;
        let scan = scans.at(time);
        for (sig, &exp) in self.signal.iter_mut().zip(&self.exposure) {
            if exp != 0. {
                *sig /= exp;
            }
        }
        let dim = IxDyn(&self.shape).f();
        let input_shape = IxDyn(&self.shape);
        let signal_arr =
            ArrayD::from_shape_vec(dim.clone(), self.signal).expect("sky signal shape matches");
        let flags_vec: Vec<bool> = self.exposure.into_iter().map(|exp| exp == 0.).collect();
        let flags_arr = ArrayD::from_shape_vec(dim, flags_vec).expect("sky flag shape matches");
        let signal = two_receptors(signal_arr, 0.);
        let shape = signal.raw_dim();
        let flags = two_receptors(flags_arr, true);
        let error = two_receptors(ArrayD::from_elem(input_shape.clone(), 0.1), 0.);
        let snr = two_receptors(ArrayD::from_elem(input_shape, 1.), 0.);
        let integer =
            |name, value| RecordField::new(name, Value::Scalar(ScalarValue::Int32(value)));
        let number =
            |name, value| RecordField::new(name, Value::Scalar(ScalarValue::Float64(value)));
        let array = |name, array| RecordField::new(name, Value::Array(array));
        RecordValue::new(vec![
            number(COL_TIME, time),
            number(COL_INTERVAL, interval),
            integer(COL_ANTENNA1, antenna),
            integer(COL_ANTENNA2, antenna),
            integer(COL_FIELD_ID, scan.field),
            integer(COL_SCAN_NUMBER, scan.number),
            integer(COL_OBSERVATION_ID, scan.observation),
            integer(COL_SPECTRAL_WINDOW_ID, self.spw as i32),
            array(COL_FPARAM, ArrayValue::Float32(signal)),
            array(COL_FLAG, ArrayValue::Bool(flags)),
            array(COL_PARAMERR, ArrayValue::Float32(error)),
            array(COL_SNR, ArrayValue::Float32(snr)),
            array(
                COL_WEIGHT,
                ArrayValue::Float32(ArrayD::from_elem(
                    shape,
                    (channel_width.abs().trunc() * interval) as f32,
                )),
            ),
        ])
    }
}

fn two_receptors<T: Clone>(one_or_two: ArrayD<T>, fill: T) -> ArrayD<T> {
    if one_or_two.shape()[0] == 2 {
        return one_or_two;
    }
    let mut two = ArrayD::from_elem(IxDyn(&[2, one_or_two.shape()[1]]), fill);
    two.index_axis_mut(Axis(0), 0)
        .assign(&one_or_two.index_axis(Axis(0), 0));
    two
}

pub(super) fn write(
    ms: &MeasurementSet,
    destination: &Path,
    mode: CalibrationOutputMode,
    subtype: &str,
    average: ReferenceTimestamp,
    solutions: impl IntoIterator<Item = (i32, SkySpectrum)>,
) -> Result<usize, String> {
    write_with_scans(
        SkyInput {
            ms,
            path: ms.path().unwrap_or(Path::new("none")),
            scans: ScanTiming::read(ms.main_table())?,
        },
        destination,
        mode,
        subtype,
        average,
        solutions,
    )
}

pub(super) struct SkyInput<'a> {
    pub ms: &'a MeasurementSet,
    pub path: &'a Path,
    pub scans: ScanTiming,
}

pub(super) fn write_with_scans(
    SkyInput { ms, path, scans }: SkyInput<'_>,
    destination: &Path,
    mode: CalibrationOutputMode,
    subtype: &str,
    average: ReferenceTimestamp,
    solutions: impl IntoIterator<Item = (i32, SkySpectrum)>,
) -> Result<usize, String> {
    let spectral = ms.spectral_window().map_err(error_text)?;
    let output = crate::output::CalibrationOutput::prepare_single_dish_solve(destination, mode)
        .map_err(error_text)?;
    let mut writer = CalibrationTableWriter::staged(
        ms,
        CalibrationTableDescriptor {
            output: destination,
            schema: new_calibration_table_schema(false),
            subtype,
            parameter_type: Some("Float"),
            measurement_set_name: path.display().to_string(),
            include_polarization_basis: true,
            time_extra_precision_column: None,
        },
        output,
        mode,
    );
    let mut written = 0;
    let mut present_windows = BTreeSet::new();
    let mut channel_widths = BTreeMap::new();
    for (antenna, spectrum) in solutions {
        present_windows.insert(spectrum.spw as i32);
        let width = match channel_widths.entry(spectrum.spw) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let width = spectral
                    .chan_width(spectrum.spw)
                    .map_err(error_text)?
                    .first()
                    .copied()
                    .ok_or("Missing channel width for sky calibration.")?;
                *entry.insert(width)
            }
        };
        writer
            .append(spectrum.finish(antenna, &scans, width, average))
            .map_err(error_text)?;
        written += 1;
    }
    write_standard_calibration_subtables(ms, writer.output_path(), None)?;
    crate::gencal::write_spectral_axis(
        &writer.output_path().join("SPECTRAL_WINDOW"),
        &present_windows,
        false,
    )
    .map_err(error_text)?;
    writer.save_main().map_err(error_text)?;
    Ok(written)
}

type SkyRow = (ArrayD<f32>, ArrayD<bool>);

/// Read a bounded selection in caller order, converting complex data one row
/// at a time without retaining complete spectra in the table cache.
pub(super) fn read_spectra(
    data: &TableColumn<'_>,
    flags: &TableColumn<'_>,
    rows: &[usize],
) -> Result<impl Iterator<Item = Result<SkyRow, String>>, String> {
    let powers = data.array_cells_owned_uncached(rows).map_err(error_text)?;
    let masks = flags.array_cells_owned_uncached(rows).map_err(error_text)?;
    Ok(powers.into_iter().zip(masks).map(move |(power, mask)| {
        let power = match power {
            Some(ArrayValue::Float32(data)) => data,
            Some(ArrayValue::Complex32(data)) => data.mapv(|value| value.re),
            _ => {
                return Err(format!(
                    "MeasurementSet {} is not single-precision visibility data.",
                    data.name()
                ));
            }
        };
        let Some(ArrayValue::Bool(flags)) = mask else {
            return Err("MeasurementSet FLAG is not Boolean.".into());
        };
        Ok((power, flags))
    }))
}

fn error_text(error: impl std::fmt::Display) -> String {
    error.to_string()
}
