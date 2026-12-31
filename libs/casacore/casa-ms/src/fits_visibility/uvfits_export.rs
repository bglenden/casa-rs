// SPDX-License-Identifier: LGPL-3.0-or-later
//! Write selected MeasurementSet visibilities as AIPS random groups.

use std::ffi::{CString, c_long};
use std::path::Path;
use std::ptr;

use casa_core::measures::frequency::FrequencyRef;
use casa_core::quanta::format::{FITS, format_time};
use casa_core::{ArrayValue, Complex32, ScalarValue};
use casa_tables::Table;
use fitsio::{FileOpenMode, FitsFile, errors, hdu::FitsHdu, sys};

use super::export_layout::{
    MAX_F32_EXACT_INT, OutputGroup, OutputLayout, VisibilityRow, has_column,
};
use super::export_metadata::{ExportHeader, write_extensions};
use super::invalid;
use crate::{MeasurementSet, MsResult, MsSelection};

/// Data and metadata selections for AIPS UVFITS export.
#[derive(Clone, Debug)]
pub struct UvFitsExportOptions<'a> {
    /// Visibility column requested. If scratch data are absent, use DATA.
    pub column: &'a str,
    /// Main-table row and spectral channel selectors.
    pub selection: MsSelection,
    /// Include system calibration and gain curves where available.
    pub writesyscal: bool,
    /// Preserve source identities in a separate AIPS SU table.
    pub multisource: bool,
    /// Combine simultaneous spectral windows into the UVFITS IF axis.
    pub combinespw: bool,
    /// Prefer station names in the antenna extension.
    pub writestation: bool,
    /// Fill missing IFs in a combined group with flagged zero data.
    pub padwithflags: bool,
    /// Replace an existing destination after the new file has been written.
    pub overwrite: bool,
}

/// Write the selected rows as CASA-compatible AIPS UVFITS random groups.
///
/// # Errors
/// The selection, data or axes cannot be represented in UVFITS, or the
/// destination could not be written. An existing file requires overwrite.
pub fn export_uvfits(
    ms: &MeasurementSet,
    output: &Path,
    options: &UvFitsExportOptions<'_>,
) -> MsResult<()> {
    if output.as_os_str().is_empty() || output.file_name().is_none() {
        return Err(invalid("No UVFITS output filename was specified"));
    }
    if !options.overwrite && output.symlink_metadata().is_ok() {
        return Err(invalid(format!(
            "UVFITS output {} already exists",
            output.display()
        )));
    }
    let layout = OutputLayout::resolve(ms, options)?;
    let metadata = ExportHeader::read(ms, &layout)?;
    let directory = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stage = tempfile::tempdir_in(directory).map_err(invalid)?;
    let payload = stage.path().join("visibility.fits");
    let mut fits = new_primary(&payload, &layout, &metadata)?;
    let table = ms.main_table();
    let column = visibility_column(table, options.column);
    write_primary_keys(&mut fits, &layout, &metadata, table, column)?;
    write_groups(&mut fits, table, column, &layout, &metadata)?;
    write_extensions(&mut fits, ms, &layout, &metadata, options)?;
    let mut status = 0;
    // SAFETY: the live handle is borrowed from fits and the status is writable.
    unsafe {
        sys::ffflus(fits.as_raw(), &mut status);
    }
    errors::check_status(status).map_err(invalid)?;
    drop(fits);
    if options.overwrite {
        std::fs::rename(&payload, output).map_err(invalid)
    } else {
        std::fs::hard_link(&payload, output).map_err(invalid)
    }
}

fn new_primary(path: &Path, layout: &OutputLayout, metadata: &ExportHeader) -> MsResult<FitsFile> {
    let path = CString::new(path.as_os_str().as_encoded_bytes()).map_err(invalid)?;
    let mut handle = ptr::null_mut();
    let mut status = 0;
    let base = if metadata.separate_baselines() { 9 } else { 7 };
    let parameters = base + 2 * i64::from(layout.multi);
    let ifs = if layout.combine {
        layout.windows.len()
    } else {
        1
    };
    let mut axes = [
        0,
        3,
        i64::try_from(layout.correlations.len()).map_err(invalid)?,
        i64::try_from(layout.channels.len()).map_err(invalid)?,
        i64::try_from(ifs).map_err(invalid)?,
        1,
        1,
    ];
    let group_count = i64::try_from(layout.groups.len()).map_err(invalid)?;
    // SAFETY: the path is NUL-terminated. The dimensions and status outlive
    // the calls, and the raw handle is either closed or transferred.
    unsafe {
        sys::ffdkinit(&mut handle, path.as_ptr(), &mut status);
        if status == 0 {
            sys::ffphprll(
                handle,
                1,
                -32,
                axes.len() as i32,
                axes.as_mut_ptr(),
                parameters,
                group_count,
                1,
                &mut status,
            );
        }
        if status == 0 {
            match FitsFile::from_raw(handle, FileOpenMode::READWRITE) {
                Ok(fits) => return Ok(fits),
                Err(error) => {
                    sys::ffclos(handle, &mut 0);
                    return Err(invalid(error));
                }
            }
        }
        if !handle.is_null() {
            sys::ffclos(handle, &mut 0);
        }
    }
    errors::check_status(status).map_err(invalid)?;
    Err(invalid(
        "Could not create the UVFITS random-groups primary HDU",
    ))
}

fn write_primary_keys(
    fits: &mut FitsFile,
    layout: &OutputLayout,
    metadata: &ExportHeader,
    table: &Table,
    column: &str,
) -> MsResult<()> {
    let hdu = fits.primary_hdu().map_err(invalid)?;
    for (key, value) in [
        ("OBJECT", metadata.object.as_str()),
        ("TELESCOP", metadata.telescope.as_str()),
        ("INSTRUME", metadata.telescope.as_str()),
        ("OBSERVER", metadata.observer.as_str()),
        ("SORTORD", "TB"),
        ("ORIGIN", "casacore"),
        ("SPECSYS", fits_frame(layout.frame)?),
        ("DATE-OBS", &fits_date(metadata.time)),
    ] {
        hdu.write_key(fits, key, value).map_err(invalid)?;
    }
    let unit = match table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("QuantumUnit"))
    {
        Some(casa_core::Value::Scalar(ScalarValue::String(value))) => value.to_uppercase(),
        _ => "UNCALIB".to_owned(),
    };
    hdu.write_key(fits, "BUNIT", unit).map_err(invalid)?;
    hdu.write_key(fits, "EPOCH", metadata.epoch)
        .map_err(invalid)?;
    if metadata.rest_frequency > 0.0 {
        hdu.write_key(fits, "RESTFREQ", metadata.rest_frequency)
            .map_err(invalid)?;
    }
    write_group_axes(fits, &hdu, layout, metadata)?;
    let mut parameters = vec!["UU", "VV", "WW", "DATE", "DATE"];
    if metadata.separate_baselines() {
        parameters.extend(["SUBARRAY", "ANTENNA1", "ANTENNA2"]);
    } else {
        parameters.push("BASELINE");
    }
    parameters.push("FREQSEL");
    if layout.multi {
        parameters.extend(["SOURCE", "INTTIM"]);
    }
    for (index, name) in (1..).zip(parameters) {
        hdu.write_key(fits, &format!("PTYPE{index}"), name)
            .map_err(invalid)?;
        hdu.write_key(fits, &format!("PSCAL{index}"), 1.0)
            .map_err(invalid)?;
        hdu.write_key(fits, &format!("PZERO{index}"), 0.0)
            .map_err(invalid)?;
    }
    let mut status = 0;
    // SAFETY: the FITS handle is live and the history string is NUL-terminated.
    unsafe {
        sys::ffpdat(fits.as_raw(), &mut status);
        sys::ffphis(fits.as_raw(), c"AIPS WTSCAL = 1.0".as_ptr(), &mut status);
    }
    errors::check_status(status).map_err(invalid)
}

fn write_group_axes(
    fits: &mut FitsFile,
    hdu: &FitsHdu,
    layout: &OutputLayout,
    metadata: &ExportHeader,
) -> MsResult<()> {
    let stokes = layout.correlations[0].0;
    let stokes_step = layout.correlations.get(1).map_or(1, |next| next.0 - stokes);
    for (axis, (name, reference, increment, pixel)) in (2..).zip([
        ("COMPLEX", 1.0, 1.0, 1.0),
        ("STOKES", f64::from(stokes), f64::from(stokes_step), 1.0),
        ("FREQ", layout.reference, layout.step, layout.pixel as f64),
        ("IF", 1.0, 1.0, 1.0),
        ("RA", metadata.direction_deg[0], 1.0, 1.0),
        ("DEC", metadata.direction_deg[1], 1.0, 1.0),
    ]) {
        hdu.write_key(fits, &format!("CTYPE{axis}"), name)
            .map_err(invalid)?;
        for (key, value) in [
            ("CRVAL", reference),
            ("CDELT", increment),
            ("CRPIX", pixel),
            ("CROTA", 0.0),
        ] {
            hdu.write_key(fits, &format!("{key}{axis}"), value)
                .map_err(invalid)?;
        }
    }
    Ok(())
}

fn fits_frame(frame: i32) -> MsResult<&'static str> {
    use FrequencyRef::*;
    match FrequencyRef::from_casacore_code(frame) {
        Some(REST) => Ok("SOURCE"),
        Some(LSRK) => Ok("LSRK"),
        Some(LSRD) => Ok("LSRD"),
        Some(BARY) => Ok("BARYCENT"),
        Some(GEO) => Ok("GEOCENTR"),
        Some(TOPO) => Ok("TOPOCENT"),
        Some(GALACTO) => Ok("GALACTOC"),
        Some(LGROUP) => Ok("LOCALGRP"),
        Some(CMB) => Ok("CMBDIPOL"),
        _ => Err(invalid(format!(
            "Frequency reference code {frame} cannot be written to UVFITS"
        ))),
    }
}

pub(super) fn fits_date(time: f64) -> String {
    format_time(time / 86_400.0, FITS, 12)
}

fn visibility_column(table: &Table, name: &str) -> &'static str {
    match name.to_ascii_uppercase().as_str() {
        "CORRECTED" | "CORRECTED_DATA" if has_column(table, "CORRECTED_DATA") => "CORRECTED_DATA",
        "MODEL" | "MODEL_DATA" if has_column(table, "MODEL_DATA") => "MODEL_DATA",
        _ => "DATA",
    }
}

fn write_groups(
    fits: &mut FitsFile,
    table: &Table,
    column: &str,
    layout: &OutputLayout,
    metadata: &ExportHeader,
) -> MsResult<()> {
    let separate = metadata.separate_baselines();
    let antennas = &metadata.antenna_numbers;
    let samples_per_if = 3_usize
        .checked_mul(layout.correlations.len())
        .and_then(|count| count.checked_mul(layout.channels.len()))
        .ok_or_else(|| invalid("UVFITS sample count overflow"))?;
    let ifs = if layout.combine {
        layout.windows.len()
    } else {
        1
    };
    let total_samples = samples_per_if
        .checked_mul(ifs)
        .ok_or_else(|| invalid("UVFITS group sample count overflow"))?;
    let _ = i64::try_from(total_samples).map_err(invalid)?;
    let _ = c_long::try_from(layout.groups.len()).map_err(invalid)?;
    let mut samples = vec![0.0; total_samples];
    let mut parameters = Vec::with_capacity(11);
    let target_shape = [layout.correlations.len(), layout.input_channels];
    // CASA decides globally from the first selected input row before sorting.
    let first = layout
        .rows
        .iter()
        .map(|row| row.index)
        .min()
        .ok_or_else(|| invalid("No UVFITS rows"))?;
    let spectrum = has_column(table, "WEIGHT_SPECTRUM")
        && table
            .array_shape(first, "WEIGHT_SPECTRUM")?
            .is_some_and(|shape| shape == target_shape);
    let batch_groups = visibility_batch_groups(
        layout.input_channels,
        layout.correlations.len(),
        ifs,
        spectrum,
    );
    let mut number: c_long = 0;
    for groups in layout.groups.chunks(batch_groups) {
        let mut visibility = read_visibility_block(table, column, layout, groups, spectrum)?;
        let rows = groups
            .iter()
            .map(|group| layout.rows[group.first].index)
            .collect::<Vec<_>>();
        let uvw = table
            .column_accessor("UVW")?
            .array_cells_owned_uncached(&rows)?;
        for (group, coordinates) in groups.iter().zip(uvw) {
            for (slot, output) in group
                .slots
                .iter()
                .zip(samples.chunks_exact_mut(samples_per_if))
            {
                if let Some(row) = slot {
                    let values = visibility
                        .next()
                        .ok_or_else(|| invalid("Missing UVFITS visibility cells"))?;
                    write_samples(values, &layout.rows[*row], layout, output)?;
                } else {
                    output.fill(0.0);
                }
            }
            parameters.clear();
            let Some(ArrayValue::Float64(coordinates)) = coordinates else {
                return Err(invalid("Invalid UVW coordinates"));
            };
            parameters.extend(group_parameters(
                &coordinates,
                &layout.rows[group.first],
                layout,
                antennas,
                separate,
            )?);
            number += 1;
            write_group(fits, number, &mut parameters, &mut samples)?;
        }
    }
    Ok(())
}

fn visibility_batch_groups(
    channels: usize,
    correlations: usize,
    ifs: usize,
    spectrum: bool,
) -> usize {
    const BUDGET: usize = 16 * 1024 * 1024;
    let sample = size_of::<casa_core::Complex32>()
        + size_of::<bool>()
        + usize::from(spectrum) * size_of::<f32>();
    let row_sample_bytes = channels
        .saturating_mul(sample)
        .saturating_add(size_of::<f32>());
    let visibility = correlations
        .saturating_mul(row_sample_bytes)
        .saturating_add(4 * size_of::<ArrayValue>());
    let group = ifs
        .saturating_mul(visibility)
        .saturating_add(3 * size_of::<f64>());
    (BUDGET / group.max(1)).clamp(1, 1024)
}

#[cfg(test)]
#[test]
fn uvfits_export_batches_follow_input_visibility_size() {
    assert_eq!(visibility_batch_groups(63, 2, 1, true), 1024);
    assert!(visibility_batch_groups(131_072, 4, 2, true) <= 2);
    assert_eq!(visibility_batch_groups(1_048_576, 4, 2, true), 1);
}

fn write_group(
    fits: &mut FitsFile,
    number: c_long,
    parameters: &mut [f64],
    samples: &mut [f32],
) -> MsResult<()> {
    let mut status = 0;
    // SAFETY: the buffers have their declared lengths and the FITS handle is live.
    unsafe {
        let handle = fits.as_raw();
        sys::ffpgpd(
            handle,
            number,
            1,
            parameters.len() as c_long,
            parameters.as_mut_ptr(),
            &mut status,
        );
        sys::ffppre(
            handle,
            number,
            1,
            samples.len() as i64,
            samples.as_mut_ptr(),
            &mut status,
        );
    }
    errors::check_status(status).map_err(invalid)
}

struct VisibilityValues {
    data: Option<ArrayValue>,
    flags: Option<ArrayValue>,
    weight: Option<ArrayValue>,
    spectrum: Option<ArrayValue>,
}

fn read_visibility_block(
    table: &Table,
    column: &str,
    layout: &OutputLayout,
    groups: &[OutputGroup],
    spectrum: bool,
) -> MsResult<impl Iterator<Item = VisibilityValues>> {
    let rows = groups
        .iter()
        .flat_map(|group| group.slots.iter().flatten())
        .map(|&position| layout.rows[position].index)
        .collect::<Vec<_>>();
    let read = |name| {
        table
            .column_accessor(name)?
            .array_cells_owned_uncached(&rows)
    };
    let data = read(column)?;
    let flags = read("FLAG")?;
    let weight = read("WEIGHT")?;
    let spectrum = if spectrum {
        read("WEIGHT_SPECTRUM")?
    } else {
        vec![None; rows.len()]
    };
    Ok(data.into_iter().zip(flags).zip(weight).zip(spectrum).map(
        |(((data, flags), weight), spectrum)| VisibilityValues {
            data,
            flags,
            weight,
            spectrum,
        },
    ))
}

fn split_julian_date(mjd_seconds: f64) -> MsResult<(f64, f64)> {
    if !mjd_seconds.is_finite() {
        return Err(invalid("Non-finite timestamp in UVFITS group"));
    }
    let mjd_day = (mjd_seconds / 86_400.0).floor();
    let frac = (mjd_seconds - mjd_day * 86_400.0) / 86_400.0 + 0.5;
    let carry = frac.floor();
    Ok((mjd_day + 2_400_000.0 + carry, frac - carry))
}

fn group_parameters(
    uvw: &ndarray::ArrayD<f64>,
    row: &VisibilityRow,
    layout: &OutputLayout,
    antennas: &[i32],
    separate: bool,
) -> MsResult<impl Iterator<Item = f64>> {
    let mut parameters = [0.0; 11];
    if uvw.len() != 3 {
        return Err(invalid("UVW must store three coordinates"));
    }
    for (output, value) in parameters.iter_mut().zip(uvw.iter()) {
        *output = value / 299_792_458.0;
    }
    let (jd_day, jd_frac) = split_julian_date(row.time)?;
    parameters[3] = jd_day;
    parameters[4] = jd_frac;
    let mut pair = [0; 2];
    for (entry, id) in pair.iter_mut().zip(row.antenna) {
        *entry = usize::try_from(id)
            .ok()
            .and_then(|index| antennas.get(index))
            .copied()
            .ok_or_else(|| invalid("Invalid antenna index"))?;
    }
    let array = row.array;
    if !(0..MAX_F32_EXACT_INT - 1).contains(&array) {
        return Err(invalid(format!("Invalid ARRAY_ID {array}")));
    }
    let mut count = 5;
    if separate {
        parameters[5..8].copy_from_slice(&[
            f64::from(array + 1),
            f64::from(pair[0]),
            f64::from(pair[1]),
        ]);
        count += 3;
    } else {
        if array >= 100 || pair[0] >= 256 || pair[1] >= 256 {
            return Err(invalid(
                "Baseline or subarray exceeds packed UVFITS BASELINE range",
            ));
        }
        parameters[5] = f64::from(pair[0] * 256 + pair[1]) + f64::from(array) * 0.01;
        count += 1;
    }
    parameters[count] = if layout.combine {
        1.0
    } else {
        row.window as f64 + 1.0
    };
    count += 1;
    if layout.multi {
        parameters[count] = f64::from(layout.fields[&row.field]);
        parameters[count + 1] = row.exposure;
        count += 2;
    }
    Ok(parameters.into_iter().take(count))
}

fn write_samples(
    values: VisibilityValues,
    row: &VisibilityRow,
    layout: &OutputLayout,
    output: &mut [f32],
) -> MsResult<()> {
    let VisibilityValues {
        data,
        flags,
        weight,
        spectrum,
    } = values;
    let (
        Some(ArrayValue::Complex32(data)),
        Some(ArrayValue::Bool(flags)),
        Some(ArrayValue::Float32(weight)),
    ) = (data, flags, weight)
    else {
        return Err(invalid(
            "UVFITS needs complex DATA, Boolean FLAG and float32 WEIGHT",
        ));
    };
    let spectrum = match &spectrum {
        Some(ArrayValue::Float32(values)) if values.shape() == data.shape() => Some(values),
        _ => None,
    };
    let shape = [layout.correlations.len(), layout.input_channels];
    if data.shape() != shape || flags.shape() != shape || weight.shape() != [shape[0]] {
        return Err(invalid(
            "Visibility, flag and weight cells do not match their data description",
        ));
    }
    let indices = layout.channels.iter().flat_map(|&channel| {
        layout
            .correlations
            .iter()
            .map(move |&(_, corr)| [corr, channel])
    });
    for (sample, [corr, channel]) in output.as_chunks_mut::<3>().0.iter_mut().zip(indices) {
        if let Some(width) = layout.astron_bin_width {
            let samples = (channel..channel + width)
                .map(|channel| [corr, channel])
                .filter(|&index| !flags[index]);
            let (sum, total) = samples.fold((Complex32::ZERO, 0.0), |(sum, total), index| {
                let weight = spectrum.map_or(weight[[corr]], |values| values[index]);
                (sum + data[index] * weight, total + weight)
            });
            let value = if total > 0.0 {
                sum / total
            } else {
                Complex32::ZERO
            };
            let total = if row.flagged {
                if total.is_finite() { -total.abs() } else { 0.0 }
            } else {
                total
            };
            *sample = [value.re, value.im, total];
            continue;
        }
        let index = [corr, channel];
        let visibility = data[index];
        let weight = spectrum.map_or(weight[[corr]] / shape[1] as f32, |values| values[index]);
        sample.copy_from_slice(&[
            visibility.re,
            visibility.im,
            if row.flagged {
                if weight.is_finite() {
                    -weight.abs()
                } else {
                    0.0
                }
            } else if flags[index] {
                if weight.is_finite() {
                    -weight.max(0.0)
                } else {
                    0.0
                }
            } else {
                weight
            },
        ]);
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod test_support {
    use casa_core::{Complex32, Value};

    use crate::schema::main_table::OptionalMainColumn;
    use crate::schema::{self, SubtableId, main_table};
    use crate::subtable_rows::{
        b, bool_array, complex_array, f, f32_array, f64_array, i, i32_array, row_from_defs, s,
        string_array, subtable_mut,
    };
    use crate::{MeasurementSet, MeasurementSetBuilder, MsSelection};

    use super::UvFitsExportOptions;

    pub(in super::super) fn default_options() -> UvFitsExportOptions<'static> {
        UvFitsExportOptions {
            column: "DATA",
            selection: MsSelection::default(),
            writesyscal: false,
            multisource: false,
            combinespw: false,
            writestation: false,
            padwithflags: false,
            overwrite: false,
        }
    }

    pub(in super::super) fn add_spw(
        ms: &mut MeasurementSet,
        nchan: usize,
        start_hz: f64,
        step_hz: f64,
        pol_id: i32,
    ) {
        let freqs = (0..nchan)
            .map(|k| start_hz + k as f64 * step_hz)
            .collect::<Vec<_>>();
        let widths = vec![step_hz.abs(); nchan];
        let spw_id = ms.subtable(SubtableId::SpectralWindow).unwrap().row_count() as i32;
        subtable_mut(ms, SubtableId::SpectralWindow)
            .unwrap()
            .add_row(row_from_defs(
                schema::required_columns(SubtableId::SpectralWindow),
                &[
                    ("NUM_CHAN", i(nchan as i32)),
                    ("CHAN_FREQ", f64_array(&freqs, vec![nchan])),
                    ("CHAN_WIDTH", f64_array(&widths, vec![nchan])),
                    ("EFFECTIVE_BW", f64_array(&widths, vec![nchan])),
                    ("RESOLUTION", f64_array(&widths, vec![nchan])),
                    ("TOTAL_BANDWIDTH", f(step_hz.abs() * nchan as f64)),
                    ("MEAS_FREQ_REF", i(5)),
                    ("NET_SIDEBAND", i(1)),
                    ("REF_FREQUENCY", f(start_hz)),
                ],
            ))
            .unwrap();
        subtable_mut(ms, SubtableId::DataDescription)
            .unwrap()
            .add_row(row_from_defs(
                schema::required_columns(SubtableId::DataDescription),
                &[
                    ("SPECTRAL_WINDOW_ID", i(spw_id)),
                    ("POLARIZATION_ID", i(pol_id)),
                ],
            ))
            .unwrap();
    }

    pub(in super::super) fn add_field(
        ms: &mut MeasurementSet,
        name: &str,
        ra_deg: f64,
        dec_deg: f64,
    ) {
        let dir = f64_array(&[ra_deg.to_radians(), dec_deg.to_radians()], vec![2, 1]);
        let time = 5.0e9;
        subtable_mut(ms, SubtableId::Field)
            .unwrap()
            .add_row(row_from_defs(
                schema::required_columns(SubtableId::Field),
                &[
                    ("NAME", s(name)),
                    ("TIME", f(time)),
                    ("PHASE_DIR", dir.clone()),
                    ("DELAY_DIR", dir.clone()),
                    ("REFERENCE_DIR", dir),
                    ("SOURCE_ID", i(0)),
                ],
            ))
            .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    pub(in super::super) fn add_main_row(
        ms: &mut MeasurementSet,
        time: f64,
        ant: [i32; 2],
        ddid: i32,
        field: i32,
        array: i32,
        ncorr: usize,
        nchan: usize,
    ) {
        let n = ncorr * nchan;
        let data = vec![Complex32::new(1.5, -0.5); n];
        let mut row = row_from_defs(
            main_table::REQUIRED_COLUMNS,
            &[
                ("ANTENNA1", i(ant[0])),
                ("ANTENNA2", i(ant[1])),
                ("ARRAY_ID", i(array)),
                ("DATA_DESC_ID", i(ddid)),
                ("FIELD_ID", i(field)),
                ("TIME", f(time)),
                ("TIME_CENTROID", f(time)),
                ("INTERVAL", f(10.0)),
                ("EXPOSURE", f(10.0)),
                ("UVW", f64_array(&[30.0, -45.0, 15.0], vec![3])),
                ("FLAG", bool_array(&vec![false; n], vec![ncorr, nchan])),
                ("FLAG_ROW", b(false)),
                ("WEIGHT", f32_array(&vec![4.0; ncorr], vec![ncorr])),
                ("SIGMA", f32_array(&vec![0.5; ncorr], vec![ncorr])),
            ],
        );
        row.upsert("DATA", complex_array(&data, vec![ncorr, nchan]));
        ms.main_table_mut().add_row(row).unwrap();
    }

    pub(in super::super) fn base_ms(
        antenna_names: &[&str],
        optional_subtables: &[SubtableId],
    ) -> MeasurementSet {
        let mut builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
        for &sub in optional_subtables {
            builder = builder.with_optional_subtable(sub);
        }
        let mut ms = MeasurementSet::create_memory(builder).unwrap();
        subtable_mut(&mut ms, SubtableId::Observation)
            .unwrap()
            .add_row(row_from_defs(
                schema::required_columns(SubtableId::Observation),
                &[("TELESCOPE_NAME", s("TEST")), ("OBSERVER", s("tester"))],
            ))
            .unwrap();
        for (idx, &name) in antenna_names.iter().enumerate() {
            subtable_mut(&mut ms, SubtableId::Antenna)
                .unwrap()
                .add_row(row_from_defs(
                    schema::required_columns(SubtableId::Antenna),
                    &[
                        ("NAME", s(name)),
                        ("STATION", s(&format!("S{idx}"))),
                        ("MOUNT", s("ALT-AZ")),
                        (
                            "POSITION",
                            f64_array(&[1_000_000.0 + idx as f64 * 100.0, 2.0e6, 3.0e6], vec![3]),
                        ),
                        ("OFFSET", f64_array(&[0.0, 0.0, 0.0], vec![3])),
                        ("DISH_DIAMETER", f(12.0)),
                    ],
                ))
                .unwrap();
            subtable_mut(&mut ms, SubtableId::Feed)
                .unwrap()
                .add_row(row_from_defs(
                    schema::required_columns(SubtableId::Feed),
                    &[
                        ("ANTENNA_ID", i(idx as i32)),
                        ("SPECTRAL_WINDOW_ID", i(-1)),
                        ("NUM_RECEPTORS", i(2)),
                        ("POLARIZATION_TYPE", string_array(&["X", "Y"], vec![2])),
                        ("RECEPTOR_ANGLE", f64_array(&[0.0, 0.0], vec![2])),
                    ],
                ))
                .unwrap();
        }
        subtable_mut(&mut ms, SubtableId::Polarization)
            .unwrap()
            .add_row(row_from_defs(
                schema::required_columns(SubtableId::Polarization),
                &[
                    ("NUM_CORR", i(2)),
                    ("CORR_TYPE", i32_array(&[9, 12], vec![2])),
                    ("CORR_PRODUCT", i32_array(&[0, 0, 1, 1], vec![2, 2])),
                ],
            ))
            .unwrap();
        ms
    }

    pub(in super::super) fn set_column_keyword(
        table: &mut casa_tables::Table,
        column: &str,
        key: &str,
        value: Value,
    ) {
        let mut keywords = table.column_keywords(column).cloned().unwrap_or_default();
        keywords.upsert(key, value);
        table.set_column_keywords(column, keywords);
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{add_field, add_main_row, add_spw, base_ms, default_options};
    use super::*;
    use crate::fits_visibility::{UvFitsImportOptions, import_uvfits};
    use casa_core::ArrayValue;
    use ndarray::ArrayD;

    #[test]
    fn split_julian_date_handles_modern_and_negative_jds_accurately() {
        for &(mjd_sec, expected_day, expected_frac) in &[
            (0.0, 2_400_000.0, 0.5),
            (43_200.0, 2_400_001.0, 0.0),
            (53_624.5 * 86_400.0, 2_453_625.0, 0.0),
            (60_000.25 * 86_400.0, 2_460_000.0, 0.75),
            ((-2_400_000.75) * 86_400.0, -1.0, 0.75),
            ((-2_400_001.75) * 86_400.0, -2.0, 0.75),
        ] {
            let (day, frac) = split_julian_date(mjd_sec).unwrap();
            assert_eq!(day, expected_day);
            assert!((0.0..1.0).contains(&frac), "frac={frac}");
            assert!((frac - expected_frac).abs() < 1e-12);
        }
        assert!(split_julian_date(f64::NAN).is_err());
        assert!(split_julian_date(f64::INFINITY).is_err());
        assert!(split_julian_date(f64::NEG_INFINITY).is_err());
    }

    #[test]
    fn write_samples_rejects_2d_weight_and_guards_wsrt_and_nan_flagged_weights() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.0e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 10.0, 20.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        let mut layout = OutputLayout::resolve(&ms, &default_options()).unwrap();
        let data = ArrayD::from_shape_vec(
            vec![2, 2],
            vec![
                Complex32::new(1.0, 2.0),
                Complex32::new(3.0, 4.0),
                Complex32::new(5.0, 6.0),
                Complex32::new(7.0, 8.0),
            ],
        )
        .unwrap();
        let flags = ArrayD::from_elem(vec![2, 2], false);
        let bad_weight_2d = ArrayD::from_elem(vec![1, 2], 4.0_f32);
        let mut out = vec![0.0_f32; 3 * 2 * 2];
        let err = write_samples(
            VisibilityValues {
                data: Some(ArrayValue::Complex32(data.clone())),
                flags: Some(ArrayValue::Bool(flags.clone())),
                weight: Some(ArrayValue::Float32(bad_weight_2d)),
                spectrum: None,
            },
            &layout.rows[0],
            &layout,
            &mut out,
        )
        .unwrap_err();
        assert!(err.to_string().contains("do not match"));

        // Flagged row with NaN weight must emit 0.0 (flagged), not NaN.
        layout.rows[0].flagged = true;
        let nan_weight = ArrayD::from_shape_vec(vec![2], vec![f32::NAN, 4.0]).unwrap();
        write_samples(
            VisibilityValues {
                data: Some(ArrayValue::Complex32(data.clone())),
                flags: Some(ArrayValue::Bool(flags.clone())),
                weight: Some(ArrayValue::Float32(nan_weight)),
                spectrum: None,
            },
            &layout.rows[0],
            &layout,
            &mut out,
        )
        .unwrap();
        assert_eq!(out[2], 0.0);
        assert_eq!(out[5], -2.0);

        // WSRT flagged row with negative weight must remain non-positive.
        layout.astron_bin_width = Some(1);
        let neg_weight = ArrayD::from_shape_vec(vec![2], vec![-3.0_f32, f32::NAN]).unwrap();
        write_samples(
            VisibilityValues {
                data: Some(ArrayValue::Complex32(data)),
                flags: Some(ArrayValue::Bool(flags)),
                weight: Some(ArrayValue::Float32(neg_weight)),
                spectrum: None,
            },
            &layout.rows[0],
            &layout,
            &mut out,
        )
        .unwrap();
        assert_eq!(out[2], -3.0);
        assert_eq!(out[5], 0.0);
    }

    #[test]
    fn export_uvfits_roundtrips_high_subarray_and_2880_byte_blocks() {
        let mut ms = base_ms(&["128", "129"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 15.0, -25.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 6, 2, 2);
        add_main_row(&mut ms, 5.0e9 + 10.0, [0, 1], 0, 0, 100, 2, 2);

        let dir = tempfile::tempdir().unwrap();
        let fits_path = dir.path().join("high_subarray.uvfits");
        export_uvfits(&ms, &fits_path, &default_options()).unwrap();

        let bytes = std::fs::read(&fits_path).unwrap();
        assert_eq!(bytes.len() % 2880, 0);
        let mut fits = FitsFile::open(&fits_path).unwrap();
        let primary = fits.primary_hdu().unwrap();
        let pcount: i32 = primary.read_key(&mut fits, "PCOUNT").unwrap();
        let ptypes = (1..=pcount)
            .map(|k| {
                primary
                    .read_key::<String>(&mut fits, &format!("PTYPE{k}"))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(ptypes.iter().any(|p| p == "SUBARRAY"));
        assert!(ptypes.iter().any(|p| p == "ANTENNA1"));
        assert!(!ptypes.iter().any(|p| p == "BASELINE"));
        drop(fits);

        let reimported = dir.path().join("reimported.ms");
        import_uvfits(&fits_path, &reimported, UvFitsImportOptions::default()).unwrap();
        let got = MeasurementSet::open(&reimported).unwrap();
        assert_eq!(got.row_count(), 2);
        let a0 = super::super::export_layout::i32_cell(got.main_table(), 0, "ARRAY_ID").unwrap();
        let a1 = super::super::export_layout::i32_cell(got.main_table(), 1, "ARRAY_ID").unwrap();
        assert_eq!([a0, a1], [6, 100]);
    }

    #[test]
    fn export_uvfits_preserves_existing_file_and_cleans_stage_on_failure() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 15.0, -25.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);

        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("existing.uvfits");
        std::fs::write(&output, b"sentinel").unwrap();
        let mut opts = default_options();
        opts.overwrite = true;
        opts.selection.msselect = Some("FALSE".to_owned());
        assert!(export_uvfits(&ms, &output, &opts).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), b"sentinel");
        let entries = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(entries, 1);
    }
}
