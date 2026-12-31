// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read and create casacore `AntennaResponses` tables (`createantresp`, `getrespimagename`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::position::MPosition;
use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasuresProvider};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_measures::MeasuresRuntime;
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
use ndarray::ArrayD;

use super::VoltagePatternError;

/// Response function kind encoded in `AntennaResponses.FUNCTION_TYPE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum AntennaFunctionType {
    /// Unspecified / unavailable (`NA`).
    Na = 0,
    /// Complex aperture illumination pattern (`AIF`).
    Aif = 1,
    /// Complex electric field pattern (`EFP`).
    Efp = 2,
    /// Real voltage pattern (`VP`).
    Vp = 3,
    /// Available via VPManager (`VPMAN`).
    VpMan = 4,
    /// Internal analytic / ray-traced model (`INTERNAL`).
    Internal = 5,
}

impl AntennaFunctionType {
    /// Parse an `AntennaResponses` function type name (`NA`, `AIF`, `EFP`, `VP`, `VPMAN`, `INTERNAL`).
    pub fn parse(text: &str) -> Result<Self, VoltagePatternError> {
        match text.trim().to_ascii_uppercase().as_str() {
            "NA" => Ok(Self::Na),
            "AIF" => Ok(Self::Aif),
            "EFP" => Ok(Self::Efp),
            "VP" => Ok(Self::Vp),
            "VPMAN" => Ok(Self::VpMan),
            "INTERNAL" => Ok(Self::Internal),
            other => Err(VoltagePatternError::read(format!(
                "unknown AntennaResponses function type {other:?}"
            ))),
        }
    }

    /// Decode an integer `AntennaResponses.FUNCTION_TYPE` enum code.
    #[must_use]
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Na),
            1 => Some(Self::Aif),
            2 => Some(Self::Efp),
            3 => Some(Self::Vp),
            4 => Some(Self::VpMan),
            5 => Some(Self::Internal),
            _ => None,
        }
    }
}

/// One row of a casacore `AntennaResponses` lookup table.
#[derive(Debug, Clone, PartialEq)]
pub struct AntennaResponseRow {
    /// Unique beam entry ID (`BEAM_ID`).
    pub beam_id: i32,
    /// Observatory/telescope name (`NAME`).
    pub name: String,
    /// Multi-beam index (`BEAM_NUMBER`).
    pub beam_number: i32,
    /// Validity start time in UTC MJD seconds (`START_TIME`).
    pub start_time_s: f64,
    /// Antenna type prefix (`ANTENNA_TYPE`, e.g. `"DV"`, `"DA"`, `""`).
    pub antenna_type: String,
    /// Receiver identifier (`RECEIVER_TYPE`).
    pub receiver_type: String,
    /// Number of frequency subbands (`NUM_SUBBANDS`).
    pub num_subbands: i32,
    /// Subband names (`BAND_NAME`).
    pub band_name: Vec<String>,
    /// Minimum valid frequency per subband in Hz (`SUBBAND_MIN_FREQ`).
    pub subband_min_freq_hz: Vec<f64>,
    /// Maximum valid frequency per subband in Hz (`SUBBAND_MAX_FREQ`).
    pub subband_max_freq_hz: Vec<f64>,
    /// Nominal pointing center `(az, el)` in radians (`CENTER`).
    pub center_rad: [f64; 2],
    /// Direction reference code (`CENTER_REF`, e.g. `10` = `AZEL`).
    pub center_ref: i32,
    /// Minimum valid `(az, el)` in radians (`VALID_CENTER_MIN`).
    pub valid_center_min_rad: [f64; 2],
    /// Maximum valid `(az, el)` in radians (`VALID_CENTER_MAX`).
    pub valid_center_max_rad: [f64; 2],
    /// Response function type enum codes per subband (`FUNCTION_TYPE`).
    pub function_type: Vec<i32>,
    /// Resolved path to each subband's response image (`FUNCTION_NAME`).
    pub function_name: Vec<String>,
    /// Channel index inside each response image (`FUNCTION_CHANNEL`).
    pub function_channel: Vec<i32>,
    /// Nominal frequency per subband in Hz (`NOMINAL_FREQ`).
    pub nominal_freq_hz: Vec<f64>,
    /// Response rotation offset in degrees (`RESPONSE_ROTATION_OFFSET`).
    pub response_rotation_offset_deg: Vec<f64>,
}

struct TableUnitScales {
    start_time: f64,
    subband_min: f64,
    subband_max: f64,
    nominal_freq: f64,
    rot_offset: f64,
    center: [f64; 2],
    valid_min: [f64; 2],
    valid_max: [f64; 2],
}

impl TableUnitScales {
    fn from_table(table: &Table) -> Result<Self, VoltagePatternError> {
        Ok(Self {
            start_time: column_unit_scale(table, "START_TIME", 0, "s", "s")?,
            subband_min: column_unit_scale(table, "SUBBAND_MIN_FREQ", 0, "Hz", "Hz")?,
            subband_max: column_unit_scale(table, "SUBBAND_MAX_FREQ", 0, "Hz", "Hz")?,
            nominal_freq: column_unit_scale(table, "NOMINAL_FREQ", 0, "Hz", "Hz")?,
            rot_offset: column_unit_scale(table, "RESPONSE_ROTATION_OFFSET", 0, "deg", "deg")?,
            center: [
                column_unit_scale(table, "CENTER", 0, "rad", "rad")?,
                column_unit_scale(table, "CENTER", 1, "rad", "rad")?,
            ],
            valid_min: [
                column_unit_scale(table, "VALID_CENTER_MIN", 0, "rad", "rad")?,
                column_unit_scale(table, "VALID_CENTER_MIN", 1, "rad", "rad")?,
            ],
            valid_max: [
                column_unit_scale(table, "VALID_CENTER_MAX", 0, "rad", "rad")?,
                column_unit_scale(table, "VALID_CENTER_MAX", 1, "rad", "rad")?,
            ],
        })
    }
}

/// Read all rows from a casacore `AntennaResponses` table at `path`.
///
/// # Errors
/// Returns an error if the table cannot be opened or required columns are malformed.
pub fn read_antenna_responses(path: &Path) -> Result<Vec<AntennaResponseRow>, VoltagePatternError> {
    let table = Table::open(TableOptions::new(path)).map_err(VoltagePatternError::read)?;
    let scales = TableUnitScales::from_table(&table)?;
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut rows = Vec::with_capacity(table.row_count());
    for r in 0..table.row_count() {
        let num_subbands = read_i32_scalar(&table, r, "NUM_SUBBANDS")?;
        let n_sub = usize::try_from(num_subbands).map_err(|_| {
            VoltagePatternError::read(format!("negative NUM_SUBBANDS {num_subbands} in row {r}"))
        })?;
        let function_names: Vec<String> = read_string_vec(&table, r, "FUNCTION_NAME")?
            .into_iter()
            .map(|name| {
                let p = Path::new(&name);
                if p.is_absolute() || name.is_empty() {
                    name
                } else {
                    base_dir.join(p).to_string_lossy().into_owned()
                }
            })
            .collect();
        let band_name = read_string_vec(&table, r, "BAND_NAME")?;
        let subband_min_freq_hz = scale_vec(
            read_f64_vec(&table, r, "SUBBAND_MIN_FREQ")?,
            scales.subband_min,
        );
        let subband_max_freq_hz = scale_vec(
            read_f64_vec(&table, r, "SUBBAND_MAX_FREQ")?,
            scales.subband_max,
        );
        let function_type = read_i32_vec(&table, r, "FUNCTION_TYPE")?;
        let function_channel = read_i32_vec(&table, r, "FUNCTION_CHANNEL")?;
        let nominal_freq_hz = scale_vec(
            read_f64_vec(&table, r, "NOMINAL_FREQ")?,
            scales.nominal_freq,
        );
        let response_rotation_offset_deg = scale_vec(
            read_f64_vec(&table, r, "RESPONSE_ROTATION_OFFSET")?,
            scales.rot_offset,
        );
        for (col, len) in [
            ("BAND_NAME", band_name.len()),
            ("SUBBAND_MIN_FREQ", subband_min_freq_hz.len()),
            ("SUBBAND_MAX_FREQ", subband_max_freq_hz.len()),
            ("FUNCTION_TYPE", function_type.len()),
            ("FUNCTION_NAME", function_names.len()),
            ("FUNCTION_CHANNEL", function_channel.len()),
            ("NOMINAL_FREQ", nominal_freq_hz.len()),
            (
                "RESPONSE_ROTATION_OFFSET",
                response_rotation_offset_deg.len(),
            ),
        ] {
            if len != n_sub {
                return Err(VoltagePatternError::read(format!(
                    "{col} length {len} does not match NUM_SUBBANDS {n_sub} in row {r}"
                )));
            }
        }
        let center_rad = read_direction_pair(&table, r, "CENTER", scales.center)?;
        let valid_center_min_rad =
            read_direction_pair(&table, r, "VALID_CENTER_MIN", scales.valid_min)?;
        let valid_center_max_rad =
            read_direction_pair(&table, r, "VALID_CENTER_MAX", scales.valid_max)?;
        rows.push(AntennaResponseRow {
            beam_id: read_i32_scalar(&table, r, "BEAM_ID")?,
            name: read_string_scalar(&table, r, "NAME")?,
            beam_number: read_i32_scalar(&table, r, "BEAM_NUMBER")?,
            start_time_s: read_f64_scalar(&table, r, "START_TIME")? * scales.start_time,
            antenna_type: read_string_scalar(&table, r, "ANTENNA_TYPE")?,
            receiver_type: read_string_scalar(&table, r, "RECEIVER_TYPE")?,
            num_subbands,
            band_name,
            subband_min_freq_hz,
            subband_max_freq_hz,
            center_rad,
            center_ref: read_i32_scalar(&table, r, "CENTER_REF")?,
            valid_center_min_rad,
            valid_center_max_rad,
            function_type,
            function_name: function_names,
            function_channel,
            nominal_freq_hz,
            response_rotation_offset_deg,
        });
    }
    Ok(rows)
}

#[derive(Debug)]
struct ParsedRespImage {
    filename: String,
    obsname: String,
    beamnum: i32,
    anttype: String,
    rectype: String,
    az_min_deg: f64,
    az_nom_deg: f64,
    az_max_deg: f64,
    el_min_deg: f64,
    el_nom_deg: f64,
    el_max_deg: f64,
    freq_min_hz: f64,
    freq_nom_hz: f64,
    freq_max_hz: f64,
    func_type: AntennaFunctionType,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ResponseGroupKey {
    obsname: String,
    beamnum: i32,
    anttype: String,
    rectype: String,
    az_min_bits: u64,
    az_nom_bits: u64,
    az_max_bits: u64,
    el_min_bits: u64,
    el_nom_bits: u64,
    el_max_bits: u64,
}

fn canonical_f64_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else {
        value.to_bits()
    }
}

/// Scan `imdir` for response images and create `<imdir>/AntennaResponses`,
/// matching CASA's `vp.createantresp(...)`. Returns the number of rows created.
///
/// # Errors
/// Returns an error if `imdir` is unreadable, contains zero response images,
/// band definitions are inconsistent with the image filenames, or writing the
/// 19-column table fails.
pub fn create_antenna_responses(
    imdir: &Path,
    starttime: &str,
    bandnames: &[String],
    bandminfreq: &[String],
    bandmaxfreq: &[String],
) -> Result<usize, VoltagePatternError> {
    if !imdir.is_dir() {
        return Err(VoltagePatternError::read(format!(
            "imdir does not exist or is not a directory: {}",
            imdir.display()
        )));
    }
    if bandnames.is_empty()
        || bandnames.len() != bandminfreq.len()
        || bandnames.len() != bandmaxfreq.len()
    {
        return Err(VoltagePatternError::read(
            "bandnames, bandminfreq, and bandmaxfreq must have identical non-zero length",
        ));
    }

    let start_time_s = parse_epoch_seconds(starttime)?;
    let bands = parse_band_ranges(bandnames, bandminfreq, bandmaxfreq)?;
    let entries = collect_response_image_entries(imdir)?;

    let mut grouped: BTreeMap<ResponseGroupKey, Vec<ParsedRespImage>> = BTreeMap::new();
    for filename in entries {
        let item = parse_resp_filename(&filename)?;
        let key = ResponseGroupKey {
            obsname: item.obsname.clone(),
            beamnum: item.beamnum,
            anttype: item.anttype.clone(),
            rectype: item.rectype.clone(),
            az_min_bits: canonical_f64_bits(item.az_min_deg),
            az_nom_bits: canonical_f64_bits(item.az_nom_deg),
            az_max_bits: canonical_f64_bits(item.az_max_deg),
            el_min_bits: canonical_f64_bits(item.el_min_deg),
            el_nom_bits: canonical_f64_bits(item.el_nom_deg),
            el_max_bits: canonical_f64_bits(item.el_max_deg),
        };
        grouped.entry(key).or_default().push(item);
    }

    let mut table = Table::with_schema(antenna_responses_schema()?);
    attach_antenna_responses_keywords(&mut table);

    for (beam_id, (key, imgs)) in grouped.into_iter().enumerate() {
        let row = build_antenna_responses_row(beam_id, key, &imgs, &bands, start_time_s)?;
        table.add_row(row).map_err(VoltagePatternError::read)?;
    }

    let out_path = imdir.join("AntennaResponses");
    table
        .save(TableOptions::new(&out_path))
        .map_err(VoltagePatternError::read)?;
    Ok(table.row_count())
}

fn parse_band_ranges(
    bandnames: &[String],
    bandminfreq: &[String],
    bandmaxfreq: &[String],
) -> Result<Vec<(String, f64, f64)>, VoltagePatternError> {
    let mut bands = Vec::with_capacity(bandnames.len());
    for ((name, min_s), max_s) in bandnames
        .iter()
        .zip(bandminfreq.iter())
        .zip(bandmaxfreq.iter())
    {
        let min_hz = parse_freq_hz(min_s)?;
        let max_hz = parse_freq_hz(max_s)?;
        if !min_hz.is_finite() || !max_hz.is_finite() || min_hz < 0.0 || max_hz < min_hz {
            return Err(VoltagePatternError::read(format!(
                "band {name} has invalid frequency range ({min_hz}..{max_hz} Hz)"
            )));
        }
        bands.push((name.clone(), min_hz, max_hz));
    }
    Ok(bands)
}

fn collect_response_image_entries(imdir: &Path) -> Result<Vec<String>, VoltagePatternError> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(imdir).map_err(VoltagePatternError::read)? {
        let entry = entry.map_err(VoltagePatternError::read)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".im") {
            entries.push(name);
        }
    }
    entries.sort();
    if entries.is_empty() {
        return Err(VoltagePatternError::read(format!(
            "no response images found in {}",
            imdir.display()
        )));
    }
    Ok(entries)
}

fn build_antenna_responses_row(
    beam_id: usize,
    key: ResponseGroupKey,
    imgs: &[ParsedRespImage],
    bands: &[(String, f64, f64)],
    start_time_s: f64,
) -> Result<RecordValue, VoltagePatternError> {
    let mut matched: Vec<(&str, &ParsedRespImage)> = Vec::with_capacity(imgs.len());
    for img in imgs {
        let band = bands.iter().find(|(_, bmin, bmax)| {
            let tol = (bmax - bmin).abs().max(1.0) * 1e-9;
            let lo = *bmin - tol;
            let hi = *bmax + tol;
            img.freq_min_hz >= lo
                && img.freq_min_hz <= hi
                && img.freq_nom_hz >= lo
                && img.freq_nom_hz <= hi
                && img.freq_max_hz >= lo
                && img.freq_max_hz <= hi
        });
        let Some((bname, _, _)) = band else {
            return Err(VoltagePatternError::read(format!(
                "image {} has band definition inconsistent with available bands",
                img.filename
            )));
        };
        matched.push((bname.as_str(), img));
    }
    // CASA sorts subbands in each row by ascending nominal frequency.
    matched.sort_by(|(_, a), (_, b)| {
        a.freq_nom_hz
            .total_cmp(&b.freq_nom_hz)
            .then_with(|| a.filename.cmp(&b.filename))
    });

    let first = matched[0].1;
    let center_rad = [first.az_nom_deg.to_radians(), first.el_nom_deg.to_radians()];
    let vmin_rad = [first.az_min_deg.to_radians(), first.el_min_deg.to_radians()];
    let vmax_rad = [first.az_max_deg.to_radians(), first.el_max_deg.to_radians()];

    let n_sub = matched.len();
    let num_subbands = i32::try_from(n_sub).map_err(VoltagePatternError::read)?;
    let beam_id = i32::try_from(beam_id).map_err(VoltagePatternError::read)?;
    let band_names_vec: Vec<String> = matched.iter().map(|(n, _)| (*n).to_string()).collect();
    let sub_min: Vec<f64> = matched.iter().map(|(_, i)| i.freq_min_hz).collect();
    let sub_max: Vec<f64> = matched.iter().map(|(_, i)| i.freq_max_hz).collect();
    let fn_types: Vec<i32> = matched.iter().map(|(_, i)| i.func_type as i32).collect();
    let fn_names: Vec<String> = matched.iter().map(|(_, i)| i.filename.clone()).collect();
    let fn_chans = vec![0u32; n_sub];
    let nom_freqs: Vec<f64> = matched.iter().map(|(_, i)| i.freq_nom_hz).collect();
    let rot_offsets = vec![0.0f64; n_sub];

    Ok(RecordValue::new(vec![
        RecordField::new("ANTENNA_TYPE", ScalarValue::String(key.anttype).into()),
        RecordField::new(
            "BAND_NAME",
            ArrayValue::from_string_vec(band_names_vec).into(),
        ),
        RecordField::new("BEAM_ID", ScalarValue::Int32(beam_id).into()),
        RecordField::new("BEAM_NUMBER", ScalarValue::Int32(key.beamnum).into()),
        RecordField::new("CENTER", f64_vec_value(&center_rad)),
        RecordField::new(
            "CENTER_REF",
            ScalarValue::Int32(DirectionRef::AZEL.casacore_code()).into(),
        ),
        RecordField::new("FUNCTION_CHANNEL", u32_vec_value(&fn_chans)),
        RecordField::new(
            "FUNCTION_NAME",
            ArrayValue::from_string_vec(fn_names).into(),
        ),
        RecordField::new("FUNCTION_TYPE", i32_vec_value(&fn_types)),
        RecordField::new("NAME", ScalarValue::String(key.obsname).into()),
        RecordField::new("NOMINAL_FREQ", f64_vec_value(&nom_freqs)),
        RecordField::new("NUM_SUBBANDS", ScalarValue::Int32(num_subbands).into()),
        RecordField::new("RECEIVER_TYPE", ScalarValue::String(key.rectype).into()),
        RecordField::new("RESPONSE_ROTATION_OFFSET", f64_vec_value(&rot_offsets)),
        RecordField::new("START_TIME", ScalarValue::Float64(start_time_s).into()),
        RecordField::new("SUBBAND_MAX_FREQ", f64_vec_value(&sub_max)),
        RecordField::new("SUBBAND_MIN_FREQ", f64_vec_value(&sub_min)),
        RecordField::new("VALID_CENTER_MAX", f64_vec_value(&vmax_rad)),
        RecordField::new("VALID_CENTER_MIN", f64_vec_value(&vmin_rad)),
    ]))
}

/// Look up a matching response image path in `rows`.
#[allow(clippy::too_many_arguments)]
pub fn lookup_response_image<'a>(
    rows: &'a [AntennaResponseRow],
    telescope: &str,
    time_s: Option<f64>,
    freq_hz: Option<f64>,
    functype: Option<AntennaFunctionType>,
    anttype: &str,
    az_el_rad: Option<[f64; 2]>,
    rectype: &str,
    beamnumber: i32,
) -> Option<(&'a AntennaResponseRow, usize)> {
    if time_s.is_some_and(|t| !t.is_finite()) || freq_hz.is_some_and(|f| !f.is_finite()) {
        return None;
    }
    let mut best: Option<(&AntennaResponseRow, usize, f64)> = None;
    for row in rows {
        if !telescope.is_empty() && !row.name.eq_ignore_ascii_case(telescope) {
            continue;
        }
        if row.antenna_type != anttype || row.receiver_type != rectype {
            continue;
        }
        if row.beam_number != beamnumber {
            continue;
        }
        if !row_time_and_direction_match(row, time_s, az_el_rad) {
            continue;
        }
        let Some(sb) = first_matching_subband(row, freq_hz, functype) else {
            continue;
        };
        if best.is_none_or(|(_, _, prev_start)| row.start_time_s >= prev_start) {
            best = Some((row, sb, row.start_time_s));
        }
    }
    best.map(|(r, sb, _)| (r, sb))
}

pub(super) fn matching_antenna_types(
    rows: &[AntennaResponseRow],
    telescope: &str,
    time_s: Option<f64>,
    freq_hz: Option<f64>,
    az_el_rad: Option<[f64; 2]>,
) -> BTreeSet<String> {
    let mut types = BTreeSet::new();
    if time_s.is_some_and(|t| !t.is_finite()) || freq_hz.is_some_and(|f| !f.is_finite()) {
        return types;
    }
    for row in rows {
        if !row.name.eq_ignore_ascii_case(telescope) {
            continue;
        }
        if !row.receiver_type.is_empty() || row.beam_number != 0 {
            continue;
        }
        if !row_time_and_direction_match(row, time_s, az_el_rad) {
            continue;
        }
        if first_matching_subband(row, freq_hz, None).is_some() {
            types.insert(row.antenna_type.clone());
        }
    }
    types
}

fn row_time_and_direction_match(
    row: &AntennaResponseRow,
    time_s: Option<f64>,
    az_el_rad: Option<[f64; 2]>,
) -> bool {
    if !row.start_time_s.is_finite() {
        return false;
    }
    if let Some(t) = time_s
        && (!t.is_finite() || row.start_time_s > t)
    {
        return false;
    }
    if let Some([az, el]) = az_el_rad
        && !row_direction_within_bounds(row, az, el)
    {
        return false;
    }
    true
}

fn first_matching_subband(
    row: &AntennaResponseRow,
    freq_hz: Option<f64>,
    functype: Option<AntennaFunctionType>,
) -> Option<usize> {
    let match_freq = !(freq_hz == Some(0.0) && functype == Some(AntennaFunctionType::Internal));
    let declared = usize::try_from(row.num_subbands).unwrap_or(0);
    let n_sub = declared
        .min(row.subband_min_freq_hz.len())
        .min(row.subband_max_freq_hz.len())
        .min(row.function_type.len())
        .min(row.function_name.len());
    for sb in 0..n_sub {
        if let Some(target_ft) = functype
            && row.function_type[sb] != target_ft as i32
        {
            continue;
        }
        if match_freq && let Some(f) = freq_hz {
            let fmin = row.subband_min_freq_hz[sb];
            let fmax = row.subband_max_freq_hz[sb];
            if !fmin.is_finite() || !fmax.is_finite() || !(f >= fmin && f <= fmax) {
                continue;
            }
        }
        return Some(sb);
    }
    None
}

/// Resolve the default `AntennaResponses` path from casacore's `Observatories` catalog.
pub fn observatory_antenna_responses_path(telescope: &str) -> Option<PathBuf> {
    if telescope.trim().is_empty() {
        return None;
    }
    let runtime = MeasuresRuntime::open_discovered(Default::default()).ok()?;
    let catalog = runtime.observatories().ok()?;
    let entry = catalog.get(telescope)?;
    let rel = entry.antenna_responses.trim();
    if rel.is_empty() {
        return None;
    }
    let rel_path = Path::new(rel);
    if rel_path.is_absolute() {
        return rel_path.exists().then(|| rel_path.to_path_buf());
    }
    let candidate = runtime.root().join(rel_path);
    candidate.exists().then_some(candidate)
}

fn row_direction_within_bounds(row: &AntennaResponseRow, az: f64, el: f64) -> bool {
    let shift = if row.center_ref == DirectionRef::AZELSW.casacore_code()
        || row.center_ref == DirectionRef::AZELSWGEO.casacore_code()
    {
        std::f64::consts::PI
    } else {
        0.0
    };
    let min_rad = [
        row.valid_center_min_rad[0] + shift,
        row.valid_center_min_rad[1],
    ];
    let max_rad = [
        row.valid_center_max_rad[0] + shift,
        row.valid_center_max_rad[1],
    ];
    direction_within_bounds(az, el, min_rad, max_rad)
}

pub(super) fn direction_within_bounds(
    az: f64,
    el: f64,
    min_rad: [f64; 2],
    max_rad: [f64; 2],
) -> bool {
    if !az.is_finite()
        || !el.is_finite()
        || !min_rad[0].is_finite()
        || !min_rad[1].is_finite()
        || !max_rad[0].is_finite()
        || !max_rad[1].is_finite()
    {
        return false;
    }
    let tau = std::f64::consts::TAU;
    let full_az_tol = 1e-5_f64.to_radians();
    let mod_span = (max_rad[0] - min_rad[0]).rem_euclid(tau);
    // Recognize both raw [0, 2π] bounds and CASA MDirection-collapsed [0, 0] bounds
    // (AntennaResponses.cc:346 treats |az_max - az_min| < 1e-5 deg as full-azimuth).
    let all_az = (max_rad[0] - min_rad[0]).abs() >= tau - 1e-6
        || mod_span < full_az_tol
        || tau - mod_span < full_az_tol;
    let az_ok = if all_az {
        true
    } else {
        let mod_az = (az - min_rad[0]).rem_euclid(tau);
        mod_az <= mod_span + 1e-9 || tau - mod_az <= 1e-9
    };
    let el_ok = el >= min_rad[1] - 1e-9 && el <= max_rad[1] + 1e-9;
    az_ok && el_ok
}

fn parse_resp_filename(filename: &str) -> Result<ParsedRespImage, VoltagePatternError> {
    let stem = filename
        .strip_suffix(".im")
        .ok_or_else(|| VoltagePatternError::read(format!("expected .im file, got {filename}")))?;
    let parts: Vec<&str> = stem.split('_').collect();
    if parts.len() < 16 {
        return Err(VoltagePatternError::read(format!(
            "invalid AntennaResponses filename {filename}: expected at least 16 '_'-separated tokens"
        )));
    }
    if parts[0].is_empty() {
        return Err(VoltagePatternError::read(format!(
            "missing observatory name in {filename}"
        )));
    }
    let beamnum = parts[1]
        .parse::<i32>()
        .map_err(|_| VoltagePatternError::read(format!("bad beamnum in {filename}")))?;
    if beamnum < 0 {
        return Err(VoltagePatternError::read(format!(
            "negative beamnum {beamnum} in {filename}"
        )));
    }
    let n = parts.len();
    let func_type = AntennaFunctionType::parse(parts[n - 1])?;
    let frequnit = parts[13];
    let fmin = parse_f64_part(parts[10], filename)?;
    let fnom = parse_f64_part(parts[11], filename)?;
    let fmax = parse_f64_part(parts[12], filename)?;
    let hz_unit = Unit::new("Hz").expect("Hz");
    let to_hz = |v: f64| -> Result<f64, VoltagePatternError> {
        let hz = Quantity::new(v, frequnit)
            .and_then(|q| q.get_value_in(&hz_unit))
            .map_err(VoltagePatternError::read)?;
        if !hz.is_finite() || hz < 0.0 {
            return Err(VoltagePatternError::read(format!(
                "invalid frequency {v} {frequnit} in {filename}"
            )));
        }
        Ok(hz)
    };
    let freq_min_hz = to_hz(fmin)?;
    let freq_nom_hz = to_hz(fnom)?;
    let freq_max_hz = to_hz(fmax)?;
    if freq_min_hz > freq_max_hz {
        return Err(VoltagePatternError::read(format!(
            "freq_min > freq_max in {filename}"
        )));
    }
    Ok(ParsedRespImage {
        filename: filename.to_string(),
        obsname: parts[0].to_string(),
        beamnum,
        anttype: parts[2].to_string(),
        rectype: parts[3].to_string(),
        az_min_deg: parse_f64_part(parts[4], filename)?,
        az_nom_deg: parse_f64_part(parts[5], filename)?,
        az_max_deg: parse_f64_part(parts[6], filename)?,
        el_min_deg: parse_f64_part(parts[7], filename)?,
        el_nom_deg: parse_f64_part(parts[8], filename)?,
        el_max_deg: parse_f64_part(parts[9], filename)?,
        freq_min_hz,
        freq_nom_hz,
        freq_max_hz,
        func_type,
    })
}

fn parse_f64_part(s: &str, filename: &str) -> Result<f64, VoltagePatternError> {
    let value = s
        .parse::<f64>()
        .map_err(|_| VoltagePatternError::read(format!("invalid float {s:?} in {filename}")))?;
    if !value.is_finite() {
        return Err(VoltagePatternError::read(format!(
            "non-finite float {s:?} in {filename}"
        )));
    }
    Ok(value)
}

pub(super) fn parse_epoch_seconds(text: &str) -> Result<f64, VoltagePatternError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(VoltagePatternError::read("empty epoch string"));
    }
    let (refer, val) = match trimmed.split_once(char::is_whitespace) {
        Some((prefix, rest)) => match prefix.parse::<EpochRef>() {
            Ok(epoch_ref) => (Some(epoch_ref), rest.trim()),
            Err(_) => (None, trimmed),
        },
        None => (None, trimmed),
    };
    if val.is_empty() {
        return Err(VoltagePatternError::read(format!(
            "missing epoch value in {text:?}"
        )));
    }
    let normalized = val.replacen('-', "/", 2).replacen('-', "/", 1);
    let q = Quantity::read(val)
        .or_else(|_| Quantity::read(&normalized))
        .map_err(VoltagePatternError::read)?;
    let secs = if q.unit().name().is_empty() {
        q.value()
    } else {
        q.get_value_in(&Unit::new("s").expect("s"))
            .map_err(VoltagePatternError::read)?
    };
    if !secs.is_finite() {
        return Err(VoltagePatternError::read(format!(
            "non-finite epoch {text:?}"
        )));
    }
    if let Some(epoch_ref) = refer
        && epoch_ref != EpochRef::UTC
    {
        let epoch = MEpoch::from_mjd_seconds(secs, epoch_ref);
        let frame = match MeasuresRuntime::open_discovered(Default::default()) {
            Ok(runtime) => {
                let provider: Arc<dyn MeasuresProvider> = Arc::new(runtime);
                MeasFrame::new().with_measures(provider)
            }
            Err(_) => MeasFrame::new(),
        };
        if let Ok(utc) = epoch.convert_to(EpochRef::UTC, &frame) {
            let v = utc.value();
            return Ok(v.day() * 86_400.0 + v.frac() * 86_400.0);
        }
    }
    Ok(secs)
}

pub(super) fn parse_freq_measure(text: &str) -> Result<(f64, FrequencyRef), VoltagePatternError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(VoltagePatternError::read("empty frequency string"));
    }
    let (refer, val) = match trimmed.split_once(char::is_whitespace) {
        Some((prefix, rest)) => match prefix.parse::<FrequencyRef>() {
            Ok(freq_ref) => (freq_ref, rest.trim()),
            Err(_) => (FrequencyRef::TOPO, trimmed),
        },
        None => (FrequencyRef::TOPO, trimmed),
    };
    if val.is_empty() {
        return Err(VoltagePatternError::read(format!(
            "missing frequency value in {text:?}"
        )));
    }
    let q = Quantity::read(val).map_err(VoltagePatternError::read)?;
    let hz = if q.unit().name().is_empty() {
        q.value()
    } else {
        q.get_value_in(&Unit::new("Hz").expect("Hz"))
            .map_err(VoltagePatternError::read)?
    };
    if !hz.is_finite() {
        return Err(VoltagePatternError::read(format!(
            "non-finite frequency {text:?}"
        )));
    }
    Ok((hz, refer))
}

pub(super) fn parse_freq_hz(text: &str) -> Result<f64, VoltagePatternError> {
    parse_freq_measure(text).map(|(hz, _)| hz)
}

pub(super) fn parse_direction(
    text: &str,
    default_ref: DirectionRef,
) -> Result<MDirection, VoltagePatternError> {
    let tokens: Vec<&str> = text.split_ascii_whitespace().collect();
    let (refer, lon_s, lat_s) = match tokens.as_slice() {
        [lon, lat] => (default_ref, *lon, *lat),
        [ref_str, lon, lat] => {
            let refer = ref_str.parse::<DirectionRef>().map_err(|_| {
                VoltagePatternError::read(format!(
                    "unknown direction reference {ref_str:?} in {text:?}"
                ))
            })?;
            (refer, *lon, *lat)
        }
        _ => {
            return Err(VoltagePatternError::read(format!(
                "invalid direction string {text:?}"
            )));
        }
    };
    let rad = Unit::new("rad").expect("rad");
    let lon = Quantity::read(lon_s)
        .map_err(VoltagePatternError::read)?
        .get_value_in(&rad)
        .map_err(VoltagePatternError::read)?;
    let lat = Quantity::read(lat_s)
        .map_err(VoltagePatternError::read)?
        .get_value_in(&rad)
        .map_err(VoltagePatternError::read)?;
    if !lon.is_finite() || !lat.is_finite() {
        return Err(VoltagePatternError::read(format!(
            "non-finite direction {text:?}"
        )));
    }
    Ok(MDirection::from_angles(lon, lat, refer))
}

pub(super) fn resolve_obs_azel_rad(
    dir: &MDirection,
    telescope: &str,
    time_s: Option<f64>,
) -> Result<[f64; 2], VoltagePatternError> {
    match dir.refer() {
        DirectionRef::AZEL | DirectionRef::AZELGEO => {
            let (az, el) = dir.as_angles();
            Ok([az, el])
        }
        DirectionRef::AZELSW | DirectionRef::AZELSWGEO => {
            let azel = dir
                .convert_to(DirectionRef::AZEL, &MeasFrame::new())
                .map_err(VoltagePatternError::read)?;
            let (az, el) = azel.as_angles();
            Ok([az, el])
        }
        _ => {
            let runtime = MeasuresRuntime::open_discovered(Default::default()).map_err(|e| {
                VoltagePatternError::read(format!(
                    "cannot convert {} obsdirection to AZEL without measures data: {e}",
                    dir.refer()
                ))
            })?;
            let pos = MPosition::casa_observatory(telescope, &runtime).ok_or_else(|| {
                VoltagePatternError::read(format!(
                    "unknown observatory {telescope:?} for {} to AZEL conversion",
                    dir.refer()
                ))
            })?;
            let provider: Arc<dyn MeasuresProvider> = Arc::new(runtime);
            let epoch = MEpoch::from_mjd_seconds(time_s.unwrap_or(0.0), EpochRef::UTC);
            let frame = MeasFrame::new()
                .with_position(pos)
                .with_epoch(epoch)
                .with_measures(provider);
            let azel = dir
                .convert_to(DirectionRef::AZEL, &frame)
                .map_err(VoltagePatternError::read)?;
            let (az, el) = azel.as_angles();
            Ok([az, el])
        }
    }
}

pub(super) fn resolve_obs_topo_freq_hz(
    hz: f64,
    refer: FrequencyRef,
    telescope: &str,
    time_s: Option<f64>,
    dir: Option<&MDirection>,
) -> f64 {
    if matches!(
        refer,
        FrequencyRef::TOPO | FrequencyRef::REST | FrequencyRef::Undefined
    ) {
        return hz;
    }
    let Ok(runtime) = MeasuresRuntime::open_discovered(Default::default()) else {
        return hz;
    };
    let Some(pos) = MPosition::casa_observatory(telescope, &runtime) else {
        return hz;
    };
    let provider: Arc<dyn MeasuresProvider> = Arc::new(runtime);
    let epoch = MEpoch::from_mjd_seconds(time_s.unwrap_or(0.0), EpochRef::UTC);
    let direction = dir.cloned().unwrap_or_else(|| {
        MDirection::from_angles(0.0, std::f64::consts::FRAC_PI_2, DirectionRef::AZEL)
    });
    let frame = MeasFrame::new()
        .with_position(pos)
        .with_epoch(epoch)
        .with_direction(direction)
        .with_measures(provider);
    MFrequency::new(hz, refer)
        .convert_to(FrequencyRef::TOPO, &frame)
        .map_or(hz, |f| f.hz())
}

fn antenna_responses_schema() -> Result<TableSchema, VoltagePatternError> {
    let cols = vec![
        ColumnSchema::scalar("BEAM_ID", PrimitiveType::Int32),
        ColumnSchema::scalar("NAME", PrimitiveType::String),
        ColumnSchema::scalar("BEAM_NUMBER", PrimitiveType::Int32),
        ColumnSchema::scalar("START_TIME", PrimitiveType::Float64),
        ColumnSchema::scalar("ANTENNA_TYPE", PrimitiveType::String),
        ColumnSchema::scalar("RECEIVER_TYPE", PrimitiveType::String),
        ColumnSchema::scalar("NUM_SUBBANDS", PrimitiveType::Int32),
        ColumnSchema::array_variable("BAND_NAME", PrimitiveType::String, Some(1)),
        ColumnSchema::array_variable("SUBBAND_MIN_FREQ", PrimitiveType::Float64, Some(1)),
        ColumnSchema::array_variable("SUBBAND_MAX_FREQ", PrimitiveType::Float64, Some(1)),
        ColumnSchema::array_fixed("CENTER", PrimitiveType::Float64, vec![2]),
        ColumnSchema::scalar("CENTER_REF", PrimitiveType::Int32),
        ColumnSchema::array_fixed("VALID_CENTER_MIN", PrimitiveType::Float64, vec![2]),
        ColumnSchema::array_fixed("VALID_CENTER_MAX", PrimitiveType::Float64, vec![2]),
        ColumnSchema::array_variable("FUNCTION_TYPE", PrimitiveType::Int32, Some(1)),
        ColumnSchema::array_variable("FUNCTION_NAME", PrimitiveType::String, Some(1)),
        ColumnSchema::array_variable("FUNCTION_CHANNEL", PrimitiveType::UInt32, Some(1)),
        ColumnSchema::array_variable("NOMINAL_FREQ", PrimitiveType::Float64, Some(1)),
        ColumnSchema::array_variable("RESPONSE_ROTATION_OFFSET", PrimitiveType::Float64, Some(1)),
    ];
    TableSchema::new(cols).map_err(VoltagePatternError::read)
}

fn attach_antenna_responses_keywords(table: &mut Table) {
    let unit_rec = |u: &str| {
        RecordValue::new(vec![RecordField::new(
            "QuantumUnits",
            ArrayValue::from_string_vec(vec![u.to_string()]).into(),
        )])
    };
    let mut start_kw = unit_rec("s");
    start_kw.upsert(
        "MEASINFO",
        RecordValue::new(vec![
            RecordField::new("Ref", ScalarValue::String("UTC".into()).into()),
            RecordField::new("type", ScalarValue::String("epoch".into()).into()),
        ])
        .into(),
    );
    table.set_column_keywords("START_TIME", start_kw);
    table.set_column_keywords("SUBBAND_MIN_FREQ", unit_rec("Hz"));
    table.set_column_keywords("SUBBAND_MAX_FREQ", unit_rec("Hz"));
    table.set_column_keywords("NOMINAL_FREQ", unit_rec("Hz"));
    table.set_column_keywords("RESPONSE_ROTATION_OFFSET", unit_rec("deg"));

    for col in ["CENTER", "VALID_CENTER_MIN", "VALID_CENTER_MAX"] {
        let mut kw = RecordValue::new(vec![RecordField::new(
            "QuantumUnits",
            ArrayValue::from_string_vec(vec!["rad".into(), "rad".into()]).into(),
        )]);
        kw.upsert(
            "MEASINFO",
            RecordValue::new(vec![
                RecordField::new("VarRefCol", ScalarValue::String("CENTER_REF".into()).into()),
                RecordField::new("type", ScalarValue::String("direction".into()).into()),
            ])
            .into(),
        );
        table.set_column_keywords(col, kw);
    }
}

fn column_unit_scale(
    table: &Table,
    col: &str,
    index: usize,
    default_unit: &str,
    target_unit: &str,
) -> Result<f64, VoltagePatternError> {
    let saved = table
        .column_keywords(col)
        .and_then(|kw| kw.get("QuantumUnits"))
        .and_then(|val| match val {
            Value::Scalar(ScalarValue::String(u)) => Some(u.as_str()),
            Value::Array(ArrayValue::String(arr)) => arr
                .iter()
                .nth(index)
                .or_else(|| arr.iter().next())
                .map(String::as_str),
            _ => None,
        })
        .unwrap_or(default_unit)
        .trim();
    if saved.is_empty() || saved == target_unit {
        return Ok(1.0);
    }
    Quantity::new(1.0, saved)
        .and_then(|q| q.get_value_in(&Unit::new(target_unit)?))
        .map_err(VoltagePatternError::read)
}

fn scale_vec(mut values: Vec<f64>, factor: f64) -> Vec<f64> {
    if factor != 1.0 {
        for v in &mut values {
            *v *= factor;
        }
    }
    values
}

fn read_direction_pair(
    table: &Table,
    row: usize,
    col: &str,
    scale: [f64; 2],
) -> Result<[f64; 2], VoltagePatternError> {
    let vals = read_f64_vec(table, row, col)?;
    if vals.len() != 2 {
        return Err(VoltagePatternError::read(format!(
            "{col} expected 2 direction components in row {row}, got {}",
            vals.len()
        )));
    }
    Ok([vals[0] * scale[0], vals[1] * scale[1]])
}

fn f64_vec_value(vals: &[f64]) -> Value {
    Value::Array(ArrayValue::Float64(
        ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).expect("1D f64 vec"),
    ))
}

fn i32_vec_value(vals: &[i32]) -> Value {
    Value::Array(ArrayValue::Int32(
        ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).expect("1D i32 vec"),
    ))
}

fn u32_vec_value(vals: &[u32]) -> Value {
    Value::Array(ArrayValue::UInt32(
        ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).expect("1D u32 vec"),
    ))
}

fn read_i32_scalar(table: &Table, row: usize, col: &str) -> Result<i32, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.scalar())
        .map_err(VoltagePatternError::read)?
    {
        ScalarValue::Int32(v) => Ok(*v),
        ScalarValue::UInt32(v) => i32::try_from(*v).map_err(VoltagePatternError::read),
        ScalarValue::Int64(v) => i32::try_from(*v).map_err(VoltagePatternError::read),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected Int32, got {:?}",
            other.primitive_type()
        ))),
    }
}

fn read_f64_scalar(table: &Table, row: usize, col: &str) -> Result<f64, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.scalar())
        .map_err(VoltagePatternError::read)?
    {
        ScalarValue::Float64(v) => Ok(*v),
        ScalarValue::Float32(v) => Ok(f64::from(*v)),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected Float64, got {:?}",
            other.primitive_type()
        ))),
    }
}

fn read_string_scalar(table: &Table, row: usize, col: &str) -> Result<String, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.scalar())
        .map_err(VoltagePatternError::read)?
    {
        ScalarValue::String(s) => Ok(s.clone()),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected String, got {:?}",
            other.primitive_type()
        ))),
    }
}

fn read_string_vec(
    table: &Table,
    row: usize,
    col: &str,
) -> Result<Vec<String>, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.array())
        .map_err(VoltagePatternError::read)?
    {
        ArrayValue::String(a) => Ok(a.iter().cloned().collect()),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected String array, got {:?}",
            other.primitive_type()
        ))),
    }
}

fn read_f64_vec(table: &Table, row: usize, col: &str) -> Result<Vec<f64>, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.array())
        .map_err(VoltagePatternError::read)?
    {
        ArrayValue::Float64(a) => Ok(a.iter().copied().collect()),
        ArrayValue::Float32(a) => Ok(a.iter().copied().map(f64::from).collect()),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected Float64 array, got {:?}",
            other.primitive_type()
        ))),
    }
}

fn read_i32_vec(table: &Table, row: usize, col: &str) -> Result<Vec<i32>, VoltagePatternError> {
    match table
        .cell_accessor(row, col)
        .and_then(|c| c.array())
        .map_err(VoltagePatternError::read)?
    {
        ArrayValue::Int32(a) => Ok(a.iter().copied().collect()),
        ArrayValue::UInt32(a) => a
            .iter()
            .map(|&v| i32::try_from(v).map_err(VoltagePatternError::read))
            .collect(),
        ArrayValue::Int64(a) => a
            .iter()
            .map(|&v| i32::try_from(v).map_err(VoltagePatternError::read))
            .collect(),
        other => Err(VoltagePatternError::read(format!(
            "{col} expected Int32 array, got {:?}",
            other.primitive_type()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
    use ndarray::ArrayD;

    #[test]
    fn read_antenna_responses_accepts_uint32_function_channel_and_converts_quantum_units() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("AntennaResponses-ALMA");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("BEAM_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("BEAM_NUMBER", PrimitiveType::Int32),
            ColumnSchema::scalar("START_TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("ANTENNA_TYPE", PrimitiveType::String),
            ColumnSchema::scalar("RECEIVER_TYPE", PrimitiveType::String),
            ColumnSchema::scalar("NUM_SUBBANDS", PrimitiveType::Int32),
            ColumnSchema::array_fixed("BAND_NAME", PrimitiveType::String, vec![1]),
            ColumnSchema::array_fixed("SUBBAND_MIN_FREQ", PrimitiveType::Float64, vec![1]),
            ColumnSchema::array_fixed("SUBBAND_MAX_FREQ", PrimitiveType::Float64, vec![1]),
            ColumnSchema::array_fixed("CENTER", PrimitiveType::Float64, vec![2]),
            ColumnSchema::scalar("CENTER_REF", PrimitiveType::Int32),
            ColumnSchema::array_fixed("VALID_CENTER_MIN", PrimitiveType::Float64, vec![2]),
            ColumnSchema::array_fixed("VALID_CENTER_MAX", PrimitiveType::Float64, vec![2]),
            ColumnSchema::array_fixed("FUNCTION_TYPE", PrimitiveType::Int32, vec![1]),
            ColumnSchema::array_fixed("FUNCTION_NAME", PrimitiveType::String, vec![1]),
            ColumnSchema::array_fixed("FUNCTION_CHANNEL", PrimitiveType::UInt32, vec![1]),
            ColumnSchema::array_fixed("NOMINAL_FREQ", PrimitiveType::Float64, vec![1]),
            ColumnSchema::array_fixed("RESPONSE_ROTATION_OFFSET", PrimitiveType::Float64, vec![1]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let unit_kw = |u: &[&str]| {
            RecordValue::new(vec![RecordField::new(
                "QuantumUnits",
                ArrayValue::from_string_vec(u.iter().map(|s| (*s).to_string()).collect()).into(),
            )])
        };
        table.set_column_keywords("START_TIME", unit_kw(&["d"]));
        table.set_column_keywords("SUBBAND_MIN_FREQ", unit_kw(&["GHz"]));
        table.set_column_keywords("SUBBAND_MAX_FREQ", unit_kw(&["GHz"]));
        table.set_column_keywords("NOMINAL_FREQ", unit_kw(&["GHz"]));
        table.set_column_keywords("RESPONSE_ROTATION_OFFSET", unit_kw(&["rad"]));
        table.set_column_keywords("CENTER", unit_kw(&["deg", "deg"]));
        table.set_column_keywords("VALID_CENTER_MIN", unit_kw(&["deg", "deg"]));
        table.set_column_keywords("VALID_CENTER_MAX", unit_kw(&["deg", "deg"]));
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("BEAM_ID", ScalarValue::Int32(0).into()),
                RecordField::new("NAME", ScalarValue::String("ALMA".into()).into()),
                RecordField::new("BEAM_NUMBER", ScalarValue::Int32(0).into()),
                RecordField::new("START_TIME", ScalarValue::Float64(1.0).into()),
                RecordField::new("ANTENNA_TYPE", ScalarValue::String("DA".into()).into()),
                RecordField::new("RECEIVER_TYPE", ScalarValue::String("".into()).into()),
                RecordField::new("NUM_SUBBANDS", ScalarValue::Int32(1).into()),
                RecordField::new(
                    "BAND_NAME",
                    Value::Array(ArrayValue::from_string_vec(vec!["b1".into()])),
                ),
                RecordField::new("SUBBAND_MIN_FREQ", f64_vec_value(&[84.0])),
                RecordField::new("SUBBAND_MAX_FREQ", f64_vec_value(&[92.0])),
                RecordField::new("CENTER", f64_vec_value(&[0.0, 90.0])),
                RecordField::new(
                    "CENTER_REF",
                    ScalarValue::Int32(DirectionRef::AZEL.casacore_code()).into(),
                ),
                RecordField::new("VALID_CENTER_MIN", f64_vec_value(&[0.0, 0.0])),
                RecordField::new("VALID_CENTER_MAX", f64_vec_value(&[360.0, 90.0])),
                RecordField::new("FUNCTION_TYPE", i32_vec_value(&[2])),
                RecordField::new(
                    "FUNCTION_NAME",
                    Value::Array(ArrayValue::from_string_vec(vec!["f.im".into()])),
                ),
                RecordField::new(
                    "FUNCTION_CHANNEL",
                    Value::Array(ArrayValue::UInt32(
                        ArrayD::from_shape_vec(vec![1], vec![0u32]).unwrap(),
                    )),
                ),
                RecordField::new("NOMINAL_FREQ", f64_vec_value(&[85.0])),
                RecordField::new(
                    "RESPONSE_ROTATION_OFFSET",
                    f64_vec_value(&[std::f64::consts::FRAC_PI_2]),
                ),
            ]))
            .unwrap();
        table.save(TableOptions::new(&path)).unwrap();

        let rows = read_antenna_responses(&path).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].function_channel, vec![0]);
        assert!((rows[0].start_time_s - 86_400.0).abs() < 1e-6);
        assert!((rows[0].subband_min_freq_hz[0] - 84e9).abs() < 1.0);
        assert!((rows[0].subband_max_freq_hz[0] - 92e9).abs() < 1.0);
        assert!((rows[0].nominal_freq_hz[0] - 85e9).abs() < 1.0);
        assert!((rows[0].center_rad[1] - std::f64::consts::FRAC_PI_2).abs() < 1e-12);
        assert!((rows[0].response_rotation_offset_deg[0] - 90.0).abs() < 1e-12);
    }
}
