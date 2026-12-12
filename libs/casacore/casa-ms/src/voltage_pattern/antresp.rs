// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read and create casacore `AntennaResponses` tables (`createantresp`, `getrespimagename`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch};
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
    /// Unspecified / unknown.
    Na = 0,
    /// Complex aperture illumination pattern (`AIF`).
    Aif = 1,
    /// Complex electric field pattern (`EFP`).
    Efp = 2,
    /// Real voltage pattern (`VP`).
    Vp = 3,
    /// Internal analytic model (`INTERNAL`).
    Internal = 5,
}

impl AntennaFunctionType {
    /// Parse an `AntennaResponses` image suffix (`VP`, `AIF`, `EFP`, `INTERNAL`).
    pub fn parse(text: &str) -> Result<Self, VoltagePatternError> {
        match text.trim().to_ascii_uppercase().as_str() {
            "AIF" => Ok(Self::Aif),
            "EFP" => Ok(Self::Efp),
            "VP" => Ok(Self::Vp),
            "INTERNAL" => Ok(Self::Internal),
            other => Err(VoltagePatternError::read(format!(
                "unknown AntennaResponses function type {other:?}"
            ))),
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

/// Read all rows from a casacore `AntennaResponses` table at `path`.
///
/// # Errors
/// Returns an error if the table cannot be opened or required columns are malformed.
pub fn read_antenna_responses(path: &Path) -> Result<Vec<AntennaResponseRow>, VoltagePatternError> {
    let table = Table::open(TableOptions::new(path)).map_err(VoltagePatternError::read)?;
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut rows = Vec::with_capacity(table.row_count());
    for r in 0..table.row_count() {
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
        let subband_min_freq_hz = read_f64_vec(&table, r, "SUBBAND_MIN_FREQ")?;
        let subband_max_freq_hz = read_f64_vec(&table, r, "SUBBAND_MAX_FREQ")?;
        let function_type = read_i32_vec(&table, r, "FUNCTION_TYPE")?;
        let function_channel = read_i32_vec(&table, r, "FUNCTION_CHANNEL")?;
        let nominal_freq_hz = read_f64_vec(&table, r, "NOMINAL_FREQ")?;
        let response_rotation_offset_deg = read_f64_vec(&table, r, "RESPONSE_ROTATION_OFFSET")?;
        let center = read_f64_vec(&table, r, "CENTER")?;
        let vmin = read_f64_vec(&table, r, "VALID_CENTER_MIN")?;
        let vmax = read_f64_vec(&table, r, "VALID_CENTER_MAX")?;
        rows.push(AntennaResponseRow {
            beam_id: read_i32_scalar(&table, r, "BEAM_ID")?,
            name: read_string_scalar(&table, r, "NAME")?,
            beam_number: read_i32_scalar(&table, r, "BEAM_NUMBER")?,
            start_time_s: read_f64_scalar(&table, r, "START_TIME")?,
            antenna_type: read_string_scalar(&table, r, "ANTENNA_TYPE")?,
            receiver_type: read_string_scalar(&table, r, "RECEIVER_TYPE")?,
            num_subbands: read_i32_scalar(&table, r, "NUM_SUBBANDS")?,
            band_name,
            subband_min_freq_hz,
            subband_max_freq_hz,
            center_rad: [
                center.first().copied().unwrap_or(0.0),
                center.get(1).copied().unwrap_or(0.0),
            ],
            center_ref: read_i32_scalar(&table, r, "CENTER_REF")?,
            valid_center_min_rad: [
                vmin.first().copied().unwrap_or(0.0),
                vmin.get(1).copied().unwrap_or(0.0),
            ],
            valid_center_max_rad: [
                vmax.first().copied().unwrap_or(0.0),
                vmax.get(1).copied().unwrap_or(0.0),
            ],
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
    let mut bands = Vec::with_capacity(bandnames.len());
    for ((name, min_s), max_s) in bandnames
        .iter()
        .zip(bandminfreq.iter())
        .zip(bandmaxfreq.iter())
    {
        let min_hz = parse_freq_hz(min_s)?;
        let max_hz = parse_freq_hz(max_s)?;
        if max_hz < min_hz {
            return Err(VoltagePatternError::read(format!(
                "band {name} has max frequency < min frequency"
            )));
        }
        bands.push((name.clone(), min_hz, max_hz));
    }

    let mut entries: Vec<String> = std::fs::read_dir(imdir)
        .map_err(VoltagePatternError::read)?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.ends_with(".im").then_some(name)
        })
        .collect();
    entries.sort();
    if entries.is_empty() {
        return Err(VoltagePatternError::read(format!(
            "no response images found in {}",
            imdir.display()
        )));
    }

    let mut parsed = Vec::with_capacity(entries.len());
    for filename in entries {
        parsed.push(parse_resp_filename(&filename)?);
    }

    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct GroupKey {
        obsname: String,
        beamnum: i32,
        anttype: String,
        rectype: String,
    }

    let mut grouped: BTreeMap<GroupKey, Vec<ParsedRespImage>> = BTreeMap::new();
    for item in parsed {
        let key = GroupKey {
            obsname: item.obsname.clone(),
            beamnum: item.beamnum,
            anttype: item.anttype.clone(),
            rectype: item.rectype.clone(),
        };
        grouped.entry(key).or_default().push(item);
    }

    let mut table = Table::with_schema(antenna_responses_schema()?);
    attach_antenna_responses_keywords(&mut table);

    let num_subbands = i32::try_from(bands.len()).map_err(VoltagePatternError::read)?;
    for (beam_id, (key, imgs)) in grouped.into_iter().enumerate() {
        let mut band_matched: Vec<&ParsedRespImage> = Vec::with_capacity(bands.len());
        for (bname, bmin, bmax) in &bands {
            let tol = (bmax - bmin).abs().max(1.0) * 1e-6;
            let matched = imgs.iter().find(|img| {
                (img.freq_min_hz - *bmin).abs() <= tol && (img.freq_max_hz - *bmax).abs() <= tol
            });
            let Some(img) = matched else {
                return Err(VoltagePatternError::read(format!(
                    "no image matching band {bname} ({bmin}..{bmax} Hz) for {} {}",
                    key.obsname, key.anttype
                )));
            };
            band_matched.push(img);
        }

        let first = band_matched[0];
        let center_rad = [first.az_nom_deg.to_radians(), first.el_nom_deg.to_radians()];
        let vmin_rad = [first.az_min_deg.to_radians(), first.el_min_deg.to_radians()];
        let vmax_rad = [first.az_max_deg.to_radians(), first.el_max_deg.to_radians()];

        let band_names_vec: Vec<String> = bands.iter().map(|(n, _, _)| n.clone()).collect();
        let sub_min: Vec<f64> = band_matched.iter().map(|i| i.freq_min_hz).collect();
        let sub_max: Vec<f64> = band_matched.iter().map(|i| i.freq_max_hz).collect();
        let fn_types: Vec<i32> = band_matched.iter().map(|i| i.func_type as i32).collect();
        let fn_names: Vec<String> = band_matched.iter().map(|i| i.filename.clone()).collect();
        let fn_chans = vec![0i32; bands.len()];
        let nom_freqs: Vec<f64> = band_matched.iter().map(|i| i.freq_nom_hz).collect();
        let rot_offsets = vec![0.0f64; bands.len()];

        let row = RecordValue::new(vec![
            RecordField::new("ANTENNA_TYPE", ScalarValue::String(key.anttype).into()),
            RecordField::new(
                "BAND_NAME",
                ArrayValue::from_string_vec(band_names_vec).into(),
            ),
            RecordField::new("BEAM_ID", ScalarValue::Int32(beam_id as i32).into()),
            RecordField::new("BEAM_NUMBER", ScalarValue::Int32(key.beamnum).into()),
            RecordField::new("CENTER", f64_vec_value(&center_rad)),
            RecordField::new(
                "CENTER_REF",
                ScalarValue::Int32(DirectionRef::AZEL.casacore_code()).into(),
            ),
            RecordField::new("FUNCTION_CHANNEL", i32_vec_value(&fn_chans)),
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
        ]);
        table.add_row(row).map_err(VoltagePatternError::read)?;
    }

    let out_path = imdir.join("AntennaResponses");
    table
        .save(TableOptions::new(&out_path))
        .map_err(VoltagePatternError::read)?;
    Ok(table.row_count())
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
    let mut best: Option<(&AntennaResponseRow, usize, f64)> = None;
    for row in rows {
        if !telescope.is_empty() && !row.name.eq_ignore_ascii_case(telescope) {
            continue;
        }
        if !row.antenna_type.is_empty() && !anttype.is_empty() && row.antenna_type != anttype {
            continue;
        }
        if !row.antenna_type.is_empty() && anttype.is_empty() {
            continue;
        }
        if !rectype.is_empty() && !row.receiver_type.is_empty() && row.receiver_type != rectype {
            continue;
        }
        if row.beam_number != beamnumber {
            continue;
        }
        if let Some(t) = time_s
            && row.start_time_s > t
        {
            continue;
        }
        if let Some([az, el]) = az_el_rad
            && !direction_within_bounds(az, el, row.valid_center_min_rad, row.valid_center_max_rad)
        {
            continue;
        }
        for (sb, ((&fmin, &fmax), &ft)) in row
            .subband_min_freq_hz
            .iter()
            .zip(row.subband_max_freq_hz.iter())
            .zip(row.function_type.iter())
            .enumerate()
        {
            if let Some(target_ft) = functype
                && ft != target_ft as i32
            {
                continue;
            }
            if let Some(f) = freq_hz
                && (f < fmin || f > fmax)
            {
                continue;
            }
            let replace = match best {
                None => true,
                Some((_, _, prev_start)) => row.start_time_s >= prev_start,
            };
            if replace {
                best = Some((row, sb, row.start_time_s));
            }
        }
    }
    best.map(|(r, sb, _)| (r, sb))
}

/// Resolve the default `AntennaResponses` path from casacore's `Observatories` catalog.
pub fn observatory_antenna_responses_path(telescope: &str) -> Option<PathBuf> {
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

fn direction_within_bounds(az: f64, el: f64, min_rad: [f64; 2], max_rad: [f64; 2]) -> bool {
    let tau = std::f64::consts::TAU;
    let wrap = |a: f64| a.rem_euclid(tau);
    let az_w = wrap(az);
    let az_min = wrap(min_rad[0]);
    let az_max = wrap(max_rad[0]);
    let az_ok = if (max_rad[0] - min_rad[0]).abs() >= tau - 1e-6 {
        true
    } else if az_min <= az_max {
        az_w >= az_min - 1e-9 && az_w <= az_max + 1e-9
    } else {
        az_w >= az_min - 1e-9 || az_w <= az_max + 1e-9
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
            "invalid AntennaResponses filename {filename}: expected 16 '_'-separated tokens"
        )));
    }
    let n = parts.len();
    let func_type = AntennaFunctionType::parse(parts[n - 1])?;
    let frequnit = parts[n - 3];
    let fmin = parse_f64_part(parts[n - 6], filename)?;
    let fnom = parse_f64_part(parts[n - 5], filename)?;
    let fmax = parse_f64_part(parts[n - 4], filename)?;
    let hz_unit = Unit::new("Hz").expect("Hz");
    let to_hz = |v: f64| -> Result<f64, VoltagePatternError> {
        Quantity::new(v, frequnit)
            .and_then(|q| q.get_value_in(&hz_unit))
            .map_err(VoltagePatternError::read)
    };
    Ok(ParsedRespImage {
        filename: filename.to_string(),
        obsname: parts[0].to_string(),
        beamnum: parts[1]
            .parse::<i32>()
            .map_err(|_| VoltagePatternError::read(format!("bad beamnum in {filename}")))?,
        anttype: parts[2].to_string(),
        rectype: parts[3].to_string(),
        az_min_deg: parse_f64_part(parts[4], filename)?,
        az_nom_deg: parse_f64_part(parts[5], filename)?,
        az_max_deg: parse_f64_part(parts[6], filename)?,
        el_min_deg: parse_f64_part(parts[7], filename)?,
        el_nom_deg: parse_f64_part(parts[8], filename)?,
        el_max_deg: parse_f64_part(parts[9], filename)?,
        freq_min_hz: to_hz(fmin)?,
        freq_nom_hz: to_hz(fnom)?,
        freq_max_hz: to_hz(fmax)?,
        func_type,
    })
}

fn parse_f64_part(s: &str, filename: &str) -> Result<f64, VoltagePatternError> {
    s.parse::<f64>()
        .map_err(|_| VoltagePatternError::read(format!("invalid float {s:?} in {filename}")))
}

pub(super) fn parse_epoch_seconds(text: &str) -> Result<f64, VoltagePatternError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(0.0);
    }
    let normalized = trimmed.replacen('-', "/", 2).replacen('-', "/", 1);
    let q = Quantity::read(trimmed)
        .or_else(|_| Quantity::read(&normalized))
        .map_err(VoltagePatternError::read)?;
    if q.unit().name().is_empty() {
        return Ok(q.value());
    }
    q.get_value_in(&Unit::new("s").expect("s"))
        .map_err(VoltagePatternError::read)
}

pub(super) fn parse_freq_hz(text: &str) -> Result<f64, VoltagePatternError> {
    let trimmed = text.trim();
    let val = match trimmed.split_once(' ') {
        Some((prefix, rest))
            if prefix.parse::<DirectionRef>().is_ok()
                || matches!(
                    prefix.to_ascii_uppercase().as_str(),
                    "TOPO" | "LSRK" | "LSRD" | "BARY" | "REST"
                ) =>
        {
            rest.trim()
        }
        _ => trimmed,
    };
    let q = Quantity::read(val).map_err(VoltagePatternError::read)?;
    if q.unit().name().is_empty() {
        return Ok(q.value());
    }
    q.get_value_in(&Unit::new("Hz").expect("Hz"))
        .map_err(VoltagePatternError::read)
}

pub(super) fn parse_direction_azel_rad(text: &str) -> Result<[f64; 2], VoltagePatternError> {
    let tokens: Vec<&str> = text.split_ascii_whitespace().collect();
    let (lon_s, lat_s) = match tokens.as_slice() {
        [lon, lat] => (*lon, *lat),
        [_ref_str, lon, lat] => (*lon, *lat),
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
    let _ = (
        MEpoch::from_mjd_seconds(0.0, EpochRef::UTC),
        MDirection::from_angles(lon, lat, DirectionRef::AZEL),
    );
    Ok([lon, lat])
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
        ColumnSchema::array_variable("FUNCTION_CHANNEL", PrimitiveType::Int32, Some(1)),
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
    fn read_antenna_responses_accepts_uint32_function_channel() {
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
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("BEAM_ID", ScalarValue::Int32(0).into()),
                RecordField::new("NAME", ScalarValue::String("ALMA".into()).into()),
                RecordField::new("BEAM_NUMBER", ScalarValue::Int32(0).into()),
                RecordField::new("START_TIME", ScalarValue::Float64(0.0).into()),
                RecordField::new("ANTENNA_TYPE", ScalarValue::String("DA".into()).into()),
                RecordField::new("RECEIVER_TYPE", ScalarValue::String("".into()).into()),
                RecordField::new("NUM_SUBBANDS", ScalarValue::Int32(1).into()),
                RecordField::new(
                    "BAND_NAME",
                    Value::Array(ArrayValue::from_string_vec(vec!["b1".into()])),
                ),
                RecordField::new("SUBBAND_MIN_FREQ", f64_vec_value(&[84e9])),
                RecordField::new("SUBBAND_MAX_FREQ", f64_vec_value(&[92e9])),
                RecordField::new("CENTER", f64_vec_value(&[0.0, 0.0])),
                RecordField::new("CENTER_REF", ScalarValue::Int32(0).into()),
                RecordField::new("VALID_CENTER_MIN", f64_vec_value(&[-1.0, -1.0])),
                RecordField::new("VALID_CENTER_MAX", f64_vec_value(&[1.0, 1.0])),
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
                RecordField::new("NOMINAL_FREQ", f64_vec_value(&[85e9])),
                RecordField::new("RESPONSE_ROTATION_OFFSET", f64_vec_value(&[0.0])),
            ]))
            .unwrap();
        table.save(TableOptions::new(&path)).unwrap();
        let rows = read_antenna_responses(&path).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].function_channel, vec![0]);
    }
}
