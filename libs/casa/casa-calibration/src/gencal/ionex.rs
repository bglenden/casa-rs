// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parse IONEX global ionospheric TEC maps and write CASA-compatible 3D TEC images.

use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use casa_coordinates::{CoordinateSystem, LinearCoordinate};
use casa_images::PagedImage;
use casa_ms::MeasurementSet;
use casa_ms::schema::SubtableId;
use casa_tables::{Table, TableOptions};
use ndarray::{Array3, ShapeBuilder};
use thiserror::Error;

/// Default VLA site longitude (deg) and latitude (deg) matching CASA `tec_maps`.
pub const DEFAULT_SITE_LON_DEG: f64 = -107.6184;
/// Default VLA site latitude (deg) matching CASA `tec_maps`.
pub const DEFAULT_SITE_LAT_DEG: f64 = 34.0790;
const SECONDS_PER_DAY: f64 = 86_400.0;
/// Modified Julian Date offset from Unix epoch (1970-01-01 = MJD 40587).
const MJD_UNIX_EPOCH: i64 = 40_587;
/// Default thin-shell ionospheric height in km.
const DEFAULT_IONOSPHERE_HEIGHT_KM: f64 = 450.0;

/// Errors returned while reading IONEX files or writing 3D CASA TEC images.
#[derive(Debug, Error)]
pub enum IonexError {
    /// Failed filesystem I/O.
    #[error("IONEX I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Malformed or incomplete IONEX input or incompatible grids.
    #[error("Invalid IONEX data: {0}")]
    InvalidFormat(String),
    /// Failed MeasurementSet inspection.
    #[error("MeasurementSet error: {0}")]
    MeasurementSet(String),
    /// Failed CASA image creation or persistence.
    #[error("TEC image error: {0}")]
    Image(String),
}

/// Parsed global TEC and RMS grids from a single IONEX file.
///
/// Axes are ordered `[lon, lat, time]` with latitude ascending (south to north)
/// in units of TECU, matching CASA's `tec_maps.get_IGS_TEC` and `gencal(caltype='tecim')`.
#[derive(Debug, Clone)]
pub struct IonexGrid {
    /// Number of longitude samples.
    pub points_lon: usize,
    /// Number of latitude samples.
    pub points_lat: usize,
    /// Number of time maps.
    pub num_maps: usize,
    /// Reference longitude in degrees at pixel 0.
    pub ref_lon_deg: f64,
    /// Reference latitude in degrees at pixel 0 (southernmost sample).
    pub ref_lat_deg: f64,
    /// Longitude increment in degrees (typically positive).
    pub incr_lon_deg: f64,
    /// Positive latitude increment in degrees (south to north).
    pub incr_lat_deg: f64,
    /// Time cadence in minutes between consecutive maps.
    pub incr_time_min: f64,
    /// Thin-shell ionospheric height in kilometers.
    pub ionosphere_height_km: f64,
    /// Vertical TEC map `[lon, lat, time]` in TECU (column-major).
    pub tec: Array3<f32>,
    /// Vertical TEC RMS uncertainty map `[lon, lat, time]` in TECU (column-major).
    pub rms: Array3<f32>,
}

/// UTC day summary derived from a MeasurementSet's `OBSERVATION/TIME_RANGE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UtcDay {
    /// Four-digit Gregorian year.
    pub year: i32,
    /// Month in `1..=12`.
    pub month: u32,
    /// Day of month in `1..=31`.
    pub day: u32,
    /// Day of year in `1..=366`.
    pub day_of_year: u32,
    /// GPS week number (`(mjd_midnight - 44244.0) / 7.0`).
    pub gps_week: i64,
}

/// Time window and UTC days spanned by a MeasurementSet for TEC retrieval.
#[derive(Debug, Clone)]
pub struct MsObservationTecWindow {
    /// Minimum `TIME_RANGE` timestamp (MJD seconds).
    pub t_min_s: f64,
    /// Maximum `TIME_RANGE` timestamp (MJD seconds).
    pub t_max_s: f64,
    /// Midnight (00:00 UTC) reference MJD seconds for the first day.
    pub ref_time_s: f64,
    /// Observation start offset from `ref_time_s` in seconds.
    pub ref_start_s: f64,
    /// Observation end offset from `ref_time_s` in seconds.
    pub ref_end_s: f64,
    /// Ordered UTC days required to span the observation.
    pub utc_days: Vec<UtcDay>,
}

/// Result returned after creating `.IGS_TEC.im` and `.IGS_RMS_TEC.im`.
#[derive(Debug, Clone)]
pub struct TecMapCreationResult {
    /// Path to the created TEC CASA image.
    pub tec_image: PathBuf,
    /// Path to the created RMS TEC CASA image.
    pub rms_image: PathBuf,
    /// Observation start offset in seconds from image reference time.
    pub ref_start_s: f64,
    /// Observation end offset in seconds from image reference time.
    pub ref_end_s: f64,
    /// Time axis step in minutes.
    pub incr_time_min: f64,
    /// Number of time frames in the output images.
    pub num_maps: usize,
    /// Zenith TEC time series (TECU) interpolated at the requested site.
    pub site_tec: Vec<f64>,
    /// Zenith TEC RMS time series (TECU) interpolated at the requested site.
    pub site_rms: Vec<f64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Section {
    Header,
    Body,
    Tec,
    Rms,
}

#[derive(Default)]
struct HeaderState {
    num_maps: Option<usize>,
    exponent: Option<i32>,
    height_km: Option<f64>,
    interval_s: Option<f64>,
    lat: Option<(f64, f64, f64)>,
    lon: Option<(f64, f64, f64)>,
}

/// Read an `OBSERVATION/TIME_RANGE` window from a MeasurementSet for TEC retrieval.
///
/// # Errors
///
/// Returns an error if the MeasurementSet or its `OBSERVATION` table cannot be
/// read or contains no finite time ranges.
pub fn ms_tec_observation_window(ms_path: &Path) -> Result<MsObservationTecWindow, IonexError> {
    let ms =
        MeasurementSet::open(ms_path).map_err(|e| IonexError::MeasurementSet(e.to_string()))?;
    let obs = ms.subtable(SubtableId::Observation).ok_or_else(|| {
        IonexError::MeasurementSet("MeasurementSet missing OBSERVATION subtable".into())
    })?;
    let col = obs
        .column_accessor("TIME_RANGE")
        .map_err(|e| IonexError::MeasurementSet(e.to_string()))?;

    let mut t_min_s = f64::INFINITY;
    let mut t_max_s = f64::NEG_INFINITY;
    for row in 0..obs.row_count() {
        let cell = col
            .array_cells_owned(&[row])
            .map_err(|e| IonexError::MeasurementSet(e.to_string()))?
            .pop()
            .flatten()
            .ok_or_else(|| IonexError::MeasurementSet("missing TIME_RANGE cell".into()))?;
        let casa_core::ArrayValue::Float64(arr) = cell else {
            return Err(IonexError::MeasurementSet(
                "OBSERVATION.TIME_RANGE must be Float64".into(),
            ));
        };
        for &val in &arr {
            if val.is_finite() {
                t_min_s = t_min_s.min(val);
                t_max_s = t_max_s.max(val);
            }
        }
    }
    if !t_min_s.is_finite() || !t_max_s.is_finite() || t_max_s < t_min_s {
        return Err(IonexError::MeasurementSet(
            "OBSERVATION.TIME_RANGE has no finite observation interval".into(),
        ));
    }

    let first_day_mjd = (t_min_s / SECONDS_PER_DAY).floor();
    let ref_time_s = first_day_mjd * SECONDS_PER_DAY;
    let num_days = (((t_max_s - ref_time_s) / SECONDS_PER_DAY).ceil() as usize).max(1);
    let first_day_i64 = first_day_mjd as i64;
    let utc_days = (0..num_days)
        .map(|offset| utc_day_from_mjd_day(first_day_i64 + offset as i64))
        .collect();

    Ok(MsObservationTecWindow {
        t_min_s,
        t_max_s,
        ref_time_s,
        ref_start_s: t_min_s - ref_time_s,
        ref_end_s: t_max_s - ref_time_s,
        utc_days,
    })
}

/// Convert an integer MJD day count to UTC Gregorian date, day-of-year, and GPS week.
#[must_use]
pub fn utc_day_from_mjd_day(mjd_day: i64) -> UtcDay {
    let unix_days = mjd_day - MJD_UNIX_EPOCH;
    let (year, month, day) = civil_from_days(unix_days);
    let jan1_days = days_from_civil(year, 1, 1);
    let day_of_year = (unix_days - jan1_days + 1) as u32;
    let gps_week = (mjd_day - 44_244).div_euclid(7);
    UtcDay {
        year,
        month,
        day,
        day_of_year,
        gps_week,
    }
}

/// Convert a `(year, month, day)` UTC date into [`UtcDay`].
#[must_use]
pub fn utc_day_from_ymd(year: i32, month: u32, day: u32) -> UtcDay {
    let unix_days = days_from_civil(year, month, day);
    utc_day_from_mjd_day(unix_days + MJD_UNIX_EPOCH)
}

/// Parse an IONEX file from disk into [`IonexGrid`].
///
/// # Errors
///
/// Returns an error if the file cannot be read or contains invalid IONEX headers or grids.
pub fn parse_ionex_file(path: &Path) -> Result<IonexGrid, IonexError> {
    let file = File::open(path)?;
    parse_ionex_reader(BufReader::new(file))
}

/// Parse IONEX text into [`IonexGrid`].
///
/// # Errors
///
/// Returns an error if headers or grid blocks are malformed or incomplete.
pub fn parse_ionex_str(text: &str) -> Result<IonexGrid, IonexError> {
    parse_ionex_reader(text.as_bytes())
}

type IonexGridState = (Array3<f32>, Array3<f32>, usize, usize, usize, f64, f64, f64);

fn parse_ionex_reader<R: BufRead>(mut reader: R) -> Result<IonexGrid, IonexError> {
    let mut header = HeaderState::default();
    let mut line = String::new();
    let mut section = Section::Header;

    let mut grid: Option<IonexGridState> = None;
    let mut tec_map_count = 0_usize;
    let mut rms_map_count = 0_usize;
    let mut active_map_idx: Option<usize> = None;
    let mut active_lat_idx: Option<usize> = None;
    let mut pending_vals: Vec<f32> = Vec::new();

    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.trim().is_empty() {
            continue;
        }
        let label = ionex_label(trimmed);

        if section == Section::Header {
            if label == "END OF HEADER" {
                let num_maps = header.num_maps.filter(|&n| n >= 2).ok_or_else(|| {
                    IonexError::InvalidFormat("MAPS IN FILE missing or < 2".into())
                })?;
                let (start_lat, end_lat, dlat) = header.lat.ok_or_else(|| {
                    IonexError::InvalidFormat("LAT1 / LAT2 / DLAT missing".into())
                })?;
                let (start_lon, end_lon, dlon) = header.lon.ok_or_else(|| {
                    IonexError::InvalidFormat("LON1 / LON2 / DLON missing".into())
                })?;
                if dlat == 0.0 || dlon == 0.0 {
                    return Err(IonexError::InvalidFormat(
                        "DLAT/DLON must be nonzero".into(),
                    ));
                }
                let points_lat = grid_point_count(start_lat, end_lat, dlat, "LAT")?;
                let points_lon = grid_point_count(start_lon, end_lon, dlon, "LON")?;
                let scale = 10.0_f64.powi(header.exponent.unwrap_or(-1));
                let tec = Array3::zeros((points_lon, points_lat, num_maps).f());
                let rms = Array3::zeros((points_lon, points_lat, num_maps).f());
                grid = Some((
                    tec, rms, points_lon, points_lat, num_maps, start_lat, dlat, scale,
                ));
                section = Section::Body;
                continue;
            }
            parse_header_line(trimmed, &label, &mut header)?;
            continue;
        }

        let (tec, rms, points_lon, points_lat, num_maps, start_lat, dlat, scale) =
            grid.as_mut().expect("header initializes grid");

        match label.as_str() {
            "START OF TEC MAP" => {
                section = Section::Tec;
                active_map_idx = Some(tec_map_count);
                tec_map_count += 1;
                active_lat_idx = None;
                pending_vals.clear();
            }
            "END OF TEC MAP" => {
                flush_lat_row(
                    tec,
                    active_map_idx,
                    active_lat_idx.take(),
                    &mut pending_vals,
                    *points_lon,
                    *points_lat,
                    *dlat < 0.0,
                )?;
                active_map_idx = None;
                section = Section::Body;
            }
            "START OF RMS MAP" => {
                section = Section::Rms;
                active_map_idx = Some(rms_map_count);
                rms_map_count += 1;
                active_lat_idx = None;
                pending_vals.clear();
            }
            "END OF RMS MAP" => {
                flush_lat_row(
                    rms,
                    active_map_idx,
                    active_lat_idx.take(),
                    &mut pending_vals,
                    *points_lon,
                    *points_lat,
                    *dlat < 0.0,
                )?;
                active_map_idx = None;
                section = Section::Body;
            }
            "START OF HGT MAP" | "END OF HGT MAP" | "END OF FILE" => {
                active_map_idx = None;
                active_lat_idx = None;
                pending_vals.clear();
                section = Section::Body;
            }
            "LAT/LON1/LON2/DLON/H" if matches!(section, Section::Tec | Section::Rms) => {
                let target = if section == Section::Tec {
                    &mut *tec
                } else {
                    &mut *rms
                };
                flush_lat_row(
                    target,
                    active_map_idx,
                    active_lat_idx.take(),
                    &mut pending_vals,
                    *points_lon,
                    *points_lat,
                    *dlat < 0.0,
                )?;
                let lat = parse_ionex_lat(trimmed)?;
                let lat_idx = ((lat - *start_lat) / *dlat).round() as isize;
                if lat_idx < 0 || lat_idx >= *points_lat as isize {
                    return Err(IonexError::InvalidFormat(format!(
                        "IONEX latitude {lat} outside [{start_lat}, step {dlat}]"
                    )));
                }
                if active_map_idx.is_some_and(|idx| idx >= *num_maps) {
                    return Err(IonexError::InvalidFormat(
                        "IONEX contains more maps than MAPS IN FILE".into(),
                    ));
                }
                active_lat_idx = Some(lat_idx as usize);
            }
            _ if matches!(section, Section::Tec | Section::Rms) && active_lat_idx.is_some() => {
                let data_part = if trimmed.len() >= 60
                    && !label.is_empty()
                    && label.chars().any(|c| c.is_ascii_alphabetic())
                {
                    &trimmed[..60]
                } else {
                    trimmed
                };
                for token in data_part.split_ascii_whitespace() {
                    let raw = token.parse::<f64>().map_err(|_| {
                        IonexError::InvalidFormat(format!("invalid IONEX grid value {token:?}"))
                    })?;
                    pending_vals.push((raw * *scale) as f32);
                }
            }
            _ => {}
        }
    }

    let (tec, rms, points_lon, points_lat, num_maps, _, _, _) =
        grid.ok_or_else(|| IonexError::InvalidFormat("missing END OF HEADER in IONEX".into()))?;
    if tec_map_count != num_maps {
        return Err(IonexError::InvalidFormat(format!(
            "expected {num_maps} TEC maps, found {tec_map_count}"
        )));
    }
    let (start_lat, end_lat, dlat) = header.lat.expect("validated");
    let (start_lon, _, dlon) = header.lon.expect("validated");
    let ref_lat_deg = if dlat < 0.0 { end_lat } else { start_lat };
    let incr_time_min = header
        .interval_s
        .filter(|&s| s > 0.0)
        .map_or_else(|| 1440.0 / (num_maps - 1) as f64, |s| s / 60.0);

    Ok(IonexGrid {
        points_lon,
        points_lat,
        num_maps,
        ref_lon_deg: start_lon,
        ref_lat_deg,
        incr_lon_deg: dlon,
        incr_lat_deg: dlat.abs(),
        incr_time_min,
        ionosphere_height_km: header.height_km.unwrap_or(DEFAULT_IONOSPHERE_HEIGHT_KM),
        tec,
        rms,
    })
}

const IONEX_LABELS: &[&str] = &[
    "END OF HEADER",
    "MAPS IN FILE",
    "EXPONENT",
    "INTERVAL",
    "HGT1 / HGT2 / DHGT",
    "LAT1 / LAT2 / DLAT",
    "LON1 / LON2 / DLON",
    "START OF TEC MAP",
    "END OF TEC MAP",
    "START OF RMS MAP",
    "END OF RMS MAP",
    "START OF HGT MAP",
    "END OF HGT MAP",
    "LAT/LON1/LON2/DLON/H",
    "EPOCH OF CURRENT MAP",
    "END OF FILE",
];

fn ionex_label(line: &str) -> String {
    let end_trimmed = line.trim_end();
    for &known in IONEX_LABELS {
        if end_trimmed.ends_with(known) {
            return known.to_string();
        }
    }
    if let Some(tail) = line.get(60..)
        && line.as_bytes().get(59).is_none_or(u8::is_ascii_whitespace)
    {
        let trimmed = tail.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    line.split_ascii_whitespace()
        .skip_while(|t| t.parse::<f64>().is_ok())
        .collect::<Vec<_>>()
        .join(" ")
}

fn parse_header_line(
    trimmed: &str,
    label: &str,
    header: &mut HeaderState,
) -> Result<(), IonexError> {
    let body = trimmed
        .rfind(label)
        .filter(|_| !label.is_empty())
        .map_or(trimmed, |idx| &trimmed[..idx]);
    let nums = || -> Result<Vec<f64>, IonexError> {
        body.split_ascii_whitespace()
            .filter_map(|tok| tok.parse::<f64>().ok())
            .collect::<Vec<_>>()
            .pipe(Ok)
    };
    match label {
        "MAPS IN FILE" => {
            if let Some(&v) = nums()?.first() {
                header.num_maps = Some(v.round() as usize);
            }
        }
        "EXPONENT" => {
            if let Some(&v) = nums()?.first() {
                header.exponent = Some(v.round() as i32);
            }
        }
        "INTERVAL" => {
            if let Some(&v) = nums()?.first() {
                header.interval_s = Some(v);
            }
        }
        "HGT1 / HGT2 / DHGT" => {
            if let Some(&v) = nums()?.first() {
                header.height_km = Some(v);
            }
        }
        "LAT1 / LAT2 / DLAT" => {
            let v = nums()?;
            if v.len() >= 3 {
                header.lat = Some((v[0], v[1], v[2]));
            }
        }
        "LON1 / LON2 / DLON" => {
            let v = nums()?;
            if v.len() >= 3 {
                header.lon = Some((v[0], v[1], v[2]));
            }
        }
        _ => {}
    }
    Ok(())
}

fn grid_point_count(start: f64, end: f64, step: f64, axis: &str) -> Result<usize, IonexError> {
    let span = (end - start) / step;
    if !span.is_finite() || span < 0.0 || (span - span.round()).abs() > 1e-4 {
        return Err(IonexError::InvalidFormat(format!(
            "invalid IONEX {axis} grid bounds ({start}, {end}, {step})"
        )));
    }
    Ok(span.round() as usize + 1)
}

fn parse_ionex_lat(line: &str) -> Result<f64, IonexError> {
    if let Some(slice) = line.get(2..8)
        && let Ok(lat) = slice.trim().parse::<f64>()
    {
        return Ok(lat);
    }
    let trimmed = line.trim_start();
    let mut end = 0;
    for (idx, ch) in trimmed.char_indices() {
        if (idx == 0 && (ch == '-' || ch == '+')) || ch.is_ascii_digit() || ch == '.' {
            end = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    trimmed[..end]
        .parse::<f64>()
        .map_err(|_| IonexError::InvalidFormat(format!("invalid LAT/LON1 line: {line:?}")))
}

fn flush_lat_row(
    target: &mut Array3<f32>,
    map_idx: Option<usize>,
    lat_idx: Option<usize>,
    vals: &mut Vec<f32>,
    points_lon: usize,
    points_lat: usize,
    reverse_lat: bool,
) -> Result<(), IonexError> {
    let Some(lat_idx) = lat_idx else {
        vals.clear();
        return Ok(());
    };
    let map_idx = map_idx.ok_or_else(|| IonexError::InvalidFormat("missing map index".into()))?;
    if vals.len() != points_lon {
        return Err(IonexError::InvalidFormat(format!(
            "expected {points_lon} longitude samples on lat row {lat_idx}, got {}",
            vals.len()
        )));
    }
    let dst_lat = if reverse_lat {
        points_lat - 1 - lat_idx
    } else {
        lat_idx
    };
    for (lon_idx, &v) in vals.iter().enumerate() {
        target[[lon_idx, dst_lat, map_idx]] = v;
    }
    vals.clear();
    Ok(())
}

/// Concatenate daily IONEX grids along the time axis, overwriting overlapping day boundaries.
///
/// # Errors
///
/// Returns an error if `grids` is empty or the spatial/cadence grids do not match.
pub fn concat_ionex_grids(grids: &[IonexGrid]) -> Result<IonexGrid, IonexError> {
    let first = grids
        .first()
        .ok_or_else(|| IonexError::InvalidFormat("no IONEX grids provided".into()))?;
    for other in &grids[1..] {
        if other.points_lon != first.points_lon
            || other.points_lat != first.points_lat
            || other.num_maps != first.num_maps
            || (other.ref_lon_deg - first.ref_lon_deg).abs() > 1e-6
            || (other.ref_lat_deg - first.ref_lat_deg).abs() > 1e-6
            || (other.incr_lon_deg - first.incr_lon_deg).abs() > 1e-6
            || (other.incr_lat_deg - first.incr_lat_deg).abs() > 1e-6
        {
            return Err(IonexError::InvalidFormat(
                "multi-day IONEX files must share identical spatial and temporal dimensions".into(),
            ));
        }
    }
    let step = first.num_maps - 1;
    let total_maps = step * grids.len() + 1;
    let mut tec = Array3::zeros((first.points_lon, first.points_lat, total_maps).f());
    let mut rms = Array3::zeros((first.points_lon, first.points_lat, total_maps).f());
    for (day_idx, g) in grids.iter().enumerate() {
        let lo = day_idx * step;
        for t in 0..g.num_maps {
            for lat in 0..g.points_lat {
                for lon in 0..g.points_lon {
                    tec[[lon, lat, lo + t]] = g.tec[[lon, lat, t]];
                    rms[[lon, lat, lo + t]] = g.rms[[lon, lat, t]];
                }
            }
        }
    }
    Ok(IonexGrid {
        points_lon: first.points_lon,
        points_lat: first.points_lat,
        num_maps: total_maps,
        ref_lon_deg: first.ref_lon_deg,
        ref_lat_deg: first.ref_lat_deg,
        incr_lon_deg: first.incr_lon_deg,
        incr_lat_deg: first.incr_lat_deg,
        incr_time_min: first.incr_time_min,
        ionosphere_height_km: first.ionosphere_height_km,
        tec,
        rms,
    })
}

/// Bilinearly interpolate vertical TEC and RMS at `(site_lon_deg, site_lat_deg)` across all times.
///
/// Matches CASA `tec_maps.ztec_value` 4-point grid interpolation.
///
/// # Errors
///
/// Returns an error if the site coordinates lie outside the IONEX grid extent.
pub fn sample_site_zenith_tec(
    grid: &IonexGrid,
    site_lon_deg: f64,
    site_lat_deg: f64,
) -> Result<(Vec<f64>, Vec<f64>), IonexError> {
    if grid.points_lon < 2 || grid.points_lat < 2 {
        return Err(IonexError::InvalidFormat(
            "IONEX grid must have at least 2 points in longitude and latitude".into(),
        ));
    }
    let lon_f = (site_lon_deg - grid.ref_lon_deg) / grid.incr_lon_deg;
    let lat_f = (site_lat_deg - grid.ref_lat_deg) / grid.incr_lat_deg;
    if !lon_f.is_finite()
        || !lat_f.is_finite()
        || lon_f < 0.0
        || lon_f > (grid.points_lon - 1) as f64
        || lat_f < 0.0
        || lat_f > (grid.points_lat - 1) as f64
    {
        return Err(IonexError::InvalidFormat(format!(
            "site ({site_lon_deg}, {site_lat_deg}) outside IONEX grid"
        )));
    }
    let lo_lon = (lon_f.floor() as usize).min(grid.points_lon - 2);
    let hi_lon = lo_lon + 1;
    let lo_lat = (lat_f.floor() as usize).min(grid.points_lat - 2);
    let hi_lat = lo_lat + 1;
    let w_lon = lon_f - lo_lon as f64;
    let w_lat = lat_f - lo_lat as f64;

    let interp = |field: &Array3<f32>, t: usize| {
        let v00 = f64::from(field[[lo_lon, lo_lat, t]]);
        let v10 = f64::from(field[[hi_lon, lo_lat, t]]);
        let v01 = f64::from(field[[lo_lon, hi_lat, t]]);
        let v11 = f64::from(field[[hi_lon, hi_lat, t]]);
        (1.0 - w_lat) * (1.0 - w_lon) * v00
            + w_lon * (1.0 - w_lat) * v10
            + (1.0 - w_lon) * w_lat * v01
            + w_lon * w_lat * v11
    };

    let mut tec_series = Vec::with_capacity(grid.num_maps);
    let mut rms_series = Vec::with_capacity(grid.num_maps);
    for t in 0..grid.num_maps {
        tec_series.push(interp(&grid.tec, t));
        rms_series.push(interp(&grid.rms, t));
    }
    Ok((tec_series, rms_series))
}

/// Persist one 3D `[lon, lat, time]` TEC image with CASA `LinearCoordinate` axes and `TYPE` keyword.
///
/// # Errors
///
/// Returns an error if the image directory cannot be replaced or written.
#[expect(
    clippy::too_many_arguments,
    reason = "Matches CASA TEC image LinearCoordinate parameter set"
)]
pub fn write_tec_image(
    path: &Path,
    ref_lon_deg: f64,
    ref_lat_deg: f64,
    ref_time_s: f64,
    incr_lon_deg: f64,
    incr_lat_deg: f64,
    incr_time_s: f64,
    data: &Array3<f32>,
    tec_type: &str,
) -> Result<(), IonexError> {
    if path.exists() {
        fs::remove_dir_all(path)?;
    }
    let linear = LinearCoordinate::new(
        3,
        vec!["Long".into(), "Lat".into(), "Time".into()],
        vec!["deg".into(), "deg".into(), "s".into()],
    )
    .with_reference_value(vec![ref_lon_deg, ref_lat_deg, ref_time_s])
    .with_reference_pixel(vec![0.0, 0.0, 0.0])
    .with_increment(vec![incr_lon_deg, incr_lat_deg, incr_time_s]);

    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(linear);

    let shape = data.shape().to_vec();
    let dyn_data = data.view().into_dyn();
    let mut image = PagedImage::<f32>::create(shape, coords, path)
        .map_err(|e| IonexError::Image(e.to_string()))?;
    image
        .put_slice_view(dyn_data, &[0, 0, 0])
        .map_err(|e| IonexError::Image(e.to_string()))?;
    image.save().map_err(|e| IonexError::Image(e.to_string()))?;
    drop(image);

    let mut table = Table::open_metadata_only(TableOptions::new(path))
        .map_err(|e| IonexError::Image(e.to_string()))?;
    table.keywords_mut().upsert(
        "TYPE",
        casa_core::Value::Scalar(casa_core::ScalarValue::String(tec_type.to_owned())),
    );
    table
        .save_metadata_only(TableOptions::new(path))
        .map_err(|e| IonexError::Image(e.to_string()))?;
    Ok(())
}

/// Create `<prefix>.IGS_TEC.im` and `<prefix>.IGS_RMS_TEC.im` from daily IONEX files.
///
/// # Errors
///
/// Returns an error if MeasurementSet timing, IONEX parsing, interpolation, or image
/// writing fails.
pub fn create_tec_images_from_ionex(
    ms_path: &Path,
    ionex_paths: &[PathBuf],
    tec_type: &str,
    prefix: &Path,
    site_lon_deg: f64,
    site_lat_deg: f64,
) -> Result<TecMapCreationResult, IonexError> {
    let window = ms_tec_observation_window(ms_path)?;
    let grids = ionex_paths
        .iter()
        .map(|p| parse_ionex_file(p))
        .collect::<Result<Vec<_>, _>>()?;
    let merged = concat_ionex_grids(&grids)?;
    let (site_tec, site_rms) = sample_site_zenith_tec(&merged, site_lon_deg, site_lat_deg)?;

    let tec_image = PathBuf::from(format!("{}.IGS_TEC.im", prefix.display()));
    let rms_image = PathBuf::from(format!("{}.IGS_RMS_TEC.im", prefix.display()));
    let incr_time_s = merged.incr_time_min * 60.0;

    write_tec_image(
        &tec_image,
        merged.ref_lon_deg,
        merged.ref_lat_deg,
        window.ref_time_s,
        merged.incr_lon_deg,
        merged.incr_lat_deg,
        incr_time_s,
        &merged.tec,
        tec_type,
    )?;
    write_tec_image(
        &rms_image,
        merged.ref_lon_deg,
        merged.ref_lat_deg,
        window.ref_time_s,
        merged.incr_lon_deg,
        merged.incr_lat_deg,
        incr_time_s,
        &merged.rms,
        tec_type,
    )?;

    Ok(TecMapCreationResult {
        tec_image,
        rms_image,
        ref_start_s: window.ref_start_s,
        ref_end_s: window.ref_end_s,
        incr_time_min: merged.incr_time_min,
        num_maps: merged.num_maps,
        site_tec,
        site_rms,
    })
}

/// Helper trait for fluent pipeline construction.
trait Pipe: Sized {
    fn pipe<U>(self, f: impl FnOnce(Self) -> U) -> U {
        f(self)
    }
}
impl<T> Pipe for T {}

/// Convert days since 1970-01-01 into `(year, month, day)` in the proleptic Gregorian calendar.
///
/// Howard Hinnant's exact `civil_from_days` algorithm.
fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + i64::from(m <= 2)) as i32;
    (year, m as u32, d as u32)
}

/// Convert `(year, month, day)` into days since 1970-01-01.
///
/// Howard Hinnant's exact `days_from_civil` algorithm.
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = i64::from(y) - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) as u64 + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ScalarValue, Value};
    use tempfile::tempdir;

    fn sample_ionex(offset: f32) -> String {
        let mut s = String::from(
            "     1.0            IONOSPHERE MAPS     GNSS                        IONEX VERSION / TYPE\n\
                  2                 MAPS IN FILE                                \n\
                450.0 450.0   0.0   HGT1 / HGT2 / DHGT                            \n\
                 10.0 -10.0 -10.0   LAT1 / LAT2 / DLAT                            \n\
               -100.0 100.0 100.0   LON1 / LON2 / DLON                            \n\
                 -1                 EXPONENT                                      \n\
                                    END OF HEADER                                 \n",
        );
        for (idx, block) in ["TEC MAP", "RMS MAP"].into_iter().enumerate() {
            let base = if idx == 0 { 100.0 } else { 10.0 };
            for m in 1..=2 {
                s.push_str(&format!("{m:>6}{:>54}START OF {block}\n", ""));
                for lat in [10.0_f64, 0.0, -10.0] {
                    s.push_str(&format!(
                        "  {lat:6.1}-100.0 100.0 100.0 450.0                        LAT/LON1/LON2/DLON/H\n"
                    ));
                    let row_val = base + offset + (m as f32 - 1.0) * 10.0 + (10.0 - lat as f32);
                    s.push_str(&format!(
                        " {:5.0} {:5.0} {:5.0}\n",
                        row_val,
                        row_val + 1.0,
                        row_val + 2.0
                    ));
                }
                s.push_str(&format!("{m:>6}{:>54}END OF {block}\n", ""));
            }
        }
        s
    }

    #[test]
    fn ionex_parser_concat_and_site_interpolation_flip_lat_and_scale_tecu() {
        let g0 = parse_ionex_str(&sample_ionex(0.0)).unwrap();
        assert_eq!((g0.points_lon, g0.points_lat, g0.num_maps), (3, 3, 2));
        assert_eq!(g0.ref_lon_deg, -100.0);
        assert_eq!(g0.ref_lat_deg, -10.0);
        assert_eq!(g0.incr_lon_deg, 100.0);
        assert_eq!(g0.incr_lat_deg, 10.0);
        assert_eq!(g0.incr_time_min, 1440.0);
        // Southernmost row (-10 deg -> raw 100 + 20 = 120 -> 12.0 TECU) is at lat index 0.
        assert!((g0.tec[[0, 0, 0]] - 12.0).abs() < 1e-5);
        // Northernmost row (+10 deg -> raw 100 -> 10.0 TECU) is at lat index 2.
        assert!((g0.tec[[0, 2, 0]] - 10.0).abs() < 1e-5);
        assert!((g0.rms[[0, 0, 0]] - 3.0).abs() < 1e-5);

        let g1 = parse_ionex_str(&sample_ionex(50.0)).unwrap();
        let merged = concat_ionex_grids(&[g0, g1]).unwrap();
        assert_eq!(merged.num_maps, 3);
        // Boundary slice (t=1) overwritten by day 1's slice 0.
        assert!((merged.tec[[0, 2, 1]] - 15.0).abs() < 1e-5);

        let (site_tec, site_rms) = sample_site_zenith_tec(&merged, 0.0, 0.0).unwrap();
        // lon=0 (idx 1, +0.1 TECU from col0), lat=0 (idx 1, +1.0 TECU from +10 row) -> 11.1 at t=0.
        assert!((site_tec[0] - 11.1).abs() < 1e-6);
        assert!((site_rms[0] - 2.1).abs() < 1e-6);
    }

    #[test]
    fn tec_image_writer_round_trips_linear_coords_type_keyword_and_tecim_sampling() {
        let dir = tempdir().unwrap();
        let grid = parse_ionex_str(&sample_ionex(0.0)).unwrap();
        let im_path = dir.path().join("test.IGS_TEC.im");
        write_tec_image(
            &im_path,
            grid.ref_lon_deg,
            grid.ref_lat_deg,
            4_900_032_000.0,
            grid.incr_lon_deg,
            grid.incr_lat_deg,
            grid.incr_time_min * 60.0,
            &grid.tec,
            "IGS_Final_Product",
        )
        .unwrap();

        let opened = PagedImage::<f32>::open(&im_path).unwrap();
        assert_eq!(opened.shape(), &[3, 3, 2]);
        assert_eq!(opened.axis_names(), ["Long", "Lat", "Time"]);
        assert_eq!(
            opened.table().keywords().get("TYPE"),
            Some(&Value::Scalar(ScalarValue::String(
                "IGS_Final_Product".into()
            )))
        );
        let pixels = opened.get().unwrap();
        assert!((pixels[[0, 0, 0]] - 12.0).abs() < 1e-5);
        assert!((pixels[[0, 2, 0]] - 10.0).abs() < 1e-5);
    }

    fn ionex_default_col(c: &casa_ms::ColumnDef) -> Value {
        use casa_core::{ArrayValue, PrimitiveType};
        use casa_ms::ColumnKind;
        use ndarray::ArrayD;

        match c.column_kind {
            ColumnKind::Scalar => match c.data_type {
                PrimitiveType::Int32 => Value::Scalar(ScalarValue::Int32(0)),
                PrimitiveType::Float64 => Value::Scalar(ScalarValue::Float64(0.0)),
                PrimitiveType::Bool => Value::Scalar(ScalarValue::Bool(false)),
                PrimitiveType::String => Value::Scalar(ScalarValue::String(String::new())),
                _ => Value::Scalar(ScalarValue::Float64(0.0)),
            },
            ColumnKind::FixedArray { shape } => {
                let n: usize = shape.iter().product();
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(shape.to_vec(), vec![0.0; n]).unwrap(),
                ))
            }
            ColumnKind::VariableArray { ndim } => {
                let shape = vec![1; ndim];
                let n: usize = shape.iter().product();
                match c.data_type {
                    PrimitiveType::Bool => Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(shape, vec![false; n]).unwrap(),
                    )),
                    PrimitiveType::Float32 => Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(shape, vec![0.0; n]).unwrap(),
                    )),
                    PrimitiveType::Int32 => Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(shape, vec![0; n]).unwrap(),
                    )),
                    PrimitiveType::String => Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(shape, vec![String::new(); n]).unwrap(),
                    )),
                    _ => Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(shape, vec![0.0; n]).unwrap(),
                    )),
                }
            }
        }
    }

    fn ionex_sub_row(
        defs: &[casa_ms::ColumnDef],
        overrides: &[(&str, Value)],
    ) -> casa_core::RecordValue {
        use casa_core::{RecordField, RecordValue};

        RecordValue::new(
            defs.iter()
                .map(|c| {
                    let v = overrides
                        .iter()
                        .find(|(k, _)| *k == c.name)
                        .map_or_else(|| ionex_default_col(c), |(_, val)| val.clone());
                    RecordField::new(c.name, v)
                })
                .collect(),
        )
    }

    fn build_vla_tec_ms(ms_path: &Path, t0: f64) {
        use casa_core::{ArrayValue, RecordField, RecordValue};
        use casa_ms::schema::{self, SubtableId};
        use casa_ms::{ColumnDef, MeasurementSetBuilder};
        use ndarray::{ArrayD, IxDyn};

        let sub_row = ionex_sub_row;
        let default_col = ionex_default_col;

        let mut ms = MeasurementSet::create(ms_path, MeasurementSetBuilder::new()).unwrap();
        ms.antenna_mut()
            .unwrap()
            .add_antenna(
                "ea01",
                "W01",
                "GROUND-BASED",
                "ALT-AZ",
                [-1_601_185.0, -5_041_978.0, 3_554_876.0],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        ms.subtable_mut(SubtableId::Observation)
            .unwrap()
            .add_row(sub_row(
                schema::observation::REQUIRED_COLUMNS,
                &[
                    (
                        "TELESCOPE_NAME",
                        Value::Scalar(ScalarValue::String("EVLA".into())),
                    ),
                    (
                        "TIME_RANGE",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![2], vec![t0 + 1800.0, t0 + 3600.0])
                                .unwrap(),
                        )),
                    ),
                ],
            ))
            .unwrap();
        let dir_arr = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 1], vec![0.3, 0.5]).unwrap(),
        ));
        ms.subtable_mut(SubtableId::Field)
            .unwrap()
            .add_row(sub_row(
                schema::field::REQUIRED_COLUMNS,
                &[
                    ("NAME", Value::Scalar(ScalarValue::String("3C129".into()))),
                    ("DELAY_DIR", dir_arr.clone()),
                    ("PHASE_DIR", dir_arr.clone()),
                    ("REFERENCE_DIR", dir_arr),
                ],
            ))
            .unwrap();
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(sub_row(
                schema::spectral_window::REQUIRED_COLUMNS,
                &[
                    ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(1))),
                    ("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(3.0e8))),
                    (
                        "CHAN_FREQ",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![1], vec![3.0e8]).unwrap(),
                        )),
                    ),
                    (
                        "CHAN_WIDTH",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![1], vec![1.0e6]).unwrap(),
                        )),
                    ),
                    (
                        "EFFECTIVE_BW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![1], vec![1.0e6]).unwrap(),
                        )),
                    ),
                    (
                        "RESOLUTION",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![1], vec![1.0e6]).unwrap(),
                        )),
                    ),
                    ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ],
            ))
            .unwrap();
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(sub_row(
                schema::polarization::REQUIRED_COLUMNS,
                &[
                    ("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                    (
                        "CORR_TYPE",
                        Value::Array(ArrayValue::Int32(
                            ArrayD::from_shape_vec(vec![2], vec![5, 8]).unwrap(),
                        )),
                    ),
                    (
                        "CORR_PRODUCT",
                        Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 2]).f()))),
                    ),
                ],
            ))
            .unwrap();
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(sub_row(schema::data_description::REQUIRED_COLUMNS, &[]))
            .unwrap();

        let schema = ms.main_table().schema().unwrap().clone();
        let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
            .collect();
        let main_row = RecordValue::new(
            schema
                .columns()
                .iter()
                .map(|c| {
                    let val = match c.name() {
                        "TIME" | "TIME_CENTROID" => {
                            Value::Scalar(ScalarValue::Float64(t0 + 2700.0))
                        }
                        "INTERVAL" | "EXPOSURE" => Value::Scalar(ScalarValue::Float64(10.0)),
                        "SCAN_NUMBER" => Value::Scalar(ScalarValue::Int32(1)),
                        "FLAG" => Value::Array(ArrayValue::Bool(ArrayD::from_elem(
                            IxDyn(&[2, 1]).f(),
                            false,
                        ))),
                        "FLAG_CATEGORY" => Value::Array(ArrayValue::Bool(ArrayD::from_elem(
                            IxDyn(&[2, 1, 1]).f(),
                            false,
                        ))),
                        "WEIGHT" | "SIGMA" => Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![2], vec![1.0, 1.0]).unwrap(),
                        )),
                        "UVW" => Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![0.0; 3]).unwrap(),
                        )),
                        _ => all_cols
                            .iter()
                            .find(|def| def.name == c.name())
                            .map_or_else(
                                || Value::Scalar(ScalarValue::Int32(0)),
                                |d| default_col(d),
                            ),
                    };
                    RecordField::new(c.name(), val)
                })
                .collect(),
        );
        ms.main_table_mut().add_row(main_row).unwrap();
        ms.save().unwrap();
    }

    #[test]
    fn create_tec_images_from_ionex_feeds_gencal_tecim() {
        use crate::gencal::{
            GencalRequest, GencalServiceOptions, GencalType, gencal_with_output_mode,
        };
        use crate::output::CalibrationOutputMode;

        let dir = tempdir().unwrap();
        let ms_path = dir.path().join("vla_tec.ms");
        let t0 = 57_645.0_f64 * SECONDS_PER_DAY;
        build_vla_tec_ms(&ms_path, t0);

        let ionex_path = dir.path().join("igsg2580.16i");
        let mut global_ionex = String::from(
            "     1.0            IONOSPHERE MAPS     GNSS                        IONEX VERSION / TYPE\n\
                  2                 MAPS IN FILE                                \n\
                450.0 450.0   0.0   HGT1 / HGT2 / DHGT                            \n\
                 90.0 -90.0 -90.0   LAT1 / LAT2 / DLAT                            \n\
               -180.0 180.0 180.0   LON1 / LON2 / DLON                            \n\
                 -1                 EXPONENT                                      \n\
                                    END OF HEADER                                 \n",
        );
        for block in ["TEC MAP", "RMS MAP"] {
            let val = if block == "TEC MAP" { 150 } else { 12 };
            for m in 1..=2 {
                global_ionex.push_str(&format!("{m:>6}{:>54}START OF {block}\n", ""));
                for lat in [90.0_f64, 0.0, -90.0] {
                    global_ionex.push_str(&format!(
                        "  {lat:6.1}-180.0 180.0 180.0 450.0                        LAT/LON1/LON2/DLON/H\n"
                    ));
                    global_ionex.push_str(&format!(" {val:>5} {val:>5} {val:>5}\n"));
                }
                global_ionex.push_str(&format!("{m:>6}{:>54}END OF {block}\n", ""));
            }
        }
        std::fs::write(&ionex_path, global_ionex).unwrap();

        let prefix = dir.path().join("vla_tec.ms");
        let created = create_tec_images_from_ionex(
            &ms_path,
            &[ionex_path],
            "IGS_Final_Product",
            &prefix,
            DEFAULT_SITE_LON_DEG,
            DEFAULT_SITE_LAT_DEG,
        )
        .unwrap();
        assert!(created.tec_image.is_dir());
        assert!(created.rms_image.is_dir());
        assert!((created.site_tec[0] - 15.0).abs() < 1e-4);
        assert!((created.site_rms[0] - 1.2).abs() < 1e-4);

        let caltable = dir.path().join("tecim.cal");
        let req = GencalRequest {
            measurement_set: ms_path.clone(),
            output_table: caltable.clone(),
            caltype: GencalType::Tecim,
            antenna: String::new(),
            spw: String::new(),
            parameter: Vec::new(),
            gaincurve_table: None,
        };
        let report = gencal_with_output_mode(
            &req,
            "",
            Some(&created.tec_image),
            None,
            false,
            CalibrationOutputMode::Create,
            GencalServiceOptions::default(),
        )
        .unwrap();
        assert_eq!(report.row_count, 1);
    }

    #[test]
    fn utc_day_conversion_matches_known_dates() {
        // 2016-09-14 is DOY 258 (leap year 2016); MJD 57645.
        let d = utc_day_from_mjd_day(57_645);
        assert_eq!(d.year, 2016);
        assert_eq!(d.month, 9);
        assert_eq!(d.day, 14);
        assert_eq!(d.day_of_year, 258);
        assert_eq!(utc_day_from_ymd(2016, 9, 14), d);
        assert_eq!(d.gps_week, 1914);
    }
}
