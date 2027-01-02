// SPDX-License-Identifier: LGPL-3.0-or-later

//! `frombcs` and `selectedchannels` (`CasacRegionManager` selection builders).

use std::path::Path;

use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::RecordValue;
use casa_core::quanta::{Quantity, Unit};
use casa_images::ImageError;

use super::crtf::{from_text, from_text_file, parse_spectral_range_endpoints};
use super::records::{AbsRelMode, validate_region_record, wc_box_record, wc_compound_record};
use super::table_io::from_file_to_record;
use crate::analysis::{parse_image_channel_selection, parse_stokes_names};

/// Region input supplied to [`from_bcs`].
#[derive(Debug, Clone, Copy, Default)]
pub enum BcsRegion<'a> {
    /// No explicit region string or record.
    #[default]
    None,
    /// Inline CRTF text, a CRTF text file path, or a binary `.rgn` file path.
    Text(&'a str),
    /// A pre-built casacore region record (`WC*` or `LC*`).
    Record(&'a RecordValue),
}

/// Parameters controlling [`from_bcs`] region construction.
#[derive(Debug, Clone, Copy)]
pub struct FromBcsOptions<'a> {
    /// Inclusive directional pixel box(es), comma-separated quadruplets (`x0,y0,x1,y1,...`).
    pub box_pixels: &'a str,
    /// CASA channel expression (`0~4`, `<5,>=15`, or `range=[...]`).
    pub chans: &'a str,
    /// CASA Stokes selection (`I`, `QU`, `IQV`, etc.).
    pub stokes: &'a str,
    /// Fallback Stokes selection when `stokes` is empty: `"a"` (all) or `"f"` (first).
    pub stokes_control: &'a str,
    /// Optional explicit CRTF text, region file, or region record.
    pub region: BcsRegion<'a>,
}

impl Default for FromBcsOptions<'_> {
    fn default() -> Self {
        Self {
            box_pixels: "",
            chans: "",
            stokes: "",
            stokes_control: "a",
            region: BcsRegion::None,
        }
    }
}

/// Resolve a CASA `chans` / CRTF `range=[...]` specification against `csys` and `shape`
/// into sorted zero-based spectral channel indices (`rg.selectedchannels`).
///
/// # Errors
///
/// Returns an error when the coordinate system has no spectral axis, the shape
/// length differs from `csys.n_pixel_axes()`, the specification is invalid, or
/// no channels fall inside `[0, shape[spectral_axis])`.
pub fn selected_channels(
    csys: &CoordinateSystem,
    shape: &[usize],
    specification: &str,
) -> Result<Vec<i32>, ImageError> {
    if shape.len() != csys.n_pixel_axes() {
        return Err(ImageError::ShapeMismatch {
            expected: vec![csys.n_pixel_axes()],
            got: vec![shape.len()],
        });
    }
    let spec_axis = find_pixel_axis(csys, CoordinateType::Spectral).ok_or_else(|| {
        ImageError::InvalidMetadata("CoordinateSystem has no spectral axis".into())
    })?;
    let nchan = shape[spec_axis];
    if nchan == 0 {
        return Err(ImageError::CasaSelection(
            "spectral axis has length 0".into(),
        ));
    }
    let nchan_i32 = i32::try_from(nchan).map_err(|_| {
        ImageError::CasaSelection(format!("spectral axis length {nchan} exceeds i32::MAX"))
    })?;
    let trimmed = specification.trim();
    if trimmed.is_empty() {
        return Ok((0..nchan_i32).collect());
    }
    let indices = if let Some((_, rhs)) = trimmed
        .split_once('=')
        .filter(|(k, _)| k.trim().eq_ignore_ascii_case("range"))
    {
        let [lo, hi] = parse_spectral_range_endpoints(rhs.trim(), csys, spec_axis, nchan, None)?;
        (lo..=hi).collect::<Vec<_>>()
    } else {
        parse_image_channel_selection(trimmed, nchan)?
    };
    if indices.is_empty() {
        return Err(ImageError::CasaSelection(format!(
            "no channels selected by {specification:?}"
        )));
    }
    indices
        .into_iter()
        .map(|i| {
            i32::try_from(i).map_err(|_| {
                ImageError::CasaSelection(format!("channel index {i} exceeds i32::MAX"))
            })
        })
        .collect()
}

/// Build a CASA world region record (`WCBox` or `WCUnion`) from `box`, `chans`, `stokes`,
/// `stokescontrol`, and `region` inputs (`rg.frombcs`).
///
/// Matches CASA `CasacRegionManager::fromBCS` nesting order (`box` -> `stokes` -> `chans`)
/// and left-folds multiple contiguous ranges into `WCUnion` nodes.
///
/// # Errors
///
/// Returns an error if `shape` mismatches `csys.n_pixel_axes()`, if a region record is
/// combined with `box`/`chans`/`stokes`, or if any selection is malformed or out of bounds.
pub fn from_bcs(
    csys: &CoordinateSystem,
    csys_record: Option<&RecordValue>,
    shape: &[usize],
    options: &FromBcsOptions<'_>,
) -> Result<RecordValue, ImageError> {
    let ndim = csys.n_pixel_axes();
    if shape.len() != ndim {
        return Err(ImageError::ShapeMismatch {
            expected: vec![ndim],
            got: vec![shape.len()],
        });
    }
    let fallback_rec;
    let rec = match csys_record {
        Some(r) => r,
        None => {
            fallback_rec = csys.to_record();
            &fallback_rec
        }
    };

    let has_bcs = !options.box_pixels.trim().is_empty()
        || !options.chans.trim().is_empty()
        || !options.stokes.trim().is_empty();

    match options.region {
        BcsRegion::Record(region_rec) if !region_rec.is_empty() => {
            if has_bcs {
                return Err(ImageError::InvalidMetadata(
                    "regionPtr and regionName, chans, and/or stokes cannot be simultaneously specified.".into(),
                ));
            }
            validate_region_record(region_rec)?;
            return Ok(region_rec.clone());
        }
        BcsRegion::Text(text) if !text.trim().is_empty() => {
            if has_bcs {
                return Err(ImageError::InvalidMetadata(
                    "region and box, chans, or stokes cannot be simultaneously specified.".into(),
                ));
            }
            let trimmed = text.trim();
            let path = Path::new(trimmed);
            if path.is_file() {
                if let Ok(rec_file) = from_file_to_record(path, None)
                    && validate_region_record(&rec_file).is_ok()
                {
                    return Ok(rec_file);
                }
                return from_text_file(path, shape, csys, Some(rec));
            }
            if let Some((img_part, reg_name)) = trimmed.rsplit_once(':')
                && !img_part.is_empty()
                && !reg_name.is_empty()
                && !trimmed.contains('[')
            {
                let img_path = Path::new(img_part);
                if img_path.is_dir() {
                    if let Some(table_rec) =
                        super::table_io::from_table_to_record(img_path, reg_name)?
                    {
                        return Ok(table_rec);
                    }
                    return Err(ImageError::InvalidMetadata(format!(
                        "Region '{reg_name}' not found in image '{}'",
                        img_path.display()
                    )));
                }
            }
            return from_text(trimmed, shape, csys, Some(rec));
        }
        _ => {}
    }

    if shape.contains(&0) {
        return Err(ImageError::CasaSelection(format!(
            "image shape {shape:?} contains a zero-length axis"
        )));
    }

    let boxes = resolve_bcs_boxes(csys, shape, options.box_pixels)?;
    let chan_runs = resolve_bcs_channel_runs(csys, shape, options.chans)?;
    let stokes_runs = resolve_bcs_stokes_runs(csys, shape, options.stokes, options.stokes_control)?;

    let dir_axes = direction_axes_or_first_two(csys, shape)?;
    let spec_axis = find_pixel_axis(csys, CoordinateType::Spectral);
    let stokes_axis = find_pixel_axis(csys, CoordinateType::Stokes);
    let world_units = csys.world_axis_units();
    let pixel_axes: Vec<usize> = (0..ndim).collect();
    let absrel = vec![AbsRelMode::Abs as i32; ndim];

    let mut leaves = Vec::new();
    for &[x0, y0, x1, y1] in &boxes {
        for &[s0, s1] in &stokes_runs {
            for &[c0, c1] in &chan_runs {
                let mut blc_pix = vec![0.0; ndim];
                let mut trc_pix: Vec<f64> =
                    shape.iter().map(|&n| n.saturating_sub(1) as f64).collect();
                if let Some([ax, ay]) = dir_axes {
                    blc_pix[ax] = x0 as f64;
                    blc_pix[ay] = y0 as f64;
                    trc_pix[ax] = x1 as f64;
                    trc_pix[ay] = y1 as f64;
                }
                if let Some(axis) = spec_axis {
                    blc_pix[axis] = c0 as f64;
                    trc_pix[axis] = c1 as f64;
                }
                if let Some(axis) = stokes_axis {
                    blc_pix[axis] = s0 as f64;
                    trc_pix[axis] = s1 as f64;
                }
                let blc_world = csys.to_world(&blc_pix)?;
                let trc_world = csys.to_world(&trc_pix)?;
                let make_corner = |world: &[f64]| -> Result<Vec<(f64, String)>, ImageError> {
                    pixel_axes
                        .iter()
                        .map(|&pax| {
                            let wax = csys.pixel_axis_to_world_axis(pax).ok_or_else(|| {
                                ImageError::InvalidMetadata(format!(
                                    "pixel axis {pax} has no world axis"
                                ))
                            })?;
                            Ok((world[wax], world_units[wax].clone()))
                        })
                        .collect()
                };
                leaves.push(wc_box_record(
                    &make_corner(&blc_world)?,
                    &make_corner(&trc_world)?,
                    &pixel_axes,
                    &absrel,
                    rec,
                    "",
                ));
            }
        }
    }

    let mut iter = leaves.into_iter();
    let mut acc = iter.next().expect("at least one BCS leaf");
    for next in iter {
        acc = wc_compound_record("WCUnion", &[acc, next], "")?;
    }
    Ok(acc)
}

fn direction_axes_or_first_two(
    csys: &CoordinateSystem,
    shape: &[usize],
) -> Result<Option<[usize; 2]>, ImageError> {
    if let Some(idx) = csys.find_coordinate(CoordinateType::Direction) {
        let axes = csys.coordinate_pixel_axes(idx).unwrap_or_default();
        if let [Some(lon), Some(lat)] = axes.as_slice() {
            return Ok(Some([*lon, *lat]));
        }
    }
    if shape.len() >= 2 {
        Ok(Some([0, 1]))
    } else {
        Ok(None)
    }
}

pub(crate) fn find_pixel_axis(csys: &CoordinateSystem, kind: CoordinateType) -> Option<usize> {
    let idx = csys.find_coordinate(kind)?;
    csys.coordinate_pixel_axes(idx)?
        .into_iter()
        .flatten()
        .next()
}

fn resolve_bcs_boxes(
    csys: &CoordinateSystem,
    shape: &[usize],
    box_pixels: &str,
) -> Result<Vec<[usize; 4]>, ImageError> {
    let trimmed = box_pixels.trim();
    let Some([ax, ay]) = direction_axes_or_first_two(csys, shape)? else {
        if !trimmed.is_empty() {
            return Err(ImageError::InvalidMetadata(
                "box selection requires at least 2 axes".into(),
            ));
        }
        return Ok(vec![[0, 0, 0, 0]]);
    };
    let nx = shape[ax];
    let ny = shape[ay];
    if trimmed.is_empty() {
        return Ok(vec![[0, 0, nx.saturating_sub(1), ny.saturating_sub(1)]]);
    }
    let boxes = parse_box_quadruplets(trimmed)?;
    for &[x0, y0, x1, y1] in &boxes {
        if x1 >= nx || y1 >= ny || x1 < x0 || y1 < y0 {
            return Err(ImageError::CasaSelection(format!(
                "selected box [{x0}, {y0}, {x1}, {y1}] exceeds image bounds [{nx}, {ny}]"
            )));
        }
    }
    Ok(boxes)
}

/// Parse comma-separated inclusive pixel boxes `x0,y0,x1,y1[,x0b,y0b,x1b,y1b,...]`.
pub fn parse_box_quadruplets(text: &str) -> Result<Vec<[usize; 4]>, ImageError> {
    let nums: Vec<usize> = text
        .split(',')
        .map(str::trim)
        .map(|s| {
            s.parse::<usize>().map_err(|err| {
                ImageError::InvalidMetadata(format!("invalid box coordinate {s:?}: {err}"))
            })
        })
        .collect::<Result<_, _>>()?;
    if nums.is_empty() || !nums.len().is_multiple_of(4) {
        return Err(ImageError::InvalidMetadata(format!(
            "box must contain multiples of 4 integers, got {text:?}"
        )));
    }
    let mut out = Vec::with_capacity(nums.len() / 4);
    for &[x0, y0, x1, y1] in nums.as_chunks::<4>().0 {
        if x1 < x0 || y1 < y0 {
            return Err(ImageError::CasaSelection(format!(
                "blc [{x0}, {y0}] must be <= trc [{x1}, {y1}]"
            )));
        }
        out.push([x0, y0, x1, y1]);
    }
    Ok(out)
}

fn resolve_bcs_channel_runs(
    csys: &CoordinateSystem,
    shape: &[usize],
    chans: &str,
) -> Result<Vec<[usize; 2]>, ImageError> {
    let Some(axis) = find_pixel_axis(csys, CoordinateType::Spectral) else {
        if !chans.trim().is_empty() {
            return Err(ImageError::InvalidMetadata(
                "channel selection requires a spectral axis".into(),
            ));
        }
        return Ok(vec![[0, 0]]);
    };
    let nchan = shape[axis];
    if chans.trim().is_empty() {
        return Ok(vec![[0, nchan.saturating_sub(1)]]);
    }
    let selected = selected_channels(csys, shape, chans)?;
    let indices: Vec<usize> = selected.into_iter().map(|c| c as usize).collect();
    Ok(coalesce_contiguous(&indices))
}

fn resolve_bcs_stokes_runs(
    csys: &CoordinateSystem,
    shape: &[usize],
    stokes: &str,
    stokes_control: &str,
) -> Result<Vec<[usize; 2]>, ImageError> {
    let Some(axis) = find_pixel_axis(csys, CoordinateType::Stokes) else {
        if !stokes.trim().is_empty() {
            return Err(ImageError::InvalidMetadata(
                "Stokes selection requires a Stokes axis".into(),
            ));
        }
        return Ok(vec![[0, 0]]);
    };
    let nstokes = shape[axis];
    let trimmed = stokes.trim();
    if trimmed.is_empty() {
        let lower = stokes_control.trim().to_ascii_lowercase();
        return if lower.starts_with('f') {
            Ok(vec![[0, 0]])
        } else if lower.is_empty() || lower.starts_with('a') {
            Ok(vec![[0, nstokes.saturating_sub(1)]])
        } else {
            Err(ImageError::InvalidMetadata(format!(
                "unsupported stokescontrol {stokes_control:?}; expected 'a' or 'f'"
            )))
        };
    }
    let indices = parse_stokes_indices(csys, axis, nstokes, trimmed)?;
    Ok(coalesce_contiguous(&indices))
}

/// Resolve CASA Stokes labels (`"I"`, `"QU"`, `"I,V"`, `"RR,LL"`, etc.) to sorted 0-based indices.
pub fn parse_stokes_indices(
    csys: &CoordinateSystem,
    stokes_axis: usize,
    nstokes: usize,
    selection: &str,
) -> Result<Vec<usize>, ImageError> {
    let indices = parse_stokes_names(csys, stokes_axis, selection)?;
    if let Some(&oob) = indices.iter().find(|&&idx| idx >= nstokes) {
        return Err(ImageError::CasaSelection(format!(
            "Stokes index {oob} exceeds axis length {nstokes} for selection {selection:?}"
        )));
    }
    if indices.is_empty() {
        return Err(ImageError::InvalidMetadata("empty Stokes selection".into()));
    }
    Ok(indices)
}

/// Group sorted indices into inclusive contiguous `[start, end]` runs.
#[must_use]
pub fn coalesce_contiguous(sorted: &[usize]) -> Vec<[usize; 2]> {
    let mut runs: Vec<[usize; 2]> = Vec::new();
    for &idx in sorted {
        match runs.last_mut() {
            Some(last) if last[1].checked_add(1) == Some(idx) => last[1] = idx,
            Some(last) if idx <= last[1] => {}
            _ => runs.push([idx, idx]),
        }
    }
    runs
}

/// Parse a spectral unit scalar quantity string into Hz.
pub(crate) fn quantity_to_hz(text: &str) -> Result<Option<f64>, ImageError> {
    let q = Quantity::read(text).map_err(|err| {
        ImageError::CasaSelection(format!("invalid spectral value {text:?}: {err}"))
    })?;
    let hz = Unit::new("Hz").expect("built-in Hz");
    if q.unit().conformant(&hz) {
        let value = q
            .get_value_in(&hz)
            .map_err(|err| ImageError::CasaSelection(err.to_string()))?;
        if !value.is_finite() {
            return Err(ImageError::CasaSelection(format!(
                "non-finite spectral value {text:?}"
            )));
        }
        return Ok(Some(value));
    }
    Ok(None)
}
