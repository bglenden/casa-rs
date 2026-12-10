// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA outlier-file parsing and image-domain request compilation.

use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    str::FromStr,
};

use casa_core::quanta::{Quantity, Unit};
use casa_imaging_model::DomainGridderOverride;

use super::direction::ImageSpectralCoordinate;
use super::domains::{
    DomainMask, automask_controls, mask_box_channels, named_with_pbmask, user_boxes,
    within_primary_beam,
};
use super::specification;
use super::survey::WRange;
use super::{OutlierProblem, PrepareError};
use crate::{
    Deconvolver, Gridder, ImagingRequest, SpecMode, SpectralMaskRange, UseMask, UserMaskBox,
};

/// Main-field context inherited and checked by outlier records.
pub(super) struct OutlierContext<'a> {
    pub(super) request: &'a ImagingRequest,
    pub(super) spectral: &'a ImageSpectralCoordinate,
    pub(super) channels: usize,
    pub(super) reference_frequency_hz: f64,
    pub(super) frequency_range: [f64; 2],
    pub(super) w_range: WRange,
}

/// One outlier image domain as the outlier file defines it.
#[derive(Debug)]
pub(super) struct OutlierDomain {
    pub(super) name: String,
    pub(super) output: PathBuf,
    /// Pixels along x and y.
    pub(super) image_size: [usize; 2],
    /// Cell along x and y in arcseconds.
    pub(super) cell_arcsec: [f64; 2],
    pub(super) phase_center: String,
    pub(super) mask: DomainMask,
    /// An explicit empty value overrides the main field's default.
    pub(super) start_model: Option<String>,
    pub(super) gridder: DomainGridderOverride,
}

pub(super) fn read_outlier_domains(
    path: &Path,
    context: &OutlierContext<'_>,
) -> Result<Vec<OutlierDomain>, PrepareError> {
    outlier_domains(path, context).map_err(|problem| PrepareError::OutlierFile {
        path: path.to_path_buf(),
        problem,
    })
}

fn outlier_domains(
    path: &Path,
    context: &OutlierContext<'_>,
) -> Result<Vec<OutlierDomain>, OutlierProblem> {
    read_records(path)?
        .into_iter()
        .enumerate()
        .map(|(ordinal, fields)| compile_record(ordinal, fields, context))
        .collect()
}

/// Read only names, using compile's syntax and resolution. In particular,
/// never allocate an image-sized mask before resource admission (#944).
pub(super) fn read_output_prefixes(
    path: &Path,
    workspace: Option<&Path>,
) -> Result<Vec<PathBuf>, PrepareError> {
    let read = || {
        read_records(path)?
            .into_iter()
            .enumerate()
            .map(|(ordinal, mut fields)| {
                take_required(&mut fields, "imagename", ordinal)
                    .map(|name| output_path(&name, workspace))
            })
            .collect::<Result<Vec<_>, OutlierProblem>>()
    };
    read().map_err(|problem| PrepareError::OutlierFile {
        path: path.into(),
        problem,
    })
}

fn read_records(path: &Path) -> Result<Vec<BTreeMap<String, String>>, OutlierProblem> {
    let text = fs::read_to_string(path).map_err(OutlierProblem::Read)?;
    let records = parse_records(&text)?;
    if records.is_empty() {
        return Err(OutlierProblem::Empty);
    }
    Ok(records)
}

fn parse_records(text: &str) -> Result<Vec<BTreeMap<String, String>>, OutlierProblem> {
    let mut records = Vec::new();
    let mut current = BTreeMap::new();
    for (line_index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err(OutlierProblem::NotAPair {
                line: line_index + 1,
            });
        };
        if contains_unquoted_equals(value) {
            return Err(OutlierProblem::SeveralEquals {
                line: line_index + 1,
            });
        }
        let key = key.trim().to_ascii_lowercase();
        if key == "imagename" && !current.is_empty() {
            records.push(current);
            current = BTreeMap::new();
        }
        if current
            .insert(key.clone(), trim_string(value).to_owned())
            .is_some()
        {
            return Err(OutlierProblem::RepeatedField {
                line: line_index + 1,
                key,
            });
        }
    }
    if !current.is_empty() {
        records.push(current);
    }
    Ok(records)
}

fn contains_unquoted_equals(value: &str) -> bool {
    let mut in_single = false;
    let mut in_double = false;
    for ch in value.chars() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '=' if !in_single && !in_double => return true,
            _ => {}
        }
    }
    false
}

/// An outlier's output prefix, as tclean's `imagename` reads: from the working
/// directory, wherever the file is (`ImagerParameters.parseOutlierFile` joins
/// nothing).
fn output_path(name: &str, workspace: Option<&Path>) -> PathBuf {
    match workspace {
        Some(workspace) => workspace.join(name),
        None => std::path::absolute(name).unwrap_or_else(|_| PathBuf::from(name)),
    }
}

fn compile_record(
    ordinal: usize,
    mut fields: BTreeMap<String, String>,
    context: &OutlierContext<'_>,
) -> Result<OutlierDomain, OutlierProblem> {
    let request = context.request;
    let workspace = request.task_workspace.as_deref();
    let name = take_required(&mut fields, "imagename", ordinal)?;
    let output = output_path(&name, workspace);
    let image_size = fields
        .remove("imsize")
        .filter(|value| !value.is_empty())
        .map(|value| parse_size(&value))
        .transpose()?
        .unwrap_or(request.imsize);
    let cell_arcsec = fields
        .remove("cell")
        .filter(|value| !value.is_empty())
        .map(|value| parse_cell(&value))
        .transpose()?
        .unwrap_or(request.cell);
    let phase_center = take_required(&mut fields, "phasecenter", ordinal)?;
    let start_model = fields.remove("startmodel").map(|value| match workspace {
        Some(workspace) if !value.is_empty() => {
            workspace.join(value).to_string_lossy().into_owned()
        }
        _ => value,
    });

    let usemask = parse_usemask(
        ordinal,
        fields.remove("usemask").as_deref(),
        request.usemask,
    )?;
    let mask = parse_mask_field(
        ordinal,
        usemask,
        fields.remove("mask").as_deref(),
        image_size,
        context,
    )?;

    check_specmode(
        ordinal,
        fields.remove("specmode").as_deref(),
        request.specmode,
    )?;
    check_nchan(
        ordinal,
        fields.remove("nchan").as_deref(),
        request.specmode,
        context.channels,
    )?;
    check_text_inherit(
        ordinal,
        "start",
        fields.remove("start").as_deref(),
        request.start.as_deref(),
    )?;
    check_text_inherit(
        ordinal,
        "width",
        fields.remove("width").as_deref(),
        request.width.as_deref(),
    )?;
    check_nterms(
        ordinal,
        fields.remove("nterms").as_deref(),
        request.deconvolver,
        request.nterms,
    )?;
    check_reffreq(
        ordinal,
        fields.remove("reffreq").as_deref(),
        request.reffreq.unwrap_or(context.reference_frequency_hz),
    )?;
    check_deconvolver(
        ordinal,
        fields.remove("deconvolver").as_deref(),
        request.deconvolver,
    )?;
    check_weightlimit(ordinal, fields.remove("weightlimit").as_deref())?;

    let gridder = parse_gridder_override(
        ordinal,
        fields.remove("gridder").as_deref(),
        fields.remove("wprojplanes").as_deref(),
        context,
    )?;

    if !fields.is_empty() {
        return Err(OutlierProblem::UnsupportedFields {
            ordinal,
            fields: fields.into_keys().collect(),
        });
    }
    Ok(OutlierDomain {
        name,
        output,
        image_size,
        cell_arcsec,
        phase_center,
        mask,
        start_model,
        gridder,
    })
}

fn take_required(
    fields: &mut BTreeMap<String, String>,
    key: &'static str,
    ordinal: usize,
) -> Result<String, OutlierProblem> {
    fields
        .remove(key)
        .filter(|value| !value.is_empty())
        .ok_or(OutlierProblem::MissingField { ordinal, key })
}

fn parse_usemask(
    ordinal: usize,
    raw: Option<&str>,
    inherited: UseMask,
) -> Result<UseMask, OutlierProblem> {
    match raw.map(trim_string).filter(|value| !value.is_empty()) {
        None => Ok(inherited),
        Some(value) if value.eq_ignore_ascii_case("user") => Ok(UseMask::User),
        Some(value) if value.eq_ignore_ascii_case("pb") => Ok(UseMask::Pb),
        Some(value) if value.eq_ignore_ascii_case("auto-multithresh") => {
            Ok(UseMask::AutoMultithresh)
        }
        Some(value) => Err(OutlierProblem::InvalidField {
            ordinal,
            key: "usemask",
            value: value.to_string(),
            reason: "expected user, pb, or auto-multithresh".to_string(),
        }),
    }
}

fn parse_mask_field(
    ordinal: usize,
    usemask: UseMask,
    raw: Option<&str>,
    image_size: [usize; 2],
    context: &OutlierContext<'_>,
) -> Result<DomainMask, OutlierProblem> {
    let text = raw
        .map(trim_string)
        .filter(|value| !value.is_empty() && *value != "[]");
    match usemask {
        UseMask::Pb => {
            if let Some(value) = text {
                return Err(OutlierProblem::InvalidMask {
                    ordinal,
                    message: format!("usemask='pb' does not accept explicit mask={value:?}"),
                });
            }
            Ok(within_primary_beam(
                DomainMask::FullPlane,
                context.request.pbmask,
            ))
        }
        UseMask::AutoMultithresh => {
            if let Some(value) = text {
                return Err(OutlierProblem::InvalidMask {
                    ordinal,
                    message: format!(
                        "usemask='auto-multithresh' does not accept explicit mask={value:?}"
                    ),
                });
            }
            Ok(DomainMask::AutoMultithresh {
                controls: automask_controls(context.request),
                previous: None,
            })
        }
        UseMask::User => {
            let Some(text) = text else {
                return Ok(DomainMask::FullPlane);
            };
            parse_user_mask(ordinal, text, image_size, context)
        }
    }
}

fn parse_user_mask(
    ordinal: usize,
    text: &str,
    image_size: [usize; 2],
    context: &OutlierContext<'_>,
) -> Result<DomainMask, OutlierProblem> {
    let request = context.request;
    let workspace = request.task_workspace.as_deref();
    let entries = split_mask_entries(text);
    if entries.is_empty() {
        return Ok(DomainMask::FullPlane);
    }
    if entries.len() == 1 && is_plain_circle_mask(&entries[0]) {
        return Ok(named_with_pbmask(
            circle_mask(&entries[0], image_size)?,
            request.pbmask,
        ));
    }
    let resolved: Vec<String> = entries
        .into_iter()
        .map(|entry| resolve_mask_entry(entry, workspace))
        .collect();
    let refs: Vec<&str> = resolved.iter().map(String::as_str).collect();
    let parsed = crate::tclean::user_mask(&refs).map_err(|error| OutlierProblem::InvalidMask {
        ordinal,
        message: error.message,
    })?;
    let boxes = parsed
        .boxes
        .iter()
        .map(|entry| parse_user_mask_box(ordinal, entry))
        .collect::<Result<Vec<_>, _>>()?;
    let domain_mask = if !parsed.images.is_empty() {
        let before_count = parsed.before_image.unwrap_or(0);
        let (before, after) = boxes.split_at(before_count);
        let has_ranged = boxes.iter().any(|b| b.range.is_some());
        let to_channels = |slice: &[UserMaskBox]| {
            mask_box_channels(slice, context.spectral, context.channels).map_err(|error| {
                OutlierProblem::InvalidMask {
                    ordinal,
                    message: error.to_string(),
                }
            })
        };
        DomainMask::Image {
            paths: parsed.images.into_iter().map(PathBuf::from).collect(),
            require_shared_tangent_grid: request.deconvolver == Deconvolver::Mem,
            require_aligned_continuum: has_ranged,
            regions: [to_channels(before)?, to_channels(after)?],
        }
    } else if let Some(polygon) = parsed.polygon {
        DomainMask::SkyPolygon(polygon)
    } else if boxes.is_empty() {
        DomainMask::FullPlane
    } else {
        user_boxes(&boxes, context.spectral, context.channels).map_err(|error| {
            OutlierProblem::InvalidMask {
                ordinal,
                message: error.to_string(),
            }
        })?
    };
    Ok(named_with_pbmask(domain_mask, request.pbmask))
}

fn is_plain_circle_mask(text: &str) -> bool {
    let compact: String = text
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    compact.starts_with("circle[") && !compact.contains("range=")
}

fn split_mask_entries(text: &str) -> Vec<String> {
    let trimmed = text.trim();
    let inner = if starts_with_outer_brackets(trimmed) {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    };
    let mut entries = Vec::new();
    let mut start = 0;
    let mut depth = 0_usize;
    let mut in_single = false;
    let mut in_double = false;
    for (idx, ch) in inner.char_indices() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '[' if !in_single && !in_double => depth += 1,
            ']' if !in_single && !in_double => depth = depth.saturating_sub(1),
            ',' if depth == 0 && !in_single && !in_double => {
                let piece = trim_string(&inner[start..idx]);
                if !piece.is_empty() {
                    entries.push(piece.to_string());
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    let tail = trim_string(&inner[start..]);
    if !tail.is_empty() {
        entries.push(tail.to_string());
    }
    entries
}

fn starts_with_outer_brackets(text: &str) -> bool {
    if !(text.starts_with('[') && text.ends_with(']')) {
        return false;
    }
    let mut depth = 0_usize;
    let mut in_single = false;
    let mut in_double = false;
    for (idx, ch) in text.char_indices() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '[' if !in_single && !in_double => depth += 1,
            ']' if !in_single && !in_double => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return idx == text.len() - 1;
                }
            }
            _ => {}
        }
    }
    false
}

fn resolve_mask_entry(entry: String, workspace: Option<&Path>) -> String {
    if entry.contains('[') || is_pixel_box_list(&entry) {
        return entry;
    }
    match workspace {
        Some(ws) if !Path::new(&entry).is_absolute() => {
            ws.join(&entry).to_string_lossy().into_owned()
        }
        _ => entry,
    }
}

fn is_pixel_box_list(text: &str) -> bool {
    text.split(';').all(|group| {
        let nums: Vec<_> = group.split(',').collect();
        nums.len() == 4 && nums.iter().all(|n| n.trim().parse::<i64>().is_ok())
    })
}

fn parse_user_mask_box(ordinal: usize, entry: &str) -> Result<UserMaskBox, OutlierProblem> {
    let (corners_str, range_str) = entry
        .split_once('@')
        .map_or((entry, None), |(c, r)| (c, Some(r)));
    let coords = corners_str
        .split(',')
        .map(|part| part.trim().parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| OutlierProblem::InvalidMask {
            ordinal,
            message: format!("invalid mask box corners {corners_str:?}"),
        })?;
    let [x0, y0, x1, y1] = coords.as_slice() else {
        return Err(OutlierProblem::InvalidMask {
            ordinal,
            message: format!("expected four box coordinates in {corners_str:?}"),
        });
    };
    let range = range_str
        .map(|text| parse_spectral_mask_range(ordinal, text))
        .transpose()?;
    Ok(UserMaskBox {
        corners: [*x0, *y0, *x1, *y1],
        range,
    })
}

fn parse_spectral_mask_range(
    ordinal: usize,
    text: &str,
) -> Result<SpectralMaskRange, OutlierProblem> {
    let invalid = || OutlierProblem::InvalidMask {
        ordinal,
        message: format!("invalid spectral mask range {text:?}"),
    };
    let (low, high) = text.split_once('~').ok_or_else(invalid)?;
    let parse_end = |raw: &str, unit: &str| {
        raw.trim()
            .strip_suffix(unit)
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite())
    };
    match (
        parse_end(low, "Hz"),
        parse_end(high, "Hz"),
        parse_end(low, "pix"),
        parse_end(high, "pix"),
    ) {
        (Some(low), Some(high), _, _) => Ok(SpectralMaskRange::Frequency([low, high])),
        (_, _, Some(low), Some(high)) => Ok(SpectralMaskRange::Pixel([low, high])),
        _ => Err(invalid()),
    }
}

fn check_specmode(ordinal: usize, raw: Option<&str>, main: SpecMode) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let normalized = value.to_ascii_lowercase();
    let outlier_mode = match normalized.as_str() {
        "mfs" | "cont" => SpecMode::Mfs,
        "cube" => SpecMode::Cube,
        "cubedata" => SpecMode::Cubedata,
        "cubesource" => SpecMode::Cubesource,
        _ => {
            return Err(OutlierProblem::InvalidField {
                ordinal,
                key: "specmode",
                value: value.to_string(),
                reason: "expected mfs, cont, cube, cubedata, or cubesource".to_string(),
            });
        }
    };
    if outlier_mode != main {
        return Err(OutlierProblem::HeterogeneousField {
            ordinal,
            key: "specmode",
            value: value.to_string(),
            main: format!("{main:?}").to_ascii_lowercase(),
        });
    }
    Ok(())
}

fn check_nchan(
    ordinal: usize,
    raw: Option<&str>,
    specmode: SpecMode,
    main_channels: usize,
) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let parsed = value
        .parse::<isize>()
        .map_err(|_| OutlierProblem::InvalidField {
            ordinal,
            key: "nchan",
            value: value.to_string(),
            reason: "expected an integer".to_string(),
        })?;
    if parsed == -1 || (specmode == SpecMode::Mfs && parsed == 1) {
        return Ok(());
    }
    if parsed > 0 && parsed as usize == main_channels {
        return Ok(());
    }
    if parsed <= 0 {
        return Err(OutlierProblem::InvalidField {
            ordinal,
            key: "nchan",
            value: value.to_string(),
            reason: "expected -1 or positive integer".to_string(),
        });
    }
    Err(OutlierProblem::HeterogeneousField {
        ordinal,
        key: "nchan",
        value: value.to_string(),
        main: main_channels.to_string(),
    })
}

fn check_text_inherit(
    ordinal: usize,
    key: &'static str,
    raw: Option<&str>,
    main: Option<&str>,
) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let main_text = main.map(trim_string).unwrap_or("");
    if !main_text.is_empty() && value.eq_ignore_ascii_case(main_text) {
        return Ok(());
    }
    Err(OutlierProblem::HeterogeneousField {
        ordinal,
        key,
        value: value.to_string(),
        main: main_text.to_string(),
    })
}

fn check_nterms(
    ordinal: usize,
    raw: Option<&str>,
    deconvolver: Deconvolver,
    main_nterms: usize,
) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let parsed = value
        .parse::<usize>()
        .ok()
        .filter(|n| *n >= 1)
        .ok_or_else(|| OutlierProblem::InvalidField {
            ordinal,
            key: "nterms",
            value: value.to_string(),
            reason: "expected a positive integer".to_string(),
        })?;
    if deconvolver != Deconvolver::Mtmfs && (parsed == 1 || parsed == main_nterms) {
        return Ok(());
    }
    if parsed != main_nterms {
        return Err(OutlierProblem::HeterogeneousField {
            ordinal,
            key: "nterms",
            value: value.to_string(),
            main: main_nterms.to_string(),
        });
    }
    Ok(())
}

fn check_reffreq(ordinal: usize, raw: Option<&str>, main_hz: f64) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let quantity = Quantity::from_str(value).map_err(|_| OutlierProblem::InvalidField {
        ordinal,
        key: "reffreq",
        value: value.to_string(),
        reason: "invalid frequency quantity".to_string(),
    })?;
    let hz_unit = Unit::from_str("Hz").expect("Hz unit");
    let hz = if quantity.unit().name().is_empty() {
        quantity.value()
    } else {
        quantity
            .get_value_in(&hz_unit)
            .map_err(|_| OutlierProblem::InvalidField {
                ordinal,
                key: "reffreq",
                value: value.to_string(),
                reason: "expected frequency unit".to_string(),
            })?
    };
    if !hz.is_finite() || hz <= 0.0 {
        return Err(OutlierProblem::InvalidField {
            ordinal,
            key: "reffreq",
            value: value.to_string(),
            reason: "frequency must be finite and positive".to_string(),
        });
    }
    let tolerance = main_hz.abs() * 1.0e-9 + 1.0e-6;
    if (hz - main_hz).abs() > tolerance {
        return Err(OutlierProblem::HeterogeneousField {
            ordinal,
            key: "reffreq",
            value: value.to_string(),
            main: format!("{main_hz}Hz"),
        });
    }
    Ok(())
}

fn check_deconvolver(
    ordinal: usize,
    raw: Option<&str>,
    main: Deconvolver,
) -> Result<(), OutlierProblem> {
    let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) else {
        return Ok(());
    };
    let outlier_dec = match value.to_ascii_lowercase().as_str() {
        "hogbom" => Deconvolver::Hogbom,
        "clark" => Deconvolver::Clark,
        "clarkstokes" => Deconvolver::ClarkStokes,
        "multiscale" => Deconvolver::Multiscale,
        "mtmfs" => Deconvolver::Mtmfs,
        "mem" => Deconvolver::Mem,
        _ => {
            return Err(OutlierProblem::InvalidField {
                ordinal,
                key: "deconvolver",
                value: value.to_string(),
                reason: "expected hogbom, clark, clarkstokes, multiscale, mtmfs, or mem"
                    .to_string(),
            });
        }
    };
    if outlier_dec != main {
        return Err(OutlierProblem::HeterogeneousField {
            ordinal,
            key: "deconvolver",
            value: value.to_string(),
            main: format!("{main:?}").to_ascii_lowercase(),
        });
    }
    Ok(())
}

fn check_weightlimit(ordinal: usize, raw: Option<&str>) -> Result<(), OutlierProblem> {
    if let Some(value) = raw.map(trim_string).filter(|v| !v.is_empty()) {
        return Err(OutlierProblem::OutsideSlice {
            key: "weightlimit",
            value: value.to_string(),
        });
    }
    let _ = ordinal;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GridderKind {
    Standard,
    Wproject,
    Mosaic,
    Awproject,
    Awp2,
}

impl GridderKind {
    const fn label(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Wproject => "wproject",
            Self::Mosaic => "mosaic",
            Self::Awproject => "awproject",
            Self::Awp2 => "awp2",
        }
    }

    const fn is_direction_independent(self) -> bool {
        matches!(self, Self::Standard | Self::Wproject)
    }
}

fn parse_gridder_override(
    ordinal: usize,
    raw_gridder: Option<&str>,
    raw_wprojplanes: Option<&str>,
    context: &OutlierContext<'_>,
) -> Result<DomainGridderOverride, OutlierProblem> {
    let (main_kind, main_wplanes) = match &context.request.gridder {
        Gridder::Standard { .. } => (GridderKind::Standard, Some(1)),
        Gridder::Wproject { wprojplanes, .. } => {
            (GridderKind::Wproject, wprojplanes.map(NonZeroUsize::get))
        }
        Gridder::Mosaic { .. } => (GridderKind::Mosaic, None),
        Gridder::Awproject(_) => (GridderKind::Awproject, None),
        Gridder::Awp2 { .. } => (GridderKind::Awp2, None),
    };
    let gridder_value = raw_gridder.map(trim_string).filter(|v| !v.is_empty());
    let outlier_kind = match gridder_value {
        None => main_kind,
        Some(value) => match value.to_ascii_lowercase().as_str() {
            "standard" | "gridft" | "ft" => GridderKind::Standard,
            "wproject" | "wprojectft" | "widefield" => GridderKind::Wproject,
            "mosaic" | "mosaicft" | "ftmosaic" => GridderKind::Mosaic,
            "awproject" | "awprojectft" => GridderKind::Awproject,
            "awp2" => GridderKind::Awp2,
            _ => {
                return Err(OutlierProblem::InvalidField {
                    ordinal,
                    key: "gridder",
                    value: value.to_string(),
                    reason: "unsupported gridder name".to_string(),
                });
            }
        },
    };
    let planes_value = raw_wprojplanes.map(trim_string).filter(|v| !v.is_empty());
    let parsed_planes = planes_value
        .map(|value| parse_wprojplanes(ordinal, value))
        .transpose()?;

    if !main_kind.is_direction_independent() || !outlier_kind.is_direction_independent() {
        if outlier_kind != main_kind {
            return Err(OutlierProblem::HeterogeneousField {
                ordinal,
                key: "gridder",
                value: outlier_kind.label().to_string(),
                main: main_kind.label().to_string(),
            });
        }
        if parsed_planes.is_some() {
            return Err(OutlierProblem::HeterogeneousField {
                ordinal,
                key: "wprojplanes",
                value: planes_value.unwrap_or("").to_string(),
                main: main_kind.label().to_string(),
            });
        }
        return Ok(DomainGridderOverride::Inherit);
    }

    if outlier_kind == GridderKind::Standard {
        return Ok(match main_kind {
            GridderKind::Standard => DomainGridderOverride::Inherit,
            GridderKind::Wproject => DomainGridderOverride::Standard,
            _ => unreachable!("direction-dependent handled above"),
        });
    }

    // Effective outlier_kind == GridderKind::Wproject.
    let effective_planes: Option<usize> = match parsed_planes {
        Some(explicit) => explicit,
        None => main_wplanes,
    };
    if effective_planes == Some(1) {
        return Ok(match main_kind {
            GridderKind::Standard => DomainGridderOverride::Inherit,
            GridderKind::Wproject => DomainGridderOverride::Standard,
            _ => unreachable!("direction-dependent handled above"),
        });
    }
    if main_kind == GridderKind::Wproject && effective_planes == main_wplanes {
        return Ok(DomainGridderOverride::Inherit);
    }
    let count = match effective_planes {
        None => None,
        Some(n) => Some(
            NonZeroUsize::new(n).ok_or_else(|| OutlierProblem::InvalidField {
                ordinal,
                key: "wprojplanes",
                value: planes_value.unwrap_or("").to_string(),
                reason: "expected -1 or positive integer".to_string(),
            })?,
        ),
    };
    let contract = specification::w_projection(count, context.frequency_range, context.w_range)
        .map_err(|error| OutlierProblem::InvalidField {
            ordinal,
            key: "wprojplanes",
            value: planes_value.unwrap_or("").to_string(),
            reason: error.to_string(),
        })?;
    Ok(DomainGridderOverride::WProjection(contract))
}

fn parse_wprojplanes(ordinal: usize, value: &str) -> Result<Option<usize>, OutlierProblem> {
    let parsed = value
        .parse::<i64>()
        .map_err(|_| OutlierProblem::InvalidField {
            ordinal,
            key: "wprojplanes",
            value: value.to_string(),
            reason: "expected -1 or a positive integer".to_string(),
        })?;
    if parsed == -1 {
        Ok(None)
    } else if parsed >= 1 {
        Ok(Some(parsed as usize))
    } else {
        Err(OutlierProblem::InvalidField {
            ordinal,
            key: "wprojplanes",
            value: value.to_string(),
            reason: "expected -1 or a positive integer".to_string(),
        })
    }
}

/// `imsize`: one size for both axes, or x and y.
fn parse_size(text: &str) -> Result<[usize; 2], OutlierProblem> {
    let values = parse_list(text)
        .into_iter()
        .map(|value| value.parse::<usize>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| OutlierProblem::ImageSize)?;
    match values.as_slice() {
        [size] if *size > 0 => Ok([*size; 2]),
        [width, height] if *width > 0 && *height > 0 => Ok([*width, *height]),
        _ => Err(OutlierProblem::ImageSize),
    }
}

/// `cell`: one cell for both axes, or x and y.
fn parse_cell(text: &str) -> Result<[f64; 2], OutlierProblem> {
    let values = parse_list(text)
        .into_iter()
        .map(|value| parse_arcsec(&value))
        .collect::<Result<Vec<_>, _>>()?;
    let valid = |cell: &f64| cell.is_finite() && *cell > 0.0;
    match values.as_slice() {
        [cell] if valid(cell) => Ok([*cell; 2]),
        [x, y] if valid(x) && valid(y) => Ok([*x, *y]),
        _ => Err(OutlierProblem::Cell),
    }
}

fn parse_arcsec(text: &str) -> Result<f64, OutlierProblem> {
    let trimmed = trim_string(text);
    if trimmed.is_empty() {
        return Err(OutlierProblem::CellValue {
            text: text.to_string(),
        });
    }
    if let Ok(number) = trimmed.parse::<f64>() {
        return Ok(number);
    }
    let quantity = Quantity::from_str(trimmed).map_err(|_| OutlierProblem::CellValue {
        text: text.to_string(),
    })?;
    let arcsec = Unit::from_str("arcsec").expect("arcsec unit");
    if quantity.unit().name().is_empty() {
        return Ok(quantity.value());
    }
    quantity
        .get_value_in(&arcsec)
        .map_err(|_| OutlierProblem::CellValue {
            text: text.to_string(),
        })
}

/// A `circle[[xpix,ypix],rpix]` mask over `image_size` (x, y) pixels,
/// x-major as reconstruction masks are.
fn circle_mask(text: &str, image_size: [usize; 2]) -> Result<DomainMask, OutlierProblem> {
    let compact = trim_string(text)
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    let (centre, radius) = compact
        .strip_prefix("circle[[")
        .and_then(|value| value.strip_suffix(']'))
        .and_then(|body| body.split_once("],"))
        .ok_or(OutlierProblem::MaskSyntax)?;
    let (x, y) = centre.split_once(',').ok_or(OutlierProblem::MaskSyntax)?;
    let centre = [parse_pixels(x)?, parse_pixels(y)?];
    let radius = parse_pixels(radius)?;
    if radius < 0.0
        || centre
            .iter()
            .zip(image_size)
            .any(|(value, side)| *value < 0.0 || *value >= side as f64)
    {
        return Err(OutlierProblem::MaskOutside);
    }
    let [nx, ny] = image_size;
    let support_len = nx.checked_mul(ny).ok_or(OutlierProblem::ImageSize)?;
    let support = raster_pixel_circle(centre, radius, image_size, support_len);
    Ok(DomainMask::PixelSupport {
        planes: casa_imaging_deconvolution::MaskPlanes::SHARED,
        support: support.into(),
    })
}

/// CASA's CRTF circle becomes a casacore `LCEllipsoid` at single precision.
/// Its bounding box and each horizontal span allow a small radius-dependent
/// rounding margin. A scan line beyond the vertical radius stays empty.
fn raster_pixel_circle(
    centre: [f64; 2],
    radius: f64,
    image_size: [usize; 2],
    support_len: usize,
) -> Vec<bool> {
    let [_, ny] = image_size;
    let r = radius as f32;
    let radius_squared = r * r;
    if radius_squared == 0.0 || !radius_squared.is_finite() {
        // Keep the geometric limit for a point or a radius outside the
        // finite squared range of the lattice routine.
        return (0..support_len)
            .map(|index| {
                let dx = (index / ny) as f64 - centre[0];
                let dy = (index % ny) as f64 - centre[1];
                dx * dx + dy * dy <= radius * radius
            })
            .collect();
    }

    let epsilon = 10.0_f32.powi((2.0 * r).log10() as i32 - 5);
    let centre = centre.map(|coordinate| coordinate as f32);
    let lower = centre.map(|coordinate| (coordinate - r + 1.0 - epsilon) as usize);
    let upper = std::array::from_fn::<_, 2, _>(|axis| {
        ((centre[axis] + r + epsilon) as usize).min(image_size[axis] - 1)
    });
    let mut support = vec![false; support_len];
    if lower.iter().zip(upper).any(|(&lo, hi)| lo > hi) {
        return support;
    }
    let [cx, cy] = std::array::from_fn(|axis| centre[axis] - lower[axis] as f32);
    let inside = centre
        .iter()
        .zip(image_size)
        .all(|(&coordinate, side)| coordinate <= (side - 1) as f32);
    let last_column = (upper[0] - lower[0]) as isize;
    for y in lower[1]..=upper[1] {
        let delta_y = cy - (y - lower[1]) as f32;
        let dy = delta_y / r;
        let vertical = if y != lower[1] {
            dy * dy
        } else if inside {
            let distance = cy.max(0.0) / r;
            distance * distance
        } else {
            delta_y * delta_y / radius_squared
        };
        let remaining = 1.0 - vertical;
        if remaining < 0.0 {
            continue;
        }
        let half_width = if inside {
            (remaining * radius_squared).sqrt() + epsilon
        } else {
            r * remaining.sqrt()
        };
        let first = ((cx - half_width + 1.0 - epsilon) as isize).max(0);
        let last = ((cx + half_width + epsilon) as isize).min(last_column);
        for x in first..=last {
            support[(lower[0] + x as usize) * ny + y] = true;
        }
    }
    support
}

fn parse_pixels(text: &str) -> Result<f64, OutlierProblem> {
    text.strip_suffix("pix")
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .ok_or(OutlierProblem::MaskSyntax)
}

fn parse_list(text: &str) -> Vec<String> {
    text.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .split(',')
        .map(trim_string)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn trim_string(value: &str) -> &str {
    value
        .trim()
        .trim_matches(',')
        .trim()
        .trim_matches(|character| character == '"' || character == '\'')
        .trim()
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::frequency::FrequencyRef;
    use serde_json::json;

    fn test_axis() -> ImageSpectralCoordinate {
        ImageSpectralCoordinate {
            frequency_reference: FrequencyRef::LSRK,
            reference_frequency_hz: 1.4e9,
            increment_hz: 1.0e6,
            rest_frequency_hz: 0.0,
            channel_table_hz: None,
            additional_rest_frequencies_hz: Vec::new(),
            undefined_frame: false,
        }
    }

    fn test_request(overrides: serde_json::Value) -> ImagingRequest {
        let mut map = serde_json::Map::new();
        map.insert("vis".into(), json!("test.ms"));
        map.insert("imagename".into(), json!("main"));
        map.insert("imsize".into(), json!([100, 100]));
        map.insert("cell".into(), json!(["4arcsec", "4arcsec"]));
        if let Some(obj) = overrides.as_object() {
            for (k, v) in obj {
                map.insert(k.clone(), v.clone());
            }
        }
        let merged = crate::tclean::merge_tclean_defaults(&map);
        ImagingRequest::from_tclean(&merged).expect("build test request")
    }

    fn test_w_range() -> WRange {
        WRange {
            minimum_abs_m: 0.0,
            maximum_abs_m: 100.0,
            sum_squares_m2: 2_500.0,
            samples: 1,
        }
    }

    fn run_outliers(
        path: &Path,
        request: &ImagingRequest,
        channels: usize,
    ) -> Result<Vec<OutlierDomain>, PrepareError> {
        let axis = test_axis();
        let ctx = OutlierContext {
            request,
            spectral: &axis,
            channels,
            reference_frequency_hz: 1.4e9,
            frequency_range: [1.35e9, 1.45e9],
            w_range: test_w_range(),
        };
        read_outlier_domains(path, &ctx)
    }

    #[test]
    fn parses_casa_multifield_fixture_shape_and_circle_support() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(
            &path,
            "imagename='outlier'\nimsize=[80,80]\ncell=['8arcsec','8arcsec']\nphasecenter='J2000 19:58:40.895 +40.55.58.543'\nmask='circle[[40pix,40pix],10pix]'\n",
        )
        .expect("write outlier fixture");
        let req = test_request(json!({}));
        let domains = run_outliers(&path, &req, 1).expect("compile outlier");
        assert_eq!(domains.len(), 1);
        assert_eq!(domains[0].image_size, [80, 80]);
        assert_eq!(domains[0].cell_arcsec, [8.0, 8.0]);
        assert_eq!(domains[0].output, output_path("outlier", None));
        assert_eq!(
            domains[0].output,
            std::env::current_dir()
                .expect("the working directory")
                .join("outlier")
        );
        let DomainMask::PixelSupport { support, .. } = &domains[0].mask else {
            panic!("expected pixel support");
        };
        assert!(support[40 * 80 + 40]);
        assert!(!support[0]);
    }

    #[test]
    fn a_non_square_outlier_keeps_each_axis_and_masks_x_major() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(
            &path,
            "imagename='outlier'\nimsize=[60,40]\ncell=['8arcsec','6arcsec']\nphasecenter='J2000 19:58:40.895 +40.55.58.543'\nmask='circle[[50pix,10pix],3pix]'\n",
        )
        .expect("write outlier fixture");
        let req = test_request(json!({}));
        let domains = run_outliers(&path, &req, 1).expect("compile outlier");
        assert_eq!(domains[0].image_size, [60, 40]);
        assert_eq!(domains[0].cell_arcsec, [8.0, 6.0]);
        let DomainMask::PixelSupport { support, .. } = &domains[0].mask else {
            panic!("expected pixel support");
        };
        assert_eq!(support.len(), 60 * 40);
        // Pixel (x, y) is at x · ny + y; y-major indexing would put the
        // circle's centre at y · nx + x.
        assert!(support[50 * 40 + 10]);
        assert!(!support[10 * 60 + 50]);
        assert_eq!(support.iter().filter(|set| **set).count(), 29);
    }

    #[test]
    fn a_large_circle_preserves_casas_horizontal_boundary_pixels() {
        let size = [1024, 1024];
        let DomainMask::PixelSupport { support, .. } =
            circle_mask("circle[[512pix,512pix],275pix]", size).unwrap()
        else {
            panic!("expected pixel support");
        };

        assert_eq!(support.iter().filter(|set| **set).count(), 237_529);
        for x in [237, 787] {
            for y in [511, 512, 513] {
                assert!(support[x * size[1] + y], "({x}, {y})");
            }
            for y in [510, 514] {
                assert!(!support[x * size[1] + y], "({x}, {y})");
            }
        }
        assert!(!support[511 * size[1] + 237]);
    }

    #[test]
    fn a_scalar_outlier_size_and_cell_size_both_axes() {
        assert_eq!(parse_size("64").expect("size"), [64, 64]);
        assert_eq!(parse_cell("'2arcsec'").expect("cell"), [2.0, 2.0]);
        assert!((parse_cell("'1arcmin'").expect("arcmin")[0] - 60.0).abs() < 1e-12);
        assert!((parse_cell("'0.01deg'").expect("deg")[0] - 36.0).abs() < 1e-12);
        assert!((parse_cell("'500mas'").expect("mas")[0] - 0.5).abs() < 1e-12);
        assert_eq!(
            parse_cell("['1.5\"', '2.5']").expect("quote/bare"),
            [1.5, 2.5]
        );
        assert!(matches!(
            parse_size("[64,0]"),
            Err(OutlierProblem::ImageSize)
        ));
        assert!(matches!(
            parse_cell("['2arcsec','0arcsec']"),
            Err(OutlierProblem::Cell)
        ));
    }

    #[test]
    fn a_line_without_a_parameter_names_its_line() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(&path, "imagename='outlier'\n# a comment\nphasecenter\n")
            .expect("write outlier fixture");
        let req = test_request(json!({}));
        let Err(error) = run_outliers(&path, &req, 1) else {
            panic!("a line without '=' is refused");
        };
        assert!(
            matches!(
                error,
                PrepareError::OutlierFile {
                    problem: OutlierProblem::NotAPair { line: 3 },
                    ..
                }
            ),
            "{error}"
        );
    }

    #[test]
    fn outlier_inherits_pb_and_automask_and_pbmask_cuts_user_masks() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(
            &path,
            "imagename='out1'\nphasecenter='J2000 19:58:40 +40.55.58'\n",
        )
        .unwrap();

        let pb_req = test_request(json!({ "usemask": "pb", "pbmask": 0.2 }));
        let pb_domains = run_outliers(&path, &pb_req, 1).expect("pb inherit");
        assert_eq!(
            pb_domains[0].mask,
            within_primary_beam(DomainMask::FullPlane, 0.2)
        );

        let auto_req = test_request(json!({ "usemask": "auto-multithresh", "pbmask": 0.15 }));
        let auto_domains = run_outliers(&path, &auto_req, 1).expect("auto inherit");
        assert!(matches!(
            auto_domains[0].mask,
            DomainMask::AutoMultithresh { .. }
        ));

        // User box mask in outlier cut by pbmask > 0.
        std::fs::write(
            &path,
            "imagename='out_box'\nphasecenter='J2000 19:58:40 +40.55.58'\n\
             usemask='user'\nmask='box[[10pix,12pix],[20pix,24pix]]'\n",
        )
        .unwrap();
        let box_domains = run_outliers(&path, &auto_req, 1).expect("box under pbmask");
        assert_eq!(
            box_domains[0].mask,
            within_primary_beam(DomainMask::Boxes(vec![[10, 12, 20, 24]]), 0.15)
        );
    }

    #[test]
    fn outlier_supports_mtmfs_cube_deconvolvers_and_per_domain_gridders() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(
            &path,
            "imagename='out_wp'\nphasecenter='J2000 19:58:40 +40.55.58'\n\
             specmode='mfs'\ndeconvolver='mtmfs'\nnterms=2\nreffreq='1.4GHz'\n\
             gridder='wproject'\nwprojplanes=16\nweightlimit=\n",
        )
        .unwrap();
        let req = test_request(json!({
            "specmode": "mfs",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "reffreq": "1.4GHz",
            "gridder": "standard"
        }));
        let domains = run_outliers(&path, &req, 1).expect("mtmfs + wproject outlier");
        assert!(matches!(
            domains[0].gridder,
            DomainGridderOverride::WProjection(_)
        ));

        // Main is wproject, outlier reverts to standard.
        std::fs::write(
            &path,
            "imagename='out_std'\nphasecenter='J2000 19:58:40 +40.55.58'\n\
             gridder='standard'\n",
        )
        .unwrap();
        let wp_req = test_request(json!({ "gridder": "wproject", "wprojplanes": 8 }));
        let domains = run_outliers(&path, &wp_req, 1).expect("wproject main + standard outlier");
        assert_eq!(domains[0].gridder, DomainGridderOverride::Standard);
    }

    #[test]
    fn outlier_rejects_heterogeneous_modes_and_gridders() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        let req = test_request(json!({
            "specmode": "mfs",
            "deconvolver": "hogbom",
            "gridder": "standard"
        }));
        for (line, expected_key) in [
            ("specmode='cube'", "specmode"),
            ("deconvolver='clark'", "deconvolver"),
            ("gridder='mosaic'", "gridder"),
            ("reffreq='2.0GHz'", "reffreq"),
        ] {
            std::fs::write(
                &path,
                format!("imagename='bad'\nphasecenter='J2000 19:58:40 +40.55.58'\n{line}\n"),
            )
            .unwrap();
            let err = run_outliers(&path, &req, 1).expect_err(line);
            assert!(
                matches!(
                    err,
                    PrepareError::OutlierFile {
                        problem: OutlierProblem::HeterogeneousField { key, .. },
                        ..
                    } if key == expected_key
                ),
                "{line}: {err}"
            );
        }
    }

    #[test]
    fn outlier_parses_ranged_crtf_mask_and_rejects_unquoted_equals() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("outlier.txt");
        std::fs::write(
            &path,
            "imagename='out_crtf'\nphasecenter='J2000 19:58:40 +40.55.58'\n\
             specmode='cube'\nmask='box[[10pix,10pix],[12pix,12pix]], range=[1.4GHz,1.402GHz]'\n",
        )
        .unwrap();
        let req = test_request(json!({ "specmode": "cube", "nchan": 4 }));
        let domains = run_outliers(&path, &req, 4).expect("ranged CRTF outlier mask");
        assert!(matches!(domains[0].mask, DomainMask::ChannelBoxes(_)));

        std::fs::write(
            &path,
            "imagename='bad'\nphasecenter='J2000 19:58:40 +40.55.58'\nimsize=64 foo=1\n",
        )
        .unwrap();
        let err = run_outliers(&path, &req, 4).expect_err("unquoted '='");
        assert!(matches!(
            err,
            PrepareError::OutlierFile {
                problem: OutlierProblem::SeveralEquals { line: 3 },
                ..
            }
        ));
    }
}
