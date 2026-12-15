// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared selection, quantity, and CASA task-history helpers for spatial and spectral image tasks.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use casa_core::quanta::Quantity;
use casa_core::{RecordValue, Value};
use casa_images::ImageError;

use crate::analysis::imsubimage::SubimageRegion;
use crate::tool::ImageToolError;

/// Region argument accepted by CASA image tasks (string path/CRTF/saved name or region record).
#[derive(Debug, Clone, Default)]
pub enum TaskRegion {
    /// No explicit region selected.
    #[default]
    None,
    /// CRTF file path, inline CRTF text, or saved region specification.
    Text(String),
    /// Region dictionary serialized as a casacore `RecordValue`.
    Record(RecordValue),
}

impl TaskRegion {
    /// Convert to a [`SubimageRegion`] view when non-empty.
    #[must_use]
    pub fn as_subimage_region(&self) -> Option<SubimageRegion<'_>> {
        match self {
            Self::None => None,
            Self::Text(text) if text.trim().is_empty() => None,
            Self::Text(text) => Some(SubimageRegion::Text(text.trim())),
            Self::Record(record) if record.is_empty() => None,
            Self::Record(record) => Some(SubimageRegion::Record(record)),
        }
    }

    /// Format this region for CASA history logging.
    #[must_use]
    pub fn history_repr(&self) -> String {
        match self {
            Self::None => "''".into(),
            Self::Text(text) => format!("{text:?}"),
            Self::Record(record) if record.is_empty() => "{}".into(),
            Self::Record(_) => "{...}".into(),
        }
    }
}

/// Convert an [`ImageToolError`] into an [`ImageError`].
pub(crate) fn tool_error(err: ImageToolError) -> ImageError {
    ImageError::InvalidMetadata(err.to_string())
}

/// Return `Some(s)` when `s` is non-empty, or `None` otherwise.
#[must_use]
pub(crate) fn nonempty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

/// Parse a string or numeric quantity (`default_unit` used when `text` is a bare number).
///
/// # Errors
/// Returns an error if `text` is not a valid number or casacore quantity.
pub(crate) fn parse_quantity(text: &str, default_unit: &str) -> Result<Quantity, ImageError> {
    let trimmed = text.trim();
    if let Ok(value) = trimmed.parse::<f64>() {
        return Quantity::new(value, default_unit)
            .map_err(|e| ImageError::CasaSelection(e.to_string()));
    }
    Quantity::read(trimmed).map_err(|e| ImageError::CasaSelection(e.to_string()))
}

/// Convert a [`Value`] (string or quantity sub-record) into a [`Quantity`].
///
/// # Errors
/// Returns an error if `value` does not represent a valid quantity.
pub(crate) fn quantity_from_value(value: &Value) -> Result<Quantity, ImageError> {
    match value {
        Value::Scalar(casa_core::ScalarValue::String(text)) => Quantity::read(text)
            .map_err(|e| ImageError::CasaSelection(format!("Invalid quantity {text:?}: {e}"))),
        Value::Scalar(casa_core::ScalarValue::Int32(v)) => {
            Ok(Quantity::dimensionless(f64::from(*v)))
        }
        Value::Scalar(casa_core::ScalarValue::Int64(v)) => Ok(Quantity::dimensionless(*v as f64)),
        Value::Scalar(casa_core::ScalarValue::Float32(v)) => {
            Ok(Quantity::dimensionless(f64::from(*v)))
        }
        Value::Scalar(casa_core::ScalarValue::Float64(v)) => Ok(Quantity::dimensionless(*v)),
        Value::Record(rec) => {
            let val = match rec.get("value") {
                Some(Value::Scalar(casa_core::ScalarValue::Float64(v))) => *v,
                Some(Value::Scalar(casa_core::ScalarValue::Float32(v))) => f64::from(*v),
                Some(Value::Scalar(casa_core::ScalarValue::Int64(v))) => *v as f64,
                Some(Value::Scalar(casa_core::ScalarValue::Int32(v))) => f64::from(*v),
                _ => {
                    return Err(ImageError::CasaSelection(
                        "Quantity record must contain numeric 'value'".into(),
                    ));
                }
            };
            let unit = match rec.get("unit") {
                Some(Value::Scalar(casa_core::ScalarValue::String(u))) => u.as_str(),
                _ => "",
            };
            Quantity::new(val, unit).map_err(|e| ImageError::CasaSelection(e.to_string()))
        }
        _ => Err(ImageError::CasaSelection(
            "Unsupported quantity value type".into(),
        )),
    }
}

/// Append standard CASA two-line task history (`version: ...`, `<task>(...)`) to an image.
///
/// Matches CASA's `write_image_history` so `msgs[-2]` contains `"version"` and `msgs[-1]`
/// contains `<task>`.
pub(crate) fn append_task_history(path: &Path, task: &str, call: &str) -> Result<(), ImageError> {
    if path.as_os_str().is_empty() || !path.exists() {
        return Ok(());
    }
    let version = concat!("version: casa-rs ", env!("CARGO_PKG_VERSION")).to_owned();
    casa_images::add_image_history(path, task, &[version, call.to_owned()])
}

/// Append CASA task history to created image outputs whose base prefix yields `<prefix>_<index>`.
pub(crate) fn append_prefix_task_history(
    prefix: &str,
    started_at: SystemTime,
    task: &str,
    call: &str,
) -> Result<(), ImageError> {
    let trimmed = prefix.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let direct = Path::new(trimmed);
    if direct.is_dir() && is_modified_since(direct, started_at) {
        append_task_history(direct, task, call)?;
    }
    let mut index = 0usize;
    loop {
        let candidate = PathBuf::from(format!("{trimmed}_{index}"));
        if !candidate.is_dir() {
            if index == 0 {
                // Also probe suffix-less or 1-based? fitprofile writes 0..N.
                break;
            }
            break;
        }
        if is_modified_since(&candidate, started_at) {
            append_task_history(&candidate, task, call)?;
        }
        index += 1;
    }
    Ok(())
}

fn is_modified_since(path: &Path, started_at: SystemTime) -> bool {
    let Ok(meta) = path.metadata() else {
        return false;
    };
    let Ok(modified) = meta.modified() else {
        return true;
    };
    // Allow 2s filesystem timestamp granularity slack.
    modified
        .checked_add(std::time::Duration::from_secs(2))
        .is_none_or(|m| m >= started_at)
}

/// Resolved region handle produced from `(box, chans, stokes, region)` via `crate::regions::from_bcs`.
pub(crate) enum ResolvedRegion {
    None,
    SavedText(String),
    Record(RecordValue),
}

impl ResolvedRegion {
    pub(crate) fn as_subimage_region(&self) -> Option<SubimageRegion<'_>> {
        match self {
            Self::None => None,
            Self::SavedText(text) => Some(SubimageRegion::Text(text.as_str())),
            Self::Record(rec) => Some(SubimageRegion::Record(rec)),
        }
    }
}

/// Combine `(box, chans, stokes, region)` through `crate::regions::from_bcs`.
pub(crate) fn resolve_bcs_region(
    attached: &crate::tool::AttachedImage,
    box_pixels: &str,
    chans: &str,
    stokes: &str,
    stokes_control: &str,
    region: &TaskRegion,
) -> Result<ResolvedRegion, ImageError> {
    let box_t = box_pixels.trim();
    let chans_t = chans.trim();
    let stokes_t = stokes.trim();
    let empty_bcs = box_t.is_empty() && chans_t.is_empty() && stokes_t.is_empty();
    if empty_bcs {
        match region {
            TaskRegion::None => return Ok(ResolvedRegion::None),
            TaskRegion::Text(t) if t.trim().is_empty() => return Ok(ResolvedRegion::None),
            TaskRegion::Record(rec) if rec.is_empty() => return Ok(ResolvedRegion::None),
            TaskRegion::Record(rec) => return Ok(ResolvedRegion::Record(rec.clone())),
            _ => {}
        }
    }
    let handle = attached.lock();
    let csys = handle.coordinates().clone();
    let csys_rec = handle.coordinate_record();
    let shape = handle.shape().to_vec();
    drop(handle);

    let bcs_region = match region {
        TaskRegion::None => crate::regions::BcsRegion::None,
        TaskRegion::Text(t) if t.trim().is_empty() => crate::regions::BcsRegion::None,
        TaskRegion::Text(t) => crate::regions::BcsRegion::Text(t.trim()),
        TaskRegion::Record(rec) if rec.is_empty() => crate::regions::BcsRegion::None,
        TaskRegion::Record(rec) => crate::regions::BcsRegion::Record(rec),
    };
    let options = crate::regions::FromBcsOptions {
        box_pixels: box_t,
        chans: chans_t,
        stokes: stokes_t,
        stokes_control,
        region: bcs_region,
    };
    match crate::regions::from_bcs(&csys, Some(&csys_rec), &shape, &options) {
        Ok(rec) => Ok(ResolvedRegion::Record(rec)),
        Err(err) => {
            if empty_bcs && let TaskRegion::Text(text) = region {
                let trimmed = text.trim();
                if !trimmed.is_empty()
                    && !trimmed.contains(['\n', '[', ':', '/'])
                    && !Path::new(trimmed).exists()
                {
                    return Ok(ResolvedRegion::SavedText(trimmed.to_owned()));
                }
            }
            Err(err)
        }
    }
}

/// Resolve CASA `chans` specification to 0-based channel indices using `crate::regions::selected_channels`.
pub(crate) fn selected_channel_indices(
    attached: &crate::tool::AttachedImage,
    specification: &str,
) -> Result<Vec<i64>, ImageError> {
    let spec = specification.trim();
    if spec.is_empty() {
        return Ok(Vec::new());
    }
    let handle = attached.lock();
    let csys = handle.coordinates().clone();
    let shape = handle.shape().to_vec();
    drop(handle);
    let channels = crate::regions::selected_channels(&csys, &shape, spec)?;
    Ok(channels.into_iter().map(i64::from).collect())
}
