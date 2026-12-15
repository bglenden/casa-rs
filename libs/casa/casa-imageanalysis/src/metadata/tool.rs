// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stateful `imagemetadata` (`imd`) tool holding an open image handle for cached reads
//! and batched metadata persistence.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use casa_coordinates::CoordinateType;
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_images::{AnyPagedImage, ImageError, ImageHistoryEntry, append_image_history_entries};

use super::extrema::extrema_from_open_image;
use super::summary::{
    custom_value_from_paged, edit_beam_in_memory, edit_custom_value_in_memory,
    edit_string_in_memory, summary_from_paged_image,
};
use crate::analysis::{
    ImageExtrema, ImageHeaderSummary, ImheadValue, RestoringBeamSummary, imhead, imhead_add_delete,
    imhead_add_rest_frequency, imhead_axis_index, imhead_change_beam, imhead_custom_value,
    imhead_custom_value_change, imhead_extrema, imhead_is_custom_key, imhead_list_log,
    imhead_put_axis_name, imhead_put_axis_quantity, imhead_put_axis_unit,
    imhead_put_direction_reference, imhead_put_observation_date, imhead_put_projection,
    imhead_put_reference_pixel, imhead_put_rest_frequency, imhead_put_spectral_reference,
    validate_imhead_image,
};

/// Result of [`ImageMetaDataTool::list`].
#[derive(Debug, Clone)]
pub struct MetaDataListOutcome {
    /// Flat CASA metadata dictionary (`bunit`, `cdelt*`, `crval*`, `crpix*`, `ctype*`, `cunit*`, ...).
    pub record: RecordValue,
    /// Log lines produced when `verbose == true`.
    pub logs: Vec<String>,
}

enum OpenState {
    Fits {
        path: PathBuf,
        summary: Option<ImageHeaderSummary>,
        extrema: Option<Option<ImageExtrema>>,
    },
    Paged {
        path: PathBuf,
        image: Box<AnyPagedImage>,
        summary: Option<ImageHeaderSummary>,
        extrema: Option<Option<ImageExtrema>>,
        dirty: bool,
        pending_history: Vec<ImageHistoryEntry>,
    },
}

impl OpenState {
    fn path(&self) -> &Path {
        match self {
            Self::Fits { path, .. } | Self::Paged { path, .. } => path,
        }
    }

    fn ensure_summary(&mut self) -> Result<ImageHeaderSummary, ImageError> {
        match self {
            Self::Fits { path, summary, .. } => {
                if let Some(s) = summary {
                    return Ok(s.clone());
                }
                let built = imhead(path)?;
                *summary = Some(built.clone());
                Ok(built)
            }
            Self::Paged {
                path,
                image,
                summary,
                ..
            } => {
                if let Some(s) = summary {
                    return Ok(s.clone());
                }
                let built = summary_from_paged_image(path, image)?;
                *summary = Some(built.clone());
                Ok(built)
            }
        }
    }

    fn ensure_extrema(&mut self) -> Result<Option<ImageExtrema>, ImageError> {
        match self {
            Self::Fits { path, extrema, .. } => {
                if let Some(cached) = extrema {
                    return Ok(cached.clone());
                }
                let val = imhead_extrema(path)?;
                *extrema = Some(val.clone());
                Ok(val)
            }
            Self::Paged {
                path,
                image,
                extrema,
                ..
            } => {
                if let Some(cached) = extrema {
                    return Ok(cached.clone());
                }
                let val = extrema_from_open_image(path, image)?;
                *extrema = Some(val.clone());
                Ok(val)
            }
        }
    }

    fn flush(&mut self) -> Result<(), ImageError> {
        let Self::Paged {
            path,
            image,
            dirty,
            pending_history,
            ..
        } = self
        else {
            return Ok(());
        };
        if *dirty {
            image.save()?;
            *dirty = false;
        }
        if !pending_history.is_empty() {
            append_image_history_entries(path, pending_history)?;
            pending_history.clear();
        }
        Ok(())
    }
}

/// Stateful CASA `imagemetadata` (`imd`) tool engine.
#[derive(Default)]
pub struct ImageMetaDataTool {
    inner: Mutex<Option<OpenState>>,
}

impl fmt::Debug for ImageMetaDataTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ImageMetaDataTool")
            .field("path", &self.path())
            .finish()
    }
}

impl Drop for ImageMetaDataTool {
    fn drop(&mut self) {
        self.close();
    }
}

impl ImageMetaDataTool {
    /// Create a closed `ImageMetaDataTool`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open an image (CASA paged image or read-only FITS file) for metadata inspection/editing.
    pub fn open(&mut self, infile: impl AsRef<Path>) -> Result<(), ImageError> {
        self.close();
        let path = infile.as_ref();
        let state = if path.is_file() {
            validate_imhead_image(path)?;
            OpenState::Fits {
                path: path.to_path_buf(),
                summary: None,
                extrema: None,
            }
        } else {
            let image = AnyPagedImage::open(path)?;
            let summary = summary_from_paged_image(path, &image)?;
            OpenState::Paged {
                path: path.to_path_buf(),
                image: Box::new(image),
                summary: Some(summary),
                extrema: None,
                dirty: false,
                pending_history: Vec::new(),
            }
        };
        *self.inner.get_mut().unwrap() = Some(state);
        Ok(())
    }

    /// Flush pending edits and close the attached image (`imd.close`).
    pub fn close(&mut self) {
        if let Some(mut state) = self.inner.get_mut().unwrap().take() {
            let _ = state.flush();
        }
    }

    /// Flush pending edits and release resources (`imd.done`).
    pub fn done(&mut self) {
        self.close();
    }

    /// Return the currently attached image path, if any.
    #[must_use]
    pub fn path(&self) -> Option<PathBuf> {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map(|st| st.path().to_path_buf())
    }

    /// Return all standard metadata fields as a casacore [`RecordValue`] (`imd.list`).
    pub fn list(&self, verbose: bool) -> Result<MetaDataListOutcome, ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        let mut summary = state.ensure_summary()?;
        if summary.extrema.is_none() {
            summary.extrema = state.ensure_extrema()?.map(Box::new);
        }
        let record = build_list_record(&summary);
        let logs = if verbose {
            imhead_list_log(&summary)
        } else {
            Vec::new()
        };
        Ok(MetaDataListOutcome { record, logs })
    }

    /// Read a single metadata key (`imd.get`).
    pub fn get(&self, key: &str) -> Result<Value, ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        if imhead_is_custom_key(key) {
            return match state {
                OpenState::Fits { path, .. } => imhead_custom_value(path, key),
                OpenState::Paged { image, .. } => custom_value_from_paged(image, key),
            };
        }
        let mut summary = state.ensure_summary()?;
        let lower = key.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "datamin" | "datamax" | "minpixpos" | "maxpixpos" | "minpos" | "maxpos"
        ) && summary.extrema.is_none()
        {
            summary.extrema = state.ensure_extrema()?.map(Box::new);
        }
        get_standard_value(&summary, key)
    }

    /// Modify an existing or standard metadata key (`imd.set`).
    pub fn set(&self, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        let (path, image, summary, extrema, dirty, pending_history) = require_paged_mut(state)?;

        if imhead_is_custom_key(key) {
            if let Some(entry) = edit_custom_value_in_memory(image, "put", key, value)? {
                *dirty = true;
                pending_history.push(entry);
                return Ok(());
            }
            return delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                false,
                |p| imhead_custom_value_change(p, "put", key, value),
            );
        }
        let lower = key.to_ascii_lowercase();
        match lower.as_str() {
            "beammajor" | "beamminor" | "beampa" | "bmaj" | "bmin" | "bpa" => {
                if let Some(entry) = edit_beam_in_memory(image, "put", key, value)? {
                    *dirty = true;
                    *summary = None;
                    pending_history.push(entry);
                    return Ok(());
                }
                delegate_reload(
                    path,
                    image,
                    summary,
                    extrema,
                    dirty,
                    pending_history,
                    false,
                    |p| imhead_change_beam(p, "put", key, value).map(|(s, _)| s),
                )
            }
            "bunit" | "object" | "observer" | "telescope" | "imtype" => {
                let text = as_string_or_err(key, value)?;
                let entry = edit_string_in_memory(image, "put", key, text)?;
                *dirty = true;
                *summary = None;
                pending_history.push(entry);
                Ok(())
            }
            "restfreq" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_rest_frequency(p, value),
            ),
            "reffreqtype" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_spectral_reference(p, "reffreqtype", value),
            ),
            "equinox" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_direction_reference(p, "equinox", value),
            ),
            "projection" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_projection(p, "projection", value),
            ),
            "date-obs" | "epoch" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_observation_date(p, &lower, value),
            ),
            _ if lower.starts_with("ctype") => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_axis_name(p, &lower, value),
            ),
            _ if lower.starts_with("cunit") => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_axis_unit(p, &lower, value),
            ),
            _ if lower.starts_with("crpix") => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_reference_pixel(p, &lower, value),
            ),
            _ if lower.starts_with("crval") || lower.starts_with("cdelt") => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_put_axis_quantity(p, &lower, value),
            ),
            _ => Err(ImageError::InvalidMetadata(format!(
                "Keyword {key} cannot be modified via imagemetadata.set"
            ))),
        }
    }

    /// Add a new metadata key or restoring beam (`imd.add`).
    pub fn add(&self, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        let (path, image, summary, extrema, dirty, pending_history) = require_paged_mut(state)?;

        if imhead_is_custom_key(key) {
            if let Some(entry) = edit_custom_value_in_memory(image, "add", key, value)? {
                *dirty = true;
                pending_history.push(entry);
                return Ok(());
            }
            return delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                false,
                |p| imhead_custom_value_change(p, "add", key, value),
            );
        }
        let lower = key.to_ascii_lowercase();
        match lower.as_str() {
            "beammajor" | "beamminor" | "beampa" | "bmaj" | "bmin" | "bpa" => {
                if let Some(entry) = edit_beam_in_memory(image, "add", key, value)? {
                    *dirty = true;
                    *summary = None;
                    pending_history.push(entry);
                    return Ok(());
                }
                delegate_reload(
                    path,
                    image,
                    summary,
                    extrema,
                    dirty,
                    pending_history,
                    false,
                    |p| imhead_change_beam(p, "add", key, value).map(|(s, _)| s),
                )
            }
            "restfreq" => delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                true,
                |p| imhead_add_rest_frequency(p, value),
            ),
            "bunit" | "object" | "observer" | "telescope" => {
                let text = as_string_or_err(key, value)?;
                let entry = edit_string_in_memory(image, "add", &lower, text)?;
                *dirty = true;
                *summary = None;
                pending_history.push(entry);
                Ok(())
            }
            _ => Err(ImageError::InvalidMetadata(format!(
                "Keyword {key} cannot be added via imagemetadata.add"
            ))),
        }
    }

    /// Remove a metadata key, restoring beam, or mask (`imd.remove`).
    pub fn remove(&self, key: &str, value: Option<&ImheadValue>) -> Result<(), ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        let (path, image, summary, extrema, dirty, pending_history) = require_paged_mut(state)?;

        if imhead_is_custom_key(key) {
            if let Some(entry) = edit_custom_value_in_memory(
                image,
                "del",
                key,
                value.unwrap_or(&ImheadValue::Unsupported),
            )? {
                *dirty = true;
                pending_history.push(entry);
                return Ok(());
            }
            return delegate_reload(
                path,
                image,
                summary,
                extrema,
                dirty,
                pending_history,
                false,
                |p| {
                    imhead_custom_value_change(
                        p,
                        "del",
                        key,
                        value.unwrap_or(&ImheadValue::Unsupported),
                    )
                },
            );
        }
        let lower = key.to_ascii_lowercase();
        match lower.as_str() {
            "beammajor" | "beamminor" | "beampa" | "bmaj" | "bmin" | "bpa" => {
                if let Some(entry) =
                    edit_beam_in_memory(image, "del", key, &ImheadValue::String(String::new()))?
                {
                    *dirty = true;
                    *summary = None;
                    pending_history.push(entry);
                }
                Ok(())
            }
            "masks" => {
                let mask_name = match value {
                    Some(ImheadValue::String(s)) => s.as_str(),
                    _ => "",
                };
                delegate_reload(
                    path,
                    image,
                    summary,
                    extrema,
                    dirty,
                    pending_history,
                    true,
                    |p| imhead_add_delete(p, "del", "masks", mask_name),
                )
            }
            "bunit" | "object" | "observer" | "telescope" => {
                let entry = edit_string_in_memory(image, "del", &lower, "")?;
                *dirty = true;
                *summary = None;
                pending_history.push(entry);
                Ok(())
            }
            _ => Err(ImageError::InvalidMetadata(format!(
                "Keyword {key} cannot be removed via imagemetadata.remove"
            ))),
        }
    }
}

fn not_attached() -> ImageError {
    ImageError::InvalidMetadata("ImageMetaData object has no attached image".into())
}

#[allow(clippy::type_complexity)]
fn require_paged_mut(
    state: &mut OpenState,
) -> Result<
    (
        &Path,
        &mut AnyPagedImage,
        &mut Option<ImageHeaderSummary>,
        &mut Option<Option<ImageExtrema>>,
        &mut bool,
        &mut Vec<ImageHistoryEntry>,
    ),
    ImageError,
> {
    match state {
        OpenState::Fits { .. } => Err(ImageError::InvalidMetadata(
            "This image is not writable; metadata may not be modified in it.".into(),
        )),
        OpenState::Paged {
            path,
            image,
            summary,
            extrema,
            dirty,
            pending_history,
        } => Ok((path, image, summary, extrema, dirty, pending_history)),
    }
}

#[allow(clippy::too_many_arguments)]
fn delegate_reload(
    path: &Path,
    image: &mut AnyPagedImage,
    summary: &mut Option<ImageHeaderSummary>,
    extrema: &mut Option<Option<ImageExtrema>>,
    dirty: &mut bool,
    pending_history: &mut Vec<ImageHistoryEntry>,
    invalidate_extrema: bool,
    op: impl FnOnce(&Path) -> Result<ImageHeaderSummary, ImageError>,
) -> Result<(), ImageError> {
    if *dirty {
        image.save()?;
        *dirty = false;
    }
    if !pending_history.is_empty() {
        append_image_history_entries(path, pending_history)?;
        pending_history.clear();
    }
    let updated = op(path)?;
    *image = AnyPagedImage::open(path)?;
    *summary = Some(updated);
    if invalidate_extrema {
        *extrema = None;
    }
    Ok(())
}

fn as_string_or_err<'a>(key: &str, value: &'a ImheadValue) -> Result<&'a str, ImageError> {
    match value {
        ImheadValue::String(s) => Ok(s.as_str()),
        _ => Err(ImageError::InvalidMetadata(format!(
            "{key} requires a string value"
        ))),
    }
}

fn qty_rec(value: f64, unit: &str) -> Value {
    Value::Record(RecordValue::new(vec![
        RecordField::new("unit", Value::Scalar(ScalarValue::String(unit.to_owned()))),
        RecordField::new("value", Value::Scalar(ScalarValue::Float64(value))),
    ]))
}

fn beam_rec(beam: &RestoringBeamSummary) -> Value {
    Value::Record(RecordValue::new(vec![
        RecordField::new("major", qty_rec(beam.major.value, &beam.major.unit)),
        RecordField::new("minor", qty_rec(beam.minor.value, &beam.minor.unit)),
        RecordField::new(
            "positionangle",
            qty_rec(
                beam.wrapped_position_angle.value,
                &beam.wrapped_position_angle.unit,
            ),
        ),
    ]))
}

fn build_list_record(summary: &ImageHeaderSummary) -> RecordValue {
    let mut fields = vec![
        RecordField::new(
            "bunit",
            Value::Scalar(ScalarValue::String(summary.units.clone())),
        ),
        RecordField::new(
            "date-obs",
            Value::Scalar(ScalarValue::String(summary.observation_date.clone())),
        ),
        RecordField::new(
            "imtype",
            Value::Scalar(ScalarValue::String(summary.image_type.clone())),
        ),
        RecordField::new(
            "masks",
            Value::Array(ArrayValue::from_string_vec(summary.masks.clone())),
        ),
        RecordField::new(
            "object",
            Value::Scalar(ScalarValue::String(summary.object_name.clone())),
        ),
        RecordField::new(
            "observer",
            Value::Scalar(ScalarValue::String(summary.observer.clone())),
        ),
        RecordField::new(
            "shape",
            Value::Array(ArrayValue::from_i32_vec(
                summary.shape.iter().map(|&n| n as i32).collect(),
            )),
        ),
        RecordField::new(
            "telescope",
            Value::Scalar(ScalarValue::String(summary.telescope.clone())),
        ),
    ];
    if let Some(frame) = &summary.direction_reference {
        fields.push(RecordField::new(
            "equinox",
            Value::Scalar(ScalarValue::String(frame.clone())),
        ));
    }
    if let Some(proj) = &summary.direction_projection {
        fields.push(RecordField::new(
            "projection",
            Value::Scalar(ScalarValue::String(proj.clone())),
        ));
    }
    if let Some(spec) = &summary.spectral {
        fields.push(RecordField::new(
            "reffreqtype",
            Value::Scalar(ScalarValue::String(spec.reference_frame.clone())),
        ));
        fields.push(RecordField::new(
            "restfreq",
            Value::Array(ArrayValue::from_f64_vec(spec.rest_frequencies.clone())),
        ));
    }
    if let Some(extrema) = &summary.extrema {
        fields.push(RecordField::new(
            "datamin",
            Value::Scalar(ScalarValue::Float64(extrema.min)),
        ));
        fields.push(RecordField::new(
            "datamax",
            Value::Scalar(ScalarValue::Float64(extrema.max)),
        ));
        fields.push(RecordField::new(
            "minpixpos",
            Value::Array(ArrayValue::from_i32_vec(
                extrema.min_position.iter().map(|&n| n as i32).collect(),
            )),
        ));
        fields.push(RecordField::new(
            "maxpixpos",
            Value::Array(ArrayValue::from_i32_vec(
                extrema.max_position.iter().map(|&n| n as i32).collect(),
            )),
        ));
        fields.push(RecordField::new(
            "minpos",
            Value::Scalar(ScalarValue::String(extrema.min_world.clone())),
        ));
        fields.push(RecordField::new(
            "maxpos",
            Value::Scalar(ScalarValue::String(extrema.max_world.clone())),
        ));
    }
    for (idx, axis) in summary.world_axes.iter().enumerate() {
        let num = idx + 1;
        fields.push(RecordField::new(
            format!("cdelt{num}"),
            Value::Scalar(ScalarValue::Float64(axis.increment)),
        ));
        fields.push(RecordField::new(
            format!("crval{num}"),
            Value::Scalar(ScalarValue::Float64(axis.reference_value)),
        ));
        fields.push(RecordField::new(
            format!("ctype{num}"),
            Value::Scalar(ScalarValue::String(axis.name.clone())),
        ));
        fields.push(RecordField::new(
            format!("cunit{num}"),
            Value::Scalar(ScalarValue::String(axis.unit.clone())),
        ));
    }
    for (idx, axis) in summary.axes.iter().enumerate() {
        fields.push(RecordField::new(
            format!("crpix{}", idx + 1),
            Value::Scalar(ScalarValue::Float64(axis.reference_pixel)),
        ));
    }
    if let Some(beam) = &summary.restoring_beam {
        fields.push(RecordField::new(
            "beammajor",
            qty_rec(beam.major.value, &beam.major.unit),
        ));
        fields.push(RecordField::new(
            "beamminor",
            qty_rec(beam.minor.value, &beam.minor.unit),
        ));
        fields.push(RecordField::new(
            "beampa",
            qty_rec(
                beam.wrapped_position_angle.value,
                &beam.wrapped_position_angle.unit,
            ),
        ));
    }
    if let Some(ppb) = &summary.per_plane_beams {
        let mut ppb_fields = Vec::with_capacity(ppb.beams.len() + 3);
        for (idx, beam) in ppb.beams.iter().enumerate() {
            ppb_fields.push(RecordField::new(format!("*{idx}"), beam_rec(beam)));
        }
        ppb_fields.push(RecordField::new(
            "median area beam",
            beam_rec(&ppb.beams[ppb.median_index]),
        ));
        ppb_fields.push(RecordField::new(
            "nChannels",
            Value::Scalar(ScalarValue::Int32(ppb.channels as i32)),
        ));
        ppb_fields.push(RecordField::new(
            "nStokes",
            Value::Scalar(ScalarValue::Int32(ppb.stokes as i32)),
        ));
        fields.push(RecordField::new(
            "perplanebeams",
            Value::Record(RecordValue::new(ppb_fields)),
        ));
    }
    RecordValue::new(fields)
}

fn get_standard_value(summary: &ImageHeaderSummary, key: &str) -> Result<Value, ImageError> {
    let lower = key.to_ascii_lowercase();
    match lower.as_str() {
        "bunit" => Ok(Value::Scalar(ScalarValue::String(summary.units.clone()))),
        "imtype" => Ok(Value::Scalar(ScalarValue::String(
            summary.image_type.clone(),
        ))),
        "object" => Ok(Value::Scalar(ScalarValue::String(
            summary.object_name.clone(),
        ))),
        "date-obs" | "epoch" => Ok(Value::Scalar(ScalarValue::String(
            summary.observation_date.clone(),
        ))),
        "observer" => Ok(Value::Scalar(ScalarValue::String(summary.observer.clone()))),
        "telescope" => Ok(Value::Scalar(ScalarValue::String(
            summary.telescope.clone(),
        ))),
        "equinox" => Ok(Value::Scalar(ScalarValue::String(
            summary.direction_reference.clone().unwrap_or_default(),
        ))),
        "projection" => Ok(Value::Scalar(ScalarValue::String(
            summary.direction_projection.clone().unwrap_or_default(),
        ))),
        "reffreqtype" => Ok(Value::Scalar(ScalarValue::String(
            summary
                .spectral
                .as_ref()
                .map_or_else(String::new, |s| s.reference_frame.clone()),
        ))),
        "restfreq" => {
            let spec = summary.spectral.as_ref().ok_or_else(|| {
                ImageError::InvalidMetadata(
                    "Image has no spectral axis so there is no rest frequency".into(),
                )
            })?;
            Ok(qty_rec(spec.rest_frequency, &spec.unit))
        }
        "masks" => Ok(Value::Array(ArrayValue::from_string_vec(
            summary.masks.clone(),
        ))),
        "shape" => Ok(Value::Array(ArrayValue::from_i32_vec(
            summary.shape.iter().map(|&n| n as i32).collect(),
        ))),
        "datamin" | "datamax" | "minpixpos" | "maxpixpos" | "minpos" | "maxpos" => {
            let extrema = summary.extrema.as_ref().ok_or_else(|| {
                ImageError::InvalidMetadata(format!("RecordInterface: field {lower} is unknown"))
            })?;
            Ok(match lower.as_str() {
                "datamin" => Value::Scalar(ScalarValue::Float64(extrema.min)),
                "datamax" => Value::Scalar(ScalarValue::Float64(extrema.max)),
                "minpixpos" => Value::Array(ArrayValue::from_i32_vec(
                    extrema.min_position.iter().map(|&n| n as i32).collect(),
                )),
                "maxpixpos" => Value::Array(ArrayValue::from_i32_vec(
                    extrema.max_position.iter().map(|&n| n as i32).collect(),
                )),
                "minpos" => Value::Scalar(ScalarValue::String(extrema.min_world.clone())),
                _ => Value::Scalar(ScalarValue::String(extrema.max_world.clone())),
            })
        }
        "beammajor" | "beamminor" | "beampa" | "bmaj" | "bmin" | "bpa" => {
            let beam = summary.restoring_beam.as_ref().ok_or_else(|| {
                ImageError::InvalidMetadata(if summary.has_multiple_beams {
                    "This image has multiple beams.".into()
                } else {
                    "This image has no beam(s).".into()
                })
            })?;
            let q = match lower.as_str() {
                "beammajor" | "bmaj" => &beam.major,
                "beamminor" | "bmin" => &beam.minor,
                _ => &beam.wrapped_position_angle,
            };
            Ok(qty_rec(q.value, &q.unit))
        }
        _ => axis_get_value(summary, key, &lower),
    }
}

fn axis_get_value(
    summary: &ImageHeaderSummary,
    key: &str,
    lower: &str,
) -> Result<Value, ImageError> {
    if let Some((prefix, suffix)) = lower
        .get(..5)
        .zip(lower.get(5..))
        .filter(|(p, _)| ["cdelt", "crpix", "crval", "ctype", "cunit"].contains(p))
        && let Some(idx) = imhead_axis_index(suffix).filter(|&i| i < summary.shape.len())
    {
        let axes = if prefix == "crpix" {
            &summary.axes
        } else {
            &summary.world_axes
        };
        let axis = axes
            .get(idx)
            .ok_or_else(|| ImageError::InvalidMetadata(format!("invalid axis keyword {key:?}")))?;
        return Ok(match prefix {
            "cdelt" => qty_rec(axis.increment, &axis.unit),
            "crpix" => Value::Scalar(ScalarValue::Float64(axis.reference_pixel)),
            "crval" if axis.coordinate_type == CoordinateType::Stokes.to_string() => {
                Value::Array(ArrayValue::from_string_vec(axis.stokes.clone()))
            }
            "crval" => qty_rec(axis.reference_value, &axis.unit),
            "ctype" => Value::Scalar(ScalarValue::String(axis.name.clone())),
            "cunit" => Value::Scalar(ScalarValue::String(axis.unit.clone())),
            _ => unreachable!(),
        });
    }
    Err(ImageError::InvalidMetadata(format!(
        "Unknown keyword {key}"
    )))
}
