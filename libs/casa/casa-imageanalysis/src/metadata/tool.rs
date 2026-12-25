// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stateful `imagemetadata` (`imd`) tool holding an open image handle for cached reads
//! and batched metadata persistence.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use casa_coordinates::CoordinateType;
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_images::{AnyPagedImage, ImageError, ImageHistoryEntry, append_image_history_entries};

use crate::analysis::{
    ImageExtrema, ImageHeaderSummary, ImheadEdit, ImheadValue, RestoringBeamSummary, StagedEdit,
    custom_value_from_paged, extrema_from_open_image, imhead, imhead_axis_index,
    imhead_custom_value, imhead_extrema, imhead_is_custom_key, imhead_list_log,
    summary_from_paged_image, validate_imhead_image,
};

/// Result of [`ImageMetaDataTool::list`].
#[derive(Debug, Clone)]
pub struct MetaDataListOutcome {
    /// Flat CASA metadata dictionary (`bunit`, `cdelt*`, `crval*`, `crpix*`, `ctype*`, `cunit*`, ...).
    pub record: RecordValue,
    /// Log lines produced when `verbose == true`.
    pub logs: Vec<String>,
}

struct OpenState {
    path: PathBuf,
    source: Source,
    summary: Option<ImageHeaderSummary>,
    // A scan that found no extrema is cached too. Text-only edits keep this result.
    extrema: Option<Option<ImageExtrema>>,
}

enum Source {
    Fits,
    Paged(PagedState),
}

struct PagedState {
    image: Box<AnyPagedImage>,
    dirty: bool,
    pending_history: Vec<ImageHistoryEntry>,
}

impl PagedState {
    fn flush(&mut self, path: &Path) -> Result<(), ImageError> {
        if self.dirty {
            self.image.save()?;
            self.dirty = false;
        }
        if !self.pending_history.is_empty() {
            append_image_history_entries(path, &self.pending_history)?;
            self.pending_history.clear();
        }
        Ok(())
    }
}

impl OpenState {
    fn summary(&mut self, with_extrema: bool) -> Result<&ImageHeaderSummary, ImageError> {
        let header = match &mut self.summary {
            Some(header) => header,
            slot @ None => slot.insert(match &self.source {
                Source::Fits => imhead(&self.path)?,
                Source::Paged(paged) => summary_from_paged_image(&self.path, &paged.image)?,
            }),
        };
        if with_extrema && header.extrema.is_none() {
            let extrema = match &mut self.extrema {
                Some(cached) => cached,
                slot @ None => slot.insert(match &self.source {
                    Source::Fits => imhead_extrema(&self.path)?,
                    Source::Paged(paged) => extrema_from_open_image(&paged.image)?,
                }),
            };
            header.extrema = extrema.clone().map(Box::new);
        }
        Ok(header)
    }

    fn edit(&mut self, mode: &str, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        let Source::Paged(paged) = &mut self.source else {
            return Err(ImageError::InvalidMetadata(
                "This image is not writable; metadata may not be modified in it.".into(),
            ));
        };
        let lower = key.to_ascii_lowercase();
        let edit = ImheadEdit::for_tool(mode, key, &lower).ok_or_else(|| {
            let operation = match mode {
                "put" => "modified via imagemetadata.set",
                "add" => "added via imagemetadata.add",
                _ => "removed via imagemetadata.remove",
            };
            ImageError::InvalidMetadata(format!("Keyword {key} cannot be {operation}"))
        })?;
        match edit.stage(&mut paged.image, value)? {
            StagedEdit::Unchanged => {}
            StagedEdit::Changed(origin, message) => {
                let entry = ImageHistoryEntry {
                    time_mjd_seconds: ImageHistoryEntry::current_time()?,
                    priority: "INFO".into(),
                    location: format!("::{origin}"),
                    message,
                };
                paged.dirty = true;
                if !edit.is_custom() {
                    self.summary = None;
                }
                paged.pending_history.push(entry);
            }
            StagedEdit::Persist { invalidate_extrema } => {
                paged.flush(&self.path)?;
                let (summary, _) = edit.apply(&self.path, value)?;
                *paged.image = AnyPagedImage::open(&self.path)?;
                self.summary = Some(summary);
                if invalidate_extrema {
                    self.extrema = None;
                }
            }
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
        let (source, summary) = if path.is_file() {
            validate_imhead_image(path)?;
            (Source::Fits, None)
        } else {
            let image = AnyPagedImage::open(path)?;
            let summary = summary_from_paged_image(path, &image)?;
            let paged = PagedState {
                image: Box::new(image),
                dirty: false,
                pending_history: Vec::new(),
            };
            (Source::Paged(paged), Some(summary))
        };
        *self.inner.get_mut().unwrap() = Some(OpenState {
            path: path.to_path_buf(),
            source,
            summary,
            extrema: None,
        });
        Ok(())
    }

    /// Flush pending edits and close the attached image (`imd.close`).
    pub fn close(&mut self) {
        if let Some(OpenState {
            path,
            source: Source::Paged(mut paged),
            ..
        }) = self.inner.get_mut().unwrap().take()
        {
            let _ = paged.flush(&path);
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
            .map(|st| st.path.clone())
    }

    /// Return all standard metadata fields as a casacore [`RecordValue`] (`imd.list`).
    pub fn list(&self, verbose: bool) -> Result<MetaDataListOutcome, ImageError> {
        let mut guard = self.inner.lock().unwrap();
        let state = guard.as_mut().ok_or_else(not_attached)?;
        let summary = state.summary(true)?;
        let record = build_list_record(summary);
        let logs = if verbose {
            imhead_list_log(summary)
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
            return match &state.source {
                Source::Fits => imhead_custom_value(&state.path, key),
                Source::Paged(paged) => custom_value_from_paged(&paged.image, key),
            };
        }
        let with_extrema = matches!(
            key.to_ascii_lowercase().as_str(),
            "datamin" | "datamax" | "minpixpos" | "maxpixpos" | "minpos" | "maxpos"
        );
        get_standard_value(state.summary(with_extrema)?, key)
    }

    /// Modify an existing or standard metadata key (`imd.set`).
    pub fn set(&self, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        self.edit("put", key, value)
    }

    /// Add a new metadata key or restoring beam (`imd.add`).
    pub fn add(&self, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        self.edit("add", key, value)
    }

    /// Remove a metadata key, restoring beam, or mask (`imd.remove`).
    pub fn remove(&self, key: &str, value: Option<&ImheadValue>) -> Result<(), ImageError> {
        // Only masks use a deletion value. A missing or non-string value removes all.
        let empty = ImheadValue::String(String::new());
        let name = value
            .filter(|v| matches!(v, ImheadValue::String(_)))
            .unwrap_or(&empty);
        self.edit("del", key, name)
    }

    fn edit(&self, mode: &str, key: &str, value: &ImheadValue) -> Result<(), ImageError> {
        let mut guard = self.inner.lock().unwrap();
        guard
            .as_mut()
            .ok_or_else(not_attached)?
            .edit(mode, key, value)
    }
}

fn not_attached() -> ImageError {
    ImageError::InvalidMetadata("ImageMetaData object has no attached image".into())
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
