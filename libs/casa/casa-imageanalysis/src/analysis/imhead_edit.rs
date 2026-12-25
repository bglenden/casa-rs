// SPDX-License-Identifier: LGPL-3.0-or-later

//! Persistent edits made by the imhead task. The metadata tool batches its own writes.

use super::edit_coordinates::{
    CoordinateField, imhead_add_rest_frequency, imhead_change_beam, imhead_put_axis_quantity,
    imhead_put_observation_date, imhead_put_reference_pixel, imhead_put_rest_frequency,
};
use super::edit_metadata::{
    custom_input, edit_beam, edit_custom_value, edit_string, imhead_change_string,
    imhead_custom_value_change, imhead_put_axis_text, imhead_remove_masks,
};
use super::*;
use casa_images::BeamComponent;

pub(crate) enum StagedEdit {
    Changed(&'static str, String),
    Unchanged,
    Persist { invalidate_extrema: bool },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    Text,
    ImageType,
    Beam(BeamComponent),
    Masks,
    ReferencePixel,
    AxisName,
    AxisUnit,
    AxisQuantity,
    RestFrequency,
    ObservationDate,
    Coordinate(CoordinateField),
    Custom,
}

fn target(lower: &str) -> Option<Target> {
    Some(match lower {
        "bunit" | "object" | "observer" | "telescope" => Target::Text,
        "imtype" => Target::ImageType,
        "beammajor" | "bmaj" => Target::Beam(BeamComponent::Major),
        "beamminor" | "bmin" => Target::Beam(BeamComponent::Minor),
        "beampa" | "bpa" => Target::Beam(BeamComponent::PositionAngle),
        "masks" => Target::Masks,
        "restfreq" => Target::RestFrequency,
        "date-obs" | "epoch" => Target::ObservationDate,
        "reffreqtype" => Target::Coordinate(CoordinateField::SpectralReference),
        "equinox" => Target::Coordinate(CoordinateField::DirectionReference),
        "projection" => Target::Coordinate(CoordinateField::Projection),
        "shape" | "datamin" | "datamax" | "minpixpos" | "maxpixpos" | "minpos" | "maxpos" => {
            return None;
        }
        k if k.starts_with("crpix") => Target::ReferencePixel,
        k if k.starts_with("ctype") => Target::AxisName,
        k if k.starts_with("cunit") => Target::AxisUnit,
        k if k.starts_with("cdelt") || k.starts_with("crval") => Target::AxisQuantity,
        _ => Target::Custom,
    })
}

/// Whether a name is available for CASA's user-defined metadata fields.
pub fn imhead_is_custom_key(key: &str) -> bool {
    target(&key.to_ascii_lowercase()) == Some(Target::Custom)
}

/// An accepted imhead operation. Original case is significant for custom keys and history.
pub struct ImheadEdit<'a> {
    mode: &'a str,
    key: &'a str,
    target: Target,
}

impl<'a> ImheadEdit<'a> {
    /// Resolve a lower-case mutation mode and a user-supplied header key.
    /// Returns `None` for read-only keys and unsupported mode/key pairs.
    pub fn parse(mode: &'a str, key: &'a str) -> Option<Self> {
        Self::resolve(mode, key, &key.to_ascii_lowercase())
    }

    // The tool permits case-insensitive mask removal and uses lowercase coordinate
    // names in diagnostics. Custom fields and beams retain their original spelling.
    pub(crate) fn for_tool(mode: &'a str, key: &'a str, lower: &'a str) -> Option<Self> {
        let mut edit = Self::resolve(mode, lower, lower)?;
        if matches!(
            edit.target,
            Target::Custom | Target::Beam(_) | Target::Text | Target::ImageType
        ) {
            edit.key = key;
        }
        Some(edit)
    }

    fn resolve(mode: &'a str, key: &'a str, lower: &str) -> Option<Self> {
        let target = target(lower)?;
        let supported = match (mode, target) {
            ("del", Target::Masks) => key == "masks",
            ("put", Target::Masks) => false,
            ("put", _) | ("add", Target::RestFrequency) => true,
            ("add" | "del", Target::Text | Target::Beam(_) | Target::Custom) => true,
            _ => false,
        };
        supported.then_some(Self { mode, key, target })
    }

    /// Custom fields preserve casacore arrays. Standard fields receive lists.
    pub fn is_custom(&self) -> bool {
        self.target == Target::Custom
    }

    // The open metadata tool batches scalar changes. Other inputs use the
    // persistent writer only after earlier edits have reached disk.
    pub(crate) fn stage(
        &self,
        image: &mut AnyPagedImage,
        value: &ImheadValue,
    ) -> Result<StagedEdit, ImageError> {
        let Self { mode, key, target } = *self;
        let (origin, message) = match target {
            Target::Custom => {
                if mode != "del"
                    && !matches!(
                        value,
                        ImheadValue::String(_)
                            | ImheadValue::Bool(_)
                            | ImheadValue::Int(_)
                            | ImheadValue::Float(_)
                    )
                {
                    return Ok(StagedEdit::Persist {
                        invalidate_extrema: false,
                    });
                }
                edit_custom_value(image, mode, key, custom_input(mode, key, value)?)?
            }
            Target::Beam(component) => {
                let inline = matches!(value, ImheadValue::String(text) if !text.contains('\0'));
                match edit_beam(image, mode, key, component, inline.then_some(value))? {
                    Some(change) => change,
                    None if mode == "del" => return Ok(StagedEdit::Unchanged),
                    None => {
                        return Ok(StagedEdit::Persist {
                            invalidate_extrema: false,
                        });
                    }
                }
            }
            Target::Text | Target::ImageType => {
                let text = match (mode, value) {
                    ("del", _) => "",
                    (_, ImheadValue::String(text)) => text,
                    _ => {
                        return Err(ImageError::InvalidMetadata(format!(
                            "{key} requires a string value"
                        )));
                    }
                };
                let name = if mode == "put" {
                    key
                } else {
                    &key.to_ascii_lowercase()
                };
                edit_string(image, mode, name, text)?
            }
            _ => {
                return Ok(StagedEdit::Persist {
                    invalidate_extrema: true,
                });
            }
        };
        Ok(StagedEdit::Changed(origin, message))
    }

    /// Apply the edit and return the updated header and whether to add task history.
    /// For a mask deletion, pass the mask name or an empty string to remove all masks.
    /// A beam edit can succeed without a change, in which case history is suppressed.
    pub fn apply(
        self,
        path: &Path,
        value: &ImheadValue,
    ) -> Result<(ImageHeaderSummary, bool), ImageError> {
        let Self { mode, key, target } = self;
        let summary = match target {
            Target::Beam(component) => {
                return imhead_change_beam(path, mode, key, component, value);
            }
            Target::ReferencePixel => imhead_put_reference_pixel(path, key, value),
            Target::AxisName => imhead_put_axis_text(path, key, value, "ctype"),
            Target::AxisUnit => imhead_put_axis_text(path, key, value, "cunit"),
            Target::AxisQuantity => imhead_put_axis_quantity(path, key, value),
            Target::RestFrequency if mode == "add" => imhead_add_rest_frequency(path, value),
            Target::RestFrequency => imhead_put_rest_frequency(path, value),
            Target::ObservationDate => imhead_put_observation_date(path, key, value),
            Target::Coordinate(field) => field.put(path, key, value),
            Target::Custom => imhead_custom_value_change(path, mode, key, value),
            Target::Text if mode == "del" => imhead_change_string(path, mode, key, ""),
            Target::Masks | Target::Text | Target::ImageType => {
                let ImheadValue::String(text) = value else {
                    return Err(ImageError::TaskArgumentType {
                        parameter: "hdvalue",
                        message: format!("{key} value must be a string"),
                    });
                };
                if target == Target::Masks {
                    imhead_remove_masks(path, text)
                } else {
                    imhead_change_string(path, mode, key, text)
                }
            }
        }?;
        Ok((summary, true))
    }
}

// Release the image before opening HISTORY. As in CASA, a history failure can
// occur after the edit is on disk. A no-op still returns the current header.
pub(super) fn persist_edit(
    path: &Path,
    mut image: AnyPagedImage,
    history: Option<(&str, String)>,
) -> Result<ImageHeaderSummary, ImageError> {
    if history.is_some() {
        image.save()?;
    }
    drop(image);
    if let Some((origin, message)) = history {
        casa_images::add_image_history(path, origin, &[message])?;
    }
    imhead(path)
}

#[cfg(test)]
mod tests {
    use super::ImheadEdit;

    #[test]
    fn edit_modes_distinguish_reserved_names_from_custom_fields() {
        for (key, modes) in [
            ("Object", &["add", "put", "del"][..]),
            ("BPA", &["add", "put", "del"]),
            ("restfreq", &["add", "put"]),
            ("CRPIX2", &["put"]),
            ("imtype", &["put"]),
            ("masks", &["del"]),
            ("Masks", &[]),
            ("shape", &[]),
            ("MyArray", &["add", "put", "del"]),
        ] {
            for mode in ["add", "put", "del", "get"] {
                let edit = ImheadEdit::parse(mode, key);
                assert_eq!(edit.is_some(), modes.contains(&mode), "{mode} {key}");
                if let Some(edit) = edit {
                    assert_eq!(edit.is_custom(), key == "MyArray", "{mode} {key}");
                }
            }
        }
    }
}
