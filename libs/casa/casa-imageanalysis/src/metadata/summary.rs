// SPDX-License-Identifier: LGPL-3.0-or-later

//! In-memory header summary, custom value access, and fast metadata mutation helpers
//! operating on an already-open [`AnyPagedImage`].

use std::path::Path;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, ProjectionType,
};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_images::{
    AnyPagedImage, BeamComponent, GaussianBeam, ImageBeamSet, ImageError, ImageHistoryEntry,
    ImagePixel, ImageType, PagedImage, StoredGaussianBeam, quantity_from_record,
    wrap_position_angle,
};

use crate::analysis::{
    BeamQuantity, ImageAxisSummary, ImageHeaderSummary, ImheadValue, PerPlaneBeamSummary,
    RestoringBeamSummary, SpectralHeaderSummary, imhead_is_custom_key,
};

pub(super) fn summary_from_paged_image(
    path: &Path,
    image: &AnyPagedImage,
) -> Result<ImageHeaderSummary, ImageError> {
    match image {
        AnyPagedImage::Float32(img) => typed_summary(path, img, "Float32"),
        AnyPagedImage::Float64(img) => typed_summary(path, img, "Float64"),
        AnyPagedImage::Complex32(img) => typed_summary(path, img, "Complex32"),
        AnyPagedImage::Complex64(img) => typed_summary(path, img, "Complex64"),
    }
}

fn typed_summary<T: ImagePixel>(
    path: &Path,
    image: &PagedImage<T>,
    pixel_type: &str,
) -> Result<ImageHeaderSummary, ImageError> {
    let info = image.image_info()?;
    let default_mask = image.default_mask_name();
    let has_mask = default_mask.is_some();
    let coords = image.coordinates();
    let shape = image.shape();
    Ok(ImageHeaderSummary {
        imagename: path.display().to_string(),
        pixel_type: pixel_type.to_owned(),
        shape: shape.to_vec(),
        tile_shape: image.tile_shape().to_vec(),
        units: image.units().to_string(),
        object_name: info.object_name.clone(),
        observer: coords.obs_info().observer.clone(),
        telescope: coords.obs_info().telescope.clone(),
        observation_date: casa_core::quanta::format::format_time(
            coords
                .obs_info()
                .date
                .as_ref()
                .map_or(0.0, |epoch| epoch.value().as_mjd()),
            casa_core::quanta::format::YMD,
            12,
        ),
        direction_reference: (0..coords.n_coordinates()).find_map(|index| {
            match coords.coordinate(index) {
                CoordinateModel::Direction(dir) => Some(dir.direction_ref().as_str().to_string()),
                _ => None,
            }
        }),
        direction_projection: (0..coords.n_coordinates()).find_map(|index| {
            match coords.coordinate(index) {
                CoordinateModel::Direction(dir) => Some(projection_header(dir)),
                _ => None,
            }
        }),
        spectral: spectral_header(image)?,
        image_type: header_image_type(image)?.to_string(),
        default_mask,
        has_mask,
        masks: image.mask_names(),
        regions: image.region_names(),
        restoring_beam: info
            .beam_set
            .single_beam()
            .and_then(|beam| format_beam(beam, image.restoring_beam_record()))
            .map(Box::new),
        has_multiple_beams: info.beam_set.is_multi(),
        per_plane_beams: summarize_beam_set(
            coords,
            shape,
            &info.beam_set,
            image.per_plane_beam_record(),
        )?
        .map(Box::new),
        extrema: None,
        axes: axis_summaries(coords, shape, false),
        world_axes: axis_summaries(coords, shape, true),
    })
}

fn projection_header(direction: &casa_coordinates::DirectionCoordinate) -> String {
    let projection = direction.projection();
    let parameters = projection.parameters();
    if projection.projection_type() != ProjectionType::SIN
        || parameters.len() != 2
        || parameters.iter().all(|&value| value == 0.0)
    {
        return projection.name().to_string();
    }
    let mut result = format!(
        "SIN ([{}, {}])",
        cpp_number_precision(parameters[0], 6),
        cpp_number_precision(parameters[1], 6)
    );
    if direction.is_ncp() {
        result.push_str(": NCP");
    }
    result
}

pub(super) fn cpp_number_precision(value: f64, precision: usize) -> String {
    if value.is_nan() {
        return if value.is_sign_negative() {
            "-nan"
        } else {
            "nan"
        }
        .into();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-inf"
        } else {
            "inf"
        }
        .into();
    }
    let places = precision.saturating_sub(1);
    let scientific = format!("{value:.places$e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    if exponent < -4 || exponent >= i32::try_from(precision).unwrap_or(i32::MAX) {
        let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
        format!(
            "{mantissa}e{}{number:02}",
            if exponent < 0 { '-' } else { '+' },
            number = exponent.abs()
        )
    } else {
        let places = usize::try_from(i32::try_from(places).unwrap_or(i32::MAX) - exponent)
            .expect("nonnegative precision");
        let fixed = format!("{value:.places$}");
        if fixed.contains('.') {
            fixed
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        } else {
            fixed
        }
    }
}

fn summarize_beam_set(
    coordinates: &CoordinateSystem,
    shape: &[usize],
    beam_set: &ImageBeamSet,
    beam_record: Option<&RecordValue>,
) -> Result<Option<PerPlaneBeamSummary>, ImageError> {
    if beam_set.single_beam().is_some_and(|beam| beam.is_null()) {
        return Err(ImageError::InvalidMetadata(
            "Invalid per plane beam found".into(),
        ));
    }
    if !beam_set.is_multi() {
        return Ok(None);
    }
    let channels = beam_set.n_channels();
    let stokes = beam_set.n_stokes();
    let mut image_channels = 1;
    let mut image_stokes = 1;
    for index in 0..coordinates.n_coordinates() {
        let coordinate = coordinates.coordinate(index);
        let extent = || {
            coordinates
                .coordinate_pixel_axes(index)
                .and_then(|axes| axes.into_iter().flatten().next())
                .and_then(|axis| shape.get(axis).copied())
                .unwrap_or(1)
        };
        match coordinate.coordinate_type() {
            CoordinateType::Spectral => image_channels = extent(),
            CoordinateType::Stokes => image_stokes = extent(),
            _ => {}
        }
    }
    if channels != 1 && channels != image_channels {
        return Err(ImageError::InvalidMetadata(
            "Number of channels is not consistent".into(),
        ));
    }
    if stokes != 1 && stokes != image_stokes {
        return Err(ImageError::InvalidMetadata(
            "Number of polarizations is not consistent".into(),
        ));
    }
    let mut beams = Vec::with_capacity(channels * stokes);
    let mut areas = Vec::with_capacity(channels * stokes);
    let area_unit = Unit::new("arcsec2").map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    for polarization in 0..stokes {
        for channel in 0..channels {
            let index = polarization * channels + channel;
            let beam = *beam_set.beam(channel, polarization);
            let raw = beam_record
                .and_then(|record| record.get(&format!("*{index}")))
                .and_then(|value| match value {
                    Value::Record(record) => Some(record),
                    _ => None,
                });
            let formatted = format_beam(beam, raw).ok_or_else(|| {
                ImageError::InvalidMetadata("Invalid per plane beam found".into())
            })?;
            let major_unit = Unit::new(&formatted.major.unit)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            let minor_unit = Unit::new(&formatted.minor.unit)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            let ratio =
                area_unit.val().factor / (major_unit.val().factor * minor_unit.val().factor);
            let area = std::f64::consts::PI / (4.0 * 2.0_f64.ln())
                * (formatted.major.value * formatted.minor.value / ratio);
            beams.push(formatted);
            areas.push((index, area));
        }
    }
    areas.sort_by(|left, right| left.1.total_cmp(&right.1));
    let median_index = areas[areas.len() / 2].0;
    Ok(Some(PerPlaneBeamSummary {
        channels,
        stokes,
        beams,
        median_index,
    }))
}

fn spectral_header<T: ImagePixel>(
    image: &PagedImage<T>,
) -> Result<Option<Box<SpectralHeaderSummary>>, ImageError> {
    let Some(spectral) = image.first_spectral_coordinate()? else {
        return Ok(None);
    };
    let unit = spectral
        .axis_units()
        .into_iter()
        .next()
        .unwrap_or_else(|| "Hz".into());
    Ok(Some(Box::new(SpectralHeaderSummary {
        reference_frame: if spectral.has_undefined_frame() {
            "Undefined".into()
        } else {
            spectral.frequency_ref().as_str().into()
        },
        unit,
        rest_frequency: spectral.rest_frequency(),
        rest_frequencies: spectral.rest_frequencies().to_vec(),
    })))
}

fn format_beam(beam: GaussianBeam, record: Option<&RecordValue>) -> Option<RestoringBeamSummary> {
    if beam.is_null() {
        return None;
    }
    let major_arcsec = beam.major_in("arcsec").ok()?;
    let minor_arcsec = beam.minor_in("arcsec").ok()?;
    let position_angle_deg = beam.position_angle_in("deg").ok()?;
    let fallback = |value, unit: &str| BeamQuantity {
        value,
        unit: unit.into(),
    };
    let major = record
        .and_then(|r| beam_quantity(r, "major"))
        .unwrap_or_else(|| fallback(major_arcsec, "arcsec"));
    let minor = record
        .and_then(|r| beam_quantity(r, "minor"))
        .unwrap_or_else(|| fallback(minor_arcsec, "arcsec"));
    let position_angle = record
        .and_then(|r| beam_quantity(r, "positionangle"))
        .unwrap_or_else(|| fallback(position_angle_deg, "deg"));
    let quantity = Quantity::new(position_angle.value, &position_angle.unit).ok()?;
    let wrapped = wrap_position_angle(&quantity).ok()?;
    let wrapped_position_angle = BeamQuantity {
        value: wrapped.value(),
        unit: wrapped.unit().name().into(),
    };
    Some(RestoringBeamSummary {
        major_arcsec,
        minor_arcsec,
        position_angle_deg,
        major,
        minor,
        position_angle,
        wrapped_position_angle,
    })
}

fn beam_quantity(record: &RecordValue, key: &str) -> Option<BeamQuantity> {
    let Value::Record(quantity) = record.get(key)? else {
        return None;
    };
    let quantity = quantity_from_record(quantity).ok()?;
    Some(BeamQuantity {
        value: quantity.value(),
        unit: casa_core::quanta::unit::normalize_casa_unit_name(quantity.unit().name()),
    })
}

fn axis_summaries(
    coordinates: &CoordinateSystem,
    shape: &[usize],
    world: bool,
) -> Vec<ImageAxisSummary> {
    let mut summaries = Vec::new();
    for coord_idx in 0..coordinates.n_coordinates() {
        let coord = coordinates.coordinate(coord_idx);
        let mut refs = coord.reference_value();
        let refpix = coord.reference_pixel();
        let mut increments = coord.increment();
        let names = coord.axis_names();
        let mut units = coord.axis_units();
        if let CoordinateModel::Direction(direction) = coord {
            (refs, increments) = direction.reference_and_increment_in_world_units();
            units = direction.visible_world_units();
        }
        let pixel_axes = coordinates
            .coordinate_pixel_axes(coord_idx)
            .unwrap_or_default();
        let world_axes;
        let axes = if world {
            world_axes = coordinates
                .coordinate_world_axes(coord_idx)
                .unwrap_or_default();
            &world_axes
        } else {
            &pixel_axes
        };
        for (axis_in_coord, &axis) in axes.iter().enumerate() {
            let Some(axis) = axis else {
                continue;
            };
            summaries.push(ImageAxisSummary {
                axis,
                coordinate_type: format!("{:?}", coord.coordinate_type()),
                name: names
                    .get(axis_in_coord)
                    .cloned()
                    .unwrap_or_else(|| format!("Axis{axis}")),
                shape: pixel_axes
                    .get(axis_in_coord)
                    .copied()
                    .flatten()
                    .and_then(|pixel| shape.get(pixel))
                    .copied()
                    .unwrap_or(0),
                reference_value: *refs.get(axis_in_coord).unwrap_or(&0.0),
                reference_pixel: *refpix.get(axis_in_coord).unwrap_or(&0.0),
                increment: *increments.get(axis_in_coord).unwrap_or(&0.0),
                unit: units.get(axis_in_coord).cloned().unwrap_or_default(),
                stokes: match coord {
                    CoordinateModel::Stokes(stokes) => {
                        stokes.stokes().iter().map(ToString::to_string).collect()
                    }
                    _ => Vec::new(),
                },
            });
        }
    }
    summaries.sort_unstable_by_key(|axis| axis.axis);
    if world {
        return summaries;
    }
    for (axis, &extent) in shape.iter().enumerate().skip(summaries.len()) {
        summaries.push(ImageAxisSummary {
            axis,
            coordinate_type: "Linear".to_string(),
            name: format!("Axis{axis}"),
            shape: extent,
            reference_value: 0.0,
            reference_pixel: 0.0,
            increment: 1.0,
            unit: String::new(),
            stokes: Vec::new(),
        });
    }
    summaries
}

fn header_image_type<T: ImagePixel>(image: &PagedImage<T>) -> Result<ImageType, ImageError> {
    if image.has_image_type_record() {
        Ok(image.image_info()?.image_type)
    } else {
        Ok(ImageType::Intensity)
    }
}

pub(super) fn custom_value_from_paged(
    image: &AnyPagedImage,
    key: &str,
) -> Result<Value, ImageError> {
    fn get<T: ImagePixel>(image: &PagedImage<T>, key: &str) -> Result<Value, ImageError> {
        let info = image.misc_info();
        let value = info
            .get(key)
            .or_else(|| info.get(&key.to_ascii_lowercase()))
            .ok_or_else(|| {
                ImageError::InvalidMetadata(format!(
                    "Unknown keyword {key}. If you are trying to use a key name from the imhead summary \
                     dictionary, note that some keys in mode='put'/'get' are different from mode='summary'. \
                     Please see imhead description in the CASA online documentation for complete details."
                ))
            })?;
        match value {
            Value::Scalar(ScalarValue::String(_))
            | Value::Scalar(ScalarValue::Int32(_))
            | Value::Scalar(ScalarValue::Float64(_))
            | Value::Record(_) => Ok(value.clone()),
            Value::Scalar(ScalarValue::Bool(_)) => Err(ImageError::InvalidMetadata(
                "Unhandled data type Bool for user defined type. Send us a bug report".into(),
            )),
            Value::Array(array)
                if matches!(
                    array,
                    ArrayValue::Bool(_)
                        | ArrayValue::Int32(_)
                        | ArrayValue::Float64(_)
                        | ArrayValue::String(_)
                ) =>
            {
                let kind = match array {
                    ArrayValue::Bool(_) => "Bool",
                    ArrayValue::Int32(_) => "Int",
                    ArrayValue::Float64(_) => "double",
                    ArrayValue::String(_) => "String",
                    _ => unreachable!(),
                };
                Err(ImageError::InvalidMetadata(format!(
                    "Unhandled data type Array<{kind}> for user defined type. Send us a bug report"
                )))
            }
            _ => Err(ImageError::InvalidMetadata(format!(
                "Reading this user-defined value is not implemented (#977): {key}"
            ))),
        }
    }
    match image {
        AnyPagedImage::Float32(img) => get(img, key),
        AnyPagedImage::Float64(img) => get(img, key),
        AnyPagedImage::Complex32(img) => get(img, key),
        AnyPagedImage::Complex64(img) => get(img, key),
    }
}

pub(super) fn edit_custom_value_in_memory(
    image: &mut AnyPagedImage,
    mode: &str,
    key: &str,
    value: &ImheadValue,
) -> Result<Option<ImageHistoryEntry>, ImageError> {
    if !imhead_is_custom_key(key) || !["add", "put", "del"].contains(&mode) {
        return Err(ImageError::InvalidMetadata(format!(
            "Unsupported custom metadata operation {mode:?} for {key:?} (#977)"
        )));
    }
    let (stored, rendered) = match (mode, value) {
        ("del", _) => (
            Value::Scalar(ScalarValue::String(String::new())),
            String::new(),
        ),
        (_, ImheadValue::String(s)) => (
            Value::Scalar(ScalarValue::String(s.clone())),
            format!("\"{s}\""),
        ),
        (_, ImheadValue::Int(i)) => (Value::Scalar(ScalarValue::Int32(*i)), i.to_string()),
        (_, ImheadValue::Float(f)) => (
            Value::Scalar(ScalarValue::Float64(*f)),
            cpp_number_precision(*f, 12),
        ),
        (_, ImheadValue::Bool(b)) => (
            Value::Scalar(ScalarValue::Bool(*b)),
            if *b { "1" } else { "0" }.to_owned(),
        ),
        // Complex arrays/records defer cleanly to analysis via flush-and-reload if ever passed.
        _ => return Ok(None),
    };
    fn apply<T: ImagePixel>(
        img: &mut PagedImage<T>,
        mode: &str,
        key: &str,
        val: &Value,
        rendered: &str,
    ) -> Result<String, ImageError> {
        let mut info = img.misc_info();
        let lower = key.to_ascii_lowercase();
        let existing = if info.get(key).is_some() {
            Some(key)
        } else if info.get(&lower).is_some() {
            Some(lower.as_str())
        } else {
            None
        };
        let msg = match mode {
            "add" if existing.is_some() => {
                return Err(ImageError::InvalidMetadata(format!(
                    "Keyword {key} already exists so cannot be added."
                )));
            }
            "del" => {
                let name = existing.ok_or_else(|| {
                    ImageError::InvalidMetadata(format!("Unknown keyword {lower}"))
                })?;
                info.remove(name);
                format!("Removed user-defined keyword {name}")
            }
            _ => {
                if info
                    .get(key)
                    .is_some_and(|old| old.kind() != val.kind() || old.type_tag() != val.type_tag())
                {
                    return Err(ImageError::InvalidMetadata(format!(
                        "incorrect data type used for field {key}"
                    )));
                }
                info.upsert(key, val.clone());
                format!("Added {key} = {rendered}")
            }
        };
        img.set_misc_info(info)?;
        Ok(msg)
    }
    let msg = match image {
        AnyPagedImage::Float32(img) => apply(img, mode, key, &stored, &rendered)?,
        AnyPagedImage::Float64(img) => apply(img, mode, key, &stored, &rendered)?,
        AnyPagedImage::Complex32(img) => apply(img, mode, key, &stored, &rendered)?,
        AnyPagedImage::Complex64(img) => apply(img, mode, key, &stored, &rendered)?,
    };
    let origin = if mode == "del" {
        "::ImageMetaDataRW::remove"
    } else {
        "::ImageMetaDataRW::_setUserDefined"
    };
    Ok(Some(history_entry(origin, msg)?))
}

pub(super) fn edit_string_in_memory(
    image: &mut AnyPagedImage,
    mode: &str,
    hdkey: &str,
    hdvalue: &str,
) -> Result<ImageHistoryEntry, ImageError> {
    let key = hdkey.to_ascii_lowercase();
    let old = match image {
        AnyPagedImage::Float32(i) => read_header_string(i, &key)?,
        AnyPagedImage::Float64(i) => read_header_string(i, &key)?,
        AnyPagedImage::Complex32(i) => read_header_string(i, &key)?,
        AnyPagedImage::Complex64(i) => read_header_string(i, &key)?,
    };
    if mode == "add" && !old.is_empty() {
        return Err(ImageError::InvalidMetadata(format!(
            "{hdkey} is already present and has value {old}. It may be modified but not added."
        )));
    }
    let value = if key == "bunit" {
        let unit = casa_core::quanta::unit::normalize_casa_unit_name(hdvalue);
        Unit::new(&unit).map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        unit
    } else if key == "imtype" {
        hdvalue
            .parse::<ImageType>()
            .ok()
            .filter(|kind| kind.to_string().eq_ignore_ascii_case(hdvalue))
            .unwrap_or(ImageType::Intensity)
            .to_string()
    } else {
        hdvalue.to_owned()
    };
    match image {
        AnyPagedImage::Float32(i) => write_header_string(i, &key, &value)?,
        AnyPagedImage::Float64(i) => write_header_string(i, &key, &value)?,
        AnyPagedImage::Complex32(i) => write_header_string(i, &key, &value)?,
        AnyPagedImage::Complex64(i) => write_header_string(i, &key, &value)?,
    }
    let origin = match (mode, key.as_str()) {
        ("del", _) => "::ImageMetaDataRW::remove",
        ("add", "bunit") => "::ImageMetaDataRW::add",
        _ => "::ImageMetaDataRW::set",
    };
    let history_key = if mode == "put" { hdkey } else { &key };
    history_entry(
        origin,
        format!("Modified {history_key} from \"{old}\" to \"{hdvalue}\""),
    )
}

fn read_header_string<T: ImagePixel>(
    image: &PagedImage<T>,
    key: &str,
) -> Result<String, ImageError> {
    Ok(match key {
        "bunit" => image.units().to_string(),
        "object" => image.image_info()?.object_name,
        "imtype" => header_image_type(image)?.to_string(),
        "observer" => image.coordinates().obs_info().observer.clone(),
        "telescope" => image.coordinates().obs_info().telescope.clone(),
        _ => unreachable!(),
    })
}

fn write_header_string<T: ImagePixel>(
    image: &mut PagedImage<T>,
    key: &str,
    value: &str,
) -> Result<(), ImageError> {
    match key {
        "bunit" => image.set_units(value),
        "object" => {
            image.set_image_info_string("objectname", value);
            Ok(())
        }
        "imtype" => {
            image.set_image_info_string("imagetype", value);
            Ok(())
        }
        "observer" | "telescope" => image.set_observation_string(key, value),
        _ => unreachable!(),
    }
}

pub(super) fn edit_beam_in_memory(
    image: &mut AnyPagedImage,
    mode: &str,
    hdkey: &str,
    value: &ImheadValue,
) -> Result<Option<ImageHistoryEntry>, ImageError> {
    let component = match hdkey.to_ascii_lowercase().as_str() {
        "beammajor" | "bmaj" => BeamComponent::Major,
        "beamminor" | "bmin" => BeamComponent::Minor,
        "beampa" | "bpa" => BeamComponent::PositionAngle,
        _ => return Ok(None),
    };
    fn apply<T: ImagePixel>(
        img: &mut PagedImage<T>,
        mode: &str,
        hdkey: &str,
        component: BeamComponent,
        value: &ImheadValue,
    ) -> Result<Option<(&'static str, String)>, ImageError> {
        let info = img.image_info()?;
        if mode == "del" {
            let multiple = info.beam_set.is_multi();
            if !img.remove_restoring_beams()? {
                return Ok(None);
            }
            let msg = if multiple {
                "Removed image's multiple beams"
            } else {
                "Removed image's single beam"
            };
            return Ok(Some(("::ImageMetaDataRW::remove", msg.into())));
        }
        if mode == "add" && component == BeamComponent::PositionAngle {
            return Err(ImageError::InvalidMetadata(
                "Cannot add a beam position angle".into(),
            ));
        }
        if mode == "add" && !info.beam_set.is_empty() {
            return Err(ImageError::InvalidMetadata(
                "This image already has a beam(s)".into(),
            ));
        }
        if info.beam_set.is_multi() {
            return Err(ImageError::InvalidMetadata(
                "This image has multiple beams".into(),
            ));
        }
        let (qty, rendered) = match value {
            ImheadValue::String(text) if !text.contains('\0') => {
                let q = Quantity::read(text).map_err(|_| {
                    ImageError::InvalidMetadata(format!("Error converting {text} to Quantity"))
                })?;
                (q, format!("\"{text}\""))
            }
            _ => return Ok(None),
        };
        let old = img.stored_restoring_beam()?;
        let qty_text =
            |q: &Quantity| format!("{} {}", cpp_number_precision(q.value(), 6), q.unit().name());
        let (beam, msg) = if let Some(old) = old {
            let suffix = if component == BeamComponent::PositionAngle {
                ""
            } else {
                "\n"
            };
            let prev = format!("{}{suffix}", qty_text(old.component(component)));
            let beam = old.with_component(component, qty)?;
            (
                beam,
                format!("Modified {hdkey} from \"{prev}\" to {rendered}"),
            )
        } else {
            if component == BeamComponent::PositionAngle {
                return Err(ImageError::InvalidMetadata(
                    "This image has no beam; add a beam axis before its position angle".into(),
                ));
            }
            let beam = StoredGaussianBeam::new(
                qty.clone(),
                qty,
                Quantity::new(0.0, "deg").expect("built-in deg"),
            )?;
            let msg = format!(
                "Added beam major: {}, minor: {}, pa: {}",
                qty_text(beam.component(BeamComponent::Major)),
                qty_text(beam.component(BeamComponent::Minor)),
                qty_text(beam.component(BeamComponent::PositionAngle))
            );
            (beam, msg)
        };
        img.set_stored_restoring_beam(&beam)?;
        Ok(Some(("::ImageMetaDataRW::set", msg)))
    }
    let res = match image {
        AnyPagedImage::Float32(i) => apply(i, mode, hdkey, component, value)?,
        AnyPagedImage::Float64(i) => apply(i, mode, hdkey, component, value)?,
        AnyPagedImage::Complex32(i) => apply(i, mode, hdkey, component, value)?,
        AnyPagedImage::Complex64(i) => apply(i, mode, hdkey, component, value)?,
    };
    match res {
        Some((origin, msg)) => Ok(Some(history_entry(origin, msg)?)),
        None => Ok(None),
    }
}

pub(super) fn history_entry(
    origin: &str,
    message: String,
) -> Result<ImageHistoryEntry, ImageError> {
    Ok(ImageHistoryEntry {
        time_mjd_seconds: ImageHistoryEntry::current_time()?,
        priority: "INFO".into(),
        location: origin.to_owned(),
        message,
    })
}
