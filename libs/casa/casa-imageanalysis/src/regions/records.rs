// SPDX-License-Identifier: LGPL-3.0-or-later

//! Casacore `ImageRegion` / `WC*` / `LC*` record builders and predicates.

use casa_core::quanta::Quantity;
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_images::ImageError;

/// Axis coordinate reference mode in CASA regions (`1 = abs`, `2 = relref`, `3 = relcen`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum AbsRelMode {
    /// Absolute coordinates (`1`).
    Abs = 1,
    /// Relative to reference pixel / reference value (`2`).
    RelRef = 2,
    /// Relative to image center (`3`).
    RelCen = 3,
}

impl AbsRelMode {
    /// Parse a CASA `absrel` string (`"abs"`, `"relref"`, `"relcen"`), matching prefixes.
    pub fn parse(text: &str) -> Result<Self, ImageError> {
        let lower = text.trim().to_ascii_lowercase();
        if lower.is_empty() || lower == "abs" || lower == "a" || "abs".starts_with(&lower) {
            return Ok(Self::Abs);
        }
        if lower == "relref" || lower == "r" || lower.starts_with("relr") {
            return Ok(Self::RelRef);
        }
        if lower == "relcen" || lower == "c" || lower.starts_with("relc") {
            return Ok(Self::RelCen);
        }
        Err(ImageError::InvalidMetadata(format!(
            "unknown absrel type {text:?}; expected 'abs', 'relref', or 'relcen'"
        )))
    }

    /// Return CASA's string name for numeric `absrel` codes (`1 -> "abs"`, `2 -> "relref"`,
    /// `3 -> "relcen"`, anything else `-> "Unknown"`).
    #[must_use]
    pub fn name_for_code(code: i32) -> &'static str {
        match code {
            1 => "abs",
            2 => "relref",
            3 => "relcen",
            _ => "Unknown",
        }
    }
}

/// Sentinel stored in `LCSlicer` when an endpoint defaults (CASA's `-2147483648.0`).
pub const SLICER_DEFAULT_SENTINEL: f32 = i32::MIN as f32;

/// Check whether `record` defines a CASA region (`isRegion` + `name`).
pub fn validate_region_record(record: &RecordValue) -> Result<i32, ImageError> {
    let Some(Value::Scalar(ScalarValue::Int32(kind))) = record.get("isRegion") else {
        return Err(ImageError::InvalidMetadata(
            "ImageRegion::fromRecord - record does not define a region".into(),
        ));
    };
    if !matches!(
        record.get("name"),
        Some(Value::Scalar(ScalarValue::String(_)))
    ) {
        return Err(ImageError::InvalidMetadata(
            "ImageRegion::fromRecord - record does not define a region".into(),
        ));
    }
    Ok(*kind)
}

/// Return `true` if `record` is a pixel-coordinate region (`isRegion == 1`, e.g. `LCBox`).
pub fn is_pixel_region(record: &RecordValue) -> Result<bool, ImageError> {
    Ok(validate_region_record(record)? == 1)
}

/// Return `true` if `record` is a world-coordinate region (`isRegion == 2`, e.g. `WCBox`).
pub fn is_world_region(record: &RecordValue) -> Result<bool, ImageError> {
    Ok(validate_region_record(record)? == 2)
}

/// Build a `Quantity` sub-record `{"unit": unit, "value": value}`.
#[must_use]
pub fn quantity_record(value: f64, unit: &str) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("unit", Value::Scalar(ScalarValue::String(unit.to_owned()))),
        RecordField::new("value", Value::Scalar(ScalarValue::Float64(value))),
    ])
}

/// Build an indexed quantum-list record (`{"*1": q0, "*2": q1, ...}`).
#[must_use]
pub fn quantum_list_record(values: &[(f64, String)]) -> RecordValue {
    let fields = values
        .iter()
        .enumerate()
        .map(|(idx, (value, unit))| {
            RecordField::new(
                format!("*{}", idx + 1),
                Value::Record(quantity_record(*value, unit)),
            )
        })
        .collect();
    RecordValue::new(fields)
}

/// Build an `LCSlicer` record (`rg.box`).
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn lc_slicer_record(
    blc: Vec<f32>,
    trc: Vec<f32>,
    inc: Vec<f32>,
    frac_blc: Vec<bool>,
    frac_trc: Vec<bool>,
    frac_inc: Vec<bool>,
    ar_blc: Vec<i32>,
    ar_trc: Vec<i32>,
    comment: &str,
) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("arblc", Value::Array(ArrayValue::from_i32_vec(ar_blc))),
        RecordField::new("artrc", Value::Array(ArrayValue::from_i32_vec(ar_trc))),
        RecordField::new("blc", Value::Array(ArrayValue::from_f32_vec(blc))),
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("fracblc", Value::Array(ArrayValue::from_bool_vec(frac_blc))),
        RecordField::new("fracinc", Value::Array(ArrayValue::from_bool_vec(frac_inc))),
        RecordField::new("fractrc", Value::Array(ArrayValue::from_bool_vec(frac_trc))),
        RecordField::new("inc", Value::Array(ArrayValue::from_f32_vec(inc))),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(3))),
        RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("LCSlicer".into())),
        ),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new("trc", Value::Array(ArrayValue::from_f32_vec(trc))),
    ])
}

/// Build a `WCBox` record (`rg.wbox`, `rg.frombcs`).
#[must_use]
pub fn wc_box_record(
    blc: &[(f64, String)],
    trc: &[(f64, String)],
    pixel_axes_0based: &[usize],
    absrel: &[i32],
    coords_record: &RecordValue,
    comment: &str,
) -> RecordValue {
    let pixel_axes: Vec<i32> = pixel_axes_0based.iter().map(|&a| a as i32 + 1).collect();
    RecordValue::new(vec![
        RecordField::new(
            "absrel",
            Value::Array(ArrayValue::from_i32_vec(absrel.to_vec())),
        ),
        RecordField::new("blc", Value::Record(quantum_list_record(blc))),
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("coordinates", Value::Record(coords_record.clone())),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new("name", Value::Scalar(ScalarValue::String("WCBox".into()))),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new(
            "pixelAxes",
            Value::Array(ArrayValue::from_i32_vec(pixel_axes)),
        ),
        RecordField::new("trc", Value::Record(quantum_list_record(trc))),
    ])
}

/// Build a `WCPolygon` record (`rg.wpolygon`, CRTF `box`/`centerbox`/`rotbox`/`poly`).
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn wc_polygon_record(
    x_values: Vec<f64>,
    x_unit: &str,
    y_values: Vec<f64>,
    y_unit: &str,
    pixel_axes_0based: [usize; 2],
    absrel: i32,
    coords_record: &RecordValue,
    comment: &str,
) -> RecordValue {
    let x_rec = RecordValue::new(vec![
        RecordField::new(
            "unit",
            Value::Scalar(ScalarValue::String(x_unit.to_owned())),
        ),
        RecordField::new("value", Value::Array(ArrayValue::from_f64_vec(x_values))),
    ]);
    let y_rec = RecordValue::new(vec![
        RecordField::new(
            "unit",
            Value::Scalar(ScalarValue::String(y_unit.to_owned())),
        ),
        RecordField::new("value", Value::Array(ArrayValue::from_f64_vec(y_values))),
    ]);
    RecordValue::new(vec![
        RecordField::new("absrel", Value::Scalar(ScalarValue::Int32(absrel))),
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("coordinates", Value::Record(coords_record.clone())),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("WCPolygon".into())),
        ),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new(
            "pixelAxes",
            Value::Array(ArrayValue::from_i32_vec(vec![
                pixel_axes_0based[0] as i32 + 1,
                pixel_axes_0based[1] as i32 + 1,
            ])),
        ),
        RecordField::new("x", Value::Record(x_rec)),
        RecordField::new("y", Value::Record(y_rec)),
    ])
}

/// Build a circular `WCEllipsoid` (`type = 1`).
#[must_use]
pub fn wc_circle_record(
    center: [(f64, &str); 2],
    radius: (f64, &str),
    pixel_axes_0based: [usize; 2],
    absrel: i32,
    coords_record: &RecordValue,
    comment: &str,
) -> RecordValue {
    let center_rec = RecordValue::new(vec![
        RecordField::new(
            "*1",
            Value::Record(quantity_record(center[0].0, center[0].1)),
        ),
        RecordField::new(
            "*2",
            Value::Record(quantity_record(center[1].0, center[1].1)),
        ),
    ]);
    RecordValue::new(vec![
        RecordField::new("absrel", Value::Scalar(ScalarValue::Int32(absrel))),
        RecordField::new("center", Value::Record(center_rec)),
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("coordinates", Value::Record(coords_record.clone())),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("WCEllipsoid".into())),
        ),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new(
            "pixelAxes",
            Value::Array(ArrayValue::from_i32_vec(vec![
                pixel_axes_0based[0] as i32 + 1,
                pixel_axes_0based[1] as i32 + 1,
            ])),
        ),
        RecordField::new("radius", Value::Record(quantity_record(radius.0, radius.1))),
        RecordField::new("theta", Value::Record(quantity_record(0.0, "rad"))),
        RecordField::new("type", Value::Scalar(ScalarValue::Int32(1))),
    ])
}

/// Build an elliptical `WCEllipsoid` (`type = 2`).
#[must_use]
pub fn wc_ellipse_record(
    center: [(f64, &str); 2],
    radii: [(f64, &str); 2],
    theta_rad: f64,
    pixel_axes_0based: [usize; 2],
    absrel: i32,
    coords_record: &RecordValue,
    comment: &str,
) -> RecordValue {
    let center_rec = RecordValue::new(vec![
        RecordField::new(
            "*1",
            Value::Record(quantity_record(center[0].0, center[0].1)),
        ),
        RecordField::new(
            "*2",
            Value::Record(quantity_record(center[1].0, center[1].1)),
        ),
    ]);
    let radii_rec = RecordValue::new(vec![
        RecordField::new("*1", Value::Record(quantity_record(radii[0].0, radii[0].1))),
        RecordField::new("*2", Value::Record(quantity_record(radii[1].0, radii[1].1))),
    ]);
    RecordValue::new(vec![
        RecordField::new("absrel", Value::Scalar(ScalarValue::Int32(absrel))),
        RecordField::new("center", Value::Record(center_rec)),
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("coordinates", Value::Record(coords_record.clone())),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(2))),
        RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("WCEllipsoid".into())),
        ),
        RecordField::new("oneRel", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new(
            "pixelAxes",
            Value::Array(ArrayValue::from_i32_vec(vec![
                pixel_axes_0based[0] as i32 + 1,
                pixel_axes_0based[1] as i32 + 1,
            ])),
        ),
        RecordField::new("radii", Value::Record(radii_rec)),
        RecordField::new("theta", Value::Record(quantity_record(theta_rad, "rad"))),
        RecordField::new("type", Value::Scalar(ScalarValue::Int32(2))),
    ])
}

/// Build a compound region (`WCUnion`, `WCIntersection`, `WCDifference`, `WCComplement`,
/// `WCExtension`).
pub fn wc_compound_record(
    name: &str,
    children: &[RecordValue],
    comment: &str,
) -> Result<RecordValue, ImageError> {
    if children.is_empty() {
        return Err(ImageError::InvalidMetadata(format!(
            "{name} requires at least one child region"
        )));
    }
    let mut regions_fields = Vec::with_capacity(children.len() + 1);
    for (idx, child) in children.iter().enumerate() {
        validate_region_record(child)?;
        regions_fields.push(RecordField::new(
            format!("*{}", idx + 1),
            Value::Record(child.clone()),
        ));
    }
    regions_fields.push(RecordField::new(
        "nr",
        Value::Scalar(ScalarValue::Int32(children.len() as i32)),
    ));
    let is_region = if children.iter().all(|c| {
        matches!(
            c.get("isRegion"),
            Some(Value::Scalar(ScalarValue::Int32(1)))
        )
    }) {
        1
    } else {
        2
    };
    let effective_name = if is_region == 1 {
        name.replacen("WC", "LC", 1)
    } else {
        name.to_owned()
    };
    Ok(RecordValue::new(vec![
        RecordField::new(
            "comment",
            Value::Scalar(ScalarValue::String(comment.to_owned())),
        ),
        RecordField::new("isRegion", Value::Scalar(ScalarValue::Int32(is_region))),
        RecordField::new("name", Value::Scalar(ScalarValue::String(effective_name))),
        RecordField::new("regions", Value::Record(RecordValue::new(regions_fields))),
    ]))
}

/// Build a `WCConcatenation` record (`rg.concatenation`).
pub fn wc_concatenation_record(
    box_rec: &RecordValue,
    children: &[RecordValue],
    comment: &str,
) -> Result<RecordValue, ImageError> {
    validate_region_record(box_rec)?;
    let mut out = wc_compound_record("WCConcatenation", children, comment)?;
    out.upsert("box", Value::Record(box_rec.clone()));
    Ok(out)
}

/// Format a `Quantity` with unit `"pix"`, converting `abs` 0-based values to 1-based (`+1.0`).
#[must_use]
pub fn adjust_wc_quantity(quantity: &Quantity, absrel: AbsRelMode) -> (f64, String) {
    let unit = quantity.unit().name().to_owned();
    let val = if unit == "pix" && absrel == AbsRelMode::Abs {
        quantity.value() + 1.0
    } else {
        quantity.value()
    };
    (val, unit)
}
