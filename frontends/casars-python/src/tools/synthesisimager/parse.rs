// SPDX-License-Identifier: LGPL-3.0-or-later
//! Thin Python-to-Rust `Variant` converters for `synthesisimager.setimage`.

use casa_imaging::synthesis_imager::{PhaseCenterInput, SpectralAxisInput};
use pyo3::{exceptions::PyRuntimeError, prelude::*};

use crate::convert::{
    Variant, holder::CasaMeasure, measures::direction_measure, quantity, quantity_variant_record,
};

fn runtime(message: impl Into<String>) -> PyErr {
    PyRuntimeError::new_err(message.into())
}

/// Emit the CASA colon-declination warning for a string direction parameter.
pub(super) fn warn_latitude_text(py: Python<'_>, key: &str, text: &str) -> PyResult<()> {
    if let Some(lat) = text.split_whitespace().last()
        && lat.contains(':')
    {
        let msg = std::ffi::CString::new(format!(
            "{key} declination/latitude {lat:?} is interpreted as hours by CASA (15 degrees per hour). For degrees use {:?} or explicit d/m/s units.",
            lat.replace(':', ".")
        ))
        .expect("debug-escaped strings");
        PyErr::warn(
            py,
            py.get_type::<pyo3::exceptions::PyUserWarning>().as_any(),
            &msg,
            1,
        )?;
    }
    Ok(())
}

/// Convert `cellx` / `celly` variant to a quantity string (empty when unset).
pub(super) fn parse_cell(value: Option<&Variant>, default_empty_zero: bool) -> PyResult<String> {
    let Some(v) = value else {
        return Ok(String::new());
    };
    match v {
        Variant::Empty => Ok(String::new()),
        Variant::Text(s) => Ok(s.trim().to_string()),
        Variant::Number(n) => {
            if !n.is_finite() {
                return Err(runtime("cell must be finite"));
            }
            if default_empty_zero && *n == 0.0 {
                Ok(String::new())
            } else {
                Ok(format!("{n}arcsec"))
            }
        }
        Variant::Record(rec) => {
            let q = quantity_variant_record(rec)?;
            if default_empty_zero && q.value() == 0.0 && q.unit().name().is_empty() {
                Ok(String::new())
            } else {
                Ok(format!("{}{}", q.value(), q.unit().name()))
            }
        }
        _ => Err(runtime(format!(
            "cmpt : Could not interpret cell parameter {}",
            v.describe()
        ))),
    }
}

/// Convert `phasecenter` variant (empty, integer field ID, direction string,
/// or direction measure record) into [`PhaseCenterInput`].
pub(super) fn parse_phasecenter(
    py: Python<'_>,
    value: Option<&Variant>,
) -> PyResult<PhaseCenterInput> {
    let Some(v) = value else {
        return Ok(PhaseCenterInput::DefaultField);
    };
    match v {
        Variant::Empty => Ok(PhaseCenterInput::DefaultField),
        Variant::Text(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(PhaseCenterInput::DefaultField);
            }
            if trimmed.bytes().all(|b| b.is_ascii_digit()) {
                let id = trimmed
                    .parse::<i32>()
                    .map_err(|_| runtime("Invalid phasecenter field id"))?;
                return Ok(PhaseCenterInput::FieldId(id));
            }
            warn_latitude_text(py, "phasecenter", trimmed)?;
            Ok(PhaseCenterInput::Direction(trimmed.to_string()))
        }
        Variant::Number(n) => {
            if !n.is_finite() || n.fract() != 0.0 || *n < 0.0 || *n > i32::MAX as f64 {
                return Err(runtime("cmpt : Could not interpret numeric phasecenter"));
            }
            Ok(PhaseCenterInput::FieldId(*n as i32))
        }
        Variant::Record(_) => {
            let text = parse_direction_record(v, "phasecenter")?;
            Ok(PhaseCenterInput::Direction(text))
        }
        _ => Err(runtime("cmpt : Could not interprete phasecenter parameter")),
    }
}

/// Convert `trackdir` variant to a direction string (empty when unset).
pub(super) fn parse_trackdir(py: Python<'_>, value: Option<&Variant>) -> PyResult<String> {
    let Some(v) = value else {
        return Ok(String::new());
    };
    match v {
        Variant::Empty => Ok(String::new()),
        Variant::Text(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                warn_latitude_text(py, "trackdir", trimmed)?;
            }
            Ok(trimmed.to_string())
        }
        Variant::Record(_) => parse_direction_record(v, "trackdir"),
        _ => Err(runtime("cmpt : Could not interprete trackdir parameter")),
    }
}

fn parse_direction_record(value: &Variant, label: &str) -> PyResult<String> {
    let measures = casa_ms::open_measures_runtime().map_err(|e| runtime(e.to_string()))?;
    let Some(measure) = direction_measure(value, &measures)? else {
        return Err(runtime(format!(
            "cmpt : Could not interprete {label} parameter"
        )));
    };
    let CasaMeasure::Direction(dir) = measure.to_casa().map_err(runtime)? else {
        return Err(runtime(format!(
            "cmpt : Could not interprete {label} parameter"
        )));
    };
    Ok(format!(
        "{} {:.17}rad {:.17}rad",
        dir.refer(),
        dir.longitude_rad(),
        dir.latitude_rad()
    ))
}

/// Convert `freqstart` / `freqstep` variant into [`SpectralAxisInput`].
pub(super) fn parse_spectral_axis(
    value: Option<&Variant>,
    label: &str,
) -> PyResult<SpectralAxisInput> {
    let Some(v) = value else {
        return Ok(SpectralAxisInput::Unset);
    };
    match v {
        Variant::Empty => Ok(SpectralAxisInput::Unset),
        Variant::Text(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(SpectralAxisInput::Unset);
            }
            if let Ok(ch) = trimmed.parse::<i32>() {
                return Ok(SpectralAxisInput::Channel(ch));
            }
            Ok(SpectralAxisInput::Quantity(trimmed.to_string()))
        }
        Variant::Number(n) => {
            if !n.is_finite() || n.fract() != 0.0 || *n < i32::MIN as f64 || *n > i32::MAX as f64 {
                return Err(runtime(format!("Invalid integer {label} value")));
            }
            Ok(SpectralAxisInput::Channel(*n as i32))
        }
        Variant::Record(rec) => {
            let target = match rec.get("m0") {
                Some(Variant::Record(inner)) => inner,
                _ => rec,
            };
            let q = quantity_variant_record(target)?;
            if q.unit().name().is_empty() {
                if q.value().fract() == 0.0 {
                    Ok(SpectralAxisInput::Channel(q.value() as i32))
                } else {
                    Err(runtime(format!("Missing unit for {label}")))
                }
            } else {
                Ok(SpectralAxisInput::Quantity(format!(
                    "{}{}",
                    q.value(),
                    q.unit().name()
                )))
            }
        }
        _ => Err(runtime(format!(
            "Could not interpret {label} parameter {}",
            v.describe()
        ))),
    }
}

/// Convert `restfreq` variant to a list of quantity strings.
pub(super) fn parse_restfreq(value: Option<&Variant>) -> PyResult<Vec<String>> {
    let Some(v) = value else {
        return Ok(Vec::new());
    };
    match v {
        Variant::Empty => Ok(Vec::new()),
        Variant::Text(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![trimmed.to_string()])
            }
        }
        Variant::Texts(items) => Ok(items
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()),
        Variant::Number(n) => {
            if !n.is_finite() {
                return Err(runtime("Invalid restfreq value"));
            }
            if *n == 0.0 {
                Ok(Vec::new())
            } else {
                Ok(vec![format!("{n}Hz")])
            }
        }
        Variant::Record(_) => {
            let q = quantity(v)?;
            if q.value() == 0.0 && q.unit().name().is_empty() {
                Ok(Vec::new())
            } else {
                let unit = if q.unit().name().is_empty() {
                    "Hz"
                } else {
                    q.unit().name()
                };
                Ok(vec![format!("{}{unit}", q.value())])
            }
        }
        _ => Err(runtime(format!(
            "Could not interpret restfreq parameter {}",
            v.describe()
        ))),
    }
}

/// Convert scalar quantity variant (`reffreq`, `distance`) to string.
pub(super) fn parse_optional_quantity(
    value: Option<&Variant>,
    default_unit: &str,
    label: &str,
) -> PyResult<String> {
    let Some(v) = value else {
        return Ok(String::new());
    };
    match v {
        Variant::Empty => Ok(String::new()),
        Variant::Text(s) => Ok(s.trim().to_string()),
        Variant::Number(n) => {
            if !n.is_finite() {
                return Err(runtime(format!("Invalid {label} value")));
            }
            if *n == 0.0 {
                Ok(String::new())
            } else {
                Ok(format!("{n}{default_unit}"))
            }
        }
        Variant::Record(rec) => {
            let target = match rec.get("m0") {
                Some(Variant::Record(inner)) => inner,
                _ => rec,
            };
            let q = quantity_variant_record(target)?;
            if q.value() == 0.0 && q.unit().name().is_empty() {
                Ok(String::new())
            } else {
                let unit = if q.unit().name().is_empty() {
                    default_unit
                } else {
                    q.unit().name()
                };
                Ok(format!("{}{unit}", q.value()))
            }
        }
        _ => Err(runtime(format!(
            "Could not interpret {label} parameter {}",
            v.describe()
        ))),
    }
}

/// Convert `pointingoffsetsigdev` variant to a float list.
pub(super) fn parse_floats(value: Option<&Variant>, label: &str) -> PyResult<Vec<f64>> {
    let Some(v) = value else {
        return Ok(Vec::new());
    };
    match v {
        Variant::Empty => Ok(Vec::new()),
        Variant::Number(n) => Ok(vec![*n]),
        Variant::Numbers(ns) => Ok(ns.clone()),
        _ => Err(runtime(format!(
            "Could not interpret {label} parameter {}",
            v.describe()
        ))),
    }
}
