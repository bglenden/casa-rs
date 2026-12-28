// SPDX-License-Identifier: LGPL-3.0-or-later

//! Parameter parsing and request validation for CASA's `widebandpbcor` task.

use std::path::PathBuf;
use std::str::FromStr;

use casa_core::quanta::{Quantity, Unit};
use serde_json::{Map, Value, json};

use crate::TcleanRefusal;

/// Action mode for CASA's `widebandpbcor` task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WidebandPbcorAction {
    /// Compute wideband PB Taylor terms, divide sky images, and compute spectral products.
    Pbcor,
    /// Recompute spectral index, error, and curvature on existing Taylor images at a new threshold.
    Calcalpha,
}

/// Canonical CASA 6.7.6.14 parameter defaults for `widebandpbcor`.
#[must_use]
pub fn default_widebandpbcor_parameters() -> Map<String, Value> {
    let entries: [(&str, Value); 11] = [
        ("vis", json!("")),
        ("imagename", json!("")),
        ("nterms", json!(2)),
        ("threshold", json!("")),
        ("action", json!("pbcor")),
        ("reffreq", json!("")),
        ("pbmin", json!(0.2)),
        ("field", json!("")),
        ("spwlist", json!([0])),
        ("chanlist", json!([0])),
        ("weightlist", json!([0.0])),
    ];
    entries
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
}

/// Validated inputs for [`super::wideband_pbcor`].
#[derive(Clone, Debug, PartialEq)]
pub struct WidebandPbcorRequest {
    /// MeasurementSet path used to evaluate primary beams.
    pub vis: PathBuf,
    /// Prefix of input multi-term Taylor images (`<imagename>.image.tt*`, `<imagename>.residual.tt*`).
    pub imagename: PathBuf,
    /// Number of Taylor terms (`>= 1`).
    pub nterms: usize,
    /// Intensity threshold in Jy/beam above which spectral index / curvature are computed.
    pub threshold_jy: f64,
    /// Action (`pbcor` or `calcalpha`).
    pub action: WidebandPbcorAction,
    /// Reference frequency in Hz (`None` reads the reference frequency from `<imagename>.image.tt0`).
    pub reffreq_hz: Option<f64>,
    /// Minimum primary-beam cutoff below which pixels are blanked and un-corrected.
    pub pbmin: f64,
    /// Field selection expression for primary-beam centers.
    pub field: String,
    /// Spectral window IDs at which to evaluate the primary beam.
    pub spwlist: Vec<usize>,
    /// Channel indices within each `spwlist` window.
    pub chanlist: Vec<usize>,
    /// Relative weights for fitting the PB Taylor polynomial.
    pub weightlist: Vec<f64>,
}

impl WidebandPbcorRequest {
    /// Parse and validate sparse or complete CASA `widebandpbcor` parameters.
    ///
    /// # Errors
    ///
    /// Returns [`TcleanRefusal`] if `vis`, `imagename`, `nterms`, `threshold`,
    /// `action`, `reffreq`, `pbmin`, `spwlist`, `chanlist`, or `weightlist` is
    /// invalid.
    pub fn from_parameters(values: &Map<String, Value>) -> Result<Self, TcleanRefusal> {
        let mut merged = default_widebandpbcor_parameters();
        for (key, value) in values {
            merged.insert(key.clone(), value.clone());
        }

        let vis_str = merged
            .get("vis")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| TcleanRefusal::new("vis", "widebandpbcor \"vis\" must be a path"))?;
        if vis_str.is_empty() {
            return Err(TcleanRefusal::new(
                "vis",
                "the vis parameter must be a path that exists ('' does not exist)",
            ));
        }
        let vis = PathBuf::from(vis_str);
        if !vis.exists() {
            return Err(TcleanRefusal::new(
                "vis",
                format!(
                    "the vis parameter must be a path that exists ({vis_str:?} does not exist)"
                ),
            ));
        }

        let imagename_str = merged
            .get("imagename")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| {
                TcleanRefusal::new("imagename", "widebandpbcor \"imagename\" must be text")
            })?;
        if imagename_str.is_empty() {
            return Err(TcleanRefusal::new(
                "imagename",
                "widebandpbcor \"imagename\" must not be empty",
            ));
        }
        let imagename = PathBuf::from(imagename_str);

        let nterms_raw = merged
            .get("nterms")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                TcleanRefusal::new("nterms", "widebandpbcor \"nterms\" must be an integer")
            })?;
        if nterms_raw <= 0 {
            return Err(TcleanRefusal::new(
                "nterms",
                "Please specify a valid number of Taylor-terms (>0)",
            ));
        }
        let nterms = usize::try_from(nterms_raw)
            .map_err(|_| TcleanRefusal::new("nterms", "nterms is out of range"))?;

        let action_str = merged
            .get("action")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| TcleanRefusal::new("action", "widebandpbcor \"action\" must be text"))?;
        let action = match action_str {
            "pbcor" => WidebandPbcorAction::Pbcor,
            "calcalpha" => WidebandPbcorAction::Calcalpha,
            other => {
                return Err(TcleanRefusal::new(
                    "action",
                    format!("action={other:?} must be 'pbcor' or 'calcalpha'"),
                ));
            }
        };

        let threshold_jy = parse_threshold(merged.get("threshold"))?;
        let reffreq_hz = parse_reffreq(merged.get("reffreq"))?;

        let pbmin = merged
            .get("pbmin")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite())
            .ok_or_else(|| TcleanRefusal::new("pbmin", "widebandpbcor \"pbmin\" must be finite"))?;

        let field = merged
            .get("field")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let spwlist = parse_usize_list(merged.get("spwlist"), "spwlist")?;
        let chanlist = parse_usize_list(merged.get("chanlist"), "chanlist")?;
        let weightlist = parse_f64_list(merged.get("weightlist"), "weightlist")?;

        let req = Self {
            vis,
            imagename,
            nterms,
            threshold_jy,
            action,
            reffreq_hz,
            pbmin,
            field,
            spwlist,
            chanlist,
            weightlist,
        };
        req.validate()?;
        Ok(req)
    }

    /// Validate invariants of a directly constructed [`WidebandPbcorRequest`].
    ///
    /// # Errors
    ///
    /// Returns [`TcleanRefusal`] if `imagename`, `nterms`, `threshold_jy`,
    /// `pbmin`, `reffreq_hz`, or the `spwlist`/`chanlist`/`weightlist` vectors
    /// violate CASA's `widebandpbcor` requirements.
    pub fn validate(&self) -> Result<(), TcleanRefusal> {
        if self.imagename.as_os_str().is_empty() {
            return Err(TcleanRefusal::new(
                "imagename",
                "widebandpbcor \"imagename\" must not be empty",
            ));
        }
        if self.nterms == 0 {
            return Err(TcleanRefusal::new(
                "nterms",
                "Please specify a valid number of Taylor-terms (>0)",
            ));
        }
        if !self.threshold_jy.is_finite() || self.threshold_jy < 0.0 {
            return Err(TcleanRefusal::new(
                "threshold",
                "threshold must be finite and non-negative",
            ));
        }
        if !self.pbmin.is_finite() || self.pbmin < 0.0 {
            return Err(TcleanRefusal::new(
                "pbmin",
                "pbmin must be finite and non-negative",
            ));
        }
        if let Some(freq) = self.reffreq_hz
            && (!freq.is_finite() || freq <= 0.0)
        {
            return Err(TcleanRefusal::new(
                "reffreq",
                "reffreq must be finite and positive",
            ));
        }
        if self.action == WidebandPbcorAction::Pbcor {
            if self.vis.as_os_str().is_empty() {
                return Err(TcleanRefusal::new(
                    "vis",
                    "vis must be specified for action='pbcor'",
                ));
            }
            if self.nterms > 5 {
                return Err(TcleanRefusal::new(
                    "nterms",
                    "Cannot handle more than 5 terms for PB computation",
                ));
            }
            if self.spwlist.len() < self.nterms
                || self.chanlist.len() < self.nterms
                || self.weightlist.len() < self.nterms
            {
                return Err(TcleanRefusal::new(
                    "spwlist",
                    "Please specify channel/spw/weight lists of lengths >= nterms",
                ));
            }
            if self.spwlist.len() != self.chanlist.len() {
                return Err(TcleanRefusal::new(
                    "spwlist",
                    "Spwlist and Chanlist must be the same length",
                ));
            }
            if self.spwlist.len() != self.weightlist.len() {
                return Err(TcleanRefusal::new(
                    "weightlist",
                    "Spwlist and Weightlist must be the same length",
                ));
            }
            if self.weightlist.iter().any(|w| !w.is_finite() || *w < 0.0) {
                return Err(TcleanRefusal::new(
                    "weightlist",
                    "weightlist entries must be finite and non-negative",
                ));
            }
            if self.weightlist.iter().sum::<f64>() <= 0.0 {
                return Err(TcleanRefusal::new(
                    "weightlist",
                    "weightlist must have a positive weight sum",
                ));
            }
        }
        Ok(())
    }
}

fn parse_threshold(value: Option<&Value>) -> Result<f64, TcleanRefusal> {
    match value {
        None => Ok(0.0),
        Some(Value::Number(num)) => num
            .as_f64()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .ok_or_else(|| TcleanRefusal::new("threshold", "threshold must be non-negative")),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(0.0);
            }
            let flux =
                casa_core::quanta::casacore::flux_per_beam_numerator(trimmed).unwrap_or(trimmed);
            let qty = Quantity::from_str(flux).map_err(|_| {
                TcleanRefusal::new(
                    "threshold",
                    "Please specify imthreshold as a string with units",
                )
            })?;
            if qty.unit().name().is_empty() {
                if qty.value() == 0.0 {
                    return Ok(0.0);
                }
                return Err(TcleanRefusal::new(
                    "threshold",
                    "Please specify imthreshold as a string with units",
                ));
            }
            let jy = Unit::from_str("Jy").expect("Jy unit");
            let val = qty.get_value_in(&jy).map_err(|_| {
                TcleanRefusal::new(
                    "threshold",
                    "Please specify imthreshold as a string with units",
                )
            })?;
            if !val.is_finite() || val < 0.0 {
                return Err(TcleanRefusal::new(
                    "threshold",
                    format!("threshold {trimmed:?} must be finite and non-negative"),
                ));
            }
            Ok(val)
        }
        Some(other) => Err(TcleanRefusal::new(
            "threshold",
            format!("widebandpbcor parameter \"threshold\": expected text, found {other}"),
        )),
    }
}

fn parse_reffreq(value: Option<&Value>) -> Result<Option<f64>, TcleanRefusal> {
    match value {
        None => Ok(None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let qty = Quantity::from_str(trimmed).map_err(|e| {
                TcleanRefusal::new("reffreq", format!("invalid reffreq {trimmed:?}: {e}"))
            })?;
            if qty.unit().name().is_empty() {
                return Err(TcleanRefusal::new(
                    "reffreq",
                    format!("reffreq {trimmed:?} must specify frequency units"),
                ));
            }
            let hz = Unit::from_str("Hz").expect("Hz unit");
            let val = qty.get_value_in(&hz).map_err(|e| {
                TcleanRefusal::new(
                    "reffreq",
                    format!("reffreq {trimmed:?} is not a frequency: {e}"),
                )
            })?;
            if !val.is_finite() || val <= 0.0 {
                return Err(TcleanRefusal::new(
                    "reffreq",
                    format!("reffreq {trimmed:?} must be positive"),
                ));
            }
            Ok(Some(val))
        }
        Some(other) => Err(TcleanRefusal::new(
            "reffreq",
            format!("widebandpbcor parameter \"reffreq\": expected text, found {other}"),
        )),
    }
}

fn parse_usize_list(value: Option<&Value>, name: &str) -> Result<Vec<usize>, TcleanRefusal> {
    let items = match value {
        Some(Value::Array(items)) => items.as_slice(),
        Some(other) => {
            return Err(TcleanRefusal::new(
                name,
                format!("widebandpbcor \"{name}\" must be an integer list, found {other}"),
            ));
        }
        None => return Ok(Vec::new()),
    };
    items
        .iter()
        .map(|item| {
            let n = item.as_i64().ok_or_else(|| {
                TcleanRefusal::new(
                    name,
                    format!("widebandpbcor \"{name}\" entries must be integers"),
                )
            })?;
            usize::try_from(n).map_err(|_| {
                TcleanRefusal::new(
                    name,
                    format!("widebandpbcor \"{name}\" entries must be >= 0"),
                )
            })
        })
        .collect()
}

fn parse_f64_list(value: Option<&Value>, name: &str) -> Result<Vec<f64>, TcleanRefusal> {
    let items = match value {
        Some(Value::Array(items)) => items.as_slice(),
        Some(other) => {
            return Err(TcleanRefusal::new(
                name,
                format!("widebandpbcor \"{name}\" must be a numeric list, found {other}"),
            ));
        }
        None => return Ok(Vec::new()),
    };
    items
        .iter()
        .map(|item| {
            item.as_f64().filter(|v| v.is_finite()).ok_or_else(|| {
                TcleanRefusal::new(
                    name,
                    format!("widebandpbcor \"{name}\" entries must be finite"),
                )
            })
        })
        .collect()
}
