// SPDX-License-Identifier: LGPL-3.0-or-later

//! Request parsing and defaults for CASA's `deconvolve` task (#2698).

use serde_json::{Map, Value, json};

use crate::tclean::{default_tclean_parameters, merge_tclean_defaults};
use crate::{ImagingRequest, TcleanRefusal};

/// Canonical CASA 6.7.6.14 parameter defaults for `deconvolve`.
#[must_use]
pub fn default_deconvolve_parameters() -> Map<String, Value> {
    let entries: [(&str, Value); 30] = [
        ("imagename", json!("")),
        ("startmodel", json!("")),
        ("deconvolver", json!("hogbom")),
        ("scales", json!([])),
        ("nterms", json!(2)),
        ("smallscalebias", json!(0.0)),
        ("fusedthreshold", json!(0.0)),
        ("largestscale", json!(-1)),
        ("restoration", json!(true)),
        ("restoringbeam", json!([])),
        ("niter", json!(100)),
        ("gain", json!(0.1)),
        ("threshold", json!(0.0)),
        ("nsigma", json!(0.0)),
        ("interactive", json!(false)),
        ("fullsummary", json!(false)),
        ("fastnoise", json!(true)),
        ("usemask", json!("user")),
        ("mask", json!("")),
        ("pbmask", json!(0.0)),
        ("sidelobethreshold", json!(3.0)),
        ("noisethreshold", json!(5.0)),
        ("lownoisethreshold", json!(1.5)),
        ("negativethreshold", json!(0.0)),
        ("smoothfactor", json!(1.0)),
        ("minbeamfrac", json!(0.3)),
        ("cutthreshold", json!(0.01)),
        ("growiterations", json!(75)),
        ("dogrowprune", json!(true)),
        ("verbose", json!(false)),
    ];
    entries
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
}

/// Validated request for standalone image-domain `deconvolve`.
#[derive(Clone, Debug, PartialEq)]
pub struct DeconvolveRequest {
    /// Underlying imaging configuration parsed with `tclean` semantics.
    ///
    /// Image dimensions, Stokes axes, and `specmode` (`mfs` vs `cube`) are
    /// finalized when the on-disk `.residual` / `.psf` headers are inspected.
    pub imaging: ImagingRequest,
    /// Whether the returned `summaryminor` includes CASA's full minor-cycle
    /// diagnostic fields (`startIterDone`, `startPeakRes`, etc.).
    pub fullsummary: bool,
}

impl DeconvolveRequest {
    /// Parse and validate sparse or complete CASA `deconvolve` parameters.
    ///
    /// # Errors
    ///
    /// Returns [`TcleanRefusal`] if `imagename` is missing/empty,
    /// `interactive=True`, or any parameter violates CASA's `deconvolve` /
    /// `tclean` rules.
    pub fn from_parameters(values: &Map<String, Value>) -> Result<Self, TcleanRefusal> {
        let mut merged = default_tclean_parameters();
        for (key, value) in default_deconvolve_parameters() {
            merged.insert(key, value);
        }
        for (key, value) in values {
            merged.insert(key.clone(), value.clone());
        }
        if merged.get("interactive").and_then(Value::as_bool) == Some(true) {
            return Err(TcleanRefusal::new(
                "interactive",
                "interactive=True is not implemented by casa-rs yet (#2698)",
            ));
        }
        let imagename = parse_imagename(merged.get("imagename"))?;
        merged.insert("imagename".to_string(), Value::String(imagename));

        let fullsummary = match merged.get("fullsummary") {
            Some(Value::Bool(flag)) => *flag,
            Some(other) => {
                return Err(TcleanRefusal::new(
                    "fullsummary",
                    format!(
                        "deconvolve parameter \"fullsummary\": expected True or False, found {other}"
                    ),
                ));
            }
            None => false,
        };

        // Dummy visibility and spatial fields satisfied so ImagingRequest::from_tclean
        // can reuse all shared validation/parsing; image geometry is overwritten from
        // the on-disk `.psf`/`.residual` headers during execution.
        merged.insert("vis".to_string(), json!("__deconvolve__"));
        merged.insert("imsize".to_string(), json!([4, 4]));
        merged.insert("cell".to_string(), json!("1arcsec"));
        merged.insert("calcpsf".to_string(), json!(false));
        merged.insert("calcres".to_string(), json!(false));
        let niter = merged.get("niter").and_then(Value::as_i64).unwrap_or(100);
        merged.insert("cycleniter".to_string(), json!(niter));
        merged.insert("cyclefactor".to_string(), json!(1.0));

        let canonical = merge_tclean_defaults(&merged);
        let imaging = ImagingRequest::from_tclean(&canonical)?;
        Ok(Self {
            imaging,
            fullsummary,
        })
    }
}

fn parse_imagename(value: Option<&Value>) -> Result<String, TcleanRefusal> {
    let text = match value {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Array(items)) => match items.as_slice() {
            [] => String::new(),
            [Value::String(s)] => s.trim().to_string(),
            [other, ..] => {
                return Err(TcleanRefusal::new(
                    "imagename",
                    format!("deconvolve parameter \"imagename\": expected text, found {other}"),
                ));
            }
        },
        Some(other) => {
            return Err(TcleanRefusal::new(
                "imagename",
                format!("deconvolve parameter \"imagename\": expected text, found {other}"),
            ));
        }
        None => String::new(),
    };
    if text.is_empty() {
        return Err(TcleanRefusal::new("imagename", "Missing imagename"));
    }
    Ok(text)
}
