// SPDX-License-Identifier: LGPL-3.0-or-later

//! Parameter parsing and request validation for CASA's `apparentsens` task.

use std::path::PathBuf;
use std::str::FromStr;

use casa_core::quanta::{Quantity, Unit};
use casa_imaging_model::{PolarizationCoordinate, Projection, UvTaper};
use serde_json::{Map, Value, json};

use crate::tclean::merge_tclean_defaults;
use crate::{
    BackendRequest, Deconvolver, Gridder, ImagingRequest, MeasurementSetSelection, SaveModel,
    SpecMode, TcleanRefusal, UseMask, Weighting,
};

/// Canonical CASA 6.7.6.14 parameter defaults for `apparentsens`.
#[must_use]
pub fn default_apparentsens_parameters() -> Map<String, Value> {
    let entries: [(&str, Value); 18] = [
        ("vis", json!("")),
        ("field", json!("")),
        ("spw", json!("")),
        ("intent", json!("")),
        ("selectdata", json!(true)),
        ("timerange", json!("")),
        ("uvrange", json!("")),
        ("antenna", json!("")),
        ("scan", json!("")),
        ("observation", json!("")),
        ("imsize", json!([100])),
        ("cell", json!([])),
        ("stokes", json!("I")),
        ("specmode", json!("mfs")),
        ("weighting", json!("natural")),
        ("robust", json!(0.5)),
        ("npixels", json!(0)),
        ("uvtaper", json!([""])),
    ];
    entries
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
}

/// Validated inputs for [`super::apparent_sensitivity`].
#[derive(Clone, Debug, PartialEq)]
pub struct ApparentSensRequest {
    /// Selected MeasurementSets and per-MS selection expressions.
    pub vis: Vec<MeasurementSetSelection>,
    /// Whether selection parameters are enabled (accepted for CASA compatibility).
    pub selectdata: bool,
    /// Image size `[nx, ny]` in pixels.
    pub imsize: [usize; 2],
    /// Cell size `[cx, cy]` in arcseconds.
    pub cell: [f64; 2],
    /// Requested Stokes or correlation coordinates.
    pub stokes: Vec<PolarizationCoordinate>,
    /// Spectral definition mode (`"mfs"` supported; others warn and run MFS).
    pub specmode: SpecMode,
    /// Weighting scheme (`Natural`, `Uniform`, `Superuniform`, `Radial`, or `Briggs`).
    pub weighting: Weighting,
    /// Briggs robustness parameter in `[-2.0, 2.0]`.
    pub robust: f64,
    /// Density grid size (`0` uses the image's own cells) or superuniform box half-width.
    pub npixels: usize,
    /// Optional Gaussian uv taper.
    pub uvtaper: Option<UvTaper>,
}

const ALLOWED_STOKES: [&str; 16] = [
    "I", "IQUV", "UV", "RRLL", "IQ", "V", "pseudoI", "QU", "YY", "RR", "Q", "U", "IV", "XX",
    "XXYY", "LL",
];

impl ApparentSensRequest {
    /// Parse and validate sparse or complete CASA `apparentsens` parameters.
    ///
    /// # Errors
    ///
    /// Returns [`TcleanRefusal`] if `vis` or `cell` is empty, `robust`,
    /// `weighting`, `stokes`, `specmode`, `imsize`, or `npixels` is invalid, or
    /// any selection expression cannot be parsed by `tclean` rules.
    pub fn from_parameters(values: &Map<String, Value>) -> Result<Self, TcleanRefusal> {
        let mut merged = default_apparentsens_parameters();
        for (key, value) in values {
            merged.insert(key.clone(), value.clone());
        }

        let selectdata = match merged.get("selectdata") {
            Some(Value::Bool(flag)) => *flag,
            Some(other) => {
                return Err(TcleanRefusal::new(
                    "selectdata",
                    format!("apparentsens parameter \"selectdata\": expected bool, found {other}"),
                ));
            }
            None => true,
        };

        let stokes_raw = merged
            .get("stokes")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| {
                TcleanRefusal::new("stokes", "apparentsens parameter \"stokes\" must be text")
            })?
            .to_string();
        if !ALLOWED_STOKES.contains(&stokes_raw.as_str()) {
            return Err(TcleanRefusal::new(
                "stokes",
                format!("stokes={stokes_raw:?} is not supported by apparentsens"),
            ));
        }

        let specmode_raw = merged
            .get("specmode")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| {
                TcleanRefusal::new(
                    "specmode",
                    "apparentsens parameter \"specmode\" must be text",
                )
            })?
            .to_string();
        let specmode = match specmode_raw.as_str() {
            "mfs" | "cont" => SpecMode::Mfs,
            "cube" => {
                tracing::warn!("The apparentsens task only supports specmode='mfs' at this time");
                SpecMode::Cube
            }
            "cubedata" => {
                tracing::warn!("The apparentsens task only supports specmode='mfs' at this time");
                SpecMode::Cubedata
            }
            "cubesource" => {
                tracing::warn!("The apparentsens task only supports specmode='mfs' at this time");
                SpecMode::Cubesource
            }
            other => {
                return Err(TcleanRefusal::new(
                    "specmode",
                    format!("specmode={other:?} is not supported by apparentsens"),
                ));
            }
        };

        let weighting_raw = merged
            .get("weighting")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| {
                TcleanRefusal::new(
                    "weighting",
                    "apparentsens parameter \"weighting\" must be text",
                )
            })?
            .to_string();
        if !matches!(
            weighting_raw.as_str(),
            "natural" | "uniform" | "superuniform" | "radial" | "briggs"
        ) {
            return Err(TcleanRefusal::new(
                "weighting",
                format!(
                    "weighting={weighting_raw:?} must be one of natural, uniform, superuniform, radial, briggs"
                ),
            ));
        }

        let robust = merged
            .get("robust")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .ok_or_else(|| {
                TcleanRefusal::new("robust", "apparentsens parameter \"robust\" must be finite")
            })?;
        if !(-2.0..=2.0).contains(&robust) {
            return Err(TcleanRefusal::new(
                "robust",
                format!("robust={robust} must lie in [-2.0, 2.0]"),
            ));
        }

        let mut tclean_overrides = Map::new();
        for key in [
            "vis",
            "field",
            "spw",
            "intent",
            "timerange",
            "uvrange",
            "antenna",
            "scan",
            "imsize",
            "cell",
            "weighting",
            "robust",
            "npixels",
            "uvtaper",
        ] {
            if let Some(val) = merged.get(key) {
                tclean_overrides.insert(key.to_string(), val.clone());
            }
        }
        if let Some(obs) = merged.get("observation") {
            let obs_val = match obs {
                Value::String(s) => Value::String(s.clone()),
                Value::Number(n) => Value::String(n.to_string()),
                other => {
                    return Err(TcleanRefusal::new(
                        "observation",
                        format!(
                            "apparentsens parameter \"observation\": expected text or integer, found {other}"
                        ),
                    ));
                }
            };
            tclean_overrides.insert("observation".to_string(), obs_val);
        }
        tclean_overrides.insert("imagename".to_string(), json!("__apparentsens__"));
        tclean_overrides.insert(
            "stokes".to_string(),
            json!(if stokes_raw == "pseudoI" {
                "I"
            } else {
                stokes_raw.as_str()
            }),
        );
        tclean_overrides.insert("specmode".to_string(), json!("mfs"));
        tclean_overrides.insert("selectdata".to_string(), json!(selectdata));

        if let Some(cell_val) = tclean_overrides.get("cell") {
            let cell_empty = match cell_val {
                Value::Array(items) => items.is_empty(),
                Value::String(text) => text.trim().is_empty(),
                _ => false,
            };
            if cell_empty {
                return Err(TcleanRefusal::new(
                    "cell",
                    "Invalid Image Parameter set : cellsize must be a single integer/string, or a vector of two integers/strings",
                ));
            }
            validate_cell_quantity(cell_val)?;
        }

        let canonical = merge_tclean_defaults(&tclean_overrides);
        let imaging = ImagingRequest::from_tclean(&canonical)?;

        let req = Self {
            vis: imaging.vis,
            selectdata,
            imsize: imaging.imsize,
            cell: imaging.cell,
            stokes: imaging.stokes,
            specmode,
            weighting: imaging.weighting,
            robust: imaging.robust,
            npixels: imaging.npixels,
            uvtaper: imaging.uvtaper,
        };
        let _ = req.to_imaging_request()?;
        Ok(req)
    }

    /// Build a validated [`ImagingRequest`] carrying the selection, geometry,
    /// and weighting settings of this `apparentsens` request.
    pub(super) fn to_imaging_request(&self) -> Result<ImagingRequest, TcleanRefusal> {
        if self.vis.is_empty() {
            return Err(TcleanRefusal::new("vis", "Input MS list is empty"));
        }
        let mut seen = Vec::with_capacity(self.vis.len());
        for selection in &self.vis {
            let path = &selection.vis;
            if path.as_os_str().is_empty() {
                return Err(TcleanRefusal::new("vis", "Input MS path is empty"));
            }
            let key = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
            if seen.contains(&key) {
                return Err(TcleanRefusal::new(
                    "vis",
                    format!(
                        "{} is contained in the list more than once.",
                        path.display()
                    ),
                ));
            }
            seen.push(key);
        }
        if self.imsize.contains(&0) {
            return Err(TcleanRefusal::new(
                "imsize",
                "imsize dimensions must be positive",
            ));
        }
        if self.cell.iter().any(|c| !c.is_finite() || *c <= 0.0) {
            return Err(TcleanRefusal::new(
                "cell",
                "cell sizes must be finite and positive",
            ));
        }
        if self.stokes.is_empty() {
            return Err(TcleanRefusal::new(
                "stokes",
                "stokes must name at least one polarization coordinate",
            ));
        }
        let kind = |coord: &PolarizationCoordinate| match coord {
            PolarizationCoordinate::StokesI
            | PolarizationCoordinate::StokesQ
            | PolarizationCoordinate::StokesU
            | PolarizationCoordinate::StokesV => 0_u8,
            PolarizationCoordinate::LinearXx
            | PolarizationCoordinate::LinearXy
            | PolarizationCoordinate::LinearYx
            | PolarizationCoordinate::LinearYy => 1_u8,
            PolarizationCoordinate::CircularRr
            | PolarizationCoordinate::CircularRl
            | PolarizationCoordinate::CircularLr
            | PolarizationCoordinate::CircularLl => 2_u8,
        };
        let mut stokes = self.stokes.clone();
        stokes.sort_unstable();
        stokes.dedup();
        let first_kind = kind(&stokes[0]);
        if !stokes.iter().all(|c| kind(c) == first_kind) {
            return Err(TcleanRefusal::new(
                "stokes",
                "stokes cannot mix Stokes parameters with linear or circular correlations",
            ));
        }
        if !matches!(
            self.weighting,
            Weighting::Natural
                | Weighting::Uniform
                | Weighting::Superuniform
                | Weighting::Radial
                | Weighting::Briggs
        ) {
            return Err(TcleanRefusal::new(
                "weighting",
                format!(
                    "weighting={:?} is not supported by apparentsens",
                    self.weighting
                ),
            ));
        }
        if !self.robust.is_finite() || !(-2.0..=2.0).contains(&self.robust) {
            return Err(TcleanRefusal::new(
                "robust",
                format!("robust={} must be finite and in [-2.0, 2.0]", self.robust),
            ));
        }
        if self.specmode != SpecMode::Mfs {
            tracing::warn!("The apparentsens task only supports specmode='mfs' at this time");
        }
        let npixels = match self.weighting {
            Weighting::Natural | Weighting::Radial => 0,
            Weighting::Superuniform if self.npixels == 0 => 3,
            _ => self.npixels,
        };
        let request = ImagingRequest {
            task_workspace: None,
            tclean_restart: false,
            continued_model: false,
            numbered_outlier_outputs: None,
            explicit_empty_mask: false,
            mask_regions_before_image: None,
            mask_polygon: None,
            mvc_output_channels: None,
            mvc_auto_channels: false,
            explicit_mvc_grid: false,
            single_dish: None,
            saved_density: None,
            strict_visibility_column: None,
            vis: self.vis.clone(),
            imagename: PathBuf::from("__apparentsens__"),
            imsize: self.imsize,
            cell: self.cell,
            projection: Projection::Sin,
            datacolumn: None,
            savemodel: SaveModel::None,
            outlierfile: None,
            phasecenter_field: None,
            ddid: None,
            phasecenter: None,
            psfphasecenter: None,
            vptable: None,
            channel_start: None,
            channel_count: None,
            stokes,
            specmode: SpecMode::Mfs,
            start: None,
            width: None,
            outframe: casa_core::measures::frequency::FrequencyRef::LSRK,
            veltype: casa_core::measures::doppler::DopplerRef::RADIO,
            interpolation: casa_ms::CubeInterpolation::Linear,
            restfreq: Vec::new(),
            reffreq: None,
            restoringbeam: casa_imaging_model::RestoringBeamPolicy::PerPlane,
            restoration: false,
            calcres: true,
            calcpsf: true,
            perchanweightdensity: false,
            niter: 0,
            threshold: 0.0,
            nmajor: None,
            gain: 0.1,
            nsigma: 0.0,
            psfcutoff: 0.35,
            minor_cycle_length: 0,
            cyclefactor: 1.0,
            deconvolver: Deconvolver::Hogbom,
            minpsffraction: 0.05,
            maxpsffraction: 0.8,
            nterms: 1,
            hogbom_iteration_mode: casa_imaging_model::HogbomIterationAccounting::CasaInclusive,
            scales: Vec::new(),
            smallscalebias: 0.0,
            usemask: UseMask::User,
            pbmask: 0.0,
            sidelobethreshold: 3.0,
            noisethreshold: 5.0,
            lownoisethreshold: 1.5,
            negativethreshold: 0.0,
            smoothfactor: 1.0,
            minbeamfrac: 0.3,
            growiterations: 75,
            dogrowprune: true,
            minpercentchange: -1.0,
            verbose: false,
            fastnoise: true,
            cutthreshold: 0.01,
            mask_box: Vec::new(),
            mask_images: Vec::new(),
            startmodel: Vec::new(),
            weighting: self.weighting,
            robust: self.robust,
            npixels,
            noise: None,
            uvtaper: self.uvtaper,
            gridder: Gridder::Standard {
                facets: std::num::NonZeroUsize::new(1).expect("nonzero"),
            },
            write_pb: false,
            pbcor: false,
            pblimit: 0.2,
            fitspw: None,
            fitorder: 0,
            save_continuum_residual: false,
            parallel: false,
            backend: BackendRequest::Cpu,
            gridprecision: None,
            ft_padding: None,
            synthesis_padding: None,
            diagnostics: casa_imaging_runtime::Diagnostics {
                stage_timing: false,
                metal_stage_timing: false,
                science_trace: false,
            },
        };
        request
            .validate()
            .map_err(|err| TcleanRefusal::new(err.parameters, err.reason))?;
        Ok(request)
    }
}

fn validate_cell_quantity(value: &Value) -> Result<(), TcleanRefusal> {
    let check_one = |item: &Value| -> Result<(), TcleanRefusal> {
        match item {
            Value::Number(n) => {
                if n.as_f64().is_some_and(|v| v.is_finite() && v > 0.0) {
                    Ok(())
                } else {
                    Err(TcleanRefusal::new("cell", format!("invalid cell {n}")))
                }
            }
            Value::String(text) => {
                let trimmed = text.trim();
                let qty = Quantity::from_str(trimmed).map_err(|e| {
                    TcleanRefusal::new("cell", format!("invalid cell {trimmed:?}: {e}"))
                })?;
                let arcsec = Unit::from_str("arcsec").expect("arcsec unit");
                let val = if qty.unit().name().is_empty() {
                    qty.value()
                } else {
                    qty.get_value_in(&arcsec).map_err(|e| {
                        TcleanRefusal::new("cell", format!("invalid cell {trimmed:?}: {e}"))
                    })?
                };
                if val.is_finite() && val > 0.0 {
                    Ok(())
                } else {
                    Err(TcleanRefusal::new(
                        "cell",
                        format!("cell {trimmed:?} must be positive"),
                    ))
                }
            }
            other => Err(TcleanRefusal::new(
                "cell",
                format!(
                    "Invalid Image Parameter set : expected cell number or quantity, found {other}"
                ),
            )),
        }
    };
    match value {
        Value::Array(items) if matches!(items.len(), 1 | 2) => {
            for item in items {
                check_one(item)?;
            }
            Ok(())
        }
        Value::Array(_) => Err(TcleanRefusal::new(
            "cell",
            "Invalid Image Parameter set : cellsize must be a single integer/string, or a vector of two integers/strings",
        )),
        other => check_one(other),
    }
}
