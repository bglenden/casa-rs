// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve CASA `tsdimaging` parameters for single- and multi-MS inputs.
use std::collections::BTreeMap;
use std::path::PathBuf;

use casa_coordinates::Coordinate;
use casa_core::quanta::{Quantity, Unit};
use casa_imaging_singledish::{GridFunction, KernelParameters};
use casa_ms::selection::syntax::parse_spw_selector;
use casa_observation::{AntennaId, Catalogue, FieldId, Observation, ScanId, WindowId};
use serde_json::{Map, Value};

use super::spectral::{
    SpectralGridSpec, SpectralMode, StokesSelection, parse_axis_value, parse_interpolation,
    parse_outframe, parse_specmode, parse_veltype,
};
use super::{
    TotalPowerError, TotalPowerProducts, TotalPowerRequest, coordinates, failure, geometry,
};
use crate::RunContext;

/// Return the canonical CASA 6.7.6 `tsdimaging` parameter defaults as plain JSON.
#[must_use]
pub fn default_parameters() -> Map<String, Value> {
    let value = serde_json::json!({
        "infiles": [],
        "outfile": "",
        "overwrite": false,
        "field": ["none"],
        "spw": ["none"],
        "antenna": [""],
        "scan": [""],
        "intent": ["OBSERVE_TARGET#ON_SOURCE"],
        "timerange": [""],
        "outframe": "",
        "mode": "channel",
        "nchan": -1,
        "start": 0,
        "width": 1,
        "veltype": "radio",
        "specmode": "cube",
        "interpolation": "linear",
        "pointingcolumn": "direction",
        "convertfirst": "never",
        "projection": "SIN",
        "imsize": [],
        "cell": [""],
        "phasecenter": "",
        "stokes": "I",
        "gridfunction": "BOX",
        "convsupport": -1,
        "truncate": -1,
        "gwidth": -1,
        "jwidth": -1,
        "clipminmax": false,
        "minweight": 0.1,
        "brightnessunit": "",
        "restfreq": [""]
    });
    match value {
        Value::Object(map) => map,
        _ => unreachable!("default map is an object"),
    }
}

/// Raw per-MS selection strings matching CASA `task_tsdimaging.py::SelectionHandler`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MsSelectorStrings {
    pub field: String,
    pub spw: String,
    pub antenna: String,
    pub scan: String,
    pub intent: String,
    pub timerange: String,
}

/// Resolved per-MS selection identifiers against one observation's [`Catalogue`].
#[derive(Debug, Clone, Default)]
pub(crate) struct MsSelection {
    pub intent: String,
    pub windows: Vec<WindowId>,
    pub window_channels: BTreeMap<WindowId, Vec<usize>>,
    pub fields: Vec<FieldId>,
    pub antennas: Vec<AntennaId>,
    pub scans: Vec<ScanId>,
}

/// CASA-named parameters resolved over the task's catalog defaults.
pub struct TotalPowerParameters<'a>(pub &'a Map<String, Value>);

impl TotalPowerParameters<'_> {
    /// One or more input MeasurementSets (or MSv4 processing sets).
    ///
    /// # Errors
    /// Missing `infiles`, empty list, or an empty/non-string path element.
    pub fn inputs(&self) -> Result<Vec<PathBuf>, TotalPowerError> {
        let paths = self.list("infiles")?;
        if paths.is_empty() {
            return Err(failure("infiles must contain a MeasurementSet"));
        }
        paths
            .into_iter()
            .map(|value| match value {
                Value::String(path) if !path.trim().is_empty() => Ok(PathBuf::from(path)),
                _ => Err(failure("infiles must contain MeasurementSet paths")),
            })
            .collect()
    }

    /// Reject unimplemented non-default parameters before opening inputs.
    pub(super) fn validate_unimplemented(&self) -> Result<(), TotalPowerError> {
        let col = self.optional_text("pointingcolumn").unwrap_or("direction");
        if !col.is_empty() && !col.eq_ignore_ascii_case("direction") {
            return Err(TotalPowerError::Unsupported {
                behavior: "non-default pointingcolumn",
                issue: 938,
            });
        }
        if self
            .0
            .get("clipminmax")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err(TotalPowerError::Unsupported {
                behavior: "clipminmax=True",
                issue: 938,
            });
        }
        let proj = self.optional_text("projection").unwrap_or("SIN");
        if !proj.is_empty() && !proj.eq_ignore_ascii_case("SIN") {
            return Err(TotalPowerError::Unsupported {
                behavior: "non-SIN projection",
                issue: 938,
            });
        }
        let convertfirst = self.optional_text("convertfirst").unwrap_or("never");
        if !convertfirst.is_empty() && !convertfirst.eq_ignore_ascii_case("never") {
            return Err(TotalPowerError::Unsupported {
                behavior: "non-default convertfirst",
                issue: 938,
            });
        }
        Ok(())
    }

    /// Expand per-MS selection parameters (`field`, `spw`, `antenna`, `scan`,
    /// `intent`, `timerange`) according to CASA's `SelectionHandler` rules:
    /// a scalar string or 1-element list broadcasts to all `ms_count` inputs;
    /// an `ms_count`-element list assigns one selector per input.
    pub(super) fn per_ms_selectors(
        &self,
        ms_count: usize,
    ) -> Result<Vec<MsSelectorStrings>, TotalPowerError> {
        let fields = self.expand_selector("field", ms_count)?;
        let spws = self.expand_selector("spw", ms_count)?;
        let antennas = self.expand_selector("antenna", ms_count)?;
        let scans = self.expand_selector("scan", ms_count)?;
        let intents = self.expand_selector("intent", ms_count)?;
        let timeranges = self.expand_selector("timerange", ms_count)?;
        for tr in &timeranges {
            if !tr.is_empty() {
                return Err(TotalPowerError::Unsupported {
                    behavior: "timerange selection",
                    issue: 938,
                });
            }
        }
        Ok((0..ms_count)
            .map(|i| {
                let spw = if spws[i].starts_with(':') {
                    format!("*{}", spws[i])
                } else {
                    spws[i].clone()
                };
                MsSelectorStrings {
                    field: fields[i].clone(),
                    spw,
                    antenna: antennas[i].clone(),
                    scan: scans[i].clone(),
                    intent: intents[i].clone(),
                    timerange: timeranges[i].clone(),
                }
            })
            .collect())
    }

    /// Parse the spectral regridding parameters (`mode`, `outframe`, `veltype`,
    /// `start`, `width`, `nchan`, `interpolation`, `specmode`).
    pub(super) fn spectral_spec(&self) -> Result<SpectralGridSpec, TotalPowerError> {
        let mode = SpectralMode::parse(self.optional_text("mode").unwrap_or("channel"))?;
        let outframe = parse_outframe(self.optional_text("outframe").unwrap_or(""))?;
        let veltype = parse_veltype(self.optional_text("veltype").unwrap_or("radio"))?;
        let interpolation =
            parse_interpolation(self.optional_text("interpolation").unwrap_or("linear"))?;
        let specmode = parse_specmode(self.optional_text("specmode").unwrap_or("cube"))?;
        let nchan_raw = self
            .0
            .get("nchan")
            .and_then(Value::as_i64)
            .ok_or_else(|| failure("nchan must be an integer"))?;
        let nchan = if nchan_raw == -1 {
            None
        } else if nchan_raw > 0 {
            Some(usize::try_from(nchan_raw).map_err(failure)?)
        } else {
            return Err(failure(format!(
                "nchan must be -1 or a positive integer, got {nchan_raw}"
            )));
        };
        let start = parse_axis_value(
            mode,
            "start",
            self.0.get("start").unwrap_or(&Value::String(String::new())),
        )?;
        let width = parse_axis_value(
            mode,
            "width",
            self.0.get("width").unwrap_or(&Value::String(String::new())),
        )?;
        Ok(SpectralGridSpec {
            mode,
            outframe,
            veltype,
            start,
            width,
            nchan,
            interpolation,
            specmode,
        })
    }

    /// Parse `stokes` parameter.
    pub(super) fn stokes(&self) -> Result<StokesSelection, TotalPowerError> {
        StokesSelection::parse(self.optional_text("stokes").unwrap_or("I"))
    }

    /// Parse optional explicit `restfreq` override in Hz.
    pub(super) fn rest_frequency_override(&self) -> Result<Option<f64>, TotalPowerError> {
        let rest = match self.0.get("restfreq") {
            Some(Value::Array(v)) if v.len() == 1 => &v[0],
            Some(Value::Array(v)) if v.is_empty() => return Ok(None),
            Some(value) => value,
            None => return Ok(None),
        };
        if rest == "" {
            return Ok(None);
        }
        let hz = number_or_quantity(rest, "Hz")?;
        if !hz.is_finite() || hz <= 0.0 {
            return Err(failure("restfreq must be finite and positive"));
        }
        Ok(Some(hz))
    }

    /// Resolve `gridfunction` and its pixel/angular kernel parameters.
    pub(super) fn kernel(&self, cell_width_rad: f64) -> Result<GridFunction, TotalPowerError> {
        let pixel_parameter = |name: &str| {
            let value = &self.0[name];
            if let Some(text) = value.as_str() {
                if let Ok(value) = text.trim_end_matches("pix").parse::<f64>() {
                    return if value.is_finite() {
                        Ok(value)
                    } else {
                        Err(failure("kernel parameters must be finite"))
                    };
                }
                quantity(text, "rad").map(|v| v / cell_width_rad)
            } else {
                number_or_quantity(value, "rad")
            }
        };
        GridFunction::from_casa(
            self.text("gridfunction")?,
            KernelParameters {
                convsupport: self.0["convsupport"]
                    .as_i64()
                    .ok_or_else(|| failure("convsupport must be an integer"))?,
                truncate: pixel_parameter("truncate")?,
                gwidth: pixel_parameter("gwidth")?,
                jwidth: pixel_parameter("jwidth")?,
            },
        )
        .map_err(failure)
    }

    /// Resolve publication settings (`outfile`, `overwrite`, `minweight`, `brightnessunit`).
    pub(super) fn products(
        &self,
        default_unit: String,
    ) -> Result<TotalPowerProducts, TotalPowerError> {
        let outfile = self.text("outfile")?;
        if outfile.is_empty() {
            return Err(failure("outfile must name an output stem"));
        }
        let brightness_unit = match self.text("brightnessunit")?.to_ascii_lowercase().as_str() {
            "" => default_unit,
            "k" => "K".into(),
            "jy/beam" => "Jy/beam".into(),
            _ => return Err(failure("brightnessunit must be K or Jy/beam")),
        };
        Ok(TotalPowerProducts {
            outfile: outfile.into(),
            overwrite: self.0["overwrite"]
                .as_bool()
                .ok_or_else(|| failure("overwrite must be boolean"))?,
            minweight: self.0["minweight"]
                .as_f64()
                .ok_or_else(|| failure("minweight must be numeric"))?,
            brightness_unit,
        })
    }

    /// Build the native request and publication policy for a single observation.
    ///
    /// # Errors
    /// Invalid geometry, unavailable channel/antenna/window, or unsupported mode.
    pub fn request(
        &self,
        observation: &dyn Observation,
        context: &RunContext,
    ) -> Result<(TotalPowerRequest, TotalPowerProducts), TotalPowerError> {
        self.validate_unimplemented()?;
        if self.text("outfile")?.is_empty() {
            return Err(failure("outfile must name an output stem"));
        }
        let catalogue = observation.catalogue();
        let selectors = self.per_ms_selectors(1)?;
        let selection = resolve_ms_selection(catalogue, &selectors[0])?;
        let selected = super::plan::selected_partitions(
            catalogue,
            &selection.intent,
            &selection.windows,
            &selection.fields,
            &selection.scans,
        )?;
        let entry = catalogue.partition(selected[0]);
        let spectral_spec = self.spectral_spec()?;
        let stokes = self.stokes()?;
        let rest_frequency_hz = self.rest_frequency_override()?;
        let ref_freq_hz = coordinates::rest_frequency(
            catalogue,
            selected[0],
            rest_frequency_hz,
            !selection.windows.is_empty(),
        )?;
        let sizes = self.list("imsize")?;
        let cells = self.list("cell")?;
        let phasecenter = self.text("phasecenter")?;
        let (direction, size, moving_source) = geometry::resolve_direction_and_size(
            observation,
            &selected,
            &selection.fields,
            &selection.antennas,
            &selection.scans,
            geometry::GeometrySpec {
                size_arg: &sizes,
                cell_arg: &cells,
                phasecenter,
                frequency_hz: ref_freq_hz,
            },
            context,
        )?;
        let kernel = self.kernel(direction.increment()[0].abs())?;
        let products = self.products(default_brightness_unit(entry))?;
        let native_channels = 0..entry.frequencies_hz.len();
        Ok((
            TotalPowerRequest {
                direction,
                size,
                channels: native_channels,
                intent: selection.intent,
                kernel,
                rest_frequency_hz,
                windows: selection.windows,
                window_channels: selection.window_channels,
                fields: selection.fields,
                antennas: selection.antennas,
                scans: selection.scans,
                moving_source,
                spectral: Some(spectral_spec),
                stokes,
            },
            products,
        ))
    }

    pub(super) fn text(&self, name: &str) -> Result<&str, TotalPowerError> {
        let value = self
            .0
            .get(name)
            .and_then(|v| match v {
                Value::Array(values) if values.len() == 1 => values[0].as_str(),
                value => value.as_str(),
            })
            .ok_or_else(|| failure(format!("{name} must be a string")))?;
        Ok(normalize_selector_none(name, value))
    }

    pub(super) fn optional_text(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .and_then(|v| match v {
                Value::Array(values) if values.len() == 1 => values[0].as_str(),
                value => value.as_str(),
            })
            .map(|value| normalize_selector_none(name, value))
    }

    pub(super) fn list(&self, name: &str) -> Result<Vec<Value>, TotalPowerError> {
        match self.0.get(name) {
            Some(Value::Array(values)) => Ok(values.clone()),
            Some(value) => Ok(vec![value.clone()]),
            None => Err(failure(format!("missing {name}"))),
        }
    }

    fn expand_selector(&self, name: &str, ms_count: usize) -> Result<Vec<String>, TotalPowerError> {
        let values = match self.0.get(name) {
            Some(Value::Array(items)) => items.as_slice(),
            Some(single) => std::slice::from_ref(single),
            None => return Ok(vec![String::new(); ms_count]),
        };
        let strings: Vec<String> = values
            .iter()
            .map(|v| {
                v.as_str()
                    .map(|s| normalize_selector_none(name, s.trim()).to_owned())
                    .ok_or_else(|| failure(format!("{name} entries must be strings")))
            })
            .collect::<Result<_, _>>()?;
        match strings.as_slice() {
            [] => Ok(vec![String::new(); ms_count]),
            [one] => Ok(vec![one.clone(); ms_count]),
            many if many.len() == ms_count => Ok(many.to_vec()),
            many => Err(failure(format!(
                "{name} length ({}) must be 1 or match infiles length ({ms_count})",
                many.len()
            ))),
        }
    }
}

fn normalize_selector_none<'a>(name: &str, value: &'a str) -> &'a str {
    if value == "none"
        && matches!(
            name,
            "intent" | "antenna" | "spw" | "field" | "scan" | "timerange"
        )
    {
        ""
    } else {
        value
    }
}

/// Resolve one MS's string selectors against its [`Catalogue`].
pub(crate) fn resolve_ms_selection(
    catalogue: &Catalogue,
    selectors: &MsSelectorStrings,
) -> Result<MsSelection, TotalPowerError> {
    let (windows, window_channels) = parse_windows(catalogue, &selectors.spw)?;
    let fields = parse_fields(catalogue, &selectors.field)?;
    let antennas = parse_antennas(catalogue, &selectors.antenna)?;
    let scans = parse_scans(&selectors.scan)?;
    Ok(MsSelection {
        intent: selectors.intent.clone(),
        windows,
        window_channels,
        fields,
        antennas,
        scans,
    })
}

type ParsedWindows = (Vec<WindowId>, BTreeMap<WindowId, Vec<usize>>);

fn parse_windows(catalogue: &Catalogue, text: &str) -> Result<ParsedWindows, TotalPowerError> {
    let trimmed = text.trim();
    if matches!(trimmed, "" | "none" | "*") {
        return Ok((Vec::new(), BTreeMap::new()));
    }
    let mut windows = Vec::new();
    let mut window_channels: BTreeMap<WindowId, Vec<usize>> = BTreeMap::new();
    for term in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (spw_part, chan_part) = match term.split_once(':') {
            Some((left, right)) => (left.trim(), Some(right.trim())),
            None => (term, None),
        };
        let matched = resolve_spw_ids(catalogue, spw_part)?;
        for id in matched {
            if !windows.contains(&id) {
                windows.push(id);
            }
            if let Some(chan_expr) = chan_part
                && !chan_expr.is_empty()
            {
                let nchan = catalogue
                    .partitions
                    .iter()
                    .find(|p| p.window == id)
                    .map(|p| p.frequencies_hz.len())
                    .ok_or_else(|| {
                        failure(format!("spectral window {} has no partitions", id.0))
                    })?;
                let parsed = parse_spw_selector(&format!("0:{chan_expr}")).map_err(failure)?;
                let Some(sel) = parsed.into_iter().next().and_then(|s| s.channels) else {
                    return Err(failure(format!("invalid channel selector {chan_expr:?}")));
                };
                let indices = sel.indices(nchan).map_err(failure)?;
                let entry = window_channels.entry(id).or_default();
                for ch in indices {
                    if !entry.contains(&ch) {
                        entry.push(ch);
                    }
                }
                entry.sort_unstable();
            }
        }
    }
    Ok((windows, window_channels))
}

fn resolve_spw_ids(catalogue: &Catalogue, expr: &str) -> Result<Vec<WindowId>, TotalPowerError> {
    if matches!(expr, "" | "*") {
        return Ok((0..catalogue.windows.len())
            .map(|id| WindowId(id as u32))
            .collect());
    }
    if let Some((lo_s, hi_s)) = expr.split_once('~') {
        let lo = lo_s
            .trim()
            .parse::<usize>()
            .map_err(|_| failure(format!("invalid spw range {expr:?}")))?;
        let hi = hi_s
            .trim()
            .parse::<usize>()
            .map_err(|_| failure(format!("invalid spw range {expr:?}")))?;
        if lo > hi || hi >= catalogue.windows.len() {
            return Err(failure(format!("spw range {expr:?} out of bounds")));
        }
        return Ok((lo..=hi).map(|id| WindowId(id as u32)).collect());
    }
    if let Ok(id) = expr.parse::<usize>() {
        if id < catalogue.windows.len() {
            return Ok(vec![WindowId(id as u32)]);
        }
        return Err(failure(format!("spw id {id} is out of range")));
    }
    let matched: Vec<WindowId> = catalogue
        .windows
        .iter()
        .enumerate()
        .filter(|(_, w)| glob_matches(&w.name, expr))
        .map(|(id, _)| WindowId(id as u32))
        .collect();
    if matched.is_empty() {
        return Err(TotalPowerError::Unsupported {
            behavior: "this spectral-window selector",
            issue: 938,
        });
    }
    Ok(matched)
}

fn parse_fields(catalogue: &Catalogue, text: &str) -> Result<Vec<FieldId>, TotalPowerError> {
    let trimmed = text.trim();
    if matches!(trimmed, "" | "none" | "*") {
        return Ok(Vec::new());
    }
    let mut selected = Vec::new();
    for term in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((lo_s, hi_s)) = term.split_once('~') {
            let lo = lo_s
                .trim()
                .parse::<usize>()
                .map_err(|_| failure(format!("invalid field range {term:?}")))?;
            let hi = hi_s
                .trim()
                .parse::<usize>()
                .map_err(|_| failure(format!("invalid field range {term:?}")))?;
            if lo > hi || hi >= catalogue.fields.len() {
                return Err(failure(format!("field range {term:?} out of bounds")));
            }
            selected.extend((lo..=hi).map(|id| FieldId(id as u32)));
        } else if let Ok(id) = term.parse::<usize>() {
            if id >= catalogue.fields.len() {
                return Err(failure(format!("field id {id} is out of range")));
            }
            selected.push(FieldId(id as u32));
        } else {
            let before = selected.len();
            for (id, field) in catalogue.fields.iter().enumerate() {
                if glob_matches(&field.name, term) {
                    selected.push(FieldId(id as u32));
                }
            }
            if selected.len() == before {
                return Err(failure(format!(
                    "Field selector {term:?} did not match any fields"
                )));
            }
        }
    }
    Ok(selected)
}

fn parse_antennas(catalogue: &Catalogue, text: &str) -> Result<Vec<AntennaId>, TotalPowerError> {
    let trimmed = text.trim();
    if matches!(trimmed, "" | "none" | "*" | "*&&&") {
        return Ok(Vec::new());
    }
    let mut selected = Vec::new();
    for raw in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let word = raw.strip_suffix("&&&").unwrap_or(raw).trim();
        if let Some((lo_s, hi_s)) = word.split_once('~') {
            let lo = lo_s
                .trim()
                .parse::<usize>()
                .map_err(|_| failure(format!("invalid antenna range {raw:?}")))?;
            let hi = hi_s
                .trim()
                .parse::<usize>()
                .map_err(|_| failure(format!("invalid antenna range {raw:?}")))?;
            if lo > hi || hi >= catalogue.antennas.len() {
                return Err(failure(format!("antenna range {raw:?} out of bounds")));
            }
            selected.extend((lo..=hi).map(|id| AntennaId(id as u32)));
        } else if let Ok(id) = word.parse::<usize>() {
            if id >= catalogue.antennas.len() {
                return Err(TotalPowerError::Unsupported {
                    behavior: "this autocorrelation antenna selector",
                    issue: 938,
                });
            }
            selected.push(AntennaId(id as u32));
        } else {
            let before = selected.len();
            for (id, ant) in catalogue.antennas.iter().enumerate() {
                if glob_matches(&ant.name, word) {
                    selected.push(AntennaId(id as u32));
                }
            }
            if selected.len() == before {
                return Err(TotalPowerError::Unsupported {
                    behavior: "this autocorrelation antenna selector",
                    issue: 938,
                });
            }
        }
    }
    Ok(selected)
}

fn parse_scans(text: &str) -> Result<Vec<ScanId>, TotalPowerError> {
    let trimmed = text.trim();
    if matches!(trimmed, "" | "none" | "*") {
        return Ok(Vec::new());
    }
    let mut scans = Vec::new();
    for term in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((lo_s, hi_s)) = term.split_once('~') {
            let lo = lo_s
                .trim()
                .parse::<u32>()
                .map_err(|_| failure(format!("invalid scan range {term:?}")))?;
            let hi = hi_s
                .trim()
                .parse::<u32>()
                .map_err(|_| failure(format!("invalid scan range {term:?}")))?;
            if lo > hi {
                return Err(failure(format!("scan range {term:?} is reversed")));
            }
            scans.extend((lo..=hi).map(ScanId));
        } else {
            let id = term
                .parse::<u32>()
                .map_err(|_| failure(format!("invalid scan selector {term:?}")))?;
            scans.push(ScanId(id));
        }
    }
    scans.sort_unstable();
    scans.dedup();
    Ok(scans)
}

pub(super) fn default_brightness_unit(entry: &casa_observation::PartitionEntry) -> String {
    use casa_observation::VisibilityUnits;
    // CASA takes the first declared unit in this order, even when the
    // preferred data column has no unit of its own.
    let unit = ["corrected", "float", "base"].into_iter().find_map(|name| {
        match &entry.data_group(name)?.1.units {
            VisibilityUnits::Undeclared => None,
            VisibilityUnits::Jansky => Some("Jy"),
            VisibilityUnits::Declared(unit) => Some(unit.as_str()),
        }
    });
    if unit.is_some_and(|unit| unit.trim().eq_ignore_ascii_case("K")) {
        "K".into()
    } else {
        "Jy/beam".into()
    }
}

fn glob_matches(name: &str, pattern: &str) -> bool {
    if !pattern.contains(['*', '?']) {
        return name == pattern;
    }
    let (text, pat) = (name.as_bytes(), pattern.as_bytes());
    let (mut ti, mut pi) = (0usize, 0usize);
    let (mut star, mut match_ti) = (None, 0usize);
    while ti < text.len() {
        if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == text[ti]) {
            ti += 1;
            pi += 1;
        } else if pi < pat.len() && pat[pi] == b'*' {
            star = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(star_pi) = star {
            pi = star_pi + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }
    pi == pat.len()
}

fn quantity(text: &str, unit: &str) -> Result<f64, TotalPowerError> {
    Quantity::read(text)
        .map_err(failure)?
        .get_value_in(&Unit::new(unit).map_err(failure)?)
        .map_err(failure)
}

fn number_or_quantity(value: &Value, unit: &str) -> Result<f64, TotalPowerError> {
    let number = match value {
        Value::Number(v) => v
            .as_f64()
            .ok_or_else(|| failure("numeric value is out of range"))?,
        Value::String(v) => v.parse().map_or_else(|_| quantity(v, unit), Ok)?,
        _ => return Err(failure("expected a number or quantity")),
    };
    if !number.is_finite() {
        return Err(failure("numeric value must be finite"));
    }
    Ok(number)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_observation::FieldEntry;
    use serde_json::json;

    fn dummy_catalogue(fields: &[&str]) -> Catalogue {
        let entries = fields
            .iter()
            .map(|name| FieldEntry {
                name: (*name).into(),
                phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
                reference_epoch: None,
                source_name: None,
                source: None,
                code: None,
                delay_centre: None,
                reference_centre: None,
                flagged: None,
                ephemeris: None,
            })
            .collect();
        Catalogue {
            fields: entries,
            ..Catalogue::default()
        }
    }

    #[test]
    fn field_name_matches_globs_and_exact_ids() {
        assert!(glob_matches("Sun_01", "Sun*"));
        assert!(glob_matches("Sun_01", "Sun_??"));
        assert!(!glob_matches("Sun_01", "Sun_?"));
        assert!(glob_matches("M100", "M100"));
        assert!(!glob_matches("M100", "M10"));

        let cat = dummy_catalogue(&["Sun", "3C279", "J1230+1223"]);
        assert_eq!(
            parse_fields(&cat, "0,1~2").unwrap(),
            vec![FieldId(0), FieldId(1), FieldId(2)]
        );
        assert_eq!(parse_fields(&cat, "J1230*").unwrap(), vec![FieldId(2)]);
        assert_eq!(parse_fields(&cat, "Sun").unwrap(), vec![FieldId(0)]);
        assert!(parse_fields(&cat, "99").is_err());
        assert!(parse_fields(&cat, "Missing*").is_err());
    }

    #[test]
    fn multi_ms_inputs_and_per_ms_selectors_broadcast_and_validate() {
        let mut map = default_parameters();
        map.insert("infiles".into(), json!(["a.ms", "b.ms", "c.ms"]));
        map.insert("field".into(), json!("M100"));
        map.insert("spw".into(), json!(["0", "1", "2"]));
        map.insert("scan".into(), json!(["1~3", "4", "5,7"]));
        let p = TotalPowerParameters(&map);
        assert_eq!(p.inputs().unwrap().len(), 3);
        let sel = p.per_ms_selectors(3).unwrap();
        assert_eq!(sel[0].field, "M100");
        assert_eq!(sel[2].field, "M100");
        assert_eq!(sel[0].spw, "0");
        assert_eq!(sel[1].spw, "1");
        assert_eq!(sel[2].spw, "2");
        assert_eq!(
            parse_scans(&sel[0].scan).unwrap(),
            vec![ScanId(1), ScanId(2), ScanId(3)]
        );
        assert_eq!(
            parse_scans(&sel[2].scan).unwrap(),
            vec![ScanId(5), ScanId(7)]
        );

        map.insert("spw".into(), json!(["0", "1"]));
        assert!(TotalPowerParameters(&map).per_ms_selectors(3).is_err());
    }
}
