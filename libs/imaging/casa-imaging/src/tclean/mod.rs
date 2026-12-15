// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA `tclean`'s parameters, as the catalog's `tclean` surface resolves
//! them, read into one [`ImagingRequest`] (#931).
//!
//! The surface keeps all 92 of tclean's parameters active whatever the
//! modes, as CASA's task takes them, and this reader applies CASA's rules for
//! which parameters a mode reads (`task_tclean.py` and the
//! `SynthesisParams*::fromRecord` readers): a parameter the request's modes
//! do not read is ignored, as CASA ignores it (`nterms` without `mtmfs`,
//! `start` in `mfs`, `wprojplanes` with the standard gridder), and a value
//! casa-rs cannot honour in those modes is refused, naming the parameter and
//! the issue that tracks it. The catalog has already refused a non-default
//! value of a parameter casa-rs implements in no mode. Every parameter is
//! read exactly once, and a test resolves the surface and checks that none is
//! left over.
//!
//! The request holds a few values in casa-rs's own form: tclean's
//! `phasecenter` is a direction or a field id (`phasecenter`,
//! `phasecenter_field`), its `mask` a mask image or pixel boxes (`mask_image`,
//! `mask_box`), and its `cycleniter` the minor-cycle length
//! (`minor_cycle_length`); `nchan` is a cube's `channel_count`.

use std::{collections::BTreeSet, fmt, str::FromStr};

use casa_core::quanta::{Quantity, Unit};
use serde_json::{Map, Value, json};

use casa_imaging_model::Projection;

use crate::ImagingRequest;

mod defaults;
mod sdint;
mod sky_polygon;
mod user_mask;

pub use defaults::default_tclean_parameters;
pub(crate) use defaults::merge_tclean_defaults;
pub(crate) use sky_polygon::MaskPolygon;
pub(crate) use user_mask::{UserMask, user_mask};

/// The issue that tracks the projections casa-rs does not image in yet.
const PROJECTION_ISSUE: u32 = 1101;

/// A tclean value casa-rs refuses, and the parameter that holds it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct TcleanRefusal {
    /// The tclean parameter.
    pub parameter: String,
    /// Why it is refused.
    pub message: String,
}

impl TcleanRefusal {
    pub(crate) fn new(parameter: &str, message: impl Into<String>) -> Self {
        Self {
            parameter: parameter.to_string(),
            message: message.into(),
        }
    }

    /// `name = value`, which casa-rs does not implement yet; `issue` tracks
    /// it.
    fn not_yet(name: &str, value: impl fmt::Display, issue: u32) -> Self {
        Self::new(
            name,
            format!("{name}={value} is not implemented by casa-rs yet (#{issue})"),
        )
    }
}

impl ImagingRequest {
    /// The request tclean's resolved parameters `values` make: every
    /// parameter of the catalog's `tclean` surface, active or not, by name.
    /// The scan and observation selectors' catalog concepts (revision 2)
    /// keep their exact text; only an exactly empty string is unset.
    ///
    /// # Errors
    ///
    /// A value casa-rs cannot honour in the request's modes, or one the
    /// request cannot read (`imsize = [0]`), refused at its tclean parameter.
    pub fn from_tclean(values: &Map<String, Value>) -> Result<Self, TcleanRefusal> {
        Self::from_imager_values(values, false)
    }

    fn from_imager_values(
        values: &Map<String, Value>,
        explicit_mvc_grid: bool,
    ) -> Result<Self, TcleanRefusal> {
        let (request, _) = read(values, explicit_mvc_grid)?;
        let mut request: Self = serde_path_to_error::deserialize(Value::Object(request)).map_err(
            |error: serde_path_to_error::Error<serde_json::Error>| {
                // A MeasurementSet's selector is its own parameter.
                let parameter = match error
                    .path()
                    .iter()
                    .filter_map(|segment| match segment {
                        serde_path_to_error::Segment::Map { key } => Some(key.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .as_slice()
                {
                    ["vis", selector, ..] => *selector,
                    [key, ..] => tclean_parameter(key),
                    [] => "",
                };
                TcleanRefusal::new(
                    parameter,
                    format!("tclean parameter {parameter:?}: {}", error.inner()),
                )
            },
        )?;
        request.explicit_mvc_grid = explicit_mvc_grid;
        if values.get("specmode").and_then(Value::as_str) == Some("mvc") {
            // The cube's output depth is independent of the selected input
            // channels. CASA derives it from the selected bandwidth when
            // nchan is less than one.
            let nchan = values
                .get("nchan")
                .and_then(Value::as_i64)
                .ok_or_else(|| TcleanRefusal::new("nchan", "MVC needs an integer nchan"))?;
            if nchan < 1 {
                request.mvc_auto_channels = true;
            } else {
                let count = usize::try_from(nchan)
                    .ok()
                    .and_then(std::num::NonZeroUsize::new)
                    .ok_or_else(|| TcleanRefusal::new("nchan", "MVC nchan is too large"))?;
                request.mvc_output_channels = Some(count);
            }
        }
        request.validate_mask_image_list().map_err(|error| {
            TcleanRefusal::new(tclean_parameter(error.parameters), error.reason)
        })?;
        request
            .validate_mem_scope()
            .map_err(|error| TcleanRefusal::new(error.parameters, error.reason))?;
        crate::request::execution::validate_awp2_scope(&request)
            .map_err(|error| TcleanRefusal::new(error.parameters, error.reason))?;
        request
            .validate_psf_phase_centre()
            .map_err(|error| TcleanRefusal::new(error.parameters, error.reason))?;
        Ok(request)
    }

    /// Merge sparse `tclean`-named `overrides` over
    /// [`default_tclean_parameters`] and parse them via [`Self::from_tclean`].
    ///
    /// # Errors
    ///
    /// Returns any refusal reported by [`Self::from_tclean`].
    pub fn from_tclean_with_defaults(
        overrides: &Map<String, Value>,
    ) -> Result<Self, TcleanRefusal> {
        let merged = defaults::merge_tclean_defaults(overrides);
        Self::from_tclean(&merged)
    }
}

/// The tclean parameter a request field is read from.
fn tclean_parameter(field: &str) -> &str {
    match field {
        "phasecenter_field" => "phasecenter",
        "mask_box"
        | "mask_image"
        | "mask_polygon"
        | "mask_regions_before_image"
        | "explicit_empty_mask" => "mask",
        "minor_cycle_length" => "cycleniter",
        other => other,
    }
}

/// The request's fields from tclean's `values`, and the parameters read.
fn read(
    values: &Map<String, Value>,
    explicit_mvc_grid: bool,
) -> Result<(Map<String, Value>, BTreeSet<&str>), TcleanRefusal> {
    let mut tclean = Tclean {
        values,
        read: BTreeSet::new(),
        request: Map::new(),
    };
    let modes = tclean.modes()?;
    tclean.selection()?;
    tclean.geometry(&modes)?;
    tclean.spectral(&modes, explicit_mvc_grid)?;
    tclean.gridding(&modes)?;
    tclean.weighting(&modes)?;
    tclean.deconvolution(&modes)?;
    tclean.iteration()?;
    tclean.masking(&modes)?;
    tclean.extras()?;
    Ok((tclean.request, tclean.read))
}

/// The modes that decide which parameters the request reads.
struct Modes {
    cube: bool,
    mvc: bool,
    gridder: &'static str,
    /// Whether CASA keeps `mosweight` for the selected gridder name.
    per_field_density: bool,
    deconvolver: String,
    weighting: String,
    user_mask: bool,
    /// Whether the mask is CASA's automatic mask, which alone smooths.
    automatic_mask: bool,
}

/// tclean's values, each read once, and the request made from them.
struct Tclean<'a> {
    values: &'a Map<String, Value>,
    read: BTreeSet<&'a str>,
    request: Map<String, Value>,
}

impl<'a> Tclean<'a> {
    fn value(&mut self, name: &str) -> Result<&'a Value, TcleanRefusal> {
        let (key, value) = self.values.get_key_value(name).ok_or_else(|| {
            TcleanRefusal::new(name, format!("tclean parameter {name:?} is missing"))
        })?;
        self.read.insert(key.as_str());
        Ok(value)
    }

    fn mismatch(name: &str, expected: &str, value: &Value) -> TcleanRefusal {
        TcleanRefusal::new(
            name,
            format!("tclean parameter {name:?}: expected {expected}, found {value}"),
        )
    }

    fn text(&mut self, name: &str) -> Result<&'a str, TcleanRefusal> {
        let value = self.value(name)?;
        value
            .as_str()
            .map(str::trim)
            .ok_or_else(|| Self::mismatch(name, "text", value))
    }

    fn flag(&mut self, name: &str) -> Result<bool, TcleanRefusal> {
        let value = self.value(name)?;
        value
            .as_bool()
            .ok_or_else(|| Self::mismatch(name, "True or False", value))
    }

    fn integer(&mut self, name: &str) -> Result<i64, TcleanRefusal> {
        let value = self.value(name)?;
        value
            .as_i64()
            .ok_or_else(|| Self::mismatch(name, "an integer", value))
    }

    /// The non-blank items of a list of text, or of one text.
    fn texts(&mut self, name: &str) -> Result<Vec<&'a str>, TcleanRefusal> {
        let value = self.value(name)?;
        let items = match value {
            Value::Array(items) => items.iter().collect(),
            value => vec![value],
        };
        items
            .into_iter()
            .map(|item| {
                item.as_str()
                    .map(str::trim)
                    .ok_or_else(|| Self::mismatch(name, "text", value))
            })
            .filter(|item| !matches!(item, Ok("")))
            .collect()
    }

    /// The items of `name`, one per MeasurementSet: a list's items, or a
    /// lone value; with `count` MeasurementSets, a list of one or a lone
    /// value is each MeasurementSet's, and any length but one or `count` is
    /// refused with CASA's message.
    fn per_measurement_set(
        &mut self,
        name: &str,
        count: Option<usize>,
    ) -> Result<Vec<&'a Value>, TcleanRefusal> {
        let value = self.value(name)?;
        let items: Vec<&Value> = match value {
            Value::Array(items) => items.iter().collect(),
            value => vec![value],
        };
        match (count, items.as_slice()) {
            (None, _) => Ok(items),
            (Some(count), [item]) => Ok(vec![*item; count]),
            (Some(count), _) if items.len() == count => Ok(items),
            (Some(count), _) => Err(TcleanRefusal::new(
                name,
                format!("{name} must have a single entry, or {count} entries to match vis list"),
            )),
        }
    }

    /// A list of numbers, or one number, as casa-rs's comma-separated text.
    fn number_list(&mut self, name: &str) -> Result<String, TcleanRefusal> {
        let value = self.value(name)?;
        let items = match value {
            Value::Array(items) => items.iter().collect(),
            value => vec![value],
        };
        items
            .into_iter()
            .map(|item| {
                item.as_f64()
                    .map(|number| number.to_string())
                    .ok_or_else(|| Self::mismatch(name, "numbers", value))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|numbers| numbers.join(","))
    }

    /// Read parameters the request does not use: those its modes do not
    /// read, and those the catalog holds at the default casa-rs implements.
    fn ignore(&mut self, names: &[&str]) -> Result<(), TcleanRefusal> {
        for name in names {
            self.value(name)?;
        }
        Ok(())
    }

    fn set(&mut self, field: &str, value: impl Into<Value>) {
        self.request.insert(field.to_string(), value.into());
    }

    /// Copy `names` into the request unchanged.
    fn copy(&mut self, names: &[&str]) -> Result<(), TcleanRefusal> {
        for name in names {
            let value = self.value(name)?.clone();
            self.set(name, value);
        }
        Ok(())
    }

    /// Copy `names` when the catalog holds them: casa-rs's options of one
    /// gridder, inactive with the others.
    fn copy_present(&mut self, names: &[&str]) -> Result<(), TcleanRefusal> {
        for name in names {
            if self.values.contains_key(*name) {
                self.copy(&[name])?;
            }
        }
        Ok(())
    }

    fn modes(&mut self) -> Result<Modes, TcleanRefusal> {
        let named_specmode = self.text("specmode")?;
        let mvc = named_specmode == "mvc";
        let specmode = match named_specmode {
            // CASA reads `cont` as `mfs`; MVC's Taylor view is MFS.
            "cont" | "mfs" | "mvc" => "mfs",
            cube => cube,
        };
        self.set("specmode", specmode);
        // CASA projects w only with planes to project, `wprojplanes > 1` or
        // `-1`: with one plane, its default, wproject and widefield run
        // gridft (`SynthesisParamsGrid::fromRecord`; CASA 6.7.6.14 logs
        // "with ftmachine : gridft"), and with none, or fewer than -1, CASA
        // refuses them.
        let planes = self.values.get("wprojplanes").and_then(Value::as_i64);
        let gridder_name = self.text("gridder")?;
        let gridder = match gridder_name {
            // CASA's gridders by their FTMachine names (`SynthesisParamsGrid`).
            "standard" | "ft" | "gridft" => "standard",
            "wproject" | "wprojectft" | "widefield" => match planes {
                Some(planes) if planes > 1 || planes == -1 => "wproject",
                Some(1) => "standard",
                _ => {
                    return Err(TcleanRefusal::new(
                        "wprojplanes",
                        "the wproject gridder must be accompanied with wprojplanes>1 or \
                         wprojplanes=-1, as CASA's tclean requires",
                    ));
                }
            },
            "mosaic" | "mosaicft" | "ftmosaic" => "mosaic",
            "awproject" => "awproject",
            "awp2" => "awp2",
            "awprojectft" => {
                return Err(TcleanRefusal::not_yet(
                    "gridder",
                    "'awprojectft', CASA's other name for 'awproject' (give gridder='awproject', \
                     which casa-rs reads its AW options with)",
                    980,
                ));
            }
            other => {
                // Other direction-dependent gridders remain tracked.
                let issue = match other {
                    "awphpg" => 1305,
                    "imagemosaic" => 1306,
                    _ => 980,
                };
                return Err(TcleanRefusal::not_yet(
                    "gridder",
                    format!("{other:?}"),
                    issue,
                ));
            }
        };
        self.set("gridder", gridder);
        let deconvolver = self.text("deconvolver")?;
        if !matches!(
            deconvolver,
            "hogbom" | "clark" | "clarkstokes" | "mem" | "multiscale" | "mtmfs"
        ) {
            // Experimental choices beyond MEM are tracked separately.
            let issue = if deconvolver == "asp" { 223 } else { 1060 };
            return Err(TcleanRefusal::not_yet(
                "deconvolver",
                format!("{deconvolver:?}"),
                issue,
            ));
        }
        if mvc && deconvolver != "mtmfs" {
            return Err(TcleanRefusal::not_yet(
                "specmode",
                "'mvc' without deconvolver='mtmfs'",
                1069,
            ));
        }
        // CASA's tclean images nothing for this pair, whatever `nterms`
        // (`task_tclean.py` warns and returns before imaging).
        if deconvolver == "mtmfs" && matches!(specmode, "cube" | "cubedata") {
            return Err(TcleanRefusal::new(
                "deconvolver",
                format!(
                    "deconvolver='mtmfs' with specmode='{specmode}' is not supported: CASA's \
                     tclean images nothing for it, and so does casa-rs"
                ),
            ));
        }
        self.set("deconvolver", deconvolver);
        let weighting = self.text("weighting")?;
        if !matches!(
            weighting,
            "natural"
                | "uniform"
                | "superuniform"
                | "radial"
                | "briggs"
                | "briggsabs"
                | "briggsbwtaper"
        ) {
            return Err(TcleanRefusal::not_yet(
                "weighting",
                format!("{weighting:?}"),
                980,
            ));
        }
        // CASA's tclean images nothing for this pair (`task_tclean.py`).
        if weighting == "briggsbwtaper" && specmode == "mfs" {
            return Err(TcleanRefusal::new(
                "weighting",
                "weighting='briggsbwtaper' tapers each channel's bandwidth: CASA's tclean \
                 refuses it with specmode='mfs', and so does casa-rs",
            ));
        }
        // A shared cube density normally needs the source-frame frequency
        // swing. The per-field mosaic keeps CASA's fixed guard planes.
        let per_channel_density = !matches!(weighting, "natural" | "radial" | "superuniform")
            && self
                .values
                .get("perchanweightdensity")
                .and_then(Value::as_bool)
                != Some(false);
        let rest_mosaic_bandwidth_taper =
            gridder_name == "mosaic" && weighting == "briggsbwtaper" && self.flag("mosweight")?;
        if specmode == "cubesource"
            && per_channel_density
            && !rest_mosaic_bandwidth_taper
            && !(gridder == "awproject"
                && matches!(weighting, "briggs" | "uniform")
                && self.text("interpolation")? == "cubic")
        {
            return Err(TcleanRefusal::not_yet(
                "perchanweightdensity",
                format!(
                    "True with specmode='cubesource' and weighting='{weighting}' (a source-frame \
                     cube's per-channel density)"
                ),
                980,
            ));
        }
        self.set("weighting", weighting);
        let usemask = self.text("usemask")?;
        self.set("usemask", usemask);
        Ok(Modes {
            cube: specmode != "mfs",
            mvc,
            gridder,
            per_field_density: matches!(gridder_name, "mosaic" | "awp2"),
            deconvolver: deconvolver.to_string(),
            weighting: weighting.to_string(),
            user_mask: usemask == "user",
            automatic_mask: usemask == "auto-multithresh",
        })
    }

    /// The MeasurementSets of `vis`, each with its selection, as CASA's
    /// `ImagerParameters::checkAndFixSelectionPars` pairs them: a selector
    /// given as one text, or a list of one, applies to every MeasurementSet,
    /// and a longer list gives each MeasurementSet its own, in `vis`'s order;
    /// any other length is refused, as is a MeasurementSet named twice.
    /// Compile images the MeasurementSets in CASA's order, each with its
    /// own selection.
    fn selection(&mut self) -> Result<(), TcleanRefusal> {
        self.copy(&["imagename"])?;
        // CASA's tclean selects whatever selectdata says: its parameter
        // classes never read it (`task_tclean.py`).
        self.ignore(&["selectdata"])?;
        let vis = self.per_measurement_set("vis", None)?;
        if vis.is_empty() {
            return Err(TcleanRefusal::new("vis", "Input MS list is empty"));
        }
        // CASA's `check_mslist` refuses a MeasurementSet named twice. It
        // compares each later entry with the first only, as text; any
        // repeat, by canonical path, is refused here
        // (docs/CASA (C++) bugs.md).
        let mut named = Vec::with_capacity(vis.len());
        let mut selections = Vec::with_capacity(vis.len());
        for path in vis {
            let text = path
                .as_str()
                .ok_or_else(|| Self::mismatch("vis", "a path", path))?;
            let key = std::fs::canonicalize(text).unwrap_or_else(|_| text.into());
            if named.contains(&key) {
                return Err(TcleanRefusal::new(
                    "vis",
                    format!("{text} is contained in the list more than once."),
                ));
            }
            named.push(key);
            selections.push(Map::from_iter([("vis".to_string(), json!(text))]));
        }
        let count = selections.len();
        // Field, scan, observation, antenna and time keep their exact
        // text so their grammars can interpret the padding. The other
        // selector readers currently receive trimmed text.
        for (name, trim) in [
            ("field", false),
            ("spw", true),
            ("uvrange", true),
            ("intent", true),
            ("scan", false),
            ("observation", false),
            ("antenna", false),
            ("timerange", false),
        ] {
            let values = self.per_measurement_set(name, Some(count))?;
            for (selection, value) in selections.iter_mut().zip(values) {
                let text = value
                    .as_str()
                    .ok_or_else(|| Self::mismatch(name, "text", value))?;
                let text = if trim { text.trim() } else { text };
                // `MSSpwGram` reads a lone `*` as every spectral window, every
                // channel: what an empty selector selects.
                let text = if name == "spw" && text == "*" {
                    ""
                } else {
                    text
                };
                selection.insert(name.to_string(), json!(text));
            }
        }
        self.set(
            "vis",
            Value::Array(selections.into_iter().map(Value::Object).collect()),
        );
        let column = match self.text("datacolumn")?.to_ascii_lowercase().as_str() {
            // CASA images DATA when CORRECTED_DATA is absent.
            "corrected" => "none",
            "data" | "observed" => "data",
            other => {
                return Err(TcleanRefusal::new(
                    "datacolumn",
                    format!("datacolumn={other:?} is neither 'data' nor 'corrected'"),
                ));
            }
        };
        self.set("datacolumn", column);
        Ok(())
    }

    fn geometry(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        self.copy(&["imsize", "stokes", "startmodel", "outlierfile"])?;
        let cell = self.value("cell")?;
        if cell.as_array().is_some_and(Vec::is_empty) {
            return Err(TcleanRefusal::new(
                "cell",
                "cell is required: give the cell size, for example cell='1arcsec', as CASA's \
                 tclean requires",
            ));
        }
        self.set("cell", cell.clone());
        // A field id (`3`, or `'3'`) or a direction.
        let centre = self.text("phasecenter")?;
        let field = !centre.is_empty() && centre.bytes().all(|byte| byte.is_ascii_digit());
        self.set(
            "phasecenter",
            if field || centre.is_empty() {
                "none"
            } else {
                centre
            },
        );
        self.set("phasecenter_field", if field { centre } else { "none" });
        let psf = self.text("psfphasecenter")?;
        self.set(
            "psfphasecenter",
            if modes.gridder == "mosaic" && !psf.is_empty() {
                psf
            } else {
                "none"
            },
        );
        self.projection()?;
        let vptable = self.text("vptable")?;
        let accepts_vptable = matches!(modes.gridder, "standard" | "wproject" | "mosaic");
        if modes.mvc && !vptable.is_empty() && accepts_vptable {
            return Err(TcleanRefusal::not_yet(
                "vptable",
                "a supplied beam with MVC",
                1307,
            ));
        }
        self.set("vptable", if accepts_vptable { vptable } else { "" });
        Ok(())
    }

    /// CASA's `projection` (`SynthesisParamsImage::fromRecord`): `NCP`, which
    /// CASA writes as a slanted `SIN`, or any of casacore's projections,
    /// spelt as `Projection::type` reads them; any other text CASA refuses.
    /// casa-rs images in those [`Projection::from_casa_name`] names. The
    /// catalog trims the text first, as it does every string, so `' TAN'`
    /// is `TAN` here where CASA refuses it (`docs/CASA (C++) bugs.md`).
    fn projection(&mut self) -> Result<(), TcleanRefusal> {
        const CASACORE: [&str; 27] = [
            "AZP", "SZP", "TAN", "SIN", "STG", "ARC", "ZPN", "ZEA", "AIR", "CYP", "CEA", "CAR",
            "MER", "COP", "COE", "COD", "COO", "SFL", "PAR", "MOL", "AIT", "BON", "PCO", "TSC",
            "CSC", "QSC", "HPX",
        ];
        // CASA first constructs Projection(type) without any parameters.
        // These names require a parameter at that point and throw.
        const CASA_REQUIRED_PARAMETER: [&str; 5] = ["COP", "COE", "COD", "COO", "BON"];
        let name = self.text("projection")?;
        if (name != "NCP" && !CASACORE.contains(&name)) || CASA_REQUIRED_PARAMETER.contains(&name) {
            return Err(TcleanRefusal::new(
                "projection",
                format!("Invalid projection code : {name}, as CASA's tclean refuses it"),
            ));
        }
        // tclean always supplies two zeros to casacore's Projection.
        let invalid_parameters = match name {
            "ZPN" => Some("ZPN requires a nonzero coefficient"),
            "CYP" => Some("CYP requires a nonzero cylinder radius"),
            "CEA" => Some("CEA requires a positive scale parameter"),
            "HPX" => Some("HPX requires positive facet parameters"),
            _ => None,
        };
        if let Some(reason) = invalid_parameters {
            return Err(TcleanRefusal::new(
                "projection",
                format!("Invalid parameter value: {reason}, as CASA's tclean reports"),
            ));
        }
        if Projection::from_casa_name(name).is_none() {
            return Err(TcleanRefusal::not_yet(
                "projection",
                format!("{name:?}"),
                PROJECTION_ISSUE,
            ));
        }
        self.set("projection", name);
        Ok(())
    }

    fn spectral(&mut self, modes: &Modes, explicit_mvc_grid: bool) -> Result<(), TcleanRefusal> {
        // CASA reads reffreq in every mode; a cube ignores it after reading.
        self.copy(&["reffreq"])?;
        self.copy(&["channel_start", "perchanweightdensity"])?;
        let nchan = self.integer("nchan")?;
        let count = self.value("channel_count")?.clone();
        let counted = count
            .as_str()
            .is_none_or(|text| !matches!(text.trim(), "" | "none"));
        let channel_count = match nchan {
            -1 => count,
            _ if !modes.cube => count,
            n if n < 1 => {
                return Err(TcleanRefusal::new(
                    "nchan",
                    format!("nchan={n}: give -1 for every channel or a positive count"),
                ));
            }
            _ if counted => {
                return Err(TcleanRefusal::new(
                    "channel_count",
                    "give a cube's channel count once: nchan, or casa-rs's channel_count",
                ));
            }
            n => json!(n),
        };
        self.set("channel_count", channel_count);
        let start = self.text("start")?;
        let width = self.text("width")?;
        let outframe = self.text("outframe")?;
        let veltype = self.text("veltype")?;
        let restfreq = self.rest_frequencies()?;
        let interpolation = self.text("interpolation")?;
        // CASA's image header takes its spectral frame and rest frequencies
        // from these in every mode (`buildCoordinateSystemCore`).
        let frame = output_frame(outframe)?;
        self.set("restfreq", restfreq);
        if !modes.cube && !explicit_mvc_grid {
            // An mfs image's REST axis would grid the data's frequencies
            // unconverted (CASA's `freqFrameValid` is false), which casa-rs's
            // continuum does not.
            if frame == "REST" {
                return Err(TcleanRefusal::not_yet(
                    "outframe",
                    "'REST' with specmode='mfs'",
                    980,
                ));
            }
            self.set("outframe", frame);
            // CASA reads none of the cube's other axis controls in mfs.
            for (field, value) in [
                ("start", "none"),
                ("width", "none"),
                ("veltype", "RADIO"),
                ("interpolation", "linear"),
            ] {
                self.set(field, value);
            }
            return Ok(());
        }
        let convention = velocity_convention(veltype)?;
        self.set("start", start);
        self.set("width", width);
        self.set("outframe", frame);
        self.set("veltype", convention);
        self.set("interpolation", interpolation);
        Ok(())
    }

    /// tclean's rest frequencies, `none` when it gives none. CASA's first is
    /// the image's rest frequency and the others follow it in the header
    /// (`buildCoordinateSystemCore`); CASA reads a blank entry as a zero
    /// frequency, which casa-rs does not represent.
    fn rest_frequencies(&mut self) -> Result<Value, TcleanRefusal> {
        let value = self.value("restfreq")?;
        let items = match value {
            Value::Array(items) => items.iter().collect(),
            value => vec![value],
        };
        let texts = items
            .into_iter()
            .map(|item| {
                item.as_str()
                    .map(str::trim)
                    .ok_or_else(|| Self::mismatch("restfreq", "text", value))
            })
            .collect::<Result<Vec<_>, _>>()?;
        match texts.as_slice() {
            [] | [""] => Ok(json!("none")),
            texts if texts.contains(&"") => Err(TcleanRefusal::not_yet(
                "restfreq",
                "a list of rest frequencies with a blank entry",
                980,
            )),
            texts => Ok(json!(texts)),
        }
    }

    fn gridding(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        self.copy(&["pblimit"])?;
        if modes.gridder == "awp2" {
            self.awp2_controls(modes.mvc)?;
        }
        if modes.gridder == "awproject" {
            self.copy(&["computepastep", "rotatepastep"])?;
        } else {
            self.ignore(&["rotatepastep"])?;
            if modes.gridder != "awp2" {
                self.ignore(&["computepastep"])?;
            }
        }
        let usepointing = self.flag("usepointing")?;
        if matches!(modes.gridder, "mosaic" | "awproject") {
            self.set("usepointing", usepointing);
        }
        let facets = self.integer("facets")?;
        let planes = self.integer("wprojplanes")?;
        if modes.gridder == "wproject"
            && facets != 1
            && (modes.cube
                || modes.deconvolver != "hogbom"
                || !matches!(modes.weighting.as_str(), "natural" | "uniform")
                || self.text("stokes")? != "I"
                || planes < 2)
        {
            return Err(TcleanRefusal::not_yet(
                "facets",
                "with these W-projection controls",
                1063,
            ));
        }
        match modes.gridder {
            "standard" | "wproject" => self.set("facets", facets),
            "mosaic" if facets != 1 => {
                return Err(TcleanRefusal::new(
                    "facets",
                    "the combination of mosaic gridding with multiple facets is not supported, \
                     as CASA's tclean refuses it",
                ));
            }
            "awproject" if facets != 1 => {
                return Err(TcleanRefusal::new(
                    "facets",
                    "AW projection requires facets=1. CASA uses wprojplanes>1 to include the W term.",
                ));
            }
            _ => {}
        }
        match (modes.gridder, planes) {
            ("wproject" | "awproject", -1) => self.set("wprojplanes", "none"),
            ("wproject" | "awproject" | "awp2", n) if n >= 1 => self.set("wprojplanes", n),
            ("awp2", n) => {
                return Err(TcleanRefusal::not_yet(
                    "wprojplanes",
                    format!("with AWP2 and {n} planes"),
                    1071,
                ));
            }
            ("wproject" | "awproject", n) => {
                return Err(TcleanRefusal::new(
                    "wprojplanes",
                    format!("wprojplanes={n}: give -1 to derive the planes, or a positive count"),
                ));
            }
            _ => {}
        }
        let normtype = self.text("normtype")?;
        if matches!(modes.gridder, "mosaic" | "awproject" | "awp2") {
            self.set("normtype", normtype);
        }
        // task_tclean.py keeps mosweight for mosaic and awp2. Its
        // mosaicft and ftmosaic aliases use the density over all fields.
        let mosweight = self.flag("mosweight")?;
        if matches!(modes.gridder, "mosaic" | "awp2") {
            self.set("mosweight", mosweight && modes.per_field_density);
        }
        self.aw_terms(modes)?;
        let cfcache = self.text("cfcache")?;
        let pointing = self.number_list("pointingoffsetsigdev")?;
        if modes.gridder == "awproject" {
            self.set(
                "pointingoffsetsigdev",
                if pointing.is_empty() {
                    "none".to_string()
                } else {
                    pointing
                },
            );
            if self.values.get("aw_cf_source").and_then(Value::as_str) == Some("casa-import") {
                if cfcache.is_empty() {
                    return Err(TcleanRefusal::new(
                        "cfcache",
                        "awproject with aw_cf_source='casa-import' reads an existing CASA \
                         convolution-function cache: name it with cfcache (generating one is \
                         #1070)",
                    ));
                }
                self.set("cfcache", cfcache);
            }
        }
        if modes.gridder == "awp2" && !self.values.contains_key("evla_surface") {
            self.set("evla_surface", "none");
        }
        self.copy_present(&[
            "aw_cf_source",
            "cf_resident_mb",
            "native_cf_cache",
            "evla_surface",
            "native_cf_policy",
            "native_cf_working_size",
            "native_cf_oversampling",
            "native_cf_cache_bytes",
            "native_cf_maximum_cells",
        ])
    }

    /// AWPLPG selects W planes and squint independently of AWProjectFT.
    fn awp2_controls(&mut self, mvc: bool) -> Result<(), TcleanRefusal> {
        let pa_step = self
            .value("computepastep")?
            .as_f64()
            .map(|step| step as f32)
            .filter(|step| step.is_finite() && *step > 0.0);
        let squint_supported = self.integer("wprojplanes")? > 1
            && (self.text("stokes")? == "IV" || (mvc && self.text("stokes")? == "I"));
        let controls = [
            (
                "computepastep",
                pa_step.is_some_and(|step| step >= 180.0 || squint_supported),
            ),
            ("facets", self.integer("facets")? == 1),
            ("usepointing", !self.flag("usepointing")?),
            ("parallel", !self.flag("parallel")?),
        ];
        for (parameter, supported) in controls {
            if !supported {
                return Err(TcleanRefusal::not_yet(
                    parameter,
                    "with this AWP2 configuration",
                    1071,
                ));
            }
        }
        self.set("computepastep", pa_step.expect("checked PA step"));
        Ok(())
    }

    /// The AW projection reads `aterm`, `psterm`, `wbawp` and `conjbeams`
    /// (`createAWPFTMachine`); the mosaic reads `conjbeams` alone.
    fn aw_terms(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        let read: &[&str] = match modes.gridder {
            "awproject" => &["aterm", "psterm", "wbawp", "conjbeams"],
            "mosaic" => &["conjbeams"],
            _ => &[],
        };
        for name in ["aterm", "psterm", "wbawp", "conjbeams"] {
            let value = self.flag(name)?;
            if read.contains(&name) {
                self.set(name, value);
            }
        }
        Ok(())
    }

    /// `npixels` and `noise` as `SynthesisImagerVi2::weight` reads them for
    /// the weighting (`task_tclean.py`'s `ImagerParameters` maps
    /// `briggsabs` to Briggs with `rmode = "abs"`, the only mode that reads
    /// `noise`).
    fn weighting(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        let npixels = self.integer("npixels")?;
        let noise = self.value("noise")?;
        let cells = match modes.weighting.as_str() {
            // `VisImagingWeight("natural")` and `("radial")` grid no density.
            "natural" | "radial" => 0,
            // `actualNpix = npixels`, or 3 when `npixels <= 0`.
            "superuniform" if npixels <= 0 => 3,
            // `task_tclean.py` returns before imaging.
            "briggsbwtaper" if npixels != 0 => {
                return Err(TcleanRefusal::new(
                    "npixels",
                    "weighting='briggsbwtaper' takes npixels=0: CASA's tclean images nothing \
                     otherwise, and casa-rs refuses it",
                ));
            }
            _ if npixels < 0 => {
                return Err(TcleanRefusal::new(
                    "npixels",
                    format!(
                        "npixels={npixels}: a uniform or Briggs density grid needs 0 (the \
                         image's cells) or a positive size; CASA's of negative size fails"
                    ),
                ));
            }
            _ => npixels,
        };
        self.set("npixels", cells);
        if modes.weighting != "briggsabs" {
            self.set("noise", "none");
            return Ok(());
        }
        // `noise.get("Jy")`: a flux density, which a bare number is not.
        let jy = noise
            .as_str()
            .and_then(|text| text.trim().parse::<Quantity>().ok())
            .filter(|quantity| !quantity.unit().name().is_empty())
            .and_then(|quantity| quantity.get_value_in(&Unit::from_str("Jy").ok()?).ok())
            .filter(|jy| jy.is_finite())
            .ok_or_else(|| {
                TcleanRefusal::new(
                    "noise",
                    format!("noise {noise}: weighting='briggsabs' needs a flux density, as 1.0Jy"),
                )
            })?;
        // CASA's denominator robust²·D + 2·noise² would vanish:
        // `SynthesisImagerVi2::weight` refuses this pair for a cube, and a
        // continuum image weighs every visibility infinite.
        if jy == 0.0 && self.values.get("robust").and_then(Value::as_f64) == Some(0.0) {
            return Err(TcleanRefusal::new(
                "noise",
                "weighting='briggsabs' with robust=0 and noise=0 divides by zero: CASA refuses \
                 it for a cube, and casa-rs in every mode",
            ));
        }
        self.set("noise", jy);
        Ok(())
    }

    fn deconvolution(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        self.copy(&[
            "smallscalebias",
            "pbcor",
            "robust",
            "uvtaper",
            "restoration",
        ])?;
        // `asp` reads these, and casa-rs refuses `asp`.
        self.ignore(&["fusedthreshold", "largestscale"])?;
        let scales = self.number_list("scales")?;
        let multiscale = matches!(modes.deconvolver.as_str(), "multiscale" | "mtmfs");
        self.set(
            "scales",
            if multiscale && !scales.is_empty() {
                scales
            } else {
                "none".to_string()
            },
        );
        let nterms = self.integer("nterms")?;
        self.set(
            "nterms",
            if modes.deconvolver == "mtmfs" {
                nterms
            } else {
                1
            },
        );
        let beam = self.restoring_beam()?;
        self.set("restoringbeam", beam);
        Ok(())
    }

    /// CASA's `restoringbeam` (`SynthesisParamsDeconv::fromRecord`), one
    /// text or a list: `''` or `[]` restores each plane with its fitted
    /// beam and `'common'` with one beam enclosing them; one, two or three
    /// entries are a beam's `[major, minor, angle]`, a circle of the one
    /// axis or an angle of zero when not given. CASA reads any other number
    /// of entries as no beam, and restores with the fitted beams.
    fn restoring_beam(&mut self) -> Result<Value, TcleanRefusal> {
        let value = self.value("restoringbeam")?;
        let items = match value {
            Value::Array(items) => items.iter().collect(),
            value => vec![value],
        };
        let texts = items
            .into_iter()
            .map(|item| {
                item.as_str()
                    .map(str::trim)
                    .ok_or_else(|| Self::mismatch("restoringbeam", "text", value))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(match texts.as_slice() {
            [] | [""] => json!("none"),
            ["common"] => json!("common"),
            [axis] => json!([axis, axis, "0deg"]),
            [major, minor] => json!([major, minor, "0deg"]),
            [major, minor, angle] => json!([major, minor, angle]),
            _ => json!("none"),
        })
    }

    fn iteration(&mut self) -> Result<(), TcleanRefusal> {
        self.copy(&[
            "niter",
            "gain",
            "threshold",
            "nsigma",
            "cyclefactor",
            "minpsffraction",
            "maxpsffraction",
            "nmajor",
            "psfcutoff",
            "parallel",
            "savemodel",
            "calcres",
            "calcpsf",
        ])?;
        // `restart` chooses the output names before the request runs
        // (`ImagingRequest::with_tclean_output_policy`).
        self.ignore(&["interactive", "fullsummary", "restart"])?;
        let niter = self
            .values
            .get("niter")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        // CASA's `checkAndFixIterationPars`: a cycleniter of zero or less,
        // or more than niter, is niter.
        let length = match self.integer("cycleniter")? {
            n if n <= 0 || n > niter => niter.max(1),
            n => n,
        };
        self.set("minor_cycle_length", length);
        Ok(())
    }

    fn masking(&mut self, modes: &Modes) -> Result<(), TcleanRefusal> {
        self.copy(&[
            "sidelobethreshold",
            "noisethreshold",
            "lownoisethreshold",
            "negativethreshold",
            "minbeamfrac",
            "growiterations",
            "cutthreshold",
            "dogrowprune",
            "minpercentchange",
            "verbose",
            "fastnoise",
        ])?;
        // CASA's automatic mask smooths by smoothfactor beams and fails on a
        // beam of no positive width (`GaussianBeam::setMajorMinor`).
        let smoothfactor = self.value("smoothfactor")?.clone();
        let cleans = self
            .values
            .get("niter")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            > 0;
        if modes.automatic_mask
            && cleans
            && smoothfactor.as_f64().is_some_and(|factor| factor <= 0.0)
        {
            return Err(TcleanRefusal::new(
                "smoothfactor",
                "CASA's auto-multithresh smooths its mask by a beam of positive width: \
                 smoothfactor must be positive, as CASA's tclean requires",
            ));
        }
        self.set("smoothfactor", smoothfactor);
        // CASA bounds pbmask in every mask mode (`SynthesisParamsDeconv::verify`).
        let pbmask = self.value("pbmask")?.clone();
        match pbmask.as_f64() {
            Some(level) if level >= 1.0 => {
                return Err(TcleanRefusal::new("pbmask", "pbmask must be < 1.0"));
            }
            Some(level) if level < 0.0 => {
                return Err(TcleanRefusal::new(
                    "pbmask",
                    "pbmask must be a positive value",
                ));
            }
            _ => {}
        }
        self.set("pbmask", pbmask);
        let entries = self.texts("mask")?;
        // CASA reads `mask` with usemask='user' only.
        let UserMask {
            boxes,
            images,
            before_image,
            polygon,
        } = if modes.user_mask {
            user_mask(&entries)?
        } else {
            UserMask::default()
        };
        self.set(
            "explicit_empty_mask",
            modes.user_mask
                && !entries.is_empty()
                && boxes.is_empty()
                && images.is_empty()
                && polygon.is_none(),
        );
        self.set(
            "mask_box",
            if boxes.is_empty() {
                "none".to_string()
            } else {
                boxes.join(";")
            },
        );
        let paths = match images.as_slice() {
            [path] => json!(path),
            paths => json!(paths),
        };
        self.set("mask_image", paths);
        if let Some(before) = before_image {
            self.set("mask_regions_before_image", before);
        }
        if let Some(polygon) = polygon {
            self.set("mask_polygon", json!(polygon));
        }
        Ok(())
    }

    fn extras(&mut self) -> Result<(), TcleanRefusal> {
        self.copy(&[
            "ddid",
            "hogbom_iteration_mode",
            "write_pb",
            "fitspw",
            "fitorder",
            "save_continuum_residual",
            "backend",
            "gridprecision",
            "stage_timing",
            "metal_stage_timing",
            "science_trace",
        ])
    }
}

/// An image's spectral frame, in casacore's spelling.
fn output_frame(text: &str) -> Result<String, TcleanRefusal> {
    let frame = text.to_ascii_uppercase();
    match frame.as_str() {
        "LSRK" | "BARY" | "TOPO" | "REST" => Ok(frame),
        _ => Err(TcleanRefusal::not_yet("outframe", format!("{text:?}"), 980)),
    }
}

/// A cube's velocity convention, in casacore's spelling: `z` is optical and
/// `relativistic` (or `true`) is `beta`, as in `MDoppler`.
fn velocity_convention(text: &str) -> Result<&'static str, TcleanRefusal> {
    match text.to_ascii_lowercase().as_str() {
        "radio" => Ok("RADIO"),
        "optical" | "z" => Ok("OPTICAL"),
        "beta" | "relativistic" | "true" => Ok("BETA"),
        _ => Err(TcleanRefusal::not_yet("veltype", format!("{text:?}"), 980)),
    }
}

#[cfg(test)]
#[path = "../tclean_tests.rs"]
mod tests;
