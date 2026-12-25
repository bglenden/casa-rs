// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared selection and image-definition parameter normalization for
//! `synthesisimager` (`selectdata`/`setdata` and `defineimage`/`setimage`).

use crate::synthesis_params::{self as params, Input, partition};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, RecordValue as Record, ScalarValue as S, Value as V};
use casa_ms::MeasurementSet;
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// Conventional positional arguments for `synthesisimager.setdata`.
#[derive(Clone, Debug)]
pub struct SetDataInput {
    /// Path to the MeasurementSet.
    pub msname: String,
    /// Spectral window / channel selection expression.
    pub spw: String,
    /// Optional lower frequency bound with units.
    pub freqbeg: String,
    /// Optional upper frequency bound with units.
    pub freqend: String,
    /// Frequency reference frame for `freqbeg` and `freqend` (default `LSRK`).
    pub freqframe: String,
    /// Field selection expression.
    pub field: String,
    /// Antenna / baseline selection expression.
    pub antenna: String,
    /// Time range selection expression.
    pub timestr: String,
    /// Scan selection expression.
    pub scan: String,
    /// Observation ID selection expression.
    pub obs: String,
    /// Scan intent / state selection expression.
    pub state: String,
    /// UV-distance range selection expression.
    pub uvdist: String,
    /// TaQL row selection expression.
    pub taql: String,
    /// Whether to write predicted model visibilities into `MODEL_DATA`.
    pub usescratch: bool,
    /// Whether to open the MeasurementSet read-only.
    pub readonly: bool,
    /// Whether to subtract an existing model incrementally.
    pub incrmodel: bool,
}

/// Phase-center input for conventional `synthesisimager.setimage`.
#[derive(Clone, Debug)]
pub enum PhaseCenterInput {
    /// Use the first selected field's phase center (`""` or `[]`).
    DefaultField,
    /// Use a specific `FIELD_ID`.
    FieldId(i32),
    /// Explicit direction string (`"J2000 ..."` or `"lon lat"`).
    Direction(String),
}

/// Spectral axis start or step input for `synthesisimager.setimage`.
#[derive(Clone, Debug)]
pub enum SpectralAxisInput {
    /// Unset (`[]` or `""`).
    Unset,
    /// Integer channel index or channel step.
    Channel(i32),
    /// Frequency or velocity quantity string (e.g. `"1.413GHz"`, `"25kHz"`).
    Quantity(String),
}

/// Conventional positional arguments for `synthesisimager.setimage`.
#[derive(Clone, Debug)]
pub struct SetImageInput {
    /// Base image prefix.
    pub imagename: String,
    /// Spatial pixels along X.
    pub nx: i32,
    /// Spatial pixels along Y (`< 1` copies `nx`).
    pub ny: i32,
    /// Cell size along X as a quantity string (default `"1arcsec"`).
    pub cellx: String,
    /// Cell size along Y as a quantity string (empty copies `cellx`).
    pub celly: String,
    /// Stokes selection (default `"I"`).
    pub stokes: String,
    /// Phase center specification.
    pub phasecenter: PhaseCenterInput,
    /// Channel count (`< 0` selects continuum MFS, `0` selects all channels, `> 0` selects cube).
    pub nchan: i32,
    /// Spectral start channel or quantity.
    pub freqstart: SpectralAxisInput,
    /// Spectral step in channels or quantity.
    pub freqstep: SpectralAxisInput,
    /// Optional list of rest-frequency quantity strings.
    pub restfreq: Vec<String>,
    /// Facets along each spatial axis.
    pub facets: i32,
    /// FT-machine / gridder name (default `"gridft"`).
    pub ftmachine: String,
    /// Number of spectral Taylor terms.
    pub ntaylorterms: i32,
    /// Optional reference frequency quantity string.
    pub reffreq: String,
    /// Celestial projection code (default `"SIN"`).
    pub projection: String,
    /// Distance to object quantity string (default `"0m"`).
    pub distance: String,
    /// Spectral reference frame (default `"LSRK"`).
    pub freqframe: String,
    /// Whether to track a moving source.
    pub tracksource: bool,
    /// Optional tracking direction string.
    pub trackdir: String,
    /// Whether existing images may be overwritten.
    pub overwrite: bool,
    /// FFT padding factor (`setimage` default is `1.0`).
    pub padding: f32,
    /// Whether to grid autocorrelations.
    pub useautocorr: bool,
    /// Whether to accumulate grids in double precision.
    pub usedoubleprec: bool,
    /// Number of W-projection planes.
    pub wprojplanes: i32,
    /// Convolution function name (default `"SF"`).
    pub convfunc: String,
    /// Optional starting model path.
    pub startmodel: String,
    /// A-term toggle.
    pub aterm: bool,
    /// PS-term toggle.
    pub psterm: bool,
    /// M-term toggle.
    pub mterm: bool,
    /// Wideband A-projection toggle.
    pub wbawp: bool,
    /// Convolution-function cache path.
    pub cfcache: String,
    /// Pointing correction toggle.
    pub usepointing: bool,
    /// Pointing-offset grouping thresholds.
    pub pointingoffsetsigdev: Vec<f64>,
    /// Primary-beam correction toggle.
    pub dopbcorr: bool,
    /// Conjugate beams toggle.
    pub conjbeams: bool,
    /// Parallactic-angle computation step in degrees.
    pub computepastep: f32,
    /// Parallactic-angle rotation step in degrees.
    pub rotatepastep: f32,
}

/// How the modular imager interacts with MeasurementSet model storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ModelMode {
    /// Opened read-only; no model writes permitted.
    ReadOnly,
    /// Opened writable without scratch column (`usescratch=false`).
    Virtual,
    /// Opened writable with `MODEL_DATA` scratch column (`usescratch=true`).
    Scratch,
}

/// Validated selection state for one MeasurementSet.
#[derive(Clone, Debug)]
pub(crate) struct SelectionState {
    /// Canonical 18-key `SynthesisParamsSelect` record.
    pub(crate) record: Record,
    /// Path to the MeasurementSet.
    pub(crate) ms_path: PathBuf,
    /// Original user `spw` selector before frequency tuning.
    pub(crate) base_spw: String,
    /// Effective `spw` selector after `freqbeg`/`freqend` or `tuneselectdata`.
    pub(crate) effective_spw: String,
    /// Representative field ID for frequency-to-channel conversion.
    pub(crate) first_field: usize,
    /// Whether the selection spans more than one field ID.
    pub(crate) multi_field: bool,
    /// Total number of channels in the first selected spectral window.
    pub(crate) first_spw_channels: usize,
    /// Model persistence mode.
    pub(crate) model_mode: ModelMode,
    /// Base `tclean`-style selection options.
    pub(crate) options: Map<String, Value>,
}

fn text(value: impl Into<String>) -> V {
    S::String(value.into()).into()
}

/// Convert positional [`SetDataInput`] into a canonical selection record for
/// the shared `select` path.
pub(crate) fn set_data_record(input: SetDataInput) -> Record {
    let mut rec = Record::default();
    let frame = if input.freqframe.is_empty() {
        "LSRK".to_string()
    } else {
        input.freqframe
    };
    for (k, v) in [
        ("msname", input.msname),
        ("spw", input.spw),
        ("freqbeg", input.freqbeg),
        ("freqend", input.freqend),
        ("outframe", frame.clone()),
        ("freqframe", frame),
        ("field", input.field),
        ("antenna", input.antenna),
        ("timestr", input.timestr),
        ("scan", input.scan),
        ("obs", input.obs),
        ("state", input.state),
        ("uvdist", input.uvdist),
        ("taql", input.taql),
        ("datacolumn", "corrected".to_string()),
    ] {
        rec.upsert(k, text(v));
    }
    rec.upsert("usescratch", S::Bool(input.usescratch).into());
    rec.upsert("readonly", S::Bool(input.readonly).into());
    rec.upsert("incrmodel", S::Bool(input.incrmodel).into());
    rec
}

/// Convert positional [`SetImageInput`] into `(impars, gridpars)` records for
/// the shared `define` path.
pub(crate) fn set_image_records(input: SetImageInput) -> Result<(Record, Record), String> {
    if input.nx <= 0 {
        return Err("Expected positive imsize".into());
    }
    let ny = if input.ny < 1 { input.nx } else { input.ny };
    if ny <= 0 {
        return Err("Expected positive imsize".into());
    }
    let cellx = if input.cellx.trim().is_empty() {
        "1arcsec".to_string()
    } else {
        input.cellx
    };
    let celly = if input.celly.trim().is_empty() {
        cellx.clone()
    } else {
        input.celly
    };
    let (specmode, nchan) = if input.nchan < 0 {
        ("mfs", 1)
    } else if input.nchan == 0 {
        ("cube", -1)
    } else {
        ("cube", input.nchan)
    };

    let mut impars = Record::default();
    impars.upsert("imagename", text(input.imagename.clone()));
    impars.upsert(
        "imsize",
        ArrayValue::from_i32_vec(vec![input.nx, ny]).into(),
    );
    impars.upsert(
        "cell",
        ArrayValue::from_string_vec(vec![cellx, celly]).into(),
    );
    impars.upsert("stokes", text(input.stokes));
    match input.phasecenter {
        PhaseCenterInput::DefaultField => impars.upsert("phasecenter", text("")),
        PhaseCenterInput::FieldId(id) => {
            if id < 0 {
                return Err("Expected non-negative phasecenter field id".into());
            }
            impars.upsert("phasecenter", S::Int32(id).into());
        }
        PhaseCenterInput::Direction(dir) => impars.upsert("phasecenter", text(dir)),
    }
    impars.upsert("specmode", text(specmode));
    impars.upsert("nchan", S::Int32(nchan).into());
    match input.freqstart {
        SpectralAxisInput::Unset => {}
        SpectralAxisInput::Channel(c) => impars.upsert("start", S::Int32(c).into()),
        SpectralAxisInput::Quantity(q) => impars.upsert("start", text(q)),
    }
    match input.freqstep {
        SpectralAxisInput::Unset => {}
        SpectralAxisInput::Channel(c) => impars.upsert("width", S::Int32(c).into()),
        SpectralAxisInput::Quantity(q) => impars.upsert("width", text(q)),
    }
    if !input.restfreq.is_empty() {
        impars.upsert(
            "restfreq",
            ArrayValue::from_string_vec(input.restfreq).into(),
        );
    }
    impars.upsert("nterms", S::Int32(input.ntaylorterms).into());
    if !input.reffreq.trim().is_empty() {
        impars.upsert("reffreq", text(input.reffreq));
    }
    impars.upsert("projection", text(input.projection));
    let frame = if input.freqframe.trim().is_empty() {
        "LSRK".to_string()
    } else {
        input.freqframe
    };
    impars.upsert("outframe", text(frame));
    impars.upsert("restart", S::Bool(!input.overwrite).into());
    if !input.startmodel.trim().is_empty() {
        impars.upsert("startmodel", text(input.startmodel));
    }

    let mut gridpars = Record::default();
    gridpars.upsert("imagename", text(input.imagename));
    gridpars.upsert("gridder", text(input.ftmachine));
    gridpars.upsert("facets", S::Int32(input.facets).into());
    gridpars.upsert(
        "distance",
        text(if input.distance.trim().is_empty() {
            "0m".to_string()
        } else {
            input.distance
        }),
    );
    gridpars.upsert("tracksource", S::Bool(input.tracksource).into());
    if !input.trackdir.trim().is_empty() {
        gridpars.upsert("trackdir", text(input.trackdir));
    }
    gridpars.upsert("padding", S::Float32(input.padding).into());
    gridpars.upsert("useautocorr", S::Bool(input.useautocorr).into());
    gridpars.upsert("usedoubleprec", S::Bool(input.usedoubleprec).into());
    gridpars.upsert("wprojplanes", S::Int32(input.wprojplanes).into());
    gridpars.upsert("convfunc", text(input.convfunc));
    gridpars.upsert("aterm", S::Bool(input.aterm).into());
    gridpars.upsert("psterm", S::Bool(input.psterm).into());
    gridpars.upsert("mterm", S::Bool(input.mterm).into());
    gridpars.upsert("wbawp", S::Bool(input.wbawp).into());
    gridpars.upsert("cfcache", text(input.cfcache));
    gridpars.upsert("usepointing", S::Bool(input.usepointing).into());
    if !input.pointingoffsetsigdev.is_empty() {
        gridpars.upsert(
            "pointingoffsetsigdev",
            ArrayValue::from_f64_vec(input.pointingoffsetsigdev).into(),
        );
    }
    gridpars.upsert("dopbcorr", S::Bool(input.dopbcorr).into());
    gridpars.upsert("conjbeams", S::Bool(input.conjbeams).into());
    gridpars.upsert("computepastep", S::Float32(input.computepastep).into());
    gridpars.upsert("rotatepastep", S::Float32(input.rotatepastep).into());

    Ok((impars, gridpars))
}

/// Parse a positive finite frequency quantity string into Hz.
pub(crate) fn parse_freq_hz(raw: &str, label: &str) -> Result<f64, String> {
    let q = Quantity::read(raw).map_err(|e| format!("Invalid {label} frequency {raw:?}: {e}"))?;
    let hz = q
        .get_value_in(&Unit::new("Hz").expect("frequency unit"))
        .map_err(|e| format!("Invalid {label} frequency unit in {raw:?}: {e}"))?;
    if !hz.is_finite() || hz <= 0.0 {
        return Err(format!("{label} must be a positive finite frequency"));
    }
    Ok(hz)
}

/// Intersect a frequency interval `[lo_hz, hi_hz]` in `frame` with `base_spw`
/// on `ms` for `field`. Returns `Ok(None)` when no channels overlap.
pub(crate) fn intersect_frequency_band(
    ms: &MeasurementSet,
    field: usize,
    base_spw: &str,
    band_hz: [f64; 2],
    frame: &str,
) -> Result<Option<String>, String> {
    let selector = if base_spw.is_empty() { "*" } else { base_spw };
    let windows = ms
        .resolve_spw_selector(selector)
        .map_err(|e| e.to_string())?;
    let intervals = casa_ms::channel_advice::channel_intervals(ms, field, frame, &[band_hz])
        .map_err(|e| e.to_string())?;
    let intersected = partition::intersect(windows.channel_list(), &intervals[0]);
    if intersected == "-1" {
        Ok(None)
    } else {
        Ok(Some(intersected))
    }
}

/// Validate a selection record against the MS on disk, verifying non-empty row
/// selection, resolving optional `freqbeg`/`freqend`/`freqframe` bounds, and
/// returning the complete [`SelectionState`].
pub(crate) fn resolve_selection(record: Record) -> Result<SelectionState, String> {
    let checked = params::selection(record)?;
    let p = Input(&checked);
    let msname = p.text("msname", "")?;
    if msname.is_empty() {
        return Err("Missing msname".into());
    }
    if p.flag("incrmodel", false)? {
        return Err("Incremental models require #2751".into());
    }
    if !p.text("taql", "")?.is_empty() {
        return Err("taql selection requires #2751".into());
    }
    let readonly = p.flag("readonly", true)?;
    let usescratch = p.flag("usescratch", false)?;
    let model_mode = if readonly {
        ModelMode::ReadOnly
    } else if usescratch {
        ModelMode::Scratch
    } else {
        ModelMode::Virtual
    };

    let freqbeg = p.text("freqbeg", "")?;
    let freqend = p.text("freqend", "")?;
    if freqbeg.is_empty() != freqend.is_empty() {
        return Err("Specify both freqbeg and freqend together".into());
    }
    let freqframe = p.text("freqframe", "LSRK")?;
    let base_spw = p.text("spw", "")?;

    let ms_path = PathBuf::from(&msname);
    let ms = MeasurementSet::open(Path::new(&msname)).map_err(|e| e.to_string())?;
    let ms_sel = partition::selection(Input(&checked), true)?;
    let resolved = casa_ms::selection::resolve_casa_selection_with_system_budget(&ms, &ms_sel)
        .map_err(|e| e.to_string())?;
    let Some(first_row) = resolved
        .selected_rows
        .iter()
        .min_by_key(|r| (r.data_desc_id, r.field_id))
    else {
        return Err("Data selection ended with 0 rows".into());
    };
    let multi_field = resolved
        .selected_rows
        .iter()
        .any(|r| r.field_id != first_row.field_id);
    let all_autocorr = resolved
        .selected_rows
        .iter()
        .all(|r| r.antenna1_id == r.antenna2_id);
    if multi_field && !all_autocorr {
        return Err("Overlapping field beams require #2751".into());
    }
    let first_field =
        usize::try_from(first_row.field_id).map_err(|_| "Invalid selected field id".to_string())?;
    let first_spw = usize::try_from(first_row.spectral_window_id)
        .map_err(|_| "Invalid selected spectral window id".to_string())?;
    let first_spw_channels = usize::try_from(
        ms.spectral_window()
            .map_err(|e| e.to_string())?
            .num_chan(first_spw)
            .map_err(|e| e.to_string())?,
    )
    .map_err(|_| "Invalid channel count in spectral window".to_string())?;

    let spw_selector = if base_spw.is_empty() { "*" } else { &base_spw };
    let spw_resolved = ms
        .resolve_spw_selector(spw_selector)
        .map_err(|e| e.to_string())?;
    let has_channels = spw_resolved
        .channel_list()
        .iter()
        .any(|range| range.start >= 0 && range.stop >= range.start);
    if !has_channels {
        return Err(format!("spw selection {base_spw:?} matched no channels"));
    }

    let effective_spw = if !freqbeg.is_empty() {
        let a = parse_freq_hz(&freqbeg, "freqbeg")?;
        let b = parse_freq_hz(&freqend, "freqend")?;
        intersect_frequency_band(
            &ms,
            first_field,
            &base_spw,
            [a.min(b), a.max(b)],
            &freqframe,
        )?
        .ok_or_else(|| "Frequency selection matched no channels".to_string())?
    } else {
        base_spw.clone()
    };

    let abs_ms = std::path::absolute(&msname).map_err(|e| e.to_string())?;
    let mut options = Map::new();
    options.insert("vis".into(), json!(abs_ms));
    options.insert("spw".into(), json!(effective_spw));
    for (src, dst) in [
        ("field", "field"),
        ("antenna", "antenna"),
        ("timestr", "timerange"),
        ("scan", "scan"),
        ("obs", "observation"),
        ("state", "intent"),
        ("uvdist", "uvrange"),
        ("datacolumn", "datacolumn"),
    ] {
        options.insert(dst.into(), json!(p.text(src, "")?));
    }

    Ok(SelectionState {
        record: checked,
        ms_path,
        base_spw,
        effective_spw,
        first_field,
        multi_field,
        first_spw_channels,
        model_mode,
        options,
    })
}
