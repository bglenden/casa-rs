// SPDX-License-Identifier: LGPL-3.0-or-later
//! Record validation shared by modular imaging tools. These records use
//! SI parameter names, which differ from the high-level tclean options.

use casa_core::measures::{direction::casa_direction_frame_name, frequency::CasaFrequencyFrame};
use casa_core::quanta::casacore::{mvangle_radians, stream_double_precision};
use casa_core::quanta::{MvAngle, Quantity};
use casa_core::{ArrayValue as A, RecordValue as Record, ScalarValue as S, Value as V};
use std::path::Path;
mod image;
pub mod partition;
pub use image::image;

fn quantity(q: &Quantity) -> String {
    format!(
        "{} {}",
        stream_double_precision(q.value(), 17),
        q.unit().name()
    )
}

pub(crate) struct Input<'a>(pub(crate) &'a Record);

impl Input<'_> {
    pub(crate) fn text(&self, key: &str, default: &str) -> Result<String, String> {
        match self.0.get(key) {
            Some(V::Scalar(S::String(s))) if !s.is_empty() => Ok(s.clone()),
            None | Some(V::Scalar(S::String(_))) => Ok(default.into()),
            _ => Err(format!("{key} must be a string")),
        }
    }
    pub(crate) fn flag(&self, key: &str, default: bool) -> Result<bool, String> {
        match self.0.get(key) {
            Some(V::Scalar(S::Bool(b))) => Ok(*b),
            None => Ok(default),
            _ => Err(format!("{key} must be a bool")),
        }
    }
    pub(crate) fn integer(&self, key: &str, default: i32) -> Result<i32, String> {
        match self.0.get(key) {
            Some(V::Scalar(S::Int32(i))) => Ok(*i),
            Some(V::Scalar(S::Int64(i))) => {
                i32::try_from(*i).map_err(|_| format!("{key} exceeds Int range"))
            }
            None => Ok(default),
            _ => Err(format!("{key} must be an integer")),
        }
    }
    pub(crate) fn float(&self, key: &str, default: f32) -> Result<f32, String> {
        match self.0.get(key) {
            Some(V::Scalar(S::Float32(x))) => Ok(*x),
            Some(V::Scalar(S::Float64(x))) => Ok(*x as f32),
            None => Ok(default),
            _ => Err(format!("{key} must be a float")),
        }
    }
}

fn text(value: impl Into<String>) -> V {
    S::String(value.into()).into()
}

/// Validate a CASA selection dictionary without opening or changing an MS.
pub fn selection(record: Record) -> Result<Record, String> {
    selection_record(Input(&record)).map_err(|e| format!("Invalid Selection Parameter set : {e}"))
}

fn selection_record(p: Input<'_>) -> Result<Record, String> {
    let mut result = Record::default();
    let name = p.text("msname", "")?;
    let mut readonly = p.flag("readonly", true)?;
    let mut scratch = p.flag("usescratch", false)?;
    match p.text("savemodel", "")?.as_str() {
        "none" => (readonly, scratch) = (true, false),
        "virtual" => (readonly, scratch) = (false, false),
        "modelcolumn" => (readonly, scratch) = (false, true),
        _ => {}
    }
    for (k, v) in [
        ("readonly", readonly),
        ("usescratch", scratch),
        ("incrmodel", p.flag("incrmodel", false)?),
    ] {
        result.upsert(k, S::Bool(v).into());
    }
    for k in [
        "spw", "freqbeg", "freqend", "field", "antenna", "timestr", "scan", "obs", "state",
        "uvdist", "taql",
    ] {
        result.upsert(k, text(p.text(k, "")?));
    }
    let frame = p.text("outframe", "LSRK")?;
    let frame = frame
        .parse::<CasaFrequencyFrame>()
        .map_err(|_| format!("Invalid Frequency Frame {frame}"))?;
    result.upsert("freqframe", text(frame.as_str()));
    result.upsert("outframe", text(frame.as_str()));
    result.upsert("datacolumn", text(p.text("datacolumn", "corrected")?));
    let path = Path::new(if name.is_empty() { "." } else { &name });
    casa_ms::selection::check_directory_access(path, !readonly)?;
    result.upsert("msname", text(name));
    Ok(result)
}

fn direction(s: &str) -> Result<String, String> {
    let s = if s.split_whitespace().count() == 2 {
        format!("J2000 {s}")
    } else {
        s.to_owned()
    };
    let frame = casa_direction_frame_name(s.split_whitespace().next().unwrap_or_default())
        .ok_or_else(|| format!("Invalid direction {s}"))?;
    let mut angles = s.split_whitespace().skip(1);
    let parse = |x: Option<&str>| {
        let q = Quantity::read(x.unwrap_or_default()).map_err(|e| e.to_string())?;
        mvangle_radians(&q).map_err(|e| e.to_string())
    };
    let ra = parse(angles.next())?.rem_euclid(std::f64::consts::TAU);
    let dec = parse(angles.next())?;
    if !ra.is_finite() || !dec.is_finite() || angles.next().is_some() {
        return Err(format!("Invalid direction {s}"));
    }
    // Resolve pole crossings with the same spherical normalization as
    // MVDirection. No reference-frame transformation is involved.
    use casa_core::measures::direction::{DirectionRef, MDirection};
    let (ra, dec) = MDirection::from_angles(ra, dec, DirectionRef::J2000).as_angles();
    Ok(format!(
        "{} {} {}",
        frame,
        MvAngle::from_radians(ra).format_time(8),
        MvAngle::from_radians(dec).format_angle(8)
    ))
}

fn offsets(p: &Input<'_>) -> Result<Vec<f64>, String> {
    Ok(match p.0.get("pointingoffsetsigdev") {
        None => vec![],
        Some(V::Array(A::Bool(a))) if a.is_empty() => vec![],
        Some(V::Array(A::Float64(a))) => a.iter().map(|&x| f64::from(x as f32)).collect(),
        Some(V::Array(A::Float32(a))) => a.iter().map(|&x| f64::from(x)).collect(),
        Some(V::Array(A::Int32(a))) => a.iter().map(|&x| f64::from(x as f32)).collect(),
        Some(V::Array(A::Int64(a))) => a.iter().map(|&x| f64::from(x as f32)).collect(),
        _ => return Err("Expected pointingoffsetsigdev vector".into()),
    })
}

/// Validate the public SI gridding record, preserving the supplied gridder alias.
pub fn grid(record: Record) -> Result<Record, String> {
    grid_record(Input(&record)).map_err(|e| format!("Invalid Gridding/FTM Parameter set: {e}"))
}

fn grid_record(p: Input<'_>) -> Result<Record, String> {
    let mut out = Record::default();
    let name = p.text("imagename", "")?;
    if name.is_empty() {
        return Err("Please supply an image name".into());
    }
    let gridder = p.text("gridder", "gridft")?;
    let facets = p.integer("facets", 1)?;
    let chunks = p.integer("chanchunks", 1)?;
    let planes = p.integer("wprojplanes", 1)?;
    let convert = p.text("convertfirst", "never")?;
    let machine = match gridder.as_str() {
        "standard" | "ft" | "imagemosaic" => "gridft",
        "widefield" | "wproject" | "wprojectft" if planes == 1 => "gridft",
        "widefield" | "wproject" if planes > 1 || planes == -1 => "wprojectft",
        "mosaic" | "ftmosaic" => "mosaicft",
        "awproject" | "awp" => "awprojectft",
        "singledish" => "sd",
        other => other,
    }
    .to_ascii_lowercase();
    if !matches!(
        machine.as_str(),
        "gridft" | "wprojectft" | "mosaicft" | "mawprojectft" | "sd"
    ) && !machine.starts_with("awp")
    {
        return Err("Invalid ftmachine name".into());
    }
    if facets < 1 {
        return Err("Must have at least 1 facet".into());
    }
    if facets > 1 && (chunks > 1 || matches!(machine.as_str(), "awprojectft" | "mosaicft")) {
        return Err("Unsupported combination of facets, channel chunks and gridder".into());
    }
    if machine == "sd" && !matches!(convert.as_str(), "always" | "never" | "auto") {
        return Err("convertfirst parameter: illegal value".into());
    }
    let mut cache = p.text("cfcache", "")?;
    let mut offset = offsets(&p)?;
    if machine == "awprojectft" {
        if planes == -1 {
            return Err("The awprojectft gridder does not support wprojplanes=-1".into());
        }
        if cache.is_empty() {
            cache = format!("{name}.cf");
        }
        if p.flag("usepointing", false)? && offset.len() != 2 {
            offset = vec![600.; 2];
        }
    }
    out.upsert("pointingoffsetsigdev", A::from_f64_vec(offset).into());
    for (k, v) in [
        ("imagename", name),
        ("gridder", gridder),
        ("convertfirst", convert),
        ("cfcache", cache),
    ] {
        out.upsert(k, text(v));
    }
    if p.text("deconvolver", "")? == "mtmfs" {
        out.upsert("deconvolver", text("mtmfs"));
    }
    for (k, v) in [
        ("facets", facets),
        ("chanchunks", chunks),
        ("wprojplanes", planes),
        ("convsupport", p.integer("convsupport", -1)?),
    ] {
        out.upsert(k, S::Int32(v).into());
    }
    for (k, default) in [
        ("convfunc", "SF"),
        ("vptable", ""),
        ("interpolation", "nearest"),
        ("pointingcolumntouse", ""),
    ] {
        out.upsert(k, text(p.text(k, default)?));
    }
    for (k, default) in [
        ("padding", 1.2),
        ("minweight", 0.),
        ("computepastep", 360.),
        ("rotatepastep", 5.),
        ("skypolthreshold", 0.),
    ] {
        let key = if k == "skypolthreshold" {
            "skyposthreshold"
        } else {
            k
        };
        out.upsert(key, S::Float32(p.float(k, default)?).into());
    }
    for k in [
        "useautocorr",
        "usedoubleprec",
        "tracksource",
        "aterm",
        "psterm",
        "mterm",
        "wbawp",
        "usepointing",
        "dopbcorr",
        "conjbeams",
        "clipminmax",
    ] {
        let default = matches!(
            k,
            "usedoubleprec" | "aterm" | "psterm" | "wbawp" | "dopbcorr" | "conjbeams"
        );
        out.upsert(k, S::Bool(p.flag(k, default)?).into());
    }
    for k in ["distance", "truncate", "gwidth", "jwidth"] {
        let raw = if p.0.get(k).is_some() {
            p.text(k, "")?
        } else if k == "distance" {
            "0m".into()
        } else {
            "-1".into()
        };
        let q =
            Quantity::read(&raw).map_err(|_| format!("Error in converting {raw} to a Quantity"))?;
        out.upsert(k, text(quantity(&q)));
    }
    if matches!(p.0.get("trackdir"),Some(V::Scalar(S::String(s))) if s.is_empty()) {
        return Err("Empty trackdir".into());
    }
    out.upsert(
        "trackdir",
        text(direction(&p.text("trackdir", "J2000 0deg 90deg")?)?),
    );
    Ok(out)
}

/// Update saved image parameters from an explicit CASA `[x, y, pol, chan]` shape.
/// CASA's wrapper does not initialize its shape before indexing it.
pub fn update(mut record: Record) -> Result<Record, String> {
    if record.get("csys").is_none() {
        return Ok(record);
    }
    let shape = imshape(&record)?;
    if record.get("direction0").is_some() || record.get("spectral2").is_some() {
        return Err("Top-level coordinate overrides require #2752".into());
    }
    record.upsert("imsize", A::from_i32_vec(shape[..2].to_vec()).into());
    if record.get("nchan").is_some() {
        record.upsert("nchan", S::Int32(shape[3]).into());
    }
    Ok(record)
}

fn imshape(record: &Record) -> Result<Vec<i32>, String> {
    let shape = match record.get("imshape") {
        Some(V::Array(A::Int32(a))) if a.ndim() == 1 => a.iter().copied().collect::<Vec<_>>(),
        Some(V::Array(A::Int64(a))) if a.ndim() == 1 => {
            a.iter().map(|&i| i32::try_from(i).unwrap_or(0)).collect()
        }
        _ => vec![],
    };
    if shape.len() != 4 || shape.iter().any(|&i| i <= 0) {
        return Err("Expected four positive imshape dimensions with csys (#2752)".into());
    }
    Ok(shape)
}
