// SPDX-License-Identifier: LGPL-3.0-or-later
//! SynthesisParamsImage record parsing, before data-dependent planning.

use super::{
    A, CasaFrequencyFrame, Input, Path, Quantity, Record, S, V, direction, quantity, text,
};
use casa_core::measures::{
    position::MPosition,
    record::{position_from_record, position_to_record},
};

fn pair<T: Clone>(v: Vec<T>, name: &str) -> Result<Vec<T>, String> {
    match v.len() {
        1 => Ok(vec![v[0].clone(); 2]),
        2 => Ok(v),
        _ => Err(format!("Expected one or two values for {name}")),
    }
}

fn size(v: Option<&V>) -> Result<Vec<i32>, String> {
    let values = match v {
        None => vec![100],
        Some(V::Scalar(S::Int32(i))) => vec![*i],
        Some(V::Scalar(S::Int64(i))) => vec![i32::try_from(*i).unwrap_or(0)],
        Some(V::Array(A::Int32(a))) if a.ndim() == 1 => a.iter().copied().collect(),
        Some(V::Array(A::Int64(a))) if a.ndim() == 1 => {
            a.iter().map(|&i| i32::try_from(i).unwrap_or(0)).collect()
        }
        _ => return Err("Expected integer imsize".into()),
    };
    if values.iter().any(|&v| v <= 0) {
        return Err("Expected positive imsize".into());
    }
    pair(values, "imsize")
}

fn strings(v: Option<&V>) -> Result<Vec<String>, String> {
    Ok(match v {
        None => vec![],
        Some(V::Scalar(S::String(s))) => vec![s.clone()],
        Some(V::Array(A::String(a))) if a.ndim() == 1 => a.iter().cloned().collect(),
        Some(V::Array(A::Bool(a))) if a.is_empty() => vec![],
        _ => return Err("Expected a string or list of strings (#2752)".into()),
    })
}

fn cells(v: Option<&V>) -> Result<Vec<String>, String> {
    let arcsec = |x: f64| format!("{x}arcsec");
    let raw = match v {
        None => vec![arcsec(1.)],
        Some(V::Scalar(S::Int32(i))) => vec![arcsec(f64::from(*i))],
        Some(V::Scalar(S::Int64(i))) => vec![arcsec(*i as f64)],
        Some(V::Scalar(S::Float64(i))) => vec![arcsec(*i)],
        Some(V::Scalar(S::Float32(i))) => vec![arcsec(f64::from(*i))],
        Some(V::Array(A::Float32(a))) => a.iter().map(|&x| arcsec(f64::from(x))).collect(),
        Some(V::Array(A::Float64(a))) => a.iter().copied().map(arcsec).collect(),
        Some(V::Array(A::Int32(a))) => a.iter().map(|&x| arcsec(f64::from(x))).collect(),
        Some(V::Array(A::Int64(a))) => a.iter().map(|&x| arcsec(x as f64)).collect(),
        _ => strings(v)?,
    };
    pair(raw, "cell")?
        .iter()
        .map(|s| {
            let q = Quantity::read(s).map_err(|e| e.to_string())?;
            if q.value() == 0. || !q.value().is_finite() {
                return Err("cellsize must be nonzero and finite".into());
            }
            Ok(quantity(&q))
        })
        .collect()
}

fn spectral(p: &Input<'_>, out: &mut Record) -> Result<(), String> {
    let mut mode = p.text("specmode", "mfs")?;
    if mode == "cont" {
        mode = "mfs".into();
    }
    let n = p.integer("nchan", 1)?;
    out.upsert("nchan", S::Int32(if mode == "mfs" { 1 } else { n }).into());
    out.upsert("specmode", text(mode));
    let frame = p.text("outframe", "")?;
    if !frame.is_empty() && frame.parse::<CasaFrequencyFrame>().is_err() {
        return Err(format!("Invalid Frequency Frame {frame}"));
    }
    out.upsert("outframe", text(frame));
    let mut units = None;
    for (key, default) in [("start", 0), ("width", 1)] {
        let (value, kind) = match p.0.get(key) {
            None => (text(""), None),
            Some(V::Scalar(S::String(s))) => {
                let kind = if s.contains("Hz") {
                    Some("frequency")
                } else if s.contains("m/s") {
                    Some("velocity")
                } else {
                    None
                };
                let v = if s.parse::<i32>() == Ok(default) {
                    S::Int32(default).into()
                } else {
                    text(s)
                };
                (v, kind)
            }
            Some(V::Scalar(S::Int32(_) | S::Int64(_))) => {
                (S::Int32(p.integer(key, default)?).into(), Some("channel"))
            }
            _ => return Err(format!("Expected string or integer {key} (#2752)")),
        };
        if units.is_some() && kind.is_some() && units != kind {
            return Err("Cannot mix start and width with different unit types".into());
        }
        units = kind;
        out.upsert(key, value);
    }
    let rest = strings(p.0.get("restfreq"))?
        .iter()
        .map(|s| {
            Quantity::read(s)
                .map(|q| quantity(&q))
                .map_err(|e| e.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    out.upsert("restfreq", A::from_string_vec(rest).into());
    let reference = match p.0.get("reffreq") {
        Some(V::Record(r)) => {
            let item = match r.get("m0") {
                Some(V::Record(q)) if Input(r).text("type", "")? == "frequency" => q,
                None => r,
                _ => return Err("Expected a frequency measure".into()),
            };
            let unit = Input(item).text("unit", "")?;
            let numeric = matches!(
                item.get("value"),
                Some(V::Scalar(
                    S::Float32(_) | S::Float64(_) | S::Int32(_) | S::Int64(_)
                ))
            );
            if !unit.contains("Hz") || !numeric || Quantity::new(1., &unit).is_err() {
                return Err("Invalid reference frequency".into());
            }
            V::Record(r.clone())
        }
        _ => {
            let s = p.text("reffreq", "")?;
            if !s.is_empty() {
                Quantity::read(&s).map_err(|e| e.to_string())?;
            }
            text(s)
        }
    };
    out.upsert("reffreq", reference);
    for (key, default) in [("veltype", "radio"), ("sysvel", ""), ("sysvelframe", "")] {
        out.upsert(key, text(p.text(key, default)?));
    }
    Ok(())
}

fn sky(p: &Input<'_>, out: &mut Record) -> Result<(), String> {
    let stokes = p.text("stokes", "I")?;
    if !matches!(
        stokes.as_str(),
        "pseudoI"
            | "I"
            | "Q"
            | "U"
            | "V"
            | "RR"
            | "LL"
            | "XX"
            | "YY"
            | "IV"
            | "IQ"
            | "RRLL"
            | "XXYY"
            | "QU"
            | "UV"
            | "IQU"
            | "IUV"
            | "IQUV"
    ) {
        return Err(format!("Unsupported Stokes {stokes}"));
    }
    out.upsert("stokes", text(stokes));
    let projection = if p.0.get("projection").is_some() {
        p.text("projection", "")?
    } else {
        "SIN".into()
    };
    if projection != "NCP"
        && !casa_coordinates::ProjectionType::from_name(&projection)
            .is_some_and(|p| p.name() == projection)
    {
        return Err(format!("Invalid projection code {projection}"));
    }
    out.upsert("projection", text(projection));
    let pole = "J2000 0deg 90deg";
    let (center, field) = match p.0.get("phasecenter") {
        None => (pole, -1),
        Some(V::Scalar(S::String(s))) if s.is_empty() => (pole, -2),
        Some(V::Scalar(S::String(s))) => (s.as_str(), p.integer("phasecenterfieldid", -1)?),
        _ => (pole, p.integer("phasecenter", -1)?),
    };
    out.upsert("phasecenter", text(direction(center)?));
    out.upsert("phasecenterfieldid", S::Int32(field).into());
    let position = match p.0.get("obslocation_rec") {
        None => MPosition::new_itrf(0., 0., 0.),
        // Serializing an absolute MPosition would discard the supplied origin.
        Some(V::Record(r)) if r.get("offset").is_some() => {
            return Err("obslocation_rec with a reference offset is unsupported (#3195)".into());
        }
        Some(V::Record(r)) => position_from_record(r).map_err(|e| e.to_string())?,
        _ => return Err("Expected obslocation_rec position measure".into()),
    };
    out.upsert("obslocation_rec", position_to_record(&position).into());
    Ok(())
}

/// Validate image geometry and spectral parameters before opening an MS.
pub fn image(record: Record) -> Result<Record, String> {
    image_record(Input(&record)).map_err(|e| format!("Invalid Image Parameter set : {e}"))
}

fn image_record(p: Input<'_>) -> Result<Record, String> {
    let mut out = Record::default();
    let name = p.text("imagename", "")?;
    if name.is_empty() {
        return Err("Please supply an image name".into());
    }
    if p.0.get("csys").is_some() {
        return Err("Prebuilt coordinate systems require #2752".into());
    }
    let deconvolver = p.text("deconvolver", "hogbom")?;
    let mut models = strings(p.0.get("startmodel"))?;
    if models.len() == 1 && models[0].is_empty() {
        models.clear();
    }
    if !models.is_empty() {
        let multi = deconvolver == "mtmfs";
        let suffix = if multi { "model.tt0" } else { "model" };
        if (!multi && models.len() > 1)
            || crate::restart::product_path(Path::new(&name), suffix).exists()
        {
            return Err("Conflicting start models".into());
        }
        for model in &models {
            if !Path::new(model).exists() {
                return Err(format!("Startmodel {model} cannot be found on disk."));
            }
        }
    }
    out.upsert("imagename", text(name));
    out.upsert("startmodel", A::from_string_vec(models).into());
    out.upsert("deconvolver", text(deconvolver));
    out.upsert("nterms", S::Int32(p.integer("nterms", 1)?).into());
    out.upsert("imsize", A::from_i32_vec(size(p.0.get("imsize"))?).into());
    out.upsert("cell", A::from_string_vec(cells(p.0.get("cell"))?).into());
    out.upsert("restart", S::Bool(p.flag("restart", false)?).into());
    out.upsert(
        "freqframevalid",
        S::Bool(p.flag("freqframevalid", true)?).into(),
    );
    sky(&p, &mut out)?;
    spectral(&p, &mut out)?;
    Ok(out)
}
