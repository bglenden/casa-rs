// SPDX-License-Identifier: LGPL-3.0-or-later
//! Partition CASA synthesis records. Scratch is proportional to one MS
//! selection plus the output records. No visibility data is copied.

use super::{Input, Record, S, V, text};
use casa_coordinates::{Coordinate, CoordinateSystem, CoordinateType, SpectralCoordinate};
use casa_core::quanta::{Quantity, Unit};
use std::path::Path;

fn err(e: impl ToString) -> String {
    e.to_string()
}

fn parts(n: i32, records: &[&Record]) -> Result<usize, String> {
    if n <= 0 {
        return Err("Expected a positive npart".into());
    }
    // Estimate one copy of the supplied records per part plus one
    // numbered output field. Reject impossible requests before allocating.
    let mut bytes = std::mem::size_of::<casa_core::RecordField>();
    for r in records {
        bytes = bytes.saturating_add(r.retained_heap_bytes().ok_or("Partition size overflow")?);
    }
    let host = casa_imaging_runtime::HostResources::detect().map_err(err)?;
    if bytes.saturating_mul(n as usize) as u64 > host.available_memory {
        return Err("Partition records exceed available memory".into());
    }
    Ok(n as usize)
}

fn span(channels: i32, n: usize, i: usize) -> Result<(usize, usize), String> {
    if channels <= 0 || (channels as usize) < n {
        return Err("Each image part requires at least one channel".into());
    }
    let size = channels as usize / n;
    let extra = channels as usize % n;
    Ok((i * size + i.min(extra), size + usize::from(i < extra)))
}

fn child<'a>(record: &'a Record, key: &str) -> Result<&'a Record, String> {
    match record.get(key) {
        Some(V::Record(r)) => Ok(r),
        _ => Err(format!("Expected subrecord {key}")),
    }
}

fn hz(p: &Input<'_>, key: &str) -> Result<f64, String> {
    let q = Quantity::read(&p.text(key, "")?).map_err(err)?;
    q.get_value_in(&Unit::new("Hz").expect("frequency"))
        .map_err(err)
}

fn band(first: f64, last: f64) -> Result<[f64; 2], String> {
    if !first.is_finite() || !last.is_finite() || first <= 0. || last <= 0. {
        return Err("Expected positive finite channel frequencies".into());
    }
    Ok([first.min(last), first.max(last)])
}

fn section(
    grid: &Record,
    start: usize,
    len: usize,
    total: i32,
) -> Result<(Record, [f64; 2], String), String> {
    let mut out = grid.clone();
    let (key, spec) = CoordinateSystem::first_spectral_in_record(grid)
        .map_err(err)?
        .ok_or("Missing spectral coordinate")?;
    let cs = CoordinateSystem::from_record(grid).map_err(err)?;
    if cs.n_pixel_axes() != 4
        || cs.pixel_axis_type(3) != Some(CoordinateType::Spectral)
        || spec.has_undefined_frame()
    {
        return Err("Expected four axes with a defined spectral axis last (#2752)".into());
    }
    spec.validate_channel_interval(0, total as usize - 1)
        .map_err(err)?;
    let a = spec.world_frequency_hz(start as f64).map_err(err)?;
    let b = spec
        .world_frequency_hz((start + len - 1) as f64)
        .map_err(err)?;
    let Some(V::Record(sub)) = out.get_mut(&key) else {
        return Err("Invalid spectral coordinate".into());
    };
    if !SpectralCoordinate::subimage_tabular_record(sub, start, len).map_err(err)? {
        CoordinateSystem::set_reference_pixel_in_record(
            &mut out,
            3,
            spec.reference_pixel()[0] - start as f64,
        )
        .map_err(err)?;
    }
    Ok((
        out,
        band(a, b)?,
        spec.world_frequency_ref().as_str().to_string(),
    ))
}

fn image_part(field: &Record, n: usize, i: usize) -> Result<Record, String> {
    let p = Input(field);
    let channels = p.integer("nchan", 0)?;
    let (start, len) = span(channels, n, i)?;
    let name = p.text("imagename", "")?;
    if name.is_empty() {
        return Err("Missing imagename".into());
    }
    let mut out = field.clone();
    if field.get("imshape").is_some() {
        let mut shape = super::imshape(field)?;
        if shape[3] != channels {
            return Err("imshape disagrees with nchan".into());
        }
        shape[3] = len as i32;
        out.upsert("imshape", super::A::from_i32_vec(shape).into());
    }
    let mut supplied = false;
    if field.get("csys").is_some() {
        let cs = child(field, "csys")?;
        let mut wrapped = cs.clone();
        if cs.get("coordsys").is_some() {
            let (sub, _, _) = section(child(cs, "coordsys")?, start, len, channels)?;
            wrapped.upsert("coordsys", sub.into());
        } else {
            wrapped = section(cs, start, len, channels)?.0;
        }
        out.upsert("csys", wrapped.into());
        supplied = true;
    }
    for (origin, step) in [("start", "width"), ("freqstart", "freqstep")] {
        if p.text(origin, "")?.is_empty() && p.text(step, "")?.is_empty() {
            continue;
        }
        if supplied {
            return Err("Expected one unambiguous spectral grid (#2752)".into());
        }
        let first = hz(&p, origin)?;
        let delta = hz(&p, step)?;
        let [_, high] = band(first, first + delta * f64::from(channels - 1))?;
        // The spacing between representable values is greatest at the
        // upper band edge. Checking just the outer pairs can miss a
        // duplicate in the interior when rounding alternates.
        if !delta.is_finite() || delta.abs() < high - high.next_down() {
            return Err("Frequency spacing is zero or below floating-point resolution".into());
        }
        let channel = first + delta * start as f64;
        out.upsert(origin, text(format!("{channel}Hz")));
        supplied = true;
    }
    if !supplied {
        return Err("Supply a spectral grid or explicit frequency start and width (#2752)".into());
    }
    out.upsert("imagename", text(format!("{name}.n{i}")));
    out.upsert("nchan", S::Int32(len as i32).into());
    Ok(out)
}

/// Split numbered image records over the supplied frequency grid. CASA's
/// two fixed frequencies do not describe an arbitrary observation.
pub fn images(fields: Record, count: i32) -> Result<Record, String> {
    let n = parts(count, &[&fields])?;
    if fields.fields().is_empty() {
        return Err("Missing image grid".into());
    }
    let mut out = Record::default();
    for i in 0..n {
        let mut part = Record::default();
        for j in 0..fields.fields().len() {
            let key = j.to_string();
            part.upsert(&key, image_part(child(&fields, &key)?, n, i)?.into());
        }
        out.push(casa_core::RecordField::new(i.to_string(), part.into()));
    }
    Ok(out)
}

fn ms_inputs(
    sel: &Record,
) -> impl Iterator<Item = Result<(&Record, casa_ms::MeasurementSet), String>> {
    (0..sel.len()).map(|i| {
        let record = child(sel, &format!("ms{i}"))?;
        let path = Input(record).text("msname", "")?;
        if path.is_empty() {
            return Err("Missing msname".into());
        }
        Ok((
            record,
            casa_ms::MeasurementSet::open(Path::new(&path)).map_err(err)?,
        ))
    })
}

pub(crate) fn selection(p: Input<'_>, continuum: bool) -> Result<casa_ms::MsSelection, String> {
    let get = |key| {
        p.text(key, "")
            .map(|s| (!s.is_empty() && s != "*").then_some(s))
    };
    let mut req = casa_ms::MsSelection {
        field: get("field")?,
        spw: get("spw")?,
        intent: get("state")?,
        ..Default::default()
    };
    if continuum {
        req.scan = get("scan")?;
        req.timerange = get("timestr")?;
        req.uvrange = get("uvdist")?;
        req.msselect = get("taql")?;
        req.observation = get("obs")?;
        req.antenna = get("antenna")?;
    }
    Ok(req)
}

fn records(parts: Vec<Record>) -> Record {
    let mut out = Record::default();
    for (i, part) in parts.into_iter().enumerate() {
        out.push(casa_core::RecordField::new(i.to_string(), part.into()));
    }
    out
}

/// Construct disjoint one-based TaQL ranges. Use physical row numbers
/// because CASA evaluates the range alongside other selection predicates.
pub fn continuum(sel: Record, count: i32) -> Result<Record, String> {
    let n = parts(count, &[&sel])?;
    let mut result = Vec::new();
    for (j, pair) in ms_inputs(&sel).enumerate() {
        let (record, ms) = pair?;
        let request = selection(Input(record), true)?;
        let rows = casa_ms::selection::resolve_casa_row_indices(&ms, &request).map_err(err)?;
        if n > rows.len() {
            return Err("Each part must select at least one MS row".into());
        }
        result.resize_with(n, Record::default);
        let mut start = 0;
        for (i, part) in result.iter_mut().enumerate() {
            let stop = if i + 1 == n {
                rows.len()
            } else {
                (start + rows.len() / n + 1).min(rows.len() - (n - i - 1))
            };
            let expr = format!(
                "ROWNUMBER() >= {} && ROWNUMBER() <= {}",
                rows[start] + 1,
                rows[stop - 1] + 1
            );
            let expr = match &request.msselect {
                Some(previous) => format!("({previous}) && ({expr})"),
                None => expr,
            };
            let mut entry = record.clone();
            entry.upsert("taql", text(expr));
            part.upsert(format!("ms{j}"), entry.into());
            start = stop;
        }
    }
    if result.is_empty() {
        return Err("Expected an MS selection".into());
    }
    Ok(records(result))
}

pub(crate) fn intersect(
    selection: &[casa_ms::selection::spw_expr::ChannelRange],
    ranges: &[[i64; 3]],
) -> String {
    let mut channels = Vec::new();
    for &[id, first, len] in ranges {
        for r in selection
            .iter()
            .filter(|r| r.spw_id as i64 == id && r.start >= 0)
        {
            let step = i64::from(r.step).max(1);
            let origin = i64::from(r.start);
            let offset = (first - origin).max(0);
            let begin = origin + (offset + step - 1) / step * step;
            let end = (first + len - 1).min(i64::from(r.stop));
            if begin <= end {
                let stride = if step > 1 {
                    format!("^{step}")
                } else {
                    String::new()
                };
                channels.push(format!("{id}:{begin}~{end}{stride}"));
            }
        }
    }
    if channels.is_empty() {
        "-1".into()
    } else {
        channels.join(",")
    }
}

fn data(
    sel: &Record,
    bands: &[[f64; 2]],
    frame: &str,
    result: &mut [Record],
) -> Result<(), String> {
    for (j, pair) in ms_inputs(sel).enumerate() {
        let (record, ms) = pair?;
        let req = selection(Input(record), false)?;
        let field = if req.intent.is_none() {
            ms.resolve_field_selector(req.field.as_deref().unwrap_or("*"))
                .map_err(err)?
                .into_iter()
                .next()
        } else {
            casa_ms::selection::resolve_casa_selection_with_system_budget(&ms, &req)
                .map_err(err)?
                .selected_rows
                .iter()
                .map(|r| r.field_id)
                .min()
        }
        .ok_or("No selected field")?;
        let windows = ms
            .resolve_spw_selector(req.spw.as_deref().unwrap_or("*"))
            .map_err(err)?;
        let intervals =
            casa_ms::channel_advice::channel_intervals(&ms, field as usize, frame, bands)
                .map_err(err)?;
        for (part, ranges) in result.iter_mut().zip(intervals) {
            let mut entry = record.clone();
            entry.upsert("spw", text(intersect(windows.channel_list(), &ranges)));
            part.upsert(format!("ms{j}"), entry.into());
        }
    }
    Ok(())
}

/// Intersect each frequency interval with the selected MS channels.
/// A channel can contribute to both neighboring image intervals.
pub fn cube_data(sel: Record, count: i32, edges: [f64; 2], frame: &str) -> Result<Record, String> {
    let n = parts(count, &[&sel])?;
    band(edges[0], edges[1])?;
    let frame = frame.parse::<super::CasaFrequencyFrame>().map_err(err)?;
    let step = (edges[1] - edges[0]) / n as f64;
    let mut lo = edges[0];
    let mut bands = Vec::new();
    let mut result = Vec::new();
    for _ in 0..n {
        bands.push(band(lo, lo + step)?);
        result.push(Record::default());
        lo += step;
    }
    data(&sel, &bands, frame.as_str(), &mut result)?;
    Ok(records(result))
}

/// Split an image coordinate record and select the contributing channels
/// for each resulting image. Remainders belong to the earliest parts.
pub fn cube_data_image(
    sel: Record,
    coords: Record,
    count: i32,
    channels: i32,
) -> Result<Record, String> {
    let n = parts(count, &[&sel, &coords])?;
    let grid = child(&coords, "coordsys")?;
    let mut bands = vec![];
    let mut result = vec![];
    let mut frame = String::new();
    for i in 0..n {
        let (start, len) = span(channels, n, i)?;
        let (sub, range, reference) = section(grid, start, len, channels)?;
        let mut part = Record::default();
        part.upsert("coordsys", sub.into());
        part.upsert("nchan", S::Int32(len as i32).into());
        result.push(part);
        bands.push(range);
        frame = reference;
    }
    data(&sel, &bands, &frame, &mut result)?;
    Ok(records(result))
}
