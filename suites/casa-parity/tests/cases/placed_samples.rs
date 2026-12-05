// SPDX-License-Identifier: LGPL-3.0-or-later
//! Count directly sampled, natural-weighted GridFT placements from MAIN.

use std::{error::Error, ops::Range, path::Path};

use casa_core::{ArrayValue, Value};
use casa_ms::{
    MeasurementSet,
    columns::{main_ids, uvw_column::UvwColumn},
};

/// Count row/channel placements for these field-0 oracles. Their main
/// phase centre is field 0, so the stored UVW is already in the grid frame.
pub(super) fn count(
    source: &Path,
    windows: Range<usize>,
    channels: Range<usize>,
    grid: (usize, f64),
) -> Result<u64, Box<dyn Error>> {
    // GridFT uses seven taps per axis. The linear anchor is rounded to the
    // nearest grid cell, then all three taps on either side must fit.
    const HALF_SUPPORT: i64 = 3;
    const LIGHT_SPEED_M_S: f64 = 299_792_458.0;
    let (extent, cell_arcsec) = grid;
    let size = i64::try_from(extent)?;
    let scale = (cell_arcsec / 3600.0).to_radians() * extent as f64 / LIGHT_SPEED_M_S;
    let ms = MeasurementSet::open(source)?;
    let main = ms.main_table();
    let field = main_ids::field_id(main);
    let description = main_ids::data_desc_id(main);
    let antenna1 = main_ids::antenna1(main);
    let antenna2 = main_ids::antenna2(main);
    let uvw = UvwColumn::new(main);
    let row_flag = ms.flag_row_column();
    let flags = ms.flag_column();
    let weight = ms.weight_column();
    let spw = ms.spectral_window()?;
    let links = ms.data_description()?;
    let spectra = (0..links.row_count())
        .map(|id| {
            let window = usize::try_from(links.spectral_window_id(id)?)?;
            Ok::<_, Box<dyn Error>>(if windows.contains(&window) {
                Some(spw.chan_freq(window)?)
            } else {
                None
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let spectrum_weight = main
        .schema()
        .is_some_and(|schema| schema.contains_column("WEIGHT_SPECTRUM"))
        .then(|| main.column_accessor("WEIGHT_SPECTRUM"))
        .transpose()?;
    let mut availability = vec![None; spectra.len()];
    let mut placed = 0;
    for row in 0..ms.row_count() {
        if field.get(row)? != 0 {
            continue;
        }
        let id = usize::try_from(description.get(row)?)?;
        let Some(frequencies) = spectra.get(id).ok_or("invalid DATA_DESC_ID")? else {
            continue;
        };
        let spectrum = match spectrum_weight
            .as_ref()
            .map(|column| column.get(row))
            .transpose()?
            .flatten()
        {
            Some(Value::Array(ArrayValue::Float32(values))) if !values.is_empty() => Some(values),
            Some(Value::Array(ArrayValue::Float32(_))) | None => None,
            Some(_) => return Err("WEIGHT_SPECTRUM is not a float32 array".into()),
        };
        let defined = spectrum.is_some();
        if availability[id]
            .replace(defined)
            .is_some_and(|prior| prior != defined)
        {
            return Err("oracle DATA_DESC_ID has mixed WEIGHT_SPECTRUM availability".into());
        }
        if row_flag.get(row)? || antenna1.get(row)? == antenna2.get(row)? {
            continue;
        }
        let [u, v, _] = uvw.get(row)?;
        let ArrayValue::Bool(flags) = flags.get(row)? else {
            return Err("FLAG is not a boolean array".into());
        };
        let ArrayValue::Float32(weights) = weight.get(row)? else {
            return Err("WEIGHT is not a float32 array".into());
        };
        if flags.ndim() != 2
            || flags.shape()[0] != weights.len()
            || flags.shape()[1] != frequencies.len()
            || channels.end > frequencies.len()
            || spectrum.is_some_and(|values| values.shape() != flags.shape())
        {
            return Err(
                "FLAG, WEIGHT, WEIGHT_SPECTRUM or CHAN_FREQ does not match the oracle".into(),
            );
        }
        let last = weights
            .len()
            .checked_sub(1)
            .ok_or("WEIGHT has no products")?;
        for channel in channels.clone() {
            if flags
                .index_axis(ndarray::Axis(1), channel)
                .iter()
                .any(|flag| *flag)
            {
                continue;
            }
            let pair = match spectrum {
                Some(values) => [values[[0, channel]], values[[last, channel]]],
                None => [weights[0], weights[last]],
            };
            let combined = (pair[0] + pair[1]) / 2.0;
            if !combined.is_finite() || combined <= 0.0 {
                continue;
            }
            let wavelength_scale = frequencies[channel] * scale;
            let x = ((size / 2) as f64 + u * wavelength_scale).round() as i64;
            let y = ((size / 2) as f64 - v * wavelength_scale).round() as i64;
            let inside = HALF_SUPPORT..size - HALF_SUPPORT;
            if inside.contains(&x) && inside.contains(&y) {
                placed += 1;
            }
        }
    }
    eprintln!("standard-grid oracle placed {placed} samples");
    Ok(placed)
}
