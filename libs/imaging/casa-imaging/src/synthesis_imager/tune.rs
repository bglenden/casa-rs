// SPDX-License-Identifier: LGPL-3.0-or-later
//! Frequency-selection tuning (`synthesisimager.tuneselectdata`) matching
//! CASA's `SynthesisImagerVi2::tuneSelectData` and `SynthesisImager::tuneSelectData`.

use super::setup::{ModelMode, SelectionState, intersect_frequency_band, parse_freq_hz};
use super::{ActiveField, Field, Imager};
use casa_coordinates::{CoordinateModel, CoordinateType};
use casa_core::measures::PreparedFrequencyConversion;
use casa_core::measures::direction::MDirection;
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{RecordField, RecordValue as Record, ScalarValue as S};
use casa_ms::MeasurementSet;
use casa_ms::derived::engine::MsCalEngine;
use serde_json::json;

/// Format a frequency in Hz using CASA's `SynthesisImager::doubleToString`
/// (`std::to_string`, six fractional digits).
pub(crate) fn format_tuned_hz(hz: f64) -> String {
    format!("{hz:.6}Hz")
}

/// Evaluate world frequencies at pixel `-1.5` and `nchan + 0.5` on the image's
/// spectral coordinate, converting to LSRK through the image's frame anchor
/// unless the spectral axis is in `REST` or an undefined frame.
pub(crate) fn image_tuned_band_lsrk(
    ms: &MeasurementSet,
    field: &Field,
) -> Result<[f64; 2], String> {
    let idx = field
        .coordinates
        .find_coordinate(CoordinateType::Spectral)
        .ok_or_else(|| "Missing spectral coordinate".to_string())?;
    let CoordinateModel::Spectral(spec) = field.coordinates.coordinate(idx) else {
        return Err("Invalid spectral coordinate".into());
    };
    let nchan = field.shape[3];
    let (raw_lo, raw_hi) = if spec.has_linear_mapping() {
        let lo = spec.world_frequency_hz(-1.5).map_err(|e| e.to_string())?;
        let hi = spec
            .world_frequency_hz(nchan as f64 + 0.5)
            .map_err(|e| e.to_string())?;
        (lo, hi)
    } else if let (Ok(lo), Ok(hi)) = (
        spec.world_frequency_hz(-1.5),
        spec.world_frequency_hz(nchan as f64 + 0.5),
    ) {
        (lo, hi)
    } else {
        // Single-entry tabular spectral coordinate maps every pixel to the same frequency.
        let only = spec.world_frequency_hz(0.0).map_err(|e| e.to_string())?;
        (only, only)
    };
    let frame = spec.world_frequency_ref();
    let factor = if frame == FrequencyRef::LSRK
        || frame == FrequencyRef::REST
        || spec.has_undefined_frame()
    {
        1.0
    } else {
        let anchor =
            build_anchor_frame(ms, field.anchor_epoch_mjd_s, field.anchor_direction.clone())?;
        PreparedFrequencyConversion::new(frame, FrequencyRef::LSRK, Some(&anchor), Some(&anchor))
            .map_err(|e| e.to_string())?
            .convert_hz(1.0)
    };
    let f1 = raw_lo * factor;
    let f2 = raw_hi * factor;
    if !f1.is_finite() || !f2.is_finite() {
        return Err("Image spectral tuning produced non-finite frequency bounds".into());
    }
    Ok([f1.min(f2), f1.max(f2)])
}

fn build_anchor_frame(
    ms: &MeasurementSet,
    epoch_mjd_s: f64,
    direction: MDirection,
) -> Result<MeasFrame, String> {
    let engine = MsCalEngine::for_spectral_rewrite(ms).map_err(|e| e.to_string())?;
    engine
        .spectral_frame_observatory_direction(epoch_mjd_s, direction)
        .map_err(|e| e.to_string())
}

/// Convert a prior `[lo_hz, hi_hz]` band from `frame` to LSRK at `field`'s
/// anchor so intersecting with the tuned LSRK band avoids CASA's cross-frame
/// comparison bug.
fn prior_band_in_lsrk(
    ms: &MeasurementSet,
    selection: &SelectionState,
    field: &Field,
) -> Result<Option<[f64; 2]>, String> {
    let p = crate::synthesis_params::Input(&selection.record);
    let beg = p.text("freqbeg", "")?;
    let end = p.text("freqend", "")?;
    if beg.is_empty() || end.is_empty() {
        return Ok(None);
    }
    let a = parse_freq_hz(&beg, "freqbeg")?;
    let b = parse_freq_hz(&end, "freqend")?;
    let frame_name = p.text("freqframe", "LSRK")?;
    let frame: FrequencyRef = frame_name
        .parse()
        .map_err(|_| format!("Invalid frequency frame {frame_name}"))?;
    let factor = if frame == FrequencyRef::LSRK || frame == FrequencyRef::REST {
        1.0
    } else {
        let anchor =
            build_anchor_frame(ms, field.anchor_epoch_mjd_s, field.anchor_direction.clone())?;
        PreparedFrequencyConversion::new(frame, FrequencyRef::LSRK, Some(&anchor), Some(&anchor))
            .map_err(|e| e.to_string())?
            .convert_hz(1.0)
    };
    let lo = (a * factor).min(b * factor);
    let hi = (a * factor).max(b * factor);
    Ok(Some([lo, hi]))
}

/// Package the current selection record(s) under `"ms0"`, `"ms1"`, ... as
/// CASA's `synthesisimager.tuneselectdata` returns them.
fn selection_map(selection: &SelectionState) -> Record {
    let mut out = Record::default();
    out.push(RecordField::new("ms0", selection.record.clone().into()));
    out
}

/// Tune the active data selection to match the defined image spectral axis.
///
/// Mirrors CASA's `SynthesisImagerVi2::tuneSelectData`:
/// - Requires both selection and image definition to have been run.
/// - Returns the selection unchanged for `cubedata`/`cubesource` or when the
///   first selected SPW has fewer than 30 channels without scratch-model write.
/// - Otherwise computes the LSRK endpoints at image pixels `-1.5` and
///   `nchan + 0.5`, intersects them cleanly in LSRK with the selected SPW
///   channels, updates the stored selection atomically, and returns the
///   `{"ms0": <SelectionRecord>}` record.
pub(crate) fn tune_select_data(imager: &mut Imager) -> Result<Record, String> {
    let selection = imager.selection.as_ref().ok_or_else(|| {
        "You have to run selectdata and defineimage before tuneselectdata".to_string()
    })?;
    let field = match imager.field.as_ref() {
        Some(ActiveField::Interferometer(field)) => field.as_ref(),
        Some(ActiveField::SingleDish(_)) => {
            return Err("tuneselectdata is not supported for single-dish gridders (#2792)".into());
        }
        None => return Err("defineimage has to be run before tuneSelectData".into()),
    };

    // SynthesisImagerVi2::tuneSelectData bypass for small SPWs unless writing
    // MODEL_DATA, and SynthesisImager::tuneSelectData bypass for cubedata/cubesource.
    if (selection.first_spw_channels < 30 && selection.model_mode != ModelMode::Scratch)
        || matches!(field.specmode.as_str(), "cubedata" | "cubesource")
    {
        return Ok(selection_map(selection));
    }

    let ms = MeasurementSet::open(&selection.ms_path).map_err(|e| e.to_string())?;
    let [lo, hi] = image_tuned_band_lsrk(&ms, field)?;
    let freqbeg = format_tuned_hz(lo);
    let freqend = format_tuned_hz(hi);
    // Parse the formatted values back so channel intersection sees the exact
    // six-decimal-digit CASA endpoints.
    let tuned_lo = parse_freq_hz(&freqbeg, "freqbeg")?;
    let tuned_hi = parse_freq_hz(&freqend, "freqend")?;
    let effective_band = match prior_band_in_lsrk(&ms, selection, field)? {
        Some([prev_lo, prev_hi]) if tuned_lo < prev_hi && tuned_hi > prev_lo => {
            [prev_lo.max(tuned_lo), prev_hi.min(tuned_hi)]
        }
        _ => [tuned_lo, tuned_hi],
    };

    let intersected = intersect_frequency_band(
        &ms,
        selection.first_field,
        &selection.base_spw,
        effective_band,
        "LSRK",
    )?;
    let Some(effective_spw) = intersected else {
        return Err(format!(
            "Tuned frequency range [{freqbeg}, {freqend}] (LSRK) matches no channels in selected spw"
        ));
    };

    // Apply all updates atomically only after validation and channel resolution succeed.
    let selection = imager.selection.as_mut().expect("checked selection");
    selection
        .record
        .upsert("freqbeg", S::String(freqbeg).into());
    selection
        .record
        .upsert("freqend", S::String(freqend).into());
    selection
        .record
        .upsert("freqframe", S::String("LSRK".into()).into());
    selection
        .record
        .upsert("outframe", S::String("LSRK".into()).into());
    selection.effective_spw = effective_spw.clone();
    selection.options.insert("spw".into(), json!(effective_spw));

    if let Some(ActiveField::Interferometer(field)) = imager.field.as_mut() {
        field.options.insert("spw".into(), json!(effective_spw));
    }

    Ok(selection_map(selection))
}
