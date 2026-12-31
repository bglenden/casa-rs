// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn uses_native_source_interpolation(axis_config: &CubeAxisConfig) -> bool {
    axis_config.start.is_none()
        && match axis_config.width {
            Some(CubeAxisValue::VelocityMs { ms, .. }) => ms < 0.0,
            Some(CubeAxisValue::Doppler { value, .. }) => value < 0.0,
            _ => false,
        }
}

pub(super) fn spectral_frame_observatory(
    derived_engine: &MsCalEngine,
    time_mjd_sec: f64,
    fallback_field_id: usize,
    phase_center_direction: Option<MDirection>,
) -> MsResult<MeasFrame> {
    if let Some(direction) = phase_center_direction {
        derived_engine.spectral_frame_observatory_direction(time_mjd_sec, direction)
    } else {
        derived_engine.spectral_frame_observatory(time_mjd_sec, fallback_field_id)
    }
}

pub(super) fn effective_output_frequency_ref(
    source_freq_ref: FrequencyRef,
    axis_config: &CubeAxisConfig,
) -> MsResult<FrequencyRef> {
    if matches!(axis_config.specmode, CubeSpecMode::Cubedata) {
        return Ok(source_freq_ref);
    }
    let start_frame = cube_axis_explicit_frame(axis_config.start.as_ref());
    let width_frame = cube_axis_explicit_frame(axis_config.width.as_ref());
    match (start_frame, width_frame) {
        (Some(left), Some(right)) if left != right => Err(MsError::InvalidInput(format!(
            "cube axis start frame {left} and width frame {right} disagree"
        ))),
        (Some(frame), _) | (_, Some(frame)) => Ok(frame),
        (None, None) => Ok(axis_config.outframe),
    }
}

pub(super) fn cube_axis_explicit_frame(axis_value: Option<&CubeAxisValue>) -> Option<FrequencyRef> {
    match axis_value {
        Some(CubeAxisValue::FrequencyHz { frame, .. })
        | Some(CubeAxisValue::VelocityMs { frame, .. }) => *frame,
        Some(CubeAxisValue::Channel(_)) | Some(CubeAxisValue::Doppler { .. }) | None => None,
    }
}

pub(super) fn required_rest_frequency_hz(
    rest_frequency_hz: Option<f64>,
    value: &impl std::fmt::Debug,
) -> MsResult<f64> {
    rest_frequency_hz.ok_or_else(|| {
        MsError::InvalidInput(format!(
            "cube axis value {value:?} requires a rest frequency"
        ))
    })
}

/// Convert one scalar frequency between spectral frames using the MeasurementSet
/// observatory frame for the given row time and field.
pub fn convert_frequency_to_frame(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    frequency_hz: f64,
    row_time_mjd_sec: f64,
    field_id: usize,
    derived_engine: &MsCalEngine,
) -> MsResult<f64> {
    if source_freq_ref == target_freq_ref {
        return Ok(frequency_hz);
    }
    let frame = derived_engine
        .spectral_frame_observatory(row_time_mjd_sec, field_id)
        .map_err(|error| {
            MsError::InvalidInput(format!(
                "build spectral frame for field {field_id}: {error}"
            ))
        })?;
    convert_frequency_to_frame_with_frame(
        source_freq_ref,
        target_freq_ref,
        frequency_hz,
        Some(&frame),
    )
}

/// Convert one scalar frequency between spectral frames using a caller-provided
/// measures frame.
///
/// If the source and target references are identical, the input frequency is
/// returned unchanged and the frame is ignored.
pub fn convert_frequency_to_frame_with_frame(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    frequency_hz: f64,
    frame: Option<&MeasFrame>,
) -> MsResult<f64> {
    convert_frequency_to_frame_with_frames(
        source_freq_ref,
        target_freq_ref,
        frequency_hz,
        frame,
        frame,
    )
}

pub(crate) fn convert_frequency_to_frame_with_frames(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    frequency_hz: f64,
    source_frame: Option<&MeasFrame>,
    target_frame: Option<&MeasFrame>,
) -> MsResult<f64> {
    prepare_frequency_conversion(source_freq_ref, target_freq_ref, source_frame, target_frame)
        .map(|conversion| conversion.convert_hz(frequency_hz))
}

/// Convert a slice of frequencies between spectral frames, preparing the
/// conversion once for the entire channel vector.
pub(super) fn convert_frequencies_to_frame_with_frames(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    frequencies_hz: &[f64],
    source_frame: Option<&MeasFrame>,
    target_frame: Option<&MeasFrame>,
) -> MsResult<Vec<f64>> {
    if source_freq_ref == target_freq_ref {
        return Ok(frequencies_hz.to_vec());
    }
    let conversion =
        prepare_frequency_conversion(source_freq_ref, target_freq_ref, source_frame, target_frame)?;
    Ok(frequencies_hz
        .iter()
        .map(|&frequency_hz| conversion.convert_hz(frequency_hz))
        .collect())
}

/// [`PreparedFrequencyConversion::new`], its error as the MS's.
pub(super) fn prepare_frequency_conversion(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    source_frame: Option<&MeasFrame>,
    target_frame: Option<&MeasFrame>,
) -> MsResult<PreparedFrequencyConversion> {
    PreparedFrequencyConversion::new(source_freq_ref, target_freq_ref, source_frame, target_frame)
        .map_err(|error| {
            MsError::InvalidInput(format!(
                "prepare frequency conversion from {source_freq_ref} to {target_freq_ref}: {error}"
            ))
        })
}

/// Convert one scalar frequency into a doppler velocity in m/s using the given
/// rest frequency and velocity definition (`RADIO`, `Z`, or `BETA`).
pub fn velocity_ms_from_frequency_hz(
    frequency_hz: f64,
    rest_frequency_hz: f64,
    doppler_ref: DopplerRef,
) -> MsResult<f64> {
    if !frequency_hz.is_finite() || frequency_hz <= 0.0 {
        return Err(MsError::InvalidInput(format!(
            "frequency must be finite and positive, got {frequency_hz} Hz"
        )));
    }
    if !rest_frequency_hz.is_finite() || rest_frequency_hz <= 0.0 {
        return Err(MsError::InvalidInput(format!(
            "rest frequency must be finite and positive, got {rest_frequency_hz} Hz"
        )));
    }
    if !matches!(
        doppler_ref,
        DopplerRef::RADIO | DopplerRef::Z | DopplerRef::BETA
    ) {
        return Err(MsError::InvalidInput(format!(
            "doppler definition {doppler_ref} does not represent a velocity in m/s"
        )));
    }
    let velocity_ms = MDoppler::new(frequency_hz / rest_frequency_hz, DopplerRef::RATIO)
        .convert_to(doppler_ref, &MeasFrame::new())
        .map(|doppler| doppler.value() * SPEED_OF_LIGHT_M_S)
        .map_err(|error| {
            MsError::InvalidInput(format!(
                "convert frequency {frequency_hz} Hz to {doppler_ref} velocity: {error}"
            ))
        })?;
    if !velocity_ms.is_finite() {
        return Err(MsError::InvalidInput(format!(
            "velocity conversion for {frequency_hz} Hz / {rest_frequency_hz} Hz ({doppler_ref}) \
             was not finite"
        )));
    }
    Ok(velocity_ms)
}

pub(super) fn convert_channel_widths_to_frame_with_frame(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    frame: &MeasFrame,
) -> MsResult<Vec<f64>> {
    convert_channel_widths_to_frame_with_frames(
        source_freq_ref,
        target_freq_ref,
        source_channel_frequencies_hz,
        source_channel_widths_hz,
        frame,
        frame,
    )
}

pub(super) fn convert_channel_widths_to_frame_with_frames(
    source_freq_ref: FrequencyRef,
    target_freq_ref: FrequencyRef,
    source_channel_frequencies_hz: &[f64],
    source_channel_widths_hz: &[f64],
    source_frame: &MeasFrame,
    target_frame: &MeasFrame,
) -> MsResult<Vec<f64>> {
    if source_channel_frequencies_hz.len() != source_channel_widths_hz.len() {
        return Err(MsError::InvalidInput(format!(
            "frequency/width arrays must match for frame conversion, got {} and {}",
            source_channel_frequencies_hz.len(),
            source_channel_widths_hz.len()
        )));
    }
    if source_freq_ref == target_freq_ref {
        return Ok(source_channel_widths_hz
            .iter()
            .map(|width_hz| width_hz.abs())
            .collect());
    }
    let conversion = prepare_frequency_conversion(
        source_freq_ref,
        target_freq_ref,
        Some(source_frame),
        Some(target_frame),
    )?;
    Ok(source_channel_frequencies_hz
        .iter()
        .copied()
        .zip(source_channel_widths_hz.iter().copied())
        .map(|(frequency_hz, width_hz)| {
            let half_width_hz = width_hz.abs() / 2.0;
            let upper_hz = conversion.convert_hz(frequency_hz + half_width_hz);
            let lower_hz = conversion.convert_hz(frequency_hz - half_width_hz);
            (upper_hz - lower_hz).abs()
        })
        .collect())
}
