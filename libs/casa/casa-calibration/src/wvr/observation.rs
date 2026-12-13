// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read a single sky radiometer partition in the processing set's CASA namespace.

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{
    CalibrationObservation, creation::lockstep, with_calibration_observation,
};
use casa_observation::{ObservationError, Roles};

use super::data::{Observation, RadiometerIntegration, RadiometerSeries, valid_temperatures};
use super::{WvrError, WvrRequest, sky_mode};

pub(super) fn read(request: &WvrRequest) -> Result<RadiometerSeries, WvrError> {
    if !request.use_field_table
        || request.temperature_offsets.is_some()
        || !request.tied_sources.is_empty()
        || !request.flagged_sources.is_empty()
        || !request.statistic_sources.is_empty()
    {
        return Err(WvrError::Invalid(
            "MSv4 WVR requires usefieldtab=True without source selections or offset tables (#2599)"
                .into(),
        ));
    }
    let [window] = request.radiometer_windows.as_slice() else {
        return Err(WvrError::Invalid(
            "Select one MSv4 radiometer window with wvrspw (#2599)".into(),
        ));
    };
    with_calibration_observation(
        &request.measurement_set,
        |_| Ok(()),
        |source| load(source, *window),
    )
    .map_err(|error| WvrError::Invalid(error.to_string()))?
}

fn load(source: CalibrationObservation<'_>, window: i32) -> Result<RadiometerSeries, WvrError> {
    let cat = source.observation.catalogue();
    let ids = cat.partition_ids();
    let selected = ids
        .iter()
        .copied()
        .filter(|id| source.partitions[id.0 as usize].window as i32 == window)
        .collect::<Vec<_>>();
    let [id] = selected.as_slice() else {
        return Err(WvrError::Invalid(
            "MSv4 WVR requires one radiometer partition (#2599)".into(),
        ));
    };
    let part = cat.partition(*id);
    if cat.fields.len() != 1
        || part.frequencies_hz.len() != 4
        || !part.baselines.iter().any(|b| b.is_auto())
        || !sky_mode(&part.intents.join(","))
    {
        return Err(WvrError::Invalid(
            "MSv4 WVR requires a single field and four-channel sky autocorrelations (#2599)".into(),
        ));
    }
    let source_id = source.subtables.field()?.source_id(0)?;
    let count = cat.antennas.len();
    let mut series = RadiometerSeries {
        integrations: Vec::new(),
        observations: Vec::new(),
        statistic_window: Some(window),
        sample_counts: vec![0; count],
        valid_counts: vec![0; count],
        fitted_antennas: vec![false; count],
    };
    for baseline in part.baselines.iter().filter(|b| b.is_auto()) {
        let antenna = baseline.antenna1.0 as usize;
        if std::mem::replace(&mut series.fitted_antennas[antenna], true) {
            return Err(WvrError::Invalid(
                "Multiple MSv4 WVR streams per antenna (#2599)".into(),
            ));
        }
    }
    let roles = Roles {
        weights: false,
        uvw: false,
        ..Roles::PAYLOAD
    };
    lockstep::read(
        source.observation,
        *id,
        &["base".into()],
        roles,
        (source.available_bytes.min(8 << 20), None),
        |batches| {
            let batch = &batches[0];
            let data = batch
                .group
                .values
                .ok_or_else(|| ObservationError::InvalidRequest {
                    reason: "Missing radiometer DATA".into(),
                })?;
            let flags = batch
                .group
                .flags
                .ok_or_else(|| ObservationError::InvalidRequest {
                    reason: "Missing radiometer FLAG".into(),
                })?;
            let correlations = batch.correlations.len();
            for t in 0..batch.times() {
                let time_seconds = batch.time.seconds_since(t, MjdHighPrec::new(0., 0.));
                series.observations.push(Observation {
                    time_seconds,
                    field_id: 0,
                    source_id,
                    window_id: window,
                    repeated: batch.samples_per_time() > 1,
                });
                let first = t * batch.samples_per_time();
                let unflagged = |sample| {
                    flags
                        .index_axis(ndarray::Axis(0), sample)
                        .iter()
                        .all(|v| !*v)
                };
                if !(first..first + batch.samples_per_time()).any(unflagged) {
                    continue;
                }
                let mut temperatures = vec![None; count];
                for (index, baseline) in batch.baselines.iter().enumerate() {
                    // As in the MSv2 loader, cross-correlations participate in
                    // the interval flag check but contain no antenna temperatures.
                    if !baseline.is_auto() {
                        continue;
                    }
                    let ant = baseline.antenna1.0 as usize;
                    let sample = first + index;
                    series.sample_counts[ant] += 1;
                    if unflagged(sample) {
                        let values = std::array::from_fn(|slot| {
                            f64::from(data[[sample, slot / correlations, slot % correlations]].re)
                        });
                        temperatures[ant] = valid_temperatures(values);
                        series.valid_counts[ant] += usize::from(temperatures[ant].is_some());
                    }
                }
                // All integrations share the partition's sky intent and field.
                series.integrations.push(RadiometerIntegration {
                    time_seconds,
                    field_id: 0,
                    source_id,
                    state_id: 0,
                    temperatures,
                });
            }
            Ok(())
        },
    )
    .map_err(|error| WvrError::Invalid(error.to_string()))?;
    Ok(series)
}
