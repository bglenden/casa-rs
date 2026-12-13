// SPDX-License-Identifier: LGPL-3.0-or-later
//! Double-circle gains for a single total-power beam with simultaneous pointing.

use super::{
    CalibrationOutputMode, Controls, GainSample, Integration, error_text, footprint, normalization,
};
use casa_core::measures::{MjdHighPrec, direction::DirectionRef};
use casa_ms::observation_io::{
    CalibrationObservation, creation::lockstep, with_calibration_observation,
};
use casa_observation::{ObservationError, PointingDirection, PointingRequest, Roles};
use ndarray::{Axis, s};
use std::path::Path;

/// Distinguish unsupported inputs from failures writing solutions.
#[derive(Debug, thiserror::Error)]
pub enum ObservationGainError {
    /// Input does not meet the supported pointing and spectrum profile.
    #[error("{0}")]
    Input(String),
    /// A solution table could not be published.
    #[error("{0}")]
    Output(String),
}

impl From<String> for ObservationGainError {
    fn from(reason: String) -> Self {
        Self::Input(reason)
    }
}

/// Solve a fixed-field, scalar total-power processing set with one beam.
pub fn generate_msv4(
    input: &Path,
    output: &Path,
    mode: CalibrationOutputMode,
    controls: Controls,
) -> Result<usize, ObservationGainError> {
    if controls.correlation_dependent_flags
        || !matches!(
            controls.solve_mode,
            crate::solve::GainSolveMode::AmplitudePhase
        )
    {
        return Err(
            "Expected joint receptor masking and amplitude-phase solving"
                .to_owned()
                .into(),
        );
    }
    with_calibration_observation(
        input,
        |_| Ok(()),
        |source| solve(source, input, output, mode, controls),
    )
    .map_err(error_text)?
}

fn solve(
    source: CalibrationObservation<'_>,
    input: &Path,
    output: &Path,
    mode: CalibrationOutputMode,
    controls: Controls,
) -> Result<usize, ObservationGainError> {
    let catalogue = source.observation.catalogue();
    let ids = catalogue.partition_ids();
    let [id] = ids.as_slice() else {
        return Err("Expected one MSv4 partition".to_owned().into());
    };
    let part = catalogue.partition(*id);
    let ([baseline], [field]) = (part.baselines.as_slice(), part.fields.as_slice()) else {
        return Err("Expected one antenna and one field".to_owned().into());
    };
    if !baseline.is_auto()
        || part.frequencies_hz.len() != 1
        || !(1..=2).contains(&part.correlations.len())
    {
        return Err("Expected one total-power channel and one or two receptors"
            .to_owned()
            .into());
    }
    let field = &catalogue.fields[field.0 as usize];
    let center = field
        .reference_centre
        .as_ref()
        .unwrap_or(&field.phase_centre);
    if field.ephemeris.is_some() || center.refer() != DirectionRef::J2000 {
        return Err("Expected a fixed J2000 centre".to_owned().into());
    }
    let antenna = baseline.antenna1;
    let radius = normalization::radius(
        controls.radius,
        &part.frequencies_hz,
        source
            .subtables
            .antenna()
            .and_then(|t| t.dish_diameter(antenna.0 as usize))
            .map_err(error_text)?,
    )?;
    let pointing = source
        .observation
        .pointing(&PointingRequest {
            partition: *id,
            direction: PointingDirection::Beam,
            antennas: vec![antenna],
            times: f64::MIN..=f64::MAX,
            budget_bytes: source.available_bytes / 2,
        })
        .map_err(error_text)?;
    if pointing.frame != DirectionRef::J2000 {
        return Err("Expected J2000 beam directions".to_owned().into());
    }
    let beam = pointing
        .antennas
        .get(&antenna)
        .ok_or_else(|| "Missing beam pointing".to_string())?;
    let key = &source.partitions[id.0 as usize];
    let window = key.window as usize;
    let roles = Roles {
        values: true,
        flags: true,
        weights: false,
        uvw: false,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    };
    let mut rows = Vec::new();
    let mut powers = Vec::new();
    let invalid = |reason: &str| ObservationError::InvalidRequest {
        reason: reason.into(),
    };
    lockstep::read(
        source.observation,
        *id,
        &["base".into()],
        roles,
        ((source.available_bytes / 2).min(8 << 20), None),
        |batches| {
            let batch = &batches[0];
            let data = batch
                .group
                .values
                .ok_or_else(|| invalid("Missing total power"))?;
            let flags = batch.group.flags.ok_or_else(|| invalid("Missing flags"))?;
            for t in 0..batch.times() {
                if flags.index_axis(Axis(0), t).iter().any(|v| *v) {
                    continue;
                }
                let relative = batch.time.seconds_since(t, part.time_origin);
                let index = beam
                    .times_s()
                    .binary_search_by(|v| v.total_cmp(&relative))
                    .map_err(|_| invalid("Expected a beam pointing at each integration"))?;
                let [lon, lat] = beam.direction_at(index, relative);
                let [x, y] = footprint::sin_offset((lon, lat), center.as_angles());
                if !x.is_finite() || !y.is_finite() {
                    return Err(invalid("Invalid beam direction"));
                }
                if x.hypot(y) > radius {
                    continue;
                }
                let scan = batch
                    .scan(t)
                    .and_then(|scan| catalogue.scans[scan.0 as usize].number)
                    .ok_or_else(|| invalid("Expected numeric scan numbers"))?;
                let row = Integration {
                    row: rows.len(),
                    field: batch.field[t].0 as i32,
                    antenna: antenna.0 as i32,
                    other_antenna: antenna.0 as i32,
                    feed: 0,
                    other_feed: 0,
                    description: key.data_description as i32,
                    window,
                    state: 0,
                    scan,
                    observation: part.observation.0 as i32,
                    time: batch.time.seconds_since(t, MjdHighPrec::new(0., 0.)),
                    interval: 0.,
                    exposure: 0.,
                    flagged: false,
                };
                rows.push(row);
                powers.push(data.slice(s![t, .., ..]).t().to_owned().into_dyn());
            }
            Ok(())
        },
    )
    .map_err(error_text)?;
    if rows.len() < 100 {
        return Err(
            "Double-circle gain requires at least 100 usable central samples"
                .to_owned()
                .into(),
        );
    }
    let mut samples = rows
        .iter()
        .zip(powers)
        .map(|(row, data)| GainSample {
            integration: row,
            flags: ndarray::ArrayD::from_elem(data.raw_dim(), false),
            data,
        })
        .collect::<Vec<_>>();
    normalization::normalize(&mut samples, radius, controls.smooth)?;
    super::write(
        source.subtables,
        output,
        mode,
        samples,
        &[(window, 0)].into(),
        Some(input),
    )
    .map_err(ObservationGainError::Output)
}
