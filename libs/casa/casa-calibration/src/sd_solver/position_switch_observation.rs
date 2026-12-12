// SPDX-License-Identifier: LGPL-3.0-or-later
//! Position-switch calibration from MSv4 total-power partitions.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{creation::lockstep, with_calibration_observation};
use casa_observation::{ObservationError, Roles};
use ndarray::Array2;

use super::position_switch::SUBTYPE;
use super::spectrum::{self, ReferenceTimestamp, SkySpectrum};
use crate::output::CalibrationOutputMode;
use crate::session::scan_timing::ScanRanges;

/// Accumulate OFF spectra by partition, field, antenna and scan and publish a sky table.
pub fn generate(
    input: &Path,
    destination: &Path,
    mode: CalibrationOutputMode,
) -> Result<usize, String> {
    with_calibration_observation(
        input,
        |_| Ok(()),
        |source| solve(source, input, destination, mode),
    )
    .map_err(|error| error.to_string())?
}

fn solve(
    source: casa_ms::observation_io::CalibrationObservation<'_>,
    input: &Path,
    destination: &Path,
    mode: CalibrationOutputMode,
) -> Result<usize, String> {
    if !source.is_msv4 {
        return Err("Expected an MSv4 processing set.".into());
    }
    let catalogue = source.observation.catalogue();
    let mut ranges = ScanRanges::default();
    let mut solutions = BTreeMap::new();
    for id in catalogue.partition_ids() {
        let part = catalogue.partition(id);
        if part.baselines.iter().any(|baseline| !baseline.is_auto()) {
            return Err("Position switching requires total-power autocorrelations (#2600).".into());
        }
        let window = source.partitions[id.0 as usize].window as usize;
        let off = part.intents.iter().any(|intent| {
            intent
                .to_ascii_uppercase()
                .starts_with("OBSERVE_TARGET#OFF_SOURCE")
        });
        if off && part.intents.len() != 1 {
            return Err("Ambiguous MSv4 OFF-source scan intents (#2600).".into());
        }
        let reference = off
            && !(part.frequencies_hz.len() == 4
                && catalogue.observation(part.observation).telescope == "ALMA");
        let roles = Roles {
            values: reference,
            flags: reference,
            weights: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: reference,
            scan: true,
        };
        let invalid = |reason: &str| ObservationError::InvalidRequest {
            reason: reason.into(),
        };
        lockstep::read(
            source.observation,
            id,
            &["base".into()],
            roles,
            (source.available_bytes.min(8 << 20), None),
            |batches| {
                let batch = &batches[0];
                let shape = (batch.correlations.len(), batch.channel_count());
                let mut power = Array2::zeros(shape).into_dyn();
                let mut flags = Array2::from_elem(shape, false).into_dyn();
                for t in 0..batch.times() {
                    let start = t * batch.samples_per_time();
                    let scan = batch
                        .scan(start)
                        .and_then(|scan| catalogue.scans[scan.0 as usize].number)
                        .ok_or_else(|| {
                            invalid("Position switching requires numeric scan identifiers (#2600).")
                        })?;
                    let time = batch.time.seconds_since(t, MjdHighPrec::new(0., 0.));
                    let field = batch.field[t].0 as i32;
                    let observation = part.observation.0 as i32;
                    ranges.include(scan, field, observation, time);
                    if !reference {
                        continue;
                    }
                    let data = batch
                        .group
                        .values
                        .ok_or_else(|| invalid("Missing reference DATA."))?;
                    let mask = batch
                        .group
                        .flags
                        .ok_or_else(|| invalid("Missing reference FLAG."))?;
                    for (index, baseline) in batch.baselines.iter().enumerate() {
                        let sample = start + index;
                        let exposure = batch
                            .exposure_s(sample)
                            .filter(|value| value.is_finite())
                            .ok_or_else(|| {
                            invalid(
                                "Position switching requires effective integration times (#2600).",
                            )
                        })?;
                        if exposure == 0.
                            && mask
                                .index_axis(ndarray::Axis(0), sample)
                                .iter()
                                .all(|flag| *flag)
                        {
                            continue;
                        }
                        for pol in 0..shape.0 {
                            for channel in 0..shape.1 {
                                power[[pol, channel]] = data[[sample, channel, pol]].re;
                                flags[[pol, channel]] = mask[[sample, channel, pol]];
                            }
                        }
                        let antenna = baseline.antenna1.0 as i32;
                        solutions
                            .entry((observation, field, antenna, window, scan, id.0))
                            .or_insert_with(|| SkySpectrum::new(window, &power))
                            .add(&power, &flags, time, exposure)
                            .map_err(|reason| ObservationError::InvalidRequest { reason })?;
                    }
                }
                Ok(())
            },
        )
        .map_err(|error| error.to_string())?;
    }
    if solutions.is_empty() {
        return Err(
            "No OBSERVE_TARGET#OFF_SOURCE integrations in the MSv4 processing set (#2600).".into(),
        );
    }
    spectrum::write_with_scans(
        spectrum::SkyInput {
            ms: source.subtables,
            path: input,
            scans: ranges.finish()?,
        },
        destination,
        mode,
        SUBTYPE,
        ReferenceTimestamp::UnflaggedCells,
        solutions.into_iter().map(|(key, value)| (key.2, value)),
    )
}
