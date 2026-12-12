// SPDX-License-Identifier: LGPL-3.0-or-later
//! Map native VLBI pulse epochs and antenna names to the calibration namespace.

use casa_core::{ArrayValue, measures::MjdHighPrec};
use casa_ms::{
    MeasurementSet,
    observation_io::{Msv4Observation, creation::lockstep, persisted_namespace},
};
use casa_observation::{ObservationError, Roles};
use ndarray::s;
use std::collections::BTreeMap;

use super::{
    PccorError, PccorRequest, Selection,
    pulse::{self, Pair, PulseSeries},
    selection::Scan,
};

type Inputs = (MeasurementSet, Selection, BTreeMap<Pair, PulseSeries>);

fn error(e: impl std::fmt::Display) -> PccorError {
    PccorError::Execution(e.to_string())
}

pub(super) fn read(request: &PccorRequest) -> Result<Inputs, PccorError> {
    let Some(fringe) = &request.fringe_table else {
        return Err(error("MSv4 pccor requires ff_table (#2599)"));
    };
    for input in [fringe, &request.vis] {
        if crate::paths::overlap(input, &request.output).map_err(error)? {
            return Err(error("PCCOR output overlaps input data"));
        }
    }
    let options = Default::default();
    let source = Msv4Observation::open_with(&request.vis, &options).map_err(error)?;
    let namespace = persisted_namespace(&request.vis, &options).map_err(error)?;
    let catalogue = source.catalogue();
    let ids = catalogue.partition_ids();
    let [id] = ids.as_slice() else {
        return Err(error("MSv4 pccor requires a single partition (#2599)"));
    };
    if !namespace.describes(catalogue) {
        return Err(error("PCCOR input changed during opening"));
    }
    let window = namespace.spectral_window(*id) as i32;
    let mut scans: Vec<Scan> = Vec::new();
    let mut last = None;
    let roles = Roles {
        values: false,
        flags: false,
        weights: false,
        uvw: false,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    };
    lockstep::read(
        &source,
        *id,
        &["base".into()],
        roles,
        (8 << 20, None),
        |batches| {
            let batch = &batches[0];
            for t in 0..batch.times() {
                let number = batch
                    .scan(t * batch.samples_per_time())
                    .and_then(|i| catalogue.scans[i.0 as usize].number)
                    .ok_or(ObservationError::Unsupported {
                        what: "PCCOR requires numeric scans (#2599)",
                    })?;
                let start = batch.time.seconds_since(t, MjdHighPrec::new(0., 0.));
                let field = namespace.fields[batch.field[t].0 as usize] as i32;
                if scans.last().is_none_or(|scan| scan.number != number) {
                    scans.push(Scan {
                        start,
                        number,
                        field,
                    });
                }
                last = Some(start);
            }
            Ok(())
        },
    )
    .map_err(error)?;
    let selection = Selection::from_scans(
        &namespace.subtables,
        request,
        (scans, last.ok_or_else(|| error("No PCCOR scans"))?),
    )?;
    let tones = source.phase_calibration(*id, 128 << 20).map_err(error)?;
    let mut series = BTreeMap::<Pair, PulseSeries>::new();
    for (index, antenna) in tones.antennas.iter().enumerate() {
        let antenna = namespace.antennas[*antenna] as i32;
        if !selection.antennas.contains(&antenna) || !selection.windows.contains(&window) {
            continue;
        }
        let pulse = series.entry((antenna, window)).or_default();
        for (t, &time) in tones.epochs.iter().enumerate() {
            let cable = tones.cables[[index, t]];
            let frequencies = tones.frequencies.slice(s![index, t, .., ..]);
            let values = tones.phasors.slice(s![index, t, .., ..]);
            if !cable.is_finite()
                || frequencies.iter().any(|f| !f.is_finite())
                || values.iter().any(|v| !v.is_finite())
            {
                return Err(error(
                    "MSv4 pccor requires complete phase calibration samples (#2599)",
                ));
            }
            pulse.observe(
                time,
                cable,
                &frequencies.to_owned().into_dyn(),
                &ArrayValue::Complex64(values.to_owned().into_dyn()),
                selection.interval,
            )?;
        }
    }
    if selection
        .pairs()
        .iter()
        .any(|key| !series.contains_key(key))
    {
        return Err(error(
            "Missing MSv4 pulse calibration for a selected antenna or window (#2599)",
        ));
    }
    let series = pulse::finish(series, &selection, None)?;
    Ok((namespace.subtables, selection, series))
}
