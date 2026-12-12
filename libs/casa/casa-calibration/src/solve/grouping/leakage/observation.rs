// SPDX-License-Identifier: LGPL-3.0-or-later
//! Known-source leakage fits for one MSv4 field and scan.

use super::*;
use crate::selected_data::SelectedDataBuilder;
use crate::solve::observation_selection::GainObservationSelection;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{
    CalibrationObservation, creation::lockstep, with_calibration_observation,
};
use casa_observation::{ObservationError, Roles};
use std::path::Path;

/// Solve a known Stokes point source from one complete MSv4 spectral window.
pub fn solve_msv4(
    path: &Path,
    request: &LeakageSolveRequest,
    cancellation: Option<&Cancellation>,
) -> Result<PolarizationSolveOutcome, GainSolveError> {
    if request.kind.cross_hand()
        || request.kind.source().is_some()
        || request.model_source != GainSolveModelSource::PointSource
        || request.interval != GainSolveInterval::Infinite
        || request.frequency_interval.is_some()
        || !request.priors.is_empty()
        || request.parang_terms != 1
        || request.append
    {
        return Err(unsupported(
            "MSv4 polcal requires known-source leakage, solint=inf, no priors or append (#2599)",
        ));
    }
    let control = SolveControl::with_cancellation(cancellation);
    with_calibration_observation(path, crate::solve::observation_gain::admit_msv2, |input| {
        solve(input, request, path, control)
    })?
}

fn unsupported(what: &'static str) -> GainSolveError {
    ObservationError::Unsupported { what }.into()
}

fn solve(
    input: CalibrationObservation<'_>,
    request: &LeakageSolveRequest,
    path: &Path,
    control: SolveControl<'_>,
) -> Result<PolarizationSolveOutcome, GainSolveError> {
    let ms = input.subtables;
    let cat = input.observation.catalogue();
    // The task adds this exact predicate. The integration reader skips autos.
    let mut selectors = request.selection.clone();
    if selectors.msselect.as_deref() == Some("ANTENNA1!=ANTENNA2") {
        selectors.msselect = None;
    }
    let selection = GainObservationSelection::resolve_msv4_field_scan_spw(
        &input,
        &selectors,
        "MSv4 polcal supports field, scan and whole spectral windows (#2599)",
    )?;
    let ids = cat
        .partition_ids()
        .into_iter()
        .filter(|id| {
            selection.holds_partition(cat.partition(*id), &input.partitions[id.0 as usize])
        })
        .collect::<Vec<_>>();
    let [id] = ids.as_slice() else {
        return Err(unsupported("Select one MSv4 partition for polcal (#2599)"));
    };
    let part = cat.partition(*id);
    let stored = &input.partitions[id.0 as usize];
    let window = stored.window as i32;
    let observation = part.observation.0 as i32;
    let antennas = cat.antennas.len();
    let count = if request.kind.channelized() {
        part.frequencies_hz.len()
    } else {
        1
    };
    let Gathered {
        fits,
        field,
        scan,
        time,
        selected,
    } = gather(&input, *id, &selection, request, count, control)?;
    let mut references = resolve_refants(ms, &request.refant)?;
    if let Some(&first) = references.first() {
        references.insert(0, first);
        if !matches!(
            request.refant,
            RefAntSelector::Expression { strict: true, .. }
        ) {
            references.extend(crate::solve::refant_distance_order(
                ms,
                *references.last().unwrap(),
            )?);
        }
    }
    let mut solutions: Vec<_> = fits
        .finish(
            antennas,
            &references,
            None,
            request,
            (field, window),
            None,
            None,
            None,
            control,
        )?
        .map(|(reference, values, polarization)| LeakageSolution {
            spectral_window: window,
            field,
            observation,
            scan,
            time,
            reference,
            values,
            polarization,
        })
        .into_iter()
        .collect();
    if request.kind.iterative() {
        interval::reference_iterative_solutions(&mut solutions, &mut references);
    }
    let selected = selected.finish(ms)?;
    let widths = BTreeMap::from([(window, part.frequencies_hz.len() / count)]);
    let rows = output::write(ms, Some(path), request, &[], &solutions, widths, control)?;
    Ok(PolarizationSolveOutcome {
        rows,
        source: Default::default(),
        selected,
        gain_stats: None,
        solved_fields: solutions.iter().map(|s| s.field).collect(),
        solved_windows: solutions.iter().map(|s| s.spectral_window).collect(),
    })
}

struct Gathered {
    fits: IntervalFits,
    field: i32,
    scan: i32,
    time: f64,
    selected: SelectedDataBuilder,
}

fn gather(
    input: &CalibrationObservation<'_>,
    id: casa_observation::PartitionId,
    selection: &GainObservationSelection,
    request: &LeakageSolveRequest,
    count: usize,
    control: SolveControl<'_>,
) -> Result<Gathered, GainSolveError> {
    let cat = input.observation.catalogue();
    let part = cat.partition(id);
    let ms = input.subtables;
    let stored = &input.partitions[id.0 as usize];
    let dd = stored.data_description as i32;
    let window = stored.window as i32;
    let observation = part.observation.0 as i32;
    let antennas = cat.antennas.len();
    let correlations = correlation_types_for_ddid(ms, dd)?;
    let order = coherency_order(dd, &correlations).map_err(prior_error)?;
    let angles = load_parallactic_angle_state(ms)
        .map_err(|e| GainSolveError::Polarization(e.to_string()))?;
    let mut fits = IntervalFits::new(
        count,
        antennas,
        request.kind,
        false,
        request.solve_mode,
        false,
    );
    let span = if request.preaverage_seconds < 0. {
        300.
    } else {
        request.preaverage_seconds
    };
    let mut averages = BTreeMap::new();
    let mut time = WeightedTime::default();
    let mut selected = SelectedDataBuilder::default();
    let mut identity = None;
    let mut first_time = None;
    let invalid = |reason: String| ObservationError::InvalidRequest { reason };
    let mut base = ArrayD::zeros(ndarray::IxDyn(&[4, 1]));
    for &i in &order {
        base[[i, 0]] =
            samples::point_visibility(request.stokes, correlations[i], correlations[order[0]]);
    }
    let roles = Roles {
        uvw: false,
        interval: false,
        exposure: false,
        ..Roles::ALL
    };
    let result = lockstep::read(
        input.observation,
        id,
        &["base".into()],
        roles,
        (input.available_bytes.min(8 << 20), None),
        |batches| {
            let batch = &batches[0];
            let data = batch.group.values.expect("requested values");
            let weights = batch.group.weights.expect("requested weights");
            let flags = batch.group.flags.expect("requested flags");
            let zero = MjdHighPrec::new(0., 0.);
            let mut rotation = vec![None; antennas];
            let mut model = base.clone();
            for t in 0..batch.times() {
                control.check().map_err(|e| invalid(e.to_string()))?;
                let start = t * batch.samples_per_time();
                let scan_id = batch.scan(start);
                if !selection.fields.holds(batch.field[t]) || !selection.holds_scan(scan_id) {
                    continue;
                }
                let scan = scan_id
                    .and_then(|i| cat.scans[i.0 as usize].number)
                    .ok_or_else(|| invalid("polcal requires numeric scans (#2599)".into()))?;
                let field = batch.field[t].0 as i32;
                if identity
                    .replace((field, scan))
                    .is_some_and(|old| old != (field, scan))
                {
                    return Err(invalid(
                        "Select one field and scan for MSv4 polcal (#2599)".into(),
                    ));
                }
                let epoch = batch.time.seconds_since(t, zero);
                first_time.get_or_insert(epoch);
                rotation.fill(None);
                let mut angle = |ant: i32| {
                    let cached = &mut rotation[ant as usize];
                    if let Some(value) = *cached {
                        return Ok(value);
                    }
                    let value = angles
                        .feed_angle_components(epoch, field, ant, 0, window)
                        .map(|(mount, receptor)| f64::from(mount as f32 + receptor as f32))
                        .map_err(|e| invalid(e.to_string()))?;
                    *cached = Some(value);
                    Ok::<_, ObservationError>(value)
                };
                for (offset, baseline) in batch.baselines.iter().enumerate() {
                    if baseline.is_auto() {
                        continue;
                    }
                    let pair = [baseline.antenna1.0 as i32, baseline.antenna2.0 as i32];
                    let sample = start + offset;
                    model.assign(&base);
                    crate::execute::parang::corrupt(
                        dd,
                        &correlations,
                        angle(pair[0])?,
                        angle(pair[1])?,
                        &mut model,
                    )
                    .map_err(|e| invalid(e.to_string()))?;
                    let model = order.map(|i| model[[i, 0]]);
                    let (segment, bins) = averages.entry(pair).or_insert_with(|| {
                        (
                            BaselineSegment {
                                field,
                                data_desc: dd,
                                spectral_window: window,
                                start: epoch,
                                end: epoch,
                                emission: f64::INFINITY,
                            },
                            vec![CoherencyMean::default(); count],
                        )
                    });
                    if span > f64::from(f32::EPSILON) && epoch - segment.start > 0.999 * span {
                        fits.accumulate(
                            pair,
                            bins,
                            antennas,
                            BaselineSegment {
                                emission: epoch,
                                ..*segment
                            },
                            false,
                            control,
                        )
                        .map_err(|e| invalid(e.to_string()))?;
                        segment.start = epoch;
                    }
                    segment.end = epoch;
                    selected.add(pair, field, observation, scan, window);
                    let mut weight = 0.;
                    for ch in 0..batch.channel_count() {
                        if order.iter().any(|&i| flags[[sample, ch, i]]) {
                            continue;
                        }
                        let w = order.map(|i| weights[[sample, ch, i]]);
                        let values = order.map(|i| data[[sample, ch, i]]);
                        bins[if count == 1 { 0 } else { ch }]
                            .observe(values, model, w, 0b1111, false);
                        weight += w
                            .into_iter()
                            .filter(|w| w.is_finite() && *w > 0.)
                            .map(f64::from)
                            .sum::<f64>();
                    }
                    let centroid = batch
                        .timing
                        .centroid
                        .map_or(epoch, |c| c.seconds_since(sample, zero));
                    time.observe(centroid, weight);
                }
            }
            Ok(())
        },
    );
    control.check()?;
    result?;
    let (field, scan) =
        identity.ok_or_else(|| unsupported("No selected MSv4 polcal integrations (#2599)"))?;
    for (pair, (segment, mut bins)) in averages {
        fits.accumulate(pair, &mut bins, antennas, segment, false, control)?;
    }
    Ok(Gathered {
        fits,
        field,
        scan,
        time: time
            .mean()
            .unwrap_or_else(|| first_time.expect("selected integration")),
        selected,
    })
}
