// SPDX-License-Identifier: LGPL-3.0-or-later
//! Time-binned gain and bandpass solving through the shared observation traversal.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::measures::MjdHighPrec;
use casa_core::memory::btree_node_bytes;
use casa_ms::observation_io::{
    CalibrationObservation, CalibrationPartition, is_msv4_store, with_calibration_observation,
};
use casa_ms::{MeasurementSet, MsSelection};
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldId, FieldSelection, GroupKey,
    Grouping, ObservationError, ObservationId, PartitionId, ReadEvent, Roles, ScanId,
    SigmaFallback, TimeSelection, VisibilityBatch, WeightRequest,
};
use ndarray::{ArrayView2, s};

use super::control::SolveControl;
use super::grouping::{
    SolveAccumulator, SolveGroupOptions, SolveSampleRow, SolveSamples, all_antenna_ids,
    resolve_refants, time_bin, time_bin_origin,
};
use super::observation_selection::GainObservationSelection;
use super::{
    GainSolveCombine, GainSolveError, GainSolveInterval, GainSolveModelSource, GainSolveReport,
    GainSolveRequest, GainType, LegacyRefantSlots, RefAntSelector, SolvedGains,
    apply_reference_antenna, finish_gain_amplitudes, legacy_gain_receptors, preaverage_span,
    record_legacy_refant_slots, refant_distance_order, solve_group_with_stats, spectral_window_ids,
    tally_references,
};
use crate::output::CalibrationOutputMode;
use crate::selected_data::SelectedDataBuilder;
use crate::solve_stats::SolveStatsBuilder;

pub(crate) fn supports(request: &GainSolveRequest) -> bool {
    request.gain_type == GainType::G
        && request.combine == GainSolveCombine::default()
        && request.preaverage_seconds <= 0.0
        && !request.correlation_dependent_flags
        && request.prior_calibration_tables.is_empty()
        && !request.parang
        && !request.normalize_average_amplitude
        && !request.robustness.enabled()
        && supports_point_source_bins(
            &request.selection,
            request.solve_interval,
            request.model_source,
            request.smodel,
        )
}

pub(crate) fn supports_point_source_bins(
    selection: &MsSelection,
    interval: GainSolveInterval,
    model_source: GainSolveModelSource,
    stokes: [f32; 4],
) -> bool {
    let predicate = selection.msselect.as_deref();
    (interval == GainSolveInterval::Infinite
        || matches!(interval, GainSolveInterval::Seconds(seconds) if seconds.is_finite() && seconds > 0.0))
        && model_source == GainSolveModelSource::PointSource
        && stokes[0].is_finite()
        && stokes[0] > 0.0
        && stokes[1..] == [0.0; 3]
        && matches!(predicate, None | Some("ANTENNA1!=ANTENNA2"))
        && *selection
            == MsSelection {
                field: selection.field.clone(),
                scan: selection.scan.clone(),
                spw: selection.spw.clone(),
                msselect: selection.msselect.clone(),
                ..MsSelection::default()
            }
}

pub(crate) fn solve(
    path: &Path,
    request: &GainSolveRequest,
    mode: CalibrationOutputMode,
    control: SolveControl<'_>,
) -> Result<Option<GainSolveReport>, GainSolveError> {
    let is_msv4 = is_msv4_store(path);
    // Keep MSv2 scan solves on their existing iterator and grouping rules.
    if !is_msv4 && request.solve_interval == GainSolveInterval::Infinite {
        return Ok(None);
    }
    let opening = crate::timing::Phase::start("gain_observation_open");
    let result = with_calibration_observation(path, admit_msv2, |input| {
        drop(opening);
        control.check()?;
        let selection = if is_msv4 {
            GainObservationSelection::resolve_windows(&input, &request.selection, true)?
        } else if let Some(selection) =
            GainObservationSelection::resolve_for_store(&input, &request.selection, false)?
        {
            selection
        } else {
            return Ok(None);
        };
        let budget = input
            .available_bytes
            .saturating_sub(selection.retained_bytes());
        if let Some(what) = unrepresented_layout(
            input.observation.catalogue(),
            input.partitions,
            budget,
            &selection,
        )? {
            return if is_msv4 {
                Err(ObservationError::Unsupported { what }.into())
            } else {
                Ok(None)
            };
        }
        let gather = crate::timing::Phase::start("gain_observation_gather");
        let legacy_receptors = legacy_gain_receptors(request, mode)?;
        let mut solved = match read_solutions(
            &input,
            request,
            budget,
            legacy_receptors,
            &selection,
            control,
        ) {
            Err(GainSolveError::EmptySelection) if !is_msv4 && selection.has_any() => {
                return Ok(None);
            }
            result => result?,
        };
        solved.channel_selections = selection.channels;
        drop(gather);
        super::writer::write_gain_caltable_named_with_control(
            input.subtables,
            path.display().to_string(),
            request,
            &solved,
            mode,
            control,
        )
        .map(Some)
    });
    match result {
        Ok(outcome) => outcome,
        Err(ObservationError::Unsupported { .. } | ObservationError::InvalidStore { .. })
            if !is_msv4 =>
        {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn admit_msv2(ms: &MeasurementSet) -> Result<(), ObservationError> {
    // CASA probes jointly present spectral weights and sigmas per visibility
    // buffer. The observation weight policy is per partition.
    if ms.main_table().schema().is_some_and(|schema| {
        schema.contains_column("WEIGHT_SPECTRUM") && schema.contains_column("SIGMA_SPECTRUM")
    }) {
        return Err(ObservationError::Unsupported {
            what: "per-buffer spectral weights and sigmas in MSv2 gaincal",
        });
    }
    Ok(())
}

pub(crate) fn unrepresented_layout(
    catalogue: &Catalogue,
    partitions: &[CalibrationPartition<'_>],
    budget: usize,
    selection: &GainObservationSelection,
) -> Result<Option<&'static str>, ObservationError> {
    type SolveIdentity = (i32, u32, ObservationId, FieldId, ScanId);
    let mut owners = BTreeMap::<SolveIdentity, usize>::new();
    for (id, (partition, persisted)) in catalogue.partitions.iter().zip(partitions).enumerate() {
        if !selection.holds_partition(partition, persisted) {
            continue;
        }
        let Some(array) = persisted.array else {
            return Ok(Some(
                "multiple arrays in one calibration visibility partition",
            ));
        };
        if partition.scans.is_empty()
            || partition
                .scans
                .iter()
                .any(|id| catalogue.scans[id.0 as usize].number.is_none())
        {
            return Ok(Some(
                "a calibration partition without numeric scan identities",
            ));
        }
        if partition.data_group("base").is_none() {
            return Ok(Some(
                "a calibration partition without a base visibility data group",
            ));
        }
        let Some((fields, scans)) = persisted.base_fields.zip(persisted.scans) else {
            return Ok(Some(
                "a calibration data group without per-time field and scan identities",
            ));
        };
        for (&field, &scan) in fields.iter().zip(scans) {
            if !selection.fields.holds(field) || !selection.holds_scan(Some(scan)) {
                continue;
            }
            let identity = (
                array,
                persisted.data_description,
                partition.observation,
                field,
                scan,
            );
            if let Some(&owner) = owners.get(&identity) {
                if owner != id {
                    return Ok(Some(
                        "calibration solution groups spanning observation partitions",
                    ));
                }
                continue;
            }
            let required = btree_node_bytes::<SolveIdentity, usize>(owners.len() + 1);
            if required > budget {
                return Err(ObservationError::OverBudget {
                    what: "calibration partition group identities",
                    required,
                    budget,
                });
            }
            owners.insert(identity, id);
        }
    }
    Ok(None)
}

struct ObservationBins<'a, Finish> {
    control: SolveControl<'a>,
    options: SolveGroupOptions,
    groups: BTreeMap<GroupKey, ScanAccumulator>,
    width_s: Option<f64>,
    require_finite_weights: bool,
    autocorrelations_only: bool,
    selection: SelectedDataBuilder,
    flags: Vec<bool>,
    finish: Finish,
}

struct ScanAccumulator {
    origin: f64,
    bin: u64,
    interval: SolveAccumulator,
}

fn read_solutions(
    input: &CalibrationObservation<'_>,
    request: &GainSolveRequest,
    batch_bytes: usize,
    legacy_receptors: bool,
    selection: &GainObservationSelection,
    control: SolveControl<'_>,
) -> Result<SolvedGains, GainSolveError> {
    let mut refants = resolve_refants(input.subtables, &request.refant)?.into_iter();
    let preferred = refants.next().unwrap_or(-1);
    let available_antennas = all_antenna_ids(input.subtables)?;
    let mut legacy_refant_slots = LegacyRefantSlots::new();
    let mut rows = Vec::new();
    let mut stats = SolveStatsBuilder::new(
        request.gain_type.polarizations(),
        spectral_window_ids(input.subtables)?,
        &available_antennas,
    );
    let mut attempted_spws = BTreeSet::new();
    let options = SolveGroupOptions {
        input_rows: Default::default(),
        gain_type: request.gain_type,
        model_source: request.model_source,
        point_stokes: request.smodel,
        rotate_model: false,
        solve_interval: request.solve_interval,
        combine: request.combine,
        legacy_g_receptors: legacy_receptors,
        channelized: false,
        polynomial_bandpass: false,
        preaverage_max_span: preaverage_span(request.solve_interval, request.preaverage_seconds),
        robust_seed: false,
        correlation_dependent_flags: false,
    };
    let selection = read_groups(
        input,
        batch_bytes,
        options,
        false,
        selection,
        control,
        |mut group| -> Result<(), GainSolveError> {
            control.check()?;
            if group.attempted {
                attempted_spws.insert(group.spw_id);
            }
            record_legacy_refant_slots(&mut legacy_refant_slots, &group);
            group.finalize(request.solve_mode, false, false, control)?;
            if let Some(solved) = solve_group_with_stats(
                group,
                &available_antennas,
                request,
                preferred,
                false,
                &mut stats,
                control,
            )? {
                rows.extend(solved);
            }
            Ok(())
        },
    )?;

    control.check()?;
    if preferred >= 0 {
        let strict = matches!(
            request.refant,
            RefAntSelector::Expression { strict: true, .. }
        );
        let mut alternates = refants.collect::<Vec<_>>();
        if !strict {
            let last = alternates.last().copied().unwrap_or(preferred);
            let mut nearby = refant_distance_order(input.subtables, last)?;
            nearby.retain(|id| *id != preferred && !alternates.contains(id));
            alternates.extend(nearby);
        }
        apply_reference_antenna(
            &mut rows,
            preferred,
            &alternates,
            strict,
            &legacy_refant_slots,
        );
    }
    if selection.is_empty() {
        return Err(GainSolveError::EmptySelection);
    }
    finish_gain_amplitudes(&mut rows, request);
    tally_references(&rows, &mut stats);
    Ok(SolvedGains {
        selected_data: selection.finish(input.subtables)?,
        rows,
        refant_id: preferred,
        attempted_spw_ids: attempted_spws,
        channel_selections: BTreeMap::new(),
        solve_stats: stats.finish(),
    })
}

pub(crate) fn read_groups<Error: From<GainSolveError>>(
    input: &CalibrationObservation<'_>,
    batch_bytes: usize,
    options: SolveGroupOptions,
    require_finite_weights: bool,
    selection: &GainObservationSelection,
    control: SolveControl<'_>,
    finish: impl FnMut(SolveAccumulator) -> Result<(), Error>,
) -> Result<SelectedDataBuilder, Error> {
    read_groups_filtered(
        input,
        batch_bytes,
        options,
        require_finite_weights,
        false,
        selection,
        control,
        finish,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared observation bin reader parameterized by cross vs auto baseline selection"
)]
pub(crate) fn read_groups_filtered<Error: From<GainSolveError>>(
    input: &CalibrationObservation<'_>,
    batch_bytes: usize,
    options: SolveGroupOptions,
    require_finite_weights: bool,
    autocorrelations_only: bool,
    selection: &GainObservationSelection,
    control: SolveControl<'_>,
    finish: impl FnMut(SolveAccumulator) -> Result<(), Error>,
) -> Result<SelectedDataBuilder, Error> {
    // The group key already separates scans, fields, observations and
    // spectral windows. An infinite solution never subdivides that key.
    let width_s = match options.solve_interval {
        GainSolveInterval::Infinite => None,
        GainSolveInterval::Seconds(seconds) => Some(seconds),
        solve_interval => {
            return Err(GainSolveError::UnsupportedSolveInterval { solve_interval }.into());
        }
    };
    let mut state = ObservationBins {
        control,
        options,
        groups: BTreeMap::new(),
        width_s,
        require_finite_weights,
        autocorrelations_only,
        selection: SelectedDataBuilder::default(),
        flags: Vec::new(),
        finish,
    };
    for id in input.observation.catalogue().partition_ids() {
        if selection.holds_partition(
            input.observation.catalogue().partition(id),
            &input.partitions[id.0 as usize],
        ) {
            read_partition(input, id, batch_bytes, selection, &mut state)?;
        }
    }
    Ok(state.selection)
}

fn read_partition<Error: From<GainSolveError>>(
    input: &CalibrationObservation<'_>,
    id: PartitionId,
    budget: usize,
    selection: &GainObservationSelection,
    state: &mut ObservationBins<'_, impl FnMut(SolveAccumulator) -> Result<(), Error>>,
) -> Result<(), Error> {
    let partition = input.observation.catalogue().partition(id);
    let persisted = &input.partitions[id.0 as usize];
    let budget = selection
        .batch_budget(persisted, budget)
        .map_err(GainSolveError::from)?;
    let mut request = partition_access(input, id, budget, selection.fields.clone());
    if let Some(channels) = selection.channels.get(&(persisted.window as i32)) {
        let range = &channels.segments[0];
        request.channels = range.start as usize..range.end as usize + 1;
    }
    #[cfg(feature = "solve-test-hooks")]
    let request = if crate::solve_test_hooks::small_batches() {
        let mut request = request;
        let estimate = input
            .observation
            .estimate(&request)
            .map_err(GainSolveError::from)?;
        request.batch_bytes = request
            .batch_bytes
            .min(estimate.partitions[0].held_bytes_per_time());
        request
    } else {
        request
    };
    #[cfg(all(test, feature = "solve-test-hooks"))]
    crate::solve_test_hooks::observe(crate::solve_test_hooks::Checkpoint::ObservationReadStarted(
        id.0,
        budget,
        request.batch_bytes,
    ));
    let mut traversal = input
        .observation
        .bind_read(&request)
        .map_err(GainSolveError::from)?;
    let mut buffers = BatchBuffers::default();
    // The observation reader packs a selected range from channel zero.
    let channels: Vec<_> = (0..request.channels.len()).collect();
    let codes: Vec<_> = partition
        .correlations
        .iter()
        .map(|code| code.casacore_code())
        .collect();
    #[cfg(feature = "solve-test-hooks")]
    let mut batch_index = 0;
    loop {
        state.control.check()?;
        let Some(event) = traversal.next(&mut buffers).map_err(GainSolveError::from)? else {
            break;
        };

        match event {
            ReadEvent::GroupEnd(key) => state.finish_group(key)?,
            ReadEvent::Batch(batch) => {
                #[cfg(feature = "solve-test-hooks")]
                state.control.observe(
                    crate::solve_test_hooks::Checkpoint::ObservationBatchStarted(batch_index),
                );
                for fragment in batch.fragments {
                    state.control.check()?;
                    if !selection.holds_scan(fragment.key.scan) {
                        continue;
                    }
                    state.observe(
                        &batch,
                        fragment,
                        &channels,
                        &codes,
                        (
                            persisted.window as i32,
                            persisted.data_description as i32,
                            partition.observation.0 as i32,
                        ),
                    )?;
                    if fragment.position.closes() {
                        state.finish_group(fragment.key)?;
                    }
                }
                #[cfg(feature = "solve-test-hooks")]
                {
                    state.control.observe(
                        crate::solve_test_hooks::Checkpoint::ObservationBatchFinished(batch_index),
                    );
                    batch_index += 1;
                }
            }
        }
    }
    if !state.groups.is_empty() {
        return Err(GainSolveError::from(ObservationError::InvalidBatch {
            reason: "calibration scan ended without closing its groups".to_owned(),
        })
        .into());
    }
    #[cfg(all(test, feature = "solve-test-hooks"))]
    crate::solve_test_hooks::observe(
        crate::solve_test_hooks::Checkpoint::ObservationReadFinished(id.0, traversal.counters()),
    );
    Ok(())
}

fn partition_access(
    input: &CalibrationObservation<'_>,
    id: PartitionId,
    budget: usize,
    fields: FieldSelection,
) -> AccessRequest {
    let partition = input.observation.catalogue().partition(id);
    AccessRequest {
        partitions: vec![id],
        data_group: "base".to_owned(),
        roles: Roles {
            uvw: false,
            exposure: false,
            ..Roles::ALL
        },
        channels: 0..partition.frequencies_hz.len(),
        correlations: CorrelationRequest::ALL,
        times: TimeSelection::All,
        fields,
        weights: WeightRequest::InverseSigmaSquared {
            fallback: SigmaFallback::StoredWeights,
        },
        grouping: Grouping::PerScan {
            combine_fields: false,
        },
        // Leave room for the fragment's validity cube, which holds fewer
        // bytes than the visibility batch it is built from.
        batch_bytes: budget / 2,
    }
}

impl<Error: From<GainSolveError>, Finish: FnMut(SolveAccumulator) -> Result<(), Error>>
    ObservationBins<'_, Finish>
{
    fn observe(
        &mut self,
        batch: &VisibilityBatch<'_>,
        fragment: &casa_observation::GroupFragment,
        channels: &[usize],
        codes: &[i32],
        (spw, description, observation): (i32, i32, i32),
    ) -> Result<(), Error> {
        let values = batch.group.values.expect("the solve requests values");
        let weights = batch.group.weights.expect("the solve requests weights");
        let centroid = batch.timing.centroid.expect("the solve requests centroids");
        let visibility = batch
            .sample_window(fragment.samples.clone())
            .expect("a fragment is whole times");
        visibility
            .validity()
            .mask_into(&mut self.flags, visibility.shape());
        let cell = channels.len() * codes.len();
        let per_time = batch.samples_per_time();
        let zero = MjdHighPrec::new(0.0, 0.0);
        let control = self.control;
        let require_finite_weights = self.require_finite_weights;
        let autocorrelations_only = self.autocorrelations_only;
        let all_baselines = self.options.input_rows == super::grouping::SolveInputRows::Baselines;
        for start in fragment.samples.clone().step_by(per_time.max(1)) {
            let mut usable = batch
                .baselines
                .iter()
                .enumerate()
                .filter_map(|(offset, baseline)| {
                    let sample = start + offset;
                    let index = sample - fragment.samples.start;
                    if index.is_multiple_of(256)
                        && let Err(error) = control.check()
                    {
                        return Some(Err(error));
                    }
                    if !all_baselines && autocorrelations_only != baseline.is_auto() {
                        return None;
                    }
                    let weights = weights.slice_move(s![sample, .., ..]).reversed_axes();
                    let present = if require_finite_weights {
                        weights.iter().any(|weight| weight.is_finite())
                    } else {
                        weights.iter().any(|weight| !weight.is_nan())
                    };
                    present.then_some(Ok((index, sample, baseline, weights)))
                });
            // Empty or autocorrelation-only times do not start or advance
            // an interval. Bind its coordinates at the first usable sample.
            let Some(first) = usable.next().transpose()? else {
                continue;
            };
            let time_index = start / per_time;
            let field = batch.field[time_index].0 as i32;
            let scan = batch
                .scan
                .and_then(|scans| batch.catalogue.scans[scans[time_index].0 as usize].number)
                .ok_or(ObservationError::Unsupported {
                    what: "a solve sample without a numeric scan",
                })
                .map_err(GainSolveError::from)?;
            let time = batch.time.seconds_since(time_index, zero);
            let interval = advance_group(
                &mut self.groups,
                fragment.key,
                time,
                (field, spw, observation),
                self.width_s,
                &mut self.finish,
            )?;
            for sample in std::iter::once(Ok(first)).chain(usable) {
                let (index, sample, baseline, weights) = sample?;
                let antenna1 = baseline.antenna1.0 as i32;
                let antenna2 = baseline.antenna2.0 as i32;
                self.selection
                    .add([antenna1, antenna2], field, observation, scan, spw);
                let flags_from = index * cell;
                let flags = ArrayView2::from_shape(
                    (channels.len(), codes.len()),
                    &self.flags[flags_from..flags_from + cell],
                )
                .expect("one complete flag cell")
                .reversed_axes();
                interval.observe_samples(
                    &SolveSampleRow {
                        field_id: field,
                        data_desc_id: description,
                        antenna1,
                        antenna2,
                        time_seconds: time,
                        time_centroid_seconds: centroid.seconds_since(sample, zero),
                        interval_seconds: batch
                            .interval_s(sample)
                            .expect("the solve requests intervals"),
                        scan_number: scan,
                    },
                    &SolveSamples {
                        data: values.slice(s![sample, .., ..]).reversed_axes(),
                        flags,
                        weights,
                        model: None,
                        point_model: None,
                    },
                    codes,
                    channels,
                    &self.options,
                )?;
            }
        }
        Ok(())
    }

    fn finish_group(&mut self, key: GroupKey) -> Result<(), Error> {
        if let Some(group) = self.groups.remove(&key) {
            (self.finish)(group.interval)?;
        }
        Ok(())
    }
}

fn advance_group<'a, Error>(
    groups: &'a mut BTreeMap<GroupKey, ScanAccumulator>,
    key: GroupKey,
    time: f64,
    (field, spw, obs): (i32, i32, i32),
    width_s: Option<f64>,
    finish: &mut impl FnMut(SolveAccumulator) -> Result<(), Error>,
) -> Result<&'a mut SolveAccumulator, Error> {
    let group = groups.entry(key).or_insert_with(|| {
        let origin = time_bin_origin(time);
        ScanAccumulator {
            origin,
            bin: width_s.map_or(0, |width| time_bin(time, origin, width)),
            interval: SolveAccumulator::new(field, spw, obs),
        }
    });
    let bin = width_s.map_or(0, |width| time_bin(time, group.origin, width));
    if bin != group.bin {
        group.bin = bin;
        let previous =
            std::mem::replace(&mut group.interval, SolveAccumulator::new(field, spw, obs));
        finish(previous)?;
    }
    Ok(&mut group.interval)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::solve::GainSolveMode;

    pub(crate) fn trial_ms() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let archive =
            include_bytes!("../../../../casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(&archive[..]))
            .unpack(root.path())
            .unwrap();
        root
    }

    pub(crate) fn one_integration_bytes(input: &CalibrationObservation<'_>) -> usize {
        let unlimited = partition_access(
            input,
            PartitionId(0),
            input.available_bytes,
            FieldSelection::All,
        );
        let estimate = input.observation.estimate(&unlimited).unwrap();
        estimate.partitions[0].held_bytes_per_time() * 2
    }

    #[test]
    fn layout_checks_only_observed_field_scan_pairs_and_charges_their_index() {
        let root = trial_ms();
        with_calibration_observation(&root.path().join("ms_trial.ms"), admit_msv2, |input| {
            let mut catalogue = Catalogue::clone(input.observation.catalogue());
            catalogue.scans.push(casa_observation::ScanEntry {
                name: "2".to_owned(),
                number: Some(2),
                intents: vec![],
            });
            catalogue.fields.push(catalogue.fields[0].clone());
            catalogue.partitions[0].fields = vec![FieldId(0), FieldId(1)];
            catalogue.partitions[0].scans = vec![ScanId(0), ScanId(1)];
            catalogue.partitions.push(catalogue.partitions[0].clone());
            let fields = [FieldId(0), FieldId(1), FieldId(0)];
            let scans = [ScanId(0), ScanId(1), ScanId(0)];
            let disjoint_scans = [ScanId(1), ScanId(0), ScanId(1)];
            let partition = |scans| CalibrationPartition {
                window: 0,
                data_description: 0,
                array: Some(0),
                base_fields: Some(&fields),
                scans: Some(scans),
            };
            let disjoint = [partition(&scans), partition(&disjoint_scans)];
            let all = GainObservationSelection::default();
            assert_eq!(
                unrepresented_layout(&catalogue, &disjoint, 4096, &all).unwrap(),
                None
            );
            assert!(matches!(
                unrepresented_layout(&catalogue, &disjoint, 0, &all),
                Err(ObservationError::OverBudget {
                    what: "calibration partition group identities",
                    ..
                })
            ));
            let overlaps = [partition(&scans), partition(&scans)];
            assert_eq!(
                unrepresented_layout(&catalogue, &overlaps, 4096, &all).unwrap(),
                Some("calibration solution groups spanning observation partitions"),
            );
            let unobserved = GainObservationSelection {
                fields: FieldSelection::Only(vec![FieldId(1)]),
                scans: Some(vec![ScanId(0)]),
                ddids: None,
                channels: BTreeMap::new(),
            };
            assert_eq!(
                unrepresented_layout(&catalogue, &overlaps, 0, &unobserved).unwrap(),
                None
            );
        })
        .unwrap();
    }

    #[test]
    fn gaincal_keeps_time_bins_across_physical_batch_boundaries() {
        let root = trial_ms();
        let mut request = super::super::batch_trial::gain_request(root.path().join("unused.cal"));
        with_calibration_observation(&root.path().join("ms_trial.ms"), admit_msv2, |input| {
            let id = PartitionId(0);
            let one_time_limit = one_integration_bytes(&input);
            let split = partition_access(&input, id, one_time_limit, FieldSelection::All);
            let mut reads = input.observation.bind_read(&split).unwrap();
            let mut buffers = BatchBuffers::default();
            let mut fragments = 0;
            while let Some(event) = reads.next(&mut buffers).unwrap() {
                if let ReadEvent::Batch(data) = event {
                    assert_eq!(data.times(), 1);
                    fragments += data.fragments.len();
                }
            }
            assert!(fragments > 2);

            for mode in [
                GainSolveMode::AmplitudePhase,
                GainSolveMode::Phase,
                GainSolveMode::Amplitude,
            ] {
                request.solve_mode = mode;
                let all = GainObservationSelection::default();
                let whole = read_solutions(
                    &input,
                    &request,
                    input.available_bytes,
                    false,
                    &all,
                    Default::default(),
                )
                .unwrap();
                let fragmented = read_solutions(
                    &input,
                    &request,
                    one_time_limit,
                    false,
                    &all,
                    Default::default(),
                )
                .unwrap();
                assert_eq!(whole.selected_data, fragmented.selected_data, "{mode:?}");
                assert_eq!(whole.solve_stats, fragmented.solve_stats, "{mode:?}");
                assert_eq!(whole.rows.len(), 10, "{mode:?}");
                assert_eq!(whole.rows.len(), fragmented.rows.len(), "{mode:?}");
                for (whole, split) in whole.rows.iter().zip(&fragmented.rows) {
                    assert_eq!(whole.time_seconds, split.time_seconds, "{mode:?}");
                    assert_eq!(whole.antenna_id, split.antenna_id, "{mode:?}");
                    assert_eq!(whole.flags, split.flags, "{mode:?}");
                    assert_eq!(whole.gains, split.gains, "{mode:?}");
                }
            }
        })
        .unwrap();
    }
}
