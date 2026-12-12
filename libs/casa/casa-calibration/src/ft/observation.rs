// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary `setjy` / `ft` MSv4 selection and `model` data-group prediction.

use std::path::Path;

use casa_core::measures::MjdHighPrec;
use casa_core::{ArrayValue, Complex32};
use casa_ms::observation_io::{
    CalibrationObservation, OpenOptions, calibration_subtables, open_update,
    with_calibration_observation,
};
use casa_ms::{
    MeasurementSet, MsSelection, ResolvedMsSelection, ResolvedMsSelectionRow, VirtualModelEntry,
};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, Grouping, ObservationError, PartitionId,
    PatchValues, ReadEvent, Roles, TimeSelection, UpdateTarget, WeightRequest, WritableRole,
};
use ndarray::{Array3, ArrayD, IxDyn, ShapeBuilder, s};

use crate::solve::grouping::{SelectedSolveRow, VisibilityModels};
use crate::solve::observation_selection::GainObservationSelection;

type PreparedMsv4Models = (
    GainObservationSelection,
    Vec<(PartitionId, usize)>,
    std::collections::BTreeSet<usize>,
    usize,
    Vec<VirtualModelEntry>,
    Option<VisibilityModels>,
);

/// Predict `entries` on an MSv4 store and write them into the `model` data group.
pub fn write_model_scratch_msv4(
    path: &Path,
    selection: &MsSelection,
    surface: &'static str,
    incremental: bool,
    calibration_directions: bool,
    build_entries: impl FnOnce(
        &MeasurementSet,
        &ResolvedMsSelection,
    ) -> Result<Vec<VirtualModelEntry>, ObservationError>,
) -> Result<(), ObservationError> {
    let (resolved, partition_counts, covered_rows, batch_bytes, entries, models) =
        with_calibration_observation(
            path,
            |_| Ok(()),
            |input| {
                prepare_msv4_models(
                    &input,
                    selection,
                    surface,
                    calibration_directions,
                    build_entries,
                )
            },
        )??;

    if entries.is_empty() || covered_rows.is_empty() {
        return Ok(());
    }
    let models = models.expect("models built when entries are non-empty");
    apply_msv4_model_updates(
        path,
        &resolved,
        &partition_counts,
        &covered_rows,
        batch_bytes,
        &models,
        incremental,
    )
}

fn prepare_msv4_models(
    input: &CalibrationObservation<'_>,
    selection: &MsSelection,
    surface: &'static str,
    calibration_directions: bool,
    build_entries: impl FnOnce(
        &MeasurementSet,
        &ResolvedMsSelection,
    ) -> Result<Vec<VirtualModelEntry>, ObservationError>,
) -> Result<PreparedMsv4Models, ObservationError> {
    let resolved =
        GainObservationSelection::resolve_msv4_field_scan_spw(input, selection, surface)?;
    let catalogue = input.observation.catalogue();
    let selected_partitions: Vec<PartitionId> = catalogue
        .partition_ids()
        .into_iter()
        .filter(|&id| {
            resolved.holds_partition(catalogue.partition(id), &input.partitions[id.0 as usize])
        })
        .collect();
    let batch_bytes = (input.available_bytes / 2).max(1);
    let mut selected = ResolvedMsSelection {
        request: selection.clone(),
        selected_rows: Vec::new(),
        row_blocks: Vec::new(),
        channel_selections: std::collections::BTreeMap::new(),
        correlation_types: Vec::new(),
        taql_predicate: String::new(),
        requested_bytes_per_row: 0,
    };
    let mut solve_rows = Vec::new();
    let partition_counts = collect_selected_model_rows(
        input,
        &resolved,
        &selected_partitions,
        &mut selected,
        &mut solve_rows,
    )?;
    if selected.selected_rows.is_empty() {
        return Ok((
            resolved,
            partition_counts,
            std::collections::BTreeSet::new(),
            batch_bytes,
            Vec::new(),
            None,
        ));
    }
    let mut entries = build_entries(input.subtables, &selected)?;
    if entries.is_empty() {
        return Ok((
            resolved,
            partition_counts,
            std::collections::BTreeSet::new(),
            batch_bytes,
            entries,
            None,
        ));
    }
    expand_entry_wildcards(&mut entries, &solve_rows);
    let covered_rows: Vec<SelectedSolveRow> = solve_rows
        .into_iter()
        .filter(|row| row_covered_by_entries(&entries, row))
        .collect();
    if covered_rows.is_empty() {
        return Ok((
            resolved,
            partition_counts,
            std::collections::BTreeSet::new(),
            batch_bytes,
            Vec::new(),
            None,
        ));
    }
    let covered_indices: std::collections::BTreeSet<usize> =
        covered_rows.iter().map(|row| row.row_index).collect();
    let mut models =
        VisibilityModels::from_selected_entries(input.subtables, covered_rows, &entries).map_err(
            |err| ObservationError::InvalidRequest {
                reason: err.to_string(),
            },
        )?;
    if calibration_directions {
        models = models
            .with_calibration_field_directions(input.subtables)
            .map_err(|err| ObservationError::InvalidRequest {
                reason: err.to_string(),
            })?;
    }
    Ok((
        resolved,
        partition_counts,
        covered_indices,
        batch_bytes,
        entries,
        Some(models),
    ))
}

fn row_covered_by_entries(entries: &[VirtualModelEntry], row: &SelectedSolveRow) -> bool {
    let combo = [row.field_id, row.data_spw_id, row.scan_number, 0];
    entries
        .iter()
        .any(|entry| entry.index_combination.contains(&combo))
}

fn collect_selected_model_rows(
    input: &CalibrationObservation<'_>,
    resolved: &GainObservationSelection,
    selected_partitions: &[PartitionId],
    selected: &mut ResolvedMsSelection,
    solve_rows: &mut Vec<SelectedSolveRow>,
) -> Result<Vec<(PartitionId, usize)>, ObservationError> {
    let catalogue = input.observation.catalogue();
    let ddid_table =
        input
            .subtables
            .data_description()
            .map_err(|err| ObservationError::InvalidRequest {
                reason: err.to_string(),
            })?;
    let zero = MjdHighPrec::new(0.0, 0.0);
    let mut partition_counts = Vec::with_capacity(selected_partitions.len());
    for &id in selected_partitions {
        let before = selected.selected_rows.len();
        let partition = catalogue.partition(id);
        let persisted = &input.partitions[id.0 as usize];
        let pol_id = ddid_table
            .polarization_id(persisted.data_description as usize)
            .map_err(|err| ObservationError::InvalidRequest {
                reason: err.to_string(),
            })?;
        let req = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_owned(),
            roles: Roles {
                values: false,
                flags: false,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: true,
                exposure: false,
                scan: true,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: resolved.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes: input.available_bytes,
        };
        let mut trav = input.observation.bind_read(&req)?;
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs)? {
            let weights = batch.group.weights.expect("weights requested");
            let per_time = batch.samples_per_time().max(1);
            for time_index in 0..batch.times() {
                let scan_id = batch.scan.map(|scans| scans[time_index]);
                if !resolved.holds_scan(scan_id) {
                    continue;
                }
                let field_id = batch.field[time_index].0 as i32;
                let time_mjd = batch.time.seconds_since(time_index, zero);
                let scan_number = scan_id
                    .and_then(|scan| batch.catalogue.scans[scan.0 as usize].number)
                    .unwrap_or(-1);
                for (baseline_offset, baseline) in batch.baselines.iter().enumerate() {
                    let sample = time_index * per_time + baseline_offset;
                    if !weights
                        .slice(s![sample, .., ..])
                        .iter()
                        .any(|w| w.is_finite())
                    {
                        continue;
                    }
                    let row_index = selected.selected_rows.len();
                    selected.selected_rows.push(ResolvedMsSelectionRow {
                        row_index,
                        field_id,
                        data_desc_id: persisted.data_description as i32,
                        spectral_window_id: persisted.window as i32,
                        polarization_id: pol_id,
                        antenna1_id: baseline.antenna1.0 as i32,
                        antenna2_id: baseline.antenna2.0 as i32,
                        flag_row: false,
                        time_mjd_seconds: time_mjd,
                    });
                    solve_rows.push(SelectedSolveRow {
                        row_index,
                        array_id: persisted.array.unwrap_or(0),
                        field_id,
                        observation_id: partition.observation.0 as i32,
                        data_desc_id: persisted.data_description as i32,
                        data_spw_id: persisted.window as i32,
                        channel_selection: None,
                        antenna1: baseline.antenna1.0 as i32,
                        antenna2: baseline.antenna2.0 as i32,
                        time_seconds: time_mjd,
                        time_centroid_seconds: time_mjd,
                        interval_seconds: batch
                            .timing
                            .interval_s
                            .map_or(0.0, |intervals| intervals.get(sample, per_time)),
                        scan_number,
                        flag_row: false,
                    });
                }
            }
        }
        partition_counts.push((id, selected.selected_rows.len() - before));
    }
    Ok(partition_counts)
}

fn expand_entry_wildcards(entries: &mut [VirtualModelEntry], rows: &[SelectedSolveRow]) {
    let distinct: std::collections::BTreeSet<[i32; 4]> = rows
        .iter()
        .map(|row| [row.field_id, row.data_spw_id, row.scan_number, 0])
        .collect();
    for entry in entries {
        if !entry
            .index_combination
            .iter()
            .any(|combo| combo.iter().any(|&v| v < 0))
        {
            continue;
        }
        let mut expanded = Vec::new();
        for &combo in &entry.index_combination {
            for &candidate in &distinct {
                if (combo[0] < 0 || combo[0] == candidate[0])
                    && (combo[1] < 0 || combo[1] == candidate[1])
                    && (combo[2] < 0 || combo[2] == candidate[2])
                    && (combo[3] < 0 || combo[3] == candidate[3])
                    && !expanded.contains(&candidate)
                {
                    expanded.push(candidate);
                }
            }
        }
        entry.index_combination = expanded;
    }
}

fn apply_msv4_model_updates(
    path: &Path,
    resolved: &GainObservationSelection,
    partition_counts: &[(PartitionId, usize)],
    covered_rows: &std::collections::BTreeSet<usize>,
    batch_bytes: usize,
    models: &VisibilityModels,
    incremental: bool,
) -> Result<(), ObservationError> {
    let subtables = calibration_subtables(path)?;
    let targets = [UpdateTarget {
        create: true,
        ..UpdateTarget::new("model", WritableRole::Visibilities)
    }];
    let session = open_update(path, &OpenOptions::default(), &targets)?;
    let obs = session.observation();
    let catalogue = obs.catalogue();
    let mut row_cursor = 0usize;
    for &(id, row_count) in partition_counts {
        let part_end = row_cursor + row_count;
        if covered_rows.range(row_cursor..part_end).next().is_none() {
            row_cursor = part_end;
            continue;
        }
        let partition = catalogue.partition(id);
        let corr_codes: Vec<i32> = partition
            .correlations
            .iter()
            .map(|c| c.casacore_code())
            .collect();
        let req = AccessRequest {
            partitions: vec![id],
            data_group: if incremental { "model" } else { "base" }.to_owned(),
            roles: Roles {
                values: incremental,
                flags: true,
                weights: true,
                uvw: true,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: true,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: resolved.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes,
        };
        let mut trav = obs.bind_read(&req)?;
        let mut updater = session.updater(&req, &[0])?;
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs)? {
            let shape = batch.shape();
            let [_, n_chan, n_corr] = shape;
            let flags = batch.group.flags.expect("flags requested");
            let weights = batch.group.weights.expect("weights requested");
            let uvw = batch.group.uvw.expect("uvw requested");
            let existing = batch.group.values;
            let mut out = Array3::<Complex32>::zeros(shape);
            let mut written = Array3::<bool>::from_elem(shape, false);
            let per_time = batch.samples_per_time().max(1);
            let mut any_written = false;
            for time_index in 0..batch.times() {
                if !resolved.holds_scan(batch.scan.map(|scans| scans[time_index])) {
                    continue;
                }
                for baseline_offset in 0..batch.baselines.len() {
                    let sample = time_index * per_time + baseline_offset;
                    if !weights
                        .slice(s![sample, .., ..])
                        .iter()
                        .any(|w| w.is_finite())
                    {
                        continue;
                    }
                    let row_index = row_cursor;
                    row_cursor += 1;
                    if !covered_rows.contains(&row_index) {
                        continue;
                    }
                    let flags_f = transpose_flags_to_fortran(flags.slice(s![sample, .., ..]));
                    let previous = existing
                        .map(|vals| transpose_vis_to_fortran(vals.slice(s![sample, .., ..])));
                    let uvw_metres = uvw.metres();
                    let coord = [
                        uvw_metres[[sample, 0]],
                        uvw_metres[[sample, 1]],
                        uvw_metres[[sample, 2]],
                    ];
                    let uvw_val = ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), coord.to_vec())
                            .expect("3-element UVW vector"),
                    );
                    let sampled = models
                        .predict_scratch(
                            &subtables,
                            row_index,
                            &corr_codes,
                            &flags_f,
                            previous,
                            Some(&uvw_val),
                        )
                        .map_err(|err| ObservationError::InvalidRequest {
                            reason: err.to_string(),
                        })?
                        .ok_or_else(|| ObservationError::InvalidRequest {
                            reason: "the selected row is absent from the prediction".into(),
                        })?;
                    any_written = true;
                    for chan in 0..n_chan {
                        for corr in 0..n_corr {
                            out[[sample, chan, corr]] = sampled[[corr, chan]];
                            written[[sample, chan, corr]] = true;
                        }
                    }
                }
            }
            if any_written {
                let patch = [PatchValues::Visibilities {
                    values: out.view(),
                    written: Some(written.view()),
                }];
                updater.write(&batch, &patch)?;
            }
        }
        updater.finish()?;
    }
    Ok(())
}

fn transpose_flags_to_fortran(src: ndarray::ArrayView2<'_, bool>) -> ArrayD<bool> {
    let (n_chan, n_corr) = src.dim();
    let mut out = Vec::with_capacity(n_chan * n_corr);
    for chan in 0..n_chan {
        for corr in 0..n_corr {
            out.push(src[[chan, corr]]);
        }
    }
    ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), out).expect("valid flag array")
}

fn transpose_vis_to_fortran(src: ndarray::ArrayView2<'_, Complex32>) -> ArrayD<Complex32> {
    let (n_chan, n_corr) = src.dim();
    let mut out = Vec::with_capacity(n_chan * n_corr);
    for chan in 0..n_chan {
        for corr in 0..n_corr {
            out.push(src[[chan, corr]]);
        }
    }
    ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), out).expect("valid visibility array")
}

/// Predict an MSv4 scratch model with the component-list policy shared by
/// the ft task and the legacy imager.
pub fn write_component_scratch_msv4(
    path: &Path,
    selection: &MsSelection,
    component: Option<&Path>,
    incremental: bool,
) -> Result<(), ObservationError> {
    write_model_scratch_msv4(
        path,
        selection,
        "MSv4 ft only supports field, scan, and whole-window spw selection",
        incremental,
        true,
        |subtables, selected| {
            if component.is_none() || incremental {
                return Ok(Vec::new());
            }
            let list =
                casa_components::ComponentList::read_table(component.expect("checked component"))
                    .map_err(|error| casa_observation::ObservationError::InvalidRequest {
                    reason: error.to_string(),
                })?;
            let container = list.to_record().map_err(|error| {
                casa_observation::ObservationError::InvalidRequest {
                    reason: error.to_string(),
                }
            })?;
            let entry = super::model_entry(
                subtables,
                selected,
                casa_ms::VirtualModelKind::ComponentList,
                container,
            )
            .map_err(|error| casa_observation::ObservationError::InvalidRequest {
                reason: error.to_string(),
            })?;
            Ok(vec![entry])
        },
    )
}
