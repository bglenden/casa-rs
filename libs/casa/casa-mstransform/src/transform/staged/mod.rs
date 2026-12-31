// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

mod batches;
mod fast_arrays;
mod fast_baseline;
mod fast_hanning;
mod metadata;
mod noise;
mod publication;
mod row_order;
mod selection;
mod strip_reader;
use metadata::{MetadataInput, MetadataMaps, rewrite_metadata};
use publication::{OutputRows, OutputSpectra, OutputWrite, publish_transform};
use row_order::{RowOrderInput, order_rows};
use selection::{
    PreparedSpectraProjection, PreparedSpectralInput, SelectedInput, SelectedSpectra,
    SpectraProjectionInput, filter_selected_rows, prepare_spectra_projection,
    prepare_spectral_input, row_selection_error, select_input, select_spectra,
};

#[derive(Clone, Copy)]
struct TransformMode {
    order: selection_metadata::MainRowOrder,
    legacy_grid: Option<LegacySpectralGrid>,
    legacy: bool,
    splitting: bool,
    convolving: bool,
    hanning: bool,
}

fn resolve_mode(
    options: &MsTransformTaskOptions,
    operation: Option<&SpectralOperation<'_>>,
) -> TransformMode {
    let order = match operation.map(|op| &op.kernel) {
        Some(SpectrumOperator::Convolution(_)) => selection_metadata::MainRowOrder::SingleDish,
        Some(SpectrumOperator::Baseline(kernel)) if kernel.atmospheric_order() => {
            selection_metadata::MainRowOrder::Atmosphere
        }
        Some(SpectrumOperator::Baseline(_)) => selection_metadata::MainRowOrder::Baseline,
        None => selection_metadata::MainRowOrder::Transform,
    };
    let legacy_time = match options.legacy_tool {
        Some(LegacyMsTool::Partition(time) | LegacyMsTool::Split(time)) => Some(time),
        _ => None,
    };
    let legacy_grid = match options.legacy_tool {
        Some(LegacyMsTool::Regrid(grid)) => Some(grid),
        _ => None,
    };
    let legacy = legacy_time.is_some();
    let splitting = matches!(options.legacy_tool, Some(LegacyMsTool::Split(_)));
    let convolving = matches!(order, selection_metadata::MainRowOrder::SingleDish);
    let hanning = options.hanning && operation.is_none();
    TransformMode {
        order,
        legacy_grid,
        legacy,
        splitting,
        convolving,
        hanning,
    }
}

struct SelectedTransform {
    input: MeasurementSet,
    budget: MsSelectionIoBudget,
    spw_selection: SpwSelection,
    visibility: VisibilityColumns,
    selection: TransformSelection,
    spectral: SelectedSpectra,
    selected_rows: Vec<usize>,
    selected_ddids: Vec<i32>,
}

fn select_transform_inputs(
    request: &MsTransformRequest,
    grammar: RowGrammar,
    options: &MsTransformTaskOptions,
    partition: Option<TransformSelection>,
    has_operation: bool,
    legacy_grid: Option<LegacySpectralGrid>,
    started_at: Instant,
) -> Result<SelectedTransform, MsTransformError> {
    let mut selected = select_input(
        request,
        grammar,
        options,
        partition,
        has_operation,
        started_at,
    )?;
    options.check_cancelled()?;
    let stage_started_at = Instant::now();
    let spectral = select_spectra(request, grammar, options, &selected, legacy_grid)?;
    let (selected_rows, selected_ddids) = filter_selected_rows(
        request,
        options,
        &mut selected,
        &spectral,
        started_at,
        stage_started_at,
    )?;
    let SelectedInput {
        input,
        budget,
        spw_selection,
        visibility,
        selection,
    } = selected;
    Ok(SelectedTransform {
        input,
        budget,
        spw_selection,
        visibility,
        selection,
        spectral,
        selected_rows,
        selected_ddids,
    })
}

struct OrderRowsInput<'a, 'o> {
    request: &'a MsTransformRequest,
    options: &'o MsTransformTaskOptions,
    input: &'a MeasurementSet,
    rows: Vec<ResolvedMsSelectionRow>,
    selected_rows: Vec<usize>,
    selected_ddids: Vec<i32>,
    channel_selection: &'a BTreeMap<i32, TransformChannelSelection>,
    channel_bins: &'a BTreeMap<i32, Vec<Vec<usize>>>,
    ddid_to_spw: &'a BTreeMap<i32, i32>,
    combined_grid: Option<&'a combine::Grid>,
    correlations: Option<&'a CorrelationSelection>,
    input_view: Option<&'a dyn PreparedTransformInputView>,
    budget: MsSelectionIoBudget,
    mode: TransformMode,
    legacy_direct_band: bool,
    started_at: Instant,
}

struct OrderedTransform<'a> {
    time_groups: Option<Vec<time_average::TimeGroup>>,
    selected_rows: Vec<usize>,
    selected_ddids: Vec<i32>,
    starts_visibility_buffer: Vec<bool>,
    spectral_rows: Option<Vec<baseline::SpectrumRow>>,
    metadata_work: TimeWork<'a>,
    averaging_time: bool,
    time_work: TimeWork<'a>,
    legacy_channel_averaging: bool,
    combination: Option<Vec<combine::Group>>,
    representative_rows: Vec<usize>,
    representative_ddids: Vec<i32>,
    polarization: Option<PolarizationProjection>,
    selected_field_ids_for_metadata: Vec<i32>,
}

fn order_transform_rows<'a, 'o>(
    input: OrderRowsInput<'a, 'o>,
    operation: &mut Option<SpectralOperation<'_>>,
) -> Result<OrderedTransform<'o>, MsTransformError> {
    let OrderRowsInput {
        request,
        options,
        input,
        rows,
        selected_rows,
        selected_ddids,
        channel_selection,
        channel_bins,
        ddid_to_spw,
        combined_grid,
        correlations,
        input_view,
        budget,
        mode,
        legacy_direct_band,
        started_at,
    } = input;
    let stage_started_at = Instant::now();
    let (time_groups, ordered) = order_rows(
        request,
        options,
        RowOrderInput {
            input,
            rows,
            rows_by_index: selected_rows,
            descriptions: selected_ddids,
            ddid_to_spw,
            channel_bins,
            channel_selection,
            correlations,
            budget,
            order: mode.order,
            legacy_direct_band,
        },
        operation,
    )?;
    let selection_metadata::OrderedMainRows {
        rows: selected_rows,
        descriptions: selected_ddids,
        starts_visibility_buffer,
        ..
    } = ordered;
    let selection_error = |error| row_selection_error(request, error);
    let hands = match &*operation {
        Some(SpectralOperation {
            kernel: SpectrumOperator::Baseline(kernel),
            ..
        }) if kernel.reads_parallel_hands() => {
            correlation_metadata::parallel_hands(input, correlations, &selected_ddids)
                .map_err(|source| selection_error(MsSelectionError::Domain(source)))?
        }
        _ => BTreeMap::new(),
    };
    let spectral_rows = matches!(
        mode.order,
        selection_metadata::MainRowOrder::Baseline | selection_metadata::MainRowOrder::Atmosphere
    )
    .then(|| {
        baseline::spectrum_rows(
            input.main_table(),
            request,
            &selected_rows,
            selected_ddids
                .iter()
                .map(|id| (ddid_to_spw[id], hands.get(id).copied())),
        )
    })
    .transpose()?;
    let metadata_work = TimeWork(options.cancel.as_ref());
    let averaging_time = time_groups.is_some();
    let time_work = TimeWork(options.cancel.as_ref().filter(|_| averaging_time));
    let legacy_channel_averaging = mode.splitting
        && !averaging_time
        && channel_bins
            .values()
            .any(|bins| !bins_are_single_channel(bins));
    let combination = combined_grid
        .map(|grid| {
            let times = time_groups
                .as_deref()
                .map(|groups| {
                    combine::projected_times(
                        input,
                        groups,
                        channel_selection,
                        ddid_to_spw,
                        correlations,
                        input_view,
                        time_work,
                    )
                })
                .transpose()?;
            combine::group_rows(
                input,
                &selected_rows,
                &selected_ddids,
                ddid_to_spw,
                &grid.windows,
                times.as_deref().zip(time_groups.as_deref()),
                metadata_work,
            )
        })
        .transpose()?;
    let (representative_rows, representative_ddids) = if let Some(groups) = &combination {
        (
            groups
                .iter()
                .map(|group| selected_rows[group.representative])
                .collect::<Vec<_>>(),
            groups
                .iter()
                .map(|group| selected_ddids[group.representative])
                .collect::<Vec<_>>(),
        )
    } else {
        (Vec::new(), Vec::new())
    };
    let output_input_rows = if combination.is_some() {
        representative_rows.as_slice()
    } else {
        selected_rows.as_slice()
    };
    let polarization = options
        .single_dish_polarization
        .filter(|_| !averaging_time)
        .map(|mode| PolarizationProjection::resolve(input, correlations, &selected_ddids, mode))
        .transpose()
        .map_err(|source| selection_error(MsSelectionError::Domain(source)))?
        .flatten();
    let selected_field_ids_for_metadata = selected_field_ids_for_rows(
        input.main_table(),
        output_input_rows,
        &request.output_ms,
        metadata_work,
    )?;
    maybe_log_transform_progress(
        "sort_selected_rows",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    options.check_cancelled()?;
    Ok(OrderedTransform {
        time_groups,
        selected_rows,
        selected_ddids,
        starts_visibility_buffer,
        spectral_rows,
        metadata_work,
        averaging_time,
        time_work,
        legacy_channel_averaging,
        combination,
        representative_rows,
        representative_ddids,
        polarization,
        selected_field_ids_for_metadata,
    })
}

struct OutputPreparation<'a, 'op> {
    request: &'a MsTransformRequest,
    grammar: RowGrammar,
    options: &'a MsTransformTaskOptions,
    input: &'a MeasurementSet,
    visibility: &'a VisibilityColumns,
    operation: Option<&'a SpectralOperation<'op>>,
    first_selected_row: usize,
    mode: TransformMode,
    has_combination: bool,
    task_average: bool,
    averaging_time: bool,
    polarization: Option<&'a PolarizationProjection>,
    continuum: Option<&'a ContinuumFit>,
    regrid: Option<&'a regrid::Plan>,
    metadata_template: Option<&'a Path>,
    selected_rows: &'a [usize],
    output_input_rows: &'a [usize],
    ddid_to_spw: &'a BTreeMap<i32, i32>,
    channel_selection: &'a BTreeMap<i32, TransformChannelSelection>,
    channel_bins: &'a BTreeMap<i32, Vec<Vec<usize>>>,
    spw_selection: &'a SpwSelection,
    retained_combination: Option<(SpwSelection, BTreeMap<i32, TransformChannelSelection>)>,
    combined_grid: Option<&'a combine::Grid>,
    correlations: Option<&'a CorrelationSelection>,
    field: Option<&'a str>,
    antenna_ids: Option<&'a [i32]>,
    time_selection: Option<&'a TimeSelection>,
    started_at: Instant,
}

struct PreparedOutput {
    spectra: SpectrumProjection,
    float_convolution: bool,
    read_spectral_weights: bool,
    writes_rows: bool,
    partitions: Option<regrid::Partitions>,
    copies_per_row: usize,
    selected_output_rows: usize,
    output_rows: usize,
    output_main: Table,
    compact_metadata: CompactSpectralMetadata,
    ddi_offset: i32,
    field_id_map: Option<BTreeMap<i32, i32>>,
    row_id_maps: selection_metadata::RowIdMaps,
}

fn prepare_output(input: OutputPreparation<'_, '_>) -> Result<PreparedOutput, MsTransformError> {
    let OutputPreparation {
        request,
        grammar,
        options,
        input,
        visibility,
        operation,
        first_selected_row,
        mode,
        has_combination,
        task_average,
        averaging_time,
        polarization,
        continuum,
        regrid,
        metadata_template,
        selected_rows,
        output_input_rows,
        ddid_to_spw,
        channel_selection,
        channel_bins,
        spw_selection,
        retained_combination,
        combined_grid,
        correlations,
        field,
        antenna_ids,
        time_selection,
        started_at,
    } = input;
    let legacy = mode.legacy;
    let legacy_grid = mode.legacy_grid;
    let splitting = mode.splitting;
    let stage_started_at = Instant::now();
    let PreparedSpectraProjection {
        spectra,
        float_convolution,
        read_spectral_weights,
        writes_rows,
    } = prepare_spectra_projection(SpectraProjectionInput {
        input,
        request,
        grammar,
        options,
        visibility,
        operation,
        first_selected_row,
        legacy,
        has_legacy_grid: legacy_grid.is_some(),
        convolving: mode.convolving,
        task_average,
        averaging_time,
        hanning: mode.hanning,
        has_polarization: polarization.is_some(),
        has_continuum: continuum.is_some(),
        has_combination,
        has_regrid: regrid.is_some(),
    })?;
    let partitions = regrid.and_then(regrid::Plan::split).cloned();
    let copies_per_row = partitions.as_ref().map_or(1, regrid::Partitions::count);
    let selected_output_rows = if writes_rows {
        output_input_rows.len()
    } else {
        0
    };
    let output_rows = selected_output_rows
        .checked_mul(copies_per_row)
        .ok_or_else(|| MsTransformError::Spectrum("Too many partitioned output rows.".into()))?;
    prepare_output_root(&request.output_ms)?;
    let metadata_path = metadata_template.unwrap_or(&request.input_ms);
    let mut output_main = materialize_empty_main_table(
        metadata_path,
        output_rows,
        &request.output_ms,
        visibility,
        grammar,
        &spectra,
        legacy,
    )?;
    maybe_log_transform_progress(
        "materialize_selected_main",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    options.check_cancelled()?;
    let stage_started_at = Instant::now();
    copy_subtables(
        input,
        metadata_path,
        &request.output_ms,
        &mut output_main,
        legacy,
    )?;
    if grammar == RowGrammar::Transform
        && (task_average || !matches!(request.spw.as_str(), "" | "*"))
        && !legacy
    {
        flag_commands::rewrite(
            input,
            &request.output_ms,
            &request.spw,
            channel_selection,
            normalized_width(request.width),
            options.flag_command_widths.as_deref(),
            options.channel_widths.as_deref(),
        )?;
    }
    maybe_log_transform_progress(
        "copy_subtables",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    let stage_started_at = Instant::now();
    let reindex = !options.preserve_ids && operation.is_none_or(|operation| operation.reindex);
    let MetadataMaps {
        compact_metadata,
        ddi_offset,
        field_id_map,
        row_id_maps,
    } = rewrite_metadata(
        input,
        request,
        &mut output_main,
        options.ddi_start,
        MetadataInput {
            channel_bins,
            ddid_to_spw,
            spw_selection,
            retained_combination,
            combined_grid,
            correlations,
            polarization,
            field,
            antenna_ids,
            time_selection,
            split_rows: splitting.then_some(selected_rows),
            grammar,
            reindex,
            copies_per_row,
            has_legacy_grid: legacy_grid.is_some(),
        },
    )?;
    maybe_log_transform_progress(
        "compact_spectral_subtables",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    Ok(PreparedOutput {
        spectra,
        float_convolution,
        read_spectral_weights,
        writes_rows,
        partitions,
        copies_per_row,
        selected_output_rows,
        output_rows,
        output_main,
        compact_metadata,
        ddi_offset,
        field_id_map,
        row_id_maps,
    })
}

struct WritePreparation<'a, 'op> {
    request: &'a MsTransformRequest,
    options: &'a MsTransformTaskOptions,
    grammar: RowGrammar,
    input: &'a MeasurementSet,
    visibility: &'a VisibilityColumns,
    spectra: &'a SpectrumProjection,
    continuum: Option<&'a ContinuumFit>,
    correlations: Option<&'a CorrelationSelection>,
    polarization: Option<&'a PolarizationProjection>,
    operation: Option<&'a SpectralOperation<'op>>,
    view_factory: Option<&'a dyn TransformInputView>,
    has_input_view: bool,
    output_input_rows: &'a [usize],
    output_input_ddids: &'a [i32],
    selected_rows: &'a [usize],
    selected_ddids: &'a [i32],
    time_groups: Option<&'a [time_average::TimeGroup]>,
    combination: Option<&'a [combine::Group]>,
    combined_grid: Option<&'a combine::Grid>,
    output_main: &'a Table,
    output_rows: usize,
    selected_output_rows: usize,
    copies_per_row: usize,
    regrid: Option<&'a regrid::Plan>,
    ddid_to_spw: &'a BTreeMap<i32, i32>,
    channel_bins: &'a BTreeMap<i32, Vec<Vec<usize>>>,
    channel_selection: &'a BTreeMap<i32, TransformChannelSelection>,
    widths: &'a BTreeMap<i32, usize>,
    spw_selection: &'a SpwSelection,
    tile_window: Option<i32>,
    metadata_work: TimeWork<'a>,
    writes_rows: bool,
    averaging_time: bool,
    mode: TransformMode,
    legacy_direct_band: bool,
    legacy_channel_averaging: bool,
    task_average: bool,
    float_convolution: bool,
    read_spectral_weights: bool,
    row_id_maps: &'a selection_metadata::RowIdMaps,
    started_at: Instant,
}

struct PreparedWrite {
    write_session: MeasurementSetWriteSession<'static>,
    fast_arrays: Option<fast_arrays::FastArrayPath>,
    output_column_overrides: ColumnOverrides,
    batch_rows: usize,
    input_batch_rows: usize,
}

fn prepare_write(input: WritePreparation<'_, '_>) -> Result<PreparedWrite, MsTransformError> {
    let WritePreparation {
        request,
        options,
        grammar,
        input,
        visibility,
        spectra,
        continuum,
        correlations,
        polarization,
        operation,
        view_factory,
        has_input_view,
        output_input_rows,
        output_input_ddids,
        selected_rows,
        selected_ddids,
        time_groups,
        combination,
        combined_grid,
        output_main,
        output_rows,
        selected_output_rows,
        copies_per_row,
        regrid,
        ddid_to_spw,
        channel_bins,
        channel_selection,
        widths,
        spw_selection,
        tile_window,
        metadata_work,
        writes_rows,
        averaging_time,
        mode,
        legacy_direct_band,
        legacy_channel_averaging,
        task_average,
        float_convolution,
        read_spectral_weights,
        row_id_maps,
        started_at,
    } = input;
    let legacy = mode.legacy;
    let legacy_grid = mode.legacy_grid;
    let split = mode.splitting;
    let regrid_options = options.regrid.as_ref();
    let write_resources = MeasurementSetWriteResources::from_system_memory(2).map_err(|error| {
        MsTransformError::WriteMeasurementSet {
            path: request.output_ms.display().to_string(),
            reason: error.to_string(),
        }
    })?;
    let mut tile = options
        .tiling
        .map(|tiling| {
            output_layout::resolve_tiling(
                input,
                tiling,
                (spw_selection, tile_window),
                (
                    channel_selection,
                    (combined_grid.is_none() && regrid_options.is_none()).then_some(widths),
                ),
                (selected_ddids, ddid_to_spw, correlations),
            )
        })
        .transpose()?;
    if tile.is_none() && legacy {
        tile = Some(output_layout::partition_tiling(
            input,
            visibility,
            channel_selection,
            selected_ddids,
        )?);
    }
    let (write_plan, input_batches) = transform_array_write_plan(
        input,
        TransformArrayRows {
            selected_rows: output_input_rows,
            selected_ddids: output_input_ddids,
            groups: if combination.is_some() {
                None
            } else {
                time_groups
            },
            output_rows,
            output_schema: output_main,
            regrid,
            tile,
            metadata_work,
            combined: combined_grid
                .zip(combination)
                .map(|(grid, groups)| CombinedArrayRows {
                    grid,
                    groups,
                    source_rows: selected_rows,
                    source_ddids: selected_ddids,
                    source_time_groups: time_groups,
                }),
        },
        ddid_to_spw,
        channel_bins,
        (correlations, polarization),
        (
            visibility,
            spectra,
            view_factory
                .map_or(0, TransformInputView::additional_bytes_per_sample)
                .saturating_add(continuum.map_or(0, ContinuumFit::working_bytes_per_sample)),
        ),
        write_resources,
    )?;
    let flag_category_defined = input_batches.flag_category_defined;
    let (batch_rows, scalar_batch_rows) =
        input_batches.output_batches(&write_plan, combination, writes_rows, averaging_time);
    let input_batch_rows = input_batches.visibility;
    let mut write_session = MeasurementSetWriteSession::start(&request.output_ms, write_plan)
        .map_err(|error| MsTransformError::WriteMeasurementSet {
            path: request.output_ms.display().to_string(),
            reason: error.to_string(),
        })?;
    let mut fast_arrays = fast_arrays::FastArrayPath::try_new(
        &fast_arrays::FastArrayConfig {
            writes_rows,
            copies_per_row,
            averaging_time,
            has_combination: combination.is_some(),
            has_combined_grid: combined_grid.is_some(),
            has_regrid: regrid.is_some(),
            has_legacy_grid: legacy_grid.is_some(),
            legacy_direct_band,
            hanning: mode.hanning,
            hanning_windows: &options.hanning_windows,
            has_operation: operation.is_some(),
            packed_baseline: matches!(
                operation,
                Some(SpectralOperation {
                    kernel: SpectrumOperator::Baseline(handler),
                    ..
                }) if handler.supports_packed_strip()
            ),
            has_continuum: continuum.is_some(),
            has_polarization: polarization.is_some(),
            has_input_view,
            float_convolution,
            read_spectral_weights,
            flag_category_defined,
            spectra_source: spectra.source.clone(),
            spectra_output: spectra.output.clone(),
            fill_standard: spectra.fill_standard,
            task_average,
            legacy_channel_averaging,
            splitting: split,
            legacy,
            grammar,
            recompute_flag_row: options.recompute_flag_row,
        },
        visibility,
        &write_session,
    );
    if let Some(path) = &mut fast_arrays {
        path.skip_undefined_spectra(input.main_table(), spectra, metadata_work)?;
    }
    let stage_started_at = Instant::now();
    let partitioned_rows;
    let scalar_input_rows = if copies_per_row == 1 {
        &output_input_rows[..selected_output_rows]
    } else {
        partitioned_rows = output_input_rows[..selected_output_rows]
            .iter()
            .flat_map(|&row| std::iter::repeat_n(row, copies_per_row))
            .collect::<Vec<_>>();
        &partitioned_rows
    };
    let output_column_overrides = gather_selected_main_column_overrides(
        (input.main_table(), output_main),
        scalar_input_rows,
        (&request.output_ms, options),
        scalar_batch_rows,
        &mut write_session,
        row_id_maps,
        (
            averaging_time,
            polarization.is_some() || continuum.is_some() || options.recompute_flag_row,
            combination.is_some(),
        ),
    )?;
    maybe_log_transform_progress(
        "load_main_column_overrides",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    Ok(PreparedWrite {
        write_session,
        fast_arrays,
        output_column_overrides,
        batch_rows,
        input_batch_rows,
    })
}

struct StagedWriteInput<'a> {
    request: &'a MsTransformRequest,
    grammar: RowGrammar,
    options: &'a MsTransformTaskOptions,
    metadata_template: Option<&'a Path>,
    mode: TransformMode,
    started_at: Instant,
    input: &'a MeasurementSet,
    visibility: VisibilityColumns,
    budget: MsSelectionIoBudget,
    spw_selection: SpwSelection,
    selection: MsSelection,
    correlations: Option<CorrelationSelection>,
    time_selection: Option<TimeSelection>,
    rows: Vec<ResolvedMsSelectionRow>,
    antenna_ids: Option<Vec<i32>>,
    tile_window: Option<i32>,
    selected_rows: Vec<usize>,
    selected_ddids: Vec<i32>,
    first_selected_row: usize,
    legacy_direct_band: bool,
    channel_selection: BTreeMap<i32, TransformChannelSelection>,
    continuum: Option<ContinuumFit>,
    task_average: bool,
    widths: BTreeMap<i32, usize>,
    average_metadata: Option<BTreeMap<i32, Vec<spectral_metadata::ChannelWindow>>>,
    retained_combination: Option<(SpwSelection, BTreeMap<i32, TransformChannelSelection>)>,
    channel_bins: BTreeMap<i32, Vec<Vec<usize>>>,
    combined_grid: Option<combine::Grid>,
    ddid_to_spw: BTreeMap<i32, i32>,
    input_view: Option<&'a dyn PreparedTransformInputView>,
}

struct StagedWriteState<'a> {
    ordered: OrderedTransform<'a>,
    output: PreparedOutput,
    write: PreparedWrite,
    visibility: VisibilityColumns,
    continuum: Option<ContinuumFit>,
    correlations: Option<CorrelationSelection>,
    channel_selection: BTreeMap<i32, TransformChannelSelection>,
    channel_bins: BTreeMap<i32, Vec<Vec<usize>>>,
    ddid_to_spw: BTreeMap<i32, i32>,
    combined_grid: Option<combine::Grid>,
    widths: BTreeMap<i32, usize>,
    average_metadata: Option<BTreeMap<i32, Vec<spectral_metadata::ChannelWindow>>>,
    budget: MsSelectionIoBudget,
    legacy_direct_band: bool,
    task_average: bool,
}

fn prepare_staged_write<'a>(
    input: StagedWriteInput<'a>,
    operation: &mut Option<SpectralOperation<'_>>,
    regrid: &Option<regrid::Plan>,
) -> Result<StagedWriteState<'a>, MsTransformError> {
    let StagedWriteInput {
        request,
        grammar,
        options,
        metadata_template,
        mode,
        started_at,
        input,
        visibility,
        budget,
        spw_selection,
        selection,
        correlations,
        time_selection,
        rows,
        antenna_ids,
        tile_window,
        selected_rows,
        selected_ddids,
        first_selected_row,
        legacy_direct_band,
        channel_selection,
        continuum,
        task_average,
        widths,
        average_metadata,
        retained_combination,
        channel_bins,
        combined_grid,
        ddid_to_spw,
        input_view,
    } = input;
    let ordered = order_transform_rows(
        OrderRowsInput {
            request,
            options,
            input,
            rows,
            selected_rows,
            selected_ddids,
            channel_selection: &channel_selection,
            channel_bins: &channel_bins,
            ddid_to_spw: &ddid_to_spw,
            combined_grid: combined_grid.as_ref(),
            correlations: correlations.as_ref(),
            input_view,
            budget,
            mode,
            legacy_direct_band,
            started_at,
        },
        operation,
    )?;
    let (output_input_rows, output_input_ddids) = if ordered.combination.is_some() {
        (
            &ordered.representative_rows[..],
            &ordered.representative_ddids[..],
        )
    } else {
        (&ordered.selected_rows[..], &ordered.selected_ddids[..])
    };
    let output = prepare_output(OutputPreparation {
        request,
        grammar,
        options,
        input,
        visibility: &visibility,
        operation: operation.as_ref(),
        first_selected_row,
        mode,
        has_combination: ordered.combination.is_some(),
        task_average,
        averaging_time: ordered.averaging_time,
        polarization: ordered.polarization.as_ref(),
        continuum: continuum.as_ref(),
        regrid: regrid.as_ref(),
        metadata_template,
        selected_rows: &ordered.selected_rows,
        output_input_rows,
        ddid_to_spw: &ddid_to_spw,
        channel_selection: &channel_selection,
        channel_bins: &channel_bins,
        spw_selection: &spw_selection,
        retained_combination,
        combined_grid: combined_grid.as_ref(),
        correlations: correlations.as_ref(),
        field: selection.field.as_deref(),
        antenna_ids: antenna_ids.as_deref(),
        time_selection: time_selection.as_ref(),
        started_at,
    })?;
    let view_factory = options.input_view.as_deref();
    let write = prepare_write(WritePreparation {
        request,
        options,
        grammar,
        input,
        visibility: &visibility,
        spectra: &output.spectra,
        continuum: continuum.as_ref(),
        correlations: correlations.as_ref(),
        polarization: ordered.polarization.as_ref(),
        operation: operation.as_ref(),
        view_factory,
        has_input_view: input_view.is_some(),
        output_input_rows,
        output_input_ddids,
        selected_rows: &ordered.selected_rows,
        selected_ddids: &ordered.selected_ddids,
        time_groups: ordered.time_groups.as_deref(),
        combination: ordered.combination.as_deref(),
        combined_grid: combined_grid.as_ref(),
        output_main: &output.output_main,
        output_rows: output.output_rows,
        selected_output_rows: output.selected_output_rows,
        copies_per_row: output.copies_per_row,
        regrid: regrid.as_ref(),
        ddid_to_spw: &ddid_to_spw,
        channel_bins: &channel_bins,
        channel_selection: &channel_selection,
        widths: &widths,
        spw_selection: &spw_selection,
        tile_window,
        metadata_work: ordered.metadata_work,
        writes_rows: output.writes_rows,
        averaging_time: ordered.averaging_time,
        mode,
        legacy_direct_band,
        legacy_channel_averaging: ordered.legacy_channel_averaging,
        task_average,
        float_convolution: output.float_convolution,
        read_spectral_weights: output.read_spectral_weights,
        row_id_maps: &output.row_id_maps,
        started_at,
    })?;
    Ok(StagedWriteState {
        ordered,
        output,
        write,
        visibility,
        continuum,
        correlations,
        channel_selection,
        channel_bins,
        ddid_to_spw,
        combined_grid,
        widths,
        average_metadata,
        budget,
        legacy_direct_band,
        task_average,
    })
}

fn finish_staged_transform(
    (request, grammar, options, mode, started_at): (
        &MsTransformRequest,
        RowGrammar,
        &MsTransformTaskOptions,
        TransformMode,
        Instant,
    ),
    (input, input_view): (&MeasurementSet, Option<&dyn PreparedTransformInputView>),
    state: StagedWriteState<'_>,
    regrid: &mut Option<regrid::Plan>,
    operation: &mut Option<SpectralOperation<'_>>,
) -> Result<MsTransformReport, MsTransformError> {
    let StagedWriteState {
        ordered:
            OrderedTransform {
                time_groups,
                selected_rows,
                selected_ddids,
                starts_visibility_buffer,
                spectral_rows,
                metadata_work: _,
                averaging_time,
                time_work,
                legacy_channel_averaging,
                combination,
                representative_rows,
                representative_ddids,
                polarization,
                selected_field_ids_for_metadata,
            },
        output:
            PreparedOutput {
                spectra,
                float_convolution,
                read_spectral_weights,
                writes_rows,
                partitions,
                copies_per_row,
                selected_output_rows,
                output_rows,
                mut output_main,
                compact_metadata,
                ddi_offset,
                field_id_map,
                row_id_maps: _,
            },
        write:
            PreparedWrite {
                mut write_session,
                fast_arrays,
                mut output_column_overrides,
                batch_rows,
                input_batch_rows,
            },
        visibility,
        continuum,
        correlations,
        channel_selection,
        channel_bins,
        ddid_to_spw,
        combined_grid,
        widths,
        average_metadata,
        budget,
        legacy_direct_band,
        task_average,
    } = state;
    let (output_input_rows, output_input_ddids) = if combination.is_some() {
        (&representative_rows[..], &representative_ddids[..])
    } else {
        (&selected_rows[..], &selected_ddids[..])
    };
    let stage_started_at = Instant::now();
    let row_spectrum_names = if averaging_time || combination.is_some() {
        &STANDARD_SPECTRA[..]
    } else {
        &spectra.source[..]
    };
    let local_channel_bins =
        averaging_time.then(|| time_projection::local_channel_bins(&channel_bins));
    let binned_time_channels = (mode.splitting
        && averaging_time
        && channel_bins
            .values()
            .any(|bins| !bins_are_single_channel(bins)))
    .then(|| {
        channel_bins
            .iter()
            .map(|(&spw, bins)| (spw, (0..bins.len()).map(|channel| vec![channel]).collect()))
            .collect::<BTreeMap<i32, Vec<Vec<usize>>>>()
    });
    let slots = noise::SpectrumSlots::new(row_spectrum_names);
    let batch_context = batches::BatchContext {
        request,
        options,
        grammar,
        input,
        visibility: &visibility,
        spectra: &spectra,
        continuum: continuum.as_ref(),
        correlations: correlations.as_ref(),
        polarization: polarization.as_ref(),
        spectral_rows: spectral_rows.as_deref(),
        channel_selection: &channel_selection,
        channel_bins: &channel_bins,
        ddid_to_spw: &ddid_to_spw,
        combined_grid: combined_grid.as_ref(),
        combination: combination.as_deref(),
        time_groups: time_groups.as_deref(),
        output_input_rows,
        output_input_ddids,
        selected_rows: &selected_rows,
        selected_ddids: &selected_ddids,
        starts_visibility_buffer: &starts_visibility_buffer,
        partitions: partitions.as_ref(),
        input_view,
        legacy_grid: mode.legacy_grid.is_some(),
        legacy_direct_band,
        legacy: mode.legacy,
        splitting: mode.splitting,
        convolving: mode.convolving,
        hanning: mode.hanning,
        averaging_time,
        legacy_channel_averaging,
        task_average,
        float_convolution,
        read_spectral_weights,
        writes_rows,
        copies_per_row,
        batch_rows,
        input_batch_rows,
        slots,
        row_spectrum_names,
        local_channel_bins: local_channel_bins.as_ref(),
        binned_time_channels: binned_time_channels.as_ref(),
        time_work,
    };
    let touched_spws = batches::run_visibility_batches(
        &batch_context,
        regrid,
        operation,
        &mut write_session,
        fast_arrays,
    )?;
    maybe_log_transform_progress(
        "select_channels",
        stage_started_at.elapsed(),
        started_at.elapsed(),
    );
    publish_transform(
        request,
        OutputRows {
            input_rows: output_input_rows,
            input_ddids: output_input_ddids,
            field_ids: &selected_field_ids_for_metadata,
            field_id_map: &field_id_map,
            selected_output_rows,
            output_rows,
            copies_per_row,
            ddi_offset,
            writes_rows,
        },
        OutputSpectra {
            regrid: regrid.as_ref(),
            compact_metadata: &compact_metadata,
            channel_selection: &channel_selection,
            channel_bins: &channel_bins,
            average_metadata: &average_metadata,
            combined_grid: combined_grid.as_ref(),
            widths: &widths,
            touched_spws,
            splitting: mode.splitting,
        },
        OutputWrite {
            main: &mut output_main,
            session: write_session,
            overrides: &mut output_column_overrides,
            visibility: &visibility,
            spectra_output: spectra.output,
        },
        options,
        budget,
        started_at,
    )
}

pub(super) fn mstransform_staged(
    request: &MsTransformRequest,
    grammar: RowGrammar,
    options: &MsTransformTaskOptions,
    metadata_template: Option<&Path>,
    mut operation: Option<SpectralOperation<'_>>,
    partition: Option<TransformSelection>,
) -> Result<MsTransformReport, MsTransformError> {
    let mode = resolve_mode(options, operation.as_ref());
    let started_at = Instant::now();
    tracing::info!(
        input_ms = %request.input_ms.display(),
        output_ms = %request.output_ms.display(),
        spw = %request.spw,
        width = request.width,
        "mstransform started"
    );
    let SelectedTransform {
        input,
        budget,
        spw_selection,
        visibility,
        selection:
            TransformSelection {
                selection,
                correlations,
                time: time_selection,
                rows,
                antenna_ids,
                tile_window,
            },
        mut spectral,
        selected_rows,
        selected_ddids,
    } = select_transform_inputs(
        request,
        grammar,
        options,
        partition,
        operation.is_some(),
        mode.legacy_grid,
        started_at,
    )?;
    let PreparedSpectralInput {
        view: prepared_view,
        mut regrid,
        legacy_direct_band,
        first_selected_row,
    } = prepare_spectral_input(
        &input,
        request,
        options,
        &mut spectral,
        &rows,
        &selected_rows,
        budget,
    )?;
    let SelectedSpectra {
        channel_selection,
        continuum,
        task_average,
        widths,
        average_metadata,
        retained_combination,
        channel_bins,
        combined_grid,
        ddid_to_spw,
    } = spectral;
    let input_view = prepared_view.as_deref();
    let state = prepare_staged_write(
        StagedWriteInput {
            request,
            grammar,
            options,
            metadata_template,
            mode,
            started_at,
            input: &input,
            visibility,
            budget,
            spw_selection,
            selection,
            correlations,
            time_selection,
            rows,
            antenna_ids,
            tile_window,
            selected_rows,
            selected_ddids,
            first_selected_row,
            legacy_direct_band,
            channel_selection,
            continuum,
            task_average,
            widths,
            average_metadata,
            retained_combination,
            channel_bins,
            combined_grid,
            ddid_to_spw,
            input_view,
        },
        &mut operation,
        &regrid,
    )?;
    finish_staged_transform(
        (request, grammar, options, mode, started_at),
        (&input, input_view),
        state,
        &mut regrid,
        &mut operation,
    )
}
