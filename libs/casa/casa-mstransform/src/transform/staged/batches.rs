// SPDX-License-Identifier: LGPL-3.0-or-later

use super::channel_average::AveragedStatistics;
use super::visibility_columns::VisibilityCopy;
use super::*;
use crate::time_average::TimeCoordinates;

type ValueCells = std::vec::IntoIter<Option<ArrayValue>>;
type SpectrumColumn = (&'static str, ValueCells);
type NoisePair = Option<(ArrayValue, ArrayValue)>;
type RowScalarFlags = [Option<ScalarValue>];
type RowFlagIterator<'a> = std::iter::Cloned<std::slice::Iter<'a, Option<ScalarValue>>>;

struct RowFlagState<'a> {
    legacy: Option<&'a RowScalarFlags>,
    input: Option<RowFlagIterator<'a>>,
}

pub(super) struct BatchContext<'a> {
    pub(super) request: &'a MsTransformRequest,
    pub(super) options: &'a MsTransformTaskOptions,
    pub(super) grammar: RowGrammar,
    pub(super) input: &'a MeasurementSet,
    pub(super) visibility: &'a VisibilityColumns,
    pub(super) spectra: &'a SpectrumProjection,
    pub(super) continuum: Option<&'a ContinuumFit>,
    pub(super) correlations: Option<&'a CorrelationSelection>,
    pub(super) polarization: Option<&'a PolarizationProjection>,
    pub(super) spectral_rows: Option<&'a [baseline::SpectrumRow]>,
    pub(super) channel_selection: &'a BTreeMap<i32, TransformChannelSelection>,
    pub(super) channel_bins: &'a BTreeMap<i32, Vec<Vec<usize>>>,
    pub(super) ddid_to_spw: &'a BTreeMap<i32, i32>,
    pub(super) combined_grid: Option<&'a combine::Grid>,
    pub(super) combination: Option<&'a [combine::Group]>,
    pub(super) time_groups: Option<&'a [time_average::TimeGroup]>,
    pub(super) output_input_rows: &'a [usize],
    pub(super) output_input_ddids: &'a [i32],
    pub(super) selected_rows: &'a [usize],
    pub(super) selected_ddids: &'a [i32],
    pub(super) starts_visibility_buffer: &'a [bool],
    pub(super) partitions: Option<&'a regrid::Partitions>,
    pub(super) input_view: Option<&'a dyn PreparedTransformInputView>,
    pub(super) legacy_grid: bool,
    pub(super) legacy_direct_band: bool,
    pub(super) legacy: bool,
    pub(super) splitting: bool,
    pub(super) convolving: bool,
    pub(super) hanning: bool,
    pub(super) averaging_time: bool,
    pub(super) legacy_channel_averaging: bool,
    pub(super) task_average: bool,
    pub(super) float_convolution: bool,
    pub(super) read_spectral_weights: bool,
    pub(super) writes_rows: bool,
    pub(super) copies_per_row: usize,
    pub(super) batch_rows: usize,
    pub(super) input_batch_rows: usize,
    pub(super) slots: noise::SpectrumSlots<'a>,
    pub(super) row_spectrum_names: &'a [&'static str],
    pub(super) local_channel_bins: Option<&'a BTreeMap<i32, Vec<Vec<usize>>>>,
    pub(super) binned_time_channels: Option<&'a BTreeMap<i32, Vec<Vec<usize>>>>,
    pub(super) time_work: TimeWork<'a>,
}

struct BatchRows<'a> {
    fallback_start: usize,
    input_rows: &'a [usize],
    group_times: &'a [TimeCoordinates],
    combined_scalars: &'a [(f64, bool)],
}

struct FallbackBlock {
    input_block: MainArrayBlock,
    group_times: Vec<TimeCoordinates>,
    combined_scalars: Vec<(f64, bool)>,
}

struct RowIterators<'a> {
    data_values: Vec<(&'a VisibilityCopy, ValueCells)>,
    spectrum_values: Vec<SpectrumColumn>,
    flag_category_values: std::vec::IntoIter<Option<ArrayValue>>,
    uvw_values: std::vec::IntoIter<Option<ArrayValue>>,
    weight_values: std::vec::IntoIter<Option<ArrayValue>>,
    sigma_values: std::vec::IntoIter<Option<ArrayValue>>,
}

struct FallbackRowEntry {
    batch_offset: usize,
    ddid: i32,
    flags: Option<ArrayValue>,
}

struct FallbackFlow<'a, 'v, 'op, 'lock> {
    regrid: &'a mut Option<regrid::Plan>,
    operation: &'a mut Option<SpectralOperation<'op>>,
    write_session: &'a mut MeasurementSetWriteSession<'lock>,
    touched_spws: &'a mut BTreeSet<i32>,
    iterators: &'a mut RowIterators<'v>,
    row_spectra: &'a mut Vec<Option<ArrayValue>>,
}

struct RowSetup<'a> {
    flags: ArrayValue,
    spw_id: i32,
    hanning: bool,
    bins: &'a [Vec<usize>],
    axes: Option<&'a [usize]>,
    averaged_polarization: bool,
    regrid: Option<regrid::Projection<'a>>,
}

struct RowSpectral<'s, 'n> {
    legacy_averages: Option<legacy_split::ChannelAverages<'s>>,
    projected_weights: Option<ArrayValue>,
    averages: Option<ChannelAverages<'n>>,
    transformed_flags: ArrayValue,
    fft_flags: Option<ArrayValue>,
    combined_noise: Option<AveragedStatistics>,
    spectra_cells: SpectrumCells<'s>,
}

struct RowNoiseTail {
    transformed_flags: ArrayValue,
    fft_flags: Option<ArrayValue>,
    averaged_noise: Option<AveragedStatistics>,
}

struct RowTailState<'a, 'lock> {
    write_session: &'a mut MeasurementSetWriteSession<'lock>,
    row_spectra: &'a mut Vec<Option<ArrayValue>>,
}

struct RowNoiseWriteArgs {
    noise: Option<(ArrayValue, ArrayValue)>,
    baseline_weights: Option<ArrayValue>,
    legacy_weight_spectrum: Option<Option<ArrayValue>>,
}

pub(super) fn run_visibility_batches<'op, 'lock>(
    context: &BatchContext<'_>,
    regrid: &mut Option<regrid::Plan>,
    operation: &mut Option<SpectralOperation<'op>>,
    write_session: &mut MeasurementSetWriteSession<'lock>,
    fast_arrays: Option<fast_arrays::FastArrayPath>,
) -> Result<BTreeSet<i32>, MsTransformError> {
    let row_count = context.output_input_rows.len();
    let mut touched_spws = BTreeSet::new();
    let mut spectrum_available = vec![false; context.row_spectrum_names.len()];
    let mut time_projection = context.time_groups.map(|_| {
        TimeProjection::new(
            context.input.main_table(),
            &context.request.input_ms,
            &context.spectra.source,
            context.visibility,
            context.input_batch_rows,
            context.input_view,
            context.time_work,
        )
    });
    let mut fast_arrays = fast_arrays;
    let fast_accessors = fast_arrays
        .as_ref()
        .and_then(|fast| fast.accessors(context.input.main_table()));
    let mut batch_start = 0;
    let step = context.batch_rows.max(1);
    while batch_start < row_count {
        context.options.check_cancelled()?;
        #[cfg(feature = "transform-test-hooks")]
        test_hooks::notify(test_hooks::Checkpoint::VisibilityBatchStarted(batch_start));
        // Without batch-boundary test hooks, let the fast path pipeline reads
        // across all remaining strips without draining between batch windows.
        let fast_end = if cfg!(feature = "transform-test-hooks") {
            (batch_start + step).min(row_count)
        } else {
            row_count
        };
        let fast_pushed = fast_arrays
            .as_mut()
            .zip(fast_accessors.as_ref())
            .map(|(fast, accessors)| {
                fast.stage_batch(
                    (context.input.main_table(), accessors),
                    (
                        &context.output_input_rows[batch_start..fast_end],
                        &context.output_input_ddids[batch_start..fast_end],
                        context
                            .spectral_rows
                            .map(|rows| &rows[batch_start..fast_end]),
                    ),
                    (context.ddid_to_spw, context.channel_bins),
                    (context.correlations, context.visibility),
                    operation,
                    &mut touched_spws,
                    (write_session, &context.request.output_ms, &|| {
                        context.options.check_cancelled()
                    }),
                )
            })
            .transpose()?
            .unwrap_or(0);
        if fast_pushed == fast_end - batch_start {
            #[cfg(feature = "transform-test-hooks")]
            test_hooks::notify(test_hooks::Checkpoint::VisibilityBatchStaged(batch_start));
            batch_start = fast_end;
            continue;
        }
        let fallback_start = batch_start + fast_pushed;
        let batch_end = if cfg!(feature = "transform-test-hooks") {
            (batch_start + step).min(row_count)
        } else {
            (fallback_start + step).min(row_count)
        };
        let FallbackBlock {
            mut input_block,
            mut group_times,
            combined_scalars,
        } = read_fallback_block(context, &mut time_projection, fallback_start, batch_end)?;
        let row_flags = prepare_fallback_block(
            context,
            &mut input_block,
            &mut group_times,
            &mut spectrum_available,
            fallback_start,
            batch_end,
        )?;
        let mut flag_state = RowFlagState {
            legacy: row_flags
                .as_deref()
                .filter(|_| context.legacy_channel_averaging),
            input: row_flags
                .as_ref()
                .filter(|_| context.writes_rows && context.polarization.is_some())
                .map(|rows| rows.iter().cloned()),
        };
        let descriptions = &context.output_input_ddids[fallback_start..batch_end];
        let input_rows = &context.output_input_rows[fallback_start..batch_end];
        let data_values = context
            .visibility
            .copies()
            .iter()
            .zip(input_block.visibility.into_iter().map(Vec::into_iter))
            .collect::<Vec<_>>();
        let spectrum_values = context
            .row_spectrum_names
            .iter()
            .copied()
            .zip(input_block.spectra.into_iter().map(Vec::into_iter))
            .collect::<Vec<_>>();
        let flag_values = input_block.flags;
        let mut iterators = RowIterators {
            data_values,
            spectrum_values,
            flag_category_values: input_block.categories.into_iter(),
            uvw_values: input_block.uvw.into_iter(),
            weight_values: input_block.weights.into_iter(),
            sigma_values: input_block.sigmas.into_iter(),
        };
        let mut row_spectra = vec![None; iterators.spectrum_values.len()];
        let batch = BatchRows {
            fallback_start,
            input_rows,
            group_times: &group_times,
            combined_scalars: &combined_scalars,
        };
        for (batch_offset, (flags, &ddid)) in flag_values.into_iter().zip(descriptions).enumerate()
        {
            if context.averaging_time && batch_offset % time_work::COMPUTE_ROWS == 0 {
                context.time_work.check()?;
            }
            let flow = FallbackFlow {
                regrid: &mut *regrid,
                operation: &mut *operation,
                write_session: &mut *write_session,
                touched_spws: &mut touched_spws,
                iterators: &mut iterators,
                row_spectra: &mut row_spectra,
            };
            process_fallback_row(
                (context, &batch),
                flow,
                FallbackRowEntry {
                    batch_offset,
                    ddid,
                    flags,
                },
                &mut flag_state,
            )?;
        }
        #[cfg(feature = "transform-test-hooks")]
        test_hooks::notify(test_hooks::Checkpoint::VisibilityBatchStaged(batch_start));
        batch_start = batch_end;
    }
    context.options.check_cancelled()?;
    Ok(touched_spws)
}

fn read_fallback_block(
    context: &BatchContext<'_>,
    time_projection: &mut Option<TimeProjection<'_>>,
    fallback_start: usize,
    batch_end: usize,
) -> Result<FallbackBlock, MsTransformError> {
    let mut combined_scalars = Vec::new();
    let (input_block, group_times) = if let (Some(grid), Some(groups)) =
        (context.combined_grid, context.combination)
    {
        let result = combine::read_batch(
            grid,
            &groups[fallback_start..batch_end],
            context.input,
            (context.selected_rows, context.selected_ddids),
            (
                context.channel_selection,
                context.ddid_to_spw,
                context.correlations,
            ),
            (
                context.visibility,
                &context.spectra.source,
                context.input_view,
                context.continuum,
            ),
            time_projection.as_mut().zip(context.time_groups),
        )?;
        combined_scalars = result.exposure_flags;
        (result.arrays, result.coordinates)
    } else if let (Some(projection), Some(groups)) = (time_projection.as_mut(), context.time_groups)
    {
        let plans = groups[fallback_start..batch_end]
            .iter()
            .map(|group| {
                let description = group.first.description;
                let spw = context.ddid_to_spw[&description];
                TimeGroupRead {
                    group,
                    channels: &context.channel_selection[&spw].channels,
                    axes: context.correlations.and_then(|plan| plan.axes(description)),
                    legacy_bins: context.binned_time_channels.as_ref().and_then(|_| {
                        let bins = &context.channel_bins[&spw];
                        (!bins_are_single_channel(bins)).then(|| {
                            let first = &bins[0];
                            let width = first[0].abs_diff(first[first.len() - 1]) + 1;
                            (
                                &context.local_channel_bins.as_ref().expect("time averaging")[&spw]
                                    [..],
                                width,
                            )
                        })
                    }),
                }
            })
            .collect::<Vec<_>>();
        projection.average_groups(&plans)?
    } else {
        let input_rows = &context.output_input_rows[fallback_start..batch_end];
        let block = MainArrayBlock::read(
            context.input.main_table(),
            input_rows,
            context.visibility,
            &context.spectra.source,
            context.input_view,
        )
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: context.request.input_ms.display().to_string(),
            source: Box::new(source),
        })?;
        (block, Vec::new())
    };
    Ok(FallbackBlock {
        input_block,
        group_times,
        combined_scalars,
    })
}

fn prepare_fallback_block(
    context: &BatchContext<'_>,
    input_block: &mut MainArrayBlock,
    group_times: &mut [TimeCoordinates],
    spectrum_available: &mut [bool],
    fallback_start: usize,
    batch_end: usize,
) -> Result<Option<Vec<Option<ScalarValue>>>, MsTransformError> {
    let descriptions = &context.output_input_ddids[fallback_start..batch_end];
    let input_rows = &context.output_input_rows[fallback_start..batch_end];
    if context.grammar == RowGrammar::Transform
        && !context.averaging_time
        && !context.read_spectral_weights
        && context.combination.is_none()
        && !context.legacy
        && !context.legacy_grid
    {
        input_block.resolve_buffer_spectra(
            context.row_spectrum_names,
            spectrum_available,
            &context.starts_visibility_buffer[fallback_start..batch_end],
            input_rows,
            &context.request.input_ms,
        )?;
    }
    if let Some(fit) = context.continuum
        && context.combination.is_none()
    {
        fit.apply(
            input_block,
            context.visibility,
            descriptions.iter().map(|id| context.ddid_to_spw[id]),
            context.row_spectrum_names,
            context.averaging_time,
        )?;
        for (coordinates, flags) in group_times.iter_mut().zip(&input_block.flags) {
            coordinates.flag_row = continuum::row_flag(flags.as_ref(), None);
        }
    }
    let row_flags = (context.legacy_channel_averaging || context.polarization.is_some())
        .then(|| {
            context
                .input
                .main_table()
                .column_accessor("FLAG_ROW")
                .and_then(|column| column.scalar_cells_owned_for_rows(input_rows))
                .map_err(|source| MsTransformError::MutateMeasurementSet {
                    path: context.request.input_ms.display().to_string(),
                    source: Box::new(source),
                })
        })
        .transpose()?;
    if let (Some(projection), Some(row_flags)) = (context.polarization, &row_flags) {
        projection
            .apply(
                input_block,
                (descriptions, row_flags),
                (context.ddid_to_spw, context.channel_selection),
                &context.spectra.source,
            )
            .map_err(|source| MsTransformError::MutateMeasurementSet {
                path: context.request.input_ms.display().to_string(),
                source: Box::new(source),
            })?;
    }
    Ok(row_flags)
}

fn process_fallback_row<'op, 'lock>(
    (context, batch): (&BatchContext<'_>, &BatchRows<'_>),
    flow: FallbackFlow<'_, '_, 'op, 'lock>,
    entry: FallbackRowEntry,
    flag_state: &mut RowFlagState<'_>,
) -> Result<(), MsTransformError> {
    let FallbackRowEntry {
        batch_offset,
        ddid,
        flags,
    } = entry;
    let row_index = batch.fallback_start + batch_offset;
    let FallbackFlow {
        regrid: regrid_plan,
        operation,
        write_session,
        touched_spws,
        iterators,
        row_spectra,
    } = flow;
    let (setup, mut noise) = prepare_row(
        context,
        batch,
        regrid_plan,
        write_session,
        &mut iterators.weight_values,
        &mut iterators.sigma_values,
        FallbackRowEntry {
            batch_offset,
            ddid,
            flags,
        },
    )?;
    let mut spectral = build_row_spectral(
        (context, batch, &setup),
        (&mut *row_spectra, &mut iterators.spectrum_values),
        (&noise, flag_state.legacy),
        batch_offset,
        row_index,
    )?;
    if let Some(original) = flag_state.input.as_mut().and_then(Iterator::next) {
        let flag_row = match &spectral.transformed_flags {
            ArrayValue::Bool(flags)
                if setup.averaged_polarization || context.options.recompute_flag_row =>
            {
                Some(ScalarValue::Bool(flags.iter().all(|&flag| flag)))
            }
            _ => original,
        };
        write_session
            .push_scalar_row("FLAG_ROW", flag_row)
            .map_err(|source| MsTransformError::WriteMeasurementSet {
                path: context.request.output_ms.display().to_string(),
                reason: source.to_string(),
            })?;
    } else if context.writes_rows
        && context.options.recompute_flag_row
        && !context.averaging_time
        && context.combination.is_none()
        && context.continuum.is_none()
    {
        let ArrayValue::Bool(flags) = &spectral.transformed_flags else {
            return Err(MsTransformError::Spectrum(
                "recomputing FLAG_ROW requires boolean FLAG array".into(),
            ));
        };
        let flagged = flags.iter().all(|&flag| flag);
        for _ in 0..context.copies_per_row {
            write_session
                .push_scalar_row("FLAG_ROW", Some(ScalarValue::Bool(flagged)))
                .map_err(|source| MsTransformError::WriteMeasurementSet {
                    path: context.request.output_ms.display().to_string(),
                    reason: source.to_string(),
                })?;
        }
    }
    let baseline_weights = transform_row_data(
        (context, batch, &setup),
        &mut spectral,
        &noise,
        &mut iterators.data_values,
        write_session,
        operation,
        batch_offset,
    )?;
    if !context.writes_rows {
        touched_spws.insert(setup.spw_id);
        return Ok(());
    }
    write_row_arrays(
        (context, batch, &setup),
        &spectral.transformed_flags,
        (write_session, &mut *iterators),
        batch_offset,
    )?;
    let RowSpectral {
        legacy_averages,
        projected_weights: _,
        averages,
        transformed_flags,
        fft_flags,
        combined_noise,
        spectra_cells: _,
    } = spectral;
    let averaged_noise = combined_noise.or_else(|| averages.map(|averages| averages.statistics()));
    let legacy_weight_spectrum = legacy_averages
        .as_ref()
        .map(legacy_split::ChannelAverages::weight_spectrum);
    drop(legacy_averages);
    write_row_noise(
        (context, batch, &setup),
        RowNoiseTail {
            transformed_flags,
            fft_flags,
            averaged_noise,
        },
        RowNoiseWriteArgs {
            noise: noise.take(),
            baseline_weights,
            legacy_weight_spectrum,
        },
        &*operation,
        RowTailState {
            write_session,
            row_spectra,
        },
        batch_offset,
    )?;
    touched_spws.insert(setup.spw_id);
    Ok(())
}

fn prepare_row<'a, 'lock>(
    context: &BatchContext<'a>,
    batch: &BatchRows<'_>,
    regrid_plan: &'a mut Option<regrid::Plan>,
    write_session: &mut MeasurementSetWriteSession<'lock>,
    weight_values: &mut ValueCells,
    sigma_values: &mut ValueCells,
    entry: FallbackRowEntry,
) -> Result<(RowSetup<'a>, Option<(ArrayValue, ArrayValue)>), MsTransformError> {
    let FallbackRowEntry {
        batch_offset,
        ddid,
        flags,
    } = entry;
    let row_index = batch.fallback_start + batch_offset;
    let write_error =
        |source: casa_ms::MeasurementSetWriteError| MsTransformError::WriteMeasurementSet {
            path: context.request.output_ms.display().to_string(),
            reason: source.to_string(),
        };
    let averaged_polarization = context
        .polarization
        .is_some_and(|projection| projection.contains(ddid));
    let axes = if context.averaging_time || averaged_polarization || context.combination.is_some() {
        None
    } else {
        context
            .correlations
            .and_then(|selection| selection.axes(ddid))
    };
    if context.writes_rows
        && let Some(coordinates) = batch.group_times.get(batch_offset)
    {
        for (name, value) in TIME_OUTPUT_SCALARS
            .into_iter()
            .zip(coordinates.scalar_cells())
        {
            for _ in 0..context.copies_per_row {
                write_session
                    .push_scalar_row(name, Some(value.clone()))
                    .map_err(write_error)?;
            }
        }
    } else if let Some(&(exposure, flag_row)) = batch.combined_scalars.get(batch_offset) {
        for (name, value) in [
            ("EXPOSURE", ScalarValue::Float64(exposure)),
            ("FLAG_ROW", ScalarValue::Bool(flag_row)),
        ] {
            for _ in 0..context.copies_per_row {
                write_session
                    .push_scalar_row(name, Some(value.clone()))
                    .map_err(write_error)?;
            }
        }
    }
    let flags =
        flags.ok_or_else(|| missing_column_error(&context.request.output_ms, row_index, "FLAG"))?;
    let flags = select_correlations(context.request, axes, flags, "FLAG")?;
    let spw_id = context.ddid_to_spw.get(&ddid).copied().ok_or_else(|| {
        MsTransformError::SpectralMetadata {
            path: context.request.output_ms.display().to_string(),
            reason: format!("MAIN row {row_index} references DATA_DESC_ID {ddid}, which has no DATA_DESCRIPTION row"),
        }
    })?;
    let hanning = context.hanning && context.options.uses_hanning(spw_id);
    let bins = context
        .binned_time_channels
        .or(context.local_channel_bins)
        .unwrap_or(context.channel_bins)
        .get(&spw_id)
        .ok_or_else(|| MsTransformError::InvalidSpw {
            selector: context.request.spw.clone(),
            reason: format!("selected row {row_index} maps to spectral window {spw_id}, but --spw does not include that SPW"),
        })?;
    let bins = context.combined_grid.map_or(bins, |grid| &grid.bins);
    if context.writes_rows
        && context.continuum.is_some()
        && !context.averaging_time
        && context.combination.is_none()
    {
        let flagged = continuum::row_flag(
            Some(&flags),
            Some(&context.channel_selection[&spw_id].channels),
        );
        for _ in 0..context.copies_per_row {
            write_session
                .push_scalar_row("FLAG_ROW", Some(ScalarValue::Bool(flagged)))
                .map_err(write_error)?;
        }
    }
    let regrid = regrid_plan
        .as_mut()
        .map(|plan| {
            plan.row(
                spw_id,
                context.input.main_table(),
                batch.input_rows[batch_offset],
            )
        })
        .transpose()?;
    let noise =
        if context.float_convolution {
            None
        } else {
            let weight = weight_values.next().flatten().ok_or_else(|| {
                missing_column_error(&context.request.output_ms, row_index, "WEIGHT")
            })?;
            let sigma = sigma_values.next().flatten().ok_or_else(|| {
                missing_column_error(&context.request.output_ms, row_index, "SIGMA")
            })?;
            Some((
                select_correlations(context.request, axes, weight, "WEIGHT")?,
                select_correlations(context.request, axes, sigma, "SIGMA")?,
            ))
        };
    Ok((
        RowSetup {
            flags,
            spw_id,
            hanning,
            bins,
            axes,
            averaged_polarization,
            regrid,
        },
        noise,
    ))
}

fn build_row_spectral<'s, 'n>(
    (context, _batch, setup): (&BatchContext<'_>, &BatchRows<'_>, &'s RowSetup<'s>),
    (row_spectra, spectrum_values): (&'s mut Vec<Option<ArrayValue>>, &mut [SpectrumColumn]),
    (noise, legacy_row_flags): (&'n NoisePair, Option<&'s RowScalarFlags>),
    batch_offset: usize,
    row_index: usize,
) -> Result<RowSpectral<'s, 'n>, MsTransformError>
where
    's: 'n,
{
    let mutation_error = |source| MsTransformError::MutateMeasurementSet {
        path: context.request.output_ms.display().to_string(),
        source: Box::new(source),
    };
    for ((name, values), output) in spectrum_values.iter_mut().zip(&mut *row_spectra) {
        *output = values
            .next()
            .flatten()
            .filter(|value| !value.is_empty())
            .map(|value| select_correlations(context.request, setup.axes, value, name))
            .transpose()?;
    }
    let spectra_cells = context.slots.cells(row_spectra);
    let legacy_averages = if let Some(row_flags) = legacy_row_flags
        && !bins_are_single_channel(setup.bins)
    {
        let flag_row = scalar_bool(row_flags[batch_offset].as_ref(), "FLAG_ROW", row_index)?;
        Some(
            legacy_split::ChannelAverages::new(
                &setup.flags,
                spectra_cells.weight,
                setup.bins,
                flag_row,
            )
            .map_err(mutation_error)?,
        )
    } else {
        None
    };
    // Polarization averaging also reads spectral weights. Only a baseline
    // worker consumes a separate copy on the selected channel grid.
    let projected_weights = if context.spectral_rows.is_some()
        && context.read_spectral_weights
        && !context.averaging_time
    {
        let channels = &context.channel_selection[&setup.spw_id].channels;
        spectra_cells
            .weight
            .filter(|weight| {
                weight
                    .shape()
                    .get(1)
                    .is_none_or(|&count| !all_channels_selected(channels, count))
            })
            .map(|weight| select_channels(weight.clone(), channels))
            .transpose()
            .map_err(mutation_error)?
    } else {
        None
    };
    let average_regrid_input = !context.legacy_direct_band
        && setup.regrid.is_some()
        && !bins_are_single_channel(setup.bins);
    let averages = if let (true, Some((weight, sigma))) =
        (context.task_average || average_regrid_input, noise)
    {
        Some(
            ChannelAverages::new(
                &setup.flags,
                setup.bins,
                weight,
                sigma,
                spectra_cells,
                context.visibility,
                (
                    context.spectra.propagate_weights
                        || context.averaging_time
                        || context.combination.is_some()
                        || setup.regrid.is_some(),
                    context.averaging_time,
                ),
            )
            .map_err(mutation_error)?,
        )
    } else {
        None
    };
    let mut transformed_flags = if let Some(averages) = &legacy_averages {
        averages.flags()
    } else if let Some(averages) = &averages {
        averages.flags()
    } else if context.legacy_direct_band {
        setup.flags.clone()
    } else {
        transform_flag_channels(setup.flags.clone(), setup.bins).map_err(mutation_error)?
    };
    let hanning_noise = if setup.hanning && context.legacy_grid {
        if setup.bins.len() > 1 {
            hanning::flag(&mut transformed_flags);
        }
        None
    } else if let (true, Some(noise)) = (setup.hanning, noise) {
        let statistics = hanning::statistics(
            noise,
            spectra_cells,
            &setup.flags,
            setup.bins,
            averages.as_ref(),
            context.visibility,
            context.averaging_time,
        )
        .map_err(mutation_error)?;
        hanning::flag(&mut transformed_flags);
        Some(statistics)
    } else {
        None
    };
    let fft_flags = setup
        .regrid
        .as_ref()
        .map(|regrid| regrid.fft_input_flags(&transformed_flags))
        .transpose()
        .map_err(mutation_error)?
        .flatten();
    let combined_noise = if let Some(regrid) = &setup.regrid
        && context.legacy_grid
    {
        transformed_flags = regrid
            .apply(transformed_flags, None)
            .map_err(mutation_error)?;
        None
    } else if let Some(regrid) = &setup.regrid {
        let source_noise = if let Some(statistics) =
            hanning_noise.or_else(|| averages.as_ref().map(ChannelAverages::statistics))
        {
            Some((statistics.weight_spectrum, statistics.sigma_spectrum))
        } else if context.combination.is_some() {
            spectra_cells
                .weight
                .cloned()
                .zip(spectra_cells.sigma.cloned())
        } else if let Some((weight, sigma)) = noise {
            Some(
                regrid::input_noise(
                    (weight, sigma),
                    spectra_cells,
                    &setup.flags,
                    setup.bins,
                    context.visibility,
                    context.averaging_time,
                )
                .map_err(mutation_error)?,
            )
        } else {
            None
        };
        transformed_flags = regrid
            .apply(transformed_flags, None)
            .map_err(mutation_error)?;
        source_noise
            .map(|(weight, sigma)| {
                regrid.statistics(weight, sigma, &transformed_flags, fft_flags.as_ref())
            })
            .transpose()
            .map_err(mutation_error)?
    } else if let Some(grid) = context.combined_grid {
        let result = combine::finish_noise(
            grid,
            hanning_noise,
            averages.as_ref(),
            spectra_cells,
            &transformed_flags,
        )
        .map_err(mutation_error)?;
        transformed_flags = grid
            .interpolate(transformed_flags)
            .map_err(mutation_error)?;
        Some(result)
    } else {
        hanning_noise
    };
    Ok(RowSpectral {
        legacy_averages,
        projected_weights,
        averages,
        transformed_flags,
        fft_flags,
        combined_noise,
        spectra_cells,
    })
}

fn transform_row_data(
    (context, batch, setup): (&BatchContext<'_>, &BatchRows<'_>, &RowSetup<'_>),
    spectral: &mut RowSpectral<'_, '_>,
    noise: &Option<(ArrayValue, ArrayValue)>,
    data_values: &mut [(&VisibilityCopy, ValueCells)],
    write_session: &mut MeasurementSetWriteSession<'_>,
    operation: &mut Option<SpectralOperation<'_>>,
    batch_offset: usize,
) -> Result<Option<ArrayValue>, MsTransformError> {
    let row_index = batch.fallback_start + batch_offset;
    let mutation_error = |source| MsTransformError::MutateMeasurementSet {
        path: context.request.output_ms.display().to_string(),
        source: Box::new(source),
    };
    let mut baseline_weights = None;
    for (column, values) in data_values {
        let source = column.source.name();
        let target = column.output.name();
        let independent_lag = column.source == OptionalMainColumn::LagData && !context.legacy_grid;
        let Some(value) = values.next().flatten() else {
            if context.legacy_direct_band || column.source == OptionalMainColumn::LagData {
                push_undefined_rows(context, write_session, target)?;
                continue;
            }
            return Err(missing_column_error(
                &context.request.output_ms,
                row_index,
                source,
            ));
        };
        let value = select_correlations(context.request, setup.axes, value, source)?;
        let mut transformed = if independent_lag || context.legacy_direct_band {
            value
        } else if let Some(averages) = &spectral.legacy_averages {
            averages.visibility(value).map_err(mutation_error)?
        } else if let Some(averages) = &spectral.averages {
            averages
                .visibility(column.source, value)
                .map_err(mutation_error)?
        } else {
            transform_data_channels(value, &setup.flags, setup.bins).map_err(|source| {
                MsTransformError::MutateMeasurementSet {
                    path: context.request.output_ms.display().to_string(),
                    source: Box::new(source),
                }
            })?
        };
        let smooth_visibility = if context.legacy_grid {
            column.source != OptionalMainColumn::ModelData
        } else {
            !independent_lag
        };
        if setup.hanning && smooth_visibility {
            if context.legacy_grid {
                hanning::smooth_regrid(&mut transformed, &setup.flags).map_err(mutation_error)?;
            } else {
                hanning::smooth(
                    &mut transformed,
                    &[spectral.transformed_flags.shape()[0], setup.bins.len()],
                )
                .map_err(mutation_error)?;
            }
        }
        if !independent_lag {
            if let Some(regrid) = &setup.regrid {
                transformed = regrid
                    .apply(transformed, spectral.fft_flags.as_ref())
                    .map_err(mutation_error)?;
            } else if let Some(grid) = context.combined_grid {
                transformed = grid.interpolate(transformed).map_err(mutation_error)?;
            }
        }
        if let Some(operation) = operation.as_mut() {
            let ArrayValue::Bool(output_flags) = &mut spectral.transformed_flags else {
                return Err(MsTransformError::Spectrum(
                    "Spectral flags must be Bool.".into(),
                ));
            };
            match &mut operation.kernel {
                SpectrumOperator::Convolution(kernel) => {
                    kernel
                        .apply(&mut transformed, output_flags)
                        .map_err(MsTransformError::Spectrum)?;
                }
                SpectrumOperator::Baseline(handler) => {
                    let coordinates = context
                        .spectral_rows
                        .and_then(|rows| rows.get(row_index))
                        .ok_or_else(|| {
                            MsTransformError::Spectrum(
                                "Missing original spectrum coordinates.".into(),
                            )
                        })?;
                    let mut coordinates = *coordinates;
                    if let Some(averaged) = batch.group_times.get(batch_offset) {
                        coordinates.time = averaged.time;
                        coordinates.interval = averaged.interval;
                    }
                    if let Some(group) =
                        context.time_groups.and_then(|groups| groups.get(row_index))
                    {
                        coordinates.selection_row = group.row_in_chunk;
                    }
                    baseline_weights = handler
                        .process(
                            &coordinates,
                            &mut transformed,
                            output_flags,
                            SpectrumWeights {
                                scalar: noise.as_ref().map(|(weight, _)| weight),
                                spectrum: spectral
                                    .projected_weights
                                    .as_ref()
                                    .or(spectral.spectra_cells.weight),
                            },
                        )
                        .map_err(MsTransformError::Spectrum)?;
                }
            }
        }
        if !context.writes_rows {
            continue;
        }
        if independent_lag {
            for _ in 0..context.copies_per_row {
                regrid::write_spectrum(
                    write_session,
                    target,
                    &transformed,
                    &context.request.output_ms,
                    row_index,
                )?;
            }
        } else {
            write_channel_array(context, write_session, row_index, target, &transformed)?;
        }
    }
    Ok(baseline_weights)
}

fn write_row_arrays(
    (context, batch, setup): (&BatchContext<'_>, &BatchRows<'_>, &RowSetup<'_>),
    transformed_flags: &ArrayValue,
    (write_session, iterators): (&mut MeasurementSetWriteSession<'_>, &mut RowIterators<'_>),
    batch_offset: usize,
) -> Result<(), MsTransformError> {
    let row_index = batch.fallback_start + batch_offset;
    write_channel_array(context, write_session, row_index, "FLAG", transformed_flags)?;
    if let Some(flag_category) = iterators
        .flag_category_values
        .next()
        .flatten()
        .filter(|value| !value.is_empty())
    {
        let mutation_error = |source| MsTransformError::MutateMeasurementSet {
            path: context.request.output_ms.display().to_string(),
            source: Box::new(source),
        };
        let flag_category =
            select_correlations(context.request, setup.axes, flag_category, "FLAG_CATEGORY")?;
        let mut transformed =
            transform_flag_category_channels(flag_category, setup.bins).map_err(|source| {
                MsTransformError::MutateMeasurementSet {
                    path: context.request.output_ms.display().to_string(),
                    source: Box::new(source),
                }
            })?;
        if let Some(regrid) = &setup.regrid {
            if transformed.shape()[1] != 1 || context.combination.is_some() {
                transformed = regrid
                    .apply_categories(transformed)
                    .map_err(mutation_error)?;
            }
        } else if let Some(grid) = context.combined_grid {
            transformed = grid
                .interpolate_categories(transformed)
                .map_err(mutation_error)?;
        }
        write_channel_array(
            context,
            write_session,
            row_index,
            "FLAG_CATEGORY",
            &transformed,
        )?;
    } else {
        push_undefined_rows(context, write_session, "FLAG_CATEGORY")?;
    }
    let uvw = iterators
        .uvw_values
        .next()
        .flatten()
        .ok_or_else(|| missing_column_error(&context.request.output_ms, row_index, "UVW"))?;
    for _ in 0..context.copies_per_row {
        push_f64_array_row(
            write_session,
            "UVW",
            &uvw,
            &context.request.output_ms,
            row_index,
        )?;
    }
    Ok(())
}

fn write_row_noise(
    (context, batch, setup): (&BatchContext<'_>, &BatchRows<'_>, &RowSetup<'_>),
    tail: RowNoiseTail,
    args: RowNoiseWriteArgs,
    operation: &Option<SpectralOperation<'_>>,
    state: RowTailState<'_, '_>,
    batch_offset: usize,
) -> Result<(), MsTransformError> {
    let RowNoiseTail {
        transformed_flags,
        fft_flags,
        averaged_noise,
    } = tail;
    let RowNoiseWriteArgs {
        noise,
        baseline_weights,
        legacy_weight_spectrum,
    } = args;
    let RowTailState {
        write_session,
        row_spectra,
    } = state;
    let row_index = batch.fallback_start + batch_offset;
    let kernel = operation.as_ref().and_then(|op| match &op.kernel {
        SpectrumOperator::Convolution(kernel) => Some(kernel.weight_kernel()),
        SpectrumOperator::Baseline(_) => None,
    });
    noise::RowNoise {
        output: &context.request.output_ms,
        row_index,
        visibility: context.visibility,
        spectra: context.spectra,
        partitions: context.partitions,
        regrid: setup.regrid.as_ref(),
        legacy_grid: context.legacy_grid,
        legacy: context.legacy,
        splitting: context.splitting,
        averaging_time: context.averaging_time,
        unmodified_grid: !context.task_average
            && !context.convolving
            && !setup.hanning
            && context.combination.is_none()
            && setup.regrid.is_none(),
        has_continuum: context.continuum.is_some(),
        hanning: setup.hanning,
        grammar: context.grammar,
        flags: &setup.flags,
        transformed_flags: &transformed_flags,
        fft_flags: fft_flags.as_ref(),
        bins: setup.bins,
        kernel,
        selected_channels: if context.continuum.is_some() && !context.averaging_time {
            context
                .channel_selection
                .get(&setup.spw_id)
                .map(|s| s.channels.as_slice())
        } else {
            None
        },
        slots: context.slots,
    }
    .write(
        write_session,
        noise,
        baseline_weights,
        averaged_noise,
        legacy_weight_spectrum,
        row_spectra,
    )
}

fn select_correlations(
    request: &MsTransformRequest,
    axes: Option<&[usize]>,
    value: ArrayValue,
    name: &str,
) -> Result<ArrayValue, MsTransformError> {
    select_visibility_axes(value, axes, name).map_err(|source| {
        MsTransformError::MutateMeasurementSet {
            path: request.output_ms.display().to_string(),
            source: Box::new(source),
        }
    })
}

fn write_channel_array(
    context: &BatchContext<'_>,
    write_session: &mut MeasurementSetWriteSession<'_>,
    row_index: usize,
    name: &str,
    value: &ArrayValue,
) -> Result<(), MsTransformError> {
    if let Some(parts) = context.partitions {
        parts.write_channel_array(
            write_session,
            name,
            value,
            &context.request.output_ms,
            row_index,
        )
    } else {
        regrid::write_spectrum(
            write_session,
            name,
            value,
            &context.request.output_ms,
            row_index,
        )
    }
}

fn push_undefined_rows(
    context: &BatchContext<'_>,
    write_session: &mut MeasurementSetWriteSession<'_>,
    name: &str,
) -> Result<(), MsTransformError> {
    for _ in 0..context.copies_per_row {
        write_session.push_undefined_row(name).map_err(|source| {
            MsTransformError::WriteMeasurementSet {
                path: context.request.output_ms.display().to_string(),
                reason: source.to_string(),
            }
        })?;
    }
    Ok(())
}
