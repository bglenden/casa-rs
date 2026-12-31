// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use num_complex::Complex32;
use rayon::prelude::*;

use super::fast_baseline;
use super::fast_hanning::{
    self, HanningNoiseInputs, HanningNoiseOutputs, PARALLEL_ROWS, StripDims, StripNoiseSource,
    average_legacy_vis, average_task_vis,
};
use super::strip_reader::{
    ChannelBinsMap, FastStripAccessors, StripInputBuffers, StripPlan, StripShape, VisInput,
    plan_next_strip, strip_row_limit,
};
use super::*;

pub(super) struct FastArrayConfig<'a> {
    pub(super) writes_rows: bool,
    pub(super) copies_per_row: usize,
    pub(super) averaging_time: bool,
    pub(super) has_combination: bool,
    pub(super) has_combined_grid: bool,
    pub(super) has_regrid: bool,
    pub(super) has_legacy_grid: bool,
    pub(super) legacy_direct_band: bool,
    pub(super) hanning: bool,
    pub(super) hanning_windows: &'a [RangeInclusive<i32>],
    pub(super) has_operation: bool,
    pub(super) packed_baseline: bool,
    pub(super) has_continuum: bool,
    pub(super) has_polarization: bool,
    pub(super) has_input_view: bool,
    pub(super) float_convolution: bool,
    pub(super) read_spectral_weights: bool,
    pub(super) flag_category_defined: bool,
    pub(super) spectra_source: Vec<&'static str>,
    pub(super) spectra_output: Vec<&'static str>,
    pub(super) fill_standard: bool,
    pub(super) task_average: bool,
    pub(super) legacy_channel_averaging: bool,
    pub(super) splitting: bool,
    pub(super) legacy: bool,
    pub(super) grammar: RowGrammar,
    pub(super) recompute_flag_row: bool,
}

#[derive(Clone, Copy)]
enum FastMode {
    Direct,
    Baseline,
    Hanning(StripNoiseSource),
    TaskAverage(StripNoiseSource),
    LegacyAverage,
}

#[derive(Clone, Copy)]
pub(super) enum ScalarNoiseAlign {
    None,
    Transform,
    Split,
}

pub(super) enum VisOutput {
    Complex(Vec<Complex32>),
    Float(Vec<f32>),
}

pub(super) struct FastVisCol {
    pub(super) source: OptionalMainColumn,
    pub(super) output_id: Option<ArrayColumnId>,
    pub(super) output: VisOutput,
}

#[derive(Clone, Copy)]
pub(super) struct FastWriteColumns {
    pub(super) flag_id: ArrayColumnId,
    pub(super) flag_row_id: Option<ScalarColumnId>,
    pub(super) flag_category_id: ArrayColumnId,
    pub(super) uvw_id: ArrayColumnId,
    pub(super) weight_id: ArrayColumnId,
    pub(super) sigma_id: ArrayColumnId,
    pub(super) write_weight_spec: Option<ArrayColumnId>,
    pub(super) write_sigma_spec: Option<ArrayColumnId>,
}

pub(super) struct FastArrayPath {
    mode: FastMode,
    hanning_windows: Vec<RangeInclusive<i32>>,
    pub(super) align_mode: ScalarNoiseAlign,
    grammar: RowGrammar,
    legacy: bool,
    fill_standard: bool,
    read_weight_spec: bool,
    read_sigma_spec: bool,
    strip_bytes_per_sample: usize,
    last_corr: Option<usize>,
    pub(super) write_cols: Option<FastWriteColumns>,
    pub(super) vis_cols: Vec<FastVisCol>,
    pub(super) front: StripInputBuffers,
    back: Option<StripInputBuffers>,
    pub(super) flag_out: Vec<bool>,
    flag_row_out: Vec<bool>,
    pub(super) weight_out: Vec<f32>,
    pub(super) sigma_out: Vec<f32>,
    pub(super) w_scalar_out: Vec<f32>,
    pub(super) s_scalar_out: Vec<f32>,
    weight_spec_out: Vec<f32>,
    sigma_spec_out: Vec<f32>,
    legacy_totals: Vec<f64>,
}

fn rejection_reason(config: &FastArrayConfig<'_>) -> Option<&'static str> {
    let standard_only = |names: &[&'static str]| {
        names
            .iter()
            .all(|&name| name == "WEIGHT_SPECTRUM" || name == "SIGMA_SPECTRUM")
    };
    let has_spectra = !config.spectra_source.is_empty() || !config.spectra_output.is_empty();
    if !config.writes_rows && !config.packed_baseline {
        Some("writes_rows=false")
    } else if config.copies_per_row != 1 {
        Some("copies_per_row!=1")
    } else if config.averaging_time {
        Some("averaging_time")
    } else if config.has_combination {
        Some("has_combination")
    } else if config.has_combined_grid {
        Some("has_combined_grid")
    } else if config.has_regrid {
        Some("has_regrid")
    } else if config.has_legacy_grid {
        Some("has_legacy_grid")
    } else if config.legacy_direct_band {
        Some("legacy_direct_band")
    } else if config.has_operation && !config.packed_baseline {
        Some("has_operation")
    } else if config.packed_baseline
        && (config.hanning
            || config.task_average
            || config.legacy_channel_averaging
            || config.legacy
            || config.splitting
            || config.grammar != RowGrammar::Transform)
    {
        Some("baseline_unsupported_mode")
    } else if config.has_continuum {
        Some("has_continuum")
    } else if config.has_polarization {
        Some("has_polarization")
    } else if config.has_input_view {
        Some("has_input_view")
    } else if config.float_convolution {
        Some("float_convolution")
    } else if config.read_spectral_weights {
        Some("read_spectral_weights")
    } else if config.flag_category_defined {
        Some("flag_category_defined")
    } else if !standard_only(&config.spectra_source) {
        Some("non_standard_spectra_source")
    } else if !standard_only(&config.spectra_output) {
        Some("non_standard_spectra_output")
    } else if (config.task_average || config.legacy_channel_averaging) && has_spectra {
        Some("channel_averaging_with_spectra")
    } else if config.hanning
        && (config.task_average
            || config.legacy_channel_averaging
            || config.legacy
            || config.grammar != RowGrammar::Transform)
    {
        Some("hanning_unsupported_mode")
    } else if config.task_average && config.legacy_channel_averaging {
        Some("task_average_and_legacy_channel_averaging")
    } else if config.task_average && config.splitting {
        Some("task_average_and_splitting")
    } else if config.recompute_flag_row
        && (config.hanning
            || config.task_average
            || config.legacy_channel_averaging
            || config.packed_baseline)
    {
        Some("recompute_flag_row_unsupported_mode")
    } else {
        None
    }
}

impl FastArrayPath {
    pub(super) fn try_new(
        config: &FastArrayConfig<'_>,
        visibility: &VisibilityColumns,
        write_session: &MeasurementSetWriteSession,
    ) -> Option<Self> {
        let reject = |reason: &'static str| -> Option<Self> {
            tracing::info!(
                hanning = config.hanning,
                flag_category_defined = config.flag_category_defined,
                reason,
                "mstransform FastArrayPath rejected"
            );
            None
        };
        if let Some(reason) = rejection_reason(config) {
            return reject(reason);
        }
        let copies = visibility.copies();
        if copies.is_empty()
            || copies
                .iter()
                .any(|copy| copy.source == OptionalMainColumn::LagData)
        {
            return reject("empty_or_lag_data_copies");
        }
        if config.packed_baseline && copies.len() != 1 {
            return reject("baseline_multiple_vis_columns");
        }
        let write_cols = if config.writes_rows {
            let flag_id = write_session.array_column("FLAG").ok()?;
            let flag_row_id = if config.recompute_flag_row {
                Some(write_session.scalar_column("FLAG_ROW").ok()?)
            } else {
                None
            };
            let flag_category_id = write_session.array_column("FLAG_CATEGORY").ok()?;
            let uvw_id = write_session.array_column("UVW").ok()?;
            let weight_id = write_session.array_column("WEIGHT").ok()?;
            let sigma_id = write_session.array_column("SIGMA").ok()?;
            let write_weight_spec = config
                .spectra_output
                .contains(&"WEIGHT_SPECTRUM")
                .then(|| write_session.array_column("WEIGHT_SPECTRUM").ok())
                .flatten();
            if config.spectra_output.contains(&"WEIGHT_SPECTRUM") && write_weight_spec.is_none() {
                return reject("missing_output_weight_spectrum");
            }
            let write_sigma_spec = config
                .spectra_output
                .contains(&"SIGMA_SPECTRUM")
                .then(|| write_session.array_column("SIGMA_SPECTRUM").ok())
                .flatten();
            if config.spectra_output.contains(&"SIGMA_SPECTRUM") && write_sigma_spec.is_none() {
                return reject("missing_output_sigma_spectrum");
            }
            Some(FastWriteColumns {
                flag_id,
                flag_row_id,
                flag_category_id,
                uvw_id,
                weight_id,
                sigma_id,
                write_weight_spec,
                write_sigma_spec,
            })
        } else {
            None
        };

        let mut vis_cols = Vec::with_capacity(copies.len());
        let mut vis_kinds = Vec::with_capacity(copies.len());
        // Size strips for FLAG and the planned spectra even when empty input
        // columns can be skipped. Their output buffers still need the space.
        let mut strip_bytes_per_sample = 1 + size_of::<f32>() * config.spectra_source.len();
        for copy in copies {
            let output_id = if config.writes_rows {
                Some(write_session.array_column(copy.output.name()).ok()?)
            } else {
                None
            };
            let kind = copy.value_type();
            let output = match kind {
                StreamedTiledShapeValueType::Complex32 => {
                    strip_bytes_per_sample += size_of::<Complex32>();
                    VisOutput::Complex(Vec::new())
                }
                StreamedTiledShapeValueType::Float32 => {
                    strip_bytes_per_sample += size_of::<f32>();
                    VisOutput::Float(Vec::new())
                }
                _ => return None,
            };
            vis_kinds.push(kind);
            vis_cols.push(FastVisCol {
                source: copy.source,
                output_id,
                output,
            });
        }

        let mode = if config.packed_baseline {
            FastMode::Baseline
        } else if config.hanning || config.task_average {
            use OptionalMainColumn::{CorrectedData, Data, ModelData};
            let has = |source| copies.iter().any(|copy| copy.source == source);
            let source = match (has(Data), has(CorrectedData)) {
                (true, true) => StripNoiseSource::CalibratedAndObserved,
                (true, false) => StripNoiseSource::ObservedOnly,
                (false, false) if has(ModelData) => StripNoiseSource::Unit,
                _ => StripNoiseSource::CalibratedOnly,
            };
            if config.hanning {
                FastMode::Hanning(source)
            } else {
                FastMode::TaskAverage(source)
            }
        } else if config.legacy_channel_averaging {
            FastMode::LegacyAverage
        } else {
            FastMode::Direct
        };

        let align_mode = if config.splitting {
            ScalarNoiseAlign::Split
        } else if config.grammar == RowGrammar::Transform && !config.task_average && !config.legacy
        {
            ScalarNoiseAlign::Transform
        } else {
            ScalarNoiseAlign::None
        };

        Some(Self {
            mode,
            hanning_windows: config.hanning_windows.to_vec(),
            align_mode,
            grammar: config.grammar,
            legacy: config.legacy,
            fill_standard: config.fill_standard,
            read_weight_spec: config.spectra_source.contains(&"WEIGHT_SPECTRUM"),
            read_sigma_spec: config.spectra_source.contains(&"SIGMA_SPECTRUM"),
            strip_bytes_per_sample,
            last_corr: None,
            write_cols,
            vis_cols,
            front: StripInputBuffers::new(&vis_kinds),
            back: Some(StripInputBuffers::new(&vis_kinds)),
            flag_out: Vec::new(),
            flag_row_out: Vec::new(),
            weight_out: Vec::new(),
            sigma_out: Vec::new(),
            w_scalar_out: Vec::new(),
            s_scalar_out: Vec::new(),
            weight_spec_out: Vec::new(),
            sigma_spec_out: Vec::new(),
            legacy_totals: Vec::new(),
        })
    }

    /// Only forced spectra need filling when the first selected weight is
    /// missing. Check all physical rows before broadcasting the original
    /// scalars. Leave mixed spectra and unavailable metadata to the reader.
    pub(super) fn skip_undefined_spectra(
        &mut self,
        table: &Table,
        spectra: &SpectrumProjection,
        work: TimeWork<'_>,
    ) -> Result<(), MsTransformError> {
        if spectra.propagate_weights
            || !self.fill_standard
            || !self.read_weight_spec
            || !matches!(self.mode, FastMode::Direct)
        {
            return Ok(());
        }
        let mut sigma_defined = None;
        let mut rows = Vec::new();
        for start in (0..table.row_count()).step_by(time_work::METADATA_ROWS) {
            work.check()?;
            rows.clear();
            rows.extend((start..table.row_count()).take(time_work::METADATA_ROWS));
            let shapes = |name| table.column_accessor(name)?.array_shapes_uncached(&rows);
            if !shapes("WEIGHT_SPECTRUM").is_ok_and(|cells| cells.iter().all(Option::is_none)) {
                return Ok(());
            }
            if self.read_sigma_spec {
                let Ok(cells) = shapes("SIGMA_SPECTRUM") else {
                    return Ok(());
                };
                for cell in cells {
                    let defined = cell.is_some();
                    if *sigma_defined.get_or_insert(defined) != defined {
                        return Ok(());
                    }
                }
            }
        }
        self.read_weight_spec = false;
        self.read_sigma_spec = sigma_defined.unwrap_or(false);
        Ok(())
    }

    pub(super) fn accessors<'a>(&self, table: &'a Table) -> Option<FastStripAccessors<'a>> {
        let flag = table.column_accessor("FLAG").ok()?;
        let uvw = table.column_accessor("UVW").ok()?;
        let weight = table.column_accessor("WEIGHT").ok()?;
        let sigma = table.column_accessor("SIGMA").ok()?;
        let weight_spec = if self.read_weight_spec {
            Some(table.column_accessor("WEIGHT_SPECTRUM").ok()?)
        } else {
            None
        };
        let sigma_spec = if self.read_sigma_spec {
            Some(table.column_accessor("SIGMA_SPECTRUM").ok()?)
        } else {
            None
        };
        let mut vis = Vec::with_capacity(self.vis_cols.len());
        for col in &self.vis_cols {
            vis.push(table.column_accessor(col.source.name()).ok()?);
        }
        let row_tile_hint = self
            .vis_cols
            .first()
            .and_then(|col| {
                table
                    .array_column_tile_shape(col.source.name())
                    .ok()
                    .flatten()
            })
            .or_else(|| table.array_column_tile_shape("FLAG").ok().flatten())
            .and_then(|shape| shape.last().copied())
            .filter(|&rows| rows > 1);
        Some(FastStripAccessors {
            flag,
            uvw,
            weight,
            sigma,
            weight_spec,
            sigma_spec,
            vis,
            row_tile_hint,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn stage_batch(
        &mut self,
        (table, accessors): (&Table, &FastStripAccessors<'_>),
        (input_rows, descriptions, spectral_rows): (
            &[usize],
            &[i32],
            Option<&[baseline::SpectrumRow]>,
        ),
        (ddid_to_spw, channel_bins): (&BTreeMap<i32, i32>, &ChannelBinsMap),
        (correlations, visibility): (Option<&CorrelationSelection>, &VisibilityColumns),
        operation: &mut Option<SpectralOperation<'_>>,
        touched_spws: &mut BTreeSet<i32>,
        (write_session, output_path, check_cancelled): (
            &mut MeasurementSetWriteSession,
            &Path,
            &dyn Fn() -> Result<(), MsTransformError>,
        ),
    ) -> Result<usize, MsTransformError> {
        let single_channel_only = matches!(
            self.mode,
            FastMode::Direct | FastMode::Hanning(_) | FastMode::Baseline
        );
        let legacy_mode = matches!(self.mode, FastMode::LegacyAverage);
        let strip_bytes_per_sample = self.strip_bytes_per_sample;
        let plan_at = |offset: usize, last_corr: Option<usize>| {
            plan_next_strip(
                offset,
                descriptions,
                ddid_to_spw,
                channel_bins,
                correlations,
                single_channel_only,
                |span_len| {
                    strip_row_limit(
                        span_len,
                        last_corr,
                        strip_bytes_per_sample,
                        accessors.row_tile_hint,
                    )
                },
            )
        };
        let Some(mut current_plan) = plan_at(0, self.last_corr) else {
            tracing::info!(
                batch_rows = input_rows.len(),
                "mstransform FastArrayPath plan_next_strip returned None at offset 0"
            );
            return Ok(0);
        };
        let Some(mut current_corr) = self.front.read_and_validate(
            table,
            accessors,
            &input_rows[current_plan.start..current_plan.end],
            current_plan.span_start,
            current_plan.span_len,
            current_plan.raw_axes,
            legacy_mode && !current_plan.single_channel,
        ) else {
            tracing::info!(
                strip_rows = current_plan.end - current_plan.start,
                span_len = current_plan.span_len,
                "mstransform FastArrayPath read_and_validate returned None at offset 0"
            );
            return Ok(0);
        };
        self.last_corr = Some(current_corr);
        let mut offset = 0usize;
        let mut strip_count = 0usize;
        let mut min_strip_rows = usize::MAX;
        let mut max_strip_rows = 0usize;
        let mut early_exit: Option<&'static str> = None;
        loop {
            check_cancelled()?;
            let current_rows = current_plan.end - current_plan.start;
            strip_count += 1;
            min_strip_rows = min_strip_rows.min(current_rows);
            max_strip_rows = max_strip_rows.max(current_rows);
            let next_plan = plan_at(current_plan.end, self.last_corr);
            let overlap = next_plan.as_ref().is_some_and(|next| {
                current_rows >= PARALLEL_ROWS || next.end - next.start >= PARALLEL_ROWS
            });
            let (stage_res, next_corr) = if let Some(next) = &next_plan {
                if overlap {
                    let mut back = self.back.take().expect("double buffer present");
                    let (stage_res, next_corr) = std::thread::scope(|scope| {
                        let reader = scope.spawn(|| {
                            let got = back.read_and_validate(
                                table,
                                accessors,
                                &input_rows[next.start..next.end],
                                next.span_start,
                                next.span_len,
                                next.raw_axes,
                                legacy_mode && !next.single_channel,
                            );
                            (back, got)
                        });
                        let stage_res = self.stage_current_strip(
                            &current_plan,
                            current_corr,
                            spectral_rows,
                            visibility,
                            operation,
                            touched_spws,
                            write_session,
                            output_path,
                        );
                        let (back, next_corr) =
                            reader.join().expect("strip reader thread panicked");
                        self.back = Some(back);
                        (stage_res, next_corr)
                    });
                    (stage_res, next_corr)
                } else {
                    let stage_res = self.stage_current_strip(
                        &current_plan,
                        current_corr,
                        spectral_rows,
                        visibility,
                        operation,
                        touched_spws,
                        write_session,
                        output_path,
                    );
                    let next_corr = self
                        .back
                        .as_mut()
                        .expect("double buffer present")
                        .read_and_validate(
                            table,
                            accessors,
                            &input_rows[next.start..next.end],
                            next.span_start,
                            next.span_len,
                            next.raw_axes,
                            legacy_mode && !next.single_channel,
                        );
                    (stage_res, next_corr)
                }
            } else {
                let stage_res = self.stage_current_strip(
                    &current_plan,
                    current_corr,
                    spectral_rows,
                    visibility,
                    operation,
                    touched_spws,
                    write_session,
                    output_path,
                );
                (stage_res, None)
            };
            if !stage_res? {
                early_exit = Some("baseline_strip_declined");
                break;
            }
            offset = current_plan.end;
            let Some(next) = next_plan else {
                if offset < input_rows.len() {
                    early_exit = Some("plan_next_strip_none");
                }
                break;
            };
            let Some(in_corr) = next_corr else {
                early_exit = Some("read_and_validate_none");
                break;
            };
            if let Some(back) = self.back.as_mut() {
                std::mem::swap(&mut self.front, back);
            }
            self.last_corr = Some(in_corr);
            current_plan = next;
            current_corr = in_corr;
        }
        if early_exit.is_some() || min_strip_rows < PARALLEL_ROWS {
            tracing::info!(
                strips = strip_count,
                min_strip_rows,
                max_strip_rows,
                processed_rows = offset,
                total_rows = input_rows.len(),
                early_exit = early_exit.unwrap_or("none"),
                "mstransform FastArrayPath strip stats"
            );
        } else {
            tracing::debug!(
                strips = strip_count,
                min_strip_rows,
                max_strip_rows,
                processed_rows = offset,
                total_rows = input_rows.len(),
                "mstransform FastArrayPath strip stats"
            );
        }
        Ok(offset)
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_current_strip(
        &mut self,
        plan: &StripPlan<'_>,
        in_corr: usize,
        spectral_rows: Option<&[baseline::SpectrumRow]>,
        visibility: &VisibilityColumns,
        operation: &mut Option<SpectralOperation<'_>>,
        touched_spws: &mut BTreeSet<i32>,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<bool, MsTransformError> {
        let corr_axes = plan.raw_axes.filter(|axes| {
            !(axes.len() == in_corr && axes.iter().enumerate().all(|(i, &c)| i == c))
        });
        let out_corr = corr_axes.map_or(in_corr, |axes| axes.len());
        let shape = StripShape {
            dims: StripDims {
                n: plan.end - plan.start,
                span_start: plan.span_start,
                span_len: plan.span_len,
                in_corr,
                out_corr,
            },
            single_channel: plan.single_channel,
            contiguous_unit: plan.contiguous_unit,
        };
        match self.mode {
            FastMode::Baseline => {
                let Some(SpectralOperation {
                    kernel: SpectrumOperator::Baseline(handler),
                    ..
                }) = operation.as_mut()
                else {
                    return Ok(false);
                };
                let Some(strip_rows) =
                    spectral_rows.and_then(|rows| rows.get(plan.start..plan.end))
                else {
                    return Err(MsTransformError::Spectrum(
                        "Missing original spectrum coordinates.".into(),
                    ));
                };
                let handled = fast_baseline::stage_baseline(
                    self,
                    plan.bins,
                    corr_axes,
                    &shape,
                    strip_rows,
                    visibility,
                    *handler,
                    write_session,
                    output_path,
                )?;
                if !handled {
                    return Ok(false);
                }
            }
            FastMode::Hanning(source) => {
                let smooth_spw = self.hanning_windows.is_empty()
                    || self
                        .hanning_windows
                        .iter()
                        .any(|range| range.contains(&plan.spw_id));
                if smooth_spw {
                    self.stage_hanning(
                        plan.bins,
                        corr_axes,
                        &shape,
                        source,
                        write_session,
                        output_path,
                    )?;
                } else {
                    self.stage_direct(
                        plan.bins,
                        corr_axes,
                        &shape,
                        visibility,
                        write_session,
                        output_path,
                    )?;
                }
            }
            FastMode::TaskAverage(source) => self.stage_task_average(
                plan.bins,
                corr_axes,
                shape.dims,
                source,
                write_session,
                output_path,
            )?,
            FastMode::LegacyAverage if !shape.single_channel => self.stage_legacy_average(
                plan.bins,
                corr_axes,
                &shape,
                visibility,
                write_session,
                output_path,
            )?,
            FastMode::LegacyAverage | FastMode::Direct => self.stage_direct(
                plan.bins,
                corr_axes,
                &shape,
                visibility,
                write_session,
                output_path,
            )?,
        }
        touched_spws.insert(plan.spw_id);
        Ok(true)
    }

    fn selected_scalar_noise<'a>(
        &'a mut self,
        corr_axes: Option<&[usize]>,
        n: usize,
        in_corr: usize,
    ) -> (&'a mut [f32], &'a mut [f32]) {
        if let Some(axes) = corr_axes {
            fast_hanning::gather_1d_strip(
                &self.front.weight_in,
                &mut self.weight_out,
                axes,
                n,
                in_corr,
                0.0,
            );
            fast_hanning::gather_1d_strip(
                &self.front.sigma_in,
                &mut self.sigma_out,
                axes,
                n,
                in_corr,
                0.0,
            );
            (&mut self.weight_out, &mut self.sigma_out)
        } else {
            (&mut self.front.weight_in, &mut self.front.sigma_in)
        }
    }

    fn stage_hanning(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        shape: &StripShape,
        source: StripNoiseSource,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let dims = shape.dims;
        let out_chans = bins.len();
        if let Some(axes) = corr_axes {
            fast_hanning::gather_1d_strip(
                &self.front.weight_in,
                &mut self.weight_out,
                axes,
                dims.n,
                dims.in_corr,
                0.0,
            );
            fast_hanning::gather_1d_strip(
                &self.front.sigma_in,
                &mut self.sigma_out,
                axes,
                dims.n,
                dims.in_corr,
                0.0,
            );
        }
        let (scalar_weight, scalar_sigma) = if corr_axes.is_some() {
            (&self.weight_out[..], &self.sigma_out[..])
        } else {
            (&self.front.weight_in[..], &self.front.sigma_in[..])
        };
        let inputs = HanningNoiseInputs {
            scalar_weight,
            scalar_sigma,
            weight_spec: (self.read_weight_spec && self.front.has_weight_spec)
                .then_some(self.front.weight_spec_in.as_slice()),
            sigma_spec: (self.read_sigma_spec && self.front.has_sigma_spec)
                .then_some(self.front.sigma_spec_in.as_slice()),
            flags: &self.front.flag_in,
            bins,
            corr_axes,
            dims,
            source,
        };
        let write_cols = self.write_cols.expect("hanning writes rows");
        let mut outputs = HanningNoiseOutputs {
            weight: &mut self.w_scalar_out,
            sigma: &mut self.s_scalar_out,
            weight_spec: (write_cols.write_weight_spec.is_some() && self.fill_standard)
                .then_some(&mut self.weight_spec_out),
            sigma_spec: (write_cols.write_sigma_spec.is_some() && self.fill_standard)
                .then_some(&mut self.sigma_spec_out),
        };
        fast_hanning::hanning_filter_noise_strip(&inputs, &mut outputs);

        for (vis, vis_in) in self.vis_cols.iter_mut().zip(&self.front.vis_in) {
            let output_id = vis.output_id.expect("hanning writes vis column");
            match (&mut vis.output, vis_in) {
                (VisOutput::Complex(output), VisInput::Complex(input)) => {
                    fast_hanning::hanning_smooth_strip(
                        input,
                        output,
                        bins,
                        corr_axes,
                        dims,
                        Complex32::default(),
                    );
                    write_session
                        .push_complex32_rows(output_id, &[dims.out_corr, out_chans], dims.n, output)
                        .map_err(|err| write_err(output_path, err))?;
                }
                (VisOutput::Float(output), VisInput::Float(input)) => {
                    fast_hanning::hanning_smooth_strip(
                        input, output, bins, corr_axes, dims, 0.0_f32,
                    );
                    write_session
                        .push_f32_rows(output_id, &[dims.out_corr, out_chans], dims.n, output)
                        .map_err(|err| write_err(output_path, err))?;
                }
                _ => unreachable!("vis input/output types match"),
            }
        }
        fast_hanning::hanning_flag_strip(
            &self.front.flag_in,
            &mut self.flag_out,
            bins,
            corr_axes,
            dims,
        );
        write_session
            .push_bool_rows(
                write_cols.flag_id,
                &[dims.out_corr, out_chans],
                dims.n,
                &self.flag_out,
            )
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_undefined_rows(write_cols.flag_category_id, dims.n)
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f64_rows(write_cols.uvw_id, &[3], dims.n, &self.front.uvw_in)
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f32_rows(
                write_cols.weight_id,
                &[dims.out_corr],
                dims.n,
                &self.w_scalar_out,
            )
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f32_rows(
                write_cols.sigma_id,
                &[dims.out_corr],
                dims.n,
                &self.s_scalar_out,
            )
            .map_err(|err| write_err(output_path, err))?;
        for (col_id, values) in [
            (write_cols.write_weight_spec, &self.weight_spec_out),
            (write_cols.write_sigma_spec, &self.sigma_spec_out),
        ] {
            if let Some(id) = col_id {
                if self.fill_standard {
                    write_session
                        .push_f32_rows(id, &[dims.out_corr, out_chans], dims.n, values)
                        .map_err(|err| write_err(output_path, err))?;
                } else {
                    write_session
                        .push_undefined_rows(id, dims.n)
                        .map_err(|err| write_err(output_path, err))?;
                }
            }
        }
        Ok(())
    }

    fn stage_task_average(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        dims: StripDims,
        source: StripNoiseSource,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let out_chans = bins.len();
        let out_corr = dims.out_corr;
        let (n, in_corr) = (dims.n, dims.in_corr);
        self.flag_out.resize(n * out_chans * out_corr, false);
        self.weight_out.resize(n * out_corr, 0.0);
        self.sigma_out.resize(n * out_corr, 0.0);

        // The packed averaging path excludes spectra and time averaging. Scalar
        // statistics affect output noise, while visibilities use unit weights.
        type TaskAvgRow<'a> = ((&'a mut [bool], &'a mut [f32]), &'a mut [f32]);
        let in_row_len = dims.span_len * in_corr;
        let out_row_len = out_chans * out_corr;
        let run_row = |(row, ((f_out, w_out), s_out)): (usize, TaskAvgRow<'_>)| {
            let f_in = &self.front.flag_in[row * in_row_len..(row + 1) * in_row_len];
            for c in 0..out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                let index = row * in_corr + in_c;
                let observed = weight_from_sigma(self.front.sigma_in[index]);
                let calibrated = self.front.weight_in[index];
                let (weight, sigma_weight) = match source {
                    StripNoiseSource::CalibratedAndObserved => (calibrated, observed),
                    StripNoiseSource::CalibratedOnly => (calibrated, calibrated),
                    StripNoiseSource::ObservedOnly => (observed, observed),
                    StripNoiseSource::Unit => (1.0, 1.0),
                };
                let mut sums_w = [0.0_f32; 2];
                let mut counts_w = [0_usize; 2];
                let mut sums_s = [0.0_f32; 2];
                for (out_c, bin) in bins.iter().enumerate() {
                    let flagged = bin
                        .iter()
                        .all(|&chan| f_in[(chan - dims.span_start) * in_corr + in_c]);
                    let mut bin_weight = 0.0_f32;
                    let mut bin_sigma_weight = 0.0_f32;
                    for &chan in bin {
                        if f_in[(chan - dims.span_start) * in_corr + in_c] == flagged {
                            bin_weight += weight;
                            bin_sigma_weight += sigma_weight;
                        }
                    }
                    f_out[out_c * out_corr + c] = flagged;
                    let idx = usize::from(flagged);
                    sums_w[idx] += bin_weight;
                    sums_s[idx] += sigma_from_weight(bin_sigma_weight);
                    counts_w[idx] += 1;
                }
                let mean_idx = usize::from(counts_w[0] == 0);
                let denom = counts_w[mean_idx].max(1) as f32;
                w_out[c] = sums_w[mean_idx] / denom;
                s_out[c] = sums_s[mean_idx] / denom;
            }
        };
        if n >= PARALLEL_ROWS {
            self.flag_out
                .par_chunks_exact_mut(out_row_len)
                .zip(self.weight_out.par_chunks_exact_mut(out_corr))
                .zip(self.sigma_out.par_chunks_exact_mut(out_corr))
                .enumerate()
                .for_each(run_row);
        } else {
            self.flag_out
                .chunks_exact_mut(out_row_len)
                .zip(self.weight_out.chunks_exact_mut(out_corr))
                .zip(self.sigma_out.chunks_exact_mut(out_corr))
                .enumerate()
                .for_each(run_row);
        }

        let write_cols = self.write_cols.expect("task average writes rows");
        for (vis, vis_in) in self.vis_cols.iter_mut().zip(&self.front.vis_in) {
            let output_id = vis.output_id.expect("task average writes vis column");
            match (&mut vis.output, vis_in) {
                (VisOutput::Complex(output), VisInput::Complex(input)) => {
                    average_task_vis(
                        input,
                        output,
                        &self.front.flag_in,
                        &self.flag_out,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_complex32_rows(output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                (VisOutput::Float(output), VisInput::Float(input)) => {
                    average_task_vis(
                        input,
                        output,
                        &self.front.flag_in,
                        &self.flag_out,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_f32_rows(output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                _ => unreachable!("vis input/output types match"),
            }
        }
        write_session
            .push_bool_rows(
                write_cols.flag_id,
                &[out_corr, out_chans],
                n,
                &self.flag_out,
            )
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(write_cols.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(write_cols.uvw_id, &[3], n, &self.front.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(write_cols.weight_id, &[out_corr], n, &self.weight_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(write_cols.sigma_id, &[out_corr], n, &self.sigma_out)
            .map_err(|source| write_err(output_path, source))?;
        Ok(())
    }

    fn stage_legacy_average(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        shape: &StripShape,
        visibility: &VisibilityColumns,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let dims = shape.dims;
        let out_chans = bins.len();
        let (n, in_corr, out_corr) = (dims.n, dims.in_corr, dims.out_corr);
        let in_row_len = dims.span_len * in_corr;
        let out_row_len = out_chans * out_corr;

        self.flag_out.resize(n * out_row_len, false);
        self.legacy_totals.resize(n * out_row_len, 0.0);

        let run_row = |(row, (f_out, tot_out)): (usize, (&mut [bool], &mut [f64]))| {
            let flag_row = self.front.row_flags_in[row];
            let f_in = &self.front.flag_in[row * in_row_len..(row + 1) * in_row_len];
            for (out_c, bin) in bins.iter().enumerate() {
                for c in 0..out_corr {
                    let in_c = corr_axes.map_or(c, |axes| axes[c]);
                    let total: f64 = if flag_row {
                        0.0
                    } else {
                        bin.iter()
                            .filter(|&&chan| !f_in[(chan - dims.span_start) * in_corr + in_c])
                            .map(|_| 1.0_f64)
                            .sum()
                    };
                    let out_idx = out_c * out_corr + c;
                    tot_out[out_idx] = total;
                    f_out[out_idx] = total <= 0.0;
                }
            }
        };
        if n >= PARALLEL_ROWS {
            self.flag_out
                .par_chunks_exact_mut(out_row_len)
                .zip(self.legacy_totals.par_chunks_exact_mut(out_row_len))
                .enumerate()
                .for_each(run_row);
        } else {
            self.flag_out
                .chunks_exact_mut(out_row_len)
                .zip(self.legacy_totals.chunks_exact_mut(out_row_len))
                .enumerate()
                .for_each(run_row);
        }

        let (weights, sigmas) = self.selected_scalar_noise(corr_axes, n, in_corr);
        if let Some(bin) = bins.first().filter(|bin| bin.len() > 1) {
            let width = bin[0].abs_diff(bin[bin.len() - 1]) + 1;
            legacy_split::scale_channel_noise_slices(visibility, width, weights, sigmas);
        }
        legacy_split::align_row_noise_slices(visibility, weights, sigmas);

        let write_cols = self.write_cols.expect("legacy average writes rows");
        for (vis, vis_in) in self.vis_cols.iter_mut().zip(&self.front.vis_in) {
            let output_id = vis.output_id.expect("legacy average writes vis column");
            match (&mut vis.output, vis_in) {
                (VisOutput::Complex(output), VisInput::Complex(input)) => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.front.flag_in,
                        &self.legacy_totals,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_complex32_rows(output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                (VisOutput::Float(output), VisInput::Float(input)) => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.front.flag_in,
                        &self.legacy_totals,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_f32_rows(output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                _ => unreachable!("vis input/output types match"),
            }
        }
        write_session
            .push_bool_rows(
                write_cols.flag_id,
                &[out_corr, out_chans],
                n,
                &self.flag_out,
            )
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(write_cols.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(write_cols.uvw_id, &[3], n, &self.front.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        let (w_slice, s_slice) = if corr_axes.is_some() {
            (&self.weight_out[..], &self.sigma_out[..])
        } else {
            (&self.front.weight_in[..], &self.front.sigma_in[..])
        };
        write_session
            .push_f32_rows(write_cols.weight_id, &[out_corr], n, w_slice)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(write_cols.sigma_id, &[out_corr], n, s_slice)
            .map_err(|source| write_err(output_path, source))?;
        Ok(())
    }

    fn stage_direct(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        shape: &StripShape,
        visibility: &VisibilityColumns,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let dims = shape.dims;
        let (n, in_corr, out_corr) = (dims.n, dims.in_corr, dims.out_corr);
        let out_chans = bins.len();
        let zero_copy = shape.contiguous_unit && corr_axes.is_none();

        let write_cols = self.write_cols.expect("direct mode writes rows");
        for (vis, vis_in) in self.vis_cols.iter_mut().zip(&self.front.vis_in) {
            let output_id = vis.output_id.expect("direct mode writes vis column");
            match (&mut vis.output, vis_in) {
                (VisOutput::Complex(output), VisInput::Complex(input)) => {
                    let values: &[Complex32] = if zero_copy {
                        input
                    } else {
                        fast_hanning::gather_2d_strip(
                            input,
                            output,
                            bins,
                            corr_axes,
                            dims,
                            Complex32::default(),
                        );
                        output
                    };
                    write_session
                        .push_complex32_rows(output_id, &[out_corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
                (VisOutput::Float(output), VisInput::Float(input)) => {
                    let values: &[f32] = if zero_copy {
                        input
                    } else {
                        fast_hanning::gather_2d_strip(
                            input, output, bins, corr_axes, dims, 0.0_f32,
                        );
                        output
                    };
                    write_session
                        .push_f32_rows(output_id, &[out_corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
                _ => unreachable!("vis input/output types match"),
            }
        }

        let flags: &[bool] = if zero_copy {
            &self.front.flag_in
        } else {
            fast_hanning::gather_2d_strip(
                &self.front.flag_in,
                &mut self.flag_out,
                bins,
                corr_axes,
                dims,
                false,
            );
            &self.flag_out
        };
        write_session
            .push_bool_rows(write_cols.flag_id, &[out_corr, out_chans], n, flags)
            .map_err(|source| write_err(output_path, source))?;
        if let Some(flag_row_id) = write_cols.flag_row_id {
            let row_len = out_corr * out_chans;
            debug_assert_eq!(flags.len(), n * row_len);
            self.flag_row_out.clear();
            if row_len == 0 {
                self.flag_row_out.resize(n, true);
            } else {
                self.flag_row_out.extend(
                    flags
                        .chunks_exact(row_len)
                        .map(|row| row.iter().all(|&flagged| flagged)),
                );
            }
            write_session
                .push_scalar_column(flag_row_id, StreamedScalarValues::Bool(&self.flag_row_out))
                .map_err(|source| write_err(output_path, source))?;
        }
        write_session
            .push_undefined_rows(write_cols.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(write_cols.uvw_id, &[3], n, &self.front.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        let write_spectra = |path: &mut Self, session: &mut MeasurementSetWriteSession| {
            path.write_direct_spectra(
                bins,
                corr_axes,
                dims,
                zero_copy,
                visibility.corrected_becomes_data(),
                session,
                output_path,
            )
        };
        self.selected_scalar_noise(corr_axes, n, in_corr);
        // When no WEIGHT_SPECTRUM column was selected, usewtspectrum
        // broadcasts the original WEIGHT before DATA derives 1/SIGMA².
        let expand_scalars = self.fill_standard && !self.read_weight_spec;
        if expand_scalars {
            write_spectra(self, write_session)?;
        }
        let (weights, sigmas) = if corr_axes.is_some() {
            (&mut self.weight_out[..], &mut self.sigma_out[..])
        } else {
            (&mut self.front.weight_in[..], &mut self.front.sigma_in[..])
        };
        match self.align_mode {
            ScalarNoiseAlign::None => {}
            ScalarNoiseAlign::Transform => visibility.align_scalar_weights_slices(weights, sigmas),
            ScalarNoiseAlign::Split => {
                legacy_split::align_row_noise_slices(visibility, weights, sigmas)
            }
        }
        write_session
            .push_f32_rows(write_cols.weight_id, &[out_corr], n, weights)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(write_cols.sigma_id, &[out_corr], n, sigmas)
            .map_err(|source| write_err(output_path, source))?;
        if !expand_scalars {
            write_spectra(self, write_session)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn write_direct_spectra(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        dims: StripDims,
        zero_copy: bool,
        corrected_becomes_data: bool,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let Some(write_cols) = self.write_cols else {
            return Ok(());
        };
        if write_cols.write_weight_spec.is_none() && write_cols.write_sigma_spec.is_none() {
            return Ok(());
        }
        let out_chans = bins.len();
        if self.grammar == RowGrammar::Transform && !self.legacy {
            if self.fill_standard {
                let (w_slice, s_slice) = if corr_axes.is_some() {
                    (&self.weight_out[..], &self.sigma_out[..])
                } else {
                    (&self.front.weight_in[..], &self.front.sigma_in[..])
                };
                fast_hanning::build_unaveraged_spectra(
                    w_slice,
                    s_slice,
                    (self.read_weight_spec && self.front.has_weight_spec)
                        .then_some(self.front.weight_spec_in.as_slice()),
                    (self.read_sigma_spec && self.front.has_sigma_spec)
                        .then_some(self.front.sigma_spec_in.as_slice()),
                    bins,
                    corr_axes,
                    dims,
                    corrected_becomes_data,
                    &mut self.weight_spec_out,
                    &mut self.sigma_spec_out,
                );
                for (id, buf) in [
                    (write_cols.write_weight_spec, &self.weight_spec_out),
                    (write_cols.write_sigma_spec, &self.sigma_spec_out),
                ] {
                    if let Some(id) = id {
                        write_session
                            .push_f32_rows(id, &[dims.out_corr, out_chans], dims.n, buf)
                            .map_err(|source| write_err(output_path, source))?;
                    }
                }
            } else {
                for id in [write_cols.write_weight_spec, write_cols.write_sigma_spec]
                    .into_iter()
                    .flatten()
                {
                    write_session
                        .push_undefined_rows(id, dims.n)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
            return Ok(());
        }
        for (id, has_source, input, output) in [
            (
                write_cols.write_weight_spec,
                self.read_weight_spec && self.front.has_weight_spec,
                &self.front.weight_spec_in,
                &mut self.weight_spec_out,
            ),
            (
                write_cols.write_sigma_spec,
                self.read_sigma_spec && self.front.has_sigma_spec,
                &self.front.sigma_spec_in,
                &mut self.sigma_spec_out,
            ),
        ] {
            let Some(id) = id else { continue };
            if has_source {
                let slice: &[f32] = if zero_copy {
                    input
                } else {
                    fast_hanning::gather_2d_strip(input, output, bins, corr_axes, dims, 0.0_f32);
                    output
                };
                write_session
                    .push_f32_rows(id, &[dims.out_corr, out_chans], dims.n, slice)
                    .map_err(|source| write_err(output_path, source))?;
            } else {
                write_session
                    .push_undefined_rows(id, dims.n)
                    .map_err(|source| write_err(output_path, source))?;
            }
        }
        Ok(())
    }
}
