// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::ops::{AddAssign, Div, Mul};

use num_complex::Complex32;

use super::*;

const STRIP_ROWS: usize = 256;
type ChannelBinsMap = BTreeMap<i32, Vec<Vec<usize>>>;

pub(super) struct FastArrayConfig {
    pub(super) writes_rows: bool,
    pub(super) copies_per_row: usize,
    pub(super) averaging_time: bool,
    pub(super) has_combination: bool,
    pub(super) has_combined_grid: bool,
    pub(super) has_regrid: bool,
    pub(super) has_legacy_grid: bool,
    pub(super) legacy_direct_band: bool,
    pub(super) hanning: bool,
    pub(super) has_operation: bool,
    pub(super) has_continuum: bool,
    pub(super) has_polarization: bool,
    pub(super) has_correlations: bool,
    pub(super) has_input_view: bool,
    pub(super) float_convolution: bool,
    pub(super) read_spectral_weights: bool,
    pub(super) flag_category_defined: bool,
    pub(super) spectra_source_empty: bool,
    pub(super) spectra_output_empty: bool,
    pub(super) propagate_weights: bool,
    pub(super) task_average: bool,
    pub(super) legacy_channel_averaging: bool,
    pub(super) splitting: bool,
    pub(super) legacy: bool,
    pub(super) grammar: RowGrammar,
}

#[derive(Clone, Copy)]
enum FastMode {
    Direct,
    TaskAverage {
        main: OptionalMainColumn,
        has_data: bool,
        has_corrected: bool,
        has_model: bool,
        propagate_weights: bool,
    },
    LegacyAverage,
}

#[derive(Clone, Copy)]
enum ScalarNoiseAlign {
    None,
    Transform,
    Split,
}

enum VisBuffers {
    Complex {
        input: Vec<Complex32>,
        output: Vec<Complex32>,
    },
    Float {
        input: Vec<f32>,
        output: Vec<f32>,
    },
}

impl VisBuffers {
    fn input_cells_mut(&mut self) -> SelectedArray2DCellsMut<'_> {
        match self {
            Self::Complex { input, .. } => SelectedArray2DCellsMut::RowChannelComplex32(input),
            Self::Float { input, .. } => SelectedArray2DCellsMut::RowChannelFloat32(input),
        }
    }

    fn input_len(&self) -> usize {
        match self {
            Self::Complex { input, .. } => input.len(),
            Self::Float { input, .. } => input.len(),
        }
    }
}

struct FastVisCol {
    source: OptionalMainColumn,
    output_id: ArrayColumnId,
    buffers: VisBuffers,
}

pub(super) struct FastArrayPath {
    mode: FastMode,
    align_mode: ScalarNoiseAlign,
    flag_id: ArrayColumnId,
    flag_category_id: ArrayColumnId,
    uvw_id: ArrayColumnId,
    weight_id: ArrayColumnId,
    sigma_id: ArrayColumnId,
    vis_cols: Vec<FastVisCol>,
    flag_in: Vec<bool>,
    flag_out: Vec<bool>,
    uvw_in: Vec<f64>,
    weight_in: Vec<f32>,
    sigma_in: Vec<f32>,
    weight_out: Vec<f32>,
    sigma_out: Vec<f32>,
    row_flags_in: Vec<bool>,
    bin_flagged: Vec<bool>,
    bin_weights: Vec<[f32; 3]>,
    legacy_totals: Vec<f64>,
}

struct StripShape {
    n: usize,
    corr: usize,
    span_start: usize,
    span_len: usize,
    single_channel: bool,
    contiguous_unit: bool,
}

impl FastArrayPath {
    pub(super) fn try_new(
        config: &FastArrayConfig,
        visibility: &VisibilityColumns,
        write_session: &MeasurementSetWriteSession,
    ) -> Option<Self> {
        if !config.writes_rows
            || config.copies_per_row != 1
            || config.averaging_time
            || config.has_combination
            || config.has_combined_grid
            || config.has_regrid
            || config.has_legacy_grid
            || config.legacy_direct_band
            || config.hanning
            || config.has_operation
            || config.has_continuum
            || config.has_polarization
            || config.has_correlations
            || config.has_input_view
            || config.float_convolution
            || config.read_spectral_weights
            || config.flag_category_defined
            || !config.spectra_source_empty
            || !config.spectra_output_empty
            || (config.task_average && config.legacy_channel_averaging)
            || (config.task_average && config.splitting)
        {
            return None;
        }
        let copies = visibility.copies();
        if copies.is_empty()
            || copies
                .iter()
                .any(|copy| copy.source == OptionalMainColumn::LagData)
        {
            return None;
        }
        let flag_id = write_session.array_column("FLAG").ok()?;
        let flag_category_id = write_session.array_column("FLAG_CATEGORY").ok()?;
        let uvw_id = write_session.array_column("UVW").ok()?;
        let weight_id = write_session.array_column("WEIGHT").ok()?;
        let sigma_id = write_session.array_column("SIGMA").ok()?;

        let mut vis_cols = Vec::with_capacity(copies.len());
        for copy in copies {
            let output_id = write_session.array_column(copy.output.name()).ok()?;
            let buffers = match copy.value_type() {
                StreamedTiledShapeValueType::Complex32 => VisBuffers::Complex {
                    input: Vec::new(),
                    output: Vec::new(),
                },
                StreamedTiledShapeValueType::Float32 => VisBuffers::Float {
                    input: Vec::new(),
                    output: Vec::new(),
                },
                _ => return None,
            };
            vis_cols.push(FastVisCol {
                source: copy.source,
                output_id,
                buffers,
            });
        }

        let mode = if config.task_average {
            use OptionalMainColumn::{CorrectedData, Data, FloatData, LagData, ModelData};
            let has = |source| copies.iter().any(|copy| copy.source == source);
            let main = [Data, CorrectedData, ModelData, FloatData, LagData]
                .into_iter()
                .find(|&column| has(column))?;
            FastMode::TaskAverage {
                main,
                has_data: has(Data),
                has_corrected: has(CorrectedData),
                has_model: has(ModelData),
                propagate_weights: config.propagate_weights,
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
            align_mode,
            flag_id,
            flag_category_id,
            uvw_id,
            weight_id,
            sigma_id,
            vis_cols,
            flag_in: Vec::new(),
            flag_out: Vec::new(),
            uvw_in: Vec::new(),
            weight_in: Vec::new(),
            sigma_in: Vec::new(),
            weight_out: Vec::new(),
            sigma_out: Vec::new(),
            row_flags_in: Vec::new(),
            bin_flagged: Vec::new(),
            bin_weights: Vec::new(),
            legacy_totals: Vec::new(),
        })
    }

    pub(super) fn stage_batch(
        &mut self,
        table: &Table,
        (input_rows, descriptions): (&[usize], &[i32]),
        (ddid_to_spw, channel_bins): (&BTreeMap<i32, i32>, &ChannelBinsMap),
        visibility: &VisibilityColumns,
        touched_spws: &mut BTreeSet<i32>,
        (write_session, output_path): (&mut MeasurementSetWriteSession, &Path),
    ) -> Result<usize, MsTransformError> {
        let mut offset = 0;
        while offset < input_rows.len() {
            let ddid = descriptions[offset];
            let max_end = (offset + STRIP_ROWS).min(input_rows.len());
            let mut strip_end = offset + 1;
            while strip_end < max_end && descriptions[strip_end] == ddid {
                strip_end += 1;
            }
            let Some(&spw_id) = ddid_to_spw.get(&ddid) else {
                break;
            };
            let Some(bins) = channel_bins.get(&spw_id) else {
                break;
            };
            if bins.is_empty() || bins.iter().any(Vec::is_empty) {
                break;
            }
            let single_channel = bins_are_single_channel(bins);
            if matches!(self.mode, FastMode::Direct) && !single_channel {
                break;
            }
            let Some(span_start) = bins.iter().flatten().copied().min() else {
                break;
            };
            let Some(span_end_inc) = bins.iter().flatten().copied().max() else {
                break;
            };
            let span_len = span_end_inc - span_start + 1;
            let contiguous_unit = single_channel
                && span_len == bins.len()
                && bins
                    .iter()
                    .enumerate()
                    .all(|(i, bin)| bin[0] == span_start + i);
            let strip = &input_rows[offset..strip_end];
            let Some(corr) = self.read_and_validate_strip(
                table,
                strip,
                span_start,
                span_len,
                matches!(self.mode, FastMode::LegacyAverage) && !single_channel,
            ) else {
                break;
            };

            let shape = StripShape {
                n: strip.len(),
                corr,
                span_start,
                span_len,
                single_channel,
                contiguous_unit,
            };
            match self.mode {
                FastMode::TaskAverage {
                    main,
                    has_data,
                    has_corrected,
                    has_model,
                    propagate_weights,
                } => self.stage_task_average(
                    bins,
                    &shape,
                    (main, has_data, has_corrected, has_model, propagate_weights),
                    write_session,
                    output_path,
                )?,
                FastMode::LegacyAverage if !shape.single_channel => {
                    self.stage_legacy_average(bins, &shape, visibility, write_session, output_path)?
                }
                FastMode::LegacyAverage | FastMode::Direct => {
                    self.stage_direct(bins, &shape, visibility, write_session, output_path)?
                }
            }
            touched_spws.insert(spw_id);
            offset = strip_end;
        }
        Ok(offset)
    }

    fn read_and_validate_strip(
        &mut self,
        table: &Table,
        strip: &[usize],
        span_start: usize,
        span_len: usize,
        need_row_flags: bool,
    ) -> Option<usize> {
        let n = strip.len();
        let flag_col = table.column_accessor("FLAG").ok()?;
        let flag_shape = flag_col
            .fill_array_cells_2d_channel_range_typed_uncached(
                strip,
                span_start,
                span_len,
                SelectedArray2DCellsMut::RowChannelBool(&mut self.flag_in),
            )
            .ok()??;
        let corr = flag_shape.axis0_count;
        if corr == 0
            || flag_shape.row_count != n
            || flag_shape.channel_count != span_len
            || self.flag_in.len() != n * span_len * corr
        {
            return None;
        }

        let uvw_col = table.column_accessor("UVW").ok()?;
        let uvw_shape = uvw_col
            .fill_array_cells_1d_typed_uncached(
                strip,
                SelectedArray1DCellsMut::Float64(&mut self.uvw_in),
            )
            .ok()?;
        if uvw_shape.row_count != n || uvw_shape.axis0_count != 3 || self.uvw_in.len() != n * 3 {
            return None;
        }

        let weight_col = table.column_accessor("WEIGHT").ok()?;
        let weight_shape = weight_col
            .fill_array_cells_1d_typed_uncached(
                strip,
                SelectedArray1DCellsMut::Float32(&mut self.weight_in),
            )
            .ok()?;
        if weight_shape.row_count != n
            || weight_shape.axis0_count != corr
            || self.weight_in.len() != n * corr
        {
            return None;
        }

        let sigma_col = table.column_accessor("SIGMA").ok()?;
        let sigma_shape = sigma_col
            .fill_array_cells_1d_typed_uncached(
                strip,
                SelectedArray1DCellsMut::Float32(&mut self.sigma_in),
            )
            .ok()?;
        if sigma_shape.row_count != n
            || sigma_shape.axis0_count != corr
            || self.sigma_in.len() != n * corr
        {
            return None;
        }

        if need_row_flags {
            let mut dests = [RequiredScalarColumnDestination::new(
                "FLAG_ROW",
                RequiredScalarColumnValuesMut::Bool(&mut self.row_flags_in),
            )];
            table
                .required_scalar_columns_for_rows_into(strip, &mut dests)
                .ok()?;
            if self.row_flags_in.len() != n {
                return None;
            }
        }

        for vis in &mut self.vis_cols {
            let col = table.column_accessor(vis.source.name()).ok()?;
            let shape = col
                .fill_array_cells_2d_channel_range_typed_uncached(
                    strip,
                    span_start,
                    span_len,
                    vis.buffers.input_cells_mut(),
                )
                .ok()??;
            if shape.row_count != n
                || shape.axis0_count != corr
                || shape.channel_count != span_len
                || vis.buffers.input_len() != n * span_len * corr
            {
                return None;
            }
        }

        Some(corr)
    }

    fn stage_task_average(
        &mut self,
        bins: &[Vec<usize>],
        shape: &StripShape,
        (main, has_data, has_corrected, has_model, propagate_weights): (
            OptionalMainColumn,
            bool,
            bool,
            bool,
            bool,
        ),
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let n = shape.n;
        let corr = shape.corr;
        let out_chans = bins.len();
        let span_start = shape.span_start;
        let span_len = shape.span_len;

        self.flag_out.resize(n * out_chans * corr, false);
        self.weight_out.resize(n * corr, 0.0);
        self.sigma_out.resize(n * corr, 0.0);
        self.bin_flagged.resize(n * corr * out_chans, false);
        self.bin_weights.resize(n * corr * out_chans, [0.0; 3]);

        let main_kind = if !propagate_weights {
            WeightKind::Unit
        } else {
            visibility_weight_kind(main, has_data, has_corrected, false)
        };
        let (w_kind, var_kind) = if has_corrected {
            (
                WeightKind::Calibrated,
                if has_data {
                    WeightKind::Observed
                } else {
                    WeightKind::Calibrated
                },
            )
        } else if has_data {
            (WeightKind::Observed, WeightKind::Observed)
        } else if has_model {
            (WeightKind::Unit, WeightKind::Unit)
        } else {
            (WeightKind::Calibrated, WeightKind::Calibrated)
        };

        for row in 0..n {
            for c in 0..corr {
                let obs_w = weight_from_sigma(self.sigma_in[row * corr + c]);
                let cal_w = self.weight_in[row * corr + c];
                let mut sums_w = [0.0_f32; 2];
                let mut counts_w = [0_usize; 2];
                let mut sums_s = [0.0_f32; 2];
                for (out_c, bin) in bins.iter().enumerate() {
                    let row_bin_offset = (row * corr + c) * out_chans + out_c;
                    let flagged = bin.iter().all(|&chan| {
                        self.flag_in[(row * span_len + (chan - span_start)) * corr + c]
                    });
                    let mut weights = [0.0_f32; 3];
                    for &chan in bin {
                        if self.flag_in[(row * span_len + (chan - span_start)) * corr + c]
                            == flagged
                        {
                            weights[WeightKind::Observed as usize] += obs_w;
                            weights[WeightKind::Calibrated as usize] += cal_w;
                            weights[WeightKind::Unit as usize] += 1.0;
                        }
                    }
                    self.bin_flagged[row_bin_offset] = flagged;
                    self.bin_weights[row_bin_offset] = weights;

                    let main_w = weights[main_kind as usize];
                    self.flag_out[(row * out_chans + out_c) * corr + c] =
                        flagged || main_w <= 0.0 || main_w.is_nan();

                    let idx = usize::from(flagged);
                    sums_w[idx] += weights[w_kind as usize];
                    sums_s[idx] += sigma_from_weight(weights[var_kind as usize]);
                    counts_w[idx] += 1;
                }
                let mean_idx = usize::from(counts_w[0] == 0);
                let denom = counts_w[mean_idx].max(1) as f32;
                self.weight_out[row * corr + c] = sums_w[mean_idx] / denom;
                self.sigma_out[row * corr + c] = sums_s[mean_idx] / denom;
            }
        }

        let dims = (n, span_start, span_len, corr);
        for vis in &mut self.vis_cols {
            let kind = if !propagate_weights {
                WeightKind::Unit
            } else {
                visibility_weight_kind(vis.source, has_data, has_corrected, false)
            };
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
                    average_task_vis(
                        input,
                        output,
                        (&self.flag_in, bins),
                        (&self.bin_flagged, &self.bin_weights),
                        (&self.weight_in, &self.sigma_in),
                        dims,
                        kind,
                    );
                    write_session
                        .push_complex32_rows(vis.output_id, &[corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    average_task_vis(
                        input,
                        output,
                        (&self.flag_in, bins),
                        (&self.bin_flagged, &self.bin_weights),
                        (&self.weight_in, &self.sigma_in),
                        dims,
                        kind,
                    );
                    write_session
                        .push_f32_rows(vis.output_id, &[corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }

        write_session
            .push_bool_rows(self.flag_id, &[corr, out_chans], n, &self.flag_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.weight_id, &[corr], n, &self.weight_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[corr], n, &self.sigma_out)
            .map_err(|source| write_err(output_path, source))?;
        Ok(())
    }

    fn stage_legacy_average(
        &mut self,
        bins: &[Vec<usize>],
        shape: &StripShape,
        visibility: &VisibilityColumns,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let n = shape.n;
        let corr = shape.corr;
        let out_chans = bins.len();
        let span_start = shape.span_start;
        let span_len = shape.span_len;

        self.flag_out.resize(n * out_chans * corr, false);
        self.legacy_totals.resize(n * out_chans * corr, 0.0);

        for row in 0..n {
            let flag_row = self.row_flags_in[row];
            for (out_c, bin) in bins.iter().enumerate() {
                for c in 0..corr {
                    let total: f64 = if flag_row {
                        0.0
                    } else {
                        bin.iter()
                            .filter(|&&chan| {
                                !self.flag_in[(row * span_len + (chan - span_start)) * corr + c]
                            })
                            .map(|_| 1.0_f64)
                            .sum()
                    };
                    let out_idx = (row * out_chans + out_c) * corr + c;
                    self.legacy_totals[out_idx] = total;
                    self.flag_out[out_idx] = total <= 0.0;
                }
            }
        }

        if let Some(bin) = bins.first().filter(|bin| bin.len() > 1) {
            let width = bin[0].abs_diff(bin[bin.len() - 1]) + 1;
            legacy_split::scale_channel_noise_slices(
                visibility,
                width,
                &mut self.weight_in,
                &mut self.sigma_in,
            );
        }
        legacy_split::align_row_noise_slices(visibility, &mut self.weight_in, &mut self.sigma_in);

        let dims = (n, span_start, span_len, corr);
        for vis in &mut self.vis_cols {
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.flag_in,
                        &self.legacy_totals,
                        bins,
                        dims,
                    );
                    write_session
                        .push_complex32_rows(vis.output_id, &[corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.flag_in,
                        &self.legacy_totals,
                        bins,
                        dims,
                    );
                    write_session
                        .push_f32_rows(vis.output_id, &[corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }

        write_session
            .push_bool_rows(self.flag_id, &[corr, out_chans], n, &self.flag_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.weight_id, &[corr], n, &self.weight_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[corr], n, &self.sigma_in)
            .map_err(|source| write_err(output_path, source))?;
        Ok(())
    }

    fn stage_direct(
        &mut self,
        bins: &[Vec<usize>],
        shape: &StripShape,
        visibility: &VisibilityColumns,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let n = shape.n;
        let corr = shape.corr;
        let out_chans = bins.len();
        let dims = (n, shape.span_start, shape.span_len, corr);

        match self.align_mode {
            ScalarNoiseAlign::None => {}
            ScalarNoiseAlign::Transform => {
                visibility.align_scalar_weights_slices(&mut self.weight_in, &mut self.sigma_in);
            }
            ScalarNoiseAlign::Split => {
                legacy_split::align_row_noise_slices(
                    visibility,
                    &mut self.weight_in,
                    &mut self.sigma_in,
                );
            }
        }

        for vis in &mut self.vis_cols {
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
                    let values: &[Complex32] = if shape.contiguous_unit {
                        input
                    } else {
                        gather_single_channel(input, output, bins, dims, Complex32::default());
                        output
                    };
                    write_session
                        .push_complex32_rows(vis.output_id, &[corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    let values: &[f32] = if shape.contiguous_unit {
                        input
                    } else {
                        gather_single_channel(input, output, bins, dims, 0.0_f32);
                        output
                    };
                    write_session
                        .push_f32_rows(vis.output_id, &[corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }

        let flags: &[bool] = if shape.contiguous_unit {
            &self.flag_in
        } else {
            gather_single_channel(&self.flag_in, &mut self.flag_out, bins, dims, false);
            &self.flag_out
        };
        write_session
            .push_bool_rows(self.flag_id, &[corr, out_chans], n, flags)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.weight_id, &[corr], n, &self.weight_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[corr], n, &self.sigma_in)
            .map_err(|source| write_err(output_path, source))?;
        Ok(())
    }
}

fn average_task_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    (flags, bins): (&[bool], &[Vec<usize>]),
    (bin_flagged, bin_weights): (&[bool], &[[f32; 3]]),
    (weight_in, sigma_in): (&[f32], &[f32]),
    (n, span_start, span_len, corr): (usize, usize, usize, usize),
    kind: WeightKind,
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T>,
{
    let out_chans = bins.len();
    output.resize(n * out_chans * corr, T::default());
    for row in 0..n {
        for c in 0..corr {
            let scalar_w = match kind {
                WeightKind::Observed => weight_from_sigma(sigma_in[row * corr + c]),
                WeightKind::Calibrated => weight_in[row * corr + c],
                WeightKind::Unit => 1.0,
            };
            for (out_c, bin) in bins.iter().enumerate() {
                let row_bin_offset = (row * corr + c) * out_chans + out_c;
                let flagged = bin_flagged[row_bin_offset];
                let normalization = bin_weights[row_bin_offset][kind as usize];
                let out_idx = (row * out_chans + out_c) * corr + c;
                if normalization > 0.0 {
                    let mut sum = T::default();
                    for &chan in bin {
                        let in_idx = (row * span_len + (chan - span_start)) * corr + c;
                        if flags[in_idx] == flagged {
                            sum += input[in_idx] * scalar_w;
                        }
                    }
                    output[out_idx] = sum / normalization;
                } else {
                    output[out_idx] = T::default();
                }
            }
        }
    }
}

fn average_legacy_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    flags: &[bool],
    totals: &[f64],
    bins: &[Vec<usize>],
    (n, span_start, span_len, corr): (usize, usize, usize, usize),
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T>,
{
    let out_chans = bins.len();
    output.resize(n * out_chans * corr, T::default());
    for row in 0..n {
        for (out_c, bin) in bins.iter().enumerate() {
            for c in 0..corr {
                let out_idx = (row * out_chans + out_c) * corr + c;
                let total = totals[out_idx];
                if total <= 0.0 {
                    output[out_idx] = T::default();
                    continue;
                }
                let mut sum = T::default();
                for &chan in bin {
                    let in_idx = (row * span_len + (chan - span_start)) * corr + c;
                    if !flags[in_idx] {
                        sum += input[in_idx] * 1.0_f32;
                    }
                }
                output[out_idx] = sum / (total as f32);
            }
        }
    }
}

fn gather_single_channel<T: Copy>(
    input: &[T],
    output: &mut Vec<T>,
    bins: &[Vec<usize>],
    (n, span_start, span_len, corr): (usize, usize, usize, usize),
    zero: T,
) {
    let out_chans = bins.len();
    output.resize(n * out_chans * corr, zero);
    for row in 0..n {
        for (out_c, bin) in bins.iter().enumerate() {
            let src = (row * span_len + (bin[0] - span_start)) * corr;
            let dst = (row * out_chans + out_c) * corr;
            output[dst..dst + corr].copy_from_slice(&input[src..src + corr]);
        }
    }
}

fn write_err(path: &Path, error: casa_ms::MeasurementSetWriteError) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}
