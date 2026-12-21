// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::BTreeMap;
use std::ops::{AddAssign, Div, Mul, RangeInclusive};

use casa_tables::{TableColumn, TileReadSession};
use num_complex::Complex32;
use rayon::prelude::*;

use super::fast_hanning::{
    self, HanningNoiseInputs, HanningNoiseOutputs, HanningNoiseSource, PARALLEL_ROWS, StripDims,
};
use super::*;

const MIN_STRIP_ROWS: usize = 1_024;
const MAX_STRIP_ROWS: usize = 16_384;
const STRIP_TARGET_BYTES: usize = 32 * 1024 * 1024;
type ChannelBinsMap = BTreeMap<i32, Vec<Vec<usize>>>;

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
    pub(super) has_continuum: bool,
    pub(super) has_polarization: bool,
    pub(super) has_input_view: bool,
    pub(super) float_convolution: bool,
    pub(super) read_spectral_weights: bool,
    pub(super) flag_category_defined: bool,
    pub(super) spectra_source: Vec<&'static str>,
    pub(super) spectra_output: Vec<&'static str>,
    pub(super) fill_standard: bool,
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
    Hanning(HanningNoiseSource),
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
    session: TileReadSession,
}

pub(super) struct FastStripAccessors<'a> {
    flag: TableColumn<'a>,
    uvw: TableColumn<'a>,
    weight: TableColumn<'a>,
    sigma: TableColumn<'a>,
    weight_spec: Option<TableColumn<'a>>,
    sigma_spec: Option<TableColumn<'a>>,
    vis: Vec<TableColumn<'a>>,
    row_tile_hint: Option<usize>,
}

pub(super) struct FastArrayPath {
    mode: FastMode,
    hanning_windows: Vec<RangeInclusive<i32>>,
    align_mode: ScalarNoiseAlign,
    grammar: RowGrammar,
    legacy: bool,
    fill_standard: bool,
    read_weight_spec: bool,
    read_sigma_spec: bool,
    write_weight_spec: Option<ArrayColumnId>,
    write_sigma_spec: Option<ArrayColumnId>,
    vis_bytes_per_sample: usize,
    last_corr: Option<usize>,
    flag_id: ArrayColumnId,
    flag_category_id: ArrayColumnId,
    uvw_id: ArrayColumnId,
    weight_id: ArrayColumnId,
    sigma_id: ArrayColumnId,
    flag_session: TileReadSession,
    uvw_session: TileReadSession,
    weight_session: TileReadSession,
    sigma_session: TileReadSession,
    weight_spec_session: TileReadSession,
    sigma_spec_session: TileReadSession,
    vis_cols: Vec<FastVisCol>,
    flag_in: Vec<bool>,
    flag_out: Vec<bool>,
    uvw_in: Vec<f64>,
    weight_in: Vec<f32>,
    sigma_in: Vec<f32>,
    weight_out: Vec<f32>,
    sigma_out: Vec<f32>,
    w_scalar_out: Vec<f32>,
    s_scalar_out: Vec<f32>,
    weight_spec_in: Vec<f32>,
    sigma_spec_in: Vec<f32>,
    weight_spec_out: Vec<f32>,
    sigma_spec_out: Vec<f32>,
    row_flags_in: Vec<bool>,
    bin_flagged: Vec<bool>,
    bin_weights: Vec<[f32; 3]>,
    legacy_totals: Vec<f64>,
}

struct StripShape {
    dims: StripDims,
    single_channel: bool,
    contiguous_unit: bool,
}

impl FastArrayPath {
    pub(super) fn try_new(
        config: &FastArrayConfig<'_>,
        visibility: &VisibilityColumns,
        write_session: &MeasurementSetWriteSession,
    ) -> Option<Self> {
        let standard_only = |names: &[&'static str]| {
            names
                .iter()
                .all(|&name| name == "WEIGHT_SPECTRUM" || name == "SIGMA_SPECTRUM")
        };
        let has_spectra = !config.spectra_source.is_empty() || !config.spectra_output.is_empty();
        if !config.writes_rows
            || config.copies_per_row != 1
            || config.averaging_time
            || config.has_combination
            || config.has_combined_grid
            || config.has_regrid
            || config.has_legacy_grid
            || config.legacy_direct_band
            || config.has_operation
            || config.has_continuum
            || config.has_polarization
            || config.has_input_view
            || config.float_convolution
            || config.read_spectral_weights
            || config.flag_category_defined
            || !standard_only(&config.spectra_source)
            || !standard_only(&config.spectra_output)
            || ((config.task_average || config.legacy_channel_averaging) && has_spectra)
            || (config.hanning
                && (config.task_average
                    || config.legacy_channel_averaging
                    || config.legacy
                    || config.grammar != RowGrammar::Transform))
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
        let write_weight_spec = config
            .spectra_output
            .contains(&"WEIGHT_SPECTRUM")
            .then(|| write_session.array_column("WEIGHT_SPECTRUM").ok())
            .flatten();
        if config.spectra_output.contains(&"WEIGHT_SPECTRUM") && write_weight_spec.is_none() {
            return None;
        }
        let write_sigma_spec = config
            .spectra_output
            .contains(&"SIGMA_SPECTRUM")
            .then(|| write_session.array_column("SIGMA_SPECTRUM").ok())
            .flatten();
        if config.spectra_output.contains(&"SIGMA_SPECTRUM") && write_sigma_spec.is_none() {
            return None;
        }

        let mut vis_cols = Vec::with_capacity(copies.len());
        let mut vis_bytes_per_sample = 0usize;
        for copy in copies {
            let output_id = write_session.array_column(copy.output.name()).ok()?;
            let buffers = match copy.value_type() {
                StreamedTiledShapeValueType::Complex32 => {
                    vis_bytes_per_sample += std::mem::size_of::<Complex32>();
                    VisBuffers::Complex {
                        input: Vec::new(),
                        output: Vec::new(),
                    }
                }
                StreamedTiledShapeValueType::Float32 => {
                    vis_bytes_per_sample += std::mem::size_of::<f32>();
                    VisBuffers::Float {
                        input: Vec::new(),
                        output: Vec::new(),
                    }
                }
                _ => return None,
            };
            vis_cols.push(FastVisCol {
                source: copy.source,
                output_id,
                buffers,
                session: TileReadSession::new(),
            });
        }

        let has = |source| copies.iter().any(|copy| copy.source == source);
        let mode = if config.hanning {
            use OptionalMainColumn::{CorrectedData, Data, ModelData};
            let source = if has(Data) && has(CorrectedData) {
                HanningNoiseSource::CalibratedAndObserved
            } else if has(CorrectedData) {
                HanningNoiseSource::CalibratedOnly
            } else if has(Data) {
                HanningNoiseSource::ObservedOnly
            } else if has(ModelData) {
                HanningNoiseSource::Unit
            } else {
                HanningNoiseSource::CalibratedOnly
            };
            FastMode::Hanning(source)
        } else if config.task_average {
            use OptionalMainColumn::{CorrectedData, Data, FloatData, LagData, ModelData};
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
            hanning_windows: config.hanning_windows.to_vec(),
            align_mode,
            grammar: config.grammar,
            legacy: config.legacy,
            fill_standard: config.fill_standard,
            read_weight_spec: config.spectra_source.contains(&"WEIGHT_SPECTRUM"),
            read_sigma_spec: config.spectra_source.contains(&"SIGMA_SPECTRUM"),
            write_weight_spec,
            write_sigma_spec,
            vis_bytes_per_sample,
            last_corr: None,
            flag_id,
            flag_category_id,
            uvw_id,
            weight_id,
            sigma_id,
            flag_session: TileReadSession::new(),
            uvw_session: TileReadSession::new(),
            weight_session: TileReadSession::new(),
            sigma_session: TileReadSession::new(),
            weight_spec_session: TileReadSession::new(),
            sigma_spec_session: TileReadSession::new(),
            vis_cols,
            flag_in: Vec::new(),
            flag_out: Vec::new(),
            uvw_in: Vec::new(),
            weight_in: Vec::new(),
            sigma_in: Vec::new(),
            weight_out: Vec::new(),
            sigma_out: Vec::new(),
            w_scalar_out: Vec::new(),
            s_scalar_out: Vec::new(),
            weight_spec_in: Vec::new(),
            sigma_spec_in: Vec::new(),
            weight_spec_out: Vec::new(),
            sigma_spec_out: Vec::new(),
            row_flags_in: Vec::new(),
            bin_flagged: Vec::new(),
            bin_weights: Vec::new(),
            legacy_totals: Vec::new(),
        })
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

    fn strip_row_limit(&self, span_len: usize, row_tile_hint: Option<usize>) -> usize {
        let bytes_per_sample = 1
            + 4 * (usize::from(self.read_weight_spec) + usize::from(self.read_sigma_spec))
            + self.vis_bytes_per_sample;
        let row_bytes = span_len
            .saturating_mul(self.last_corr.unwrap_or(4).max(1))
            .saturating_mul(bytes_per_sample)
            .max(1);
        let raw = (STRIP_TARGET_BYTES / row_bytes).clamp(MIN_STRIP_ROWS, MAX_STRIP_ROWS);
        if let Some(tile) = row_tile_hint.filter(|&t| t <= raw) {
            let aligned = (raw / tile) * tile;
            if aligned >= MIN_STRIP_ROWS {
                return aligned;
            }
        }
        raw
    }

    pub(super) fn stage_batch(
        &mut self,
        (table, accessors): (&Table, &FastStripAccessors<'_>),
        (input_rows, descriptions): (&[usize], &[i32]),
        (ddid_to_spw, channel_bins): (&BTreeMap<i32, i32>, &ChannelBinsMap),
        (correlations, visibility): (Option<&CorrelationSelection>, &VisibilityColumns),
        touched_spws: &mut BTreeSet<i32>,
        (write_session, output_path): (&mut MeasurementSetWriteSession, &Path),
    ) -> Result<usize, MsTransformError> {
        let mut offset = 0;
        while offset < input_rows.len() {
            let ddid = descriptions[offset];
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
            if matches!(self.mode, FastMode::Direct | FastMode::Hanning(_)) && !single_channel {
                break;
            }
            let Some(span_start) = bins.iter().flatten().copied().min() else {
                break;
            };
            let Some(span_end_inc) = bins.iter().flatten().copied().max() else {
                break;
            };
            let span_len = span_end_inc - span_start + 1;
            let strip_limit = self.strip_row_limit(span_len, accessors.row_tile_hint);
            let max_end = (offset + strip_limit).min(input_rows.len());
            let mut strip_end = offset + 1;
            while strip_end < max_end && descriptions[strip_end] == ddid {
                strip_end += 1;
            }
            let contiguous_unit = single_channel
                && span_len == bins.len()
                && bins
                    .iter()
                    .enumerate()
                    .all(|(i, bin)| bin[0] == span_start + i);
            let strip = &input_rows[offset..strip_end];
            let raw_axes = correlations.and_then(|sel| sel.axes(ddid));
            let Some(in_corr) = self.read_and_validate_strip(
                table,
                accessors,
                strip,
                span_start,
                span_len,
                raw_axes,
                matches!(self.mode, FastMode::LegacyAverage) && !single_channel,
            ) else {
                break;
            };
            self.last_corr = Some(in_corr);
            let corr_axes = raw_axes.filter(|axes| {
                !(axes.len() == in_corr && axes.iter().enumerate().all(|(i, &c)| i == c))
            });
            let out_corr = corr_axes.map_or(in_corr, |axes| axes.len());
            let shape = StripShape {
                dims: StripDims {
                    n: strip.len(),
                    span_start,
                    span_len,
                    in_corr,
                    out_corr,
                },
                single_channel,
                contiguous_unit,
            };
            match self.mode {
                FastMode::Hanning(source) => {
                    let smooth_spw = self.hanning_windows.is_empty()
                        || self
                            .hanning_windows
                            .iter()
                            .any(|range| range.contains(&spw_id));
                    if smooth_spw {
                        self.stage_hanning(
                            bins,
                            corr_axes,
                            &shape,
                            source,
                            write_session,
                            output_path,
                        )?
                    } else {
                        self.stage_direct(
                            bins,
                            corr_axes,
                            &shape,
                            visibility,
                            write_session,
                            output_path,
                        )?
                    }
                }
                FastMode::TaskAverage {
                    main,
                    has_data,
                    has_corrected,
                    has_model,
                    propagate_weights,
                } => self.stage_task_average(
                    bins,
                    corr_axes,
                    &shape,
                    (main, has_data, has_corrected, has_model, propagate_weights),
                    write_session,
                    output_path,
                )?,
                FastMode::LegacyAverage if !shape.single_channel => self.stage_legacy_average(
                    bins,
                    corr_axes,
                    &shape,
                    visibility,
                    write_session,
                    output_path,
                )?,
                FastMode::LegacyAverage | FastMode::Direct => self.stage_direct(
                    bins,
                    corr_axes,
                    &shape,
                    visibility,
                    write_session,
                    output_path,
                )?,
            }
            touched_spws.insert(spw_id);
            offset = strip_end;
        }
        Ok(offset)
    }

    #[allow(clippy::too_many_arguments)]
    fn read_and_validate_strip(
        &mut self,
        table: &Table,
        accessors: &FastStripAccessors<'_>,
        strip: &[usize],
        span_start: usize,
        span_len: usize,
        corr_axes: Option<&[usize]>,
        need_row_flags: bool,
    ) -> Option<usize> {
        let n = strip.len();
        let flag_shape = accessors
            .flag
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                strip,
                span_start,
                span_len,
                SelectedArray2DCellsMut::RowChannelBool(&mut self.flag_in),
                &mut self.flag_session,
            )
            .ok()??;
        let corr = flag_shape.axis0_count;
        if corr == 0
            || flag_shape.row_count != n
            || flag_shape.channel_count != span_len
            || self.flag_in.len() != n * span_len * corr
            || corr_axes.is_some_and(|axes| axes.is_empty() || axes.iter().any(|&c| c >= corr))
        {
            return None;
        }

        let uvw_shape = accessors
            .uvw
            .fill_array_cells_1d_typed_uncached_with_session(
                strip,
                SelectedArray1DCellsMut::Float64(&mut self.uvw_in),
                &mut self.uvw_session,
            )
            .ok()?;
        if uvw_shape.row_count != n || uvw_shape.axis0_count != 3 || self.uvw_in.len() != n * 3 {
            return None;
        }

        for (col, buf, session) in [
            (
                &accessors.weight,
                &mut self.weight_in,
                &mut self.weight_session,
            ),
            (
                &accessors.sigma,
                &mut self.sigma_in,
                &mut self.sigma_session,
            ),
        ] {
            let shape = col
                .fill_array_cells_1d_typed_uncached_with_session(
                    strip,
                    SelectedArray1DCellsMut::Float32(buf),
                    session,
                )
                .ok()?;
            if shape.row_count != n || shape.axis0_count != corr || buf.len() != n * corr {
                return None;
            }
        }

        for (col, buf, session) in [
            (
                accessors.weight_spec.as_ref(),
                &mut self.weight_spec_in,
                &mut self.weight_spec_session,
            ),
            (
                accessors.sigma_spec.as_ref(),
                &mut self.sigma_spec_in,
                &mut self.sigma_spec_session,
            ),
        ] {
            let Some(col) = col else { continue };
            let shape = col
                .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                    strip,
                    span_start,
                    span_len,
                    SelectedArray2DCellsMut::RowChannelFloat32(buf),
                    session,
                )
                .ok()??;
            if shape.row_count != n
                || shape.axis0_count != corr
                || shape.channel_count != span_len
                || buf.len() != n * span_len * corr
            {
                return None;
            }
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

        for (vis, col) in self.vis_cols.iter_mut().zip(&accessors.vis) {
            let shape = col
                .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                    strip,
                    span_start,
                    span_len,
                    vis.buffers.input_cells_mut(),
                    &mut vis.session,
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

    fn selected_scalar_noise<'a>(
        &'a mut self,
        corr_axes: Option<&[usize]>,
        n: usize,
        in_corr: usize,
    ) -> (&'a mut [f32], &'a mut [f32]) {
        if let Some(axes) = corr_axes {
            fast_hanning::gather_1d_strip(
                &self.weight_in,
                &mut self.weight_out,
                axes,
                n,
                in_corr,
                0.0,
            );
            fast_hanning::gather_1d_strip(
                &self.sigma_in,
                &mut self.sigma_out,
                axes,
                n,
                in_corr,
                0.0,
            );
            (&mut self.weight_out, &mut self.sigma_out)
        } else {
            (&mut self.weight_in, &mut self.sigma_in)
        }
    }

    fn stage_hanning(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        shape: &StripShape,
        source: HanningNoiseSource,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        let dims = shape.dims;
        let out_chans = bins.len();
        if let Some(axes) = corr_axes {
            fast_hanning::gather_1d_strip(
                &self.weight_in,
                &mut self.weight_out,
                axes,
                dims.n,
                dims.in_corr,
                0.0,
            );
            fast_hanning::gather_1d_strip(
                &self.sigma_in,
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
            (&self.weight_in[..], &self.sigma_in[..])
        };
        let inputs = HanningNoiseInputs {
            scalar_weight,
            scalar_sigma,
            weight_spec: self
                .read_weight_spec
                .then_some(self.weight_spec_in.as_slice()),
            sigma_spec: self
                .read_sigma_spec
                .then_some(self.sigma_spec_in.as_slice()),
            flags: &self.flag_in,
            bins,
            corr_axes,
            dims,
            source,
        };
        let mut outputs = HanningNoiseOutputs {
            weight: &mut self.w_scalar_out,
            sigma: &mut self.s_scalar_out,
            weight_spec: &mut self.weight_spec_out,
            sigma_spec: &mut self.sigma_spec_out,
        };
        fast_hanning::hanning_filter_noise_strip(&inputs, &mut outputs);

        for vis in &mut self.vis_cols {
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
                    fast_hanning::hanning_smooth_strip(
                        input,
                        output,
                        bins,
                        corr_axes,
                        dims,
                        Complex32::default(),
                    );
                    write_session
                        .push_complex32_rows(
                            vis.output_id,
                            &[dims.out_corr, out_chans],
                            dims.n,
                            output,
                        )
                        .map_err(|err| write_err(output_path, err))?;
                }
                VisBuffers::Float { input, output } => {
                    fast_hanning::hanning_smooth_strip(
                        input, output, bins, corr_axes, dims, 0.0_f32,
                    );
                    write_session
                        .push_f32_rows(vis.output_id, &[dims.out_corr, out_chans], dims.n, output)
                        .map_err(|err| write_err(output_path, err))?;
                }
            }
        }
        fast_hanning::hanning_flag_strip(&self.flag_in, &mut self.flag_out, bins, corr_axes, dims);
        write_session
            .push_bool_rows(
                self.flag_id,
                &[dims.out_corr, out_chans],
                dims.n,
                &self.flag_out,
            )
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_undefined_rows(self.flag_category_id, dims.n)
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], dims.n, &self.uvw_in)
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f32_rows(self.weight_id, &[dims.out_corr], dims.n, &self.w_scalar_out)
            .map_err(|err| write_err(output_path, err))?;
        write_session
            .push_f32_rows(self.sigma_id, &[dims.out_corr], dims.n, &self.s_scalar_out)
            .map_err(|err| write_err(output_path, err))?;
        for (col_id, values) in [
            (self.write_weight_spec, &self.weight_spec_out),
            (self.write_sigma_spec, &self.sigma_spec_out),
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
        let dims = shape.dims;
        let out_chans = bins.len();
        let out_corr = dims.out_corr;
        let (n, in_corr) = (dims.n, dims.in_corr);
        self.flag_out.resize(n * out_chans * out_corr, false);
        self.weight_out.resize(n * out_corr, 0.0);
        self.sigma_out.resize(n * out_corr, 0.0);
        self.bin_flagged.resize(n * out_corr * out_chans, false);
        self.bin_weights.resize(n * out_corr * out_chans, [0.0; 3]);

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

        type TaskAvgRow<'a> = (
            (
                ((&'a mut [bool], &'a mut [f32]), &'a mut [f32]),
                &'a mut [bool],
            ),
            &'a mut [[f32; 3]],
        );
        let in_row_len = dims.span_len * in_corr;
        let out_row_len = out_chans * out_corr;
        let run_row =
            |(row, ((((f_out, w_out), s_out), bf_out), bw_out)): (usize, TaskAvgRow<'_>)| {
                let f_in = &self.flag_in[row * in_row_len..(row + 1) * in_row_len];
                for c in 0..out_corr {
                    let in_c = corr_axes.map_or(c, |axes| axes[c]);
                    let obs_w = weight_from_sigma(self.sigma_in[row * in_corr + in_c]);
                    let cal_w = self.weight_in[row * in_corr + in_c];
                    let mut sums_w = [0.0_f32; 2];
                    let mut counts_w = [0_usize; 2];
                    let mut sums_s = [0.0_f32; 2];
                    for (out_c, bin) in bins.iter().enumerate() {
                        let row_bin_offset = c * out_chans + out_c;
                        let flagged = bin
                            .iter()
                            .all(|&chan| f_in[(chan - dims.span_start) * in_corr + in_c]);
                        let mut weights = [0.0_f32; 3];
                        for &chan in bin {
                            if f_in[(chan - dims.span_start) * in_corr + in_c] == flagged {
                                weights[WeightKind::Observed as usize] += obs_w;
                                weights[WeightKind::Calibrated as usize] += cal_w;
                                weights[WeightKind::Unit as usize] += 1.0;
                            }
                        }
                        bf_out[row_bin_offset] = flagged;
                        bw_out[row_bin_offset] = weights;
                        let main_w = weights[main_kind as usize];
                        f_out[out_c * out_corr + c] = flagged || main_w <= 0.0 || main_w.is_nan();
                        let idx = usize::from(flagged);
                        sums_w[idx] += weights[w_kind as usize];
                        sums_s[idx] += sigma_from_weight(weights[var_kind as usize]);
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
                .zip(self.bin_flagged.par_chunks_exact_mut(out_corr * out_chans))
                .zip(self.bin_weights.par_chunks_exact_mut(out_corr * out_chans))
                .enumerate()
                .for_each(run_row);
        } else {
            self.flag_out
                .chunks_exact_mut(out_row_len)
                .zip(self.weight_out.chunks_exact_mut(out_corr))
                .zip(self.sigma_out.chunks_exact_mut(out_corr))
                .zip(self.bin_flagged.chunks_exact_mut(out_corr * out_chans))
                .zip(self.bin_weights.chunks_exact_mut(out_corr * out_chans))
                .enumerate()
                .for_each(run_row);
        }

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
                        (&self.flag_in, bins, corr_axes),
                        (&self.bin_flagged, &self.bin_weights),
                        (&self.weight_in, &self.sigma_in),
                        dims,
                        kind,
                    );
                    write_session
                        .push_complex32_rows(vis.output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    average_task_vis(
                        input,
                        output,
                        (&self.flag_in, bins, corr_axes),
                        (&self.bin_flagged, &self.bin_weights),
                        (&self.weight_in, &self.sigma_in),
                        dims,
                        kind,
                    );
                    write_session
                        .push_f32_rows(vis.output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }
        write_session
            .push_bool_rows(self.flag_id, &[out_corr, out_chans], n, &self.flag_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.weight_id, &[out_corr], n, &self.weight_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[out_corr], n, &self.sigma_out)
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
            let flag_row = self.row_flags_in[row];
            let f_in = &self.flag_in[row * in_row_len..(row + 1) * in_row_len];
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

        for vis in &mut self.vis_cols {
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.flag_in,
                        &self.legacy_totals,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_complex32_rows(vis.output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    average_legacy_vis(
                        input,
                        output,
                        &self.flag_in,
                        &self.legacy_totals,
                        bins,
                        corr_axes,
                        dims,
                    );
                    write_session
                        .push_f32_rows(vis.output_id, &[out_corr, out_chans], n, output)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }
        write_session
            .push_bool_rows(self.flag_id, &[out_corr, out_chans], n, &self.flag_out)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        let (w_slice, s_slice) = if corr_axes.is_some() {
            (&self.weight_out[..], &self.sigma_out[..])
        } else {
            (&self.weight_in[..], &self.sigma_in[..])
        };
        write_session
            .push_f32_rows(self.weight_id, &[out_corr], n, w_slice)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[out_corr], n, s_slice)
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

        let align_mode = self.align_mode;
        let (weights, sigmas) = self.selected_scalar_noise(corr_axes, n, in_corr);
        match align_mode {
            ScalarNoiseAlign::None => {}
            ScalarNoiseAlign::Transform => {
                visibility.align_scalar_weights_slices(weights, sigmas);
            }
            ScalarNoiseAlign::Split => {
                legacy_split::align_row_noise_slices(visibility, weights, sigmas);
            }
        }

        for vis in &mut self.vis_cols {
            match &mut vis.buffers {
                VisBuffers::Complex { input, output } => {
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
                        .push_complex32_rows(vis.output_id, &[out_corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
                VisBuffers::Float { input, output } => {
                    let values: &[f32] = if zero_copy {
                        input
                    } else {
                        fast_hanning::gather_2d_strip(
                            input, output, bins, corr_axes, dims, 0.0_f32,
                        );
                        output
                    };
                    write_session
                        .push_f32_rows(vis.output_id, &[out_corr, out_chans], n, values)
                        .map_err(|source| write_err(output_path, source))?;
                }
            }
        }

        let flags: &[bool] = if zero_copy {
            &self.flag_in
        } else {
            fast_hanning::gather_2d_strip(
                &self.flag_in,
                &mut self.flag_out,
                bins,
                corr_axes,
                dims,
                false,
            );
            &self.flag_out
        };
        write_session
            .push_bool_rows(self.flag_id, &[out_corr, out_chans], n, flags)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_undefined_rows(self.flag_category_id, n)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f64_rows(self.uvw_id, &[3], n, &self.uvw_in)
            .map_err(|source| write_err(output_path, source))?;
        let (w_slice, s_slice) = if corr_axes.is_some() {
            (&self.weight_out[..], &self.sigma_out[..])
        } else {
            (&self.weight_in[..], &self.sigma_in[..])
        };
        write_session
            .push_f32_rows(self.weight_id, &[out_corr], n, w_slice)
            .map_err(|source| write_err(output_path, source))?;
        write_session
            .push_f32_rows(self.sigma_id, &[out_corr], n, s_slice)
            .map_err(|source| write_err(output_path, source))?;

        self.write_direct_spectra(
            bins,
            corr_axes,
            dims,
            zero_copy,
            visibility.corrected_becomes_data(),
            write_session,
            output_path,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn write_direct_spectra(
        &mut self,
        bins: &[Vec<usize>],
        corr_axes: Option<&[usize]>,
        dims: StripDims,
        zero_copy: bool,
        corrected_becomes_data: bool,
        write_session: &mut MeasurementSetWriteSession,
        output_path: &Path,
    ) -> Result<(), MsTransformError> {
        if self.write_weight_spec.is_none() && self.write_sigma_spec.is_none() {
            return Ok(());
        }
        let out_chans = bins.len();
        if self.grammar == RowGrammar::Transform && !self.legacy {
            if self.fill_standard {
                let (w_slice, s_slice) = if corr_axes.is_some() {
                    (&self.weight_out[..], &self.sigma_out[..])
                } else {
                    (&self.weight_in[..], &self.sigma_in[..])
                };
                fast_hanning::build_unaveraged_spectra(
                    w_slice,
                    s_slice,
                    self.read_weight_spec
                        .then_some(self.weight_spec_in.as_slice()),
                    self.read_sigma_spec
                        .then_some(self.sigma_spec_in.as_slice()),
                    bins,
                    corr_axes,
                    dims,
                    corrected_becomes_data,
                    &mut self.weight_spec_out,
                    &mut self.sigma_spec_out,
                );
                for (id, buf) in [
                    (self.write_weight_spec, &self.weight_spec_out),
                    (self.write_sigma_spec, &self.sigma_spec_out),
                ] {
                    if let Some(id) = id {
                        write_session
                            .push_f32_rows(id, &[dims.out_corr, out_chans], dims.n, buf)
                            .map_err(|source| write_err(output_path, source))?;
                    }
                }
            } else {
                for id in [self.write_weight_spec, self.write_sigma_spec]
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
                self.write_weight_spec,
                self.read_weight_spec,
                &self.weight_spec_in,
                &mut self.weight_spec_out,
            ),
            (
                self.write_sigma_spec,
                self.read_sigma_spec,
                &self.sigma_spec_in,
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

fn average_task_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    (flags, bins, corr_axes): (&[bool], &[Vec<usize>], Option<&[usize]>),
    (bin_flagged, bin_weights): (&[bool], &[[f32; 3]]),
    (weight_in, sigma_in): (&[f32], &[f32]),
    dims: StripDims,
    kind: WeightKind,
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T> + Send + Sync,
{
    let out_chans = bins.len();
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * dims.out_corr;
    let bin_row_len = dims.out_corr * out_chans;
    output.resize(dims.n * out_row_len, T::default());
    let run_row = |(row, out_row): (usize, &mut [T])| {
        let in_row = &input[row * in_row_len..(row + 1) * in_row_len];
        let f_row = &flags[row * in_row_len..(row + 1) * in_row_len];
        let bf_row = &bin_flagged[row * bin_row_len..(row + 1) * bin_row_len];
        let bw_row = &bin_weights[row * bin_row_len..(row + 1) * bin_row_len];
        for c in 0..dims.out_corr {
            let in_c = corr_axes.map_or(c, |axes| axes[c]);
            let scalar_w = match kind {
                WeightKind::Observed => weight_from_sigma(sigma_in[row * dims.in_corr + in_c]),
                WeightKind::Calibrated => weight_in[row * dims.in_corr + in_c],
                WeightKind::Unit => 1.0,
            };
            for (out_c, bin) in bins.iter().enumerate() {
                let row_bin_offset = c * out_chans + out_c;
                let flagged = bf_row[row_bin_offset];
                let normalization = bw_row[row_bin_offset][kind as usize];
                let out_idx = out_c * dims.out_corr + c;
                if normalization > 0.0 {
                    let mut sum = T::default();
                    for &chan in bin {
                        let in_idx = (chan - dims.span_start) * dims.in_corr + in_c;
                        if f_row[in_idx] == flagged {
                            sum += in_row[in_idx] * scalar_w;
                        }
                    }
                    out_row[out_idx] = sum / normalization;
                } else {
                    out_row[out_idx] = T::default();
                }
            }
        }
    };
    if dims.n >= PARALLEL_ROWS {
        output
            .par_chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    } else {
        output
            .chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    }
}

fn average_legacy_vis<T>(
    input: &[T],
    output: &mut Vec<T>,
    flags: &[bool],
    totals: &[f64],
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    dims: StripDims,
) where
    T: Copy + Default + AddAssign + Mul<f32, Output = T> + Div<f32, Output = T> + Send + Sync,
{
    let out_chans = bins.len();
    let in_row_len = dims.span_len * dims.in_corr;
    let out_row_len = out_chans * dims.out_corr;
    output.resize(dims.n * out_row_len, T::default());
    let run_row = |(row, out_row): (usize, &mut [T])| {
        let in_row = &input[row * in_row_len..(row + 1) * in_row_len];
        let f_row = &flags[row * in_row_len..(row + 1) * in_row_len];
        let tot_row = &totals[row * out_row_len..(row + 1) * out_row_len];
        for (out_c, bin) in bins.iter().enumerate() {
            for c in 0..dims.out_corr {
                let in_c = corr_axes.map_or(c, |axes| axes[c]);
                let out_idx = out_c * dims.out_corr + c;
                let total = tot_row[out_idx];
                if total <= 0.0 {
                    out_row[out_idx] = T::default();
                    continue;
                }
                let mut sum = T::default();
                for &chan in bin {
                    let in_idx = (chan - dims.span_start) * dims.in_corr + in_c;
                    if !f_row[in_idx] {
                        sum += in_row[in_idx] * 1.0_f32;
                    }
                }
                out_row[out_idx] = sum / (total as f32);
            }
        }
    };
    if dims.n >= PARALLEL_ROWS {
        output
            .par_chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    } else {
        output
            .chunks_exact_mut(out_row_len)
            .enumerate()
            .for_each(run_row);
    }
}

fn write_err(path: &Path, error: casa_ms::MeasurementSetWriteError) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: error.to_string(),
    }
}
