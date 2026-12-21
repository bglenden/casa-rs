// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed block reading and bounded-memory series sinks for streamed PlotMS figures.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::ops::Range;

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::MeasurementSet;
use casa_ms::SubTable;
use casa_ms::columns::frequency_columns::ChanFreqColumn;
use casa_mstransform::{PlotTimeGroups, WeightKind};
use ndarray::ArrayD;

use super::plotms_columns;
use super::time_spectra_spectral::{
    BucketCols, ChannelShape, DENSE_BUCKET_LIMIT, MetaColumns, ScopeDims, TimeBounds,
    batch_slot_budget, order_groups_by_panel,
};
use super::{
    ComplexGrid, FloatGrid, MsDataColumn, MsExploreSpec, MsPlotSpec, MsScatterPanelPayload,
    MsScatterSeries, PlotMsInput, SelectedArrayColumn, SigmaSpectrumColumn,
    VisibilityColumnProjection, WeightSpectrumColumn, complex_grid_from_array, float_axis_values,
    float_grid_from_array, iteration_group, parse_correlation_selector,
    plot_channel_bins_for_window, scalar_values_to_grid, scatter_metadata,
    select_correlation_slots, selected_bool_values, selected_i32_values,
    selected_plot_weight_spectrum, time_average_bucket,
};
use crate::{PlotArrayDtype, PlotLayerData, PlotPayloadWriter, plot_array_view};

pub(super) const STREAM_BLOCK_ROWS: usize = 4_096;
const STREAM_BLOCK_DATA_BYTES: usize = 64 * 1024 * 1024;
const SERIES_BUFFER_BYTES: usize = 256 * 1024;

/// Bounded block row count keeping packed `DATA` reads near ~64 MiB while
/// remaining within `[64, STREAM_BLOCK_ROWS]`.
pub(super) fn stream_block_rows(n_corr: usize, n_chan: usize) -> usize {
    let bytes_per_row = n_corr
        .saturating_mul(n_chan)
        .saturating_mul(size_of::<Complex32>())
        .max(1);
    (STREAM_BLOCK_DATA_BYTES / bytes_per_row).clamp(64, STREAM_BLOCK_ROWS)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DerivedOp {
    VectorResidual,
    VectorRatio,
}

impl DerivedOp {
    pub(super) fn from_column(col: MsDataColumn) -> Option<Self> {
        match col {
            MsDataColumn::DataMinusModel | MsDataColumn::CorrectedMinusModel => {
                Some(Self::VectorResidual)
            }
            MsDataColumn::DataDivModel | MsDataColumn::CorrectedDivModel => Some(Self::VectorRatio),
            _ => None,
        }
    }

    pub(super) fn to_projection(self) -> VisibilityColumnProjection {
        match self {
            Self::VectorResidual => VisibilityColumnProjection::VectorResidual,
            Self::VectorRatio => VisibilityColumnProjection::VectorRatio,
        }
    }

    /// Combine `(obs, model)` before averaging (non-`extended_derived` path), matching
    /// `PreparedSelectedDataSource::row(..., project_plotms_columns = false, ...)`.
    #[inline]
    pub(super) fn combine_pre_average(self, obs: Complex64, model: Complex64) -> Complex64 {
        match self {
            Self::VectorResidual => obs - model,
            Self::VectorRatio => {
                if model == Complex64::new(0.0, 0.0) {
                    Complex64::new(f64::NAN, f64::NAN)
                } else {
                    obs / model
                }
            }
        }
    }
}

pub(super) fn is_streamable_column(
    ms: &MeasurementSet,
    col: MsDataColumn,
    input: &PlotMsInput<'_>,
) -> bool {
    let has = |name: &str| {
        ms.main_table()
            .schema()
            .is_some_and(|s| s.contains_column(name))
    };
    match col {
        MsDataColumn::Data | MsDataColumn::Corrected => true,
        MsDataColumn::DataMinusModel | MsDataColumn::DataDivModel => {
            input.models.is_none() && has("DATA") && has("MODEL_DATA")
        }
        MsDataColumn::CorrectedMinusModel | MsDataColumn::CorrectedDivModel => {
            input.models.is_none() && has("CORRECTED_DATA") && has("MODEL_DATA")
        }
        _ => false,
    }
}

pub(super) struct PackedVis {
    pub(super) data: ArrayD<Complex32>,
    pub(super) model: Option<ArrayD<Complex32>>,
    pub(super) flags: ArrayD<bool>,
    pub(super) weight_spectrum: Option<ArrayD<f32>>,
    pub(super) sigma_spectrum: Option<ArrayD<f32>>,
    pub(super) weights: Vec<Option<ArrayValue>>,
    pub(super) sigmas: Vec<Option<ArrayValue>>,
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
}

#[derive(Default)]
pub(super) struct RowWeightBufs {
    pub(super) calibrated: Vec<f32>,
    pub(super) observed: Vec<f32>,
}

impl RowWeightBufs {
    pub(super) fn load(&mut self, vis: &PackedVis, r_idx: usize) -> Result<(), String> {
        if !vis.weights.is_empty() {
            extract_weight_slice(
                vis.weights[r_idx].as_ref(),
                vis.n_corr,
                false,
                &mut self.calibrated,
            )?;
        }
        if !vis.sigmas.is_empty() {
            extract_weight_slice(
                vis.sigmas[r_idx].as_ref(),
                vis.n_corr,
                true,
                &mut self.observed,
            )?;
        }
        Ok(())
    }

    #[inline]
    pub(super) fn scalar_weight(&self, kind: WeightKind, corr: usize) -> f32 {
        match kind {
            WeightKind::Calibrated => self.calibrated[corr],
            WeightKind::Observed => self.observed[corr],
            WeightKind::Unit => 1.0,
        }
    }

    #[inline]
    pub(super) fn sample_weight(
        &self,
        kind: WeightKind,
        w_spec: Option<&[f32]>,
        s_spec: Option<&[f32]>,
        idx: usize,
        corr: usize,
    ) -> f32 {
        match kind {
            WeightKind::Unit => 1.0,
            WeightKind::Calibrated => w_spec.map_or(self.calibrated[corr], |spec| spec[idx]),
            WeightKind::Observed => s_spec.map_or(self.observed[corr], |spec| {
                casa_mstransform::weight_from_sigma(spec[idx])
            }),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct BlockColumns {
    pub(super) data: &'static str,
    pub(super) model: Option<&'static str>,
    pub(super) need_calibrated: bool,
    pub(super) need_observed: bool,
    pub(super) use_spectra: bool,
    pub(super) has_weight_spectrum: bool,
    pub(super) has_sigma_spectrum: bool,
}

impl BlockColumns {
    pub(super) fn new(
        ms: &MeasurementSet,
        data: &'static str,
        model: Option<&'static str>,
        kinds: &[WeightKind],
        use_spectra: bool,
    ) -> Self {
        let table = ms.main_table();
        let need_calibrated = kinds.contains(&WeightKind::Calibrated);
        let need_observed = kinds.contains(&WeightKind::Observed);
        let has_weight_spectrum =
            use_spectra && need_calibrated && WeightSpectrumColumn::new(table).is_ok();
        let has_sigma_spectrum =
            use_spectra && need_observed && SigmaSpectrumColumn::new(table).is_ok();
        Self {
            data,
            model,
            need_calibrated,
            need_observed,
            use_spectra,
            has_weight_spectrum,
            has_sigma_spectrum,
        }
    }
}

pub(super) enum BlockVis {
    Packed(Box<PackedVis>),
    Fallback { rows: Vec<usize> },
}

fn read_optional_packed_f32(
    table: &casa_tables::Table,
    col: &str,
    rows: &[usize],
    expected_shape: [usize; 3],
    expected_strides: [isize; 3],
) -> Result<Result<Option<ArrayD<f32>>, ()>, String> {
    let arr = table
        .column_accessor(col)
        .and_then(|c| c.packed_2d_cells_uncached(rows))
        .map_err(|e| e.to_string())?;
    match arr {
        None => Ok(Ok(None)),
        Some(ArrayValue::Float32(spec))
            if spec.shape() == expected_shape
                && spec.strides() == expected_strides
                && spec.as_slice_memory_order().is_some() =>
        {
            Ok(Ok(Some(spec)))
        }
        Some(_) => Ok(Err(())),
    }
}

impl BlockVis {
    pub(super) fn read(
        ms: &MeasurementSet,
        cols: BlockColumns,
        rows: &[usize],
        n_corr: usize,
        n_chan: usize,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let expected_shape = [n_corr, n_chan, rows.len()];
        let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
        let data_arr = table
            .column_accessor(cols.data)
            .and_then(|c| c.packed_2d_cells_uncached(rows))
            .map_err(|e| e.to_string())?;
        let flag_arr = table
            .column_accessor("FLAG")
            .and_then(|c| c.packed_2d_cells_uncached(rows))
            .map_err(|e| e.to_string())?;
        let (Some(ArrayValue::Complex32(data)), Some(ArrayValue::Bool(flags))) =
            (data_arr, flag_arr)
        else {
            return Ok(Self::Fallback {
                rows: rows.to_vec(),
            });
        };
        let valid_layout = data.shape() == expected_shape
            && flags.shape() == expected_shape
            && data.strides() == expected_strides
            && flags.strides() == expected_strides
            && data.as_slice_memory_order().is_some()
            && flags.as_slice_memory_order().is_some();
        if !valid_layout {
            return Ok(Self::Fallback {
                rows: rows.to_vec(),
            });
        }
        let model = match cols.model {
            Some(col) => {
                let arr = table
                    .column_accessor(col)
                    .and_then(|c| c.packed_2d_cells_uncached(rows))
                    .map_err(|e| e.to_string())?;
                match arr {
                    Some(ArrayValue::Complex32(m))
                        if m.shape() == expected_shape
                            && m.strides() == expected_strides
                            && m.as_slice_memory_order().is_some() =>
                    {
                        Some(m)
                    }
                    _ => {
                        return Ok(Self::Fallback {
                            rows: rows.to_vec(),
                        });
                    }
                }
            }
            None => None,
        };
        let weight_spectrum = if cols.has_weight_spectrum {
            match read_optional_packed_f32(
                table,
                "WEIGHT_SPECTRUM",
                rows,
                expected_shape,
                expected_strides,
            )? {
                Ok(spec) => spec,
                Err(()) => {
                    return Ok(Self::Fallback {
                        rows: rows.to_vec(),
                    });
                }
            }
        } else {
            None
        };
        let sigma_spectrum = if cols.has_sigma_spectrum {
            match read_optional_packed_f32(
                table,
                "SIGMA_SPECTRUM",
                rows,
                expected_shape,
                expected_strides,
            )? {
                Ok(spec) => spec,
                Err(()) => {
                    return Ok(Self::Fallback {
                        rows: rows.to_vec(),
                    });
                }
            }
        } else {
            None
        };
        let weights = if cols.need_calibrated {
            table
                .column_accessor("WEIGHT")
                .and_then(|c| c.array_cells_owned_uncached(rows))
                .map_err(|e| e.to_string())?
        } else {
            Vec::new()
        };
        let sigmas = if cols.need_observed {
            table
                .column_accessor("SIGMA")
                .and_then(|c| c.array_cells_owned_uncached(rows))
                .map_err(|e| e.to_string())?
        } else {
            Vec::new()
        };
        Ok(Self::Packed(Box::new(PackedVis {
            data,
            model,
            flags,
            weight_spectrum,
            sigma_spectrum,
            weights,
            sigmas,
            n_corr,
            n_chan,
        })))
    }
}

pub(super) fn read_block_uvw(ms: &MeasurementSet, rows: &[usize]) -> Result<Vec<[f64; 3]>, String> {
    let cells = ms
        .main_table()
        .column_accessor("UVW")
        .and_then(|c| c.array_cells_owned_uncached(rows))
        .map_err(|e| e.to_string())?;
    cells
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(cell, row)| match cell {
            Some(ArrayValue::Float64(arr)) => {
                let slice = arr
                    .as_slice()
                    .ok_or_else(|| format!("non-contiguous UVW cell at row {row}"))?;
                if slice.len() != 3 {
                    return Err(format!("expected UVW[3] at row {row}, got {}", slice.len()));
                }
                Ok([slice[0], slice[1], slice[2]])
            }
            _ => Err(format!("missing DOUBLE UVW cell at row {row}")),
        })
        .collect()
}

pub(super) fn extract_weight_slice(
    cell: Option<&ArrayValue>,
    n_corr: usize,
    observed: bool,
    out: &mut Vec<f32>,
) -> Result<(), String> {
    out.clear();
    let Some(cell) = cell else {
        return Err("missing PlotMS WEIGHT/SIGMA cell".into());
    };
    let values = float_axis_values(cell, n_corr, if observed { "SIGMA" } else { "WEIGHT" })?;
    for v in values {
        let w = if observed {
            casa_mstransform::weight_from_sigma(v as f32)
        } else {
            v as f32
        };
        out.push(w);
    }
    Ok(())
}

pub(super) fn physical_data_column(ms: &MeasurementSet, col: MsDataColumn) -> &'static str {
    match col {
        MsDataColumn::Corrected
        | MsDataColumn::CorrectedMinusModel
        | MsDataColumn::CorrectedDivModel
            if ms
                .main_table()
                .schema()
                .is_some_and(|s| s.contains_column("CORRECTED_DATA")) =>
        {
            "CORRECTED_DATA"
        }
        _ => "DATA",
    }
}

pub(super) struct FallbackReader<'a> {
    pub(super) data: SelectedArrayColumn<'a>,
    pub(super) model: Option<SelectedArrayColumn<'a>>,
    pub(super) flags: SelectedArrayColumn<'a>,
    pub(super) weight: Option<SelectedArrayColumn<'a>>,
    pub(super) sigma: Option<SelectedArrayColumn<'a>>,
    pub(super) weight_spectrum: Option<SelectedArrayColumn<'a>>,
    pub(super) sigma_spectrum: Option<SelectedArrayColumn<'a>>,
}

impl<'a> FallbackReader<'a> {
    pub(super) fn new(
        ms: &'a MeasurementSet,
        cols: BlockColumns,
        rows: &[usize],
        input: &PlotMsInput<'a>,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let model = cols
            .model
            .map(|name| SelectedArrayColumn::load(table, name, rows))
            .transpose()?;
        let weight = cols
            .need_calibrated
            .then(|| SelectedArrayColumn::load(table, "WEIGHT", rows))
            .transpose()?;
        let sigma = cols
            .need_observed
            .then(|| SelectedArrayColumn::load(table, "SIGMA", rows))
            .transpose()?;
        let weight_spectrum = if cols.use_spectra && cols.need_calibrated {
            selected_plot_weight_spectrum(ms, rows, Some(input))?
        } else {
            None
        };
        let sigma_spectrum = if cols.use_spectra && cols.need_observed {
            SigmaSpectrumColumn::new(table)
                .ok()
                .map(|_| SelectedArrayColumn::load(table, "SIGMA_SPECTRUM", rows))
                .transpose()?
        } else {
            None
        };
        Ok(Self {
            data: SelectedArrayColumn::load(table, cols.data, rows)?,
            model,
            flags: SelectedArrayColumn::load(table, "FLAG", rows)?,
            weight,
            sigma,
            weight_spectrum,
            sigma_spectrum,
        })
    }

    pub(super) fn row_data(&self, slot: usize) -> Result<ComplexGrid, String> {
        complex_grid_from_array(&*self.data.get(slot)?)
    }

    pub(super) fn row_model(&self, slot: usize) -> Result<Option<ComplexGrid>, String> {
        self.model
            .as_ref()
            .map(|col| complex_grid_from_array(&*col.get(slot)?))
            .transpose()
    }

    pub(super) fn row_weights(
        &self,
        slot: usize,
        kind: WeightKind,
        n_corr: usize,
        n_chan: usize,
    ) -> Result<Option<FloatGrid>, String> {
        let (spectrum, scalar, observed) = match kind {
            WeightKind::Unit => return Ok(None),
            WeightKind::Calibrated => (self.weight_spectrum.as_ref(), self.weight.as_ref(), false),
            WeightKind::Observed => (self.sigma_spectrum.as_ref(), self.sigma.as_ref(), true),
        };
        let scalar = scalar.ok_or_else(|| "missing PlotMS scalar weight column".to_string())?;
        let grid = if let Some(column) = spectrum {
            if let Ok(cell) = column.get(slot) {
                float_grid_from_array(&cell, column.column)?
            } else {
                let values = float_axis_values(&*scalar.get(slot)?, n_corr, scalar.column)?;
                scalar_values_to_grid(&values, n_chan)
            }
        } else {
            let values = float_axis_values(&*scalar.get(slot)?, n_corr, scalar.column)?;
            scalar_values_to_grid(&values, n_chan)
        };
        if grid.corr_count != n_corr || grid.chan_count != n_chan {
            return Err("PlotMS weight shape mismatch".into());
        }
        Ok(Some(if observed {
            plotms_columns::inverse_variance(&grid)
        } else {
            grid
        }))
    }

    pub(super) fn row_scalar_weights(
        &self,
        slot: usize,
        kind: WeightKind,
        n_corr: usize,
        out: &mut Vec<f32>,
    ) -> Result<(), String> {
        match kind {
            WeightKind::Unit => {
                out.clear();
                out.resize(n_corr, 1.0);
                Ok(())
            }
            WeightKind::Calibrated => {
                let col = self
                    .weight
                    .as_ref()
                    .ok_or_else(|| "missing PlotMS WEIGHT column".to_string())?;
                extract_weight_slice(Some(&*col.get(slot)?), n_corr, false, out)
            }
            WeightKind::Observed => {
                let col = self
                    .sigma
                    .as_ref()
                    .ok_or_else(|| "missing PlotMS SIGMA column".to_string())?;
                extract_weight_slice(Some(&*col.get(slot)?), n_corr, true, out)
            }
        }
    }
}

pub(super) struct SeriesStats {
    pub(super) label: String,
    pub(super) color_group: String,
    pub(super) points: usize,
    pub(super) bounds: [(f64, f64); 2],
    pub(super) layer: PlotLayerData,
}

struct TempSeries {
    label: String,
    color_group: String,
    writer: BufWriter<File>,
    points: usize,
    bounds: Option<[(f64, f64); 2]>,
}

impl TempSeries {
    fn new(label: String, color_group: String) -> Result<Self, String> {
        let file = tempfile::tempfile().map_err(|e| e.to_string())?;
        Ok(Self {
            label,
            color_group,
            writer: BufWriter::with_capacity(SERIES_BUFFER_BYTES, file),
            points: 0,
            bounds: None,
        })
    }

    fn push(&mut self, x_raw: f64, x_scaled: f64, y: f64) -> Result<(), String> {
        self.writer
            .write_all(&x_scaled.to_le_bytes())
            .and_then(|()| self.writer.write_all(&y.to_le_bytes()))
            .map_err(|e| e.to_string())?;
        update_bounds(&mut self.bounds, x_raw, y);
        self.points += 1;
        Ok(())
    }
}

pub(super) struct SeriesSink<'w>(SeriesSinkInner<'w>);

enum SeriesSinkInner<'w> {
    Single {
        writer: &'w mut PlotPayloadWriter,
        start: u64,
        points: usize,
        bounds: Option<[(f64, f64); 2]>,
    },
    Multi {
        writer: &'w mut PlotPayloadWriter,
        series: BTreeMap<String, TempSeries>,
    },
}

impl<'w> SeriesSink<'w> {
    pub(super) fn new(writer: &'w mut PlotPayloadWriter, multi: bool) -> Self {
        Self(if multi {
            SeriesSinkInner::Multi {
                writer,
                series: BTreeMap::new(),
            }
        } else {
            let start = writer.position();
            SeriesSinkInner::Single {
                writer,
                start,
                points: 0,
                bounds: None,
            }
        })
    }

    pub(super) fn write_point(
        &mut self,
        key: &str,
        label: &str,
        color_group: &str,
        x_raw: f64,
        x_scaled: f64,
        y: f64,
    ) -> Result<(), String> {
        match &mut self.0 {
            SeriesSinkInner::Single {
                writer,
                points,
                bounds,
                ..
            } => {
                writer
                    .f64(x_scaled)
                    .and_then(|()| writer.f64(y))
                    .map_err(|e| e.to_string())?;
                update_bounds(bounds, x_raw, y);
                *points += 1;
                Ok(())
            }
            SeriesSinkInner::Multi { series, .. } => {
                let entry = match series.get_mut(key) {
                    Some(entry) => entry,
                    None => series
                        .entry(key.to_string())
                        .or_insert(TempSeries::new(label.to_string(), color_group.to_string())?),
                };
                entry.push(x_raw, x_scaled, y)
            }
        }
    }

    pub(super) fn finish(self) -> Result<Vec<SeriesStats>, String> {
        match self.0 {
            SeriesSinkInner::Single {
                start,
                points,
                bounds,
                ..
            } => {
                let Some(bounds) = bounds else {
                    return Ok(Vec::new());
                };
                Ok(vec![SeriesStats {
                    label: "All data".into(),
                    color_group: "all".into(),
                    points,
                    bounds,
                    layer: make_layer(start, points),
                }])
            }
            SeriesSinkInner::Multi { writer, series } => {
                let mut out = Vec::new();
                let mut copy_buf = vec![0u8; SERIES_BUFFER_BYTES];
                for (_, entry) in series {
                    let Some(bounds) = entry.bounds else {
                        continue;
                    };
                    let mut file = entry
                        .writer
                        .into_inner()
                        .map_err(|e| e.into_error().to_string())?;
                    file.rewind().map_err(|e| e.to_string())?;
                    let mut reader = BufReader::with_capacity(SERIES_BUFFER_BYTES, file);
                    let start = writer.position();
                    loop {
                        let read = reader.read(&mut copy_buf).map_err(|e| e.to_string())?;
                        if read == 0 {
                            break;
                        }
                        write_bytes(writer, &copy_buf[..read])?;
                    }
                    out.push(SeriesStats {
                        color_group: entry.color_group,
                        label: entry.label,
                        points: entry.points,
                        bounds,
                        layer: make_layer(start, entry.points),
                    });
                }
                Ok(out)
            }
        }
    }
}

fn write_bytes(writer: &mut PlotPayloadWriter, bytes: &[u8]) -> Result<(), String> {
    let (chunks, rem) = bytes.as_chunks::<8>();
    if !rem.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unaligned streamed coordinate buffer",
        )
        .to_string());
    }
    for &word in chunks {
        writer
            .f64(f64::from_le_bytes(word))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn update_bounds(bounds: &mut Option<[(f64, f64); 2]>, x: f64, y: f64) {
    let [lo, hi] = bounds.get_or_insert([(x, f64::NAN); 2]);
    lo.0 = lo.0.min(x);
    hi.0 = hi.0.max(x);
    if y.is_finite() {
        lo.1 = lo.1.min(y);
        hi.1 = hi.1.max(y);
    }
}

fn make_layer(start: u64, points: usize) -> PlotLayerData {
    let view = |offset| {
        plot_array_view(
            start + offset,
            vec![points as u64],
            vec![16],
            PlotArrayDtype::F64Le,
        )
    };
    PlotLayerData::Points {
        x: view(0),
        y: view(8),
    }
}

pub(super) struct Shape {
    pub(super) window: i32,
    pub(super) nchan: usize,
    pub(super) ncorr: usize,
    pub(super) spectral: ChannelShape,
    pub(super) correlations: Vec<usize>,
    pub(super) corr_labels: Vec<String>,
    pub(super) is_identity_layout: bool,
}

impl Shape {
    pub(super) fn len(&self) -> usize {
        self.spectral.bins.len() * self.correlations.len()
    }

    pub(super) fn time_channel_len(&self) -> usize {
        self.spectral.total_bin_channels() * self.correlations.len()
    }
}

pub(super) struct Batch {
    pub(super) description: usize,
    pub(super) range: Range<usize>,
    pub(super) groups: usize,
    pub(super) group_first_slots: Vec<usize>,
}

pub(super) struct Plan {
    pub(super) shapes: HashMap<usize, Shape>,
    pub(super) panels: Vec<(i32, Vec<Batch>)>,
    pub(super) slots: Vec<(usize, usize)>,
}

pub(super) struct ShapeLoader<'a> {
    dd: casa_ms::subtables::data_description::MsDataDescription<'a>,
    spw: casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    pol: casa_ms::subtables::polarization::MsPolarization<'a>,
    descriptions: scatter_metadata::Descriptions,
    cache: HashMap<(i32, usize), Vec<super::ChannelBin>>,
    selected: Option<Vec<i32>>,
    need_freq: bool,
    use_time_plot_ref: bool,
}

impl<'a> ShapeLoader<'a> {
    pub(super) fn new(
        ms: &'a MeasurementSet,
        spec: &MsExploreSpec,
        need_freq: bool,
        use_time_plot_ref: bool,
    ) -> Result<Self, String> {
        let selected = spec
            .selection
            .correlation
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .map(parse_correlation_selector)
            .transpose()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            dd: ms.data_description().map_err(|e| e.to_string())?,
            spw: ms.spectral_window().map_err(|e| e.to_string())?,
            pol: ms.polarization().map_err(|e| e.to_string())?,
            descriptions: scatter_metadata::Descriptions::default(),
            cache: HashMap::new(),
            selected,
            need_freq,
            use_time_plot_ref,
        })
    }

    fn load<'s>(
        &mut self,
        shapes: &'s mut HashMap<usize, Shape>,
        d: usize,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
    ) -> Result<Option<&'s Shape>, String> {
        if d >= self.dd.row_count() {
            return Ok(None);
        }
        let shape = match shapes.entry(d) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let window = self.descriptions.window(&self.dd, d)?;
                let nchan = self
                    .spw
                    .num_chan(window as usize)
                    .map_err(|e| e.to_string())? as usize;
                let types = self.descriptions.correlations(&self.dd, &self.pol, d)?;
                let ncorr = types.len();
                let corr_pairs = select_correlation_slots(ncorr, types, self.selected.as_deref());
                let correlations: Vec<usize> = corr_pairs.iter().map(|(i, _)| *i).collect();
                let corr_labels = corr_pairs.into_iter().map(|(_, l)| l).collect();
                let chan_bins = plot_channel_bins_for_window(
                    nchan,
                    plot,
                    window,
                    Some(input),
                    &mut self.cache,
                )?;
                let freq_col = self
                    .need_freq
                    .then(|| ChanFreqColumn::new(self.spw.table()));
                let spectral = ChannelShape::build(
                    chan_bins.to_vec(),
                    nchan,
                    input.channels.get(&window).map(Vec::as_slice),
                    window,
                    freq_col.as_ref(),
                    self.use_time_plot_ref,
                )?;
                let is_identity_layout = spectral.bins.len() == nchan
                    && spectral.bin_channels.len() == nchan
                    && correlations.len() == ncorr
                    && spectral
                        .bin_channels
                        .iter()
                        .enumerate()
                        .all(|(i, &c)| i == c)
                    && correlations.iter().enumerate().all(|(i, &c)| i == c);
                e.insert(Shape {
                    window,
                    nchan,
                    ncorr,
                    spectral,
                    correlations,
                    corr_labels,
                    is_identity_layout,
                })
            }
        };
        Ok((shape.len() > 0).then_some(&*shape))
    }

    pub(super) fn load_info(
        &mut self,
        shapes: &mut HashMap<usize, Shape>,
        dd_info: &mut Vec<Option<(i32, usize)>>,
        d: usize,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'_>,
        use_time_channel: bool,
    ) -> Result<Option<(i32, usize)>, String> {
        if let Some(&Some(info)) = dd_info.get(d) {
            return Ok(Some(info));
        }
        let Some(shape) = self.load(shapes, d, plot, input)? else {
            return Ok(None);
        };
        if d >= dd_info.len() {
            dd_info.resize(d + 1, None);
        }
        let width = if use_time_channel {
            shape.time_channel_len()
        } else {
            shape.len()
        };
        let info = (shape.window, width);
        dd_info[d] = Some(info);
        Ok(Some(info))
    }
}

struct BatchPacker {
    panels: Vec<(i32, Vec<Batch>)>,
    batch_cursors: Vec<usize>,
    batch_coords: Vec<(usize, usize)>,
    total_slots: usize,
    slot_budget: usize,
}

impl BatchPacker {
    fn new(slot_budget: usize) -> Self {
        Self {
            panels: Vec::new(),
            batch_cursors: Vec::new(),
            batch_coords: Vec::new(),
            total_slots: 0,
            slot_budget,
        }
    }

    fn push_group(&mut self, panel: i32, d: usize, width: usize, count: usize) -> (usize, usize) {
        let capacity = (self.slot_budget / width.max(1)).max(1);
        if self.panels.last().is_none_or(|(p, _)| *p != panel) {
            self.panels.push((panel, Vec::new()));
        }
        let p_idx = self.panels.len() - 1;
        let batches = &mut self.panels[p_idx].1;
        let need_new = batches
            .last()
            .is_none_or(|b| b.description != d || b.groups >= capacity);
        let global_batch = if need_new {
            let idx = self.batch_cursors.len();
            let start = self.total_slots;
            batches.push(Batch {
                description: d,
                range: start..start,
                groups: 0,
                group_first_slots: Vec::new(),
            });
            self.batch_cursors.push(start);
            self.batch_coords.push((p_idx, batches.len() - 1));
            idx
        } else {
            self.batch_cursors.len() - 1
        };
        let batch = batches.last_mut().expect("nonempty batch list");
        let local_group = batch.groups;
        batch.groups += 1;
        batch.group_first_slots.push(usize::MAX);
        self.total_slots += count;
        batch.range.end = self.total_slots;
        (global_batch, local_group)
    }

    fn finish(self, shapes: HashMap<usize, Shape>) -> (Plan, Vec<usize>, Vec<(usize, usize)>) {
        let plan = Plan {
            shapes,
            panels: self.panels,
            slots: vec![(0, 0); self.total_slots],
        };
        (plan, self.batch_cursors, self.batch_coords)
    }
}

#[inline]
fn scatter_slot(
    plan: &mut Plan,
    cursors: &mut [usize],
    coords: &[(usize, usize)],
    target: (u32, u32),
    slot: usize,
) {
    let (bi, lg) = (target.0 as usize, target.1 as usize);
    let pos = cursors[bi];
    plan.slots[pos] = (slot, lg);
    cursors[bi] = pos + 1;
    let (p_idx, b_idx) = coords[bi];
    let first = &mut plan.panels[p_idx].1[b_idx].group_first_slots[lg];
    if *first == usize::MAX {
        *first = slot;
    }
}

type SparseRow = ((i32, i32, i32, i32, i32, i32, i64), usize, usize);

impl Plan {
    fn pack_flat_sorted(
        shapes: HashMap<usize, Shape>,
        mut rows: Vec<SparseRow>,
        dd_info: &[Option<(i32, usize)>],
        slot_budget: usize,
    ) -> Option<Self> {
        rows.sort_unstable_by_key(|&(key, _, slot)| (key, slot));
        let mut packer = BatchPacker::new(slot_budget);
        let mut runs = Vec::with_capacity(rows.len());
        let mut i = 0;
        while i < rows.len() {
            let (key, d, first_slot) = rows[i];
            let mut j = i + 1;
            while j < rows.len() && rows[j].0 == key {
                if rows[j].1 != d {
                    return None;
                }
                j += 1;
            }
            let width = dd_info[d].expect("loaded").1;
            let (bi, lg) = packer.push_group(key.0, d, width, j - i);
            runs.push((bi, lg, first_slot, i..j));
            i = j;
        }
        let (mut plan, mut cursors, coords) = packer.finish(shapes);
        for (bi, lg, first_slot, range) in runs {
            let (p_idx, b_idx) = coords[bi];
            plan.panels[p_idx].1[b_idx].group_first_slots[lg] = first_slot;
            for &(_, _, slot) in &rows[range] {
                let pos = cursors[bi];
                plan.slots[pos] = (slot, lg);
                cursors[bi] = pos + 1;
            }
        }
        for (_, batches) in &mut plan.panels {
            for b in batches {
                plan.slots[b.range.clone()].sort_unstable_by_key(|&(slot, _)| slot);
            }
        }
        Some(plan)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn new_binned(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        bins: &PlotTimeGroups,
        need_freq: bool,
        need_buffer_times: bool,
        use_time_channel: bool,
        use_direct_single: bool,
    ) -> Result<Option<Self>, String> {
        let plot = &spec.plots[0];
        let iter_spw = plot.iteration.iteraxis.is_some();
        let slot_budget = batch_slot_budget(use_time_channel, use_direct_single);
        let mut loader = ShapeLoader::new(ms, spec, need_freq, true)?;
        let (mut shapes, mut dd_info) = (HashMap::new(), Vec::new());
        let mut buffer_panels = need_buffer_times.then(HashMap::<usize, i32>::new);
        let buffers = bins.buffers();
        let ids = selected_i32_values(ms.main_table(), "DATA_DESC_ID", input.row_order)?;
        let (mut group_count, mut group_dd, mut group_panel) =
            (Vec::<u32>::new(), Vec::<u32>::new(), Vec::<i32>::new());
        let mut dense_ok = true;
        for (slot, &id) in ids.iter().enumerate() {
            if id < 0 {
                continue;
            }
            let Some((window, _)) = loader.load_info(
                &mut shapes,
                &mut dd_info,
                id as usize,
                plot,
                input,
                use_time_channel,
            )?
            else {
                continue;
            };
            let panel = if iter_spw { window } else { 0 };
            let g = bins.group(slot);
            if let Some(panels) = buffer_panels.as_mut() {
                let idx = buffers.partition_point(|r| r.end <= g);
                if let Some(range) = buffers.get(idx).filter(|r| r.contains(&g))
                    && *panels.entry(range.start).or_insert(panel) != panel
                {
                    return Ok(None);
                }
            }
            if !dense_ok || g >= ids.len() {
                dense_ok = false;
                continue;
            }
            if g >= group_count.len() {
                group_count.resize(g + 1, 0);
                group_dd.resize(g + 1, u32::MAX);
                group_panel.resize(g + 1, i32::MIN);
            }
            if group_count[g] == 0 {
                group_dd[g] = id as u32;
                group_panel[g] = panel;
            } else if group_panel[g] != panel {
                dense_ok = false;
            }
            group_count[g] += 1;
        }
        if !dense_ok {
            let rows = ids
                .iter()
                .enumerate()
                .filter_map(|(slot, &id)| {
                    let d = usize::try_from(id).ok()?;
                    let &(window, _) = dd_info.get(d)?.as_ref()?;
                    let panel = if iter_spw { window } else { 0 };
                    Some(((panel, 0, 0, 0, 0, 0, bins.group(slot) as i64), d, slot))
                })
                .collect();
            return Ok(Self::pack_flat_sorted(shapes, rows, &dd_info, slot_budget));
        }
        let ordered = order_groups_by_panel(&group_count, &group_panel);
        let mut packer = BatchPacker::new(slot_budget);
        let mut group_to_batch = vec![(0u32, 0u32); group_count.len()];
        for g in ordered {
            let d = group_dd[g] as usize;
            let (bi, lg) = packer.push_group(
                group_panel[g],
                d,
                dd_info[d].expect("loaded").1,
                group_count[g] as usize,
            );
            group_to_batch[g] = (bi as u32, lg as u32);
        }
        let (mut plan, mut cursors, coords) = packer.finish(shapes);
        for (slot, id) in ids.into_iter().enumerate() {
            if let Ok(d) = usize::try_from(id)
                && dd_info.get(d).and_then(Option::as_ref).is_some()
            {
                scatter_slot(
                    &mut plan,
                    &mut cursors,
                    &coords,
                    group_to_batch[bins.group(slot)],
                    slot,
                );
            }
        }
        Ok(Some(plan))
    }

    pub(super) fn new_bucketed(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        meta: &MetaColumns,
        need_freq: bool,
    ) -> Result<Option<Self>, String> {
        let plot = &spec.plots[0];
        let avgtime = plot.averaging.avgtime.expect("checked by eligible");
        let inf_avgtime = avgtime.is_infinite() && avgtime.is_sign_positive();
        let (use_field, use_scan) = (!plot.averaging.avgfield, !plot.averaging.avgscan);
        let iter_spw = plot.iteration.iteraxis.is_some();
        let slot_budget = batch_slot_budget(false, false);
        let table = ms.main_table();
        let rows = input.row_order;
        let ids = selected_i32_values(table, "DATA_DESC_ID", rows)?;
        let flags = selected_bool_values(table, "FLAG_ROW", rows)?;
        let ant1 = selected_i32_values(table, "ANTENNA1", rows)?;
        let ant2 = selected_i32_values(table, "ANTENNA2", rows)?;
        let cols = BucketCols {
            ids: &ids,
            flags: &flags,
            ant1: &ant1,
            ant2: &ant2,
            fields: use_field.then(|| meta.fields.as_deref().expect("fields")),
            scans: use_scan.then(|| meta.scans.as_deref().expect("scans")),
            times: (!inf_avgtime).then(|| meta.times.as_deref().expect("times")),
        };
        let mut loader = ShapeLoader::new(ms, spec, need_freq, false)?;
        let (mut shapes, mut dd_info) = (HashMap::new(), Vec::new());
        let mut dims = ScopeDims::new(use_field, use_scan);
        let mut tbounds = TimeBounds::default();
        let mut valid_rows = 0usize;
        for (slot, &id) in ids.iter().enumerate() {
            if flags[slot] || id < 0 {
                continue;
            }
            let Some((w, _)) =
                loader.load_info(&mut shapes, &mut dd_info, id as usize, plot, input, false)?
            else {
                continue;
            };
            dims.observe(w, cols.field(slot), cols.scan(slot), ant1[slot], ant2[slot]);
            if let Some(ts) = cols.times {
                tbounds.observe(ts[slot]);
            }
            valid_rows += 1;
        }
        if valid_rows == 0 {
            return Ok(Some(Self {
                shapes,
                panels: Vec::new(),
                slots: Vec::new(),
            }));
        }
        let unbounded = inf_avgtime || tbounds.is_unbounded(avgtime);
        if let Some(plan) = try_pack_bucketed_dense(
            &cols,
            &dd_info,
            &dims,
            unbounded,
            avgtime,
            iter_spw,
            slot_budget,
            &mut shapes,
        )? {
            return Ok(plan);
        }
        pack_bucketed_sparse(
            &cols,
            &dd_info,
            unbounded,
            avgtime,
            iter_spw,
            valid_rows,
            slot_budget,
            shapes,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn try_pack_bucketed_dense(
    cols: &BucketCols<'_>,
    dd_info: &[Option<(i32, usize)>],
    dims: &ScopeDims,
    unbounded: bool,
    avgtime: f64,
    iter_spw: bool,
    slot_budget: usize,
    shapes: &mut HashMap<usize, Shape>,
) -> Result<Option<Option<Plan>>, String> {
    let Some(layout) = dims.layout().filter(|l| l.domain <= DENSE_BUCKET_LIMIT) else {
        return Ok(None);
    };
    let mut scope_dd = vec![u32::MAX; layout.domain];
    let mut origins = (!unbounded).then(|| vec![f64::INFINITY; layout.domain]);
    let mut conflict = false;
    let encode = |slot: usize, w: i32| {
        layout.encode(
            w,
            cols.field(slot),
            cols.scan(slot),
            cols.ant1[slot],
            cols.ant2[slot],
        )
    };
    cols.for_each_valid(dd_info, |slot, d, w| {
        if conflict {
            return;
        }
        let s = encode(slot, w);
        if scope_dd[s] == u32::MAX {
            scope_dd[s] = d as u32;
            if let Some(orig) = origins.as_mut() {
                orig[s] = cols.times.expect("finite avgtime")[slot];
            }
        } else if scope_dd[s] != d as u32 {
            conflict = true;
        } else if let Some(orig) = origins.as_mut() {
            let t = cols.times.expect("finite avgtime")[slot];
            if t < orig[s] {
                orig[s] = t;
            }
        }
    });
    if conflict {
        return Ok(Some(None));
    }
    let (mut min_b, mut max_b) = (0i64, 0i64);
    if let Some(orig) = origins.as_ref() {
        (min_b, max_b) = (i64::MAX, i64::MIN);
        let ts = cols.times.expect("finite avgtime");
        cols.for_each_valid(dd_info, |slot, _, w| {
            let b = time_average_bucket(ts[slot], orig[encode(slot, w)], avgtime);
            min_b = min_b.min(b);
            max_b = max_b.max(b);
        });
    }
    let Some(b_span) = max_b
        .checked_sub(min_b)
        .and_then(|d| d.checked_add(1))
        .and_then(|v| usize::try_from(v).ok())
    else {
        return Ok(None);
    };
    let Some(total) = layout
        .domain
        .checked_mul(b_span)
        .filter(|&n| n <= DENSE_BUCKET_LIMIT)
    else {
        return Ok(None);
    };
    let mut counts = vec![0u32; total];
    let bucket_idx = |slot: usize, s: usize| match origins.as_ref() {
        Some(orig) => {
            (time_average_bucket(cols.times.expect("finite")[slot], orig[s], avgtime) - min_b)
                as usize
        }
        None => 0,
    };
    cols.for_each_valid(dd_info, |slot, _, w| {
        let s = encode(slot, w);
        counts[s * b_span + bucket_idx(slot, s)] += 1;
    });
    let mut packer = BatchPacker::new(slot_budget);
    let mut bucket_to_batch = vec![(0u32, 0u32); total];
    for (s, &d_u32) in scope_dd.iter().enumerate() {
        if d_u32 == u32::MAX {
            continue;
        }
        let d = d_u32 as usize;
        let (w, width) = dd_info[d].expect("loaded");
        let panel = if iter_spw { w } else { 0 };
        let base = s * b_span;
        for bi in 0..b_span {
            let cnt = counts[base + bi];
            if cnt > 0 {
                let (b_idx, lg) = packer.push_group(panel, d, width, cnt as usize);
                bucket_to_batch[base + bi] = (b_idx as u32, lg as u32);
            }
        }
    }
    let (mut plan, mut cursors, coords) = packer.finish(std::mem::take(shapes));
    cols.for_each_valid(dd_info, |slot, _, w| {
        let s = encode(slot, w);
        scatter_slot(
            &mut plan,
            &mut cursors,
            &coords,
            bucket_to_batch[s * b_span + bucket_idx(slot, s)],
            slot,
        );
    });
    Ok(Some(Some(plan)))
}

#[allow(clippy::too_many_arguments)]
fn pack_bucketed_sparse(
    cols: &BucketCols<'_>,
    dd_info: &[Option<(i32, usize)>],
    unbounded: bool,
    avgtime: f64,
    iter_spw: bool,
    valid_rows: usize,
    slot_budget: usize,
    shapes: HashMap<usize, Shape>,
) -> Result<Option<Plan>, String> {
    type ScopeKey = (Option<i32>, Option<i32>, i32, i32, i32);
    let mut origins: HashMap<ScopeKey, f64> = HashMap::new();
    if !unbounded {
        let ts = cols.times.expect("finite avgtime");
        cols.for_each_valid(dd_info, |slot, _, w| {
            let scope = (
                cols.fields.map(|v| v[slot]),
                cols.scans.map(|v| v[slot]),
                w,
                cols.ant1[slot],
                cols.ant2[slot],
            );
            let t = ts[slot];
            origins
                .entry(scope)
                .and_modify(|o| {
                    if t < *o {
                        *o = t;
                    }
                })
                .or_insert(t);
        });
    }
    let mut flat = Vec::with_capacity(valid_rows);
    cols.for_each_valid(dd_info, |slot, d, w| {
        let f_opt = cols.fields.map(|v| v[slot]);
        let s_opt = cols.scans.map(|v| v[slot]);
        let bucket = if unbounded {
            0
        } else {
            let scope = (f_opt, s_opt, w, cols.ant1[slot], cols.ant2[slot]);
            time_average_bucket(cols.times.expect("finite")[slot], origins[&scope], avgtime)
        };
        let panel = if iter_spw { w } else { 0 };
        flat.push((
            (
                panel,
                w,
                f_opt.unwrap_or(0),
                s_opt.unwrap_or(0),
                cols.ant1[slot],
                cols.ant2[slot],
                bucket,
            ),
            d,
            slot,
        ));
    });
    Ok(Plan::pack_flat_sorted(shapes, flat, dd_info, slot_budget))
}

pub(super) enum DirectOutcome {
    NotApplicable,
    Conflict,
    Done {
        panels: Vec<MsScatterPanelPayload>,
        spectra: Vec<Vec<PlotLayerData>>,
        total_rows: usize,
        total_points: usize,
    },
}

#[allow(clippy::too_many_arguments)]
pub(super) fn push_finalized_panel(
    plot: &MsPlotSpec,
    field: &casa_ms::subtables::field::MsField<'_>,
    windows: &casa_ms::subtables::spectral_window::MsSpectralWindow<'_>,
    id: i32,
    panel_rows: usize,
    finalized: Vec<SeriesStats>,
    panels: &mut Vec<MsScatterPanelPayload>,
    spectra: &mut Vec<Vec<PlotLayerData>>,
    total_rows: &mut usize,
    total_points: &mut usize,
) {
    if finalized.is_empty() {
        return;
    }
    let panel_points: usize = finalized.iter().map(|s| s.points).sum();
    let mut panel_layers = Vec::with_capacity(finalized.len());
    let mut panel_series = Vec::with_capacity(finalized.len());
    for s in finalized {
        panel_layers.push(s.layer);
        panel_series.push(MsScatterSeries {
            label: s.label,
            color_group: s.color_group,
            y_axis: plot.y_axis(),
            y_index: 0,
            points: s.bounds.to_vec(),
            provenance: vec![],
            plotms_metadata: vec![],
            plotms_averaged_ids: None,
            plotms_reporting_frequencies_hz: vec![],
        });
    }
    let (key, label, _) = iteration_group(plot.iteration.iteraxis, 0, field, id, windows, 0, None);
    *total_rows += panel_rows;
    *total_points += panel_points;
    spectra.push(panel_layers);
    panels.push(MsScatterPanelPayload {
        key,
        summary: format!(
            "{label}. Rows={panel_rows} Points={panel_points} Data column={}",
            plot.data_column
        ),
        label,
        series: panel_series,
    });
}
