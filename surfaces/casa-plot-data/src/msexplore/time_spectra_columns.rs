// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed block reading and bounded-memory series sinks for streamed PlotMS figures.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::MeasurementSet;
use ndarray::ArrayD;

use super::plotms_columns;
use super::{
    ComplexGrid, FloatGrid, MsDataColumn, PlotMsInput, SelectedArrayColumn, SigmaSpectrumColumn,
    VisibilityColumnProjection, WeightSpectrumColumn, complex_grid_from_array, float_axis_values,
    float_grid_from_array, scalar_values_to_grid, selected_plot_weight_spectrum,
};
use crate::{PlotArrayDtype, PlotLayerData, PlotPayloadWriter, plot_array_view};
use casa_mstransform::WeightKind;

pub(super) const STREAM_BLOCK_ROWS: usize = 4_096;
const SERIES_BUFFER_BYTES: usize = 256 * 1024;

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
