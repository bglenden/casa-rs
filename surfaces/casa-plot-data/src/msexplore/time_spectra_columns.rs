// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed block reading and bounded-memory series sinks for streamed PlotMS figures.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};

use casa_core::{ArrayValue, Complex32};
use casa_ms::MeasurementSet;
use ndarray::ArrayD;

use super::plotms_columns;
use super::{
    FloatGrid, MsDataColumn, PlotMsInput, SelectedArrayColumn, SigmaSpectrumColumn,
    float_axis_values, float_grid_from_array, scalar_values_to_grid, selected_plot_weight_spectrum,
};
use crate::{PlotArrayDtype, PlotLayerData, PlotPayloadWriter, plot_array_view};
use casa_mstransform::WeightKind;

pub(super) const STREAM_BLOCK_ROWS: usize = 4_096;
const SERIES_BUFFER_BYTES: usize = 256 * 1024;

pub(super) struct PackedVis {
    pub(super) data: ArrayD<Complex32>,
    pub(super) flags: ArrayD<bool>,
    pub(super) spectrum: Option<ArrayD<f32>>,
    pub(super) scalar_weights: Vec<Option<ArrayValue>>,
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    pub(super) observed: bool,
}

#[derive(Clone, Copy)]
pub(super) struct BlockColumns {
    pub(super) data: &'static str,
    pub(super) weight: &'static str,
    pub(super) spectrum: Option<&'static str>,
    pub(super) observed: bool,
}

pub(super) enum BlockVis {
    Packed(Box<PackedVis>),
    Fallback { rows: Vec<usize> },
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
        let expected_shape = [n_corr, n_chan, rows.len()];
        let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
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
        let spectrum = match cols.spectrum {
            Some(col) => {
                let arr = table
                    .column_accessor(col)
                    .and_then(|c| c.packed_2d_cells_uncached(rows))
                    .map_err(|e| e.to_string())?;
                match arr {
                    Some(ArrayValue::Float32(spec))
                        if spec.shape() == expected_shape
                            && spec.strides() == expected_strides
                            && spec.as_slice_memory_order().is_some() =>
                    {
                        Some(spec)
                    }
                    _ => None,
                }
            }
            None => None,
        };
        let scalar_weights = table
            .column_accessor(cols.weight)
            .and_then(|c| c.array_cells_owned_uncached(rows))
            .map_err(|e| e.to_string())?;
        Ok(Self::Packed(Box::new(PackedVis {
            data,
            flags,
            spectrum,
            scalar_weights,
            n_corr,
            n_chan,
            observed: cols.observed,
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

pub(super) fn spectrum_column_name(ms: &MeasurementSet, observed: bool) -> Option<&'static str> {
    let table = ms.main_table();
    if observed {
        SigmaSpectrumColumn::new(table)
            .ok()
            .map(|_| "SIGMA_SPECTRUM")
    } else {
        super::WeightSpectrumColumn::new(table)
            .ok()
            .map(|_| "WEIGHT_SPECTRUM")
    }
}

pub(super) struct FallbackReader<'a> {
    pub(super) data: SelectedArrayColumn<'a>,
    pub(super) flags: SelectedArrayColumn<'a>,
    pub(super) weight: SelectedArrayColumn<'a>,
    pub(super) spectrum: Option<SelectedArrayColumn<'a>>,
    pub(super) observed: bool,
}

impl<'a> FallbackReader<'a> {
    pub(super) fn new(
        ms: &'a MeasurementSet,
        data_col: &'static str,
        rows: &[usize],
        input: &PlotMsInput<'a>,
        observed: bool,
    ) -> Result<Self, String> {
        let table = ms.main_table();
        let spectrum = if observed {
            SigmaSpectrumColumn::new(table)
                .ok()
                .map(|_| SelectedArrayColumn::load(table, "SIGMA_SPECTRUM", rows))
                .transpose()?
        } else {
            selected_plot_weight_spectrum(ms, rows, Some(input))?
        };
        Ok(Self {
            data: SelectedArrayColumn::load(table, data_col, rows)?,
            flags: SelectedArrayColumn::load(table, "FLAG", rows)?,
            weight: SelectedArrayColumn::load(
                table,
                if observed { "SIGMA" } else { "WEIGHT" },
                rows,
            )?,
            spectrum,
            observed,
        })
    }

    pub(super) fn row_weights(
        &self,
        slot: usize,
        n_corr: usize,
        n_chan: usize,
    ) -> Result<FloatGrid, String> {
        let grid = if let Some(column) = &self.spectrum {
            if let Ok(cell) = column.get(slot) {
                float_grid_from_array(&cell, column.column)?
            } else {
                let values =
                    float_axis_values(&*self.weight.get(slot)?, n_corr, self.weight.column)?;
                scalar_values_to_grid(&values, n_chan)
            }
        } else {
            let values = float_axis_values(&*self.weight.get(slot)?, n_corr, self.weight.column)?;
            scalar_values_to_grid(&values, n_chan)
        };
        if grid.corr_count != n_corr || grid.chan_count != n_chan {
            return Err("PlotMS weight shape mismatch".into());
        }
        Ok(if self.observed {
            plotms_columns::inverse_variance(&grid)
        } else {
            grid
        })
    }
    pub(super) fn row_scalar_weights(
        &self,
        slot: usize,
        n_corr: usize,
        out: &mut Vec<f32>,
    ) -> Result<(), String> {
        extract_weight_slice(Some(&*self.weight.get(slot)?), n_corr, self.observed, out)
    }
}

pub(super) fn row_weight_kind(
    ms: &MeasurementSet,
    plot: &super::MsPlotSpec,
    input: &PlotMsInput<'_>,
) -> WeightKind {
    plotms_columns::weight_kinds(ms, plot, input).row_weight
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
