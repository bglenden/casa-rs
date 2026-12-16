// SPDX-License-Identifier: LGPL-3.0-or-later
//! File-backed PlotMS spectra. Keep the time planner and complex averaging
//! arithmetic shared with table export, but no per-point provenance for figures.

use super::*;
use crate::{PlotArrayDtype, PlotLayerData, PlotPayloadWriter, plot_array_view};
use plotms_ordinates::{TimeProjection, VisibilityColumns};

/// Figure layout and optional file-backed coordinates prepared together.
pub struct PlotMsFigureData {
    /// The complete inline payload or, for file-backed spectra, only the
    /// extrema used by the normal axis and panel layout calculations.
    pub layout: MsPlotPayload,
    /// Midnight reference for clock labels, when needed.
    pub clock_reference: Option<i64>,
    /// One complete point array per panel, or empty for inline data.
    pub spectra: Vec<PlotLayerData>,
}

impl PlotMsFigureData {
    /// Use the inline coordinates in the supplied payload.
    pub fn inline(layout: MsPlotPayload, clock_reference: Option<i64>) -> Self {
        Self {
            layout,
            clock_reference,
            spectra: Vec::new(),
        }
    }
}

fn eligible(plot: &MsPlotSpec, input: &PlotMsInput<'_>) -> bool {
    input.time_bins.is_some()
        && input.phasecenter.is_none()
        && input.pointing.is_none()
        && !input.extended_derived
        && input.additional_ordinates.is_empty()
        && input.secondary_y_data_column.is_none()
        && !input.prefer_float_data
        && input.raw_symbols.is_none_or(|s| s.unflagged && !s.flagged)
        && plot.x_axis == MsAxis::Channel
        && plot.y_axes.len() == 1
        && matches!(
            plot.y_axis(),
            MsAxis::Amplitude | MsAxis::Phase | MsAxis::Real | MsAxis::Imaginary
        )
        && matches!(
            plot.data_column,
            MsDataColumn::Data | MsDataColumn::Corrected
        )
        && plot.color_by == MsColorAxis::None
        && plot
            .iteration
            .iteraxis
            .is_none_or(|a| a == MsIterationAxis::SpectralWindow)
        && plot.averaging.avgchannel.is_none_or(|width| width <= 1)
        && !plot.averaging.scalar
        && !plot.averaging.avgbaseline
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && plot.transforms.freqframe.is_none()
}

struct Shape {
    window: i32,
    nchan: usize,
    ncorr: usize,
    channels: Vec<usize>,
    correlations: Vec<usize>,
}

impl Shape {
    fn len(&self) -> usize {
        self.channels.len() * self.correlations.len()
    }
}

struct Batch {
    description: usize,
    // Each range contains a sequence of (original row slot, batch-local group).
    range: std::ops::Range<usize>,
    groups: usize,
}

struct Plan {
    shapes: HashMap<usize, Shape>,
    panels: BTreeMap<i32, Vec<Batch>>,
    slots: Vec<(usize, usize)>,
}

impl Plan {
    fn new(
        ms: &MeasurementSet,
        spec: &MsExploreSpec,
        input: &PlotMsInput<'_>,
        bins: &PlotTimeGroups,
    ) -> Result<Self, String> {
        let plot = &spec.plots[0];
        let selected = spec
            .selection
            .correlation
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .map(parse_correlation_selector)
            .transpose()
            .map_err(|e| e.to_string())?;
        let dd = ms.data_description().map_err(|e| e.to_string())?;
        let spw = ms.spectral_window().map_err(|e| e.to_string())?;
        let pol = ms.polarization().map_err(|e| e.to_string())?;
        let mut descriptions = scatter_metadata::Descriptions::default();
        let mut shapes = HashMap::new();
        let mut groups = BTreeMap::new();
        let mut cache = HashMap::new();
        let ids = selected_i32_values(ms.main_table(), "DATA_DESC_ID", input.row_order)?;
        for (slot, id) in ids.into_iter().enumerate() {
            let d = id as usize;
            if d >= dd.row_count() {
                continue;
            }
            let shape = match shapes.entry(d) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let window = descriptions.window(&dd, d)?;
                    let nchan = spw.num_chan(window as usize).map_err(|e| e.to_string())? as usize;
                    let types = descriptions.correlations(&dd, &pol, d)?;
                    let ncorr = types.len();
                    let correlations = select_correlation_slots(ncorr, types, selected.as_deref())
                        .into_iter()
                        .map(|(i, _)| i)
                        .collect();
                    let channels =
                        plot_channel_bins_for_window(nchan, plot, window, Some(input), &mut cache)?
                            .iter()
                            .map(|bin| bin.start)
                            .collect();
                    e.insert(Shape {
                        window,
                        nchan,
                        ncorr,
                        channels,
                        correlations,
                    })
                }
            };
            if shape.len() == 0 {
                continue;
            }
            let panel = plot.iteration.iteraxis.map_or(0, |_| shape.window);
            groups
                .entry((panel, bins.group(slot)))
                .or_insert_with(|| (d, Vec::new()))
                .1
                .push(slot);
        }
        let mut plan = Self {
            shapes,
            panels: BTreeMap::new(),
            slots: Vec::with_capacity(input.row_order.len()),
        };
        for ((panel, _), (d, rows)) in groups {
            // One integration group at minimum. Otherwise cap active sums at
            // one million channel/correlation pairs, independent of plot size.
            let capacity = (1_048_576 / plan.shapes[&d].len()).max(1);
            let batches = plan.panels.entry(panel).or_default();
            if batches
                .last()
                .is_none_or(|b| b.description != d || b.groups >= capacity)
            {
                let start = plan.slots.len();
                batches.push(Batch {
                    description: d,
                    range: start..start,
                    groups: 0,
                });
            }
            let batch = batches.last_mut().expect("nonempty batch list");
            plan.slots
                .extend(rows.into_iter().map(|slot| (slot, batch.groups)));
            batch.range.end = plan.slots.len();
            batch.groups += 1;
        }
        // Sequential column paging, preserving the iterator's addition order.
        for b in plan.panels.values().flatten() {
            plan.slots[b.range.clone()].sort_unstable_by_key(|&(slot, _)| slot);
        }
        Ok(plan)
    }
}

struct Columns<'a> {
    data: VisibilityColumns<'a>,
    flags: SelectedArrayColumn<'a>,
    weight: SelectedArrayColumn<'a>,
    spectrum: Option<SelectedArrayColumn<'a>>,
    observed: bool,
    first: Vec<Option<usize>>,
}

impl<'a> Columns<'a> {
    fn new(
        ms: &'a MeasurementSet,
        plot: &MsPlotSpec,
        input: &PlotMsInput<'a>,
        bins: &PlotTimeGroups,
        plan: &Plan,
    ) -> Result<Self, String> {
        let rows = plan
            .slots
            .iter()
            .map(|&(slot, _)| input.row_order[slot])
            .collect::<Vec<_>>();
        let mut positions = vec![None; input.row_order.len()];
        for (index, &(slot, _)) in plan.slots.iter().enumerate() {
            positions[slot] = Some(index);
        }
        let first = plan
            .slots
            .iter()
            .map(|&(slot, _)| {
                bins.input_buffer_first_slot(slot)
                    .and_then(|s| positions[s])
            })
            .collect();
        let observed =
            plotms_columns::weight_kinds(ms, plot, input).axes[1] == WeightKind::Observed;
        let table = ms.main_table();
        let spectrum = if observed {
            SigmaSpectrumColumn::new(table)
                .ok()
                .map(|_| SelectedArrayColumn::load(table, "SIGMA_SPECTRUM", &rows))
                .transpose()?
        } else {
            selected_plot_weight_spectrum(ms, &rows, Some(input))?
        };
        Ok(Self {
            data: VisibilityColumns::prepare(ms, plot, &rows, Some(input))?,
            flags: SelectedArrayColumn::load(table, "FLAG", &rows)?,
            weight: SelectedArrayColumn::load(
                table,
                if observed { "SIGMA" } else { "WEIGHT" },
                &rows,
            )?,
            spectrum,
            observed,
            first,
        })
    }

    fn weights(&self, index: usize, shape: &Shape) -> Result<FloatGrid, String> {
        let grid = if let Some(column) = &self.spectrum
            && let Some(cell) = column.spectrum_in_buffer(index, self.first[index])?
        {
            float_grid_from_array(&cell, column.column)?
        } else {
            let values =
                float_axis_values(&*self.weight.get(index)?, shape.ncorr, self.weight.column)?;
            scalar_values_to_grid(&values, shape.nchan)
        };
        if grid.corr_count != shape.ncorr || grid.chan_count != shape.nchan {
            return Err(
                "PlotMS weight spectrum shape does not match the selected visibility shape".into(),
            );
        }
        Ok(if self.observed {
            plotms_columns::inverse_variance(&grid)
        } else {
            grid
        })
    }

    fn accumulate(
        &self,
        index: usize,
        shape: &Shape,
        sums: &mut [Option<TimeProjection>],
    ) -> Result<bool, String> {
        let flag_cell = self.flags.get(index)?;
        let ArrayValue::Bool(flags) = &*flag_cell else {
            return Err("PlotMS requires Boolean flags".into());
        };
        let flags = flags
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires two-dimensional flags")?;
        let mut grids = Vec::new();
        self.data.read_row(index, false, &mut grids)?;
        let grid = self
            .data
            .grid(1, &grids)
            .ok_or("missing PlotMS visibility data")?;
        if grid.corr_count != shape.ncorr
            || grid.chan_count != shape.nchan
            || flags.shape() != [shape.ncorr, shape.nchan]
        {
            return Err(
                "PlotMS visibility and flag shapes must match the selected data description".into(),
            );
        }
        let weights = self.weights(index, shape)?;
        let mut contributed = false;
        for (&chan, cells) in shape
            .channels
            .iter()
            .zip(sums.chunks_exact_mut(shape.correlations.len()))
        {
            for (&corr, cell) in shape.correlations.iter().zip(cells) {
                if flags[[corr, chan]] {
                    continue;
                }
                contributed = true;
                let sample =
                    TimeProjection::channel_sample(grid, [Some(&weights), None], corr, chan);
                match cell {
                    Some(total) => total.accumulate(sample),
                    None => *cell = Some(sample),
                }
            }
        }
        Ok(contributed)
    }
}

#[derive(Default)]
struct Panel {
    rows: usize,
    points: usize,
    bounds: Option<[(f64, f64); 2]>,
}

impl Panel {
    fn write(&mut self, writer: &mut PlotPayloadWriter, x: f64, y: f64) -> Result<(), String> {
        writer
            .f64(x)
            .and_then(|()| writer.f64(y))
            .map_err(|e| e.to_string())?;
        let [lo, hi] = self.bounds.get_or_insert([(x, f64::NAN); 2]);
        lo.0 = lo.0.min(x);
        hi.0 = hi.0.max(x);
        if y.is_finite() {
            lo.1 = lo.1.min(y);
            hi.1 = hi.1.max(y);
        }
        self.points += 1;
        Ok(())
    }

    fn append(
        &mut self,
        writer: &mut PlotPayloadWriter,
        plan: &Plan,
        batch: &Batch,
        columns: &Columns<'_>,
        axis: MsAxis,
    ) -> Result<(), String> {
        let shape = &plan.shapes[&batch.description];
        let width = shape.len();
        let mut sums = vec![None; batch.groups * width];
        for index in batch.range.clone() {
            let (_, group) = plan.slots[index];
            let row = &mut sums[group * width..(group + 1) * width];
            self.rows += usize::from(columns.accumulate(index, shape, row)?);
        }
        for row in sums.chunks_exact(width) {
            for (&chan, cells) in shape
                .channels
                .iter()
                .zip(row.chunks_exact(shape.correlations.len()))
            {
                for value in cells.iter().flatten().filter_map(|s| s.project(axis)) {
                    self.write(writer, chan as f64, value)?;
                }
            }
        }
        Ok(())
    }
}

pub(super) fn stream(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    arrays: &Path,
) -> Result<Option<PlotMsFigureData>, String> {
    let ([plot], Some(bins)) = (spec.plots.as_slice(), input.time_bins) else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX || !eligible(plot, input) {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let plan = Plan::new(ms, spec, input, bins)?;
    let columns = Columns::new(ms, plot, input, bins, &plan)?;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let mut panels = Vec::new();
    let mut spectra = Vec::new();
    let (mut rows, mut points) = (0, 0);
    for (&id, batches) in &plan.panels {
        let mut panel = Panel::default();
        let start = writer.position();
        for b in batches {
            panel.append(&mut writer, &plan, b, &columns, plot.y_axis())?;
        }
        let Some(bounds) = panel.bounds else { continue };
        let view = |offset| {
            plot_array_view(
                start + offset,
                vec![panel.points as u64],
                vec![16],
                PlotArrayDtype::F64Le,
            )
        };
        spectra.push(PlotLayerData::Points {
            x: view(0),
            y: view(8),
        });
        let (key, label, _) =
            iteration_group(plot.iteration.iteraxis, 0, &field, id, &windows, 0, None);
        rows += panel.rows;
        points += panel.points;
        panels.push(MsScatterPanelPayload {
            key,
            summary: format!(
                "{label}. Rows={} Points={} Data column={}",
                panel.rows, panel.points, plot.data_column
            ),
            label,
            series: vec![MsScatterSeries {
                label: "All data".into(),
                color_group: "all".into(),
                y_axis: plot.y_axis(),
                y_index: 0,
                points: bounds.to_vec(),
                provenance: vec![],
                plotms_metadata: vec![],
                plotms_averaged_ids: None,
                plotms_reporting_frequencies_hz: vec![],
            }],
        });
    }
    writer.finish().map_err(|e| e.to_string())?;
    let mut layout = spectral_layout(plot, input, panels, rows, points)?;
    apply_page_header_lines(&mut layout, plotms_page_headers::lines(ms, spec, input));
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference: None,
        spectra,
    }))
}
