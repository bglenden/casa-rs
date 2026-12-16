// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[derive(Default)]
pub(super) struct RawPanels {
    panel_order: Vec<String>,
    panels: BTreeMap<String, ScatterPanelAccumulator>,
}

impl RawPanels {
    pub(super) fn panel(
        &mut self,
        key: &str,
        label: String,
        iteration_rank: i32,
    ) -> &mut ScatterPanelAccumulator {
        self.panels.entry(key.to_owned()).or_insert_with(|| {
            self.panel_order.push(key.to_owned());
            ScatterPanelAccumulator {
                label,
                iteration_rank,
                ..Default::default()
            }
        })
    }

    pub(super) fn count_row(&mut self, keys: std::collections::BTreeSet<String>) {
        for key in keys {
            if let Some(panel) = self.panels.get_mut(&key) {
                panel.contributing_rows += 1;
            }
        }
    }

    pub(super) fn pack(
        self,
        data_column: MsDataColumn,
        paged_iteration: bool,
        sort_by_x: bool,
        order_series: bool,
    ) -> Vec<MsScatterPanelPayload> {
        let Self {
            mut panel_order,
            mut panels,
        } = self;
        if paged_iteration {
            panel_order.sort_by_key(|key| panels[key].iteration_rank);
        }
        panel_order
            .into_iter()
            .filter_map(|panel_key| {
                let panel = panels.remove(&panel_key)?;
                let mut series = panel.series.into_values().collect::<Vec<_>>();
                if sort_by_x {
                    for entry in &mut series {
                        entry
                            .points
                            .sort_by(|left, right| left.0.total_cmp(&right.0));
                    }
                } else {
                    series.sort_by_key(|entry| entry.y_index);
                    if order_series {
                        series.iter_mut().for_each(plotms_ordinates::order_series);
                    }
                }
                Some(MsScatterPanelPayload {
                    key: panel_key,
                    summary: format!(
                        "{}. Rows={} Points={} Data column={}",
                        panel.label,
                        panel.contributing_rows,
                        panel.contributing_points,
                        data_column
                    ),
                    label: panel.label,
                    series,
                })
            })
            .collect::<Vec<_>>()
    }
}

pub(super) struct RawScatterOutput<'a> {
    pub(super) spec: &'a MsPlotSpec,
    pub(super) metadata_axes: bool,
    pub(super) pointing: Option<&'a plotms_pointing::PointingAxes>,
    pub(super) project_plotms_columns: bool,
    pub(super) x_column: MsDataColumn,
    pub(super) secondary_column: MsDataColumn,
    pub(super) paged_iteration: bool,
    pub(super) contributing_rows: usize,
    pub(super) contributing_points: usize,
    pub(super) row_sampling_summary: String,
}

impl RawScatterOutput<'_> {
    pub(super) fn finish(
        self,
        mut panels: Vec<MsScatterPanelPayload>,
    ) -> Result<MsPlotPayload, String> {
        let Self {
            spec,
            metadata_axes,
            pointing,
            project_plotms_columns,
            x_column,
            secondary_column,
            paged_iteration,
            contributing_rows,
            contributing_points,
            row_sampling_summary,
        } = self;
        let iteraxis = spec.iteration.iteraxis;
        let title = spec
            .style
            .title
            .clone()
            .or_else(|| spec.preset.map(|preset| preset.display_name().to_string()))
            .unwrap_or_else(|| {
                let relation = if metadata_axes { "vs." } else { "vs" };
                format!(
                    "{} {relation} {}",
                    spec.y_axis().display_name(),
                    spec.x_axis.display_name()
                )
            });
        let x_label = spec
            .style
            .xlabel
            .clone()
            .or_else(|| pointing.and_then(plotms_pointing::PointingAxes::x_label))
            .unwrap_or_else(|| axis_label(spec.x_axis));
        let y_label = spec
            .style
            .ylabel
            .clone()
            .or_else(|| pointing.and_then(|axes| axes.label(0, 1)))
            .unwrap_or_else(|| axis_label(spec.y_axis()));
        let secondary_y_label = spec.secondary_y_axis().map(axis_label);
        let bounds_for_column = |axis, column: MsDataColumn| {
            if project_plotms_columns && column.has_unbounded_phase() {
                // Projected scalar columns can extend beyond the principal phase range.
                None
            } else {
                fixed_bounds(axis)
            }
        };
        let fixed_x_bounds = bounds_for_column(spec.x_axis, x_column);
        let fixed_y_bounds = bounds_for_column(spec.y_axis(), spec.data_column);
        let secondary_fixed_y_bounds = spec
            .secondary_y_axis()
            .and_then(|axis| bounds_for_column(axis, secondary_column));
        if let Some(iteraxis) = iteraxis {
            let (gridrows, gridcols) = if paged_iteration {
                (spec.layout.gridrows, spec.layout.gridcols)
            } else {
                resolve_iterated_grid(panels.len(), spec.layout.gridrows, spec.layout.gridcols)?
            };
            let share_x_bounds =
                share_axis_bounds(spec.iteration.xselfscale, spec.iteration.xsharedaxis);
            let share_y_bounds =
                share_axis_bounds(spec.iteration.yselfscale, spec.iteration.ysharedaxis);
            return Ok(MsPlotPayload::ScatterGrid(MsScatterGridPayload {
                title,
                x_axis: spec.x_axis,
                y_axis: spec.y_axis(),
                x_label,
                y_label,
                fixed_x_bounds,
                fixed_y_bounds,
                showlegend: spec.style.showlegend,
                legend_position: spec.style.legendposition,
                showmajorgrid: spec.style.showmajorgrid,
                showminorgrid: spec.style.showminorgrid,
                symbol_size_px: spec.style.symbol_size,
                iteraxis,
                gridrows,
                gridcols,
                share_x_bounds,
                share_y_bounds,
                header_lines: Vec::new(),
                summary: format!(
                    "{}. Panels={} Rows={} Points={} Data column={}.{}",
                    spec.preset
                        .map(MsPlotPreset::display_name)
                        .unwrap_or("MeasurementSet iterated plot"),
                    panels.len(),
                    contributing_rows,
                    contributing_points,
                    spec.data_column,
                    row_sampling_summary
                ),
                panels,
            }));
        }
        let panel = panels
            .pop()
            .ok_or_else(|| "msexplore scatter payload lost its only panel".to_string())?;
        Ok(MsPlotPayload::Scatter(MsScatterPlotPayload {
            title,
            x_axis: spec.x_axis,
            y_axis: spec.y_axis(),
            secondary_y_axis: spec.secondary_y_axis(),
            x_label,
            y_label,
            secondary_y_label,
            fixed_x_bounds,
            fixed_y_bounds,
            secondary_fixed_y_bounds,
            showlegend: spec.style.showlegend,
            legend_position: spec.style.legendposition,
            showmajorgrid: spec.style.showmajorgrid,
            showminorgrid: spec.style.showminorgrid,
            symbol_size_px: spec.style.symbol_size,
            header_lines: Vec::new(),
            summary: format!(
                "{}. Rows={} Points={} Data column={}.{}",
                spec.preset
                    .map(MsPlotPreset::display_name)
                    .unwrap_or("MeasurementSet plot"),
                contributing_rows,
                contributing_points,
                spec.data_column,
                row_sampling_summary
            ),
            series: panel.series,
        }))
    }
}
