// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Each reader supplies its own phase policy and page behavior. The final
/// payload, including grid sizing and sharing of axes, is common to all.
pub(super) enum ScatterLayout<'a> {
    Raw {
        metadata_axes: bool,
        pointing: Option<&'a plotms_pointing::PointingAxes>,
        project_plotms_columns: bool,
        x_column: MsDataColumn,
        secondary_column: MsDataColumn,
        paged_iteration: bool,
        row_sampling_summary: &'a str,
    },
    Averaged {
        x_column: MsDataColumn,
        scalar_average: bool,
        extended_derived: bool,
        paged_iteration: bool,
        combined_vector_average: bool,
    },
    Observation,
}

impl ScatterLayout<'_> {
    pub(super) fn build(
        self,
        spec: &MsPlotSpec,
        mut panels: Vec<MsScatterPanelPayload>,
        rows: usize,
        points: usize,
    ) -> Result<MsPlotPayload, String> {
        let mut fixed_x_bounds = fixed_bounds(spec.x_axis);
        let mut fixed_y_bounds = fixed_bounds(spec.y_axis());
        let mut secondary_fixed_y_bounds = spec.secondary_y_axis().and_then(fixed_bounds);
        let mut relation = "vs";
        let mut pointing = None;
        let mut summary = format!(
            "Rows={rows} Points={points} Data column={}",
            spec.data_column
        );
        let paged = match self {
            Self::Raw {
                metadata_axes,
                pointing: axes,
                project_plotms_columns,
                x_column,
                secondary_column,
                paged_iteration,
                row_sampling_summary,
            } => {
                if project_plotms_columns {
                    if x_column.has_unbounded_phase() {
                        fixed_x_bounds = None;
                    }
                    if spec.data_column.has_unbounded_phase() {
                        fixed_y_bounds = None;
                    }
                    if secondary_column.has_unbounded_phase() {
                        secondary_fixed_y_bounds = None;
                    }
                }
                if metadata_axes {
                    relation = "vs.";
                }
                pointing = axes;
                summary.push('.');
                summary.push_str(row_sampling_summary);
                paged_iteration
            }
            Self::Averaged {
                x_column,
                scalar_average,
                extended_derived,
                paged_iteration,
                combined_vector_average,
            } => {
                if panels.is_empty() {
                    if combined_vector_average {
                        return Err("empty MeasurementSet plots after channel and time averaging are pending #1032".into());
                    }
                    return Err(format!(
                        "{} produced no unflagged visibility points for the current selection",
                        spec.preset
                            .map(MsPlotPreset::display_name)
                            .unwrap_or("Requested plot")
                    ));
                }
                let unbounded = |column: MsDataColumn| {
                    extended_derived
                        && (column.has_unbounded_phase() || (scalar_average && column.is_derived()))
                };
                if unbounded(x_column) {
                    fixed_x_bounds = None;
                }
                if unbounded(spec.data_column) {
                    fixed_y_bounds = None;
                }
                paged_iteration
            }
            Self::Observation => {
                summary.push('.');
                false
            }
        };
        let preset = spec.preset.map(MsPlotPreset::display_name);
        let title = spec
            .style
            .title
            .clone()
            .or_else(|| preset.map(str::to_string))
            .unwrap_or_else(|| {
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

        if let Some(iteraxis) = spec.iteration.iteraxis {
            let (gridrows, gridcols) = if paged {
                (spec.layout.gridrows, spec.layout.gridcols)
            } else {
                resolve_iterated_grid(panels.len(), spec.layout.gridrows, spec.layout.gridcols)?
            };
            let name = preset.unwrap_or("MeasurementSet iterated plot");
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
                share_x_bounds: share_axis_bounds(
                    spec.iteration.xselfscale,
                    spec.iteration.xsharedaxis,
                ),
                share_y_bounds: share_axis_bounds(
                    spec.iteration.yselfscale,
                    spec.iteration.ysharedaxis,
                ),
                header_lines: Vec::new(),
                summary: format!("{name}. Panels={} {summary}", panels.len()),
                panels,
            }));
        }
        let panel = panels.pop().ok_or_else(|| {
            match self {
                Self::Observation => "msexplore observation scatter lost its only panel",
                _ => "msexplore scatter payload lost its only panel",
            }
            .to_string()
        })?;
        let name = preset.unwrap_or("MeasurementSet plot");
        Ok(MsPlotPayload::Scatter(MsScatterPlotPayload {
            title,
            x_axis: spec.x_axis,
            y_axis: spec.y_axis(),
            secondary_y_axis: spec.secondary_y_axis(),
            x_label,
            y_label,
            secondary_y_label: spec.secondary_y_axis().map(axis_label),
            fixed_x_bounds,
            fixed_y_bounds,
            secondary_fixed_y_bounds,
            showlegend: spec.style.showlegend,
            legend_position: spec.style.legendposition,
            showmajorgrid: spec.style.showmajorgrid,
            showminorgrid: spec.style.showminorgrid,
            symbol_size_px: spec.style.symbol_size,
            header_lines: Vec::new(),
            summary: format!("{name}. {summary}"),
            series: panel.series,
        }))
    }
}
