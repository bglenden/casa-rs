// SPDX-License-Identifier: LGPL-3.0-or-later
//! Grouping, panel iteration, axis evaluation, and payload finalization
//! helpers for [`super::build_observation_msexplore_output`].

use std::collections::{BTreeMap, HashMap};

use casa_core::Complex64;
use casa_core::measures::doppler::DopplerRef;
use casa_ms::velocity_ms_from_frequency_hz;
use casa_observation::{Catalogue, FieldId, OrderedBaseline, PartitionEntry};

use super::super::{
    MsAxis, MsColorAxis, MsIterationAxis, MsPlotPayload, MsPlotPreset, MsPlotSpec,
    MsScatterGridPayload, MsScatterPanelPayload, MsScatterPlotMsMetadata, MsScatterPlotPayload,
    MsScatterPointRef, MsScatterSeries, PointBudget, axis_label, compute_weighted_visibility_math,
    fixed_bounds, metres_to_wavelengths, resolve_iterated_grid, share_axis_bounds,
    uvw_metres_coordinate, weight_amplitude,
};
use super::check_observation_axis;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PanelIdentity {
    pub(super) rank: i32,
    pub(super) key: String,
    pub(super) label: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SeriesGroup {
    pub(super) key: String,
    pub(super) label: String,
}

#[derive(Clone, Copy)]
pub(super) struct SampleIds<'a> {
    pub(super) catalogue: &'a Catalogue,
    pub(super) partition: &'a PartitionEntry,
    pub(super) field_id: FieldId,
    pub(super) scan_num: i32,
    pub(super) baseline: OrderedBaseline,
    pub(super) time_mjd_s: f64,
    pub(super) corr: Option<(&'a str, usize)>,
    pub(super) channel: Option<usize>,
}

pub(super) fn series_group_for(color_by: MsColorAxis, ids: &SampleIds<'_>) -> SeriesGroup {
    match color_by {
        MsColorAxis::None => SeriesGroup {
            key: "all".to_string(),
            label: "All data".to_string(),
        },
        MsColorAxis::Field => {
            let name = ids
                .catalogue
                .fields
                .get(ids.field_id.0 as usize)
                .map_or_else(|| format!("Field {}", ids.field_id.0), |f| f.name.clone());
            SeriesGroup {
                key: format!("field-{}", ids.field_id.0),
                label: name,
            }
        }
        MsColorAxis::Scan => SeriesGroup {
            key: format!("scan-{}", ids.scan_num),
            label: format!("Scan {}", ids.scan_num),
        },
        MsColorAxis::SpectralWindow => {
            let spw = ids.partition.window.0;
            let name = if ids.partition.spectral_window.is_empty() {
                format!("SPW {spw}")
            } else {
                ids.partition.spectral_window.clone()
            };
            SeriesGroup {
                key: format!("spw-{spw}"),
                label: name,
            }
        }
        MsColorAxis::Antenna1 => {
            let antenna = ids.baseline.antenna1.0;
            SeriesGroup {
                key: format!("antenna1-{antenna}"),
                label: format!("Antenna {antenna}"),
            }
        }
        MsColorAxis::Antenna2 => {
            let antenna = ids.baseline.antenna2.0;
            SeriesGroup {
                key: format!("antenna2-{antenna}"),
                label: format!("Antenna {antenna}"),
            }
        }
        MsColorAxis::Baseline => {
            let a1 = &ids.catalogue.antennas[ids.baseline.antenna1.0 as usize].name;
            let a2 = &ids.catalogue.antennas[ids.baseline.antenna2.0 as usize].name;
            SeriesGroup {
                key: format!(
                    "baseline-{}-{}",
                    ids.baseline.antenna1.0, ids.baseline.antenna2.0
                ),
                label: format!("{a1}-{a2}"),
            }
        }
        MsColorAxis::Correlation => {
            let label = ids.corr.map(|(l, _)| l).unwrap_or("corr");
            SeriesGroup {
                key: format!("corr-{label}"),
                label: label.to_string(),
            }
        }
        MsColorAxis::Channel => {
            let channel = ids.channel.unwrap_or(0);
            SeriesGroup {
                key: format!("channel-{channel}"),
                label: format!("Channel {channel}"),
            }
        }
    }
}

pub(super) fn panels_for_sample(
    iteraxis: Option<MsIterationAxis>,
    ids: &SampleIds<'_>,
    time_slots: &mut HashMap<u64, usize>,
) -> [Option<PanelIdentity>; 2] {
    match iteraxis {
        None => [
            Some(PanelIdentity {
                rank: 0,
                key: "all".to_string(),
                label: "All data".to_string(),
            }),
            None,
        ],
        Some(MsIterationAxis::Field) => {
            let label = ids
                .catalogue
                .fields
                .get(ids.field_id.0 as usize)
                .map_or_else(|| format!("Field {}", ids.field_id.0), |f| f.name.clone());
            [
                Some(PanelIdentity {
                    rank: ids.field_id.0 as i32,
                    key: format!("field-{}", ids.field_id.0),
                    label,
                }),
                None,
            ]
        }
        Some(MsIterationAxis::Scan) => [
            Some(PanelIdentity {
                rank: ids.scan_num,
                key: format!("scan-{}", ids.scan_num),
                label: format!("Scan {}", ids.scan_num),
            }),
            None,
        ],
        Some(MsIterationAxis::SpectralWindow) => {
            let spw = ids.partition.window.0 as i32;
            let label = if ids.partition.spectral_window.is_empty() {
                format!("SPW {spw}")
            } else {
                ids.partition.spectral_window.clone()
            };
            [
                Some(PanelIdentity {
                    rank: spw,
                    key: format!("spw-{spw}"),
                    label,
                }),
                None,
            ]
        }
        Some(MsIterationAxis::Correlation) => {
            let (label, idx) = ids.corr.unwrap_or(("corr", 0));
            [
                Some(PanelIdentity {
                    rank: idx as i32,
                    key: format!("corr-{label}"),
                    label: label.to_string(),
                }),
                None,
            ]
        }
        Some(MsIterationAxis::Antenna) => {
            let a1 = ids.baseline.antenna1.0;
            let a2 = ids.baseline.antenna2.0;
            let first = Some(PanelIdentity {
                rank: a1 as i32,
                key: format!("antenna-{a1}"),
                label: antenna_station_label(ids.catalogue, a1 as usize),
            });
            let second = (a2 != a1).then(|| PanelIdentity {
                rank: a2 as i32,
                key: format!("antenna-{a2}"),
                label: antenna_station_label(ids.catalogue, a2 as usize),
            });
            [first, second]
        }
        Some(MsIterationAxis::Baseline) => {
            let a1 = ids.baseline.antenna1.0 as usize;
            let a2 = ids.baseline.antenna2.0 as usize;
            let mut label = format!(
                "{} & {}",
                antenna_station_label(ids.catalogue, a1),
                antenna_station_label(ids.catalogue, a2)
            );
            let p1 = ids.catalogue.antennas[a1].position.values();
            let p2 = ids.catalogue.antennas[a2].position.values();
            let dist =
                ((p1[0] - p2[0]).powi(2) + (p1[1] - p2[1]).powi(2) + (p1[2] - p2[2]).powi(2))
                    .sqrt();
            label.push_str(&format!("_{dist:.0}m"));
            [
                Some(PanelIdentity {
                    rank: (a1 * ids.catalogue.antennas.len().max(1) + a2) as i32,
                    key: format!("baseline-{a1}-{a2}"),
                    label,
                }),
                None,
            ]
        }
        Some(MsIterationAxis::Time) => {
            let next_id = time_slots.len();
            let slot = *time_slots
                .entry(ids.time_mjd_s.to_bits())
                .or_insert(next_id);
            [
                Some(PanelIdentity {
                    rank: slot as i32,
                    key: format!("time-{slot}"),
                    label: casa_core::quanta::MvTime::from_mjd_seconds(ids.time_mjd_s)
                        .format_time(4),
                }),
                None,
            ]
        }
    }
}

fn antenna_station_label(catalogue: &Catalogue, index: usize) -> String {
    let ant = &catalogue.antennas[index];
    if ant.station.is_empty() {
        ant.name.clone()
    } else {
        format!("{}@{}", ant.name, ant.station)
    }
}

pub(super) fn make_series_id(
    y_axis: MsAxis,
    multi_y: bool,
    group: &SeriesGroup,
) -> (String, String) {
    if !multi_y {
        return (group.key.clone(), group.label.clone());
    }
    let key = format!("{}::{}", y_axis.as_str(), group.key);
    let label = if group.key == "all" {
        y_axis.display_name().to_string()
    } else {
        format!("{} · {}", y_axis.display_name(), group.label)
    };
    (key, label)
}

#[derive(Default)]
pub(super) struct PanelAccum {
    pub(super) label: String,
    pub(super) rank: i32,
    pub(super) series: BTreeMap<(usize, String), MsScatterSeries>,
    pub(super) rows: usize,
    pub(super) points: usize,
}

pub(super) struct PointRecord<'a> {
    pub(super) y_index: usize,
    pub(super) y_axis: MsAxis,
    pub(super) series_key: &'a str,
    pub(super) color_group: &'a str,
    pub(super) series_label: &'a str,
    pub(super) xy: (f64, f64),
    pub(super) provenance: MsScatterPointRef,
    pub(super) meta: MsScatterPlotMsMetadata,
}

impl PanelAccum {
    pub(super) fn record_point(
        &mut self,
        point: PointRecord<'_>,
        point_budget: &mut PointBudget,
    ) -> Result<(), String> {
        point_budget.record_points(1, point.y_axis.display_name())?;
        let key = (point.y_index, point.series_key.to_string());
        let series = self.series.entry(key).or_insert_with(|| MsScatterSeries {
            label: point.series_label.to_string(),
            color_group: point.color_group.to_string(),
            y_axis: point.y_axis,
            y_index: point.y_index,
            points: Vec::new(),
            provenance: Vec::new(),
            plotms_metadata: Vec::new(),
            plotms_reporting_frequencies_hz: Vec::new(),
            plotms_averaged_ids: None,
        });
        series.points.push(point.xy);
        series.provenance.push(point.provenance);
        series.plotms_metadata.push(point.meta);
        self.points += 1;
        Ok(())
    }
}

pub(super) struct AxisEvalInput<'a> {
    pub(super) values: &'a [Complex64],
    pub(super) weights: &'a [f64],
    pub(super) weight_spectrum: &'a [f64],
    pub(super) flag_any: bool,
    pub(super) flag_row: bool,
    pub(super) mean_weight: f64,
    pub(super) time_mjd_s: f64,
    pub(super) interval: Option<f64>,
    pub(super) uvw_m: [f64; 3],
    pub(super) display_channel: usize,
    pub(super) mean_freq_hz: Option<f64>,
    pub(super) rest_freq_hz: f64,
    pub(super) doppler_ref: DopplerRef,
    pub(super) scalar_average: bool,
    pub(super) scan_num: i32,
    pub(super) field_id: u32,
    pub(super) spw_id: u32,
    pub(super) corr_slot: usize,
    pub(super) ant1: u32,
    pub(super) ant2: u32,
    pub(super) obs_id: u32,
}

pub(super) fn eval_observation_axis(
    axis: MsAxis,
    input: &AxisEvalInput<'_>,
) -> Result<Option<f64>, String> {
    if axis.is_visibility_math() {
        let weighted = axis == MsAxis::WeightedAmplitude;
        let math_axis = if weighted { MsAxis::Amplitude } else { axis };
        let val = compute_weighted_visibility_math(
            math_axis,
            input.values,
            input.weights,
            input.scalar_average,
            false,
        );
        return Ok(val.map(|v| {
            if weighted {
                weight_amplitude(v, input.mean_weight)
            } else {
                v
            }
        }));
    }
    match axis {
        MsAxis::Time => Ok(Some(input.time_mjd_s)),
        MsAxis::Interval => Ok(input.interval),
        MsAxis::Channel => Ok(Some(input.display_channel as f64)),
        MsAxis::Frequency => Ok(input.mean_freq_hz),
        MsAxis::Velocity => {
            let Some(freq_hz) = input.mean_freq_hz else {
                return Ok(None);
            };
            Ok(Some(
                velocity_ms_from_frequency_hz(freq_hz, input.rest_freq_hz, input.doppler_ref)
                    .map_err(|e| e.to_string())?
                    / 1000.0,
            ))
        }
        a if a.uses_uvw_metres() => Ok(Some(uvw_metres_coordinate(a, input.uvw_m))),
        a if a.uses_wavelengths() => {
            let Some(freq_hz) = input.mean_freq_hz else {
                return Ok(None);
            };
            Ok(Some(metres_to_wavelengths(
                uvw_metres_coordinate(a, input.uvw_m),
                freq_hz,
            )))
        }
        MsAxis::Scan => Ok(Some(f64::from(input.scan_num))),
        MsAxis::Field => Ok(Some(f64::from(input.field_id))),
        MsAxis::SpectralWindow => Ok(Some(f64::from(input.spw_id))),
        MsAxis::Correlation => Ok(Some(input.corr_slot as f64)),
        MsAxis::Antenna1 => Ok(Some(f64::from(input.ant1))),
        MsAxis::Antenna2 => Ok(Some(f64::from(input.ant2))),
        MsAxis::Observation => Ok(Some(f64::from(input.obs_id))),
        MsAxis::Weight => Ok(Some(input.mean_weight)),
        MsAxis::WeightSpectrum => Ok(super::super::average_float_samples(input.weight_spectrum)),
        MsAxis::Flag => Ok(Some(if input.flag_any { 1.0 } else { 0.0 })),
        MsAxis::FlagRow => Ok(Some(if input.flag_row { 1.0 } else { 0.0 })),
        other => check_observation_axis(other).map(|()| None),
    }
}

pub(super) fn finalize_scatter_payload(
    plot: &MsPlotSpec,
    mut panels: BTreeMap<String, PanelAccum>,
    mut panel_order: Vec<String>,
    contributing_rows: usize,
    contributing_points: usize,
) -> Result<MsPlotPayload, String> {
    let title = plot
        .style
        .title
        .clone()
        .or_else(|| plot.preset.map(|p| p.display_name().to_string()))
        .unwrap_or_else(|| {
            format!(
                "{} vs {}",
                plot.y_axis().display_name(),
                plot.x_axis.display_name()
            )
        });
    let x_label = plot
        .style
        .xlabel
        .clone()
        .unwrap_or_else(|| axis_label(plot.x_axis));
    let y_label = plot
        .style
        .ylabel
        .clone()
        .unwrap_or_else(|| axis_label(plot.y_axis()));
    let secondary_y_label = plot.secondary_y_axis().map(axis_label);
    let fixed_x_bounds = fixed_bounds(plot.x_axis);
    let fixed_y_bounds = fixed_bounds(plot.y_axis());
    let secondary_fixed_y_bounds = plot.secondary_y_axis().and_then(fixed_bounds);

    if plot.iteration.iteraxis.is_some() {
        panel_order.sort_by_key(|key| panels[key].rank);
    }
    let mut built_panels: Vec<MsScatterPanelPayload> = panel_order
        .into_iter()
        .filter_map(|key| {
            let panel = panels.remove(&key)?;
            let mut series: Vec<MsScatterSeries> = panel.series.into_values().collect();
            series.sort_by_key(|entry| entry.y_index);
            Some(MsScatterPanelPayload {
                key,
                summary: format!(
                    "{}. Rows={} Points={} Data column={}",
                    panel.label, panel.rows, panel.points, plot.data_column
                ),
                label: panel.label,
                series,
            })
        })
        .collect();

    if let Some(iteraxis) = plot.iteration.iteraxis {
        let (gridrows, gridcols) = resolve_iterated_grid(
            built_panels.len(),
            plot.layout.gridrows,
            plot.layout.gridcols,
        )?;
        let share_x_bounds =
            share_axis_bounds(plot.iteration.xselfscale, plot.iteration.xsharedaxis);
        let share_y_bounds =
            share_axis_bounds(plot.iteration.yselfscale, plot.iteration.ysharedaxis);
        return Ok(MsPlotPayload::ScatterGrid(MsScatterGridPayload {
            title,
            x_axis: plot.x_axis,
            y_axis: plot.y_axis(),
            x_label,
            y_label,
            fixed_x_bounds,
            fixed_y_bounds,
            showlegend: plot.style.showlegend,
            legend_position: plot.style.legendposition,
            showmajorgrid: plot.style.showmajorgrid,
            showminorgrid: plot.style.showminorgrid,
            symbol_size_px: plot.style.symbol_size,
            iteraxis,
            gridrows,
            gridcols,
            share_x_bounds,
            share_y_bounds,
            header_lines: Vec::new(),
            summary: format!(
                "{}. Panels={} Rows={} Points={} Data column={}.",
                plot.preset
                    .map(MsPlotPreset::display_name)
                    .unwrap_or("MeasurementSet iterated plot"),
                built_panels.len(),
                contributing_rows,
                contributing_points,
                plot.data_column
            ),
            panels: built_panels,
        }));
    }

    let panel = built_panels
        .pop()
        .ok_or_else(|| "msexplore observation scatter lost its only panel".to_string())?;
    Ok(MsPlotPayload::Scatter(MsScatterPlotPayload {
        title,
        x_axis: plot.x_axis,
        y_axis: plot.y_axis(),
        secondary_y_axis: plot.secondary_y_axis(),
        x_label,
        y_label,
        secondary_y_label,
        fixed_x_bounds,
        fixed_y_bounds,
        secondary_fixed_y_bounds,
        showlegend: plot.style.showlegend,
        legend_position: plot.style.legendposition,
        showmajorgrid: plot.style.showmajorgrid,
        showminorgrid: plot.style.showminorgrid,
        symbol_size_px: plot.style.symbol_size,
        series: panel.series,
        header_lines: Vec::new(),
        summary: format!(
            "{}. Rows={} Points={} Data column={}.",
            plot.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("MeasurementSet plot"),
            contributing_rows,
            contributing_points,
            plot.data_column
        ),
    }))
}
