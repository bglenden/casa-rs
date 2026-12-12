// SPDX-License-Identifier: LGPL-3.0-or-later
//! Antenna position figure builder for CASA's `plotants` task.

use std::collections::BTreeSet;
use std::path::Path;

use casa_core::ScalarValue;
use casa_core::measures::position::{MPosition, PositionRef};
use casa_ms::{
    MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget, open_measures_runtime,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Input options for [`build_plotants_figure`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PlotantsRequest {
    /// Display basename or path for the default plot title.
    pub vis_label: String,
    /// Optional output figure path (`""` for none).
    pub figfile: String,
    /// Label each point as `"name (id)"` when `true`.
    pub antindex: bool,
    /// Use polar logarithmic radius coordinates when `true`.
    pub logpos: bool,
    /// Optional CASA antenna selection expression to exclude (e.g. `"1,5"` or `"DV15"`).
    pub exclude: String,
    /// Keep only antennas present in `MAIN.ANTENNA1`/`ANTENNA2` when `true`.
    pub checkbaselines: bool,
    /// Custom figure title (`""` uses `"Antenna Positions for <basename>"`).
    pub title: String,
    /// Whether interactive GUI display was requested.
    pub showgui: bool,
}

/// One plotted antenna point in [`PlotantsFigure`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct PlotantsPoint {
    /// Zero-based `ANTENNA` row index.
    pub id: i32,
    /// Antenna name (or `name@station` for VLBA).
    pub name: String,
    /// Rendered label (`name` or `"name (id)"`).
    pub label: String,
    /// Station pad name from `ANTENNA.STATION`.
    pub station: String,
    /// East offset in `m` or `km` (or WGS84 longitude in degrees for linear VLBA).
    pub x: f64,
    /// North offset in `m` or `km` (or WGS84 latitude in degrees for linear VLBA).
    pub y: f64,
    /// Natural log of clamped radial offset in metres (`logpos=true`; `0.0` otherwise).
    pub r: f64,
    /// Azimuth clockwise from North in radians (`atan2(dx, dy)` for `logpos=true`; `0.0` otherwise).
    pub theta: f64,
    /// Matplotlib vertical alignment (`"center"`, `"top"`, `"bottom"`).
    pub valign: String,
    /// Matplotlib horizontal alignment (`"left"`, `"center"`, `"right"`).
    pub halign: String,
    /// Label rotation in degrees (`0.0`, `35.0`, or `-35.0`).
    pub rotation: f64,
}

/// Renderer-neutral `plotants` figure payload produced for `_plotants_plot.py`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct PlotantsFigure {
    /// Plot title.
    pub title: String,
    /// Observatory telescope name.
    pub telescope: String,
    /// Polar logarithmic radial mode flag.
    pub logpos: bool,
    /// Antenna index labeling flag.
    pub antindex: bool,
    /// X-axis label (empty for polar mode).
    pub xlabel: String,
    /// Y-axis label (empty for polar mode).
    pub ylabel: String,
    /// Output figure path (empty if not saving).
    pub figfile: String,
    /// GUI flag.
    pub showgui: bool,
    /// Minimum log radius (`ln(rmin_m)`) for `logpos=true`.
    pub rmin: f64,
    /// Maximum log radius (`ln(1.5 * max_r_m)`) for `logpos=true`.
    pub rmax: f64,
    /// Linear radii in metres for polar reference circles (`[30, 100, ...]` or VLBA scale).
    pub polar_circles: Vec<f64>,
    /// True when `telescope == "VLBA"`.
    pub is_vlba: bool,
    /// Plotted antenna markers and labels.
    pub points: Vec<PlotantsPoint>,
    /// Informational messages matching CASA `plotants`.
    pub logs: Vec<String>,
    /// Warning messages (e.g. excluded antenna already omitted by `checkbaselines`).
    pub warnings: Vec<String>,
}

/// Build a [`PlotantsFigure`] from the MeasurementSet at `vis_path`.
///
/// # Errors
/// Returns an error if `vis_path` cannot be opened, `exclude` fails to parse,
/// or no antennas remain after baseline/exclusion filtering.
pub fn build_plotants_figure(
    vis_path: &Path,
    request: &PlotantsRequest,
) -> MsResult<PlotantsFigure> {
    let ms = MeasurementSet::open(vis_path)?;
    let exclude_ids: Vec<i32> = if request.exclude.trim().is_empty() {
        Vec::new()
    } else {
        ms.resolve_antenna_ids(request.exclude.trim())
            .map_err(|err| {
                let cleaned = err
                    .to_string()
                    .replace("specificion", "specification")
                    .replace("Antenna Expression: ", "");
                MsError::InvalidInput(format!("Exclude selection error: {cleaned}"))
            })?
    };

    let telescope = ms
        .observation()
        .ok()
        .and_then(|obs| (0..obs.row_count()).find_map(|r| obs.string(r, "TELESCOPE_NAME").ok()))
        .unwrap_or_default();
    let is_vlba = telescope == "VLBA";

    let ant = ms.antenna()?;
    let nant = ant.row_count();
    let mut ant_names = Vec::with_capacity(nant);
    let mut station_names = Vec::with_capacity(nant);
    let mut ant_positions = Vec::with_capacity(nant);
    for row in 0..nant {
        let name = ant.name(row)?;
        let station = ant.station(row)?;
        let display_name = if is_vlba {
            format!("{name}@{station}")
        } else {
            name
        };
        ant_names.push(display_name);
        station_names.push(station);
        let [x, y, z] = ant.position(row)?;
        ant_positions.push(MPosition::new_itrf(x, y, z));
    }

    let measures = open_measures_runtime()?;
    let array_pos = MPosition::casa_array_reference(
        (!telescope.is_empty()).then_some(telescope.as_str()),
        ant_positions.first(),
        measures.as_ref(),
    );
    let [array_lon, array_lat, _] = array_pos.convert_to(PositionRef::WGS84)?.values();

    let mut used_ids: Vec<i32> = if request.checkbaselines {
        collect_used_antenna_ids(&ms)?
    } else {
        (0..nant as i32).collect()
    };

    let mut logs = Vec::new();
    let mut warnings = Vec::new();
    for excl in exclude_ids {
        let idx = usize::try_from(excl).ok();
        let label = idx
            .and_then(|i| ant_names.get(i))
            .map_or_else(|| format!("id {excl}"), |n| format!("{n} (id {excl})"));
        if let Some(pos) = used_ids.iter().position(|&id| id == excl) {
            used_ids.remove(pos);
            logs.push(format!("Exclude antenna {label}"));
        } else {
            warnings.push(format!("Cannot exclude antenna {label}: not in main table"));
        }
    }

    logs.push(format!(
        "Number of points being plotted: {}",
        used_ids.len()
    ));
    if used_ids.is_empty() {
        return Err(MsError::InvalidInput(
            "No antennas selected.  Exiting plotants.".to_string(),
        ));
    }

    let mut xs = Vec::with_capacity(used_ids.len());
    let mut ys = Vec::with_capacity(used_ids.len());
    let mut kept_names = Vec::with_capacity(used_ids.len());
    let mut kept_stations = Vec::with_capacity(used_ids.len());

    const EARTH_RADIUS_M: f64 = 6_370_000.0;
    for &id in &used_ids {
        let i = usize::try_from(id).map_err(|_| MsError::InvalidIndex {
            index: 0,
            max: nant,
            context: "antenna_id".to_string(),
        })?;
        let [lon, lat, _] = ant_positions[i].convert_to(PositionRef::WGS84)?.values();
        let (x, y) = if is_vlba && !request.logpos {
            (lon.to_degrees(), lat.to_degrees())
        } else {
            (
                (lon - array_lon) * EARTH_RADIUS_M * array_lat.cos(),
                (lat - array_lat) * EARTH_RADIUS_M,
            )
        };
        xs.push(x);
        ys.push(y);
        kept_names.push(ant_names[i].clone());
        kept_stations.push(station_names[i].clone());
    }

    let any_station = kept_stations.iter().any(|s| !s.is_empty());
    let mut visible_indices: Vec<usize> = (0..used_ids.len())
        .filter(|&i| {
            let st = &kept_stations[i];
            if any_station {
                !st.is_empty() && !st.contains("OUT")
            } else {
                !st.contains("OUT")
            }
        })
        .collect();
    if visible_indices.is_empty() {
        visible_indices = (0..used_ids.len()).collect();
    }

    let title = if request.title.trim().is_empty() {
        let trimmed = request.vis_label.trim_end_matches('/');
        let base = Path::new(trimmed)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(trimmed);
        if base.len() > 55 {
            format!("Antenna Positions for \n{base}")
        } else {
            format!("Antenna Positions for {base}")
        }
    } else {
        request.title.clone()
    };

    if request.logpos {
        build_logpos_figure(
            request,
            &title,
            &telescope,
            is_vlba,
            &used_ids,
            &kept_names,
            &kept_stations,
            &xs,
            &ys,
            &visible_indices,
            logs,
            warnings,
        )
    } else {
        Ok(build_linear_figure(
            request,
            &title,
            &telescope,
            is_vlba,
            &used_ids,
            &kept_names,
            &kept_stations,
            &mut xs,
            &mut ys,
            &visible_indices,
            logs,
            warnings,
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn build_logpos_figure(
    request: &PlotantsRequest,
    title: &str,
    telescope: &str,
    is_vlba: bool,
    ids: &[i32],
    names: &[String],
    stations: &[String],
    xs: &[f64],
    ys: &[f64],
    visible_indices: &[usize],
    logs: Vec<String>,
    warnings: Vec<String>,
) -> MsResult<PlotantsFigure> {
    let (xcenter, ycenter, rmin_min, rmin_max) = if telescope.contains("VLA") {
        (-32.0, 0.0, 12.5, 350.0)
    } else {
        (median(xs), median(ys), 3.0, 350.0)
    };

    let raw_r: Vec<f64> = xs
        .iter()
        .zip(ys.iter())
        .map(|(x, y)| (x - xcenter).hypot(y - ycenter))
        .collect();
    let min_pos = raw_r
        .iter()
        .copied()
        .filter(|&r| r > 0.0)
        .fold(f64::INFINITY, f64::min);
    let rmin_linear = if min_pos.is_finite() {
        (0.8 * min_pos).clamp(rmin_min, rmin_max)
    } else {
        rmin_min
    };
    let clamped_r: Vec<f64> = raw_r.iter().map(|&r| r.max(rmin_linear)).collect();
    let r_min_actual = clamped_r.iter().copied().fold(f64::INFINITY, f64::min);
    let r_max_actual = clamped_r.iter().copied().fold(0.0_f64, f64::max);
    let rmin = rmin_linear.ln();
    let rmax = (1.5 * r_max_actual).ln();

    let candidates: &[f64] = if is_vlba {
        &[1.0e5, 3.0e5, 1.0e6, 3.0e6, 1.0e7]
    } else {
        &[30.0, 100.0, 300.0, 1000.0, 3000.0, 10_000.0]
    };
    let mut polar_circles = Vec::new();
    for &cr in candidates {
        if cr > r_min_actual {
            polar_circles.push(cr);
        }
        if cr.ln() > rmax {
            break;
        }
    }

    let mut points = Vec::with_capacity(visible_indices.len());
    for &i in visible_indices {
        let name = names[i].clone();
        let label = if request.antindex {
            format!("{name} ({})", ids[i])
        } else {
            name.clone()
        };
        let (valign, halign, rotation) = antenna_label_props(telescope, &stations[i], true);
        let theta = (xs[i] - xcenter).atan2(ys[i] - ycenter);
        let r = clamped_r[i].ln();
        points.push(PlotantsPoint {
            id: ids[i],
            name,
            label,
            station: stations[i].clone(),
            x: xs[i],
            y: ys[i],
            r,
            theta,
            valign: valign.to_string(),
            halign: halign.to_string(),
            rotation,
        });
    }

    Ok(PlotantsFigure {
        title: title.to_string(),
        telescope: telescope.to_string(),
        logpos: true,
        antindex: request.antindex,
        xlabel: String::new(),
        ylabel: String::new(),
        figfile: request.figfile.clone(),
        showgui: request.showgui,
        rmin,
        rmax,
        polar_circles,
        is_vlba,
        points,
        logs,
        warnings,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_linear_figure(
    request: &PlotantsRequest,
    title: &str,
    telescope: &str,
    is_vlba: bool,
    ids: &[i32],
    names: &[String],
    stations: &[String],
    xs: &mut [f64],
    ys: &mut [f64],
    visible_indices: &[usize],
    logs: Vec<String>,
    warnings: Vec<String>,
) -> PlotantsFigure {
    let (xlabel, ylabel) = if is_vlba {
        ("Longitude (deg)".to_string(), "Latitude (deg)".to_string())
    } else {
        let units = if median(xs) > 1.0e6 || median(ys) > 1.0e6 {
            for x in xs.iter_mut() {
                *x /= 1.0e3;
            }
            for y in ys.iter_mut() {
                *y /= 1.0e3;
            }
            " (km)"
        } else {
            " (m)"
        };
        (format!("X{units}"), format!("Y{units}"))
    };

    let mut points = Vec::with_capacity(visible_indices.len());
    for &i in visible_indices {
        let name = names[i].clone();
        let label = if request.antindex {
            format!("{name} ({})", ids[i])
        } else {
            name.clone()
        };
        let (valign, halign, rotation) = antenna_label_props(telescope, &stations[i], false);
        points.push(PlotantsPoint {
            id: ids[i],
            name,
            label,
            station: stations[i].clone(),
            x: xs[i],
            y: ys[i],
            r: 0.0,
            theta: 0.0,
            valign: valign.to_string(),
            halign: halign.to_string(),
            rotation,
        });
    }

    PlotantsFigure {
        title: title.to_string(),
        telescope: telescope.to_string(),
        logpos: false,
        antindex: request.antindex,
        xlabel,
        ylabel,
        figfile: request.figfile.clone(),
        showgui: request.showgui,
        rmin: 0.0,
        rmax: 0.0,
        polar_circles: Vec::new(),
        is_vlba,
        points,
        logs,
        warnings,
    }
}

fn antenna_label_props(
    telescope: &str,
    station: &str,
    logpos: bool,
) -> (&'static str, &'static str, f64) {
    let mut valign = "center";
    let mut halign = "left";
    let mut rotation = 0.0;
    if !station.is_empty() && telescope.contains("VLA") {
        let mut st = station.strip_prefix("VLA:").unwrap_or(station);
        if let Some(rest) = st.strip_prefix('_') {
            st = rest;
        }
        if matches!(st, "W01" | "E01" | "W1" | "E1") {
            valign = "top";
            halign = "center";
        } else {
            valign = "bottom";
            if st.contains('W') || st.contains("MAS") {
                halign = "right";
                rotation = -35.0;
            } else if st.contains('E') || (st.contains('N') && !logpos) {
                rotation = 35.0;
            }
        }
    }
    (valign, halign, rotation)
}

fn collect_used_antenna_ids(ms: &MeasurementSet) -> MsResult<Vec<i32>> {
    let total = ms.row_count();
    if total == 0 {
        return Ok(Vec::new());
    }
    let plan = MsSelectionIoBudget::from_system_memory(1, 2 * size_of::<i32>(), None)
        .and_then(|budget| MsReadPlan::new(total, budget))
        .map_err(|err| MsError::InvalidInput(err.to_string()))?;
    let block = plan.rows_per_block.clamp(1, 32_768);
    let main = ms.main_table();
    let mut used = BTreeSet::new();
    for start in (0..total).step_by(block) {
        let end = start.saturating_add(block).min(total);
        let rows: Vec<usize> = (start..end).collect();
        for col in ["ANTENNA1", "ANTENNA2"] {
            let cells = main
                .column_accessor(col)?
                .scalar_cells_owned_for_rows(&rows)?;
            for cell in cells {
                if let Some(ScalarValue::Int32(id)) = cell {
                    used.insert(id);
                }
            }
        }
    }
    Ok(used.into_iter().collect())
}

fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        0.5 * (sorted[mid - 1] + sorted[mid])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plotants_linear_logpos_exclude_and_checkbaselines() {
        let Ok(_) = open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(tmp.path())
        .unwrap();
        let ms_path = tmp.path().join("mssel_test_small.ms");

        let linear = build_plotants_figure(
            &ms_path,
            &PlotantsRequest {
                vis_label: "mssel_test_small.ms/".into(),
                figfile: "out.png".into(),
                antindex: true,
                logpos: false,
                exclude: "0".into(),
                checkbaselines: true,
                title: String::new(),
                showgui: false,
            },
        )
        .unwrap();
        assert_eq!(linear.title, "Antenna Positions for mssel_test_small.ms");
        assert!(!linear.logpos);
        assert!(linear.points.iter().all(|p| p.id != 0));
        assert!(linear.points.iter().all(|p| p.label.contains('(')));

        let polar = build_plotants_figure(
            &ms_path,
            &PlotantsRequest {
                vis_label: "mssel_test_small.ms".into(),
                figfile: String::new(),
                antindex: false,
                logpos: true,
                exclude: String::new(),
                checkbaselines: false,
                title: "Custom Title".into(),
                showgui: false,
            },
        )
        .unwrap();
        assert_eq!(polar.title, "Custom Title");
        assert!(polar.logpos);
        assert!(polar.rmax > polar.rmin);
        assert!(!polar.polar_circles.is_empty());
    }
}
