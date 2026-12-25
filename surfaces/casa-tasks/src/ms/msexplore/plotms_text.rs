// SPDX-License-Identifier: LGPL-3.0-or-later
//! Text coordinates and provenance for MeasurementSet PlotMS.

use std::collections::{HashMap, hash_map::Entry};
use std::io::{BufWriter, Write};
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
use std::sync::Arc;

use crate::{TaskFailure, TaskInvocation};

use super::calibration::{
    averaging,
    text::{significant, write_averaging_header},
};
use super::plotms_atmosphere::Curve;
use casa_ms::MeasurementSet;
use casa_ms::columns::main_ids;
use casa_ms::columns::time_columns::TimeColumn;

use casa_plot_data::msexplore::{
    MsAxis, MsExploreSpec, MsPlotPayload, MsScatterPlotMsAverageIds, MsScatterPlotMsMetadata,
    MsScatterPointRef, MsScatterSeries, PlotMsColumnSelection, PlotMsModelLoader, PlotMsTextPoint,
    PlotMsTextSink, axis_name as name, try_stream_uncalibrated_plotms_text,
};

pub(super) struct ExportAxes<'a> {
    pub ordinates: &'a [MsAxis],
    pub channel_major: bool,
}

pub(super) fn requests_text(
    task: &TaskInvocation<'_>,
    output: Option<&Path>,
) -> Result<bool, TaskFailure> {
    let Some(output) = output else {
        return Ok(false);
    };
    let format = task.text("expformat")?.filter(|ext| !ext.is_empty());
    let format = format
        .as_deref()
        .or_else(|| output.extension().and_then(std::ffi::OsStr::to_str))
        .unwrap_or_default();
    match format.to_ascii_lowercase().as_str() {
        "txt" | "text" => Ok(true),
        "png" | "jpg" | "jpeg" | "pdf" | "ps" => Ok(false),
        _ => Err(TaskFailure::validation(format!(
            "Cannot determine PlotMS export format for {}",
            output.display()
        ))
        .at("plotfile")),
    }
}

pub(super) enum MetadataSource<'a> {
    Native(&'a MeasurementSet),
    #[cfg(unix)]
    Observation(&'a [casa_plot_data::msexplore::ObservationPlotRowMeta]),
}

struct StreamingTextSink<'w> {
    writer: &'w mut dyn Write,
    plot_index: i64,
    verbose: bool,
    antennas: Vec<String>,
    x_axis: MsAxis,
    y_axis: MsAxis,
}

impl PlotMsTextSink for StreamingTextSink<'_> {
    fn begin_panel(
        &mut self,
        panel_index: usize,
        x_axis: MsAxis,
        y_axis: MsAxis,
    ) -> Result<(), String> {
        self.x_axis = x_axis;
        self.y_axis = y_axis;
        if panel_index == 0 {
            writeln!(self.writer, "# From plot {}", self.plot_index)
        } else {
            writeln!(
                self.writer,
                "# From plot {panel_index} iteration {}",
                panel_index + 1
            )
        }
        .and_then(|()| write_section(self.writer, name(x_axis), name(y_axis), self.verbose))
        .map_err(|e| e.to_string())
    }

    fn write_point(&mut self, point: PlotMsTextPoint<'_>) -> Result<(), String> {
        let x = coordinate(self.x_axis, point.x);
        let y = coordinate(self.y_axis, point.y);
        if !self.verbose {
            return writeln!(self.writer, "{x} {y}").map_err(|e| e.to_string());
        }
        let name_of = |id: i32| {
            usize::try_from(id)
                .ok()
                .and_then(|idx| self.antennas.get(idx))
                .map_or("*", String::as_str)
        };
        write_verbose_point(
            self.writer,
            (x, y),
            VerbosePoint {
                channel: point.channel,
                scan: point.scan,
                field: point.field,
                antennas: [point.ant1, point.ant2],
                labels: [name_of(point.ant1), name_of(point.ant2)],
                time_s: point.time_s,
                frequency_ghz: point.frequency_ghz,
                window: point.window,
                pol: point.pol,
                observation: point.observation,
            },
        )
        .map_err(|e| e.to_string())
    }
}

pub(super) struct StreamedTextExport<'a> {
    pub(super) ms: &'a MeasurementSet,
    pub(super) spec: &'a MsExploreSpec,
    pub(super) columns: &'a PlotMsColumnSelection<'a>,
    pub(super) prefer_float_data: bool,
    pub(super) load_models: Option<PlotMsModelLoader>,
    pub(super) output: &'a Path,
    pub(super) library: &'a [String],
}

pub(super) fn try_write_streamed_export(
    task: &TaskInvocation<'_>,
    req: StreamedTextExport<'_>,
) -> Result<bool, TaskFailure> {
    let StreamedTextExport {
        ms,
        spec,
        columns,
        prefer_float_data,
        load_models,
        output,
        library,
    } = req;
    let [plot] = spec.plots.as_slice() else {
        return Ok(false);
    };
    let index = task.integer("plotindex")?;
    let verbose = task.flag("verbose")?;
    let panel_limit = if plot.iteration.iteraxis.is_some() {
        let [rows, cols] = super::plotms_figure::requested_grid(task)?;
        (rows as usize).saturating_mul(cols as usize)
    } else {
        1
    };
    let antennas = if verbose {
        let antenna = ms
            .antenna()
            .map_err(|error| TaskFailure::execution(error.to_string()))?;
        (0..antenna.row_count())
            .map(|row| Ok(format!("{}@{}", antenna.name(row)?, antenna.station(row)?)))
            .collect::<casa_ms::MsResult<Vec<_>>>()
            .map_err(|error| TaskFailure::execution(error.to_string()))?
    } else {
        Vec::new()
    };
    let parent = output_parent(output);
    let io = |error: std::io::Error| {
        TaskFailure::execution(format!("write PlotMS export {}: {error}", output.display()))
    };
    let file = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
    let mut writer = BufWriter::with_capacity(256 * 1024, file.as_file());
    write_header(&mut writer, task, &task.path("vis")?, library)?;
    if let Some(iteraxis) = plot.iteration.iteraxis {
        let axis = super::plotms_figure::iteration_name(iteraxis);
        writeln!(writer, "# iteraxis: {axis}").map_err(io)?;
    }
    let mut sink = StreamingTextSink {
        writer: &mut writer,
        plot_index: index,
        verbose,
        antennas,
        x_axis: plot.x_axis,
        y_axis: plot.y_axis(),
    };
    let streamed = try_stream_uncalibrated_plotms_text(
        ms,
        spec,
        columns,
        prefer_float_data,
        load_models,
        verbose,
        panel_limit,
        &mut sink,
    )
    .map_err(TaskFailure::execution)?;
    if streamed.is_none() {
        return Ok(false);
    }
    writer.flush().map_err(io)?;
    drop(writer);
    if task.flag("overwrite")? {
        file.persist(output).map_err(|error| io(error.error))?;
    } else {
        file.persist_noclobber(output)
            .map_err(|error| io(error.error))?;
    }
    Ok(true)
}

pub(super) fn write_export(
    task: &TaskInvocation<'_>,
    source: MetadataSource<'_>,
    payload: &MsPlotPayload,
    output: &Path,
    library: &[String],
    overlays: &[Vec<Curve>],
    axes: ExportAxes<'_>,
) -> Result<(), TaskFailure> {
    write_atomically(task, output, |writer, io| {
        write_header(writer, task, &task.path("vis")?, library)?;
        let index = task.integer("plotindex")?;
        let verbose = task.flag("verbose")?;
        let mut metadata = Metadata::new(source).map_err(io)?;
        metadata.averaged_baselines = task.flag("averagedata")? && task.flag("avgbaseline")?;
        match payload {
            MsPlotPayload::Scatter(plot) => {
                writeln!(writer, "# From plot {index}").map_err(io)?;
                write_series(
                    writer,
                    &mut metadata,
                    plot.x_axis,
                    &plot.series,
                    axes.ordinates,
                    verbose,
                    axes.channel_major,
                )
                .map_err(io)?;
                if let Some(curves) = overlays.first() {
                    write_curves(writer, &mut metadata, plot.x_axis, curves, verbose)
                        .map_err(io)?;
                }
            }
            MsPlotPayload::ScatterGrid(grid) => {
                let axis = super::plotms_figure::iteration_name(grid.iteraxis);
                writeln!(writer, "# iteraxis: {axis}").map_err(io)?;
                let [rows, columns] = super::plotms_figure::requested_grid(task)?;
                let capacity = (rows as usize).saturating_mul(columns as usize);
                for (panel, plot) in grid.panels.iter().take(capacity).enumerate() {
                    if panel == 0 {
                        writeln!(writer, "# From plot {index}").map_err(io)?;
                    } else {
                        writeln!(writer, "# From plot {panel} iteration {}", panel + 1)
                            .map_err(io)?;
                    }
                    write_series(
                        writer,
                        &mut metadata,
                        grid.x_axis,
                        &plot.series,
                        axes.ordinates,
                        verbose,
                        axes.channel_major,
                    )
                    .map_err(io)?;
                    if let Some(curves) = overlays.get(panel) {
                        write_curves(writer, &mut metadata, grid.x_axis, curves, verbose)
                            .map_err(io)?;
                    }
                }
            }
            _ => {
                return Err(TaskFailure::validation(
                    "PlotMS calibration export requires scatter data",
                ));
            }
        }
        Ok(())
    })
}

fn write_atomically(
    task: &TaskInvocation<'_>,
    output: &Path,
    write: impl FnOnce(
        &mut dyn Write,
        &dyn Fn(std::io::Error) -> TaskFailure,
    ) -> Result<(), TaskFailure>,
) -> Result<(), TaskFailure> {
    let parent = output_parent(output);
    let io = |error: std::io::Error| {
        TaskFailure::execution(format!("write PlotMS export {}: {error}", output.display()))
    };
    let file = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
    let mut writer = BufWriter::new(file.as_file());
    write(&mut writer, &io)?;
    writer.flush().map_err(io)?;
    drop(writer);
    if task.flag("overwrite")? {
        file.persist(output).map_err(|error| io(error.error))?;
    } else {
        file.persist_noclobber(output)
            .map_err(|error| io(error.error))?;
    }
    Ok(())
}

fn output_parent(output: &Path) -> &Path {
    output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// Bind the destination's physical parent and refuse to publish inside
/// the processing set, even through a filesystem alias to its directories.
#[cfg(unix)]
pub(super) fn msv4_pointing_destination(
    source: &Path,
    output: &Path,
) -> Result<PathBuf, TaskFailure> {
    use std::os::unix::fs::MetadataExt;

    let source = source
        .metadata()
        .map_err(|error| TaskFailure::execution(format!("read MSv4 input directory: {error}")))?;
    let path_error = |error| {
        TaskFailure::execution(format!(
            "resolve PlotMS output {}: {error}",
            output.display()
        ))
    };
    let parent = output_parent(output).canonicalize().map_err(path_error)?;
    let same_source =
        |dir: &std::fs::Metadata| (dir.dev(), dir.ino()) == (source.dev(), source.ino());
    let refused = || {
        TaskFailure::validation("PlotMS plotfile must be outside the input MSv4 store")
            .at("plotfile")
    };
    for ancestor in parent.ancestors() {
        if same_source(&ancestor.metadata().map_err(path_error)?) {
            return Err(refused());
        }
    }
    if output
        .metadata()
        .is_ok_and(|metadata| same_source(&metadata))
    {
        return Err(refused());
    }
    let filename = output.file_name().ok_or_else(|| {
        TaskFailure::validation("PlotMS plotfile must name a file").at("plotfile")
    })?;
    Ok(parent.join(filename))
}

#[cfg(unix)]
pub(super) fn write_pointing(
    task: &TaskInvocation<'_>,
    output: &Path,
    plot: &casa_ms::observation_io::pointing_plot::PointingPlot,
) -> Result<(), TaskFailure> {
    use casa_plot_data::msexplore::plotms_pointing::nearest_declination_deg;

    write_atomically(task, output, |writer, io| {
        write_header(writer, task, &task.path("vis")?, &[])?;
        let index = task.integer("plotindex")?;
        let verbose = task.flag("verbose")?;
        writeln!(writer, "# From plot {index}").map_err(io)?;
        let axes = (name(MsAxis::Time), name(MsAxis::AntDec));
        if plot.acquisitions.is_empty() {
            return write_empty_section(writer, axes.0, axes.1, verbose).map_err(io);
        }
        write_section(writer, axes.0, axes.1, verbose).map_err(io)?;
        for sample in &plot.acquisitions {
            let time_s = plot.time_origin_mjd_s + sample.time_s;
            let declination = nearest_declination_deg(
                plot.pointing.times_s(),
                plot.pointing.coefficients(),
                sample.time_s,
            );
            let x = coordinate(MsAxis::Time, time_s);
            let y = coordinate(MsAxis::AntDec, declination);
            if verbose {
                write_verbose_point(
                    writer,
                    (x, y),
                    VerbosePoint {
                        channel: 0,
                        scan: sample.scan,
                        field: sample.field,
                        antennas: [plot.antenna as i32; 2],
                        labels: [&plot.antenna_label; 2],
                        time_s,
                        frequency_ghz: plot.frequency_hz / 1e9,
                        window: plot.window as i32,
                        pol: casa_ms::stokes_name(plot.correlation),
                        observation: plot.observation as i32,
                    },
                )
                .map_err(io)?;
            } else {
                writeln!(writer, "{x} {y}").map_err(io)?;
            }
        }
        Ok(())
    })
}

fn write_header(
    output: &mut dyn Write,
    task: &TaskInvocation<'_>,
    vis: &Path,
    library: &[String],
) -> Result<(), TaskFailure> {
    let io = |error: std::io::Error| TaskFailure::execution(error.to_string());
    writeln!(
        output,
        "# file: {}",
        vis.file_name().unwrap_or(vis.as_os_str()).to_string_lossy()
    )
    .map_err(io)?;
    if task.flag("selectdata")? {
        for (name, label) in [
            ("field", "field"),
            ("spw", "spw"),
            ("timerange", "timerange"),
            ("uvrange", "uvrange"),
            ("antenna", "antenna"),
            ("scan", "scan"),
            ("correlation", "correlation/polarization"),
            ("polarization", "correlation/polarization"),
            ("array", "array"),
            ("observation", "observation"),
            ("intent", "intent"),
            ("feed", "feed"),
            ("msselect", "msselect"),
        ] {
            if let Some(value) = task.text(name)?.filter(|value| !value.is_empty()) {
                writeln!(output, "# {label}: {value}").map_err(io)?;
            }
        }
    }
    let mut average = averaging::options(task)?;
    let requested_channels = if task.flag("averagedata")? {
        // CASA records the original request even when zero disables binning.
        if average.avgtime.is_none() {
            average.avgtime = task
                .text("avgtime")?
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|&value| value == 0.0);
        }
        task.text("avgchannel")?
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|&value| value >= 0.0)
    } else {
        None
    };
    if average.scalar
        && average.avgtime.is_none()
        && requested_channels.is_none()
        && super::plotms_phasecenter::requested(task)?.is_some()
    {
        // PlotMS omits the header for a raw scalar no-op. A channel average
        // still records the request even when it uses the vector reducer.
        average.scalar = false;
    }
    write_averaging_header(output, &average, requested_channels).map_err(io)?;
    if library.is_empty() {
        return Ok(());
    }
    let label = match library {
        [filename] if !filename.contains('=') => std::path::absolute(filename)
            .map_err(io)?
            .display()
            .to_string(),
        entries => entries.join(","),
    };
    writeln!(output, "# cal library: {label}").map_err(io)
}

fn write_series(
    output: &mut dyn Write,
    metadata: &mut Metadata<'_>,
    x_axis: MsAxis,
    data: &[MsScatterSeries],
    ordinates: &[MsAxis],
    verbose: bool,
    channel_major: bool,
) -> std::io::Result<()> {
    if data.is_empty() {
        for &y in ordinates {
            write_empty_section(output, name(x_axis), name(y), verbose)?;
        }
        return Ok(());
    }
    for section in
        data.chunk_by(|left, right| left.y_index == right.y_index && left.y_axis == right.y_axis)
    {
        let y_axis = section[0].y_axis;
        if section.iter().all(|series| series.points.is_empty()) {
            write_empty_section(output, name(x_axis), name(y_axis), verbose)?;
            continue;
        }
        write_section(output, name(x_axis), name(y_axis), verbose)?;
        let averaged_ids = section[0].plotms_averaged_ids.as_ref();
        let spw_average = matches!(
            averaged_ids,
            Some(MsScatterPlotMsAverageIds::SpectralWindow { .. })
        );
        let mut points = section.iter().flat_map(|series| {
            (0..series.points.len().min(series.provenance.len())).map(move |index| (series, index))
        });
        let write = |(series, index): (&MsScatterSeries, usize)| {
            let (x, y) = series.points[index];
            write_point(
                output,
                metadata,
                (coordinate(x_axis, x), coordinate(y_axis, y)),
                &series.provenance[index],
                (series.plotms_metadata.get(index).copied(), averaged_ids),
                series.plotms_reporting_frequencies_hz.get(index).copied(),
                verbose,
            )
        };
        if channel_major
            || x_axis.is_interval_or_wavelength()
            || y_axis.is_interval_or_wavelength()
            || y_axis == MsAxis::UvDistance
        {
            let mut ordered = points.collect::<Vec<_>>();
            ordered.sort_unstable_by_key(|&(series, index)| {
                let point = &series.provenance[index];
                let display = series.plotms_metadata.get(index);
                if spw_average && let Some(display) = display {
                    return (
                        display.averaging_group.unwrap_or(point.row),
                        display.channel,
                        point.corr,
                    );
                }
                point.plotms_order(display.and_then(|metadata| metadata.averaging_group))
            });
            ordered.into_iter().try_for_each(write)?;
        } else {
            points.try_for_each(write)?;
        }
    }
    Ok(())
}

fn write_curves(
    output: &mut dyn Write,
    metadata: &mut Metadata<'_>,
    x_axis: MsAxis,
    curves: &[Curve],
    verbose: bool,
) -> std::io::Result<()> {
    for curve in curves {
        write_section(output, name(x_axis), curve.axis.label(), verbose)?;
        for sample in &curve.samples {
            write_point(
                output,
                metadata,
                (coordinate(x_axis, sample.x), significant(sample.y)),
                &sample.point,
                (Some(sample.display), None),
                Some(sample.frequency),
                verbose,
            )?;
        }
    }
    Ok(())
}

fn write_section(output: &mut dyn Write, x: &str, y: &str, verbose: bool) -> std::io::Result<()> {
    if verbose {
        writeln!(
            output,
            "# x y chan scan field ant1 ant2 ant1name ant2name time freq spw poln obs"
        )?;
        writeln!(
            output,
            "# {x} {y} None None None None None None None MJD(seconds) GHz None None None"
        )
    } else {
        writeln!(output, "# x y ")?;
        writeln!(output, "# {x} {y}")
    }
}

fn write_empty_section(
    output: &mut dyn Write,
    x: &str,
    y: &str,
    verbose: bool,
) -> std::io::Result<()> {
    if verbose {
        writeln!(output, "# x y scan field ant1 ant1name time spw obs")?;
        writeln!(
            output,
            "# {x} {y} None None None None MJD(seconds) None None None"
        )?;
    } else {
        writeln!(output, "# x y ")?;
        writeln!(output, "# {x} {y}")?;
    }
    writeln!(output, "# No data to export")
}

fn write_point(
    output: &mut dyn Write,
    metadata: &mut Metadata<'_>,
    (x, y): (String, String),
    point: &MsScatterPointRef,
    (display, averaged): (
        Option<MsScatterPlotMsMetadata>,
        Option<&MsScatterPlotMsAverageIds>,
    ),
    frequency: Option<f64>,
    verbose: bool,
) -> std::io::Result<()> {
    if !verbose {
        return writeln!(output, "{x} {y}");
    }
    let averaged_baselines = metadata.averaged_baselines;
    let row = metadata.row(point.row)?;
    let order = display.and_then(|point| point.averaging_group);
    let (scan_field, antenna) = match averaged.zip(order) {
        Some((MsScatterPlotMsAverageIds::ScanAndField(ids), order)) => {
            (ids.get(order).copied(), None)
        }
        Some((MsScatterPlotMsAverageIds::Antenna(ids), order)) => (None, ids.get(order).copied()),
        Some((MsScatterPlotMsAverageIds::ScanFieldAndAntenna(ids), order)) => ids
            .get(order)
            .map_or((None, None), |&(scan, field, antenna)| {
                (Some((scan, field)), Some(antenna))
            }),
        Some((MsScatterPlotMsAverageIds::SpectralWindow { antenna_ids, .. }, order)) => (
            None,
            antenna_ids
                .as_deref()
                .and_then(|ids| ids.get(order))
                .copied(),
        ),
        None => (None, None),
    };
    let spectral_window = match averaged.zip(order) {
        Some((
            MsScatterPlotMsAverageIds::SpectralWindow {
                groups, row_groups, ..
            },
            order,
        )) => row_groups
            .get(order)
            .and_then(|&group| groups.get(group))
            .and_then(Option::as_ref),
        _ => None,
    };
    let (scan, field) = scan_field
        .or_else(|| spectral_window.and_then(|window| window.scan_field))
        .unwrap_or((row.scan, row.field));
    let (ant1, ant2, ant1name, ant2name) = if averaged_baselines {
        (-1, -1, "*", "*")
    } else if let Some(antenna) = antenna {
        let name = if antenna == row.ant1 {
            &row.ant1name
        } else {
            &row.ant2name
        };
        (antenna, -1, name.as_str(), "*")
    } else {
        (
            row.ant1,
            row.ant2,
            row.ant1name.as_str(),
            row.ant2name.as_str(),
        )
    };
    let frequency = frequency
        .or_else(|| spectral_window?.frequency_hz(display?.channel))
        .unwrap_or_else(|| {
            row.frequencies
                .get(point.chan_start..point.chan_end)
                .filter(|values| !values.is_empty())
                .map_or(f64::NAN, |values| {
                    values.iter().sum::<f64>() / values.len() as f64
                })
        })
        / 1e9;
    let pol = row
        .correlations
        .get(point.corr)
        .map_or("?", |&code| casa_ms::stokes_name(code));
    write_verbose_point(
        output,
        (x, y),
        VerbosePoint {
            channel: display.map_or(point.chan_start, |point| point.channel),
            scan,
            field,
            antennas: [ant1, ant2],
            labels: [ant1name, ant2name],
            time_s: display
                .and_then(|point| point.average_time)
                .unwrap_or(row.time),
            frequency_ghz: frequency,
            window: spectral_window.map_or(row.spw, |window| window.spectral_window),
            pol,
            observation: row.observation,
        },
    )
}

struct VerbosePoint<'a> {
    channel: usize,
    scan: i32,
    field: i32,
    antennas: [i32; 2],
    labels: [&'a str; 2],
    time_s: f64,
    frequency_ghz: f64,
    window: i32,
    pol: &'a str,
    observation: i32,
}

fn write_verbose_point(
    output: &mut dyn Write,
    (x, y): (String, String),
    point: VerbosePoint<'_>,
) -> std::io::Result<()> {
    let VerbosePoint {
        channel,
        scan,
        field,
        antennas: [ant1, ant2],
        labels: [ant1name, ant2name],
        time_s,
        frequency_ghz,
        window,
        pol,
        observation,
    } = point;
    writeln!(
        output,
        "{x} {y} {channel} {scan} {field} {ant1} {ant2} {ant1name} {ant2name} {time_s:.3} {frequency_ghz:.9} {window} {pol} {observation}"
    )
}

fn coordinate(axis: MsAxis, value: f64) -> String {
    match axis {
        MsAxis::Time => format!("{value:.3}"),
        MsAxis::Frequency => format!("{:.9}", value / 1e9),
        MsAxis::AntRa
        | MsAxis::AntDec
        | MsAxis::AntennaAzimuth
        | MsAxis::AntennaElevation
        | MsAxis::Elevation => {
            format!("{value:.5}")
        }
        _ => significant(value),
    }
}

enum MetadataBackend<'a> {
    Native {
        ms: &'a MeasurementSet,
        time: TimeColumn<'a>,
        antennas: Vec<String>,
        frequencies: HashMap<i32, Arc<[f64]>>,
        correlations: HashMap<i32, Arc<[i32]>>,
    },
    #[cfg(unix)]
    Observation(&'a [casa_plot_data::msexplore::ObservationPlotRowMeta]),
}

pub(super) struct Metadata<'a> {
    backend: MetadataBackend<'a>,
    averaged_baselines: bool,
    last_row: Option<(usize, Row)>,
}

pub(super) struct Row {
    ant1: i32,
    ant2: i32,
    ant1name: String,
    ant2name: String,
    pub(super) field: i32,
    pub(super) scan: i32,
    pub(super) spw: i32,
    pub(super) observation: i32,
    pub(super) time: f64,
    frequencies: Arc<[f64]>,
    correlations: Arc<[i32]>,
}

impl<'a> Metadata<'a> {
    pub(super) fn new(source: MetadataSource<'a>) -> std::io::Result<Self> {
        let backend = match source {
            MetadataSource::Native(ms) => {
                let antenna = ms.antenna().map_err(std::io::Error::other)?;
                let antennas = (0..antenna.row_count())
                    .map(|row| Ok(format!("{}@{}", antenna.name(row)?, antenna.station(row)?)))
                    .collect::<casa_ms::MsResult<Vec<_>>>()
                    .map_err(std::io::Error::other)?;
                MetadataBackend::Native {
                    ms,
                    time: TimeColumn::new(ms.main_table()),
                    antennas,
                    frequencies: HashMap::new(),
                    correlations: HashMap::new(),
                }
            }
            #[cfg(unix)]
            MetadataSource::Observation(rows) => MetadataBackend::Observation(rows),
        };
        Ok(Self {
            backend,
            averaged_baselines: false,
            last_row: None,
        })
    }

    pub(super) fn row(&mut self, row: usize) -> std::io::Result<&Row> {
        if self
            .last_row
            .as_ref()
            .is_none_or(|(index, _)| *index != row)
        {
            let metadata = self.read_row(row)?;
            self.last_row = Some((row, metadata));
        }
        Ok(&self.last_row.as_ref().expect("selected row loaded").1)
    }

    fn read_row(&mut self, row: usize) -> std::io::Result<Row> {
        match &mut self.backend {
            #[cfg(unix)]
            MetadataBackend::Observation(rows) => {
                let meta = rows.get(row).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("missing observation row metadata at index {row}"),
                    )
                })?;
                let correlations = meta
                    .corr_names
                    .iter()
                    .map(|name| {
                        casa_core::Correlation::ALL
                            .iter()
                            .find(|c| c.label() == name)
                            .map_or(0, |c| c.casacore_code())
                    })
                    .collect::<Vec<_>>()
                    .into();
                Ok(Row {
                    ant1: meta.ant1,
                    ant2: meta.ant2,
                    ant1name: meta.ant1_name.clone(),
                    ant2name: meta.ant2_name.clone(),
                    field: meta.field_id,
                    scan: meta.scan,
                    spw: meta.spw_id,
                    observation: meta.obs_id,
                    time: meta.time_mjd_s,
                    frequencies: Arc::clone(&meta.channel_frequencies_hz),
                    correlations,
                })
            }
            MetadataBackend::Native {
                ms,
                time,
                antennas,
                frequencies,
                correlations,
            } => {
                let ms = *ms;
                let table = ms.main_table();
                let get = |column: main_ids::ScalarIdColumn<'_>| {
                    column.get(row).map_err(std::io::Error::other)
                };
                let ddid = get(main_ids::data_desc_id(table))? as usize;
                let dd = ms.data_description().map_err(std::io::Error::other)?;
                let spw = dd.spectral_window_id(ddid).map_err(std::io::Error::other)?;
                let pol = dd.polarization_id(ddid).map_err(std::io::Error::other)?;
                let frequencies = match frequencies.entry(spw) {
                    Entry::Occupied(entry) => Arc::clone(entry.get()),
                    Entry::Vacant(entry) => Arc::clone(
                        entry.insert(
                            ms.spectral_window()
                                .and_then(|table| table.chan_freq(spw as usize))
                                .map_err(std::io::Error::other)?
                                .into(),
                        ),
                    ),
                };
                let correlations = match correlations.entry(pol) {
                    Entry::Occupied(entry) => Arc::clone(entry.get()),
                    Entry::Vacant(entry) => Arc::clone(
                        entry.insert(
                            ms.polarization()
                                .and_then(|table| table.corr_type(pol as usize))
                                .map_err(std::io::Error::other)?
                                .into(),
                        ),
                    ),
                };
                let name = |id: i32| {
                    antennas
                        .get(id as usize)
                        .cloned()
                        .unwrap_or_else(|| "*".into())
                };
                let ant1 = get(main_ids::antenna1(table))?;
                let ant2 = get(main_ids::antenna2(table))?;
                Ok(Row {
                    ant1,
                    ant2,
                    ant1name: name(ant1),
                    ant2name: name(ant2),
                    field: get(main_ids::field_id(table))?,
                    scan: get(main_ids::scan_number(table))?,
                    spw,
                    observation: get(main_ids::observation_id(table))?,
                    time: time.get_mjd_seconds(row).map_err(std::io::Error::other)?,
                    frequencies,
                    correlations,
                })
            }
        }
    }
}
