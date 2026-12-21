// SPDX-License-Identifier: LGPL-3.0-or-later
// Shared fixture and parity assertion helpers for `ms_plots*` integration tests.

#![allow(dead_code)]

use std::fs::File;
use std::path::{Path, PathBuf};

use casa_ms::MeasurementSet;
use flate2::read::GzDecoder;
use tar::Archive;
use tempfile::tempdir;

pub fn unpack_fixture_ms(archive_name: &str) -> (tempfile::TempDir, PathBuf) {
    let temp = tempdir().expect("tempdir");
    let archive_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("libs/casacore")
        .join("casa-ms")
        .join("tests")
        .join("fixtures")
        .join(archive_name);
    let archive_file = File::open(&archive_path).expect("open fixture archive");
    let mut archive = Archive::new(GzDecoder::new(archive_file));
    archive.unpack(temp.path()).expect("unpack fixture archive");

    let ms_dir_name = archive_name
        .strip_suffix(".tgz")
        .expect("fixture archive suffix");
    let ms_path = temp
        .path()
        .join(Path::new(ms_dir_name).file_name().unwrap());
    assert!(
        ms_path.is_dir(),
        "expected unpacked MS at {}",
        ms_path.display()
    );
    (temp, ms_path)
}

pub struct StreamedPlotCase<'a> {
    pub name: &'a str,
    pub data_column: casa_plot_data::msexplore::MsDataColumn,
    pub extended_derived: bool,
    pub x_axis: casa_plot_data::msexplore::MsAxis,
    pub y_axis: casa_plot_data::msexplore::MsAxis,
    pub avgtime: Option<f64>,
    pub avgchannel: Option<usize>,
    pub avgscan: bool,
    pub avgfield: bool,
    pub avgbaseline: bool,
    pub color_by: casa_plot_data::msexplore::MsColorAxis,
    pub corr: Option<&'a str>,
    pub spw: Option<&'a str>,
    pub iteraxis: Option<casa_plot_data::msexplore::MsIterationAxis>,
    pub freqframe: Option<&'a str>,
    pub restfreq: Option<&'a str>,
    pub veldef: &'a str,
    pub header_items: &'a [casa_plot_data::msexplore::MsPageHeaderItem],
    pub clock_labels: bool,
    pub x_scale: f64,
    pub tol: f64,
    pub check_stream_bounds: bool,
}

impl Default for StreamedPlotCase<'_> {
    fn default() -> Self {
        Self {
            name: "",
            data_column: casa_plot_data::msexplore::MsDataColumn::Data,
            extended_derived: false,
            x_axis: casa_plot_data::msexplore::MsAxis::Channel,
            y_axis: casa_plot_data::msexplore::MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgscan: false,
            avgfield: false,
            avgbaseline: false,
            color_by: casa_plot_data::msexplore::MsColorAxis::None,
            corr: None,
            spw: None,
            iteraxis: None,
            freqframe: None,
            restfreq: None,
            veldef: "RADIO",
            header_items: &[],
            clock_labels: false,
            x_scale: 1.0,
            tol: 1e-11,
            check_stream_bounds: false,
        }
    }
}

pub fn assert_streamed_plotms_case(
    ms: &MeasurementSet,
    path: &std::path::Path,
    temp_dir: &std::path::Path,
    case: StreamedPlotCase<'_>,
) {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::{PlotLayerData, msexplore::*};

    let columns = || PlotMsColumnSelection {
        x: None,
        secondary_y: None,
        additional_y: &[],
        weights: [None; 3],
        raw_symbols: None,
        pointing: None,
        phasecenter: None,
        extended_derived: case.extended_derived,
        implicit_derived_model: false,
    };
    type PanelView<'a> = (&'a str, &'a [MsScatterSeries]);
    struct ExtractedPayload<'a> {
        headers: &'a [String],
        x_label: &'a str,
        y_label: &'a str,
        fixed_x: Option<(f64, f64)>,
        fixed_y: Option<(f64, f64)>,
        panels: Vec<PanelView<'a>>,
    }
    fn extract_panels<'a>(payload: &'a MsPlotPayload, name: &str) -> ExtractedPayload<'a> {
        match payload {
            MsPlotPayload::Scatter(plot) => ExtractedPayload {
                headers: &plot.header_lines,
                x_label: &plot.x_label,
                y_label: &plot.y_label,
                fixed_x: plot.fixed_x_bounds,
                fixed_y: plot.fixed_y_bounds,
                panels: vec![(plot.summary.as_str(), plot.series.as_slice())],
            },
            MsPlotPayload::ScatterGrid(grid) => ExtractedPayload {
                headers: &grid.header_lines,
                x_label: &grid.x_label,
                y_label: &grid.y_label,
                fixed_x: grid.fixed_x_bounds,
                fixed_y: grid.fixed_y_bounds,
                panels: grid
                    .panels
                    .iter()
                    .map(|p| (p.summary.as_str(), p.series.as_slice()))
                    .collect(),
            },
            _ => panic!("{name}: expected Scatter or ScatterGrid"),
        }
    }

    let name = case.name;
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.data_column = case.data_column;
    plot.x_axis = case.x_axis;
    plot.y_axes = vec![case.y_axis];
    plot.color_by = case.color_by;
    plot.averaging.avgtime = case.avgtime;
    plot.averaging.avgchannel = case.avgchannel;
    plot.averaging.avgscan = case.avgscan;
    plot.averaging.avgfield = case.avgfield;
    plot.averaging.avgbaseline = case.avgbaseline;
    plot.iteration.iteraxis = case.iteraxis;
    plot.transforms.freqframe = case.freqframe.map(str::to_string);
    plot.transforms.restfreq = case.restfreq.map(str::to_string);
    plot.transforms.veldef = case.veldef.to_string();
    let spec = MsExploreSpec {
        ms_path: path.to_path_buf(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            correlation: case.corr.map(str::to_string),
            spw: case.spw.map(str::to_string),
            ..Default::default()
        },
        header_items: case.header_items.to_vec(),
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let (inline, inline_clock) =
        build_uncalibrated_plotms_payload(ms, &spec, columns(), false, None, case.clock_labels)
            .unwrap();
    let i_ext = extract_panels(&inline, name);
    let inline_panels = i_ext.panels;
    let dest = temp_dir.join(format!("{name}.bin"));
    File::create(&dest).unwrap();
    let figure = build_uncalibrated_plotms_figure(
        ms,
        &spec,
        columns(),
        false,
        None,
        case.clock_labels,
        Some(&dest),
    )
    .unwrap();
    assert_eq!(
        figure.clock_reference, inline_clock,
        "{name}: clock_reference"
    );
    let s_ext = extract_panels(&figure.layout, name);
    let stream_panels = s_ext.panels;
    assert_eq!(s_ext.headers, i_ext.headers, "{name}: header_lines");
    assert_eq!(
        (s_ext.x_label, s_ext.y_label, s_ext.fixed_x, s_ext.fixed_y),
        (i_ext.x_label, i_ext.y_label, i_ext.fixed_x, i_ext.fixed_y),
        "{name}: axis meta"
    );
    assert_eq!(
        stream_panels.len(),
        inline_panels.len(),
        "{name}: panel count"
    );
    if case.check_stream_bounds {
        assert!(
            !figure.spectra.is_empty(),
            "{name}: must hit streaming path"
        );
    }
    assert_eq!(
        figure.spectra.len(),
        stream_panels.len(),
        "{name}: spectra panel count"
    );
    let bytes = std::fs::read(&dest).unwrap();
    let rel_diff = |g: f64, e: f64| {
        if (g.is_nan() && e.is_nan())
            || (g.is_infinite() && e.is_infinite() && g.is_sign_positive() == e.is_sign_positive())
        {
            0.0
        } else {
            (g - e).abs() / e.abs().max(1.0)
        }
    };
    for (p_idx, ((i_sum, i_series), (s_sum, s_series))) in
        inline_panels.iter().zip(&stream_panels).enumerate()
    {
        assert_eq!(s_sum, i_sum, "{name} panel {p_idx}: summary");
        assert_eq!(
            s_series.len(),
            i_series.len(),
            "{name} panel {p_idx}: series len"
        );
        for (s_idx, (is_, ss)) in i_series.iter().zip(*s_series).enumerate() {
            assert_eq!(
                ss.label, is_.label,
                "{name} panel {p_idx} series {s_idx}: label"
            );
            if case.check_stream_bounds {
                assert_eq!(
                    ss.points.len(),
                    2,
                    "{name}: streamed layout must keep 2 extrema"
                );
                assert!(ss.provenance.is_empty() && ss.plotms_metadata.is_empty());
                let (mut xmin, mut xmax, mut ymin, mut ymax) = (
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                );
                for &(px, py) in &is_.points {
                    xmin = xmin.min(px);
                    xmax = xmax.max(px);
                    if py.is_finite() {
                        ymin = ymin.min(py);
                        ymax = ymax.max(py);
                    }
                }
                let e_max = rel_diff(ss.points[0].0, xmin)
                    .max(rel_diff(ss.points[1].0, xmax))
                    .max(rel_diff(ss.points[0].1, ymin))
                    .max(rel_diff(ss.points[1].1, ymax));
                assert!(
                    e_max <= case.tol,
                    "{name} panel {p_idx} series {s_idx}: extrema diff {e_max}"
                );
            }
            let PlotLayerData::Points { x, y } = &figure.spectra[p_idx][s_idx] else {
                panic!("{name}: expected Points layer");
            };
            assert_eq!(x.shape[0] as usize, is_.points.len(), "{name} point count");
            let mut got = Vec::with_capacity(is_.points.len());
            for i in 0..is_.points.len() {
                let xo = (x.offset_bytes + (i as u64) * x.strides_bytes[0]) as usize;
                let yo = (y.offset_bytes + (i as u64) * y.strides_bytes[0]) as usize;
                got.push((
                    f64::from_le_bytes(bytes[xo..xo + 8].try_into().unwrap()) * case.x_scale,
                    f64::from_le_bytes(bytes[yo..yo + 8].try_into().unwrap()),
                ));
            }
            let mut exp = is_.points.clone();
            let cmp =
                |a: &(f64, f64), b: &(f64, f64)| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1));
            got.sort_by(cmp);
            exp.sort_by(cmp);
            let max_diff = got.iter().zip(&exp).fold(0.0_f64, |acc, (g, e)| {
                acc.max(rel_diff(g.0, e.0)).max(rel_diff(g.1, e.1))
            });
            assert!(
                max_diff <= case.tol,
                "{name} panel {p_idx} series {s_idx}: max rel diff {max_diff}"
            );
        }
    }
}

pub fn prepare_derived_fixture_ms(
    temp_dir: &Path,
    name: &str,
    include_corrected: bool,
    complex64_model: bool,
    include_zero_model: bool,
) -> PathBuf {
    use casa_core::{ArrayValue, Complex32, Complex64, PrimitiveType, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions};

    let (_unpack_tmp, src) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    let dst = temp_dir.join(name);
    let mut copy_stack = vec![(src, dst.clone())];
    while let Some((from, to)) = copy_stack.pop() {
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(&from).unwrap() {
            let entry = entry.unwrap();
            let src_path = entry.path();
            let dst_path = to.join(entry.file_name());
            if src_path.is_dir() {
                copy_stack.push((src_path, dst_path));
            } else {
                std::fs::copy(&src_path, &dst_path).unwrap();
            }
        }
    }

    let mut table = Table::open(TableOptions::new(&dst)).unwrap();
    let nrows = table.row_count();
    let model_dtype = if complex64_model {
        PrimitiveType::Complex64
    } else {
        PrimitiveType::Complex32
    };
    if table
        .schema()
        .is_none_or(|s| !s.contains_column("MODEL_DATA"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("MODEL_DATA", model_dtype, Some(2)),
                None,
            )
            .unwrap();
    }
    if include_corrected
        && table
            .schema()
            .is_none_or(|s| !s.contains_column("CORRECTED_DATA"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("CORRECTED_DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
    }
    if include_corrected
        && table
            .schema()
            .is_none_or(|s| !s.contains_column("WEIGHT_SPECTRUM"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
    }
    for row in 0..nrows {
        let data_arr = match table
            .cell_accessor(row, "DATA")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        {
            ArrayValue::Complex32(a) => a,
            other => panic!("expected Complex32 DATA, got {:?}", other.primitive_type()),
        };
        let shape = data_arr.shape().to_vec();
        let n_corr = shape[0];
        let n_chan = shape[1];
        // Distinct WEIGHT vs SIGMA so Observed vs Calibrated weighting is distinguishable.
        let weights = ndarray::ArrayD::from_shape_vec(
            ndarray::IxDyn(&[n_corr]),
            (0..n_corr)
                .map(|c| 2.0_f32 + 0.5 * c as f32 + 0.1 * (row % 7) as f32)
                .collect(),
        )
        .unwrap();
        let sigmas = ndarray::ArrayD::from_shape_vec(
            ndarray::IxDyn(&[n_corr]),
            (0..n_corr)
                .map(|c| 0.4_f32 + 0.3 * c as f32 + 0.05 * ((row + 3) % 5) as f32)
                .collect(),
        )
        .unwrap();
        table
            .cell_accessor_mut(row, "WEIGHT")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(weights)))
            .unwrap();
        table
            .cell_accessor_mut(row, "SIGMA")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(sigmas)))
            .unwrap();

        if complex64_model {
            let mut m = ndarray::ArrayD::<Complex64>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    let re = 1.2 + 0.1 * c as f64 + 0.05 * k as f64;
                    let im = -0.3 + 0.04 * (row % 5) as f64;
                    m[[c, k]] = Complex64::new(re, im);
                }
            }
            table
                .cell_accessor_mut(row, "MODEL_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex64(m)))
                .unwrap();
        } else {
            let mut m = ndarray::ArrayD::<Complex32>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    let re = 1.2_f32 + 0.1 * c as f32 + 0.05 * k as f32;
                    let im = -0.3_f32 + 0.04 * (row % 5) as f32;
                    m[[c, k]] = if include_zero_model && row == 1 && k == 2 && c == 0 {
                        Complex32::new(0.0, 0.0)
                    } else {
                        Complex32::new(re, im)
                    };
                }
            }
            table
                .cell_accessor_mut(row, "MODEL_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex32(m)))
                .unwrap();
        }
        if include_corrected {
            let mut corr = data_arr.clone();
            let mut wspec = ndarray::ArrayD::<f32>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    corr[[c, k]] = corr[[c, k]] * Complex32::new(1.15, -0.08)
                        + Complex32::new(0.05 * k as f32, -0.02 * c as f32);
                    wspec[[c, k]] = 1.0_f32 + 0.25 * (k as f32) + 0.5 * (c as f32);
                }
            }
            table
                .cell_accessor_mut(row, "CORRECTED_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex32(corr)))
                .unwrap();
            table
                .cell_accessor_mut(row, "WEIGHT_SPECTRUM")
                .unwrap()
                .set(Value::Array(ArrayValue::Float32(wspec)))
                .unwrap();
        }
    }
    table.save(TableOptions::new(&dst)).unwrap();
    dst
}
