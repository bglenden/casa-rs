// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for stateful multi-`plotindex` PlotMS overlays in `casa-plot-data`.

mod ms_plots_support;

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::{MeasurementSet, MeasurementSetSummaryOutputFormat, MsSelection};
use casa_plot_data::msexplore::{
    MsAxis, MsColorAxis, MsDataColumn, MsExploreSpec, MsPageExportRange, MsPlotPreset, MsPlotSpec,
    PlotMsColumnSelection, build_uncalibrated_plotms_figure,
};
use casa_plot_data::plot_document::plotms_visibility_document;
use casa_plot_data::{
    OverlayAxisRange, OverlayDocumentSlot, PlotDocument, PlotLayerData, PlotOverlayError,
    PlotOverlaySession, PlotPayloadStrategy, PlotPayloadWriter, append_payload_file,
    compose_overlay_document, parse_overlay_layer_id, rebase_binary_arrays,
};
use casa_tables::{Table, TableOptions};
use ms_plots_support::unpack_fixture_ms;
use ndarray::{Array1, Array2, Array3};
use tempfile::{TempDir, tempdir};

/// Build a small synthetic MS fixture with controlled UV distance and WEIGHT ranges.
fn synthetic_uv_weight_ms(
    uv_start: f64,
    uv_end: f64,
    wt_start: f32,
    wt_end: f32,
) -> (TempDir, PathBuf, Vec<(f64, f64)>) {
    let (dir, ms_path) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    let mut table = Table::open(TableOptions::new(&ms_path)).expect("open writable MS");
    let nrows = table.row_count();
    let mut expected = Vec::new();
    for row in 0..nrows {
        let frac = if nrows > 1 {
            row as f64 / (nrows - 1) as f64
        } else {
            0.0
        };
        let uv = uv_start + frac * (uv_end - uv_start);
        let wt = wt_start + frac as f32 * (wt_end - wt_start);
        let uvw = Array1::from_vec(vec![uv, 0.0, 0.0]).into_dyn();
        table
            .cell_accessor_mut(row, "UVW")
            .expect("UVW")
            .set(Value::Array(ArrayValue::Float64(uvw)))
            .expect("set UVW");
        let ncorr = match table
            .cell_accessor(row, "WEIGHT")
            .expect("WEIGHT")
            .array()
            .expect("weight array")
        {
            ArrayValue::Float32(arr) => arr.len(),
            other => panic!("unexpected WEIGHT type: {other:?}"),
        };
        let weights = Array1::from_elem(ncorr, wt).into_dyn();
        table
            .cell_accessor_mut(row, "WEIGHT")
            .expect("WEIGHT")
            .set(Value::Array(ArrayValue::Float32(weights)))
            .expect("set WEIGHT");
        let flag_shape = match table
            .cell_accessor(row, "FLAG")
            .expect("FLAG")
            .array()
            .expect("flag array")
        {
            ArrayValue::Bool(arr) => arr.shape().to_vec(),
            other => panic!("unexpected FLAG type: {other:?}"),
        };
        let flags = match flag_shape.as_slice() {
            [a, b] => Array2::from_elem((*a, *b), false).into_dyn(),
            [a, b, c] => Array3::from_elem((*a, *b, *c), false).into_dyn(),
            other => panic!("unexpected FLAG shape: {other:?}"),
        };
        table
            .cell_accessor_mut(row, "FLAG")
            .expect("FLAG")
            .set(Value::Array(ArrayValue::Bool(flags)))
            .expect("set FLAG");
        table
            .cell_accessor_mut(row, "FLAG_ROW")
            .expect("FLAG_ROW")
            .set(Value::Scalar(ScalarValue::Bool(false)))
            .expect("set FLAG_ROW");
        for _ in 0..ncorr {
            expected.push((uv, f64::from(wt)));
        }
    }
    table
        .save(TableOptions::new(&ms_path))
        .expect("save modified MS");
    (dir, ms_path, expected)
}

#[derive(Clone)]
struct SlotRecipe {
    ms_path: PathBuf,
    x_axis: MsAxis,
    y_axis: MsAxis,
    spw: String,
    cell: [u32; 2],
    fixed_range: OverlayAxisRange,
}

fn build_slot_document(recipe: &SlotRecipe, payload_path: &Path) -> Result<PlotDocument, String> {
    let ms = MeasurementSet::open(&recipe.ms_path).map_err(|e| e.to_string())?;
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsUvDistance);
    plot.preset = None;
    plot.x_axis = recipe.x_axis;
    plot.y_axes = vec![recipe.y_axis];
    plot.data_column = MsDataColumn::Data;
    plot.color_by = MsColorAxis::None;
    let spec = MsExploreSpec {
        ms_path: recipe.ms_path.clone(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            selectdata: true,
            spw: Some(recipe.spw.clone()),
            ..MsSelection::default()
        },
        header_items: Vec::new(),
        page_title: None,
        exprange: MsPageExportRange::Current,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let figure = build_uncalibrated_plotms_figure(
        &ms,
        &spec,
        PlotMsColumnSelection {
            x: None,
            secondary_y: None,
            additional_y: &[],
            weights: [None; 3],
            raw_symbols: None,
            pointing: None,
            phasecenter: None,
            extended_derived: false,
            implicit_derived_model: false,
        },
        false,
        None,
        recipe.x_axis == MsAxis::Time || recipe.y_axis == MsAxis::Time,
        None,
    )?;
    let mut doc = plotms_visibility_document(&figure.layout);
    std::fs::File::create(payload_path).map_err(|e| e.to_string())?;
    let mut writer = PlotPayloadWriter::open(payload_path).map_err(|e| e.to_string())?;
    for (index, layer) in doc.layers.iter_mut().enumerate() {
        layer.id = format!("0-visibility-0-{index}");
        let x = writer
            .values(std::mem::take(&mut layer.x_values))
            .map_err(|e| e.to_string())?;
        let y = writer
            .values(std::mem::take(&mut layer.y_values))
            .map_err(|e| e.to_string())?;
        layer.data = Some(PlotLayerData::Points { x, y });
        layer.payload_strategy = PlotPayloadStrategy::BinaryArrays;
    }
    let bytes = writer.finish().map_err(|e| e.to_string())?;
    doc.validate_payload(bytes).map_err(|e| e.to_string())?;
    Ok(doc)
}

fn read_binary_points(payload: &[u8], data: &PlotLayerData) -> Vec<(f64, f64)> {
    let PlotLayerData::Points { x, y } = data else {
        panic!("expected binary point coordinates");
    };
    let read_f64s = |offset: u64, count: u64| -> Vec<f64> {
        let start = offset as usize;
        let end = start + (count as usize) * 8;
        payload[start..end]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|chunk| f64::from_le_bytes(*chunk))
            .collect()
    };
    let xs = read_f64s(x.offset_bytes, x.shape[0]);
    let ys = read_f64s(y.offset_bytes, y.shape[0]);
    xs.into_iter().zip(ys).collect()
}

fn render_session_overlay(
    session: &PlotOverlaySession<SlotRecipe>,
    grid: [u32; 2],
    work: &Path,
) -> Result<(PlotDocument, Vec<u8>), PlotOverlayError> {
    let merged_path = work.join("merged.bin");
    std::fs::File::create(&merged_path).map_err(|e| PlotOverlayError::Payload(e.to_string()))?;
    let mut docs = Vec::with_capacity(session.len());
    let mut total_bytes = 0u64;
    for (plot_index, recipe) in session.slots().iter().enumerate() {
        let slot_path = work.join(format!("slot_{plot_index}.bin"));
        let mut doc = build_slot_document(recipe, &slot_path).map_err(PlotOverlayError::Payload)?;
        let (offset, total) = append_payload_file(&merged_path, &slot_path)
            .map_err(|e| PlotOverlayError::Payload(e.to_string()))?;
        total_bytes = total;
        rebase_binary_arrays(&mut doc, offset)?;
        docs.push((plot_index, recipe, doc));
    }
    let slots: Vec<OverlayDocumentSlot<'_>> = docs
        .iter()
        .map(|(plot_index, recipe, doc)| OverlayDocumentSlot {
            plot_index: *plot_index,
            cell: recipe.cell,
            document: doc,
            fixed_range: recipe.fixed_range,
            explicit_title: false,
            explicit_xlabel: false,
            explicit_ylabel: false,
        })
        .collect();
    let composed = compose_overlay_document(&slots, grid)?;
    composed
        .validate_payload(total_bytes)
        .map_err(|e| PlotOverlayError::Payload(e.to_string()))?;
    let bytes =
        std::fs::read(&merged_path).map_err(|e| PlotOverlayError::Payload(e.to_string()))?;
    Ok((composed, bytes))
}

#[test]
fn two_call_uvdist_weight_overlay_retains_both_datasets_and_resets_on_clearplots() {
    let (_dir_a, ms_a, expected_a) = synthetic_uv_weight_ms(10.0, 40.0, 1.0, 2.0);
    let (_dir_b, ms_b, expected_b) = synthetic_uv_weight_ms(50.0, 90.0, 3.0, 4.0);
    let work = tempdir().expect("work dir");

    let mut session = PlotOverlaySession::new();
    let mut isolated = PlotOverlaySession::new();

    // Call 1: plotindex=0, clearplots=true (12m-like dataset).
    let recipe_a = SlotRecipe {
        ms_path: ms_a,
        x_axis: MsAxis::UvDistance,
        y_axis: MsAxis::Weight,
        spw: "0:1".into(),
        cell: [0, 0],
        fixed_range: OverlayAxisRange::default(),
    };
    let s0 = session.stage(true, 0, recipe_a).expect("stage slot 0");
    session.commit(s0);
    assert_eq!(session.len(), 1);
    assert!(isolated.is_empty());

    // Call 2: plotindex=1, clearplots=false (7m-like dataset).
    let recipe_b = SlotRecipe {
        ms_path: ms_b.clone(),
        x_axis: MsAxis::UvDistance,
        y_axis: MsAxis::Weight,
        spw: "0:1".into(),
        cell: [0, 0],
        fixed_range: OverlayAxisRange::default(),
    };
    let s1 = session
        .stage(false, 1, recipe_b.clone())
        .expect("stage slot 1");
    session.commit(s1);
    assert_eq!(session.len(), 2);

    let (overlay, bytes) = render_session_overlay(&session, [1, 1], work.path()).expect("overlay");
    assert!(overlay.panels.is_empty());
    assert_eq!(overlay.layers.len(), 2);
    assert_eq!(
        parse_overlay_layer_id(&overlay.layers[0].id).map(|(i, _)| i),
        Some(0)
    );
    assert_eq!(
        parse_overlay_layer_id(&overlay.layers[1].id).map(|(i, _)| i),
        Some(1)
    );

    // Shared X/Y axis bounds cover both datasets cleanly.
    let x_axis = &overlay.axes[0];
    let y_axis = &overlay.axes[1];
    assert!(x_axis.lower <= 10.0 && x_axis.upper >= 90.0, "{x_axis:?}");
    assert!(y_axis.lower <= 1.0 && y_axis.upper >= 4.0, "{y_axis:?}");

    // Both unaveraged coordinate sets survive binary payload merging and rebasing.
    let pts0 = read_binary_points(&bytes, overlay.layers[0].data.as_ref().unwrap());
    let pts1 = read_binary_points(&bytes, overlay.layers[1].data.as_ref().unwrap());
    assert_eq!(pts0.len(), expected_a.len());
    assert_eq!(pts1.len(), expected_b.len());
    for ((ax, ay), (ex, ey)) in pts0.iter().zip(&expected_a) {
        assert!((ax - ex).abs() < 1e-9 && (ay - ey).abs() < 1e-6);
    }
    for ((ax, ay), (ex, ey)) in pts1.iter().zip(&expected_b) {
        assert!((ax - ex).abs() < 1e-9 && (ay - ey).abs() < 1e-6);
    }

    // Failed second addition (bad spw or incompatible axis) leaves existing slots untouched.
    let failed: Result<(), PlotOverlayError> = session.try_update(false, 2, |resolved, prior| {
        assert_eq!(resolved.index, 2);
        assert_eq!(prior.len(), 2);
        let bad = SlotRecipe {
            ms_path: ms_b.clone(),
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Weight,
            spw: "999".into(),
            cell: [0, 0],
            fixed_range: OverlayAxisRange::default(),
        };
        let probe = work.path().join("bad.bin");
        build_slot_document(&bad, &probe).map_err(PlotOverlayError::Payload)?;
        Ok((bad, ()))
    });
    assert!(failed.is_err());
    assert_eq!(
        session.len(),
        2,
        "failed addition must not corrupt prior slots"
    );

    // Reset via clearplots=true retains only the new dataset and rescales shared axes.
    let reset = session.stage(true, 0, recipe_b.clone()).expect("reset");
    session.commit(reset);
    assert_eq!(session.len(), 1);
    let (single, single_bytes) =
        render_session_overlay(&session, [1, 1], work.path()).expect("single after reset");
    assert_eq!(single.layers.len(), 1);
    assert!(single.axes[0].lower > 40.0 && single.axes[0].upper >= 90.0);
    assert!(single.axes[1].lower > 2.0 && single.axes[1].upper >= 4.0);
    let pts_reset = read_binary_points(&single_bytes, single.layers[0].data.as_ref().unwrap());
    assert_eq!(pts_reset.len(), expected_b.len());

    // Isolated session remains unaffected until explicitly updated.
    let iso = isolated.stage(true, 0, recipe_b).expect("isolated stage");
    isolated.commit(iso);
    assert_eq!(isolated.len(), 1);
}

#[test]
fn multi_cell_overlay_assigns_distinct_grid_cells() {
    let (_dir_a, ms_a, expected_a) = synthetic_uv_weight_ms(10.0, 40.0, 1.0, 2.0);
    let (_dir_b, ms_b, expected_b) = synthetic_uv_weight_ms(50.0, 90.0, 3.0, 4.0);
    let work = tempdir().expect("work dir");

    let mut session = PlotOverlaySession::new();
    let s0 = session
        .stage(
            true,
            0,
            SlotRecipe {
                ms_path: ms_a,
                x_axis: MsAxis::UvDistance,
                y_axis: MsAxis::Weight,
                spw: "0:1".into(),
                cell: [0, 0],
                fixed_range: OverlayAxisRange::default(),
            },
        )
        .unwrap();
    session.commit(s0);
    let s1 = session
        .stage(
            false,
            1,
            SlotRecipe {
                ms_path: ms_b,
                x_axis: MsAxis::UvDistance,
                y_axis: MsAxis::Weight,
                spw: "0:1".into(),
                cell: [0, 1],
                fixed_range: OverlayAxisRange::default(),
            },
        )
        .unwrap();
    session.commit(s1);

    let (grid_doc, bytes) =
        render_session_overlay(&session, [1, 2], work.path()).expect("multi-cell grid");
    assert_eq!(grid_doc.panels.len(), 2);
    assert_eq!(grid_doc.panels[0].grid_cell, Some([0, 0]));
    assert_eq!(grid_doc.panels[1].grid_cell, Some([0, 1]));
    let layout = grid_doc.layout.as_ref().expect("grid layout");
    assert_eq!((layout.rows, layout.columns), (1, 2));

    let pts0 = read_binary_points(&bytes, grid_doc.panels[0].layers[0].data.as_ref().unwrap());
    let pts1 = read_binary_points(&bytes, grid_doc.panels[1].layers[0].data.as_ref().unwrap());
    assert_eq!(pts0.len(), expected_a.len());
    assert_eq!(pts1.len(), expected_b.len());
    // Separate cells keep independent axis ranges.
    assert!(grid_doc.panels[0].axes[0].upper < 45.0);
    assert!(grid_doc.panels[1].axes[0].lower > 45.0);
}
