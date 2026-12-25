// SPDX-License-Identifier: LGPL-3.0-or-later
//! Equivalence tests comparing ascending-row packed tile-scan `rflag`/`tfcrop`
//! against the reference baseline-batch path.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::schema::{self, SubtableId};
use casa_ms::{ColumnDef, MeasurementSet, MeasurementSetBuilder};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::TempDir;

use super::clip_columns::ClipColumns;
use super::correlation::{RflagCorrelations, TfcropCorrelations};
use super::extend_tile_scan::try_apply_extend_tile_scan_with_budget;
use super::rflag_stream::stream_rflag_batches_impl;
use super::tfcrop::{TfcropFit, TfcropPasses};
use super::tfcrop_stream::stream_tfcrop_batches_impl;
use super::tfcrop_tile_scan::try_tfcrop_tile_scan_with_budget;
use super::tile_scan::probe_packed_complex32;
use super::{
    ChangeSet, ChannelSelection, FlagDataAction, FlagDataColumn, FlagDataMode, FlagDataRequest,
    TfcropOptions, parse_spw_selector,
};

const N_CORR: usize = 4;
const SPW_CHANS: [usize; 2] = [16, 24];
const TIME_BASE: f64 = 59_000.0 * 86_400.0;

fn subtable_row(columns: &[ColumnDef], overrides: &[(&str, Value)]) -> RecordValue {
    let mut fields = Vec::new();
    for col in columns {
        let value = overrides
            .iter()
            .find(|(name, _)| *name == col.name)
            .map(|(_, val)| val.clone())
            .unwrap_or(Value::Scalar(ScalarValue::Int32(0)));
        fields.push(RecordField::new(col.name, value));
    }
    RecordValue::new(fields)
}

fn channel_map(spw: Option<&str>) -> Option<BTreeMap<i32, ChannelSelection>> {
    spw.map(|expr| {
        parse_spw_selector(expr)
            .unwrap()
            .into_iter()
            .filter_map(|sel| sel.channels.map(|ch| (sel.spw_id, ch)))
            .collect()
    })
}

pub(super) fn build_fixture_ms(root: &Path, name: &str, reverse_disk_order: bool) -> PathBuf {
    build_fixture_ms_with_pol(root, name, reverse_disk_order, [5, 6, 7, 8])
}

fn build_fixture_ms_with_pol(
    root: &Path,
    name: &str,
    reverse_disk_order: bool,
    corr_types: [i32; N_CORR],
) -> PathBuf {
    let ms_path = root.join(name);
    let mut ms = MeasurementSet::create(
        &ms_path,
        MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
    )
    .expect("create fixture MS");
    populate_fixture_subtables_with_pol(&mut ms, corr_types);
    populate_fixture_rows(&mut ms, reverse_disk_order);
    ms.save().expect("save MS");
    ms_path
}

fn populate_fixture_subtables(ms: &mut MeasurementSet) {
    populate_fixture_subtables_with_pol(ms, [5, 6, 7, 8]);
}

fn populate_fixture_subtables_with_pol(ms: &mut MeasurementSet, corr_types: [i32; N_CORR]) {
    // 3 antennas (baselines (0,1), (0,2), (1,2)).
    for ant in 0..3 {
        let row = subtable_row(
            schema::antenna::REQUIRED_COLUMNS,
            &[
                (
                    "NAME",
                    Value::Scalar(ScalarValue::String(format!("ea0{ant}"))),
                ),
                (
                    "STATION",
                    Value::Scalar(ScalarValue::String(format!("S{ant}"))),
                ),
                (
                    "TYPE",
                    Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
                ),
                ("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
                (
                    "POSITION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![ant as f64 * 100.0, 0.0, 0.0])
                            .unwrap(),
                    )),
                ),
                (
                    "OFFSET",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![0.0; 3]).unwrap(),
                    )),
                ),
                ("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(25.0))),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::Antenna)
            .unwrap()
            .add_row(row)
            .unwrap();
    }

    // 1 field.
    let field_row = subtable_row(
        schema::field::REQUIRED_COLUMNS,
        &[
            ("NAME", Value::Scalar(ScalarValue::String("TEST".into()))),
            ("CODE", Value::Scalar(ScalarValue::String("".into()))),
            ("TIME", Value::Scalar(ScalarValue::Float64(TIME_BASE))),
            ("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
            (
                "DELAY_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.0, 0.0]).unwrap(),
                )),
            ),
            (
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.0, 0.0]).unwrap(),
                )),
            ),
            (
                "REFERENCE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 1], vec![0.0, 0.0]).unwrap(),
                )),
            ),
            ("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Field)
        .unwrap()
        .add_row(field_row)
        .unwrap();

    // 1 polarization setup with 4 correlations (e.g., RR/RL/LR/LL or XX/XY/YX/YY).
    let pol_row = subtable_row(
        schema::polarization::REQUIRED_COLUMNS,
        &[
            ("NUM_CORR", Value::Scalar(ScalarValue::Int32(N_CORR as i32))),
            (
                "CORR_TYPE",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(vec![N_CORR], corr_types.to_vec()).unwrap(),
                )),
            ),
            (
                "CORR_PRODUCT",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(vec![2, 4], vec![0, 0, 1, 1, 0, 1, 0, 1]).unwrap(),
                )),
            ),
            ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ],
    );
    ms.subtable_mut(SubtableId::Polarization)
        .unwrap()
        .add_row(pol_row)
        .unwrap();

    // 2 SPWs with distinct channel counts to exercise mixed-shape DDID splitting.
    for (spw, &n_chan) in SPW_CHANS.iter().enumerate() {
        let freqs: Vec<f64> = (0..n_chan)
            .map(|k| 1.0e9 + spw as f64 * 1.0e8 + k as f64 * 1.0e6)
            .collect();
        let widths = vec![1.0e6; n_chan];
        let spw_row = subtable_row(
            schema::spectral_window::REQUIRED_COLUMNS,
            &[
                ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(n_chan as i32))),
                (
                    "NAME",
                    Value::Scalar(ScalarValue::String(format!("SPW{spw}"))),
                ),
                (
                    "REF_FREQUENCY",
                    Value::Scalar(ScalarValue::Float64(freqs[0])),
                ),
                (
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], freqs).unwrap(),
                    )),
                ),
                (
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                    )),
                ),
                (
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                    )),
                ),
                (
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![n_chan], widths).unwrap(),
                    )),
                ),
                (
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(n_chan as f64 * 1.0e6)),
                ),
                ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(2))),
                ("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                ("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String("".into())),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(spw_row)
            .unwrap();
        let dd_row = subtable_row(
            schema::data_description::REQUIRED_COLUMNS,
            &[
                (
                    "SPECTRAL_WINDOW_ID",
                    Value::Scalar(ScalarValue::Int32(spw as i32)),
                ),
                ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(dd_row)
            .unwrap();
    }
}

fn populate_fixture_rows(ms: &mut MeasurementSet, reverse_disk_order: bool) {
    // Build rows: (0,1) has 12 times (>winsize=7), (0,2) has 2 times (<winsize=7),
    // (1,2) has 10 times; spread across 2 scans and both SPWs.
    let mut specs = Vec::new();
    for spw in 0..2i32 {
        for (bl, count) in [([0, 1], 12usize), ([0, 2], 2usize), ([1, 2], 10usize)] {
            for t in 0..count {
                let scan = if t < count / 2 { 1 } else { 2 };
                specs.push((spw, bl, t, scan));
            }
        }
    }
    if reverse_disk_order {
        specs.reverse();
    }

    for (spw, [a1, a2], t, scan) in specs {
        let n_chan = SPW_CHANS[spw as usize];
        let mut vis = Vec::with_capacity(N_CORR * n_chan);
        let mut flags = Vec::with_capacity(N_CORR * n_chan);
        for k in 0..n_chan {
            for c in 0..N_CORR {
                let seed =
                    ((spw as usize * 17 + a1 as usize * 7 + a2 as usize * 13 + t * 5 + k * 3 + c)
                        % 19) as f32;
                let mut re = 1.0 + 0.03 * (seed - 9.0) + 0.01 * k as f32;
                let mut im = 0.02 * (seed - 9.0) - 0.005 * t as f32;
                // Narrowband RFI spike.
                if (t == 3 || t == 4) && k == 5 && c == 0 {
                    re += 40.0;
                    im += 15.0;
                }
                // Cross-hand RFI spike on RL/LR.
                if t == 7 && k == 11 && (c == 1 || c == 2) {
                    re += 35.0;
                    im -= 20.0;
                }
                // Broadband time spike to trigger extendflags across channels/pols.
                if t == 8 && k < (n_chan * 9) / 10 && c == 3 {
                    re += 50.0;
                    im += 30.0;
                }
                // Asymmetric pre-existing flags (important for Stokes I!).
                let flagged = (t == 2 && k == 4 && c == 0)
                    || (t == 6 && k == 8 && c == 3)
                    || (t == 1 && k == 2 && c == 1);
                vis.push(Complex32::new(re, im));
                flags.push(flagged);
            }
        }
        let time = TIME_BASE + (t as f64) * 10.0 + (scan as f64) * 100.0;
        let row_record = RecordValue::new(vec![
            RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
            RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
            RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(spw))),
            RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
            RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
            RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
            RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
            RecordField::new("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
            RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![10.0 + t as f64, 20.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new(
                "WEIGHT",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                )),
            ),
            RecordField::new(
                "SIGMA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                )),
            ),
            RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(IxDyn(&[N_CORR, n_chan]).f(), vis).unwrap(),
                )),
            ),
            RecordField::new(
                "FLAG",
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&[N_CORR, n_chan]).f(), flags).unwrap(),
                )),
            ),
        ]);
        ms.main_table_mut().add_row(row_record).unwrap();
    }
}

pub(super) fn read_all_flags(path: &Path) -> (Vec<ArrayD<bool>>, Vec<bool>) {
    let ms = MeasurementSet::open(path).unwrap();
    let table = ms.main_table();
    let rows: Vec<usize> = (0..table.row_count()).collect();
    let flags = table
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned_uncached(&rows)
        .unwrap()
        .into_iter()
        .map(|cell| match cell.unwrap() {
            ArrayValue::Bool(arr) => arr,
            other => panic!("expected Bool FLAG, found {other:?}"),
        })
        .collect();
    let flag_rows = table
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned_for_rows(&rows)
        .unwrap()
        .into_iter()
        .map(|cell| match cell.unwrap() {
            ScalarValue::Bool(v) => v,
            other => panic!("expected Bool FLAG_ROW, found {other:?}"),
        })
        .collect();
    (flags, flag_rows)
}

pub(super) fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let target = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn rflag_request(
    column: FlagDataColumn,
    corr: Option<&str>,
    extendflags: bool,
    combinescans: bool,
    calculate: bool,
) -> FlagDataRequest {
    FlagDataRequest {
        casa_row_selection: true,
        mode: FlagDataMode::Rflag,
        data_column: column,
        correlation: corr.map(str::to_owned),
        extendflags,
        combinescans,
        rflag_window: Some(7),
        rflag_calculate: calculate.then_some(true),
        timedevscale: 3.0,
        freqdevscale: 3.0,
        ..FlagDataRequest::default()
    }
}

fn tfcrop_request(
    column: FlagDataColumn,
    corr: &str,
    options: TfcropOptions,
    extendflags: bool,
    combinescans: bool,
) -> FlagDataRequest {
    FlagDataRequest {
        casa_row_selection: true,
        mode: FlagDataMode::Tfcrop,
        data_column: column,
        correlation: Some(corr.into()),
        extendflags,
        combinescans,
        timecutoff: 3.0,
        freqcutoff: 3.0,
        tfcrop: Some(options),
        ..FlagDataRequest::default()
    }
}

fn run_flagger(
    path: &Path,
    req: &FlagDataRequest,
    spw: Option<&str>,
    use_tile_scan: bool,
    budget: Option<usize>,
) -> ChangeSet {
    let mut ms = MeasurementSet::open(path).unwrap();
    let rows: Vec<_> = (0..ms.row_count()).collect();
    let selections = channel_map(spw);
    let channels = selections.as_ref();
    let corr = req.correlation.as_deref();
    let column = req.data_column;
    let mut cols = ClipColumns::bind(ms.main_table(), column, false, None)
        .unwrap()
        .unwrap();
    let packed = cols
        .packed_vis_columns()
        .expect("fixture columns must support tile scan");
    if use_tile_scan {
        assert!(
            probe_packed_complex32(&ms, packed, 0, "fixture").unwrap(),
            "{column:?}: fixture must support packed Complex32"
        );
    }
    let changes = match req.mode {
        FlagDataMode::Rflag => {
            let corrs = RflagCorrelations::read(&ms, corr, column).unwrap();
            stream_rflag_batches_impl(
                &mut ms,
                &rows,
                channels,
                req,
                req.rflag_calculate == Some(true),
                Some(&mut cols),
                Some(&corrs),
                true,
                None,
                None,
                use_tile_scan,
                false,
            )
            .unwrap()
        }
        FlagDataMode::Tfcrop => {
            let corrs = TfcropCorrelations::read(&ms, corr, column).unwrap();
            if let Some(budget) = budget.filter(|_| use_tile_scan) {
                let timed = super::clip_time::ordered_baseline_chunks(
                    &ms,
                    &rows,
                    req.time_chunk,
                    req.combinescans,
                    "fixture",
                    None,
                )
                .unwrap();
                try_tfcrop_tile_scan_with_budget(
                    &mut ms,
                    packed,
                    &timed,
                    channels,
                    req,
                    &req.tfcrop.unwrap(),
                    Some(&corrs),
                    budget,
                )
                .unwrap()
                .expect("multipass tile scan must run")
            } else {
                stream_tfcrop_batches_impl(
                    &mut ms,
                    &rows,
                    channels,
                    req,
                    Some(&mut cols),
                    Some(&corrs),
                    req.tfcrop,
                    None,
                    None,
                    use_tile_scan,
                    false,
                )
                .unwrap()
            }
        }
        _ => unreachable!(),
    };
    // Both paths stage writes. Reopening without saving compares the untouched inputs.
    ms.save().unwrap();
    changes
}

fn compare_flags(
    label: &str,
    original: &[ArrayD<bool>],
    fast: &[ArrayD<bool>],
    reference: &[ArrayD<bool>],
    changed: usize,
) {
    assert_eq!(fast.len(), original.len(), "{label}: FLAG rows");
    assert_eq!(
        reference.len(),
        original.len(),
        "{label}: reference FLAG rows"
    );
    let mut actual = 0;
    for (row, before) in original.iter().enumerate() {
        let after = &fast[row];
        assert_eq!(
            after.shape(),
            before.shape(),
            "{label}: FLAG shape row {row}"
        );
        assert_eq!(after, &reference[row], "{label}: FLAG row {row}");
        actual += before.iter().zip(after).filter(|(a, b)| a != b).count();
    }
    assert_eq!(actual, changed, "{label}: persisted FLAG changes");
}

fn compare_thresholds(label: &str, fast: &ChangeSet, reference: &ChangeSet) {
    let close = |name: &str, actual: f64, expected: f64| {
        assert!(
            (actual - expected).abs() <= 1e-13 * expected.abs().max(1.0),
            "{label}: {name} {actual} vs {expected}"
        );
    };
    match (fast.thresholds, reference.thresholds) {
        (Some((ft, ff)), Some((rt, rf))) => {
            close("timedev", ft, rt);
            close("freqdev", ff, rf);
        }
        (a, b) => assert_eq!(a, b, "{label}: thresholds"),
    }
    match (&fast.rflag_report, &reference.rflag_report) {
        (Some(fr), Some(rr)) => {
            for (name, actual, expected) in [
                ("timedev", &fr.timedev, &rr.timedev),
                ("freqdev", &fr.freqdev, &rr.freqdev),
            ] {
                assert_eq!(actual.len(), expected.len(), "{label}: {name} len");
                for (a, b) in actual.iter().zip(expected) {
                    assert_eq!(a[..2], b[..2], "{label}: {name} field/spw");
                    close(name, a[2], b[2]);
                }
            }
        }
        (a, b) => assert_eq!(a, b, "{label}: rflag_report"),
    }
}

fn compare_tile_scan(
    base: &Path,
    label: &str,
    request: FlagDataRequest,
    spw: Option<&str>,
    budget: Option<usize>,
) {
    let tmp = TempDir::new().unwrap();
    let run = |name: &str, use_tile_scan: bool| {
        let path = tmp.path().join(name);
        copy_dir_recursive(base, &path);
        let changes = run_flagger(&path, &request, spw, use_tile_scan, budget);
        (changes, read_all_flags(&path))
    };
    let (fast, (flags, rows)) = run("fast.ms", true);
    let (reference, (ref_flags, ref_rows)) = run("ref.ms", false);
    let (initial, initial_rows) = read_all_flags(base);
    compare_flags(label, &initial, &flags, &ref_flags, fast.changed_samples);
    assert_eq!(rows, ref_rows, "{label}: FLAG_ROW");
    assert_eq!(
        fast.changed_samples, reference.changed_samples,
        "{label}: changed_samples"
    );
    compare_thresholds(label, &fast, &reference);
    if request.rflag_calculate == Some(true) {
        assert!(fast.rflag_report.is_some(), "{label}: missing calculation");
        assert_eq!(fast.changed_samples, 0, "{label}: calculate wrote FLAG");
        assert_eq!(rows, initial_rows, "{label}: calculate wrote FLAG_ROW");
    } else {
        assert_eq!(fast.summary, reference.summary, "{label}: summary");
        assert!(
            fast.changed_samples > 0,
            "{label}: expected RFI flags to trigger"
        );
    }
}

#[test]
fn rflag_tile_scan_matches_reference_across_modes() {
    let tmp = TempDir::new().unwrap();
    for (name, reversed) in [("ordered", false), ("reversed", true)] {
        let base = build_fixture_ms(tmp.path(), &format!("{name}.ms"), reversed);
        for (case, corr, spw, extend, combine, calculate) in [
            ("calc_scans", None, None, false, false, true),
            ("calc_comb", None, None, false, true, true),
            ("all_noext", Some("ABS_ALL"), None, false, false, false),
            ("all_ext", Some("ABS_ALL"), None, true, true, false),
            ("rrll_ext", Some("ABS_RR,ABS_LL"), None, true, false, false),
            (
                "rllr_noext",
                Some("ABS_RL,ABS_LR"),
                None,
                false,
                true,
                false,
            ),
            (
                "spw_chan_ext",
                Some("ABS_ALL"),
                Some("0:2~12"),
                true,
                false,
                false,
            ),
        ] {
            let request = rflag_request(FlagDataColumn::Data, corr, extend, combine, calculate);
            compare_tile_scan(&base, &format!("{name}_{case}"), request, spw, None);
        }
    }
}

#[test]
fn tfcrop_tile_scan_matches_reference_across_modes() {
    let tmp = TempDir::new().unwrap();
    for (name, reversed) in [("ordered", false), ("reversed", true)] {
        let base = build_fixture_ms(tmp.path(), &format!("{name}.ms"), reversed);
        for (case, corr, spw, max_pieces, extend, combine, budget) in [
            ("p5_rllr_noext", "ABS_RL,ABS_LR", None, 5, false, true, None),
            ("p2_rrll_ext", "ABS_RR,ABS_LL", None, 2, true, false, None),
            ("stokes_i_ext", "ABS_I", None, 5, true, true, None),
            (
                "spw_chan_ext",
                "ABS_ALL",
                Some("0:2~12"),
                3,
                true,
                false,
                None,
            ),
            ("multipass", "ABS_ALL", None, 5, true, true, Some(4096)),
        ] {
            let options = TfcropOptions {
                max_pieces,
                ..Default::default()
            };
            let request = tfcrop_request(FlagDataColumn::Data, corr, options, extend, combine);
            compare_tile_scan(&base, &format!("{name}_{case}"), request, spw, budget);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn compare_extend(
    base_ms: &Path,
    label: &str,
    spw: Option<&str>,
    correlation: Option<&str>,
    request: FlagDataRequest,
    budget_bytes: usize,
) {
    let tmp = TempDir::new().unwrap();
    let ref_path = tmp.path().join(format!("{label}_ref.ms"));
    let fast_path = tmp.path().join(format!("{label}_fast.ms"));
    let mut request = request;
    request.correlation = correlation.map(str::to_string);
    copy_dir_recursive(base_ms, &ref_path);
    copy_dir_recursive(base_ms, &fast_path);

    let mut ms_ref = MeasurementSet::open(&ref_path).unwrap();
    let mut ms_fast = MeasurementSet::open(&fast_path).unwrap();
    let selected: Vec<usize> = (0..ms_ref.row_count()).collect();
    let ch = channel_map(spw);
    let corr = correlation
        .map(|expr| {
            super::CorrelationSelection::read(&ms_ref, request.mode, request.data_column, expr)
        })
        .transpose()
        .unwrap()
        .flatten();
    let ref_changes =
        apply_extend_reference(&mut ms_ref, &selected, ch.as_ref(), corr.as_ref(), &request);
    let fast_changes = try_apply_extend_tile_scan_with_budget(
        &mut ms_fast,
        &selected,
        ch.as_ref(),
        corr.as_ref(),
        &request,
        &fast_path.display().to_string(),
        budget_bytes,
    )
    .unwrap()
    .expect("fixture must hit extend_tile_scan fast path");
    ms_ref.save().unwrap();
    ms_fast.save().unwrap();

    assert_eq!(
        fast_changes.changed_samples, ref_changes.changed_samples,
        "{label}: changed_samples mismatch"
    );
    let (flags_ref, flag_row_ref) = read_all_flags(&ref_path);
    let (flags_fast, flag_row_fast) = read_all_flags(&fast_path);
    assert_eq!(flags_fast, flags_ref, "{label}: FLAG mismatch");
    assert_eq!(flag_row_fast, flag_row_ref, "{label}: FLAG_ROW mismatch");
}

fn apply_extend_reference(
    ms: &mut MeasurementSet,
    selected: &[usize],
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&super::CorrelationSelection>,
    request: &FlagDataRequest,
) -> ChangeSet {
    let path = ms.path().unwrap().display().to_string();
    let timed = super::clip_time::ordered_baseline_chunks(
        ms,
        selected,
        request.time_chunk,
        request.combinescans,
        &path,
        None,
    )
    .unwrap();
    let mut pending = BTreeMap::new();
    let mut changed = ChangeSet::default();
    for chunk in timed.chunk_by(|a, b| a.baseline_key() == b.baseline_key()) {
        let rows: Vec<usize> = chunk.iter().map(|r| r.row).collect();
        let mut loaded = super::load_samples(
            ms,
            &rows,
            channels,
            None,
            correlations,
            super::SampleLoadOptions::default(),
        )
        .unwrap();
        let grown = super::extend::grow(&loaded.samples, request);
        let (touched, cs) = super::stage_flag_mask(
            &loaded.samples,
            &grown,
            &mut loaded.flags_by_row,
            request.action.value(),
        );
        changed.changed_samples += cs;
        loaded.flags_by_row.retain(|row, _| touched.contains(row));
        pending.append(&mut loaded.flags_by_row);
    }
    let touched = pending.keys().copied().collect();
    super::write_touched_flag_updates(
        ms,
        pending,
        touched,
        |_| !request.casa_row_selection,
        &mut changed,
    )
    .unwrap();
    changed
}

#[test]
fn extend_tile_scan_matches_reference_across_modes_and_layouts() {
    let tmp = TempDir::new().unwrap();
    let ordered = build_fixture_ms(tmp.path(), "ordered.ms", false);
    let reversed = build_fixture_ms(tmp.path(), "reversed.ms", true);

    let default_req = FlagDataRequest {
        mode: FlagDataMode::Extend,
        growtime: 50.0,
        growfreq: 50.0,
        extendpols: true,
        casa_row_selection: true,
        ..FlagDataRequest::default()
    };
    let neighbor_req = FlagDataRequest {
        mode: FlagDataMode::Extend,
        growaround: true,
        flagneartime: true,
        flagnearfreq: true,
        growtime: 60.0,
        growfreq: 40.0,
        extendpols: false,
        combinescans: true,
        casa_row_selection: true,
        ..FlagDataRequest::default()
    };
    let unflag_req = FlagDataRequest {
        mode: FlagDataMode::Extend,
        action: FlagDataAction::Unflag,
        growtime: 50.0,
        growfreq: 50.0,
        extendpols: true,
        casa_row_selection: false,
        ..FlagDataRequest::default()
    };

    for (name, base) in [("ordered", &ordered), ("reversed", &reversed)] {
        compare_extend(
            base,
            &format!("{name}_default"),
            None,
            None,
            default_req.clone(),
            512 * 1024 * 1024,
        );
        compare_extend(
            base,
            &format!("{name}_neighbors_combinescans"),
            None,
            None,
            neighbor_req.clone(),
            512 * 1024 * 1024,
        );
        compare_extend(
            base,
            &format!("{name}_unflag"),
            None,
            None,
            unflag_req.clone(),
            512 * 1024 * 1024,
        );
        compare_extend(
            base,
            &format!("{name}_subset_multipass"),
            Some("0:2~12,1:4~18"),
            Some("RR,LL"),
            default_req.clone(),
            512,
        );
    }
}

fn build_residual_fixture_ms(root: &Path, name: &str, reverse_disk_order: bool) -> PathBuf {
    let ms_path = root.join(name);
    let mut ms = MeasurementSet::create(
        &ms_path,
        MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::CorrectedData)
            .with_main_column(OptionalMainColumn::ModelData),
    )
    .expect("create residual fixture MS");
    populate_fixture_subtables(&mut ms);
    let mut specs = Vec::new();
    for spw in 0..2i32 {
        for (bl, count) in [([0, 1], 12usize), ([0, 2], 2usize), ([1, 2], 10usize)] {
            for t in 0..count {
                let scan = if t < count / 2 { 1 } else { 2 };
                specs.push((spw, bl, t, scan));
            }
        }
    }
    if reverse_disk_order {
        specs.reverse();
    }
    for (spw, [a1, a2], t, scan) in specs {
        let n_chan = SPW_CHANS[spw as usize];
        let mut data = Vec::with_capacity(N_CORR * n_chan);
        let mut corrected = Vec::with_capacity(N_CORR * n_chan);
        let mut model = Vec::with_capacity(N_CORR * n_chan);
        let mut flags = Vec::with_capacity(N_CORR * n_chan);
        for k in 0..n_chan {
            for c in 0..N_CORR {
                let seed =
                    ((spw as usize * 17 + a1 as usize * 7 + a2 as usize * 13 + t * 5 + k * 3 + c)
                        % 19) as f32;
                let m_re = 5.0 + 0.4 * k as f32 - 0.15 * t as f32 + 0.5 * c as f32;
                let m_im = -2.0 + 0.2 * (k as f32).sin() + 0.1 * a2 as f32;
                let m = Complex32::new(m_re, m_im);
                let mut res_re = 0.03 * (seed - 9.0) + 0.005 * k as f32;
                let mut res_im = 0.02 * (seed - 9.0) - 0.004 * t as f32;
                if (t == 3 || t == 4) && k == 5 && (c == 0 || c == 3) {
                    res_re += 18.0;
                    res_im += 7.0;
                }
                if t == 7 && k == 11 && (c == 1 || c == 2) {
                    res_re += 16.0;
                    res_im -= 9.0;
                }
                if t == 8 && k < (n_chan * 9) / 10 && c == 3 {
                    res_re += 25.0;
                    res_im += 12.0;
                }
                let flagged = (t == 2 && k == 4 && c == 0) || (t == 6 && k == 8 && c == 3);
                data.push(m + Complex32::new(res_re, res_im));
                corrected.push(m + Complex32::new(res_re * 1.15, res_im * 0.9));
                model.push(m);
                flags.push(flagged);
            }
        }
        let time = TIME_BASE + (t as f64) * 10.0 + (scan as f64) * 100.0;
        let shape = IxDyn(&[N_CORR, n_chan]).f();
        let row_record = RecordValue::new(vec![
            RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1))),
            RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2))),
            RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(spw))),
            RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
            RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
            RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
            RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
            RecordField::new("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
            RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![10.0 + t as f64, 20.0, 0.0]).unwrap(),
                )),
            ),
            RecordField::new(
                "WEIGHT",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                )),
            ),
            RecordField::new(
                "SIGMA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![N_CORR], vec![1.0; N_CORR]).unwrap(),
                )),
            ),
            RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape.clone(), data).unwrap(),
                )),
            ),
            RecordField::new(
                "CORRECTED_DATA",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape.clone(), corrected).unwrap(),
                )),
            ),
            RecordField::new(
                "MODEL_DATA",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape.clone(), model).unwrap(),
                )),
            ),
            RecordField::new(
                "FLAG",
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(shape, flags).unwrap(),
                )),
            ),
        ]);
        ms.main_table_mut().add_row(row_record).unwrap();
    }
    ms.save().expect("save residual fixture MS");
    ms_path
}

#[test]
fn residual_rflag_and_tfcrop_tile_scan_zero_flag_diffs() {
    let tmp = TempDir::new().unwrap();
    let ordered = build_residual_fixture_ms(tmp.path(), "ordered.ms", false);
    let reversed = build_residual_fixture_ms(tmp.path(), "reversed.ms", true);

    let freq_line_opts = TfcropOptions {
        passes: TfcropPasses::Frequency,
        frequency_fit: TfcropFit::Line,
        ..TfcropOptions::default()
    };
    let default_opts = TfcropOptions::default();

    for (order, base) in [("ordered", &ordered), ("reversed", &reversed)] {
        for (col_name, col) in [
            ("residual_data", FlagDataColumn::ResidualData),
            ("residual", FlagDataColumn::Residual),
        ] {
            for (case, corr, extend, calculate) in [
                ("rr_ll", "RR,LL", false, false),
                ("rl_lr_extend", "RL,LR", true, false),
                ("calc", "RR,LL", false, true),
            ] {
                let request = rflag_request(col, Some(corr), extend, false, calculate);
                compare_tile_scan(
                    base,
                    &format!("{order}_{col_name}_rflag_{case}"),
                    request,
                    None,
                    None,
                );
            }
            for (case, corr, options, extend, budget) in [
                (
                    "freq_line_rr_ll",
                    "ABS_RR,ABS_LL",
                    freq_line_opts,
                    false,
                    None,
                ),
                (
                    "freq_line_rl_lr",
                    "ABS_RL,ABS_LR",
                    freq_line_opts,
                    false,
                    Some(256),
                ),
                ("default_extend", "ABS_RR,ABS_LL", default_opts, true, None),
            ] {
                let request = tfcrop_request(col, corr, options, extend, false);
                compare_tile_scan(
                    base,
                    &format!("{order}_{col_name}_tfcrop_{case}"),
                    request,
                    None,
                    budget,
                );
            }
        }
    }
}

#[test]
fn tfcrop_tile_scan_preserves_unselected_linear_correlations() {
    let tmp = TempDir::new().unwrap();
    // Linear polarization layout matching VLA 3C129 P-band: XX, XY, YX, YY (9, 10, 11, 12).
    let linear_base =
        build_fixture_ms_with_pol(tmp.path(), "linear_3c129.ms", false, [9, 10, 11, 12]);

    for extend in [false, true] {
        for (corr, max_pieces) in [("ABS_XY,ABS_YX", 5), ("ABS_XX,ABS_YY", 2)] {
            let options = TfcropOptions {
                max_pieces,
                ..Default::default()
            };
            let request = tfcrop_request(FlagDataColumn::Data, corr, options, extend, true);
            compare_tile_scan(
                &linear_base,
                &format!("linear_{corr}_ext_{extend}"),
                request,
                None,
                None,
            );
        }
    }

    // The second 3C129 pass must preserve the first pass's cross-hand flags.
    let fast_path = tmp.path().join("chained_fast.ms");
    let ref_path = tmp.path().join("chained_ref.ms");
    copy_dir_recursive(&linear_base, &fast_path);
    copy_dir_recursive(&linear_base, &ref_path);
    let (mut before, _) = read_all_flags(&linear_base);
    for (corr, timecutoff, max_pieces, unselected) in [
        ("ABS_XY,ABS_YX", 4.0, 5, [0, 3]),
        ("ABS_XX,ABS_YY", 3.0, 2, [1, 2]),
    ] {
        let options = TfcropOptions {
            max_pieces,
            ..Default::default()
        };
        let mut request = tfcrop_request(FlagDataColumn::Data, corr, options, true, true);
        request.timecutoff = timecutoff;
        let fast = run_flagger(&fast_path, &request, None, true, None);
        let reference = run_flagger(&ref_path, &request, None, false, None);
        assert_eq!(fast.changed_samples, reference.changed_samples, "{corr}");
        assert!(fast.changed_samples > 0, "{corr}: expected RFI flags");
        let (after, rows) = read_all_flags(&fast_path);
        let (ref_flags, ref_rows) = read_all_flags(&ref_path);
        compare_flags(corr, &before, &after, &ref_flags, fast.changed_samples);
        assert_eq!(rows, ref_rows, "{corr}: FLAG_ROW");
        for (row, initial) in before.iter().enumerate() {
            for c in unselected {
                assert_eq!(
                    initial.index_axis(ndarray::Axis(0), c),
                    after[row].index_axis(ndarray::Axis(0), c),
                    "{corr} mutated unselected correlation {c} at row {row}"
                );
            }
        }
        before = after;
    }
}
