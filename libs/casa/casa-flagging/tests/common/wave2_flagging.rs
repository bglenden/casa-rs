// SPDX-License-Identifier: LGPL-3.0-or-later
//! Wave 2 integration tests for `flagcmd`, `Unflag` across automatic/geometric agents,
//! and `msuvbinflag`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_flagging::{
    FlagCmdAction, FlagCmdInputMode, FlagCmdListInput, FlagCmdOptions, FlagCmdOutcome,
    FlagDataAction, FlagDataMode, FlagDataRequest, FlaggingError, MsUvBinFlagMethod,
    MsUvBinFlagOptions, flag_cmd, flagdata_path, msuvbinflag,
};
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::selection::MsSelection;
use casa_ms::{MeasurementSet, MeasurementSetBuilder, open_staged_subtable_for_write};
use casa_tables::TableOptions;
use ndarray::{ArrayD, IxDyn};
use tempfile::tempdir;

use super::common::{NUM_CHAN, NUM_CORR, create_msexplore_fixture_ms};

#[test]
fn clip_unflag_clears_matching_flags_and_flag_row() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());

    // Flag everything first (including FLAG_ROW = true).
    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    )
    .expect("manual flag all");

    // Unflag inside [0.0, 1000.0] -> all fixture visibilities have amp in [0, 1000].
    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Clip,
            action: FlagDataAction::Unflag,
            clipminmax: Some([0.0, 1000.0]),
            clipoutside: Some(false),
            flagbackup: false,
            casa_row_selection: true,
            ..FlagDataRequest::default()
        },
    )
    .expect("clip unflag");

    let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
    let flag_rows = ms
        .main_table()
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    for cell in flag_rows {
        assert_eq!(cell, Some(ScalarValue::Bool(false)));
    }
    let flags = ms
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned(&(0..ms.row_count()).collect::<Vec<_>>())
        .unwrap();
    for cell in flags.into_iter().flatten() {
        let ArrayValue::Bool(arr) = cell else {
            panic!("FLAG not bool");
        };
        assert!(!arr.iter().any(|&f| f), "expected all cells unflagged");
    }
}

#[test]
fn tfcrop_and_rflag_unflag_clear_flag_row_even_when_all_flagged() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());

    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    )
    .expect("manual flag all");

    for mode in [FlagDataMode::Tfcrop, FlagDataMode::Rflag] {
        flagdata_path(
            &ms_path,
            &FlagDataRequest {
                mode: FlagDataMode::Manual,
                flagbackup: false,
                ..FlagDataRequest::default()
            },
        )
        .expect("reflag all");

        flagdata_path(
            &ms_path,
            &FlagDataRequest {
                mode,
                action: FlagDataAction::Unflag,
                flagbackup: false,
                casa_row_selection: true,
                extendflags: false,
                ..FlagDataRequest::default()
            },
        )
        .expect("unflag mode");

        let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
        let flag_rows = ms
            .main_table()
            .column_accessor("FLAG_ROW")
            .unwrap()
            .scalar_cells_owned()
            .unwrap();
        for cell in flag_rows {
            assert_eq!(
                cell,
                Some(ScalarValue::Bool(false)),
                "{mode:?} unflag must unset FLAG_ROW"
            );
        }
    }
}

#[test]
fn tfcrop_unflag_clears_partial_preserves_full_and_unsets_flag_row() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());

    // Flag all channels on scan 1 via manual (fully flagged, FLAG_ROW=true),
    // and only channel 0 on scan 2 (partially flagged, FLAG_ROW=false).
    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            selection: MsSelection::new().scan(&[1]),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    )
    .expect("manual flag scan 1");
    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            selection: MsSelection::new().scan(&[2]),
            spw: Some("0:0".to_owned()),
            flagbackup: false,
            ..FlagDataRequest::default()
        },
    )
    .expect("partial flag scan 2");

    flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            action: FlagDataAction::Unflag,
            flagbackup: false,
            casa_row_selection: true,
            extendflags: false,
            ..FlagDataRequest::default()
        },
    )
    .expect("tfcrop unflag");

    let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
    let scans = ms
        .main_table()
        .column_accessor("SCAN_NUMBER")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    let flag_rows = ms
        .main_table()
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    let flag_col = ms.main_table().column_accessor("FLAG").unwrap();
    for (row, (scan, flag_row)) in scans.into_iter().zip(flag_rows).enumerate() {
        assert_eq!(
            flag_row,
            Some(ScalarValue::Bool(false)),
            "row {row} FLAG_ROW"
        );
        let ArrayValue::Bool(arr) = flag_col.array_cell(row).unwrap() else {
            panic!("FLAG must be Bool array");
        };
        if scan == Some(ScalarValue::Int32(1)) {
            assert!(
                arr.iter().all(|&f| f),
                "fully flagged scan 1 row {row} must stay flagged under tfcrop unflag"
            );
        } else {
            assert!(
                !arr.iter().any(|&f| f),
                "partially/unflagged row {row} must be unflagged under tfcrop unflag"
            );
        }
    }
}

#[test]
fn spw_whole_channel_manual_flag_and_unflag_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());

    let flagged = flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            spw: Some("0".to_owned()),
            selection: MsSelection::new().spw(&[0]),
            flagbackup: false,
            casa_row_selection: true,
            ..FlagDataRequest::default()
        },
    )
    .expect("spw='0' manual flag");
    assert!(flagged.changed_samples > 0);
    assert_eq!(flagged.flagged_samples, flagged.total_samples);

    let unflagged = flagdata_path(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            action: FlagDataAction::Unflag,
            spw: Some("0".to_owned()),
            selection: MsSelection::new().spw(&[0]),
            flagbackup: false,
            casa_row_selection: true,
            ..FlagDataRequest::default()
        },
    )
    .expect("spw='0' manual unflag");
    assert_eq!(unflagged.flagged_samples, 0);
    assert_eq!(unflagged.changed_samples, flagged.changed_samples);

    let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
    let flag_rows = ms
        .main_table()
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert!(
        flag_rows
            .into_iter()
            .all(|v| v == Some(ScalarValue::Bool(false)))
    );
}

#[test]
fn flagcmd_list_apply_unapply_clear_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());

    // Save two commands into FLAG_CMD via list + savepars=true.
    let res = flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        inpmode: FlagCmdInputMode::List,
        inpfile_list: FlagCmdListInput::Items(vec![
            "scan='1' mode='manual' reason='SCAN1'".to_owned(),
            "scan='2' mode='clip' clipminmax=[0.0, 0.5] reason='CLIP2'".to_owned(),
        ]),
        action: FlagCmdAction::List,
        savepars: true,
        ..FlagCmdOptions::default()
    })
    .expect("list + savepars");
    assert!(matches!(res, FlagCmdOutcome::Done { commands: 2, .. }));

    // Apply row 0 from FLAG_CMD with backup.
    flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        inpmode: FlagCmdInputMode::Table,
        tablerows: vec![0],
        action: FlagCmdAction::Apply,
        flagbackup: true,
        ..FlagCmdOptions::default()
    })
    .expect("apply row 0");

    let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
    let flag_rows = ms
        .main_table()
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert_eq!(flag_rows[0], Some(ScalarValue::Bool(true)));
    assert_eq!(flag_rows[1], Some(ScalarValue::Bool(false)));
    drop(ms);

    // Unapply row 0 using useapplied=true.
    flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        inpmode: FlagCmdInputMode::Table,
        tablerows: vec![0],
        useapplied: true,
        action: FlagCmdAction::Unapply,
        flagbackup: false,
        ..FlagCmdOptions::default()
    })
    .expect("unapply row 0");

    let ms = MeasurementSet::open(&ms_path).expect("reopen MS");
    let flag_rows = ms
        .main_table()
        .column_accessor("FLAG_ROW")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    assert_eq!(flag_rows[0], Some(ScalarValue::Bool(false)));
    drop(ms);

    // Export commands to outfile, verify overwrite=false guard and overwrite=true.
    let out_txt = dir.path().join("cmds.txt");
    flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        inpmode: FlagCmdInputMode::Table,
        useapplied: true,
        action: FlagCmdAction::List,
        savepars: true,
        outfile: Some(out_txt.clone()),
        overwrite: false,
        ..FlagCmdOptions::default()
    })
    .expect("write outfile");
    assert!(out_txt.exists());
    let written = fs::read_to_string(&out_txt).unwrap();
    assert!(written.contains("reason='SCAN1'"));
    assert!(
        flag_cmd(&FlagCmdOptions {
            vis: ms_path.clone(),
            inpmode: FlagCmdInputMode::Table,
            useapplied: true,
            action: FlagCmdAction::List,
            savepars: true,
            outfile: Some(out_txt),
            overwrite: false,
            ..FlagCmdOptions::default()
        })
        .is_err()
    );

    // Clear FLAG_CMD rows.
    flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        action: FlagCmdAction::Clear,
        clearall: true,
        ..FlagCmdOptions::default()
    })
    .expect("clear FLAG_CMD");
    let fc_table = casa_tables::Table::open(TableOptions::new(ms_path.join("FLAG_CMD"))).unwrap();
    assert_eq!(fc_table.row_count(), 0);
}

#[test]
fn flagcmd_xml_parsing_handles_single_and_multi_antenna_and_wvr() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());
    let sdm_dir = dir.path().join("sdm");
    fs::create_dir_all(&sdm_dir).unwrap();

    fs::write(
        sdm_dir.join("Antenna.xml"),
        r#"<AntennaTable><row><antennaId>Antenna_0</antennaId><name>EA01</name></row><row><antennaId>Antenna_1</antennaId><name>EA02</name></row></AntennaTable>"#,
    )
    .unwrap();
    fs::write(
        sdm_dir.join("SpectralWindow.xml"),
        r#"<SpectralWindowTable><row><spectralWindowId>SpectralWindow_0</spectralWindowId><name>WVR#NOMINAL</name></row><row><spectralWindowId>SpectralWindow_1</spectralWindowId><name>WVR#Antenna_0</name></row><row><spectralWindowId>SpectralWindow_2</spectralWindowId><name>BB_1</name></row></SpectralWindowTable>"#,
    )
    .unwrap();
    fs::write(
        sdm_dir.join("Flag.xml"),
        r#"<FlagTable><row><flagId>Flag_0</flagId><antennaId>1 1 Antenna_0</antennaId><numAntenna>1</numAntenna><startTime>5097600000000000000</startTime><endTime>5097600001000000000</endTime><reason>FOCUS ERROR</reason><numSpectralWindow>2</numSpectralWindow><spectralWindowId>1 2 SpectralWindow_1 SpectralWindow_2</spectralWindowId><numPolarizationType>1</numPolarizationType><polarizationType>1 1 R</polarizationType></row></FlagTable>"#,
    )
    .unwrap();

    let FlagCmdOutcome::Extracted(entries) = flag_cmd(&FlagCmdOptions {
        vis: ms_path,
        inpmode: FlagCmdInputMode::Xml,
        inpfile_path: Some(sdm_dir),
        action: FlagCmdAction::Extract,
        tbuff: [1.0, 2.0],
        ..FlagCmdOptions::default()
    })
    .expect("extract xml") else {
        panic!("expected Extracted");
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].antenna, "EA01&&*");
    assert_eq!(entries[0].reason, "FOCUS_ERROR");
    assert!(entries[0].command.contains("spw='\"BB_1\"'"));
    assert!(!entries[0].command.contains("WVR#Antenna"));
    assert!(entries[0].command.contains("correlation='RR,RL,LR'"));
    assert!((entries[0].interval - 4.0).abs() < 1e-6);
}

#[test]
fn msuvbinflag_flags_synthetic_uvgrid_outliers() {
    let dir = tempdir().expect("tempdir");
    let grid_ms = create_synthetic_uvgrid_ms(dir.path(), "annular.ms", 16, 16, 1, 2);

    let report_ann = msuvbinflag(&MsUvBinFlagOptions {
        binned_vis: grid_ms.clone(),
        method: MsUvBinFlagMethod::RadialMeanAnnular,
        nsigma: 2.0,
        doplot: true,
    })
    .expect("radial_mean_annular");
    assert!(
        report_ann.flagged_cells > 0,
        "expected annular outlier flagged"
    );
    assert_eq!(report_ann.annuli_m.len(), 30);

    let grid_ms2 = create_synthetic_uvgrid_ms(dir.path(), "per_plane.ms", 16, 16, 1, 2);
    let report_plane = msuvbinflag(&MsUvBinFlagOptions {
        binned_vis: grid_ms2,
        method: MsUvBinFlagMethod::RadialPerPlane,
        nsigma: 2.0,
        doplot: false,
    })
    .expect("radial_per_plane");
    assert!(
        report_plane.flagged_cells > 0,
        "expected per-plane outlier flagged"
    );
}

fn create_synthetic_uvgrid_ms(
    root: &Path,
    name: &str,
    nx: usize,
    ny: usize,
    ncorr: usize,
    nchan: usize,
) -> std::path::PathBuf {
    let path = root.join(name);
    let builder = MeasurementSetBuilder::new()
        .with_main_column(OptionalMainColumn::Data)
        .with_main_column(OptionalMainColumn::WeightSpectrum)
        .with_main_column(OptionalMainColumn::SigmaSpectrum);
    let nrows = nx * ny;
    let shapes = BTreeMap::from([((ncorr, nchan), nrows)]);
    let arrays = casa_ms::observation_io::creation::msv2_array_columns(
        &shapes,
        &["DATA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"],
        "VLA",
        1,
    )
    .unwrap();
    let resources = casa_ms::MeasurementSetWriteResources::from_system_memory(1).unwrap();
    let plan = casa_ms::observation_io::creation::msv2_main_plan(nrows, arrays, resources).unwrap();
    let mut overrides = casa_tables::ColumnOverrides::for_row_count(nrows);
    for col in plan
        .columns()
        .iter()
        .filter(|c| c.storage_manager != casa_ms::MeasurementSetColumnStorage::Standard)
    {
        overrides.insert_deferred(&col.name);
    }
    let mut ms = MeasurementSet::create(&path, builder).unwrap();
    let mut session = casa_ms::MeasurementSetWriteSession::start(&path, plan).unwrap();
    let shape = [ncorr, nchan];

    let cx = (nx / 2) as isize;
    let cy = (ny / 2) as isize;
    for j in 0..ny {
        for i in 0..nx {
            let row = j * nx + i;
            let dx = i as isize - cx;
            let dy = j as isize - cy;
            let r = ((dx * dx + dy * dy) as f64).sqrt();
            let mut data =
                vec![Complex32::new(1.0 + 0.05 * ((row % 5) as f32), 0.0); ncorr * nchan];
            let flags = vec![false; ncorr * nchan];
            let wgt = vec![1.0_f32; ncorr * nchan];
            if i == cx as usize + 3 && j == cy as usize + 2 {
                for v in &mut data {
                    *v = Complex32::new(500.0, 0.0);
                }
            }
            let _ = r;
            session.push_complex32_row("DATA", &shape, &data).unwrap();
            session
                .push_f32_row("WEIGHT_SPECTRUM", &shape, &wgt)
                .unwrap();
            session
                .push_f32_row("SIGMA_SPECTRUM", &shape, &wgt)
                .unwrap();
            session.push_bool_row("FLAG", &shape, &flags).unwrap();
            session.push_undefined_row("FLAG_CATEGORY").unwrap();
            session
                .push_f64_row("UVW", &[3], &[dx as f64 * 10.0, dy as f64 * 10.0, 0.0])
                .unwrap();
            session
                .push_f32_row("WEIGHT", &[ncorr], &vec![1.0; ncorr])
                .unwrap();
            session
                .push_f32_row("SIGMA", &[ncorr], &vec![1.0; ncorr])
                .unwrap();
            for (name, value) in [
                ("ANTENNA1", ScalarValue::Int32(0)),
                ("ANTENNA2", ScalarValue::Int32(0)),
                ("ARRAY_ID", ScalarValue::Int32(0)),
                ("DATA_DESC_ID", ScalarValue::Int32(0)),
                ("EXPOSURE", ScalarValue::Float64(1.0)),
                ("FEED1", ScalarValue::Int32(0)),
                ("FEED2", ScalarValue::Int32(0)),
                ("FIELD_ID", ScalarValue::Int32(0)),
                ("FLAG_ROW", ScalarValue::Bool(false)),
                ("INTERVAL", ScalarValue::Float64(1.0)),
                ("OBSERVATION_ID", ScalarValue::Int32(0)),
                ("PROCESSOR_ID", ScalarValue::Int32(0)),
                ("SCAN_NUMBER", ScalarValue::Int32(1)),
                ("STATE_ID", ScalarValue::Int32(0)),
                ("TIME", ScalarValue::Float64(5.0e9)),
                ("TIME_CENTROID", ScalarValue::Float64(5.0e9)),
            ] {
                session.push_scalar_row(name, Some(value)).unwrap();
            }
        }
    }
    session.save_and_finish(&mut ms, &overrides).unwrap();
    drop(ms);

    let mut main = open_staged_subtable_for_write(&path).unwrap();
    let dir0 = RecordValue::new(vec![RecordField::new(
        "cdelt",
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0e-4, 1.0e-4]).unwrap(),
        )),
    )]);
    let csys = RecordValue::new(vec![RecordField::new("direction0", Value::Record(dir0))]);
    let kw = RecordValue::new(vec![
        RecordField::new("nx", Value::Scalar(ScalarValue::Int32(nx as i32))),
        RecordField::new("ny", Value::Scalar(ScalarValue::Int32(ny as i32))),
        RecordField::new("npol", Value::Scalar(ScalarValue::Int32(ncorr as i32))),
        RecordField::new("nchan", Value::Scalar(ScalarValue::Int32(nchan as i32))),
        RecordField::new("csys", Value::Record(csys)),
    ]);
    main.keywords_mut().upsert("MSUVBIN", Value::Record(kw));
    main.save_metadata_only(TableOptions::new(&path)).unwrap();
    let _ = (NUM_CHAN, NUM_CORR, MsSelection::new());
    path
}

#[test]
fn flagcmd_correlation_and_omitted_mode_manual() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());
    // Clear any existing flags first.
    flag_cmd(&FlagCmdOptions {
        vis: ms_path.clone(),
        inpmode: FlagCmdInputMode::List,
        inpfile_list: FlagCmdListInput::Items(vec!["correlation='XX,RR,RL'".to_owned()]),
        action: FlagCmdAction::Apply,
        flagbackup: false,
        savepars: false,
        ..FlagCmdOptions::default()
    })
    .expect("partial correlation selector XX,RR,RL should succeed");

    // Verify ABS_RR and omitted-mode with antint_ref_antenna default to Manual (spw='0').
    let dir2 = tempdir().expect("tempdir2");
    let ms_path2 = create_msexplore_fixture_ms(dir2.path());
    flag_cmd(&FlagCmdOptions {
        vis: ms_path2.clone(),
        inpmode: FlagCmdInputMode::List,
        inpfile_list: FlagCmdListInput::Items(vec![
            "antint_ref_antenna=ANT0 spw='0' minchanfrac=0.8".to_owned(),
            "mode='clip' correlation='ABS_RR' clipminmax=[0.0,0.01] clipoutside=False".to_owned(),
        ]),
        action: FlagCmdAction::Apply,
        flagbackup: false,
        savepars: true,
        ..FlagCmdOptions::default()
    })
    .expect("omitted mode and ABS_RR clip should succeed");

    flag_cmd(&FlagCmdOptions {
        vis: ms_path2.clone(),
        action: FlagCmdAction::Unapply,
        useapplied: true,
        tablerows: vec![0],
        flagbackup: false,
        savepars: true,
        ..FlagCmdOptions::default()
    })
    .expect("unapply row 0 manual spw='0'");

    let ms = MeasurementSet::open(&ms_path2).unwrap();
    let flags = ms
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned(&(0..ms.row_count()).collect::<Vec<_>>())
        .unwrap();
    assert!(
        flags
            .iter()
            .flatten()
            .all(|cell| !matches!(cell, ArrayValue::Bool(a) if a.iter().any(|&f| f))),
        "expected unapplied spw='0' command to leave 0 flagged samples"
    );

    // Verify explicit mode='antint' apply + unapply reverts all flags.
    let dir3 = tempdir().expect("tempdir3");
    let ms_path3 = create_msexplore_fixture_ms(dir3.path());
    flag_cmd(&FlagCmdOptions {
        vis: ms_path3.clone(),
        inpmode: FlagCmdInputMode::List,
        inpfile_list: FlagCmdListInput::Items(vec![
            "mode='antint' antint_ref_antenna=ANT0 spw='0' minchanfrac=-0.1".to_owned(),
        ]),
        action: FlagCmdAction::Apply,
        flagbackup: false,
        savepars: true,
        ..FlagCmdOptions::default()
    })
    .expect("explicit mode='antint' apply");
    flag_cmd(&FlagCmdOptions {
        vis: ms_path3.clone(),
        action: FlagCmdAction::Unapply,
        useapplied: true,
        tablerows: vec![0],
        flagbackup: false,
        savepars: true,
        ..FlagCmdOptions::default()
    })
    .expect("explicit mode='antint' unapply");
    let ms3 = MeasurementSet::open(&ms_path3).unwrap();
    let flags3 = ms3
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned(&(0..ms3.row_count()).collect::<Vec<_>>())
        .unwrap();
    assert!(
        flags3
            .iter()
            .flatten()
            .all(|cell| !matches!(cell, ArrayValue::Bool(a) if a.iter().any(|&f| f))),
        "expected unapplied mode='antint' to leave 0 flagged samples"
    );
}

#[test]
fn flagcmd_returns_invalid_flag_cmd_error_for_unsupported_unapply() {
    let dir = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(dir.path());
    let err = flag_cmd(&FlagCmdOptions {
        vis: ms_path,
        inpmode: FlagCmdInputMode::List,
        inpfile_list: FlagCmdListInput::Items(vec!["spw='0' reason='MANUAL'".to_owned()]),
        action: FlagCmdAction::Unapply,
        ..FlagCmdOptions::default()
    })
    .expect_err("unapply in list mode must return InvalidFlagCmd");
    assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");
    assert!(err.to_string().starts_with("Unsupported action='unapply'"));
}
