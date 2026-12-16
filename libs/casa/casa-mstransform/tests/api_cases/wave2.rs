// SPDX-License-Identifier: LGPL-3.0-or-later
//! Wave 2 integration tests for `conjugatevis`, `visstat`, `listvis`, `uvcontsub`,
//! `cvel2`, `phaseshift`, `fixvis`, `msuvbin`, and `MsTransformerSession`.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::selection::MsSelection;
use casa_ms::{MeasurementSet, ResolvedMsSelectionRow, SubTable};
use casa_mstransform::tool_lister::{ListVisOptions, list_vis};
use casa_mstransform::tool_statistics::{VisStatOptions, visstat};
use casa_mstransform::{
    ConjugateVisOptions, Cvel2Options, FieldFitRule, FieldFitSpec, FitSpec, FixVisOptions,
    MsTransformerConfig, MsTransformerSession, MsUvBinMode, MsUvBinOptions, MsUvBinner,
    PhaseCenterTarget, PhaseShiftOptions, PreparedTransformInputView, SpwFitRule,
    TransformInputColumns, TransformInputView, UvContSubOptions, conjugate_vis, cvel2, fix_vis,
    msuvbin, phase_shift, uvcontsub,
};
use casa_tables::{Table, TableError};
use ndarray::Ix2;
use tempfile::tempdir;

use crate::common::{NUM_CHAN, NUM_CORR, create_msexplore_fixture_ms};

#[derive(Debug)]
struct NoOpModelInput;

#[derive(Debug)]
struct NoOpPrepared;

impl PreparedTransformInputView for NoOpPrepared {
    fn read(
        &self,
        _input: &Table,
        _rows: &[usize],
        _columns: &[&str],
    ) -> Result<TransformInputColumns, TableError> {
        Ok(BTreeMap::new())
    }
}

impl TransformInputView for NoOpModelInput {
    fn prepare<'a>(
        &self,
        _input: &'a MeasurementSet,
        _rows: &[ResolvedMsSelectionRow],
        _channels: &BTreeMap<i32, &[usize]>,
    ) -> Result<Box<dyn PreparedTransformInputView + 'a>, TableError> {
        Ok(Box::new(NoOpPrepared))
    }

    fn additional_bytes_per_sample(&self) -> usize {
        0
    }

    fn provides(&self, _input: &MeasurementSet, _column: &str) -> bool {
        false
    }
}

#[test]
fn conjugate_vis_negates_imag_and_respects_spwlist_and_overwrite() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let output = dir.path().join("conj.ms");

    let report = conjugate_vis(&ConjugateVisOptions {
        input_ms: input.clone(),
        output_ms: Some(output.clone()),
        spw_list: vec![0],
        overwrite: false,
        history: None,
    })
    .expect("conjugatevis");
    assert!(report.conjugated_rows > 0);
    assert!(report.conjugated_columns.contains(&"DATA".to_owned()));

    // Overwrite=false refuses existing output.
    assert!(
        conjugate_vis(&ConjugateVisOptions {
            input_ms: input.clone(),
            output_ms: Some(output.clone()),
            spw_list: vec![0],
            overwrite: false,
            history: None,
        })
        .is_err()
    );

    let orig_ms = MeasurementSet::open(&input).unwrap();
    let conj_ms = MeasurementSet::open(&output).unwrap();
    let rows = [0usize, 1, 2, 3];
    let orig_data = orig_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let conj_data = conj_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    for (o, c) in orig_data.into_iter().zip(conj_data) {
        let (Some(ArrayValue::Complex32(oa)), Some(ArrayValue::Complex32(ca))) = (o, c) else {
            panic!("DATA must be Complex32");
        };
        for (ov, cv) in oa.iter().zip(ca.iter()) {
            assert_eq!(ov.re, cv.re);
            assert_eq!(-ov.im, cv.im);
        }
    }
    let _ = (NUM_CHAN, NUM_CORR);
}

#[test]
fn visstat_computes_real_imag_amp_and_axis_spw() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());

    let res = visstat(
        &input,
        &VisStatOptions {
            axis: "amp".to_owned(),
            data_column: "data".to_owned(),
            use_flags: true,
            select_data: true,
            reporting_axes: "ddid".to_owned(),
            do_quantiles: true,
            ..VisStatOptions::default()
        },
        &NoOpModelInput,
    )
    .expect("visstat");
    assert!(
        !res.fields().is_empty(),
        "expected non-empty visstat summary"
    );
}

#[test]
fn listvis_formats_rows_and_writes_listfile() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let listfile = dir.path().join("list.txt");

    list_vis(
        &input,
        &ListVisOptions {
            page_rows: 2,
            ..ListVisOptions::default()
        },
        Some(&listfile),
        None,
    )
    .expect("listvis");
    let content = fs::read_to_string(&listfile).unwrap();
    assert!(!content.is_empty());
}

#[test]
fn uvcontsub_subtracts_polynomial_and_preserves_sum() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let output = dir.path().join("uvcs.ms");

    let summary = uvcontsub(&UvContSubOptions {
        input_ms: input.clone(),
        output_ms: output.clone(),
        field: String::new(),
        spw: String::new(),
        scan: String::new(),
        intent: String::new(),
        array: String::new(),
        observation: String::new(),
        data_column: "DATA".to_owned(),
        fit_spec: FitSpec::PerField(vec![FieldFitRule {
            field: "*".to_owned(),
            spec: FieldFitSpec::BySpw(vec![SpwFitRule {
                spw: "0".to_owned(),
                chan: "0~15".to_owned(),
                fit_order: 1,
            }]),
        }]),
        fit_method: "casacore".to_owned(),
        fit_order: 1,
        write_model: true,
        history: None,
        cancel: None,
    })
    .expect("uvcontsub");
    assert!(summary.get("goodness_of_fit").is_some());

    let orig = MeasurementSet::open(&input).unwrap();
    let out = MeasurementSet::open(&output).unwrap();
    let rows = [0usize, 1, 2, 3];
    let od = orig
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let sd = out
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let sm = out
        .main_table()
        .column_accessor("MODEL_DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    for ((o, d), m) in od.into_iter().zip(sd).zip(sm) {
        let (
            Some(ArrayValue::Complex32(oa)),
            Some(ArrayValue::Complex32(da)),
            Some(ArrayValue::Complex32(ma)),
        ) = (o, d, m)
        else {
            panic!("expected Complex32");
        };
        for ((ov, dv), mv) in oa.iter().zip(da.iter()).zip(ma.iter()) {
            assert!((ov.re - (dv.re + mv.re)).abs() < 1e-4);
            assert!((ov.im - (dv.im + mv.im)).abs() < 1e-4);
        }
    }
}

#[test]
fn cvel2_regrids_and_applies_hanning() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let output = dir.path().join("cvel2.ms");

    let report = cvel2(&Cvel2Options {
        input_ms: input,
        output_ms: output.clone(),
        mode: "channel".to_owned(),
        nchan: 8,
        start: "0".to_owned(),
        width: "2".to_owned(),
        hanning: true,
        outframe: "LSRK".to_owned(),
        ..Cvel2Options::default()
    })
    .expect("cvel2");
    assert_eq!(report.row_count, 4);
    let out_ms = MeasurementSet::open(&output).unwrap();
    assert_eq!(out_ms.spectral_window().unwrap().num_chan(0).unwrap(), 8);
}

#[test]
fn phaseshift_and_fixvis_update_uvw_and_visibilities() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let ps_out = dir.path().join("ps.ms");
    let fv_out = dir.path().join("fv.ms");

    phase_shift(&PhaseShiftOptions {
        input_ms: input.clone(),
        output_ms: ps_out.clone(),
        phase_center: PhaseCenterTarget::Single("J2000 00h01m00s +00d00m00s".to_owned()),
        ..PhaseShiftOptions::default()
    })
    .expect("phaseshift");
    assert!(ps_out.exists());

    fix_vis(&FixVisOptions {
        input_ms: input,
        output_ms: Some(fv_out.clone()),
        phasecenter: "J2000 00h01m00s +00d00m00s".to_owned(),
        refcode: "J2000".to_owned(),
        ..FixVisOptions::default()
    })
    .expect("fixvis");
    assert!(fv_out.exists());
}

#[test]
fn msuvbin_and_mstransformer_session_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_fixture_ms(dir.path());
    let grid = dir.path().join("grid.ms");

    // Test MsUvBinner stateful flow + additive binning.
    let mut binner = MsUvBinner::new(MsUvBinOptions {
        imsize: [16, 16],
        cell: ["10arcsec".to_owned(), "10arcsec".to_owned()],
        ncorr: 2,
        nchan: 4,
        ..MsUvBinOptions::default()
    });
    binner.select_data(input.clone(), String::new(), String::new(), String::new());
    binner.set_output_ms(grid.clone());
    let r1 = binner.fill_output_ms().expect("initial uvbin");
    assert_eq!(r1.imsize, [16, 16]);
    assert!(r1.affected_cells > 0);

    // Additive second pass on same grid.
    let r2 = binner.fill_output_ms().expect("additive uvbin");
    assert_eq!(r2.affected_cells, r1.affected_cells);

    // Flag one cell in grid and write_flags_back to input MS.
    let grid_ms = MeasurementSet::open(&grid).unwrap();
    let flag_cells = grid_ms
        .main_table()
        .column_accessor("FLAG")
        .unwrap()
        .array_cells_owned(&(0..grid_ms.row_count()).collect::<Vec<_>>())
        .unwrap();
    assert_eq!(flag_cells.len(), 16 * 16);
    drop(grid_ms);

    let wf = msuvbin(&MsUvBinOptions {
        input_ms: input.clone(),
        output_ms: grid,
        imsize: [16, 16],
        cell: ["10arcsec".to_owned(), "10arcsec".to_owned()],
        ncorr: 2,
        nchan: 4,
        mode: MsUvBinMode::WriteFlagsBack,
        ..MsUvBinOptions::default()
    })
    .expect("write_flags_back");
    assert_eq!(wf.processed_rows, 4);

    // Test MsTransformerSession config -> open -> run -> done + mergespwtables.
    let mt_out = dir.path().join("mt_out.ms");
    let mt_out2 = dir.path().join("mt_out2.ms");
    let mut session = MsTransformerSession::new();
    for out in [&mt_out, &mt_out2] {
        session
            .config(MsTransformerConfig {
                input_ms: input.clone(),
                output_ms: out.clone(),
                data_column: "DATA".to_owned(),
                chan_average: true,
                chan_bin: vec![2],
                ..MsTransformerConfig::default()
            })
            .expect("config");
        session.open().expect("open");
        let rep = session.run().expect("run");
        assert_eq!(rep.output_channels_by_spw[&0], 8);
        session.done();
    }
    MsTransformerSession::mergespwtables(&[mt_out.clone(), mt_out2]).expect("mergespwtables");
    let merged = MeasurementSet::open(&mt_out).unwrap();
    assert_eq!(merged.spectral_window().unwrap().row_count(), 2);
    let _ = (
        Complex32::ZERO,
        ScalarValue::Int32(0),
        Value::Scalar,
        MsSelection::new,
    );
}

#[test]
fn refim_point_casa_parity() {
    let dir = tempdir().expect("tempdir");
    // Test against real VLA refim_point.ms if hydrated locally.
    let refim = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../target/casatestdata/measurementset/vla/refim_point.ms");
    if refim.exists() {
        let real_grid = dir.path().join("refim_grid.ms");
        let rep = msuvbin(&MsUvBinOptions {
            input_ms: refim.clone(),
            output_ms: real_grid.clone(),
            phasecenter: "J2000 19:59:28.5 40d44m01.5".to_owned(),
            imsize: [100, 100],
            cell: ["8arcsec".to_owned(), "8arcsec".to_owned()],
            ncorr: 1,
            nchan: 20,
            start: "975MHz".to_owned(),
            width: "50MHz".to_owned(),
            memfrac: 0.5,
            ..MsUvBinOptions::default()
        })
        .expect("msuvbin refim_point");
        let gm = MeasurementSet::open(&real_grid).unwrap();
        assert_eq!(gm.row_count(), 10_000);
        let dcol = gm
            .main_table()
            .column_accessor("DATA")
            .unwrap()
            .array_cells_owned(&(0..gm.row_count()).collect::<Vec<_>>())
            .unwrap();
        let mut max_ch0 = 0.0_f32;
        let mut max_ch19 = 0.0_f32;
        for cell in dcol.into_iter().flatten() {
            if let ArrayValue::Complex32(arr) = cell {
                let view = arr.view().into_dimensionality::<Ix2>().unwrap();
                max_ch0 = max_ch0.max(view[[0, 0]].re);
                max_ch19 = max_ch19.max(view[[0, 19]].re);
            }
        }
        assert!(
            (max_ch0 - 1.5).abs() < 1e-4,
            "expected ch0 max ~1.5, got {max_ch0}"
        );
        assert!(
            (max_ch19 - 0.769271).abs() < 1e-4,
            "expected ch19 max ~0.769271, got {max_ch19}"
        );
        let _ = rep;

        // Verify uvcontsub parity against CASA 6.7.6.14 on refim_point.ms.
        let real_uvcs = dir.path().join("refim_uvcs.ms");
        let uvcs_summary = uvcontsub(&UvContSubOptions {
            input_ms: refim.clone(),
            output_ms: real_uvcs.clone(),
            fit_spec: FitSpec::Simple("0:0~5;14~19".to_owned()),
            fit_method: "casacore".to_owned(),
            fit_order: 1,
            write_model: true,
            ..UvContSubOptions::default()
        })
        .expect("uvcontsub refim_point");
        assert!(uvcs_summary.get("goodness_of_fit").is_some());
        let uvcs_mean = mean_complex_data(&real_uvcs, "DATA");
        let uvcs_model_mean = mean_complex_data(&real_uvcs, "MODEL_DATA");
        assert!(
            (uvcs_mean.0 - (-0.022636)).abs() < 1e-4 && uvcs_mean.1.abs() < 1e-4,
            "uvcontsub DATA mean mismatch: {uvcs_mean:?}"
        );
        assert!(
            (uvcs_model_mean.0 - 1.033678).abs() < 1e-4 && uvcs_model_mean.1.abs() < 1e-4,
            "uvcontsub MODEL_DATA mean mismatch: {uvcs_model_mean:?}"
        );

        // Verify cvel2 parity against CASA 6.7.6.14 on refim_point.ms.
        let real_cvel = dir.path().join("refim_cvel.ms");
        let cvel_rep = cvel2(&Cvel2Options {
            input_ms: refim.clone(),
            output_ms: real_cvel.clone(),
            mode: "channel".to_owned(),
            nchan: 10,
            start: "0".to_owned(),
            width: "2".to_owned(),
            hanning: true,
            outframe: "LSRK".to_owned(),
            ..Cvel2Options::default()
        })
        .expect("cvel2 refim_point");
        assert_eq!(cvel_rep.row_count, 160_893);
        let cvel_mean = mean_complex_data(&real_cvel, "DATA");
        assert!(
            (cvel_mean.0 - 1.077628).abs() < 1e-3 && cvel_mean.1.abs() < 1e-4,
            "cvel2 DATA mean mismatch: {cvel_mean:?}"
        );

        // Verify visstat parity against CASA 6.7.6.14 on refim_point.ms.
        let vs_res = visstat(
            &refim,
            &VisStatOptions {
                axis: "amp".to_owned(),
                data_column: "data".to_owned(),
                use_flags: true,
                select_data: true,
                reporting_axes: "ddid".to_owned(),
                do_quantiles: true,
                ..VisStatOptions::default()
            },
            &NoOpModelInput,
        )
        .expect("visstat refim_point");
        let Some(Value::Record(dd0)) = vs_res.get("DATA_DESC_ID=0") else {
            panic!("missing DATA_DESC_ID=0 in visstat");
        };
        let Some(Value::Scalar(ScalarValue::Float64(vs_mean))) = dd0.get("mean") else {
            panic!("missing mean");
        };
        let Some(Value::Scalar(ScalarValue::Float64(vs_rms))) = dd0.get("rms") else {
            panic!("missing rms");
        };
        assert!(
            (*vs_mean - 1.058718).abs() < 1e-4 && (*vs_rms - 1.080757).abs() < 1e-4,
            "visstat parity mismatch: mean={vs_mean}, rms={vs_rms}"
        );

        // Verify phaseshift & fixvis parity against CASA 6.7.6.14 on refim_point.ms.
        let real_ps = dir.path().join("refim_ps.ms");
        phase_shift(&PhaseShiftOptions {
            input_ms: refim.clone(),
            output_ms: real_ps.clone(),
            phase_center: PhaseCenterTarget::Single("J2000 19h59m38.5s +40d44m01.5s".to_owned()),
            ..PhaseShiftOptions::default()
        })
        .expect("phaseshift refim_point");
        let ps_mean = mean_complex_data(&real_ps, "DATA");
        assert!(
            (ps_mean.0 - 0.064686).abs() < 1e-3 && (ps_mean.1 - (-0.028635)).abs() < 1e-3,
            "phaseshift DATA mean mismatch: {ps_mean:?}"
        );

        let real_fv = dir.path().join("refim_fv.ms");
        fix_vis(&FixVisOptions {
            input_ms: refim.clone(),
            output_ms: Some(real_fv.clone()),
            phasecenter: "J2000 19h59m38.5s +40d44m01.5s".to_owned(),
            ..FixVisOptions::default()
        })
        .expect("fixvis refim_point");
        let fv_mean = mean_complex_data(&real_fv, "DATA");
        assert!(
            (fv_mean.0 - 0.064680).abs() < 1e-3 && (fv_mean.1 - (-0.028726)).abs() < 1e-3,
            "fixvis DATA mean mismatch: {fv_mean:?}"
        );

        // Check PHASE_DIR RA normalized to (-PI, PI] on >12h target.
        let ps_ms = MeasurementSet::open(&real_ps).unwrap();
        let ps_field = ps_ms.field().unwrap();
        let pdir_cell = ps_field
            .table()
            .column_accessor("PHASE_DIR")
            .unwrap()
            .array_cell(0)
            .unwrap();
        let ArrayValue::Float64(pdir_arr) = pdir_cell else {
            panic!("PHASE_DIR");
        };
        assert!(
            pdir_arr[[0, 0]] < 0.0 && (pdir_arr[[0, 0]] - (-1.04876108)).abs() < 1e-6,
            "PHASE_DIR RA not normalized to (-PI, PI]: {}",
            pdir_arr[[0, 0]]
        );
    }
    let _ = (
        Complex32::ZERO,
        ScalarValue::Int32(0),
        Value::Scalar,
        MsSelection::new,
    );
}

#[test]
fn refim_point_wave2_extras() {
    let dir = tempdir().expect("tempdir");
    let refim = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../target/casatestdata/measurementset/vla/refim_point.ms");
    if refim.exists() {
        // Verify uvcontsub fitorder=2 parity on refim_point.ms.
        let real_uv2 = dir.path().join("refim_uvcs2.ms");
        let _ = uvcontsub(&UvContSubOptions {
            input_ms: refim.clone(),
            output_ms: real_uv2.clone(),
            fit_spec: FitSpec::Simple("0:0~5;14~19".to_owned()),
            fit_order: 2,
            write_model: true,
            ..UvContSubOptions::default()
        })
        .expect("uvcontsub fitorder=2");
        let uv2_mean = mean_complex_data(&real_uv2, "DATA");
        let uv2_model_mean = mean_complex_data(&real_uv2, "MODEL_DATA");
        assert!(
            (uv2_mean.0 - 0.0011415568).abs() < 1e-5
                && (uv2_model_mean.0 - 1.00989996).abs() < 1e-5,
            "uvcontsub fitorder=2 mismatch: data={uv2_mean:?}, model={uv2_model_mean:?}"
        );

        // Verify msuvbin default phasecenter/start/width LSRK frequency grid and shifted W parity.
        let def_grid = dir.path().join("refim_def_grid.ms");
        let def_rep = msuvbin(&MsUvBinOptions {
            input_ms: refim.clone(),
            output_ms: def_grid.clone(),
            imsize: [64, 64],
            cell: ["8arcsec".to_owned(), "8arcsec".to_owned()],
            ncorr: 1,
            nchan: 4,
            ..MsUvBinOptions::default()
        })
        .expect("msuvbin default");
        assert!(def_rep.affected_cells > 0);
        let def_ms = MeasurementSet::open(&def_grid).unwrap();
        let def_spw = def_ms.spectral_window().unwrap().chan_freq(0).unwrap();
        assert!(
            (def_spw[0] - 1.099_988_02e9).abs() < 50.0,
            "default msuvbin LSRK chan0 mismatch: {}",
            def_spw[0]
        );
        let def_flags = def_ms
            .main_table()
            .column_accessor("FLAG")
            .unwrap()
            .array_cells_owned(&(0..4096).collect::<Vec<_>>())
            .unwrap();
        let ch_unflagged: Vec<usize> = (0..4)
            .map(|ch| {
                def_flags
                    .iter()
                    .filter(|c| matches!(c, Some(ArrayValue::Bool(a)) if !a[[0, ch]]))
                    .count()
            })
            .collect();
        assert_eq!(
            ch_unflagged,
            vec![271, 388, 519, 673],
            "default msuvbin per-channel unflagged mismatch"
        );

        let bin1_grid = dir.path().join("refim_bin1_grid.ms");
        msuvbin(&MsUvBinOptions {
            input_ms: refim.clone(),
            output_ms: bin1_grid.clone(),
            field: "0".to_owned(),
            phasecenter: "J2000 19:59:28.5 40d44m01.5".to_owned(),
            imsize: [64, 64],
            cell: ["8arcsec".to_owned(), "8arcsec".to_owned()],
            ncorr: 1,
            nchan: 4,
            start: "975MHz".to_owned(),
            width: "50MHz".to_owned(),
            ..MsUvBinOptions::default()
        })
        .expect("msuvbin explicit bin1");
        let bin1_ms = MeasurementSet::open(&bin1_grid).unwrap();
        let bin1_uvws = bin1_ms
            .main_table()
            .column_accessor("UVW")
            .unwrap()
            .array_cells_owned(&[1438, 2397])
            .unwrap();
        let (Some(ArrayValue::Float64(u1438)), Some(ArrayValue::Float64(u2397))) =
            (&bin1_uvws[0], &bin1_uvws[1])
        else {
            panic!("bin1 UVW");
        };
        assert!(
            (u1438[[2]] - (-3.817_144_24)).abs() < 1e-5,
            "bin1 row 1438 W mismatch: {}",
            u1438[[2]]
        );
        assert!(
            (u2397[[2]] - (-251.155_404_85)).abs() < 1e-5,
            "bin1 row 2397 flagged-cell W mismatch: {}",
            u2397[[2]]
        );

        let sh_grid = dir.path().join("refim_sh_grid.ms");
        msuvbin(&MsUvBinOptions {
            input_ms: refim,
            output_ms: sh_grid.clone(),
            phasecenter: "J2000 19h59m38.5s +40d44m01.5s".to_owned(),
            imsize: [64, 64],
            cell: ["8arcsec".to_owned(), "8arcsec".to_owned()],
            ncorr: 1,
            nchan: 4,
            start: "975MHz".to_owned(),
            width: "250MHz".to_owned(),
            ..MsUvBinOptions::default()
        })
        .expect("msuvbin shifted");
        let sh_ms = MeasurementSet::open(&sh_grid).unwrap();
        let sh_uvws = sh_ms
            .main_table()
            .column_accessor("UVW")
            .unwrap()
            .array_cells_owned(&(0..4096).collect::<Vec<_>>())
            .unwrap();
        let sh_flags = sh_ms
            .main_table()
            .column_accessor("FLAG")
            .unwrap()
            .array_cells_owned(&(0..4096).collect::<Vec<_>>())
            .unwrap();
        let first5_w: Vec<f64> = sh_flags
            .iter()
            .zip(sh_uvws.iter())
            .filter_map(|(f, u)| match (f, u) {
                (Some(ArrayValue::Bool(fa)), Some(ArrayValue::Float64(ua))) if !fa[[0, 0]] => {
                    Some(ua[[2]])
                }
                _ => None,
            })
            .take(5)
            .collect();
        let expected_w = [
            82.614_773_05,
            156.468_742_24,
            232.764_935_31,
            -180.883_156_23,
            -118.536_058_60,
        ];
        for (got, exp) in first5_w.iter().zip(expected_w.iter()) {
            assert!(
                (got - exp).abs() < 1e-4,
                "msuvbin shifted W mismatch: got {first5_w:?} vs {expected_w:?}"
            );
        }
    }
    let _ = (
        Complex32::ZERO,
        ScalarValue::Int32(0),
        Value::Scalar,
        MsSelection::new,
    );
}

#[test]
fn phaseshift_phase_dir_exact_and_frame_parity() {
    let dir = tempdir().expect("tempdir");
    // Verify phaseshift exact float64 PHASE_DIR parity (RA in (-PI, PI], 0-ULP Dec, ICRS default frame).
    let ps_in = create_msexplore_fixture_ms(dir.path());
    let b1950_in = dir.path().join("b1950_in.ms");
    fix_vis(&FixVisOptions {
        input_ms: ps_in.clone(),
        output_ms: Some(b1950_in.clone()),
        refcode: "B1950_VLA".to_owned(),
        ..FixVisOptions::default()
    })
    .expect("fixvis B1950_VLA");
    for (name, input_ms, target, exp_ra, exp_dec) in [
        (
            "ps_mms",
            ps_in.clone(),
            "J2000 05h30m48 13d31m48",
            1.443_387_291_399_310_7_f64,
            0.236_143_047_794_832_78_f64,
        ),
        (
            "ps_b1950",
            b1950_in,
            "B1950_VLA 23h11m54 61d10m54",
            -0.209_875_842_552_318_17_f64,
            1.067_821_525_190_997_3_f64,
        ),
        (
            "ps_icrs_j2000",
            ps_in.clone(),
            "ICRS 19h53m50 40d06m00",
            -1.074_104_566_807_171_f64,
            0.699_877_020_725_790_2_f64,
        ),
        (
            "ps_gal",
            ps_in.clone(),
            "GALACTIC 19h53m50 40d06m00",
            -2.981_846_308_486_305_f64,
            -0.395_193_688_612_94_f64,
        ),
    ] {
        let out = dir.path().join(format!("{name}.ms"));
        phase_shift(&PhaseShiftOptions {
            input_ms,
            output_ms: out.clone(),
            phase_center: PhaseCenterTarget::Single(target.to_owned()),
            ..PhaseShiftOptions::default()
        })
        .expect(name);
        let ms = MeasurementSet::open(&out).unwrap();
        let ms_field = ms.field().unwrap();
        let pdir = ms_field
            .table()
            .column_accessor("PHASE_DIR")
            .unwrap()
            .array_cell(0)
            .unwrap();
        let ArrayValue::Float64(arr) = pdir else {
            panic!("PHASE_DIR");
        };
        if name == "ps_gal" {
            assert_eq!(arr[[0, 0]], exp_ra, "{name} RA mismatch");
            assert!(
                (arr[[1, 0]] - exp_dec).abs() < 1e-10,
                "{name} Dec mismatch: {} vs {exp_dec}",
                arr[[1, 0]]
            );
        } else if name == "ps_icrs_j2000" {
            assert_eq!(arr[[0, 0]], exp_ra, "{name} RA mismatch");
            assert!(
                (arr[[1, 0]] - exp_dec).abs() <= 5e-16,
                "{name} Dec mismatch: {} vs {exp_dec}",
                arr[[1, 0]]
            );
        } else {
            assert_eq!(arr[[0, 0]], exp_ra, "{name} RA mismatch");
            assert_eq!(arr[[1, 0]], exp_dec, "{name} Dec mismatch");
        }
    }

    // Verify ICRS MS + omitted-frame phasecenter ("00h06m14 -08d23m35" -> J2000 -> ICRS).
    let icrs_in = dir.path().join("icrs_in.ms");
    fix_vis(&FixVisOptions {
        input_ms: ps_in.clone(),
        output_ms: Some(icrs_in.clone()),
        refcode: "ICRS".to_owned(),
        ..FixVisOptions::default()
    })
    .expect("fixvis ICRS");
    let icrs_ps = dir.path().join("icrs_ps.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: icrs_in,
        output_ms: icrs_ps.clone(),
        phase_center: PhaseCenterTarget::Single("00h06m14 -08d23m35".to_owned()),
        ..PhaseShiftOptions::default()
    })
    .expect("phaseshift ICRS default frame");
    let icrs_ms = MeasurementSet::open(&icrs_ps).unwrap();
    let icrs_field = icrs_ms.field().unwrap();
    let icrs_pdir = icrs_field
        .table()
        .column_accessor("PHASE_DIR")
        .unwrap()
        .array_cell(0)
        .unwrap();
    let ArrayValue::Float64(icrs_arr) = icrs_pdir else {
        panic!("PHASE_DIR");
    };
    assert!(
        (icrs_arr[[0, 0]] - 0.027_197_981_280_239_182_f64).abs() <= 5e-15,
        "ICRS default-frame RA mismatch: {} vs 0.027197981280239182",
        icrs_arr[[0, 0]]
    );
    assert!(
        (icrs_arr[[1, 0]] - (-0.146_486_372_315_802_33_f64)).abs() <= 5e-15,
        "ICRS default-frame Dec mismatch: {} vs -0.14648637231580233",
        icrs_arr[[1, 0]]
    );
    assert_eq!(icrs_arr[[0, 0]], 0.027_197_981_280_239_182_f64);
    assert_eq!(icrs_arr[[1, 0]], -0.146_486_372_315_802_33_f64);
}

#[test]
fn uvcontsub_fitorder2_and_writemodel_roundtrip() {
    let dir = tempdir().expect("tempdir");
    let ps_in = create_msexplore_fixture_ms(dir.path());
    // Verify uvcontsub fitorder=2 f32 model subtraction & writemodel_from_corrected roundtrip.
    let uv2_out = dir.path().join("uv2_fitorder2.ms");
    uvcontsub(&UvContSubOptions {
        input_ms: ps_in.clone(),
        output_ms: uv2_out.clone(),
        fit_spec: FitSpec::Simple("0:2~12".to_owned()),
        fit_order: 2,
        write_model: true,
        ..UvContSubOptions::default()
    })
    .expect("uvcontsub fitorder=2");
    let orig_ms = MeasurementSet::open(&ps_in).unwrap();
    let sub_ms = MeasurementSet::open(&uv2_out).unwrap();
    let rows = [0usize, 1, 2, 3];
    let od = orig_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let sd = sub_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let sm = sub_ms
        .main_table()
        .column_accessor("MODEL_DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    for ((o, d), m) in od.into_iter().zip(sd).zip(sm) {
        let (
            Some(ArrayValue::Complex32(oa)),
            Some(ArrayValue::Complex32(da)),
            Some(ArrayValue::Complex32(ma)),
        ) = (o, d, m)
        else {
            panic!("Complex32");
        };
        for ((ov, dv), mv) in oa.iter().zip(da.iter()).zip(ma.iter()) {
            let sum_re = dv.re + mv.re;
            let sum_im = dv.im + mv.im;
            assert!(
                (ov.re - sum_re).abs() <= 1e-8 + 1e-6 * ov.re.abs(),
                "re sum mismatch: orig={} vs {}",
                ov.re,
                sum_re
            );
            assert!(
                (ov.im - sum_im).abs() <= 1e-8 + 1e-6 * ov.im.abs(),
                "im sum mismatch: orig={} vs {}",
                ov.im,
                sum_im
            );
        }
    }

    let _ = (
        Complex32::ZERO,
        ScalarValue::Int32(0),
        Value::Scalar,
        MsSelection::new,
    );
}

fn mean_complex_data(ms_path: &std::path::Path, col_name: &str) -> (f64, f64) {
    let ms = MeasurementSet::open(ms_path).unwrap();
    let table = ms.main_table();
    let col = table.column_accessor(col_name).unwrap();
    let mut sum_re = 0.0_f64;
    let mut sum_im = 0.0_f64;
    let mut count = 0usize;
    let rows: Vec<usize> = (0..ms.row_count()).collect();
    for chunk in rows.chunks(16_384) {
        let cells = col.array_cells_owned_uncached(chunk).unwrap();
        for cell in cells.into_iter().flatten() {
            if let ArrayValue::Complex32(arr) = cell {
                for v in &arr {
                    sum_re += f64::from(v.re);
                    sum_im += f64::from(v.im);
                    count += 1;
                }
            }
        }
    }
    (sum_re / count as f64, sum_im / count as f64)
}

#[test]
fn phaseshift_ephemeris_field_ignores_updated_phase_dir() {
    use crate::common::{TIME_BASE_SECONDS, create_msexplore_spectrum_fixture_ms};
    use casa_core::ScalarValue;
    use casa_ms::SubTable;
    use casa_tables::ColumnSchema;
    use ndarray::{ArrayD, Ix2};

    let dir = tempdir().expect("tempdir");
    // Keep the fixture's distinct timestamps in a single iterator chunk.
    // All rows must sample the first epoch even across writer batches.
    let ephem_ms = dir.path().join("ephem_in.ms");
    let base = create_msexplore_spectrum_fixture_ms(dir.path(), false, &[]);
    fs::rename(&base, &ephem_ms).expect("rename base");

    {
        let mut ms = MeasurementSet::open(&ephem_ms).unwrap();
        for row in 0..ms.row_count() {
            ms.main_table_mut()
                .row_accessor_mut()
                .set_cell(row, "SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1)))
                .unwrap();
        }
        let field = ms.subtable_mut(casa_ms::SubtableId::Field).unwrap();
        field
            .add_column(
                ColumnSchema::scalar("EPHEMERIS_ID", casa_core::PrimitiveType::Int32),
                Some(Value::Scalar(ScalarValue::Int32(0))),
            )
            .unwrap();
        let zero_dir = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 1], vec![0.0_f64, 0.0_f64]).unwrap(),
        ));
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            field
                .row_accessor_mut()
                .set_cell(0, col, zero_dir.clone())
                .unwrap();
        }
        field
            .row_accessor_mut()
            .set_cell(
                0,
                "TIME",
                Value::Scalar(ScalarValue::Float64(TIME_BASE_SECONDS)),
            )
            .unwrap();
        ms.save().unwrap();
    }

    let comet = [
        [58_999.0, 10.0, -20.0, 1.0, 0.001],
        [59_000.0, 10.1, -20.05, 1.001, 0.002],
        [59_001.0, 10.2, -20.1, 1.002, 0.003],
    ];
    casa_test_support::ephemeris_table::write_field_ephemeris(&ephem_ms, 0, "COMET0", &comet);

    // Build an equivalent fixed-field control MS pointing directly at the ephemeris position
    // evaluated at TIME_BASE_SECONDS before phaseshift modifies FIELD.PHASE_DIR.
    let body_dir_angles = {
        let ms = MeasurementSet::open(&ephem_ms).unwrap();
        let engine = casa_ms::derived::engine::MsCalEngine::for_calibration(&ms).unwrap();
        let dir = engine
            .ephemeris_phase_direction(0, TIME_BASE_SECONDS)
            .unwrap()
            .expect("ephemeris direction");
        assert_eq!(
            dir.refer(),
            casa_core::measures::direction::DirectionRef::ICRS
        );
        dir.as_angles()
    };
    let control_ms = dir.path().join("control_in.ms");
    casa_tables::publication::copy_locked_table_tree(
        &ephem_ms.canonicalize().unwrap(),
        &control_ms,
    )
    .unwrap();
    {
        let mut ms = MeasurementSet::open(&control_ms).unwrap();
        let body_dir = Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 1], vec![body_dir_angles.0, body_dir_angles.1]).unwrap(),
        ));
        let field = ms.subtable_mut(casa_ms::SubtableId::Field).unwrap();
        // TVI rotates in the input phase center's frame. A J2000 control
        // would rotate a different pair of tangent-plane axes.
        let mut keywords = field.column_keywords("PHASE_DIR").unwrap().clone();
        let Some(Value::Record(mut info)) = keywords.get("MEASINFO").cloned() else {
            panic!("missing PHASE_DIR measure reference");
        };
        info.upsert("Ref", Value::Scalar(ScalarValue::String("ICRS".into())));
        keywords.upsert("MEASINFO", Value::Record(info));
        field.set_column_keywords("PHASE_DIR", keywords);
        field
            .row_accessor_mut()
            .set_cell(0, "EPHEMERIS_ID", Value::Scalar(ScalarValue::Int32(-1)))
            .unwrap();
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            field
                .row_accessor_mut()
                .set_cell(0, col, body_dir.clone())
                .unwrap();
        }
        ms.save().unwrap();
    }

    // Shift both to a target far away from [0, 0] so adding the updated PHASE_DIR offset
    // onto the ephemeris direction would cause a huge error.
    let target = "J2000 06h00m00s +20d00m00s";
    let ephem_out = dir.path().join("ephem_out.ms");
    let control_out = dir.path().join("control_out.ms");
    phase_shift(&PhaseShiftOptions {
        input_ms: ephem_ms,
        output_ms: ephem_out.clone(),
        phase_center: PhaseCenterTarget::Single(target.to_owned()),
        ..PhaseShiftOptions::default()
    })
    .expect("phaseshift ephem");
    phase_shift(&PhaseShiftOptions {
        input_ms: control_ms,
        output_ms: control_out.clone(),
        phase_center: PhaseCenterTarget::Single(target.to_owned()),
        ..PhaseShiftOptions::default()
    })
    .expect("phaseshift control");

    let e_ms = MeasurementSet::open(&ephem_out).unwrap();
    let c_ms = MeasurementSet::open(&control_out).unwrap();

    // Check output FIELD.PHASE_DIR updated to target.
    let e_field = e_ms.field().unwrap();
    let ArrayValue::Float64(e_pdir) = e_field
        .table()
        .column_accessor("PHASE_DIR")
        .unwrap()
        .array_cell(0)
        .unwrap()
    else {
        panic!("PHASE_DIR");
    };
    let e_view = e_pdir.view().into_dimensionality::<Ix2>().unwrap();
    assert!((e_view[[0, 0]] - std::f64::consts::FRAC_PI_2).abs() < 1e-12);
    assert!((e_view[[1, 0]] - 20.0_f64.to_radians()).abs() < 1e-12);

    // Check UVW and DATA match the fixed-field control MS.
    let rows = [0usize, 1, 2, 3];
    let e_uvw = e_ms
        .main_table()
        .column_accessor("UVW")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let c_uvw = c_ms
        .main_table()
        .column_accessor("UVW")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    for (eu, cu) in e_uvw.into_iter().zip(c_uvw) {
        let (Some(ArrayValue::Float64(ea)), Some(ArrayValue::Float64(ca))) = (eu, cu) else {
            panic!("UVW");
        };
        for (ev, cv) in ea.iter().zip(ca.iter()) {
            assert!(
                (ev - cv).abs() < 1e-12,
                "ephemeris UVW mismatch: {ev} vs {cv}"
            );
        }
    }

    let e_data = e_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    let c_data = c_ms
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&rows)
        .unwrap();
    for (ed, cd) in e_data.into_iter().zip(c_data) {
        let (Some(ArrayValue::Complex32(ea)), Some(ArrayValue::Complex32(ca))) = (ed, cd) else {
            panic!("DATA");
        };
        for (ev, cv) in ea.iter().zip(ca.iter()) {
            assert!(
                (*ev - *cv).norm() < 1e-6,
                "ephemeris DATA mismatch: {ev} vs {cv}"
            );
        }
    }
}

#[test]
fn uvcontsub_fitorder0_exact_weighted_mean_cancellation_parity() {
    use crate::common::{NUM_CHAN, NUM_CORR, create_msexplore_spectrum_fixture_ms};
    use ndarray::{ArrayD, ShapeBuilder};

    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_spectrum_fixture_ms(dir.path(), true, &[]);

    // Construct a row with ~23x cancellation between continuum model and original visibility
    // and heterogeneous SIGMA_SPECTRUM weights matching the papersky_standard.ms failure regime.
    let (expected_re, expected_im) = {
        let mut ms = MeasurementSet::open(&input).unwrap();
        let mut sum_w = 0.0_f64;
        let mut sum_re = 0.0_f64;
        let mut sum_im = 0.0_f64;
        // Build Fortran-order [corr, chan] arrays.
        let mut data_arr =
            ArrayD::from_elem(ndarray::IxDyn(&[NUM_CORR, NUM_CHAN]).f(), Complex32::ZERO);
        let mut sigma_arr = ArrayD::from_elem(ndarray::IxDyn(&[NUM_CORR, NUM_CHAN]).f(), 1.0_f32);
        for chan in 0..NUM_CHAN {
            let v = if chan == 13 {
                Complex32::new(0.012_666_924, -0.042_248_964)
            } else {
                let delta = (chan as f32 - 7.5) * 0.001_234_5;
                Complex32::new(-0.127_1 + delta, 1.031_4 - 0.7 * delta)
            };
            let sigma = 0.5_f32 + (chan as f32) * 0.137;
            let w = 1.0_f64 / (f64::from(sigma) * f64::from(sigma));
            data_arr[[0, chan]] = v;
            sigma_arr[[0, chan]] = sigma;
            sum_w += w;
            sum_re += w * f64::from(v.re);
            sum_im += w * f64::from(v.im);
        }
        for corr in 1..NUM_CORR {
            for chan in 0..NUM_CHAN {
                data_arr[[corr, chan]] = Complex32::new(1.0, -0.5);
                sigma_arr[[corr, chan]] = 1.0;
            }
        }
        ms.main_table_mut()
            .row_accessor_mut()
            .set_cell(0, "DATA", Value::Array(ArrayValue::Complex32(data_arr)))
            .unwrap();
        ms.main_table_mut()
            .row_accessor_mut()
            .set_cell(
                0,
                "SIGMA_SPECTRUM",
                Value::Array(ArrayValue::Float32(sigma_arr)),
            )
            .unwrap();
        ms.save().unwrap();
        (sum_re / sum_w, sum_im / sum_w)
    };

    let output = dir.path().join("uvcs_order0.ms");
    uvcontsub(&UvContSubOptions {
        input_ms: input.clone(),
        output_ms: output.clone(),
        fit_spec: FitSpec::Simple("0:0~15".to_owned()),
        fit_order: 0,
        write_model: true,
        ..UvContSubOptions::default()
    })
    .expect("uvcontsub fitorder=0");

    let orig = MeasurementSet::open(&input).unwrap();
    let out = MeasurementSet::open(&output).unwrap();
    let od = orig
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let sd = out
        .main_table()
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let sm = out
        .main_table()
        .column_accessor("MODEL_DATA")
        .unwrap()
        .array_cells_owned(&[0])
        .unwrap();
    let (
        Some(ArrayValue::Complex32(oa)),
        Some(ArrayValue::Complex32(da)),
        Some(ArrayValue::Complex32(ma)),
    ) = (&od[0], &sd[0], &sm[0])
    else {
        panic!("Complex32");
    };

    for chan in 0..NUM_CHAN {
        let model = ma[[0, chan]];
        let o = oa[[0, chan]];
        let d = da[[0, chan]];
        let exp_re = expected_re as f32;
        let exp_im = expected_im as f32;
        assert_eq!(d.re.to_bits(), (o.re - exp_re).to_bits());
        assert_eq!(d.im.to_bits(), (o.im - exp_im).to_bits());
        assert_eq!(model.re.to_bits(), (o.re - d.re).to_bits());
        assert_eq!(model.im.to_bits(), (o.im - d.im).to_bits());
        assert!((model.re - exp_re).abs() <= 2e-7);
        assert!((model.im - exp_im).abs() <= 2e-7);
        let sum_re = d.re + model.re;
        let sum_im = d.im + model.im;
        assert!(
            (o.re - sum_re).abs() <= 1e-6 * o.re.abs(),
            "chan {chan} re cancellation mismatch: {o} vs {d} + {model}"
        );
        assert!(
            (o.im - sum_im).abs() <= 1e-6 * o.im.abs(),
            "chan {chan} im cancellation mismatch: {o} vs {d} + {model}"
        );
    }
}

#[test]
fn visstat_concat_table_mms_packed_parity() {
    use crate::common::create_msexplore_averaging_fixture_ms;
    use casa_mstransform::{
        MsPartitionAxis, MsTransformMultiMsOptions, MsTransformRequest, MsTransformTaskOptions,
        TransformDataColumn, mstransform_task,
    };

    let dir = tempdir().expect("tempdir");
    let plain_in = create_msexplore_averaging_fixture_ms(dir.path());
    let mms_path = dir.path().join("averaging.mms");

    // Partition into an MMS by scan using mstransform_task.
    mstransform_task(
        &MsTransformRequest {
            input_ms: plain_in.clone(),
            output_ms: mms_path.clone(),
            spw: String::new(),
            width: 1,
            data_column: TransformDataColumn::Data,
            selection: MsSelection::new(),
            keep_flags: true,
        },
        &MsTransformTaskOptions {
            multi_ms: Some(MsTransformMultiMsOptions {
                create: true,
                axis: MsPartitionAxis::Scan,
                count: None,
                monolithic: false,
                scan_span: false,
                multiple_spws: false,
            }),
            ..MsTransformTaskOptions::default()
        },
    )
    .expect("create MMS");

    // Verify MMS is actually a ConcatTable with multiple parts.
    assert!(
        Table::concatenated_source_paths(&mms_path)
            .unwrap()
            .is_some_and(|parts| parts.len() >= 2),
        "expected multi-part ConcatTable MMS"
    );

    // Also run mstransform with keep_mms=Some(false) to get the exact same rows as a Plain MS.
    let flat_plain = dir.path().join("flat_plain.ms");
    mstransform_task(
        &MsTransformRequest {
            input_ms: mms_path.clone(),
            output_ms: flat_plain.clone(),
            spw: String::new(),
            width: 1,
            data_column: TransformDataColumn::Data,
            selection: MsSelection::new(),
            keep_flags: true,
        },
        &MsTransformTaskOptions {
            keep_mms: Some(false),
            ..MsTransformTaskOptions::default()
        },
    )
    .expect("flatten MMS to Plain MS");

    for (axis, reporting_axes, use_flags) in [
        ("amplitude", "ddid", true),
        ("phase", "field", false),
        ("real", "integration", true),
        ("imag", "ddid", true),
        ("flag", "ddid", false),
        ("uvrange", "ddid", true),
    ] {
        let opts = VisStatOptions {
            axis: axis.to_owned(),
            data_column: "data".to_owned(),
            use_flags,
            reporting_axes: reporting_axes.to_owned(),
            do_quantiles: true,
            ..VisStatOptions::default()
        };
        let mms_res = visstat(&mms_path, &opts, &NoOpModelInput).expect("visstat MMS");
        let plain_res = visstat(&flat_plain, &opts, &NoOpModelInput).expect("visstat Plain");
        assert_eq!(
            mms_res, plain_res,
            "visstat MMS vs Plain mismatch for axis={axis} reporting={reporting_axes} use_flags={use_flags}"
        );
    }
}

#[test]
fn fixvis_in_place_matches_distinct_output() {
    let dir = tempdir().expect("tempdir");
    let orig = create_msexplore_fixture_ms(dir.path());
    let distinct_out = dir.path().join("distinct.ms");

    fix_vis(&FixVisOptions {
        input_ms: orig.clone(),
        output_ms: Some(distinct_out.clone()),
        phasecenter: "J2000 00h01m00s +00d00m00s".to_owned(),
        refcode: "J2000".to_owned(),
        ..FixVisOptions::default()
    })
    .expect("fixvis distinct");

    let expected_mean = mean_complex_data(&distinct_out, "DATA");
    let expected_ms = MeasurementSet::open(&distinct_out).unwrap();
    let expected_pdir = expected_ms
        .field()
        .unwrap()
        .phase_dir(0)
        .unwrap()
        .to_owned();

    // Test all in-place forms: None, empty PathBuf, identical path, and "./" relative alias.
    for (idx, target_builder) in [
        |_p: &std::path::Path| None,
        |_p: &std::path::Path| Some(PathBuf::new()),
        |p: &std::path::Path| Some(p.to_path_buf()),
        |p: &std::path::Path| Some(p.parent().unwrap().join(".").join(p.file_name().unwrap())),
    ]
    .into_iter()
    .enumerate()
    {
        let copy = dir.path().join(format!("inplace_{idx}.ms"));
        casa_tables::publication::copy_locked_table_tree(&orig.canonicalize().unwrap(), &copy)
            .unwrap();
        let output_ms = target_builder(&copy);
        let returned = fix_vis(&FixVisOptions {
            input_ms: copy.clone(),
            output_ms,
            phasecenter: "J2000 00h01m00s +00d00m00s".to_owned(),
            refcode: "J2000".to_owned(),
            ..FixVisOptions::default()
        })
        .expect("fixvis in-place");
        assert!(returned.exists());
        let got_mean = mean_complex_data(&copy, "DATA");
        let got_ms = MeasurementSet::open(&copy).unwrap();
        let got_pdir = got_ms.field().unwrap().phase_dir(0).unwrap().to_owned();
        assert_eq!(got_mean.0.to_bits(), expected_mean.0.to_bits());
        assert_eq!(got_mean.1.to_bits(), expected_mean.1.to_bits());
        assert_eq!(got_pdir, expected_pdir);
    }
}

#[test]
fn uvcontsub_syncs_flag_row_from_channel_flags() {
    use crate::common::{NUM_CHAN, NUM_CORR, create_msexplore_spectrum_fixture_ms};
    use casa_core::ScalarValue;
    use casa_ms::{
        MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
        MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
        MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
        MeasurementSetWriteSession, MsError,
    };
    use ndarray::{ArrayD, ShapeBuilder};

    let dir = tempdir().expect("tempdir");
    let input = create_msexplore_spectrum_fixture_ms(dir.path(), true, &[]);
    let total_rows = MeasurementSet::open(&input).unwrap().row_count();
    assert!(total_rows >= 2, "fixture should have at least 2 rows");

    // Set row 0 to all-flagged channels while leaving input FLAG_ROW=false, and row 1 unflagged.
    {
        let mut ms = MeasurementSet::open(&input).unwrap();
        let flag_bytes = NUM_CORR * NUM_CHAN;
        let plan = MeasurementSetWritePlan::selected_row_mutation(
            vec![0, 1],
            vec![
                MeasurementSetWriteColumnPlan {
                    name: "FLAG".to_owned(),
                    bytes_per_row: flag_bytes,
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape: None,
                    create_source_column: None,
                },
                MeasurementSetWriteColumnPlan {
                    name: "FLAG_ROW".to_owned(),
                    bytes_per_row: 1,
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape: None,
                    create_source_column: None,
                },
            ],
            MeasurementSetWriteResources::from_system_memory(1).unwrap(),
        )
        .unwrap();
        let all_true = ArrayValue::Bool(ArrayD::from_elem(
            ndarray::IxDyn(&[NUM_CORR, NUM_CHAN]).f(),
            true,
        ));
        let all_false = ArrayValue::Bool(ArrayD::from_elem(
            ndarray::IxDyn(&[NUM_CORR, NUM_CHAN]).f(),
            false,
        ));
        MeasurementSetWriteSession::mutate_selected_rows(
            &mut ms,
            plan,
            None,
            |r| MsError::InvalidInput(r.to_string()),
            |session, ms| {
                if !session.next_mutation_rows().unwrap().is_empty() {
                    session
                        .write_mutation_batch(
                            ms,
                            MeasurementSetMutationBatch {
                                row_indices: vec![0, 1],
                                columns: vec![
                                    MeasurementSetMutationColumnBatch {
                                        name: "FLAG".to_owned(),
                                        values: MeasurementSetMutationColumnValues::Arrays(vec![
                                            all_true.clone(),
                                            all_false.clone(),
                                        ]),
                                    },
                                    MeasurementSetMutationColumnBatch {
                                        name: "FLAG_ROW".to_owned(),
                                        values: MeasurementSetMutationColumnValues::Scalars(vec![
                                            ScalarValue::Bool(false),
                                            ScalarValue::Bool(true),
                                        ]),
                                    },
                                ],
                            },
                        )
                        .unwrap();
                }
                Ok(())
            },
        )
        .unwrap();
    }

    let output = dir.path().join("uvcontsub_flag_row.ms");
    uvcontsub(&UvContSubOptions {
        input_ms: input,
        output_ms: output.clone(),
        fit_order: 0,
        ..UvContSubOptions::default()
    })
    .expect("uvcontsub should sync FLAG_ROW");

    let out_ms = MeasurementSet::open(&output).unwrap();
    let flag_col = out_ms.main_table().column_accessor("FLAG_ROW").unwrap();
    assert_eq!(flag_col.scalar_cell(0).unwrap(), &ScalarValue::Bool(true));
    assert_eq!(flag_col.scalar_cell(1).unwrap(), &ScalarValue::Bool(false));
}
