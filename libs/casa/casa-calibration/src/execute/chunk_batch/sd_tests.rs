// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit parity tests for `PackedStep::Sky` and `PackedStep::Tsys`.

use std::collections::BTreeMap;

use super::*;
use crate::plan::{ApplyCalibrationTableSpec, ApplySpwMapping};

fn make_sd_row(row_index: usize, time_seconds: f64, a1: i32, a2: i32) -> ApplyRowPlan {
    ApplyRowPlan {
        row_index,
        field_id: 0,
        observation_id: 0,
        calibration_observation_id: 0,
        scan_number: 1,
        data_desc_id: 0,
        data_spw_id: 0,
        polarization_id: 0,
        antenna1: a1,
        antenna2: a2,
        feed1: 0,
        feed2: 0,
        time_seconds,
        interval_seconds: 1.0,
    }
}

fn make_sd_table(
    solutions: HashMap<(i32, i32, i32), Vec<CalibrationSolution>>,
    family: TimeParameterFamily,
) -> LoadedCalibrationTable {
    LoadedCalibrationTable {
        path: PathBuf::from("sd.cal"),
        baseline: false,
        callibrary: None,
        time_plans: HashMap::new(),
        missing_grids: HashMap::new(),
        time_parameter_family: Some(family),
        phase_delay: false,
        interp: ApplyInterpolationMode::Nearest,
        supports_calwt: true,
        engine: None,
        antpos_tropo: None,
        ionosphere: None,
        sky_exposures: None,
        spline: None,
        solutions,
    }
}

fn build_sky_tsys_fixture(n_chan: usize, rows: Vec<ApplyRowPlan>) -> (ApplyPlan, ApplyChain) {
    let freqs: Vec<f64> = (0..n_chan).map(|c| 1.15e11 + c as f64 * 1.0e6).collect();
    let spw = crate::plan::SpectralWindowPlan {
        spw_id: 0,
        num_chan: n_chan as i32,
        ref_frequency_hz: freqs[0],
        channel_frequencies_hz: freqs,
    };
    let make_tp = |name: &str, subtype: &str| {
        let mut summary = crate::execute::tests::empty_cal_summary(PathBuf::from(name));
        summary.table_subtype = subtype.to_string();
        ApplyCalibrationTablePlan {
            spec: ApplyCalibrationTableSpec::new(&summary.path),
            applicable_row_indices: None,
            unavailable_row_indices: Vec::new(),
            applicable_selected_row_count: rows.len(),
            summary,
            resolved_gainfields: Vec::new(),
            resolved_nearest_gainfields: Vec::new(),
            spw_mapping: vec![ApplySpwMapping {
                data_spw_id: 0,
                calibration_spw_id: 0,
            }],
            calibration_spectral_windows: vec![spw.clone()],
            interp: ApplyInterpolationMode::Nearest,
            calwt: true,
        }
    };
    let sky_grid = |base: f32| {
        let mut vals = Vec::with_capacity(2 * n_chan);
        let mut flags = Vec::with_capacity(2 * n_chan);
        for ch in 0..n_chan {
            for r in 0..2 {
                let (v, fl) = match (ch, r) {
                    (1, 0) => (0.0, false),       // zero OFF
                    (2, 1) => (f32::NAN, false),  // NaN OFF
                    (3, 0) => (base + 2.0, true), // flagged valid OFF
                    _ => (base + 0.5 * r as f32 + 0.1 * ch as f32, false),
                };
                vals.push(Complex32::new(v, 0.0));
                flags.push(fl);
            }
        }
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 2,
            channel_count: n_chan,
            values: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), vals).unwrap(),
            flags: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), flags).unwrap(),
        }))
    };
    let tsys_grid = |base: f32| {
        let mut vals = Vec::with_capacity(2 * n_chan);
        let mut flags = Vec::with_capacity(2 * n_chan);
        for ch in 0..n_chan {
            for r in 0..2 {
                let (v, fl) = match (ch, r) {
                    (4, 0) => (0.0, false),        // non-positive Tsys
                    (5, 1) => (-12.0, false),      // negative Tsys
                    (6, 0) => (f32::NAN, false),   // NaN Tsys
                    (7, 1) => (base + 15.0, true), // flagged Tsys
                    _ => (base + 10.0 * r as f32 + ch as f32, false),
                };
                vals.push(Complex32::new(v, 0.0));
                flags.push(fl);
            }
        }
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 2,
            channel_count: n_chan,
            values: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), vals).unwrap(),
            flags: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), flags).unwrap(),
        }))
    };
    let mut sky_table = make_sd_table(
        HashMap::from([
            (
                (-1, 0, 0),
                vec![CalibrationSolution {
                    time_seconds: 0.0,
                    grid: sky_grid(10.0),
                }],
            ),
            (
                (-1, 0, 1),
                vec![CalibrationSolution {
                    time_seconds: 0.0,
                    grid: sky_grid(14.0),
                }],
            ),
        ]),
        TimeParameterFamily::Sky,
    );
    sky_table.sky_exposures = Some(sky::SkyExposures::for_test(
        vec![1.0; rows.len().max(8)],
        vec![
            ((0, 0, 0), vec![(0.0, 4.0), (10.0, 8.0)]),
            ((0, 0, 1), vec![(0.0, 6.0)]),
        ],
    ));
    let tsys_table = make_sd_table(
        HashMap::from([
            (
                (-1, 0, 0),
                vec![CalibrationSolution {
                    time_seconds: 0.0,
                    grid: tsys_grid(120.0),
                }],
            ),
            (
                (-1, 0, 1),
                vec![CalibrationSolution {
                    time_seconds: 0.0,
                    grid: tsys_grid(150.0),
                }],
            ),
        ]),
        TimeParameterFamily::Tsys,
    );
    let chain = ApplyChain {
        tables: vec![sky_table, tsys_table],
        steps: vec![ApplyStep::Table(0), ApplyStep::Table(1)],
        parang: None,
        additive: None,
        legacy_corruption: false,
        legacy_scans: Default::default(),
        single_dish_solve: false,
        data_spw_indices: HashMap::from([(0, 0)]),
        table_spw_maps: vec![HashMap::from([(0, (0, 0))]); 2],
        table_nearest_gainfields: vec![HashMap::new(); 2],
    };
    let calibration_tables = vec![
        make_tp("sky.cal", "SDSKY_PS"),
        make_tp("tsys.cal", "B TSYS"),
    ];
    let plan = ApplyPlan {
        measurement_set_path: None,
        apply_mode: ApplyMode::CalFlag,
        requires_corrected_data_column: true,
        selected_row_count: rows.len(),
        selected_rows: rows,
        parang: false,
        selected_field_ids: vec![0],
        selected_data_desc_ids: vec![0],
        selected_data_spw_ids: vec![0],
        channel_selections: BTreeMap::new(),
        measurement_set_spectral_windows: vec![spw],
        calibration_tables,
    };
    (plan, chain)
}

#[allow(clippy::too_many_arguments)]
fn assert_sky_tsys_row_parity(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    n_chan: usize,
    mode: ApplyMode,
    has_ws: bool,
    has_sigma_ws: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    step_meta: &[TableStepMeta],
    ref_cache: &mut RowGeometryCache,
    fast_cache: &mut RowGeometryCache,
    scratch: &mut RowScratch,
    chunk: &mut ChunkContext,
) {
    let n_corr = corr_types.len();
    chunk.prepare_row(row, plan, chain, step_meta);
    let calwt_mode = if has_ws {
        packed::PackedCalwtMode::WithSpectrumSlice
    } else {
        packed::PackedCalwtMode::ScalarOnly
    };
    assert!(
        packed::prepare_packed_steps::<false>(
            row,
            corr_types,
            mode.writes_flags(),
            calwt_mode,
            plan,
            chain,
            step_meta,
            fast_cache,
            scratch,
            chunk,
        )
        .unwrap(),
        "expected packed path for corr_types={corr_types:?} mode={mode:?} has_ws={has_ws}"
    );
    let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
        .map(|i| Complex32::new(25.0 + i as f32 * 0.75, 0.0))
        .collect();
    let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 19 == 0).collect();
    let weight_vec: Vec<f32> = (0..n_corr).map(|c| 1.5 + c as f32).collect();
    let ws_vec: Vec<f32> = if has_sigma_ws {
        (0..n_corr * n_chan)
            .map(|i| 0.4 + (i % 9) as f32 * 0.25)
            .collect()
    } else {
        vec![0.0; n_corr * n_chan]
    };
    let data_arr = ArrayValue::Complex32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), data_vec.clone()).unwrap(),
    );
    let flag_arr = ArrayValue::Bool(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), flags_vec.clone()).unwrap(),
    );
    let w_arr = ArrayValue::Float32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr]).f(), weight_vec.clone()).unwrap(),
    );
    let ws_arr = has_sigma_ws.then(|| {
        ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), ws_vec.clone()).unwrap(),
        )
    });
    let ref_res = apply_row_all_channels(
        row,
        ExecutionRowInputs {
            correlation_types: corr_types,
            data: &data_arr,
            original_flags: Some(&flag_arr),
            original_weight: Some(&w_arr),
            original_weight_spectrum: ws_arr.as_ref(),
            has_weight_spectrum: has_ws,
            preserved_corrected_data: None,
            preserved_weight_spectrum: None,
            channel_grid: None,
            forward_model: false,
            skip_unavailable_terms: false,
            trial: false,
            parang_calwt: false,
            weight_factors_only: false,
        },
        plan,
        chain,
        Some(ref_cache),
        None,
        None,
    )
    .unwrap();

    let mut fast_data = data_vec;
    let mut fast_flags = mode.writes_flags().then_some(flags_vec.clone());
    let mut fast_w = weight_vec;
    let mut fast_ws = has_ws.then_some(ws_vec);
    let (nf, full) = apply_packed_row_in_place(
        row,
        corr_types,
        &mut fast_data,
        fast_flags.as_deref_mut(),
        Some(&mut fast_w),
        fast_ws.as_deref_mut(),
        has_ws,
        has_sigma_ws,
        plan,
        chain,
        step_meta,
        fast_cache,
        scratch,
        chunk,
    )
    .unwrap();

    let ArrayValue::Complex32(ref_data) = ref_res.corrected_data else {
        unreachable!()
    };
    for (a, b) in fast_data
        .iter()
        .zip(ref_data.as_slice_memory_order().unwrap())
    {
        assert!(
            (*a - *b).norm() <= 1e-6 * b.norm().max(1.0),
            "data mismatch corr={corr_types:?} mode={mode:?} has_ws={has_ws}: {a:?} vs {b:?}"
        );
    }
    assert_eq!(nf, ref_res.newly_flagged_samples);
    assert_eq!(full, ref_res.row_became_fully_flagged);
    if let Some(ArrayValue::Bool(ref_flags)) = ref_res.updated_flags {
        assert_eq!(
            fast_flags.as_deref().unwrap(),
            ref_flags.as_slice_memory_order().unwrap()
        );
    } else if mode.writes_flags() {
        assert_eq!(fast_flags.as_deref().unwrap(), flags_vec.as_slice());
    }
    let ArrayValue::Float32(ref_w) = ref_res.updated_weight.unwrap() else {
        unreachable!()
    };
    for (&a, &b) in fast_w.iter().zip(ref_w.as_slice_memory_order().unwrap()) {
        assert!(
            (a - b).abs() <= 1e-6 * b.abs().max(1.0),
            "WEIGHT mismatch corr={corr_types:?} has_ws={has_ws}: {a} vs {b}"
        );
    }
    if has_ws {
        let ArrayValue::Float32(ref_ws) = ref_res.updated_weight_spectrum.unwrap() else {
            unreachable!()
        };
        for (&a, &b) in fast_ws
            .as_deref()
            .unwrap()
            .iter()
            .zip(ref_ws.as_slice_memory_order().unwrap())
        {
            assert!(
                (a - b).abs() <= 1e-6 * b.abs().max(1.0),
                "WEIGHT_SPECTRUM mismatch corr={corr_types:?} has_sigma_ws={has_sigma_ws}: {a} vs {b}"
            );
        }
    }
}

#[test]
fn packed_sky_and_tsys_match_reference_row_apply_parity() {
    let n_chan = 16;
    let rows = vec![
        make_sd_row(0, 0.0, 0, 0),
        make_sd_row(1, 5.0, 0, 0),
        make_sd_row(2, 5.0, 1, 1),
        make_sd_row(3, 5.0, 0, 2),
        make_sd_row(4, 5.0, 2, 2),
    ];
    let (base_plan, chain) = build_sky_tsys_fixture(n_chan, rows.clone());
    for corr_types in [
        &[9_i32, 12][..],
        &[9_i32][..],
        &[12_i32][..],
        &[9_i32, 10, 11, 12][..],
    ] {
        let case_rows = if corr_types.len() == 4 {
            vec![make_sd_row(0, 0.0, 0, 1)]
        } else {
            rows.clone()
        };
        for mode in [ApplyMode::CalFlag, ApplyMode::CalOnly] {
            for (has_ws, has_sigma_ws) in [(false, false), (true, false), (true, true)] {
                let mut plan = base_plan.clone();
                plan.apply_mode = mode;
                plan.selected_rows = case_rows.clone();
                plan.selected_row_count = case_rows.len();
                let step_meta = build_step_meta(&plan, &chain, false, false);
                let mut ref_cache = RowGeometryCache::default();
                let mut fast_cache = RowGeometryCache::default();
                let mut scratch = RowScratch::default();
                let mut chunk = ChunkContext::new(chain.tables.len());
                for row in &case_rows {
                    assert_sky_tsys_row_parity(
                        row,
                        corr_types,
                        n_chan,
                        mode,
                        has_ws,
                        has_sigma_ws,
                        &plan,
                        &chain,
                        &step_meta,
                        &mut ref_cache,
                        &mut fast_cache,
                        &mut scratch,
                        &mut chunk,
                    );
                }
                if !has_ws && corr_types.len() <= 2 {
                    assert!(
                        chunk.tables[1].tsys_recent.contains_key(&(0, 0)),
                        "expected cached tsys_inv_mean for antenna 0"
                    );
                }
            }
        }
    }
}

#[test]
fn packed_sky_tsys_prior_api_handles_calwt_fallback_and_forward_mode() {
    let n_chan = 12;
    let corr_types = [9_i32, 12];
    let n_corr = corr_types.len();
    let row = make_sd_row(0, 0.0, 0, 0);
    let (plan, chain) = build_sky_tsys_fixture(n_chan, vec![row.clone()]);
    let step_meta = build_step_meta(&plan, &chain, false, false);
    let mut cache = RowGeometryCache::default();
    let mut scratch = RowScratch::default();
    let mut chunk = ChunkContext::new(chain.tables.len());
    let mut data = vec![Complex32::new(20.0, 0.0); n_corr * n_chan];
    let mut flags = vec![false; n_corr * n_chan];

    assert!(
        packed::apply_packed_row_for_prior::<false>(
            &row,
            &corr_types,
            &mut data,
            Some(&mut flags),
            true,
            &plan,
            &chain,
            &step_meta,
            &mut cache,
            &mut scratch,
            &mut chunk,
        )
        .unwrap()
        .is_none()
    );

    for forward in [false, true] {
        let mut ref_cache = RowGeometryCache::default();
        let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
            .map(|i| Complex32::new(18.0 + i as f32 * 0.5, 0.0))
            .collect();
        let flags_vec = vec![false; n_corr * n_chan];
        let data_arr = ArrayValue::Complex32(
            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), data_vec.clone()).unwrap(),
        );
        let flag_arr = ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), flags_vec.clone()).unwrap(),
        );
        let mut p = plan.clone();
        for tp in &mut p.calibration_tables {
            tp.calwt = false;
        }
        let meta = build_step_meta(&p, &chain, false, forward);
        let ref_res = apply_row_all_channels(
            &row,
            ExecutionRowInputs {
                correlation_types: &corr_types,
                data: &data_arr,
                original_flags: Some(&flag_arr),
                original_weight: None,
                original_weight_spectrum: None,
                has_weight_spectrum: false,
                preserved_corrected_data: None,
                preserved_weight_spectrum: None,
                channel_grid: None,
                forward_model: forward,
                skip_unavailable_terms: false,
                trial: false,
                parang_calwt: false,
                weight_factors_only: false,
            },
            &p,
            &chain,
            Some(&mut ref_cache),
            None,
            None,
        )
        .unwrap();
        let mut fast_data = data_vec;
        let mut fast_flags = flags_vec.clone();
        let outcome = if forward {
            packed::apply_packed_row_for_prior::<true>(
                &row,
                &corr_types,
                &mut fast_data,
                Some(&mut fast_flags),
                false,
                &p,
                &chain,
                &meta,
                &mut cache,
                &mut scratch,
                &mut chunk,
            )
        } else {
            packed::apply_packed_row_for_prior::<false>(
                &row,
                &corr_types,
                &mut fast_data,
                Some(&mut fast_flags),
                false,
                &p,
                &chain,
                &meta,
                &mut cache,
                &mut scratch,
                &mut chunk,
            )
        }
        .unwrap()
        .expect("calwt=false prior must take packed path");
        assert!(outcome.1.is_none());
        assert_eq!(outcome.0, ref_res.newly_flagged_samples);
        let ArrayValue::Complex32(ref_data) = ref_res.corrected_data else {
            unreachable!()
        };
        for (a, b) in fast_data
            .iter()
            .zip(ref_data.as_slice_memory_order().unwrap())
        {
            assert!(
                (*a - *b).norm() <= 1e-6 * b.norm().max(1.0),
                "prior forward={forward} data mismatch: {a:?} vs {b:?}"
            );
        }
        if let Some(ArrayValue::Bool(ref_flags)) = ref_res.updated_flags {
            assert_eq!(fast_flags, ref_flags.as_slice_memory_order().unwrap());
        } else {
            assert_eq!(fast_flags, flags_vec);
        }
    }
}
