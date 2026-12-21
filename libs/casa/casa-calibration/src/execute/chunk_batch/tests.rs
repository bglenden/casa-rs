// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::plan::{ApplyCalibrationTableSpec, ApplySpwMapping};
use std::collections::BTreeMap;

fn make_row(
    row_index: usize,
    time_seconds: f64,
    spw: i32,
    field: i32,
    a1: i32,
    a2: i32,
) -> ApplyRowPlan {
    ApplyRowPlan {
        row_index,
        field_id: field,
        observation_id: 0,
        calibration_observation_id: 0,
        scan_number: 1,
        data_desc_id: spw,
        data_spw_id: spw,
        polarization_id: 0,
        antenna1: a1,
        antenna2: a2,
        feed1: 0,
        feed2: 0,
        time_seconds,
        interval_seconds: 1.0,
    }
}

fn make_gain_grid(n_rec: usize, n_chan: usize, base: f32, flag_last: bool) -> Arc<CalibrationGrid> {
    let mut values = Vec::with_capacity(n_rec * n_chan);
    let mut flags = Vec::with_capacity(n_rec * n_chan);
    for ch in 0..n_chan {
        for r in 0..n_rec {
            values.push(Complex32::new(
                base + 0.1 * r as f32 + 0.01 * ch as f32,
                0.05 * (ch as f32 - r as f32),
            ));
            flags.push(flag_last && ch + 1 == n_chan && r == 1);
        }
    }
    Arc::new(CalibrationGrid::Complex(GainGrid {
        receptor_count: n_rec,
        channel_count: n_chan,
        values: ArrayD::from_shape_vec(IxDyn(&[n_rec, n_chan]).f(), values).unwrap(),
        flags: ArrayD::from_shape_vec(IxDyn(&[n_rec, n_chan]).f(), flags).unwrap(),
    }))
}

fn make_table(
    solutions: HashMap<(i32, i32, i32), Vec<CalibrationSolution>>,
) -> LoadedCalibrationTable {
    LoadedCalibrationTable {
        path: PathBuf::from("test.cal"),
        baseline: false,
        callibrary: None,
        time_plans: HashMap::new(),
        missing_grids: HashMap::new(),
        time_parameter_family: None,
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

#[test]
fn build_balanced_chunk_ranges_preserves_timestamps_and_splits_large_runs() {
    // 12 timestamps of 341 rows each on 4 threads -> 12 intact chunks.
    let rows: Vec<_> = (0..12)
        .flat_map(|t| (0..341).map(move |b| make_row(t * 341 + b, t as f64, 0, 0, 0, 1)))
        .collect();
    let ranges = build_balanced_chunk_ranges(&rows, 4);
    assert_eq!(ranges.len(), 12);
    assert!(ranges.iter().all(|r| r.len() == 341));

    // 1 giant timestamp of 4096 rows on 4 threads -> 32 balanced chunks of 128 rows.
    let giant: Vec<_> = (0..4096).map(|i| make_row(i, 10.0, 0, 0, 0, 1)).collect();
    let ranges = build_balanced_chunk_ranges(&giant, 4);
    assert_eq!(ranges.len(), 32);
    assert!(ranges.iter().all(|r| r.len() == 128));

    // 100 short timestamps of 40 rows -> coalesced without splitting any timestamp.
    let short: Vec<_> = (0..100)
        .flat_map(|t| (0..40).map(move |b| make_row(t * 40 + b, t as f64, 0, 0, 0, 1)))
        .collect();
    let ranges = build_balanced_chunk_ranges(&short, 4);
    assert!(ranges.len() >= 10 && ranges.len() <= 14);
    for range in &ranges {
        assert_eq!(range.len() % 40, 0);
    }
    assert_eq!(ranges.last().unwrap().end, short.len());
}

#[test]
fn packed_row_in_place_matches_reference_row_apply_parity() {
    let n_corr = 4;
    let n_chan = 16;
    let corr_types = [5, 6, 7, 8];
    let freqs: Vec<f64> = (0..n_chan).map(|c| 1.0e9 + c as f64 * 1.0e6).collect();
    let spw = crate::plan::SpectralWindowPlan {
        spw_id: 0,
        num_chan: n_chan as i32,
        ref_frequency_hz: 1.0e9,
        channel_frequencies_hz: freqs,
    };
    let mut b_summary = crate::execute::tests::empty_cal_summary(PathBuf::from("b.cal"));
    b_summary.table_subtype = "B Jones".to_string();
    let mut g_summary = crate::execute::tests::empty_cal_summary(PathBuf::from("g.cal"));
    g_summary.table_subtype = "G Jones".to_string();
    let mut k_summary = crate::execute::tests::empty_cal_summary(PathBuf::from("k.cal"));
    k_summary.table_subtype = "K Jones".to_string();

    let make_tp =
        |summary: crate::model::CalibrationTableSummary, calwt: bool| ApplyCalibrationTablePlan {
            spec: ApplyCalibrationTableSpec::new(&summary.path),
            applicable_row_indices: None,
            unavailable_row_indices: Vec::new(),
            applicable_selected_row_count: 4,
            summary,
            resolved_gainfields: Vec::new(),
            resolved_nearest_gainfields: Vec::new(),
            spw_mapping: vec![ApplySpwMapping {
                data_spw_id: 0,
                calibration_spw_id: 0,
            }],
            calibration_spectral_windows: vec![spw.clone()],
            interp: ApplyInterpolationMode::Nearest,
            calwt,
        };

    let b_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 1.2, true),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 1.5, false),
            }],
        ),
        (
            (-1, 0, 2),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 1.8, false),
            }],
        ),
    ]);
    let g_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, 1, 2.0, false),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, 1, 2.5, false),
            }],
        ),
    ]);
    let delay = |ns: f32| {
        Arc::new(CalibrationGrid::Delay(DelayGrid {
            receptor_count: 2,
            channel_count: 1,
            values_ns: ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), vec![ns, -ns]).unwrap(),
            flags: ArrayD::from_elem(IxDyn(&[2, 1]).f(), false),
        }))
    };
    let k_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: delay(1.25),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: delay(-0.75),
            }],
        ),
        (
            (-1, 0, 2),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: delay(0.5),
            }],
        ),
    ]);

    let rows = vec![
        make_row(0, 0.0, 0, 0, 0, 1),
        make_row(1, 0.0, 0, 0, 1, 0),
        make_row(2, 0.0, 0, 0, 0, 2), // missing antenna 2 in G
        make_row(3, 1.0, 0, 0, 0, 1),
    ];

    let chain = ApplyChain {
        tables: vec![make_table(b_sols), make_table(g_sols), make_table(k_sols)],
        steps: vec![
            ApplyStep::Table(0),
            ApplyStep::Table(1),
            ApplyStep::Table(2),
        ],
        parang: None,
        additive: None,
        legacy_corruption: false,
        legacy_scans: Default::default(),
        single_dish_solve: false,
        data_spw_indices: HashMap::from([(0, 0)]),
        table_spw_maps: vec![HashMap::from([(0, (0, 0))]); 3],
        table_nearest_gainfields: vec![HashMap::new(); 3],
    };

    for mode in [ApplyMode::CalFlag, ApplyMode::CalOnly] {
        for (has_ws, has_sigma_ws) in [(true, true), (true, false), (false, false)] {
            let plan = ApplyPlan {
                measurement_set_path: None,
                apply_mode: mode,
                requires_corrected_data_column: true,
                selected_rows: rows.clone(),
                selected_row_count: rows.len(),
                parang: false,
                selected_field_ids: vec![0],
                selected_data_desc_ids: vec![0],
                selected_data_spw_ids: vec![0],
                channel_selections: BTreeMap::new(),
                measurement_set_spectral_windows: vec![spw.clone()],
                calibration_tables: vec![
                    make_tp(b_summary.clone(), true),
                    make_tp(g_summary.clone(), true),
                    make_tp(k_summary.clone(), true),
                ],
            };
            verify_parity_case(
                &rows,
                &corr_types,
                n_corr,
                n_chan,
                mode,
                has_ws,
                has_sigma_ws,
                &plan,
                &chain,
            );
        }
    }
}

#[test]
fn packed_row_fallback_via_scratch_matches_reference_parity() {
    let n_corr = 4;
    let n_chan = 8;
    let corr_types = [5, 6, 7, 8];
    let freqs: Vec<f64> = (0..n_chan).map(|c| 1.4e9 + c as f64 * 1.0e6).collect();
    let spw = crate::plan::SpectralWindowPlan {
        spw_id: 0,
        num_chan: n_chan as i32,
        ref_frequency_hz: 1.4e9,
        channel_frequencies_hz: freqs,
    };
    let mut b_summary = crate::execute::tests::empty_cal_summary(PathBuf::from("b.cal"));
    b_summary.table_subtype = "B Jones".to_string();
    let mut spec = ApplyCalibrationTableSpec::new(&b_summary.path);
    spec.callibrary = Some(crate::callib::CallibraryOptions::default()); // forces ordered_gains fallback
    let tp = ApplyCalibrationTablePlan {
        spec,
        applicable_row_indices: None,
        unavailable_row_indices: Vec::new(),
        applicable_selected_row_count: 2,
        summary: b_summary,
        resolved_gainfields: Vec::new(),
        resolved_nearest_gainfields: Vec::new(),
        spw_mapping: vec![ApplySpwMapping {
            data_spw_id: 0,
            calibration_spw_id: 0,
        }],
        calibration_spectral_windows: vec![spw.clone()],
        interp: ApplyInterpolationMode::Nearest,
        calwt: true,
    };
    let b_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 1.3, true),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 1.7, false),
            }],
        ),
    ]);
    let rows = vec![make_row(0, 0.0, 0, 0, 0, 1), make_row(1, 0.0, 0, 0, 1, 0)];
    let chain = ApplyChain {
        tables: vec![make_table(b_sols)],
        steps: vec![ApplyStep::Table(0)],
        parang: None,
        additive: None,
        legacy_corruption: false,
        legacy_scans: Default::default(),
        single_dish_solve: false,
        data_spw_indices: HashMap::from([(0, 0)]),
        table_spw_maps: vec![HashMap::from([(0, (0, 0))])],
        table_nearest_gainfields: vec![HashMap::new()],
    };
    let plan = ApplyPlan {
        measurement_set_path: None,
        apply_mode: ApplyMode::CalFlag,
        requires_corrected_data_column: true,
        selected_rows: rows.clone(),
        selected_row_count: rows.len(),
        parang: false,
        selected_field_ids: vec![0],
        selected_data_desc_ids: vec![0],
        selected_data_spw_ids: vec![0],
        channel_selections: BTreeMap::new(),
        measurement_set_spectral_windows: vec![spw],
        calibration_tables: vec![tp],
    };
    verify_parity_case(
        &rows,
        &corr_types,
        n_corr,
        n_chan,
        ApplyMode::CalFlag,
        true,
        true,
        &plan,
        &chain,
    );
    verify_parity_case(
        &rows,
        &corr_types,
        n_corr,
        n_chan,
        ApplyMode::CalFlag,
        true,
        false,
        &plan,
        &chain,
    );
}

#[allow(clippy::too_many_arguments)]
fn verify_parity_case(
    rows: &[ApplyRowPlan],
    corr_types: &[i32],
    n_corr: usize,
    n_chan: usize,
    mode: ApplyMode,
    has_ws: bool,
    has_sigma_ws: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
) {
    let step_meta = build_step_meta(plan, chain, false, false);
    let mut ref_cache = RowGeometryCache::default();
    let mut fast_cache = RowGeometryCache::default();
    let mut scratch = RowScratch::default();
    let mut chunk = ChunkContext::new(chain.tables.len());

    for row in rows {
        let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
            .map(|i| Complex32::new((i + 1) as f32, -(i as f32) * 0.25))
            .collect();
        let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 11 == 0).collect();
        let weight_vec: Vec<f32> = vec![1.0, 2.0, 3.0, 4.0];
        let ws_vec: Vec<f32> = if has_sigma_ws {
            (0..n_corr * n_chan).map(|i| 0.5 + (i % 7) as f32).collect()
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
            Some(&mut ref_cache),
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
            &step_meta,
            &mut fast_cache,
            &mut scratch,
            &mut chunk,
        )
        .unwrap();

        let ArrayValue::Complex32(ref_data) = ref_res.corrected_data else {
            unreachable!()
        };
        assert_eq!(
            fast_data,
            ref_data.as_slice_memory_order().unwrap(),
            "data mismatch mode={mode:?} has_ws={has_ws} has_sigma_ws={has_sigma_ws} row={}",
            row.row_index
        );
        assert_eq!(nf, ref_res.newly_flagged_samples);
        assert_eq!(full, ref_res.row_became_fully_flagged);
        if let Some(ref_flags) = ref_res.updated_flags {
            let ArrayValue::Bool(ref_flags) = ref_flags else {
                unreachable!()
            };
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
        assert_eq!(fast_w, ref_w.as_slice_memory_order().unwrap());
        if has_ws {
            let ArrayValue::Float32(ref_ws) = ref_res.updated_weight_spectrum.unwrap() else {
                unreachable!()
            };
            assert_eq!(
                fast_ws.as_deref().unwrap(),
                ref_ws.as_slice_memory_order().unwrap()
            );
        }
    }
}
