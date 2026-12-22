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

    // 1 giant timestamp of 4096 rows on 4 threads -> 8 balanced chunks of 512 rows.
    let giant: Vec<_> = (0..4096).map(|i| make_row(i, 10.0, 0, 0, 0, 1)).collect();
    let ranges = build_balanced_chunk_ranges(&giant, 4);
    assert_eq!(ranges.len(), 8);
    assert!(ranges.iter().all(|r| r.len() == 512));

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

    // 27-antenna timestamps (351 baselines) in a 2106-row batch on 8 threads stay intact.
    let vla: Vec<_> = (0..6)
        .flat_map(|t| (0..351).map(move |b| make_row(t * 351 + b, t as f64, 0, 0, 0, 1)))
        .collect();
    let ranges = build_balanced_chunk_ranges(&vla, 8);
    assert_eq!(ranges.len(), 6);
    assert!(ranges.iter().all(|r| r.len() == 351));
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

#[test]
fn complex_solution_into_gain_grid_emits_fortran_layout_with_exact_parity() {
    for (receptors, channels) in [(1, 8), (2, 1), (2, 8), (4, 16)] {
        let values: Vec<Complex32> = (0..receptors * channels)
            .map(|i| Complex32::new(1.0 + i as f32 * 0.125, -0.5 + i as f32 * 0.0625))
            .collect();
        let flags: Vec<bool> = (0..receptors * channels).map(|i| i % 5 == 0).collect();
        let solution = crate::lookup::ComplexSolution {
            receptors,
            channels,
            values: values.clone(),
            flags: flags.clone(),
        };
        let grid = solution.into_gain_grid();
        assert_eq!(grid.values.strides()[0], 1);
        if channels > 1 {
            assert!(
                grid.as_fortran_slices().is_some(),
                "expected Fortran slices for shape [{receptors}, {channels}] (strides {:?})",
                grid.values.strides()
            );
        }
        for r in 0..receptors {
            for c in 0..channels {
                let idx = r * channels + c;
                assert_eq!(grid.values[[r, c]].re.to_bits(), values[idx].re.to_bits());
                assert_eq!(grid.values[[r, c]].im.to_bits(), values[idx].im.to_bits());
                assert_eq!(grid.flags[[r, c]], flags[idx]);
            }
        }
    }
}

#[test]
fn gain_pairs_channel_major_matches_generic_path_bitwise() {
    let n_corr = 4;
    let n_chan = 16;
    let corr_types = [5, 6, 7, 8];
    let freqs: Vec<f64> = (0..n_chan).map(|c| 1.0e9 + c as f64 * 1.0e6).collect();
    let scalar_pair = FastGainPair::Complex(
        make_gain_grid(2, 1, 1.3, false),
        make_gain_grid(2, 1, 1.7, false),
    );
    let flagged_scalar_pair = FastGainPair::Complex(
        make_gain_grid(2, 1, 1.1, true),
        make_gain_grid(2, 1, 1.9, false),
    );
    let zero_scalar_pair = FastGainPair::Complex(
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 2,
            channel_count: 1,
            values: ArrayD::from_shape_vec(
                IxDyn(&[2, 1]).f(),
                vec![Complex32::ZERO, Complex32::new(2.0, 0.5)],
            )
            .unwrap(),
            flags: ArrayD::from_elem(IxDyn(&[2, 1]).f(), false),
        })),
        make_gain_grid(2, 1, 1.4, false),
    );
    let mut many_pairs = vec![
        FastGainPair::Complex(
            make_gain_grid(2, 1, 1.3, false),
            make_gain_grid(2, 1, 1.7, false),
        ),
        flagged_scalar_pair,
        zero_scalar_pair,
    ];
    for k in 0..10 {
        many_pairs.push(FastGainPair::Complex(
            make_gain_grid(2, n_chan, 1.0 + 0.05 * k as f32, k == 3),
            make_gain_grid(2, n_chan, 1.2 + 0.03 * k as f32, k == 7),
        ));
    }
    for pairs in [vec![scalar_pair], many_pairs] {
        for forward in [false, true] {
            let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
                .map(|i| Complex32::new(0.5 + i as f32 * 0.3, -1.2 + i as f32 * 0.17))
                .collect();
            let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 9 == 0).collect();

            // Non-Fortran (C-order) forces the generic path.
            let mut gen_data = ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), Complex32::ZERO);
            let mut gen_flags = ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), false);
            for ch in 0..n_chan {
                for c in 0..n_corr {
                    gen_data[[c, ch]] = data_vec[ch * n_corr + c];
                    gen_flags[[c, ch]] = flags_vec[ch * n_corr + c];
                }
            }
            let mut gen_nf = 0usize;
            apply_complex_gain_pairs_fast(
                &pairs,
                forward,
                &mut ApplyBuffer {
                    data_desc_id: 0,
                    correlation_types: &corr_types,
                    data_channels: DataChannelGrid::all(&freqs),
                    corrected: &mut gen_data,
                    flags: &mut gen_flags,
                    propagate_flags: true,
                    newly_flagged_samples: &mut gen_nf,
                },
            )
            .unwrap();

            let mut fast_data = data_vec;
            let mut fast_flags = flags_vec;
            let mut fast_nf = 0usize;
            if forward {
                apply_complex_gain_pairs_fast_fortran::<true>(
                    &pairs,
                    0,
                    &corr_types,
                    DataChannelGrid::all(&freqs),
                    n_corr,
                    n_chan,
                    &mut fast_data,
                    Some(&mut fast_flags),
                    &mut fast_nf,
                )
                .unwrap();
            } else {
                apply_complex_gain_pairs_fast_fortran::<false>(
                    &pairs,
                    0,
                    &corr_types,
                    DataChannelGrid::all(&freqs),
                    n_corr,
                    n_chan,
                    &mut fast_data,
                    Some(&mut fast_flags),
                    &mut fast_nf,
                )
                .unwrap();
            }
            assert_eq!(fast_nf, gen_nf);
            for ch in 0..n_chan {
                for c in 0..n_corr {
                    let off = ch * n_corr + c;
                    assert_eq!(fast_data[off].re.to_bits(), gen_data[[c, ch]].re.to_bits());
                    assert_eq!(fast_data[off].im.to_bits(), gen_data[[c, ch]].im.to_bits());
                    assert_eq!(fast_flags[off], gen_flags[[c, ch]]);
                }
            }
        }
    }
}

struct PolIonoFixture {
    spw: crate::plan::SpectralWindowPlan,
    rows: Vec<ApplyRowPlan>,
    plan: ApplyPlan,
    chain: ApplyChain,
}

fn build_pol_iono_fixture(n_chan: usize) -> PolIonoFixture {
    let freqs: Vec<f64> = (0..n_chan).map(|c| 3.0e8 + c as f64 * 1.0e7).collect();
    let spw = crate::plan::SpectralWindowPlan {
        spw_id: 0,
        num_chan: n_chan as i32,
        ref_frequency_hz: freqs[0],
        channel_frequencies_hz: freqs,
    };
    let make_tp = |name: &str, subtype: &str, calwt: bool| {
        let mut summary = crate::execute::tests::empty_cal_summary(PathBuf::from(name));
        summary.table_subtype = subtype.to_string();
        ApplyCalibrationTablePlan {
            spec: ApplyCalibrationTableSpec::new(&summary.path),
            applicable_row_indices: None,
            unavailable_row_indices: Vec::new(),
            applicable_selected_row_count: 3,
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
        }
    };
    let g_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, 1, 1.4, false),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, 1, 1.8, false),
            }],
        ),
    ]);
    let df_sols = HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, 0.05, true),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: make_gain_grid(2, n_chan, -0.03, false),
            }],
        ),
    ]);
    let pa_grid = |angle: f32| {
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 1,
            channel_count: n_chan,
            values: ArrayD::from_shape_vec(
                IxDyn(&[1, n_chan]).f(),
                (0..n_chan)
                    .map(|c| Complex32::new(angle + 0.01 * c as f32, 0.0))
                    .collect(),
            )
            .unwrap(),
            flags: ArrayD::from_elem(IxDyn(&[1, n_chan]).f(), false),
        }))
    };
    let mut pa_table = make_table(HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: pa_grid(0.2),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: pa_grid(-0.15),
            }],
        ),
    ]));
    pa_table.supports_calwt = false;
    pa_table.time_parameter_family = Some(TimeParameterFamily::PositionAngle);
    let mut df_table = make_table(df_sols);
    df_table.supports_calwt = false;
    let tec_grid = |tec: f32| {
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 1,
            channel_count: 1,
            values: ArrayD::from_shape_vec(IxDyn(&[1, 1]).f(), vec![Complex32::new(tec, 0.0)])
                .unwrap(),
            flags: ArrayD::from_elem(IxDyn(&[1, 1]).f(), false),
        }))
    };
    let mut f_table = make_table(HashMap::from([
        (
            (-1, 0, 0),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: tec_grid(9.5),
            }],
        ),
        (
            (-1, 0, 1),
            vec![CalibrationSolution {
                time_seconds: 0.0,
                grid: tec_grid(4.25),
            }],
        ),
    ]));
    f_table.supports_calwt = false;
    f_table.time_parameter_family = Some(TimeParameterFamily::Tec);
    f_table.ionosphere = Some(ionosphere::Ionosphere::for_test(350_000.0));
    let rows = vec![make_row(0, 0.0, 0, 0, 0, 1), make_row(1, 0.0, 0, 0, 0, 2)];
    let chain = ApplyChain {
        tables: vec![make_table(g_sols), df_table, pa_table, f_table],
        steps: vec![
            ApplyStep::Table(0),
            ApplyStep::Table(1),
            ApplyStep::Table(2),
            ApplyStep::Table(3),
        ],
        parang: None,
        additive: None,
        legacy_corruption: false,
        legacy_scans: Default::default(),
        single_dish_solve: false,
        data_spw_indices: HashMap::from([(0, 0)]),
        table_spw_maps: vec![HashMap::from([(0, (0, 0))]); 4],
        table_nearest_gainfields: vec![HashMap::new(); 4],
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
        measurement_set_spectral_windows: vec![spw.clone()],
        calibration_tables: vec![
            make_tp("g.cal", "G Jones", true),
            make_tp("df.cal", "Df Jones", false),
            make_tp("pa.cal", "PosAng Jones", false),
            make_tp("f.cal", "F Jones", false),
        ],
    };
    PolIonoFixture {
        spw,
        rows,
        plan,
        chain,
    }
}

fn seed_iono_cache(cache: &mut RowGeometryCache) {
    for ant in [0, 1] {
        let key = (0.0_f64.to_bits(), 0, ant, 350_000.0_f64.to_bits());
        let val = 0.3 + ant as f64 * 0.07;
        cache
            .ionosphere_field(key, || Ok::<_, ApplyExecutionError>(val))
            .unwrap();
    }
}

#[test]
fn packed_df_posang_ionosphere_and_prior_api_match_reference() {
    let n_corr = 4;
    let n_chan = 8;
    let fixture = build_pol_iono_fixture(n_chan);
    let _ = &fixture.spw;
    for corr_types in [&[9, 10, 11, 12][..], &[5, 6, 7, 8][..]] {
        let step_meta = build_step_meta(&fixture.plan, &fixture.chain, false, false);
        let mut ref_cache = RowGeometryCache::default();
        let mut fast_cache = RowGeometryCache::default();
        seed_iono_cache(&mut ref_cache);
        seed_iono_cache(&mut fast_cache);
        let mut scratch = RowScratch::default();
        let mut chunk = ChunkContext::new(fixture.chain.tables.len());
        for row in &fixture.rows {
            let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
                .map(|i| Complex32::new(1.0 + i as f32 * 0.2, -0.4 + i as f32 * 0.1))
                .collect();
            let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 13 == 0).collect();
            let weight_vec = vec![1.0_f32, 2.0, 3.0, 4.0];
            let ws_vec: Vec<f32> = (0..n_corr * n_chan)
                .map(|i| weight_vec[i % n_corr])
                .collect();
            let data_arr = ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), data_vec.clone()).unwrap(),
            );
            let flag_arr = ArrayValue::Bool(
                ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), flags_vec.clone()).unwrap(),
            );
            let w_arr = ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&[n_corr]).f(), weight_vec.clone()).unwrap(),
            );
            let ws_arr = ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), ws_vec).unwrap(),
            );
            let ref_res = apply_row_all_channels(
                row,
                ExecutionRowInputs {
                    correlation_types: corr_types,
                    data: &data_arr,
                    original_flags: Some(&flag_arr),
                    original_weight: Some(&w_arr),
                    original_weight_spectrum: Some(&ws_arr),
                    has_weight_spectrum: true,
                    preserved_corrected_data: None,
                    preserved_weight_spectrum: None,
                    channel_grid: None,
                    forward_model: false,
                    skip_unavailable_terms: false,
                    trial: false,
                    parang_calwt: false,
                    weight_factors_only: false,
                },
                &fixture.plan,
                &fixture.chain,
                Some(&mut ref_cache),
                None,
                None,
            )
            .unwrap();
            let mut prior_data = data_vec;
            let mut prior_flags = flags_vec.clone();
            let (prior_nf, prior_wf) = packed::apply_packed_row_for_prior::<false>(
                row,
                corr_types,
                &mut prior_data,
                Some(&mut prior_flags),
                true,
                &fixture.plan,
                &fixture.chain,
                &step_meta,
                &mut fast_cache,
                &mut scratch,
                &mut chunk,
            )
            .unwrap()
            .expect("must take packed path without fallback");
            let ArrayValue::Complex32(ref_data) = ref_res.corrected_data else {
                unreachable!()
            };
            for (a, b) in prior_data
                .iter()
                .zip(ref_data.as_slice_memory_order().unwrap().iter())
            {
                assert!((*a - *b).norm() < 1e-6, "packed mismatch: {a:?} vs {b:?}");
            }
            assert_eq!(prior_nf, ref_res.newly_flagged_samples);
            if let Some(ArrayValue::Bool(ref_flags)) = ref_res.updated_flags {
                assert_eq!(prior_flags, ref_flags.as_slice_memory_order().unwrap());
            } else {
                assert_eq!(prior_flags, flags_vec);
            }
            let ArrayValue::Float32(ref_w) = ref_res.updated_weight.unwrap() else {
                unreachable!()
            };
            let wf = prior_wf.expect("calwt factors");
            for c in 0..n_corr {
                assert_eq!((weight_vec[c] * wf[c]).to_bits(), ref_w[[c]].to_bits());
            }
            if corr_types[0] == 5 && row.row_index == 0 {
                assert_eq!(fast_cache.ionosphere_spectra.len(), 2);
            }
        }
    }
}

#[test]
fn packed_df_posang_ionosphere_forward_prior_matches_reference() {
    let n_corr = 4;
    let n_chan = 8;
    let fixture = build_pol_iono_fixture(n_chan);
    let mut fwd_plan = fixture.plan.clone();
    for tp in &mut fwd_plan.calibration_tables {
        tp.calwt = false;
    }
    let fwd_meta = build_step_meta(&fwd_plan, &fixture.chain, false, true);
    let row0 = &fixture.rows[0];
    for corr_types in [&[9, 10, 11, 12][..], &[5, 6, 7, 8][..]] {
        let mut ref_cache = RowGeometryCache::default();
        let mut fast_cache = RowGeometryCache::default();
        seed_iono_cache(&mut ref_cache);
        seed_iono_cache(&mut fast_cache);
        let mut scratch = RowScratch::default();
        let mut chunk = ChunkContext::new(fixture.chain.tables.len());
        let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
            .map(|i| Complex32::new(1.0 + i as f32 * 0.2, -0.4 + i as f32 * 0.1))
            .collect();
        let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 13 == 0).collect();
        let data_arr = ArrayValue::Complex32(
            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), data_vec.clone()).unwrap(),
        );
        let flag_arr = ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), flags_vec.clone()).unwrap(),
        );
        let ref_fwd = apply_row_all_channels(
            row0,
            ExecutionRowInputs {
                correlation_types: corr_types,
                data: &data_arr,
                original_flags: Some(&flag_arr),
                original_weight: None,
                original_weight_spectrum: None,
                has_weight_spectrum: false,
                preserved_corrected_data: None,
                preserved_weight_spectrum: None,
                channel_grid: None,
                forward_model: true,
                skip_unavailable_terms: false,
                trial: false,
                parang_calwt: false,
                weight_factors_only: false,
            },
            &fwd_plan,
            &fixture.chain,
            Some(&mut ref_cache),
            None,
            None,
        )
        .unwrap();
        let mut fwd_data = data_vec;
        let mut fwd_flags = flags_vec.clone();
        let (fwd_nf, fwd_wf) = packed::apply_packed_row_for_prior::<true>(
            row0,
            corr_types,
            &mut fwd_data,
            Some(&mut fwd_flags),
            false,
            &fwd_plan,
            &fixture.chain,
            &fwd_meta,
            &mut fast_cache,
            &mut scratch,
            &mut chunk,
        )
        .unwrap()
        .expect("forward packed path must succeed");
        assert!(fwd_wf.is_none());
        let ArrayValue::Complex32(ref_data) = ref_fwd.corrected_data else {
            unreachable!()
        };
        for (a, b) in fwd_data
            .iter()
            .zip(ref_data.as_slice_memory_order().unwrap().iter())
        {
            assert!((*a - *b).norm() < 1e-6, "forward mismatch: {a:?} vs {b:?}");
        }
        assert_eq!(fwd_nf, ref_fwd.newly_flagged_samples);
        if let Some(ArrayValue::Bool(ref_flags)) = ref_fwd.updated_flags {
            assert_eq!(fwd_flags, ref_flags.as_slice_memory_order().unwrap());
        } else {
            assert_eq!(fwd_flags, flags_vec);
        }
    }
}

#[test]
fn parang_slice_and_corrupt_slice_match_array_path_bitwise() {
    for corrs in [&[5, 6, 7, 8][..], &[9, 10, 11, 12][..]] {
        let vals: Vec<Complex32> = (0..16)
            .map(|i| Complex32::new(0.7 + i as f32 * 0.2, -0.3 + i as f32 * 0.15))
            .collect();
        let mut arr_apply = ArrayD::from_shape_vec(IxDyn(&[4, 4]), vals.clone()).unwrap();
        let mut arr_corrupt = arr_apply.clone();
        let mut slice_apply = vec![Complex32::ZERO; 16];
        let mut slice_corrupt = vec![Complex32::ZERO; 16];
        for ch in 0..4 {
            for c in 0..4 {
                slice_apply[ch * 4 + c] = arr_apply[[c, ch]];
                slice_corrupt[ch * 4 + c] = arr_corrupt[[c, ch]];
            }
        }
        parang::apply(0, corrs, 0.37, -0.61, &mut arr_apply).unwrap();
        parang::apply_slice(0, corrs, 0.37, -0.61, &mut slice_apply).unwrap();
        parang::corrupt(0, corrs, 0.37, -0.61, &mut arr_corrupt).unwrap();
        parang::corrupt_slice(0, corrs, 0.37, -0.61, &mut slice_corrupt).unwrap();
        for ch in 0..4 {
            for c in 0..4 {
                let off = ch * 4 + c;
                assert_eq!(
                    slice_apply[off].re.to_bits(),
                    arr_apply[[c, ch]].re.to_bits()
                );
                assert_eq!(
                    slice_apply[off].im.to_bits(),
                    arr_apply[[c, ch]].im.to_bits()
                );
                assert_eq!(
                    slice_corrupt[off].re.to_bits(),
                    arr_corrupt[[c, ch]].re.to_bits()
                );
                assert_eq!(
                    slice_corrupt[off].im.to_bits(),
                    arr_corrupt[[c, ch]].im.to_bits()
                );
            }
        }
    }
}

#[test]
fn fused_multi_table_quad_and_dual_channel_gains_match_generic_path() {
    let n_chan = 16;
    let freqs: Vec<f64> = (0..n_chan).map(|c| 1.4e9 + c as f64 * 1e6).collect();
    let make_custom = |vals: Vec<Complex32>, flags: Vec<bool>| {
        Arc::new(CalibrationGrid::Complex(GainGrid {
            receptor_count: 2,
            channel_count: n_chan,
            values: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), vals).unwrap(),
            flags: ArrayD::from_shape_vec(IxDyn(&[2, n_chan]).f(), flags).unwrap(),
        }))
    };
    let mut pairs = vec![
        FastGainPair::Complex(
            make_gain_grid(2, 1, 1.25, false),
            make_gain_grid(2, 1, 0.85, false),
        ),
        FastGainPair::Complex(
            make_gain_grid(2, 1, 0.95, false),
            make_gain_grid(2, 1, 1.15, false),
        ),
    ];
    for k in 0..5 {
        pairs.push(FastGainPair::Complex(
            make_gain_grid(2, n_chan, 1.0 + 0.08 * k as f32, k == 2),
            make_gain_grid(2, n_chan, 1.1 + 0.04 * k as f32, k == 4),
        ));
    }
    // Inject a zero gain, an extreme-magnitude gain, and a flagged cell.
    let mut vals1 = vec![Complex32::new(1.2, -0.3); 2 * n_chan];
    let mut vals2 = vec![Complex32::new(0.9, 0.25); 2 * n_chan];
    let mut flags1 = vec![false; 2 * n_chan];
    let flags2 = vec![false; 2 * n_chan];
    vals1[2 * 3] = Complex32::ZERO;
    vals1[2 * 5] = Complex32::new(1e6, 0.0);
    vals2[2 * 5 + 1] = Complex32::new(1e-6, 0.0);
    flags1[2 * 7 + 1] = true;
    pairs.push(FastGainPair::Complex(
        make_custom(vals1, flags1),
        make_custom(vals2, flags2),
    ));

    for corr_types in [vec![5_i32, 6, 7, 8], vec![5_i32, 8]] {
        let n_corr = corr_types.len();
        for forward in [false, true] {
            let data_vec: Vec<Complex32> = (0..n_corr * n_chan)
                .map(|i| Complex32::new(0.4 + i as f32 * 0.21, -0.8 + i as f32 * 0.13))
                .collect();
            let flags_vec: Vec<bool> = (0..n_corr * n_chan).map(|i| i % 11 == 0).collect();

            let mut gen_data = ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), Complex32::ZERO);
            let mut gen_flags = ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), false);
            for ch in 0..n_chan {
                for c in 0..n_corr {
                    gen_data[[c, ch]] = data_vec[ch * n_corr + c];
                    gen_flags[[c, ch]] = flags_vec[ch * n_corr + c];
                }
            }
            let mut gen_nf = 0usize;
            apply_complex_gain_pairs_fast(
                &pairs,
                forward,
                &mut ApplyBuffer {
                    data_desc_id: 0,
                    correlation_types: &corr_types,
                    data_channels: DataChannelGrid::all(&freqs),
                    corrected: &mut gen_data,
                    flags: &mut gen_flags,
                    propagate_flags: true,
                    newly_flagged_samples: &mut gen_nf,
                },
            )
            .unwrap();

            let mut fast_data = data_vec;
            let mut fast_flags = flags_vec;
            let mut fast_nf = 0usize;
            if forward {
                apply_complex_gain_pairs_fast_fortran::<true>(
                    &pairs,
                    0,
                    &corr_types,
                    DataChannelGrid::all(&freqs),
                    n_corr,
                    n_chan,
                    &mut fast_data,
                    Some(&mut fast_flags),
                    &mut fast_nf,
                )
                .unwrap();
            } else {
                apply_complex_gain_pairs_fast_fortran::<false>(
                    &pairs,
                    0,
                    &corr_types,
                    DataChannelGrid::all(&freqs),
                    n_corr,
                    n_chan,
                    &mut fast_data,
                    Some(&mut fast_flags),
                    &mut fast_nf,
                )
                .unwrap();
            }
            assert_eq!(fast_nf, gen_nf);
            let (mut err_sq, mut ref_sq) = (0.0_f64, 0.0_f64);
            for ch in 0..n_chan {
                for c in 0..n_corr {
                    let off = ch * n_corr + c;
                    assert_eq!(fast_flags[off], gen_flags[[c, ch]]);
                    let d = fast_data[off] - gen_data[[c, ch]];
                    err_sq += f64::from(d.norm_sqr());
                    ref_sq += f64::from(gen_data[[c, ch]].norm_sqr());
                }
            }
            let nrms = (err_sq / ref_sq.max(1e-30)).sqrt();
            assert!(
                nrms <= 1e-6,
                "n_corr={n_corr} forward={forward} nrms={nrms}"
            );
        }
    }
}
