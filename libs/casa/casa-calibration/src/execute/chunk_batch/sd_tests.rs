// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit parity tests for `PackedStep::Sky` and `PackedStep::Tsys`.

use std::collections::BTreeMap;

use super::tests::{self, RowFixture, verify_parity_case};
use super::*;
use crate::plan::{ApplyCalibrationTableSpec, ApplySpwMapping};

fn make_sd_row(row_index: usize, time_seconds: f64, a1: i32, a2: i32) -> ApplyRowPlan {
    tests::make_row(row_index, time_seconds, 0, 0, a1, a2)
}

fn make_sd_table(
    solutions: HashMap<(i32, i32, i32), Vec<CalibrationSolution>>,
    family: TimeParameterFamily,
) -> LoadedCalibrationTable {
    LoadedCalibrationTable {
        path: PathBuf::from("sd.cal"),
        time_parameter_family: Some(family),
        ..tests::make_table(solutions)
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
                let chunk = verify_parity_case(
                    &plan,
                    &chain,
                    corr_types,
                    n_chan,
                    has_ws,
                    has_sigma_ws,
                    RowFixture::SkyTsys,
                );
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
