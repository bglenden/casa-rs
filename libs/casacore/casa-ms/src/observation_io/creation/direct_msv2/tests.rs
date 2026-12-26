// SPDX-License-Identifier: LGPL-3.0-or-later
use casa_observation::{Correlation, PartitionId};
use num_complex::Complex32;

use super::planner::{InputSpec, PartitionMeta, RunCompatKey};
use super::*;
use crate::observation_io::creation::msv2_rows::{
    BaselineOrder, ColumnSource, MainRows, Placement, RowMap, StateIds,
};

#[test]
fn batch_capacities_never_exceeds_budget_across_mixed_shapes() {
    check_shape_slots(&[64, 4], 2);
    check_shape_slots(&[64, 4, 64], 2);
    check_shape_slots(&[2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13], 8);
}

fn check_shape_slots(channels: &[usize], expected_slots: usize) {
    let windows = channels.len();
    let root = tempfile::tempdir().expect("tempdir");
    let base_ms = root.path().join("mixed.ms");
    let mut request = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
        root.path().join("unused.fits"),
        &base_ms,
        casa_simulation::synthetic::tutorial_vla_a_antennas()[..4].to_vec(),
    );
    request.duration_seconds = 30.0;
    request.integration_seconds = 10.0;
    request.predict_model = false;
    request.allow_below_elevation_limit = true;
    request.polarization_setup = casa_simulation::synthetic::PolarizationSetup::new(
        casa_simulation::synthetic::PolarizationBasis::Linear,
        4,
    )
    .expect("pol");
    request.spectral_windows = channels
        .iter()
        .enumerate()
        .map(
            |(i, &channel_count)| casa_simulation::synthetic::SpectralSetup {
                name: format!("SPW{i}"),
                start_frequency_hz: 100.0e9 + i as f64 * 2.0e9,
                channel_width_hz: 1.0e6,
                channel_count,
            },
        )
        .collect();
    casa_simulation::synthetic::generate_unflagged(&request).expect("generate ms");

    let source = Msv2Observation::open(&base_ms).expect("open source");
    assert_eq!(source.catalogue().partitions.len(), windows);
    assert!(source.partition_runs() >= 2);
    let map = RowMap {
        antennas: (0..source.catalogue().antennas.len() as i32).collect(),
        fields: (0..source.catalogue().fields.len() as i32).collect(),
        scans: source
            .catalogue()
            .scans
            .iter()
            .map(|scan| scan.number.unwrap_or(0))
            .collect(),
        states: (0..source.catalogue().states.len() as i32).collect(),
        partitions: (0..windows)
            .map(|output| Placement {
                output,
                state: StateIds::One(-1),
                processor: -1,
                scan_offset: 0,
                groups: vec!["base".into()],
                columns: vec![ColumnSource::Group(0)],
                reversed: None,
            })
            .collect(),
        weight_scale: 1.0,
        baseline_order: BaselineOrder::Preserve,
    };
    let out = root.path().join("plan_dummy.ms");
    let builder =
        crate::MeasurementSetBuilder::new().with_main_column(crate::OptionalMainColumn::Data);
    let _out_ms = crate::MeasurementSet::create(&out, builder).expect("create");
    let mut by_shape = std::collections::BTreeMap::new();
    let mut occ_rows = Vec::new();
    for id in source.catalogue().partition_ids() {
        let e = source.catalogue().partition(id);
        let r = source.grid_view(id).rows;
        *by_shape
            .entry((e.correlations.len(), e.frequencies_hz.len()))
            .or_default() += r;
        occ_rows.push(r);
    }
    let columns = super::super::msv2_array_columns(&by_shape, &["DATA"], "VLA", 1).expect("cols");
    let occupancy = super::super::msv2_rows::Occupancy {
        rows: occ_rows,
        intervals: vec![10.0; windows],
        spans: super::super::msv2_rows::Spans {
            time_range: [0.0, 0.0],
            observation_ranges: vec![[0.0, 0.0]],
            field_first: vec![None; source.catalogue().fields.len()],
        },
    };
    let wp = super::super::msv2_rows::write_plan(columns, &occupancy, 1 << 20).expect("wp");
    let writer = super::super::Msv2MainWriter::start(&out, wp).expect("writer");
    let layout = super::super::msv2_tables::Layout {
        data_description: (0..windows as i32).collect(),
        spectral_window: (0..windows as i32).collect(),
        intent_states: vec![None; windows],
    };
    let main = MainRows::start(
        writer,
        source.catalogue(),
        (vec!["DATA"], Vec::new()),
        &occupancy,
        layout,
        super::super::PaddingRows::Omitted,
    )
    .expect("main rows");
    let spec = InputSpec::new(&source, &map, &main).expect("spec");
    let e = spec.elem_bytes();
    let min_budget = spec.max_row_bytes();
    for budget in [
        min_budget,
        min_budget + 1024,
        min_budget * 3,
        64 << 10,
        1 << 20,
    ] {
        let (r_cap, e_cap, slots) = batch_capacities(&spec, budget);
        let s = spec.scalar_and_small_bytes_per_row(slots);
        let total = r_cap * s + slots * e_cap * e;
        assert!(
            total <= budget,
            "budget={budget}: row_cap={r_cap} slot_elem_cap={e_cap} slots={slots} total={total}"
        );
        assert!(e_cap >= spec.max_cell, "must fit at least one widest cell");
    }
    // With a generous budget, repeated shapes share slots and the batch limit still applies.
    let (_, _, slots) = batch_capacities(&spec, 1 << 20);
    assert_eq!(slots, expected_slots);
    assert_eq!(spec.distinct_compat_count, expected_slots);
}

#[test]
fn canonicalize_reversed_transforms_all_payloads() {
    let map = RowMap {
        antennas: vec![1, 0],
        fields: vec![10, 20],
        scans: vec![1, 2],
        states: vec![3],
        partitions: Vec::new(),
        weight_scale: 1.0,
        baseline_order: BaselineOrder::Canonicalize,
    };
    let mut reversed = [0u8; Correlation::ALL.len()];
    reversed[..4].copy_from_slice(&[0, 2, 1, 3]);
    let root = tempfile::tempdir().expect("tempdir");
    let base_ms = root.path().join("dummy.ms");
    let mut req = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
        root.path().join("unused.fits"),
        &base_ms,
        casa_simulation::synthetic::tutorial_vla_a_antennas()[..2].to_vec(),
    );
    req.duration_seconds = 10.0;
    req.integration_seconds = 10.0;
    req.predict_model = false;
    req.allow_below_elevation_limit = true;
    req.polarization_setup = casa_simulation::synthetic::PolarizationSetup::new(
        casa_simulation::synthetic::PolarizationBasis::Linear,
        4,
    )
    .expect("pol");
    req.spectral_windows[0].channel_count = 2;
    casa_simulation::synthetic::generate_unflagged(&req).expect("generate ms");
    let source = Msv2Observation::open(&base_ms).expect("open source");
    let compat = RunCompatKey {
        shape: [4, 2],
        corr_signature: 0,
        spectra_mask: 0b11,
        feeds: [0, 0],
    };
    let spec = InputSpec {
        main: source.measurement_set().main_table(),
        classifier: source.row_classifier(),
        map: &map,
        total_rows: 2,
        partitions: vec![PartitionMeta {
            compat,
            cell: 8,
            data_description: 0,
            observation: 0,
            processor: -1,
            scan_offset: 0,
            fixed_state: Some(-1),
        }],
        single_partition: true,
        corr_templates: vec![&[
            Correlation::XX,
            Correlation::XY,
            Correlation::YX,
            Correlation::YY,
        ]],
        reverse_orders: vec![Some(reversed)],
        columns: vec![ColumnSource::Group(0)],
        group_columns: vec!["DATA"],
        flag_column: "FLAG",
        uvw_column: "UVW",
        any_float_data: false,
        has_sigma: true,
        has_initial_model: false,
        spectra_names: vec!["WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"],
        spectra_present: vec![true, true],
        canonicalize: true,
        any_per_row_state: false,
        weight_scale: 1.0,
        inv_sqrt_scale: 1.0,
        max_corr: 4,
        min_cell: 8,
        max_cell: 8,
        total_cells: 16,
        distinct_compat_count: 1,
    };
    let mut batch = DirectBatch::with_capacity(2, 16, 1, &spec);
    batch.compat = compat;
    batch.active_slots = 1;
    batch.slots[0].compat = compat;
    batch.reversed.extend([false, true]);
    batch.any_reversed = true;
    batch.uvw.extend([1.0, 2.0, 3.0, 4.0, -5.0, 6.0]);
    batch
        .weights
        .extend([1.0, 2.0, 3.0, 4.0, 10.0, 20.0, 30.0, 40.0]);
    batch
        .sigmas
        .extend([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]);
    let row_flags = [
        false, true, false, false, false, false, true, false, true, false, true, false, false,
        true, false, true,
    ];
    batch.slots[0].flags.extend(row_flags);
    let vis: Vec<Complex32> = (0..16)
        .map(|i| Complex32::new(i as f32, (i + 1) as f32))
        .collect();
    batch.slots[0].groups[0].extend(vis.clone());
    let ws: Vec<f32> = (0..16).map(|i| i as f32).collect();
    let ss: Vec<f32> = (0..16).map(|i| 100.0 + i as f32).collect();
    batch.slots[0].spectra[0].defined = true;
    batch.slots[0].spectra[0].values.extend(ws.clone());
    batch.slots[0].spectra[1].defined = true;
    batch.slots[0].spectra[1].values.extend(ss.clone());

    canonicalize_row_arrays(&spec, &mut batch);
    let rev = batch.reversed.clone();
    let slot = &mut batch.slots[0];
    canonicalize_slot_arrays(
        &spec,
        slot.compat,
        &mut slot.groups,
        &mut slot.flags,
        &mut slot.spectra,
        &rev,
    );

    assert_eq!(batch.uvw, [1.0, 2.0, 3.0, -4.0, 5.0, -6.0]);
    assert_eq!(batch.weights, [1.0, 2.0, 3.0, 4.0, 10.0, 30.0, 20.0, 40.0]);
    assert_eq!(batch.sigmas, [0.1, 0.2, 0.3, 0.4, 0.5, 0.7, 0.6, 0.8]);
    assert_eq!(&batch.slots[0].flags[..8], &row_flags[..8]);
    assert_eq!(
        &batch.slots[0].flags[8..],
        &[true, true, false, false, false, false, true, true]
    );
    assert_eq!(&batch.slots[0].groups[0][..8], &vis[..8]);
    assert_eq!(
        &batch.slots[0].groups[0][8..12],
        &[vis[8].conj(), vis[10].conj(), vis[9].conj(), vis[11].conj()]
    );
    assert_eq!(
        &batch.slots[0].groups[0][12..16],
        &[
            vis[12].conj(),
            vis[14].conj(),
            vis[13].conj(),
            vis[15].conj()
        ]
    );
    assert_eq!(&batch.slots[0].spectra[0].values[..8], &ws[..8]);
    assert_eq!(
        &batch.slots[0].spectra[0].values[8..],
        &[8.0, 10.0, 9.0, 11.0, 12.0, 14.0, 13.0, 15.0]
    );
    assert_eq!(&batch.slots[0].spectra[1].values[..8], &ss[..8]);
    assert_eq!(
        &batch.slots[0].spectra[1].values[8..],
        &[108.0, 110.0, 109.0, 111.0, 112.0, 114.0, 113.0, 115.0]
    );
}

#[test]
fn double_buffered_streaming_matches_single_buffered_bit_for_bit() {
    use crate::observation_io::creation::{
        CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
    };
    use crate::{MeasurementSet, OptionalMainColumn};
    use casa_core::{ArrayValue, ScalarValue, Value};
    use casa_observation::MergeTolerance;
    use ndarray::{ArrayD, IxDyn};

    let root = tempfile::tempdir().expect("tempdir");
    let base_ms = root.path().join("base.ms");
    let mut request = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
        root.path().join("unused.fits"),
        &base_ms,
        casa_simulation::synthetic::tutorial_vla_a_antennas()[..6].to_vec(),
    );
    request.duration_seconds = 40.0;
    request.integration_seconds = 10.0;
    request.predict_model = false;
    request.allow_below_elevation_limit = true;
    request.spectral_windows = vec![
        casa_simulation::synthetic::SpectralSetup {
            name: "spw0".into(),
            start_frequency_hz: 100.0e9,
            channel_width_hz: 1.0e6,
            channel_count: 8,
        },
        casa_simulation::synthetic::SpectralSetup {
            name: "spw1".into(),
            start_frequency_hz: 102.0e9,
            channel_width_hz: 1.0e6,
            channel_count: 4,
        },
    ];
    casa_simulation::synthetic::generate_unflagged(&request).expect("generate ms");

    let mut ms = MeasurementSet::open(&base_ms).expect("open base");
    let rows = ms.main_table().row_count();
    assert!(rows > 20);
    let ncorr = match ms
        .main_table()
        .row_accessor()
        .row(0)
        .expect("row 0")
        .get("SIGMA")
    {
        Some(Value::Array(ArrayValue::Float32(array))) => array.len(),
        other => panic!("unexpected SIGMA cell: {other:?}"),
    };
    let sigma_values: Vec<f32> = (0..ncorr).map(|i| 0.25 * (i as f32 + 1.0)).collect();
    for row in 0..rows {
        let main = ms.main_table_mut();
        main.row_accessor_mut()
            .set_cell(
                row,
                "FLAG_ROW",
                Value::Scalar(ScalarValue::Bool(row % 5 == 0)),
            )
            .expect("flag row");
        main.row_accessor_mut()
            .set_cell(
                row,
                "SIGMA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[ncorr]), sigma_values.clone()).expect("sigma"),
                )),
            )
            .expect("sigma");
    }
    ms.save().expect("save base");
    drop(ms);

    let opts = CreationOptions {
        copy_pointing: false,
        data_groups: None,
        accept: LossKind::ALL.to_vec(),
        batch_bytes: 1 << 20,
        memory_bytes: 1 << 28,
        padding: PaddingRows::Omitted,
        tolerance: MergeTolerance::default(),
        history: Vec::new(),
        creation_date: "2026-12-21T00:00:00".to_string(),
    };
    let via_plan = root.path().join("plan.ms");
    CreationPlan::new(
        &[CreationInput {
            path: base_ms.clone(),
            weight_scale: 0.25,
        }],
        &opts,
        Destination::New(via_plan.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("plan write");

    let source = Msv2Observation::open(&base_ms).expect("open source");
    let p_count = source.catalogue().partitions.len();
    assert_eq!(p_count, 2);
    let map = RowMap {
        antennas: (0..source.catalogue().antennas.len() as i32).collect(),
        fields: (0..source.catalogue().fields.len() as i32).collect(),
        scans: source
            .catalogue()
            .scans
            .iter()
            .map(|scan| scan.number.unwrap_or(0))
            .collect(),
        states: (0..source.catalogue().states.len() as i32).collect(),
        partitions: (0..p_count)
            .map(|output| Placement {
                output,
                state: StateIds::One(-1),
                processor: -1,
                scan_offset: 0,
                groups: vec!["base".into()],
                columns: vec![ColumnSource::Group(0)],
                reversed: None,
            })
            .collect(),
        weight_scale: 0.25,
        baseline_order: BaselineOrder::Preserve,
    };
    let make_out = |name: &str, double: bool, slots: usize| {
        let out = root.path().join(name);
        let builder =
            crate::MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
        let mut out_ms = MeasurementSet::create(&out, builder).expect("create out");
        let mut by_shape = std::collections::BTreeMap::new();
        let mut occ_rows = Vec::new();
        for id in (0..p_count).map(|i| PartitionId(i as u32)) {
            let entry = source.catalogue().partition(id);
            let grid = source.grid_view(id);
            *by_shape
                .entry((entry.correlations.len(), entry.frequencies_hz.len()))
                .or_default() += grid.rows;
            occ_rows.push(grid.rows);
        }
        let columns =
            super::super::msv2_array_columns(&by_shape, &["DATA"], "VLA", 1).expect("cols");
        let occupancy = super::super::msv2_rows::Occupancy {
            rows: occ_rows,
            intervals: vec![10.0; p_count],
            spans: super::super::msv2_rows::Spans {
                time_range: [0.0, 0.0],
                observation_ranges: vec![[0.0, 0.0]],
                field_first: vec![None; source.catalogue().fields.len()],
            },
        };
        let write_plan =
            super::super::msv2_rows::write_plan(columns, &occupancy, 1 << 20).expect("wp");
        let writer = super::super::Msv2MainWriter::start(&out, write_plan).expect("writer");
        let layout = super::super::msv2_tables::Layout {
            data_description: (0..p_count as i32).collect(),
            spectral_window: (0..p_count as i32).collect(),
            intent_states: vec![None; p_count],
        };
        let mut main = MainRows::start(
            writer,
            source.catalogue(),
            (vec!["DATA"], Vec::new()),
            &occupancy,
            layout,
            super::super::PaddingRows::Omitted,
        )
        .expect("main rows");
        let spec = InputSpec::new(&source, &map, &main).expect("spec");
        let mut model_cache = ModelCache::new(0);
        // Exercise both single-slot and multi-slot modes across multiple batches and key chunks.
        let caps = (13, 13 * spec.max_cell, slots, 11);
        let batches = if double {
            stream_double_buffered(&spec, &mut main, &mut model_cache, caps).expect("double")
        } else {
            stream_single_buffered(&spec, &mut main, &mut model_cache, caps).expect("single")
        };
        assert!(batches > 2);
        let _ = main
            .finish(&mut out_ms, &Default::default())
            .expect("finish");
        out
    };
    let single_1 = make_out("single_1.ms", false, 1);
    let single_2 = make_out("single_2.ms", false, 2);
    let double_2 = make_out("double_2.ms", true, 2);
    for (a_path, b_path) in [
        (&single_1, &single_2),
        (&single_1, &double_2),
        (&single_1, &via_plan),
    ] {
        assert_ms_rows_equal(a_path, b_path);
    }
}

fn assert_ms_rows_equal(a_path: &std::path::Path, b_path: &std::path::Path) {
    let a = crate::MeasurementSet::open_retained_read(a_path).expect("open a");
    let b = crate::MeasurementSet::open_retained_read(b_path).expect("open b");
    assert_eq!(a.main_table().row_count(), b.main_table().row_count());
    for row in 0..a.main_table().row_count() {
        for col in [
            "ANTENNA1",
            "ANTENNA2",
            "DATA_DESC_ID",
            "FIELD_ID",
            "SCAN_NUMBER",
            "TIME",
            "TIME_CENTROID",
            "INTERVAL",
            "EXPOSURE",
            "FLAG_ROW",
            "WEIGHT",
            "SIGMA",
            "UVW",
            "FLAG",
            "DATA",
        ] {
            assert_eq!(
                a.main_table().row_accessor().row(row).expect("a").get(col),
                b.main_table().row_accessor().row(row).expect("b").get(col),
                "mismatch for {col} at row {row}"
            );
        }
    }
}
