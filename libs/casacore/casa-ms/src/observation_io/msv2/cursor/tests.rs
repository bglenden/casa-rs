// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::HashMap;
use std::sync::Mutex;

use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, Deliver, FieldSelection, FlagsFrom, Grouping,
    ObservationError, ReadEvent, ReadExecutor, Roles, Step, TimeSelection, VisibilityCursor,
    WeightRequest,
};
use casa_tables::{ColumnBinding, ColumnSchema, DataManagerKind, Table, TableOptions};
use ndarray::{ArrayD, IxDyn};
use num_complex::Complex32;

use super::{Msv2Cursor, Msv2Observation, place, spread};

struct ScopedExecutor(usize);

impl ReadExecutor for ScopedExecutor {
    fn concurrency(&self) -> usize {
        self.0
    }

    fn run_indexed(
        &self,
        count: usize,
        operation: &(dyn Fn(usize) -> Result<(), ObservationError> + Sync),
    ) -> Result<(), ObservationError> {
        let errors: Vec<Mutex<Option<ObservationError>>> =
            (0..count).map(|_| Mutex::new(None)).collect();
        let next = std::sync::atomic::AtomicUsize::new(0);
        let workers = self.0.min(count).max(1);
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    loop {
                        let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if idx >= count {
                            break;
                        }
                        if let Err(err) = operation(idx) {
                            *errors[idx].lock().expect("error lock") = Some(err);
                        }
                    }
                });
            }
        });
        for slot in errors {
            if let Some(err) = slot.into_inner().expect("error lock") {
                return Err(err);
            }
        }
        Ok(())
    }
}

fn build_multitile_ms_with_flag_binding(
    root: &std::path::Path,
    flag_binding: Option<ColumnBinding>,
    padded_chan_tile: Option<usize>,
    spectral: impl Fn(usize) -> bool,
) -> std::path::PathBuf {
    let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(archive).expect("archive"),
    ))
    .unpack(root)
    .expect("unpack");
    let path = root.join("ms_trial.ms");
    let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
    let template = main.rows().expect("rows")[0].clone();
    let data_shape = match template.get("DATA").expect("DATA") {
        Value::Array(ArrayValue::Complex32(arr)) => arr.shape().to_vec(),
        other => panic!("unexpected DATA cell: {other:?}"),
    };
    let (corr, chan) = (data_shape[0], data_shape[1]);
    let has_ws = main
        .schema()
        .is_some_and(|s| s.contains_column("WEIGHT_SPECTRUM"));
    if !has_ws {
        main.add_column(
            ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
            None,
        )
        .expect("add WEIGHT_SPECTRUM");
    }
    let scalar_i32 = |name: &str| match template.get(name) {
        Some(Value::Scalar(ScalarValue::Int32(v))) => *v,
        _ => -i32::from(name == "STATE_ID"),
    };
    let (ddid, obs_id, state_id, field_id) = (
        scalar_i32("DATA_DESC_ID"),
        scalar_i32("OBSERVATION_ID"),
        scalar_i32("STATE_ID"),
        scalar_i32("FIELD_ID"),
    );
    let n_ant = Table::open(TableOptions::new(path.join("ANTENNA")))
        .expect("ANTENNA")
        .row_count()
        .min(8);
    let pairs: Vec<(i32, i32)> = (0..n_ant)
        .flat_map(|a1| ((a1 + 1)..n_ant).map(move |a2| (a1 as i32, a2 as i32)))
        .collect();
    let base_time = match template.get("TIME") {
        Some(Value::Scalar(ScalarValue::Float64(t))) => *t,
        _ => 4.8e9,
    };
    let existing: Vec<usize> = (0..main.row_count()).collect();
    main.remove_rows(&existing).expect("clear");
    let mut seq = 0usize;
    for t_idx in 0..60usize {
        let t = base_time + t_idx as f64 * 2.0;
        for &(a1, a2) in &pairs {
            if (t_idx + a1 as usize + a2 as usize).is_multiple_of(19) {
                continue;
            }
            let mut row = template.clone();
            let mut set_s = |k: &str, v: ScalarValue| row.upsert(k, Value::Scalar(v));
            set_s("TIME", ScalarValue::Float64(t));
            set_s("TIME_CENTROID", ScalarValue::Float64(t + 0.125));
            set_s("INTERVAL", ScalarValue::Float64(2.0));
            set_s("EXPOSURE", ScalarValue::Float64(1.9));
            set_s("ANTENNA1", ScalarValue::Int32(a1));
            set_s("ANTENNA2", ScalarValue::Int32(a2));
            set_s("FEED1", ScalarValue::Int32(0));
            set_s("FEED2", ScalarValue::Int32(0));
            set_s("DATA_DESC_ID", ScalarValue::Int32(ddid));
            set_s("OBSERVATION_ID", ScalarValue::Int32(obs_id));
            set_s("STATE_ID", ScalarValue::Int32(state_id));
            set_s("FIELD_ID", ScalarValue::Int32(field_id));
            set_s("FLAG_ROW", ScalarValue::Bool(seq.is_multiple_of(17)));
            let uvw = vec![seq as f64 * 1.5, -(t_idx as f64), a2 as f64 * 3.0];
            row.upsert(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[3]), uvw).unwrap(),
                )),
            );
            let vis = (0..corr * chan)
                .map(|i| Complex32::new((seq * 7 + i) as f32 * 0.25, -(i as f32)))
                .collect();
            row.upsert(
                "DATA",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(IxDyn(&[corr, chan]), vis).unwrap(),
                )),
            );
            let flags = (0..corr * chan)
                .map(|i| (seq + i * 3).is_multiple_of(11))
                .collect();
            row.upsert(
                "FLAG",
                Value::Array(ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&[corr, chan]), flags).unwrap(),
                )),
            );
            let ws = (0..corr * chan)
                .map(|i| 0.5 + ((seq + i) % 13) as f32)
                .collect();
            let ws_val = Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&[corr, chan]), ws).unwrap(),
            ));
            if spectral(t_idx) {
                row.upsert("WEIGHT_SPECTRUM", ws_val);
            }
            main.add_row(row).expect("add row");
            seq += 1;
        }
    }
    let tile = vec![corr, padded_chan_tile.unwrap_or(chan), 256];
    let bind = |t: Vec<usize>| ColumnBinding {
        data_manager: DataManagerKind::TiledShapeStMan,
        tile_shape: Some(t),
    };
    let mut bindings = HashMap::from([
        ("DATA".to_string(), bind(vec![corr, chan, 256])),
        ("WEIGHT_SPECTRUM".to_string(), bind(vec![corr, chan, 256])),
    ]);
    bindings.insert(
        "FLAG".to_string(),
        flag_binding.unwrap_or_else(|| bind(tile)),
    );
    main.prepare_write()
        .save_with_bindings(
            TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan),
            &bindings,
        )
        .expect("save multitile");
    path
}

fn build_multitile_ms(root: &std::path::Path) -> std::path::PathBuf {
    build_multitile_ms_with_flag_binding(root, None, None, |_| true)
}

type BatchSnapshot = (
    Vec<u64>,
    Vec<u64>,
    Vec<u64>,
    Vec<u64>,
    Vec<(u32, u32)>,
    Vec<bool>,
    Vec<u32>,
    Vec<u64>,
);

fn drain(
    obs: &Msv2Observation,
    request: &AccessRequest,
    executor: Option<&dyn ReadExecutor>,
) -> (Vec<BatchSnapshot>, casa_observation::IoCounters) {
    let mut traversal = obs.bind_read(request).expect("bind");
    let mut buffers = BatchBuffers::default();
    let mut batches = Vec::new();
    while let Some(event) = traversal.next_with(&mut buffers, executor).expect("next") {
        if let ReadEvent::Batch(batch) = event {
            let vis = batch
                .group
                .values
                .expect("values")
                .iter()
                .map(|v| (v.re.to_bits(), v.im.to_bits()))
                .collect();
            let flg = batch.group.flags.expect("flags").iter().copied().collect();
            let wgt = batch
                .group
                .weights
                .expect("weights")
                .iter()
                .copied()
                .map(f32::to_bits)
                .collect();
            let uvw = batch
                .group
                .uvw
                .expect("uvw")
                .metres()
                .iter()
                .copied()
                .map(f64::to_bits)
                .collect();
            let centroid = batch
                .timing
                .centroid
                .expect("centroid")
                .offsets_s()
                .iter()
                .copied()
                .map(f64::to_bits)
                .collect();
            let interval = (0..batch.samples())
                .map(|s| batch.interval_s(s).expect("interval").to_bits())
                .collect();
            let exposure = (0..batch.samples())
                .map(|s| batch.exposure_s(s).expect("exposure").to_bits())
                .collect();
            batches.push((
                batch
                    .time
                    .offsets_s()
                    .iter()
                    .copied()
                    .map(f64::to_bits)
                    .collect(),
                centroid,
                interval,
                exposure,
                vis,
                flg,
                wgt,
                uvw,
            ));
        }
    }
    (batches, traversal.counters())
}

fn drain_cursor_flags(
    obs: &Msv2Observation,
    request: &AccessRequest,
    allow_packed: bool,
    executor: Option<&dyn ReadExecutor>,
) -> (Vec<Vec<bool>>, bool) {
    let (estimate, resolved) = obs
        .estimate_partition(request, request.partitions[0])
        .expect("estimate");
    let mut cursor = Msv2Cursor::bind(obs, request, estimate, resolved).expect("bind");
    cursor.packed_flags_ok = allow_packed;
    let mut buffers = BatchBuffers::default();
    let mut out = Vec::new();
    loop {
        match cursor.step() {
            Step::Batch => {
                cursor.fill_with(&mut buffers, executor).expect("fill");
                let batch = buffers.batch().expect("batch");
                out.push(batch.group.flags.expect("flags").iter().copied().collect());
            }
            Step::GroupEnd(_) => {}
            Step::End => break,
        }
    }
    (out, cursor.packed_flags_ok)
}

#[cfg(unix)]
#[test]
fn parallel_fill_with_is_bit_identical_to_sequential() {
    let root = tempfile::tempdir().expect("tempdir");
    let path = build_multitile_ms(root.path());
    let obs = Msv2Observation::open(&path).expect("open");
    let entry = &obs.catalogue().partitions[0];
    let roles = Roles {
        values: true,
        flags: true,
        weights: true,
        uvw: true,
        time_centroid: true,
        interval: true,
        exposure: true,
        scan: true,
    };
    let exec = ScopedExecutor(4);
    let first_corr = entry.correlations[0];
    for (correlations, weights) in [
        (
            CorrelationRequest {
                deliver: Deliver::All,
                flags_from: FlagsFrom::Delivered,
            },
            WeightRequest::Stored,
        ),
        (
            CorrelationRequest {
                deliver: Deliver::These(vec![first_corr]),
                flags_from: FlagsFrom::All,
            },
            WeightRequest::InverseSigmaSquared {
                fallback: casa_observation::SigmaFallback::Refuse,
            },
        ),
    ] {
        let request = AccessRequest {
            partitions: vec![casa_observation::PartitionId(0)],
            data_group: "base".to_string(),
            roles,
            weights,
            channels: 0..entry.frequencies_hz.len(),
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations,
            grouping: Grouping::None,
            // Force multiple batches with persistent TileReadSession reuse.
            batch_bytes: 256 << 10,
        };
        let (seq_batches, seq_counters) = drain(&obs, &request, None);
        let (par_batches, par_counters) = drain(&obs, &request, Some(&exec));
        assert!(seq_batches.len() >= 2, "expected multiple batches");
        assert_eq!(par_batches, seq_batches);
        assert_eq!(par_counters.batches, seq_counters.batches);
        assert_eq!(par_counters.decode_units, seq_counters.decode_units);
        assert_eq!(par_counters.read_calls, seq_counters.read_calls);
        assert_eq!(par_counters.delivered_bytes, seq_counters.delivered_bytes);
    }
}

#[cfg(unix)]
#[test]
fn packed_flags_cursor_matches_byte_path_across_modes_slices_and_padded_tiles() {
    let exec = ScopedExecutor(4);
    // Test normal tiled FLAG, padded channel tile (t_chan > nchan), and StandardStMan fallback.
    for (label, flag_binding, padded_tile, expect_packed) in [
        ("tiled_exact", None, None, true),
        ("tiled_padded", None, Some(128), true),
        (
            "standard_fallback",
            Some(ColumnBinding {
                data_manager: DataManagerKind::StandardStMan,
                tile_shape: None,
            }),
            None,
            false,
        ),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        let path =
            build_multitile_ms_with_flag_binding(root.path(), flag_binding, padded_tile, |_| true);
        let obs = Msv2Observation::open(&path).expect("open");
        let entry = &obs.catalogue().partitions[0];
        let nchan = entry.frequencies_hz.len();
        let ncorr = entry.correlations.len();
        let first_corr = entry.correlations[0];
        let last_corr = *entry.correlations.last().expect("corr");

        let mut chan_ranges = Vec::new();
        chan_ranges.push(0..nchan);
        // Byte-aligned sub-range when nchan allows it (step = 8 / gcd(ncorr, 8)).
        let align = 8 / ncorr.min(8);
        if nchan >= align * 3 {
            chan_ranges.push(align..align * 3);
        }
        // Unaligned sub-range fallback check.
        if nchan >= 4 {
            chan_ranges.push(1..nchan - 1);
        }

        let corr_cases = vec![
            CorrelationRequest {
                deliver: Deliver::All,
                flags_from: FlagsFrom::Delivered,
            },
            CorrelationRequest {
                deliver: Deliver::These(vec![first_corr]),
                flags_from: FlagsFrom::All,
            },
            CorrelationRequest {
                deliver: Deliver::These(vec![first_corr, last_corr]),
                flags_from: FlagsFrom::Delivered,
            },
        ];
        for channels in chan_ranges {
            let aligned = (ncorr * channels.start).is_multiple_of(8)
                && (ncorr * channels.len()).is_multiple_of(8);
            for correlations in &corr_cases {
                let request = AccessRequest {
                    partitions: vec![casa_observation::PartitionId(0)],
                    data_group: "base".to_string(),
                    roles: Roles {
                        values: false,
                        flags: true,
                        weights: false,
                        uvw: false,
                        time_centroid: false,
                        interval: false,
                        exposure: false,
                        scan: false,
                    },
                    weights: WeightRequest::Stored,
                    channels: channels.clone(),
                    times: TimeSelection::All,
                    fields: FieldSelection::All,
                    correlations: correlations.clone(),
                    grouping: Grouping::None,
                    batch_bytes: 128 << 10,
                };
                let (byte_seq, _) = drain_cursor_flags(&obs, &request, false, None);
                let (packed_seq, seq_ok) = drain_cursor_flags(&obs, &request, true, None);
                let (packed_par, par_ok) = drain_cursor_flags(&obs, &request, true, Some(&exec));
                assert_eq!(
                    packed_seq, byte_seq,
                    "{label} seq mismatch channels={channels:?} corr={correlations:?}"
                );
                assert_eq!(
                    packed_par, byte_seq,
                    "{label} par mismatch channels={channels:?} corr={correlations:?}"
                );
                if aligned {
                    assert_eq!(seq_ok, expect_packed, "{label} seq packed_flags_ok");
                    assert_eq!(par_ok, expect_packed, "{label} par packed_flags_ok");
                }
            }
        }
    }
}

/// Spreading in place gives what placing from a copy gives, wherever
/// the padding falls.
#[test]
fn spreading_in_place_is_placing() {
    let samples = 9;
    let cases: [&[usize]; 7] = [
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
        &[1, 2, 3, 4, 5, 6, 7, 8],
        &[0, 1, 2, 3, 4, 5, 6, 7],
        &[0, 1, 3, 4, 7, 8],
        &[2, 6],
        &[4],
        &[],
    ];
    for present in cases {
        let source: Vec<i32> = (0..present.len() as i32 * 2).collect();
        let mut placed = Vec::new();
        place(&source, present, samples, 2, -1, &mut placed);
        let mut spread_in_place = source.clone();
        spread(&mut spread_in_place, present, samples, 2, -1);
        assert_eq!(spread_in_place, placed, "{present:?}");
    }
}

#[cfg(unix)]
#[test]
fn selected_weight_layout_is_admitted_once_for_sparse_serial_and_parallel_batches() {
    use casa_observation::PartitionId;

    for layout in ["scalar", "spectral", "alternating"] {
        let root = tempfile::tempdir().expect("root");
        let path = build_multitile_ms_with_flag_binding(root.path(), None, None, |time| {
            layout == "spectral" || (layout == "alternating" && time % 2 == 1)
        });
        let mut obs =
            Msv2Observation::open_for_selection(&path, &Default::default(), &mut |_| Ok(()))
                .expect("survey");
        let id = PartitionId(0);
        let times = obs.grid(id, "base").expect("grid").times_s;
        let mut request = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_string(),
            roles: Roles::ALL,
            weights: WeightRequest::Stored,
            channels: 2..6,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest {
                deliver: Deliver::These(vec![obs.catalogue().partition(id).correlations[0]]),
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        assert!(
            obs.estimate(&request).is_err(),
            "survey must finish before weights"
        );
        let plan = |ms: &Msv2Observation| {
            let mut selection = ms.weight_selection(id, false).expect("column");
            for &time in &times[1..] {
                selection.include_time(ms, time).expect("time");
            }
            vec![selection]
        };
        let mut need = 0;
        let denied = obs.bind_selected_weights(plan(&obs), &mut |bytes| {
            need = bytes;
            Err(ObservationError::OverBudget {
                what: "shape scratch",
                required: bytes,
                budget: bytes - 1,
            })
        });
        assert!(matches!(denied, Err(ObservationError::OverBudget { .. })));
        let before = obs.retained_bytes();
        let held = obs
            .bind_selected_weights(plan(&obs), &mut |bytes| {
                assert!(bytes <= need);
                Ok(())
            })
            .expect("admitted shapes");
        assert!(held <= obs.weight_selection_bytes(id, false));
        assert!(obs.retained_bytes() <= before + held);
        let estimate = obs.estimate(&request).expect("layout");
        let cost = &estimate.partitions[0];
        assert_eq!(
            cost.weights.as_ref().unwrap().per_channel,
            layout != "scalar"
        );
        assert_eq!(cost.io_staging_bytes, cost.decode_lane_bytes);
        let one = cost.held_bytes_per_time();
        request.batch_bytes = one - 1;
        assert!(matches!(
            obs.bind_read(&request),
            Err(ObservationError::InvalidRequest { .. })
        ));
        for admitted in [1, 9] {
            request.batch_bytes = admitted * one;
            let (serial, stats) = drain(&obs, &request, None);
            let (parallel, other) = drain(&obs, &request, Some(&ScopedExecutor(3)));
            assert_eq!(serial, parallel);
            assert_eq!(stats.decode_units, cost.decode_units);
            assert_eq!(stats.decode_units, other.decode_units);
            assert_eq!(stats.batches, times.len().div_ceil(admitted));
            if admitted == 1 {
                assert!(
                    serial[0]
                        .6
                        .iter()
                        .all(|bits| f32::from_bits(*bits).is_nan())
                );
                assert!(serial[0].5.iter().all(|&flag| flag));
            }
        }

        // A new, full selection must replace the excluded first time,
        // including on the fast path which retains no selection at all.
        let mut full = obs.weight_selection(id, false).unwrap();
        for &time in &times {
            full.include_time(&obs, time).unwrap();
        }
        let held = obs
            .bind_selected_weights(vec![full], &mut |_| Ok(()))
            .unwrap();
        if layout != "alternating" {
            assert_eq!(held, 0);
        }
        request.batch_bytes = usize::MAX;
        let (all, io) = drain(&obs, &request, Some(&ScopedExecutor(3)));
        assert!(
            all[0].6[..4]
                .iter()
                .all(|bits| f32::from_bits(*bits).is_finite())
        );
        if layout == "alternating" {
            // Each payload column is read once, plus one scalar
            // weight read for the complete alternating batch.
            assert_eq!(io.read_calls, 6);
        }
    }
}
