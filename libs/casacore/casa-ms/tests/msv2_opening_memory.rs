// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv2 adapter's memory bounds hold what they say
//! ([`Msv2Observation::opening_bytes`], [`Msv2Observation::pointing_bytes`]),
//! so a caller can admit them before it opens or queries.
//!
//! This binary's global allocator counts the live heap; each law compares a
//! peak beyond the heap live before it with the bound. The tiles and
//! buckets a read loads go to the table layer's caches, which are charged
//! on their own, so each is read once before it is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::observation_io::{Msv2Observation, OpenOptions};
use casa_ms::{MeasurementSet, OptionalMainColumn, SubtableId, build_table_schema};
use casa_observation::{
    AntennaId, Observation, ObservationError, PointingDirection, PointingRequest,
};
use casa_simulation::synthetic::{
    Field, ObservationRequest, generate_unflagged, tutorial_vla_a_antennas,
};

#[global_allocator]
static HEAP: CountingHeap = CountingHeap;

/// The system allocator, counting live bytes and their largest value.
struct CountingHeap;

static LIVE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);

fn grow(bytes: u64) {
    let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

// SAFETY: forwards to `System` with the caller's arguments and adds atomic
// bookkeeping only.
unsafe impl GlobalAlloc for CountingHeap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract for `alloc`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grow(layout.size() as u64);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract for `alloc_zeroed`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grow(layout.size() as u64);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract for `dealloc`.
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size() as u64, Ordering::Relaxed);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let (old, new) = (layout.size() as u64, new_size as u64);
        // SAFETY: the caller's contract for `realloc`.
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if moved != pointer {
                // Old and new were held at once while the block moved.
                PEAK.fetch_max(LIVE.load(Ordering::Relaxed) + new, Ordering::Relaxed);
            }
            if new >= old {
                grow(new - old);
            } else {
                LIVE.fetch_sub(old - new, Ordering::Relaxed);
            }
        }
        moved
    }
}

/// Run `measured`, returning its value and its peak beyond the heap live
/// before it.
fn peak_of<T>(measured: impl FnOnce() -> T) -> (T, u64) {
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    let value = measured();
    (value, PEAK.load(Ordering::Relaxed) - baseline)
}

/// A VLA-A track of `integrations` ten-second integrations towards one
/// field of its own, so `POINTING` holds a row per antenna and integration:
/// 351 baseline rows per integration.
fn pointed_track(root: &Path, integrations: usize) -> PathBuf {
    let measurement_set = root.join("pointed.ms");
    let mut request = ObservationRequest::vla_ppdisk(
        root.join("unused.fits"),
        &measurement_set,
        tutorial_vla_a_antennas(),
    );
    request.duration_seconds = 10.0 * integrations as f64;
    request.integration_seconds = 10.0;
    request.predict_model = false;
    request.fields = vec![Field {
        name: request.field_name.clone(),
        phase_center_rad: request.phase_center_rad,
    }];
    generate_unflagged(&request).expect("synthesise the MS");
    measurement_set
}

/// The laws, one after another: the allocator counts every thread's heap,
/// so this binary holds one test.
#[test]
fn the_msv2_adapter_holds_at_most_its_bounds() {
    let root = tempfile::tempdir().expect("test root");
    opening_and_pointing_hold_at_most_their_bounds(&root.path().join("regular"));
    adaptive_grids_fit_the_opening_grant(&root.path().join("adaptive"));
    long_observing_modes_fit_the_last_accepted_grant(root.path());
    an_opening_beyond_its_budget_is_refused_before_its_grids(&root.path().join("jittered"));
    partially_filled_tree_nodes_fit_their_bound();
    many_small_partitions_fit_the_retained_charge(&root.path().join("partitions"));
    first_row_lookup_allocates_nothing(&root.path().join("first-row"));
    spectral_mask_probe_fits_its_grant(&root.path().join("spectral-mask"));
    spectral_content_checks_fit_the_opening_grant(&root.path().join("spectral-content"));
}

/// A computed width uses a single admitted flag cell. Refusal must precede
/// decoding even when the first row of the later group is substantially wider.
fn spectral_mask_probe_fits_its_grant(root: &Path) {
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    std::fs::create_dir(root).unwrap();
    for (manager, bitflags) in [
        (DataManagerKind::StandardStMan, false),
        (DataManagerKind::IncrementalStMan, false),
        (DataManagerKind::StManAipsIO, false),
        (DataManagerKind::TiledShapeStMan, false),
        (DataManagerKind::TiledShapeStMan, true),
    ] {
        let path = root.join(format!("{manager:?}-{bitflags}"));
        let mut columns = vec![
            ColumnSchema::scalar("CUT", PrimitiveType::Int32),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
            ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
        ];
        if bitflags {
            columns.push(ColumnSchema::array_variable(
                "SIGMA_SPECTRUM",
                PrimitiveType::Float32,
                Some(2),
            ));
            columns.push(ColumnSchema::array_variable(
                "BITS",
                PrimitiveType::Int32,
                Some(2),
            ));
        }
        let mut source = Table::with_schema(TableSchema::new(columns).unwrap());
        let stored = if bitflags {
            source
                .bind_taql_column(
                    "SIGMA_SPECTRUM",
                    "array(1.,2,ntrue(BITS > CUT) + nfalse(BITS > CUT))",
                )
                .unwrap();
            source.bind_bitflags_column("FLAG", "BITS", 4, 1).unwrap();
            "BITS"
        } else {
            "FLAG"
        };
        source
            .bind_taql_column(
                "WEIGHT_SPECTRUM",
                "array(1.0, 2, nfalse(FLAG) + ntrue(FLAG))",
            )
            .unwrap();
        let width = 1 << 20;
        for n in [8, width] {
            let flags = if bitflags {
                ArrayValue::Int32(ArrayD::from_elem(IxDyn(&[2, n]), 1))
            } else {
                ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[2, n]), false))
            };
            source
                .add_row(RecordValue::new(vec![
                    RecordField::new(stored, Value::Array(flags)),
                    RecordField::new("CUT", Value::Scalar(ScalarValue::Int32(i32::from(n == 8)))),
                ]))
                .unwrap();
        }
        let bindings = std::collections::HashMap::from([(
            stored.to_owned(),
            casa_tables::ColumnBinding {
                data_manager: manager,
                tile_shape: Some(vec![2, 1024, 1]),
            },
        )]);
        source
            .save_with_bindings(
                TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan),
                &bindings,
            )
            .unwrap();
        drop(source);
        let table = Table::open(TableOptions::new(&path)).unwrap();
        let check = |name: &str| {
            let column = table.column_accessor(name).unwrap();
            let (denied, before) = peak_of(|| column.probe_taql_array_content(1, &mut Err));
            let Err(casa_tables::ArrayProbeError::Refused(required)) = denied else {
                panic!("expected a refused mask probe, got {denied:?}")
            };
            assert!(
                before < width as u64,
                "{manager:?} staged {before} bytes before admission"
            );
            let mut requests = 0;
            let (accepted, peak) = peak_of(|| {
                column.probe_taql_array_content(1, &mut |bytes| {
                    requests += 1;
                    assert_eq!(bytes, required);
                    Ok::<_, ()>(())
                })
            });
            assert_eq!(requests, 1);
            assert_eq!(accepted.unwrap(), Some(true));
            eprintln!(
                "{manager:?} {stored} {name} mask probe: before admission {before}, peak {peak}, grant {required}"
            );
            assert!(peak <= required as u64);
        };
        check("WEIGHT_SPECTRUM");
        if bitflags {
            check("SIGMA_SPECTRUM");
        }
    }
}

fn spectral_content_checks_fit_the_opening_grant(root: &Path) {
    std::fs::create_dir(root).expect("fixture directory");
    let path = pointed_track(root, 2);
    let mut ms = MeasurementSet::open(&path).expect("edit fixture");
    let observation = ms.subtable_mut(SubtableId::Observation).unwrap();
    let row = observation.row_accessor().row(0).unwrap().clone();
    observation.add_row(row).unwrap();
    let definition = build_table_schema(&[*OptionalMainColumn::WeightSpectrum.column_def()])
        .unwrap()
        .column("WEIGHT_SPECTRUM")
        .unwrap()
        .clone();
    let main = ms.main_table_mut();
    main.add_column(definition, None).unwrap();
    main.row_accessor_mut()
        .set_cell(
            0,
            "WEIGHT_SPECTRUM",
            Value::Array(ArrayValue::Float32(ndarray::ArrayD::zeros(vec![2, 0]))),
        )
        .unwrap();
    let first_later_row = main.row_count() / 2;
    for row in first_later_row..main.row_count() {
        main.row_accessor_mut()
            .set_cell(row, "OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(1)))
            .unwrap();
    }
    // The second observation has a large stored cell. Opening only checks
    // whether it holds data; a later batch is responsible for reading it.
    main.row_accessor_mut()
        .set_cell(
            first_later_row,
            "WEIGHT_SPECTRUM",
            Value::Array(ArrayValue::Float32(ndarray::ArrayD::from_elem(
                vec![2, 1 << 20],
                1.0,
            ))),
        )
        .unwrap();
    let standard = root.join("spectral.ms");
    ms.save_as_standard(&standard)
        .expect("save both cell shapes");
    drop(ms);

    let (observation, peak) = peak_of(|| {
        let mut granted = 0;
        let mut refused = None;
        let opened = Msv2Observation::open_granted(
            &standard,
            &OpenOptions::default(),
            &mut budget_grant(usize::MAX, &mut granted, &mut refused),
        )
        .expect("open the two observations");
        (opened, granted)
    });
    let (opened, granted) = observation;
    let partitions = &opened.catalogue().partitions;
    assert_eq!(partitions.len(), 2);
    assert_eq!(partitions[0].data_groups[0].weights, "WEIGHT");
    assert_eq!(partitions[1].data_groups[0].weights, "WEIGHT_SPECTRUM");
    eprintln!("wide spectral content probe: opening held {peak} bytes and asked for {granted}");
    assert!(
        peak <= granted as u64,
        "opening held {peak} bytes and asked for {granted}"
    );
}

/// Looking up a physical row borrows the admitted index, even when the
/// DATA_DESCRIPTION table contains many unused entries.
fn first_row_lookup_allocates_nothing(root: &Path) {
    std::fs::create_dir(root).expect("fixture directory");
    let path = pointed_track(root, 2);
    let mut ms = MeasurementSet::open(&path).expect("edit fixture");
    let table = ms
        .subtable_mut(casa_ms::SubtableId::DataDescription)
        .expect("DATA_DESCRIPTION");
    let row = table
        .row_accessor()
        .row(0)
        .expect("first description")
        .clone();
    for _ in 0..1024 {
        table.add_row(row.clone()).expect("unused description");
    }
    ms.save().expect("save fixture");
    drop(ms);
    let opened = Msv2Observation::open(&path).expect("open fixture");
    let id = opened.catalogue().partition_ids()[0];
    let grid = opened.grid(id, "base").expect("grid");
    let time = grid.times_s[0];
    let (row, held) = peak_of(|| {
        std::hint::black_box(opened.first_main_row_at_time(id, std::hint::black_box(time)))
    });
    assert_eq!(row, Some(0));
    assert_eq!(held, 0, "first-row lookup allocated {held} bytes");
}

/// Fixed-size maps with different insertion and removal histories exercise
/// small roots and partially filled nodes, rather than assuming full leaves.
fn partially_filled_tree_nodes_fit_their_bound() {
    for count in [1_u32, 2, 5, 6, 11, 12, 27, 64, 256, 1024] {
        let before = LIVE.load(Ordering::Relaxed);
        let mut map: std::collections::BTreeMap<u32, [usize; 6]> =
            (0..count).map(|key| (key, [key as usize; 6])).collect();
        for removed in [false, true] {
            if removed {
                for key in (0..count).step_by(2) {
                    map.remove(&key);
                }
            }
            let held = LIVE.load(Ordering::Relaxed).saturating_sub(before);
            let bound = casa_core::memory::btree_node_bytes::<u32, [usize; 6]>(map.len().max(1));
            assert!(
                held <= bound as u64,
                "{count} entries, removed {removed}: {held} > {bound}"
            );
        }
    }
}

/// Ten thousand default-scheme partitions, each with a two-antenna receptor
/// map, exposed an undercharge hidden by large maps and subtable slack.
fn many_small_partitions_fit_the_retained_charge(root: &Path) {
    std::fs::create_dir(root).expect("partition fixture directory");
    let path = root.join("many.ms");
    let mut antennas = tutorial_vla_a_antennas();
    antennas.truncate(2);
    let mut request = ObservationRequest::vla_ppdisk(root.join("unused.fits"), &path, antennas);
    request.duration_seconds = 10_000.0;
    request.integration_seconds = 1.0;
    request.predict_model = false;
    request.allow_below_elevation_limit = true;
    request.row_workers = Some(1);
    generate_unflagged(&request).expect("small-baseline track");
    let mut ms = MeasurementSet::open(&path).expect("edit partitions");
    for id in [
        casa_ms::SubtableId::Observation,
        casa_ms::SubtableId::DataDescription,
    ] {
        let table = ms.subtable_mut(id).expect("partition subtable");
        let row = table.row_accessor().row(0).expect("first row").clone();
        for _ in 1..100 {
            table.add_row(row.clone()).expect("copy entity");
        }
    }
    for row in 0..ms.row_count() {
        for (column, value) in [("OBSERVATION_ID", row / 100), ("DATA_DESC_ID", row % 100)] {
            ms.main_table_mut()
                .cell_accessor_mut(row, column)
                .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Int32(value as i32))))
                .expect("partition key");
        }
    }
    ms.save().expect("save partitions");
    drop(ms);
    drop(Msv2Observation::open(&path).expect("warm opening"));
    let before = LIVE.load(Ordering::Relaxed);
    let opened = Msv2Observation::open(&path).expect("measured opening");
    let retained = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    assert_eq!(opened.catalogue().partitions.len(), 10_000);
    let charged = opened.retained_bytes();
    assert!(
        retained <= charged as u64,
        "many partitions retain {retained} bytes, charged {charged}"
    );
}

/// A grant that refuses a total beyond `budget`, recording the largest
/// total it granted and the total it last refused.
fn budget_grant<'a>(
    budget: usize,
    granted: &'a mut usize,
    refused: &'a mut Option<usize>,
) -> impl FnMut(usize) -> Result<(), ObservationError> + 'a {
    move |total| {
        if total > budget {
            *refused = Some(total);
            return Err(ObservationError::OverBudget {
                what: "the opening",
                required: total,
                budget,
            });
        }
        *granted = (*granted).max(total);
        Ok(())
    }
}

/// Opening a track holds at most [`Msv2Observation::opening_bytes`], and
/// granted ([`Msv2Observation::open_granted`]) at most what it asked for;
/// a pointing query under [`Msv2Observation::pointing_bytes`] is answered
/// and holds at most it.
fn opening_and_pointing_hold_at_most_their_bounds(root: &Path) {
    std::fs::create_dir(root).expect("a fixture directory");
    let path = pointed_track(root, 120);
    let rows = MeasurementSet::open(&path).expect("open").row_count();
    let bound = Msv2Observation::opening_bytes(rows);
    // One opening loads what the table layer caches.
    drop(Msv2Observation::open(&path).expect("open"));
    let before = LIVE.load(Ordering::Relaxed);
    let (opened, opening) = peak_of(|| Msv2Observation::open(&path).expect("open"));
    let retained = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    assert!(
        retained <= opened.retained_bytes() as u64,
        "the open observation retains {retained} bytes, beyond its {}-byte charge",
        opened.retained_bytes()
    );
    eprintln!("opening {rows} rows: peak {opening} bytes, bound {bound}");
    assert!(
        opening <= bound as u64,
        "opening held {opening} bytes, beyond {bound}"
    );
    let ((granted, asked), held) = peak_of(|| {
        let (mut asked, mut refused) = (0, None);
        let granted = Msv2Observation::open_granted(
            &path,
            &OpenOptions::default(),
            &mut budget_grant(usize::MAX, &mut asked, &mut refused),
        );
        (granted, asked)
    });
    eprintln!("opening granted asked for {asked} bytes and held {held}");
    granted.expect("an opening granted");
    assert!(
        held <= asked as u64,
        "the opening held {held} bytes, beyond the {asked} it asked for"
    );

    let budget = opened.pointing_bytes().expect("pointing bytes");
    let id = opened.catalogue().partition_ids()[0];
    let request = PointingRequest {
        partition: id,
        direction: PointingDirection::Beam,
        antennas: (0..opened.catalogue().antennas.len() as u32)
            .map(AntennaId)
            .collect(),
        times: f64::MIN..=f64::MAX,
        budget_bytes: budget,
    };
    drop(opened.pointing(&request).expect("warm"));
    let (series, query) = peak_of(|| opened.pointing(&request).expect("within its bound"));
    eprintln!(
        "a query of every POINTING row: peak {query} bytes, bound {budget}, series {}",
        series.held_bytes()
    );
    assert!(
        query <= budget as u64,
        "the query held {query} bytes, beyond {budget}"
    );
    assert!(series.held_bytes() <= budget);
    drop(series);

    drop(opened.aw_pointing(&request).expect("warm AW coverage"));
    let (series, query) = peak_of(|| opened.aw_pointing(&request).expect("within its bound"));
    eprintln!(
        "a query of every POINTING row with AW coverage: peak {query} bytes, bound {budget}, series {}",
        series.held_bytes()
    );
    assert!(
        query <= budget as u64,
        "AW pointing held {query} bytes, beyond {budget}"
    );
    assert!(series.held_bytes() <= budget);
}

/// A second scan holds one baseline at every other time. It creates
/// padding in the original scan and a second grid without changing TIME.
fn adaptive_grids_fit_the_opening_grant(root: &Path) {
    std::fs::create_dir(root).expect("fixture directory");
    let path = pointed_track(root, 120);
    let mut ms = MeasurementSet::open(&path).expect("edit fixture");
    let rows = ms.row_count();
    let main = ms.main_table_mut();
    main.fill_column_range(
        "SCAN_NUMBER",
        casa_tables::RowRange::new(0, rows),
        Value::Scalar(ScalarValue::Int32(1)),
    )
    .expect("one initial scan");
    for row in (1..rows).step_by(2 * 351) {
        main.row_accessor_mut()
            .set_cell(row, "SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(2)))
            .expect("scan");
    }
    ms.save().expect("save");
    drop(ms);
    drop(Msv2Observation::open(&path).expect("warm opening"));

    let mut asked = 0;
    let mut refused = None;
    let (opened, held) = peak_of(|| {
        Msv2Observation::open_granted(
            &path,
            &OpenOptions::default(),
            &mut budget_grant(usize::MAX, &mut asked, &mut refused),
        )
        .expect("admitted opening")
    });
    assert_eq!(opened.catalogue().partitions.len(), 2);
    eprintln!("opening with an adaptive split: peak {held} bytes, grant {asked}");
    assert!(
        held <= asked as u64,
        "the split held {held} bytes, granted {asked}"
    );
}

/// A common long mode must fit the last accepted grant even if opening
/// refuses its next increase as scan intents or partition metadata grow.
fn long_observing_modes_fit_the_last_accepted_grant(root: &Path) {
    let peaks = ["SCAN_NUMBER", "PROCESSOR_ID"].map(|column| {
        let (peak, accepted) = refuse_long_observing_modes(root, column);
        (column, peak, accepted)
    });
    for (column, peak, accepted) in peaks {
        assert!(
            peak <= accepted as u64,
            "{column}: peak {peak} exceeded last accepted grant {accepted}"
        );
    }
}

fn refuse_long_observing_modes(root: &Path, split_column: &str) -> (u64, usize) {
    const SPLITS: usize = 128;
    const BUDGET: usize = 8 << 20;
    let directory = root.join(split_column);
    std::fs::create_dir(&directory).expect("fixture directory");
    let path = pointed_track(&directory, 1);
    let long_intent = "LONG_".repeat(26_214);
    let mode = format!(" TARGET#ON_SOURCE, {long_intent},, TARGET#ON_SOURCE ");
    let mut ms = MeasurementSet::open(&path).expect("edit fixture");
    ms.subtable_mut(casa_ms::SubtableId::State)
        .expect("STATE")
        .row_accessor_mut()
        .set_cell(
            0,
            "OBS_MODE",
            Value::Scalar(ScalarValue::String(mode.clone())),
        )
        .expect("common observing mode");
    let main = ms.main_table_mut();
    for row in 0..main.row_count() {
        main.row_accessor_mut()
            .set_cell(row, "STATE_ID", Value::Scalar(ScalarValue::Int32(0)))
            .expect("common state");
        main.row_accessor_mut()
            .set_cell(
                row,
                split_column,
                Value::Scalar(ScalarValue::Int32((row % SPLITS) as i32)),
            )
            .expect("split key");
    }
    ms.save().expect("save");
    drop(ms);

    let warm = Msv2Observation::open(&path).expect("warm opening");
    assert_eq!(warm.catalogue().partitions.len(), SPLITS);
    for id in warm.catalogue().partition_ids() {
        assert_eq!(warm.obs_mode(id), mode);
    }
    let scans = &warm.catalogue().scans;
    assert_eq!(
        scans.len(),
        if split_column == "SCAN_NUMBER" {
            SPLITS
        } else {
            1
        }
    );
    assert!(
        scans
            .iter()
            .all(|scan| scan.intents == [long_intent.as_str(), "TARGET#ON_SOURCE"])
    );
    drop(warm);

    let mut accepted = 0;
    let mut refused = None;
    let (result, peak) = peak_of(|| {
        Msv2Observation::open_granted(
            &path,
            &OpenOptions::default(),
            &mut budget_grant(BUDGET, &mut accepted, &mut refused),
        )
    });
    eprintln!(
        "{split_column}: peak {peak}, accepted {accepted}, refused {refused:?}, budget {BUDGET}"
    );
    let Err(ObservationError::OverBudget {
        required,
        budget: BUDGET,
        ..
    }) = result
    else {
        panic!("{split_column}: expected bounded opening to refuse");
    };
    assert_eq!(refused, Some(required));
    assert!(accepted > 0 && accepted <= BUDGET && required > BUDGET);
    (peak, accepted)
}

/// A track whose times differ by baseline group (every 50 rows) fills each
/// time of its grid with 50 baselines of 351: the first pass fits the
/// opening's budget and its grids, seven times its rows' cells, do not, so
/// they are refused before they are allocated, and opening holds at most
/// that budget but for the catalogue it read first.
fn an_opening_beyond_its_budget_is_refused_before_its_grids(root: &Path) {
    std::fs::create_dir(root).expect("a fixture directory");
    let path = pointed_track(root, 120);
    let mut ms = MeasurementSet::open(&path).expect("open");
    let rows = ms.row_count();
    let times = ms
        .main_table()
        .column_accessor("TIME")
        .and_then(|column| column.scalar_cells_owned_for_rows(&(0..rows).collect::<Vec<_>>()))
        .expect("TIME");
    for (row, time) in times.into_iter().enumerate() {
        let Some(ScalarValue::Float64(time)) = time else {
            panic!("TIME of row {row} is {time:?}");
        };
        ms.main_table_mut()
            .row_accessor_mut()
            .set_cell(
                row,
                "TIME",
                Value::Scalar(ScalarValue::Float64(time + (row / 50) as f64 * 1.0e-6)),
            )
            .expect("TIME");
    }
    ms.save().expect("save");
    drop(ms);
    let grids = rows.div_ceil(50) * 351 * size_of::<u32>();
    let budget = Msv2Observation::opening_bytes(rows);
    let open = |granted: &mut usize, refused: &mut Option<usize>| {
        Msv2Observation::open_granted(
            &path,
            &OpenOptions::default(),
            &mut budget_grant(budget, granted, refused),
        )
    };
    drop(open(&mut 0, &mut None));
    let (mut granted, mut refused) = (0, None);
    let (opened, held) = peak_of(|| open(&mut granted, &mut refused));
    eprintln!(
        "a jittered opening: peak {held} bytes, budget {budget}, granted {granted}, refused \
         {refused:?}, grids {grids}"
    );
    assert!(
        matches!(opened, Err(ObservationError::OverBudget { .. })),
        "{:?}",
        opened.err()
    );
    // The first pass was granted; the total refused holds the grids.
    let refused = refused.expect("a refused total");
    assert!(granted <= budget && refused > budget && refused >= grids);
    // The tables and catalogue, asked for first, are in the budget.
    assert!(
        held <= budget as u64,
        "the refused opening held {held} bytes, beyond its budget of {budget}"
    );
}
