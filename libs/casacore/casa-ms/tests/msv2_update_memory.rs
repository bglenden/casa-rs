// SPDX-License-Identifier: LGPL-3.0-or-later
//! An updater holds at most what its session says it does
//! ([`UpdateSession::write_bytes`]), so a pass that writes back can admit
//! it before it writes: creating and seeding `MODEL_DATA`, writing whole
//! cells, and merging masked writes into cells read back, one target and
//! two. With MSv4, exercise many more chunk directories than one window holds.
//!
//! This binary's global allocator counts the live heap; each law compares
//! with the bound the most the heap rises, from just before the updater is
//! bound, above the least it has held since (the values it is given live
//! before). Seeding a created `MODEL_DATA`, while the updater is bound, is
//! held to its own term too: the session's bound is the larger of it and
//! the write's.
//! Taking casacore's write lock drops the read caches of the session's
//! observation, which would otherwise hide what the updater allocates in
//! their place. One test runs the laws one after another: the allocator
//! counts every thread's heap.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use casa_ms::observation_io::{OpenOptions, UpdateSession, open_update};
use casa_observation::{
    AccessRequest, BatchAddress, BatchBuffers, CorrelationRequest, FieldSelection, Grouping,
    PartitionId, PatchValues, ReadEvent, Roles, TimeSelection, UpdateTarget, WeightRequest,
    WritableRole,
};
use casa_simulation::synthetic::{
    Field, ObservationRequest, SpectralSetup, generate_unflagged, tutorial_vla_a_antennas,
};
use ndarray::Array3;
use num_complex::Complex32;

#[global_allocator]
static HEAP: CountingHeap = CountingHeap;

/// The system allocator, counting live bytes and their largest value.
struct CountingHeap;

static LIVE: AtomicU64 = AtomicU64::new(0);
/// The least live heap since the mark.
static FLOOR: AtomicU64 = AtomicU64::new(0);
/// The most the live heap has risen above [`FLOOR`] since the mark.
static RISE: AtomicU64 = AtomicU64::new(0);

fn grow(bytes: u64) {
    let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    RISE.fetch_max(
        live.saturating_sub(FLOOR.load(Ordering::Relaxed)),
        Ordering::Relaxed,
    );
}

fn shrink(bytes: u64) {
    let live = LIVE.fetch_sub(bytes, Ordering::Relaxed) - bytes;
    FLOOR.fetch_min(live, Ordering::Relaxed);
}

/// Start measuring from the live heap.
fn mark() {
    FLOOR.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    RISE.store(0, Ordering::Relaxed);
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
        shrink(layout.size() as u64);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller's contract for `realloc`.
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            grow(new_size as u64);
            shrink(layout.size() as u64);
        }
        moved
    }
}

/// Channels of the fixture's one window.
const CHANNELS: usize = 32;

/// A VLA-A track of `integrations` ten-second integrations of
/// [`CHANNELS`] channels: 351 baseline rows per integration.
fn track(root: &Path, integrations: usize) -> PathBuf {
    std::fs::create_dir_all(root).expect("root");
    let measurement_set = root.join("track.ms");
    let mut request = ObservationRequest::vla_ppdisk(
        root.join("unused.fits"),
        &measurement_set,
        tutorial_vla_a_antennas(),
    );
    request.duration_seconds = 10.0 * integrations as f64;
    request.integration_seconds = 10.0;
    request.predict_model = false;
    request.spectral_windows = vec![SpectralSetup {
        name: "Qband".to_string(),
        start_frequency_hz: 44.0e9,
        channel_width_hz: 2.0e6,
        channel_count: CHANNELS,
    }];
    request.fields = vec![Field {
        name: request.field_name.clone(),
        phase_center_rad: request.phase_center_rad,
    }];
    generate_unflagged(&request).expect("synthesise the MS");
    measurement_set
}

/// Every role of partition 0's `channels`, `times` whole times a batch.
fn request(
    session: &UpdateSession,
    channels: std::ops::Range<usize>,
    times: usize,
) -> AccessRequest {
    let probe = AccessRequest {
        partitions: vec![PartitionId(0)],
        data_group: "base".to_string(),
        roles: Roles::ALL,
        channels,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let held = session
        .observation()
        .estimate(&probe)
        .expect("estimate")
        .partitions[0]
        .held_bytes_per_time();
    AccessRequest {
        batch_bytes: held * times,
        ..probe
    }
}

/// One batch's address and the values written to it.
struct Patch {
    address: BatchAddress,
    values: Array3<Complex32>,
    written: Option<Array3<bool>>,
}

/// Every batch of `request` read through `session`, with values to write
/// to it and, when `masked`, a mask of every other sample's first half of
/// the channels.
fn patches(session: &UpdateSession, request: &AccessRequest, masked: bool) -> Vec<Patch> {
    let mut traversal = session.observation().bind_read(request).expect("bind");
    let mut buffers = BatchBuffers::default();
    let mut patches = Vec::new();
    while let Some(event) = traversal.next(&mut buffers).expect("read") {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let values = batch
            .group
            .values
            .expect("values")
            .mapv(|value| value * 2.0);
        let channels = batch.channel_count();
        let written = masked.then(|| {
            Array3::from_shape_fn(batch.shape(), |(s, c, _)| {
                s.is_multiple_of(2) && c < channels / 2
            })
        });
        patches.push(Patch {
            address: batch.address(),
            values,
            written,
        });
    }
    patches
}

/// How far the heap rose while an updater was bound and wrote.
struct Rise {
    /// While it was bound: preparing the columns, creating and seeding a
    /// `MODEL_DATA` MAIN lacks.
    binding: u64,
    /// While it was bound and wrote every batch.
    writing: u64,
    /// The session's bound ([`UpdateSession::write_bytes`]).
    bound: u64,
}

/// Bind an updater of `targets` over `request` and write `patches` to each
/// target: how far the heap rose, beside the session's bound.
fn measure(
    session: &UpdateSession,
    request: &AccessRequest,
    targets: &[usize],
    patches: &[Patch],
) -> Rise {
    let bound = session.write_bytes(request, targets).expect("bound") as u64;
    mark();
    let mut updater = session.updater(request, targets).expect("updater");
    let binding = RISE.load(Ordering::Relaxed);
    for patch in patches {
        let values: Vec<PatchValues<'_>> = targets
            .iter()
            .map(|_| PatchValues::Visibilities {
                values: patch.values.view(),
                written: patch.written.as_ref().map(|mask| mask.view()),
            })
            .collect();
        updater.write_at(&patch.address, &values).expect("write");
    }
    updater.finish().expect("finish");
    Rise {
        binding,
        writing: RISE.load(Ordering::Relaxed),
        bound,
    }
}

/// What seeding a created `MODEL_DATA` may hold, stated apart from the
/// session's bound, whose larger write term would hide it: a batch of at
/// most the traversal's batch bytes, two of DATA's tiles (the clone's) and
/// the staging every write holds.
fn seeding_bound(path: &Path, request: &AccessRequest) -> u64 {
    let ms = casa_ms::MeasurementSet::open(path).expect("open");
    let tile = ms
        .main_table()
        .array_column_tile_bytes("DATA")
        .expect("DATA's tiles")
        .expect("DATA is tiled");
    (request.batch_bytes.min(64 << 20) + 2 * tile + (1 << 20)) as u64
}

/// The laws, one after another.
#[test]
fn an_msv2_updater_holds_at_most_its_bound() {
    let root = tempfile::tempdir().expect("test root");
    let path = track(&root.path().join("track"), 30);
    let model = UpdateTarget {
        create: true,
        ..UpdateTarget::new("model", WritableRole::Visibilities)
    };
    let corrected = UpdateTarget {
        create: true,
        ..UpdateTarget::new("corrected", WritableRole::Visibilities)
    };
    let mut breaches = Vec::new();
    let mut check = |label: &str, rise: Rise, seeding: Option<u64>| {
        eprintln!(
            "{label}: rose {} bytes binding, {} in all, bound {}",
            rise.binding, rise.writing, rise.bound
        );
        if rise.writing > rise.bound {
            breaches.push(format!(
                "{label}: {} bytes held, {} beyond the bound",
                rise.writing,
                rise.writing - rise.bound
            ));
        }
        if let Some(seeding) = seeding {
            eprintln!("{label}: seeding bound {seeding}");
            if rise.binding > seeding {
                breaches.push(format!(
                    "{label}: seeding held {} bytes, {} beyond its term",
                    rise.binding,
                    rise.binding - seeding
                ));
            }
        }
    };
    {
        // MODEL_DATA created and seeded, then written whole, four times a
        // batch.
        let session = open_update(&path, &OpenOptions::default(), std::slice::from_ref(&model))
            .expect("session");
        let whole = request(&session, 0..CHANNELS, 4);
        let patches = patches(&session, &whole, false);
        let seeding = seeding_bound(&path, &whole);
        check(
            "created and whole",
            measure(&session, &whole, &[0], &patches),
            Some(seeding),
        );
    }
    {
        // The existing MODEL_DATA, masked: half the samples and channels,
        // each cell read and merged.
        let session = open_update(&path, &OpenOptions::default(), std::slice::from_ref(&model))
            .expect("session");
        let whole = request(&session, 0..CHANNELS, 4);
        let patches = patches(&session, &whole, true);
        check(
            "existing and masked",
            measure(&session, &whole, &[0], &patches),
            None,
        );
    }
    {
        // MODEL_DATA and a created CORRECTED_DATA together, a channel window
        // of every batch, ten times a batch.
        let session =
            open_update(&path, &OpenOptions::default(), &[model, corrected]).expect("session");
        let window = request(&session, 4..20, 10);
        let patches = patches(&session, &window, false);
        check(
            "two targets, a window",
            measure(&session, &window, &[0, 1], &patches),
            None,
        );
    }
    {
        use casa_tables::{DataManagerKind, Table, TableOptions};

        let mut main = Table::open(TableOptions::new(&path)).expect("MAIN");
        main.rows().expect("load MAIN before changing storage");
        main.prepare_write()
            .save_with_bindings(
                TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan),
                &Default::default(),
            )
            .expect("store the existing scratch columns in StandardStMan");
    }
    {
        let targets =
            ["model", "corrected"].map(|name| UpdateTarget::new(name, WritableRole::Visibilities));
        let session = open_update(&path, &OpenOptions::default(), &targets).expect("session");
        let window = request(&session, 4..20, 1);
        let patches = patches(&session, &window, true);
        check(
            "existing StandardStMan targets, a masked window",
            measure(&session, &window, &[0, 1], &patches),
            None,
        );
    }
    #[cfg(feature = "msv4")]
    check(
        "MSv4 pending directories",
        many_chunk_directories(root.path()),
        None,
    );
    check_packed_mutation_footprint(root.path(), &mut breaches);
    assert!(breaches.is_empty(), "{breaches:#?}");
}

/// Each visibility chunk has its own directory. Absent chunks also
/// exercise directory creation and the synchronization of their ancestors.
#[cfg(feature = "msv4")]
fn many_chunk_directories(root: &Path) -> Rise {
    use std::fs;
    use std::sync::Arc;
    use zarrs::array::Array;
    use zarrs::filesystem::FilesystemStore;

    let fixture = include_bytes!("fixtures/ms_trial/ms_trial.ps.zarr.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(fixture.as_slice()))
        .unpack(root)
        .unwrap();
    let path = root.join("ms_trial.ps.zarr");
    let dataset = path.join("ms_trial_0");
    // Drop the fixture's cached copies of the original grid.
    for group in [&path, &dataset] {
        let header = group.join("zarr.json");
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&fs::read(&header).unwrap()).unwrap();
        metadata
            .as_object_mut()
            .unwrap()
            .remove("consolidated_metadata");
        fs::write(header, metadata.to_string()).unwrap();
    }
    let variable = dataset.join("VISIBILITY");
    fs::remove_dir_all(variable.join("c")).unwrap();
    let header = variable.join("zarr.json");
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&fs::read(&header).unwrap()).unwrap();
    metadata["chunk_grid"]["configuration"]["chunk_shape"] = serde_json::json!([1, 1, 2, 4]);
    fs::write(header, metadata.to_string()).unwrap();

    let target = UpdateTarget::new("base", WritableRole::Visibilities);
    let session = open_update(&path, &OpenOptions::default(), &[target]).unwrap();
    let request = request(&session, 0..8, 12);
    let mut patches = patches(&session, &request, false);
    assert_eq!(patches.len(), 1);
    let values = &mut patches[0].values;
    for ((s, c, p), value) in values.indexed_iter_mut() {
        *value = Complex32::new(s as f32, (4 * c + p) as f32);
    }
    let rise = measure(&session, &request, &[0], &patches);
    let store = Arc::new(FilesystemStore::new(&path).unwrap());
    let array = Array::open(store, "/ms_trial_0/VISIBILITY").unwrap();
    let written: Vec<Complex32> = array.retrieve_array_subset(&array.subset_all()).unwrap();
    assert_eq!(written, patches[0].values.as_slice().unwrap());
    rise
}

/// Packed selected-row mutation with shared `Arc` `Complex32Grid` and
/// `Complex32Constant` allocates at most one tile buffer and small bookkeeping
/// while persisting multiple columns across multiple batches.
fn check_packed_mutation_footprint(root: &Path, breaches: &mut Vec<String>) {
    use std::sync::Arc;

    use casa_core::PrimitiveType;
    use casa_ms::{
        MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
        MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
        MeasurementSetWriteColumnPlan, MeasurementSetWritePlan, MeasurementSetWriteResources,
        MeasurementSetWriteSession,
    };
    use casa_tables::ColumnSchema;

    let path = track(&root.join("packed_mutation"), 8);
    let mut ms = casa_ms::MeasurementSet::open(&path).expect("open packed MS");
    for name in ["MODEL_DATA", "CORRECTED_DATA"] {
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable(name, PrimitiveType::Complex32, Some(2)),
                None,
            )
            .expect("add scratch column");
    }
    let install_plan = MeasurementSetWritePlan::selected_row_mutation(
        vec![0],
        ["MODEL_DATA", "CORRECTED_DATA"]
            .into_iter()
            .map(|name| MeasurementSetWriteColumnPlan {
                name: name.to_string(),
                bytes_per_row: 512,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: None,
                create_source_column: Some("DATA".to_string()),
            })
            .collect(),
        MeasurementSetWriteResources {
            available_bytes: 1024,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: 0,
        },
    )
    .expect("install plan");
    drop(
        MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, install_plan)
            .expect("install"),
    );

    let rows = ms.row_count();
    let tile_shape = ms
        .main_table()
        .array_column_tile_shape("DATA")
        .expect("tile shape")
        .expect("DATA is tiled");
    let tile_bytes = ms
        .main_table()
        .array_column_tile_bytes("DATA")
        .expect("tile bytes")
        .expect("DATA tile bytes");
    let cell = [tile_shape[0], tile_shape[1]];
    let samples = cell[0] * cell[1];
    let row_bytes = samples * size_of::<Complex32>();
    let batch_budget = (rows / 2) * row_bytes * 3;
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        (0..rows).collect(),
        ["DATA", "CORRECTED_DATA", "MODEL_DATA"]
            .into_iter()
            .map(|name| MeasurementSetWriteColumnPlan {
                name: name.to_string(),
                bytes_per_row: row_bytes,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: Some(tile_shape.clone()),
                create_source_column: None,
            })
            .collect(),
        MeasurementSetWriteResources {
            available_bytes: tile_bytes + batch_budget,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: tile_bytes,
        },
    )
    .expect("packed mutation plan");
    let mut session =
        MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, plan).expect("start");
    let mut write_peak = 0u64;
    let fill = Complex32::new(1.0, 0.5);
    loop {
        let batch_rows = session.next_mutation_rows().expect("next rows").to_vec();
        if batch_rows.is_empty() {
            break;
        }
        let shared = Arc::new(vec![Complex32::new(0.25, -0.5); batch_rows.len() * samples]);
        let batch = MeasurementSetMutationBatch {
            row_indices: batch_rows.clone(),
            columns: vec![
                MeasurementSetMutationColumnBatch {
                    name: "DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: cell,
                        values: Arc::clone(&shared),
                    },
                },
                MeasurementSetMutationColumnBatch {
                    name: "CORRECTED_DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: cell,
                        values: shared,
                    },
                },
                MeasurementSetMutationColumnBatch {
                    name: "MODEL_DATA".to_string(),
                    values: MeasurementSetMutationColumnValues::Complex32Constant {
                        cell_shape: cell,
                        value: fill,
                        row_count: batch_rows.len(),
                    },
                },
            ],
        };
        mark();
        session
            .write_mutation_batch(&mut ms, batch)
            .expect("write packed batch");
        write_peak = write_peak.max(RISE.load(Ordering::Relaxed));
    }
    session.finish_mutation().expect("finish");
    let write_bound = (tile_bytes + 64 * 1024) as u64;
    eprintln!("packed mutation write step: held {write_peak} bytes, bound {write_bound}");
    if write_peak > write_bound {
        breaches.push(format!(
            "packed mutation write held {write_peak} bytes, beyond {write_bound} bound"
        ));
    }
}
