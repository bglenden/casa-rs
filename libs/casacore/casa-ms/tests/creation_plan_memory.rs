// SPDX-License-Identifier: LGPL-3.0-or-later
//! A creation plan holds what it admits ([`CreationPlan::charges`]):
//! making it holds at most its planning charge, and writing it at most its
//! writing charge beyond what the plan keeps, for eight inputs of three
//! data groups with their pointing; for `HISTORY` rows of megabytes, an
//! input whose names and schedule are long strings, a long track's
//! `POINTING`, and an MSv4 input. A batch that cannot hold one integration
//! is refused, and so is a budget one byte below the least the plan is
//! made with, or `HISTORY` rows beyond the budget, each holding at most
//! its budget and leaving nothing behind.
//!
//! This binary's global allocator counts the live heap; each law compares
//! a peak beyond the heap live before it with the charge. The tiles and
//! buckets a read loads go to the table layer's shared cache, which is
//! charged on its own, so the law gives it no budget, and the inputs are
//! read once before anything is measured.

#[path = "common/creation_plan.rs"]
mod creation_plan;
#[path = "../../../../dev/casa-test-support/fixtures/counting_heap.rs"]
mod heap;
use creation_plan::{ALLOWANCE, holds_its_charges, options, plan, track};

use std::path::{Path, PathBuf};

#[cfg(feature = "msv4")]
#[path = "creation_memory_cases/msv4_estimate.rs"]
mod msv4_estimate;

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::observation_io::creation::{CreationInput, CreationOptions, CreationPlan, HistoryRow};
use casa_ms::{MeasurementSet, SubtableId};
use casa_observation::ObservationError;
use casa_simulation::synthetic::{
    Field, ObservationRequest, generate_unflagged, tutorial_vla_a_antennas,
};

/// Inputs.
const INPUTS: usize = 8;

/// Ten-second integrations of each input.
const INTEGRATIONS: usize = 6;

/// Ten-second integrations of the long track: twenty times an input's
/// `POINTING`.
const LONG_TRACK: usize = 120;

fn peak_of<T>(work: impl FnOnce() -> T) -> (T, u64) {
    let (value, peak, _) = heap::measure(work);
    (value, peak)
}

/// Input `index`: a track of [`INTEGRATIONS`] integrations of 32 channels
/// (16 for an odd `index`), `index` minutes after the first; alternate
/// inputs have another cell shape, so the MAIN writers' rows change cube at
/// every input.
fn input(root: &Path, index: usize) -> PathBuf {
    let channels = if index.is_multiple_of(2) { 32 } else { 16 };
    track(
        root,
        &format!("input{index}"),
        (60.0 * index as f64, INTEGRATIONS, channels),
    )
}

/// An input whose observing session states long strings: a project, an
/// observer and a `SCHEDULE` line of 1 MiB each, each spanning 33 string
/// buckets of 32 KiB.
fn stated(root: &Path) -> PathBuf {
    let path = track(root, "stated", (0.0, INTEGRATIONS, 32));
    let mut ms = MeasurementSet::open(&path).expect("ms");
    let observation = ms
        .subtable_mut(SubtableId::Observation)
        .expect("OBSERVATION");
    let text = |length: usize| "s".repeat(length);
    let lines = |lines: Vec<String>| {
        let count = lines.len();
        Value::Array(ArrayValue::String(
            ndarray::ArrayD::from_shape_vec(vec![count], lines).expect("lines"),
        ))
    };
    for (column, value) in [
        ("PROJECT", Value::Scalar(ScalarValue::String(text(1 << 20)))),
        (
            "OBSERVER",
            Value::Scalar(ScalarValue::String(text(1 << 20))),
        ),
        ("SCHEDULE", lines(vec![text(1 << 20)])),
    ] {
        observation
            .row_accessor_mut()
            .set_cell(0, column, value)
            .unwrap_or_else(|error| panic!("{column}: {error}"));
    }
    ms.save().expect("save");
    path
}

/// Actual CASA metadata, with large opaque model and pointing strings.
fn stored_metadata(root: &Path) -> PathBuf {
    let directory = root.join("stored-metadata");
    std::fs::create_dir_all(&directory).expect("directory");
    tar::Archive::new(flate2::read::GzDecoder::new(
        &include_bytes!("fixtures/concat/concat_inputs.tar.gz")[..],
    ))
    .unpack(&directory)
    .expect("fixture");
    let path = directory.join("twelve.ms");
    let mut ms = MeasurementSet::open(&path).expect("ms");
    let text = |length: usize| "m".repeat(length);
    let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
    assert!(pointing.row_count() > 0);
    pointing
        .row_accessor_mut()
        .set_cell(0, "NAME", Value::Scalar(ScalarValue::String(text(1 << 20))))
        .expect("long pointing name");
    let source = ms.subtable_mut(SubtableId::Source).expect("SOURCE");
    source
        .row_accessor_mut()
        .set_cell(
            0,
            "SOURCE_MODEL",
            Value::Record(casa_core::RecordValue::new(vec![
                casa_core::RecordField::new(
                    "message",
                    Value::Scalar(ScalarValue::String(text(2 << 20))),
                ),
            ])),
        )
        .expect("large source model");
    ms.save().expect("save");
    path
}

/// A plan over `inputs` at `destination` under `options` is refused, having
/// held at most its budget; the refusal.
fn refused_within_budget(
    inputs: &[CreationInput],
    destination: &Path,
    options: &CreationOptions,
) -> ObservationError {
    let (refused, held) = peak_of(|| plan(inputs, destination, options).err());
    let refused = refused.expect("refused");
    eprintln!(
        "refused under budget {}: held {held}: {refused}",
        options.memory_bytes
    );
    assert!(
        held <= options.memory_bytes as u64 + ALLOWANCE,
        "a refused plan held {held} bytes, beyond its budget of {}",
        options.memory_bytes
    );
    nothing_left(destination);
    refused
}

/// Nothing a refused plan made is left beside its destination.
fn nothing_left(destination: &Path) {
    assert!(!destination.exists(), "{}", destination.display());
    let parent = destination.parent().expect("a parent");
    let name = destination.file_name().expect("a name").to_string_lossy();
    let left: Vec<_> = std::fs::read_dir(parent)
        .expect("the parent")
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|entry| entry.contains(name.as_ref()))
        .collect();
    assert!(left.is_empty(), "left beside the destination: {left:?}");
}

/// `rows` `HISTORY` rows, each message `bytes` long.
fn history(rows: usize, bytes: usize) -> Vec<HistoryRow> {
    let row = HistoryRow {
        time_s: 5.0e9,
        observation: 0,
        message: "h".repeat(bytes),
        priority: "NORMAL".to_string(),
        origin: "concat".to_string(),
        application: "casa-rs".to_string(),
        parameters: vec!["vis=['a.ms']".to_string()],
        command: Vec::new(),
    };
    vec![row; rows]
}

/// The laws, one after another: the allocator counts every thread's heap,
/// so this binary holds one test.
#[test]
fn a_creation_plan_holds_what_it_admits() {
    casa_tables::set_table_cache_budget_bytes(0);
    let root = tempfile::tempdir().expect("test root");
    let inputs: Vec<CreationInput> = (0..INPUTS)
        .map(|index| CreationInput::new(input(root.path(), index)))
        .collect();
    let destination = root.path().join("created.ms");
    let generous = 1 << 30;
    // The first plan and write load what the table layer caches.
    let warm = |inputs: &[CreationInput]| {
        plan(inputs, &destination, &options(1 << 24, generous))
            .and_then(CreationPlan::write)
            .expect("warm");
        std::fs::remove_dir_all(&destination).expect("remove the output");
    };
    warm(&inputs);

    let integration =
        holds_its_charges(&inputs, &destination, &options(1 << 24, generous)).integration;

    // One integration of every group is the least batch: one byte less is
    // refused, not rounded up.
    let refused = refused_within_budget(&inputs, &destination, &options(integration - 1, generous));
    assert!(
        matches!(refused, ObservationError::OverBudget { required, .. } if required == integration),
        "{refused:?}"
    );
    let at_one = holds_its_charges(&inputs, &destination, &options(integration, generous));
    assert_eq!(at_one.batch, integration, "a batch of one integration");

    // The least budget plans and writes within its charges; one byte less
    // is refused before anything is written.
    let least = at_one.least;
    let charges = holds_its_charges(&inputs, &destination, &options(integration, least));
    assert_eq!(charges.least, least);
    let refused = refused_within_budget(&inputs, &destination, &options(integration, least - 1));
    assert!(
        matches!(refused, ObservationError::OverBudget { .. }),
        "{refused:?}"
    );

    // HISTORY rows are charged as the plan keeps them and as writing holds
    // them, 4 MiB of messages in many rows or in one; rows beyond the
    // budget are refused before they are copied.
    let with_history = |(rows, bytes): (usize, usize), memory_bytes: usize| CreationOptions {
        history: history(rows, bytes),
        ..options(integration, memory_bytes)
    };
    for rows in [(256, 16 << 10), (1, 4 << 20)] {
        holds_its_charges(&inputs, &destination, &with_history(rows, generous));
    }
    let message = 8 << 20;
    let heavy = with_history((1, message), least + (1 << 20));
    let refused = refused_within_budget(&inputs, &destination, &heavy);
    assert!(
        matches!(refused, ObservationError::OverBudget { .. }),
        "{refused:?}"
    );
    let (_, held) = peak_of(|| plan(&inputs, &destination, &heavy).err());
    assert!(
        held < message as u64,
        "a refused HISTORY was copied: {held} bytes"
    );

    // Long strings are charged at their lengths.
    let stated = [CreationInput::new(stated(root.path())), inputs[1].clone()];
    warm(&stated);
    holds_its_charges(&stated, &destination, &options(1 << 24, generous));

    // Opaque source-model records and pointing names are admitted before
    // their copies and their serialized output are allocated.
    let stored = [CreationInput::new(stored_metadata(root.path()))];
    warm(&stored);
    holds_its_charges(&stored, &destination, &options(1 << 24, generous));

    // A long track's POINTING is read, not kept.
    let long = [CreationInput::new(track(
        root.path(),
        "long",
        (0.0, LONG_TRACK, 16),
    ))];
    warm(&long);
    holds_its_charges(&long, &destination, &options(1 << 24, generous));

    // A preserved MSv2 with 20,000 POINTING rows streams in bounded memory
    // rather than retaining ~2.3 KB/row in table records (#950).
    let heavy_pointing = [CreationInput::new(heavy_pointing_track(root.path()))];
    warm(&heavy_pointing);
    let integration =
        holds_its_charges(&heavy_pointing, &destination, &options(1 << 24, generous)).integration;
    let at_min_batch = holds_its_charges(
        &heavy_pointing,
        &destination,
        &options(integration, generous),
    );
    // Persistent `TileReadSession` staging across concurrent data-group cursors
    // (`Sizing::staging()`) adds ~12.6 MiB beyond the raw integration batch,
    // still well below the ~46 MB `#950` POINTING-row leak.
    assert!(
        at_min_batch.least < 24_000 * 1_024,
        "20,000 POINTING rows exceeded streamed least budget: {}",
        at_min_batch.least
    );
    holds_its_charges(
        &heavy_pointing,
        &destination,
        &options(integration, at_min_batch.least),
    );

    interleaved_multi_shape_holds_its_charges_and_scales_boundedly(root.path());

    #[cfg(feature = "msv4")]
    msv4_estimate::holds_batch_estimate_workspace(root.path());
}

/// Multi-input MSv2s with interleaved heterogeneous spectral-window shapes
/// (`[32, 8, 8, 8]` channels) and interleaved fields hold their admitted
/// `kept`, `planning`, and `writing` charges at generous, minimum-batch, and
/// `least` budgets, and scaling the row count 4× keeps streaming memory
/// bounded by the admitted charge.
fn interleaved_multi_shape_holds_its_charges_and_scales_boundedly(root: &Path) {
    let make = |name: &str, offset_s: f64, integrations: usize| {
        let path = root.join(format!("{name}.ms"));
        let mut request = ObservationRequest::vla_ppdisk(
            root.join("unused.fits"),
            &path,
            tutorial_vla_a_antennas()[..8].to_vec(),
        );
        request.start_time_mjd_seconds += offset_s;
        request.duration_seconds = 10.0 * integrations as f64;
        request.integration_seconds = 10.0;
        request.predict_model = false;
        request.allow_below_elevation_limit = true;
        request.fields = vec![
            Field {
                name: "F0".into(),
                phase_center_rad: request.phase_center_rad,
            },
            Field {
                name: "F1".into(),
                phase_center_rad: [
                    request.phase_center_rad[0] + 0.01,
                    request.phase_center_rad[1],
                ],
            },
        ];
        request.spectral_windows = [32usize, 8, 8, 8]
            .iter()
            .enumerate()
            .map(|(i, &ch)| casa_simulation::synthetic::SpectralSetup {
                name: format!("SPW{i}"),
                start_frequency_hz: 100.0e9 + (i as f64) * 2.0e9,
                channel_width_hz: 1.0e6,
                channel_count: ch,
            })
            .collect();
        generate_unflagged(&request).expect("synthesise interleaved MS");
        path
    };
    let destination = root.join("interleaved-created.ms");
    let generous = 1 << 30;
    let small_inputs = [
        CreationInput::new(make("interleaved-s0", 0.0, 6)),
        CreationInput::new(make("interleaved-s1", 600.0, 6)),
    ];
    plan(&small_inputs, &destination, &options(1 << 20, generous))
        .and_then(CreationPlan::write)
        .expect("warm interleaved small");
    std::fs::remove_dir_all(&destination).expect("remove warm");

    let small_gen = holds_its_charges(&small_inputs, &destination, &options(1 << 20, generous));
    let small_min = holds_its_charges(
        &small_inputs,
        &destination,
        &options(small_gen.integration, generous),
    );
    // Tightest budget (`least`): verifies `partition_runs()` row-map admission
    // and bounded `DirectBatch` + `KeyChunk` capacities hold simultaneously.
    holds_its_charges(
        &small_inputs,
        &destination,
        &options(small_gen.integration, small_min.least),
    );

    // 4× more rows: streaming writing memory stays within admitted charges.
    let large_inputs = [
        CreationInput::new(make("interleaved-l0", 0.0, 24)),
        CreationInput::new(make("interleaved-l1", 1200.0, 24)),
    ];
    plan(&large_inputs, &destination, &options(1 << 20, generous))
        .and_then(CreationPlan::write)
        .expect("warm interleaved large");
    std::fs::remove_dir_all(&destination).expect("remove warm large");
    let large_min = holds_its_charges(
        &large_inputs,
        &destination,
        &options(small_gen.integration, generous),
    );
    holds_its_charges(
        &large_inputs,
        &destination,
        &options(small_gen.integration, large_min.least),
    );
}

fn heavy_pointing_track(root: &Path) -> PathBuf {
    let path = track(root, "heavy-pointing", (0.0, 1, 16));
    let mut ms = MeasurementSet::open(&path).expect("ms");
    let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
    let template = pointing
        .rows()
        .expect("pointing rows")
        .first()
        .expect("template row")
        .clone();
    while pointing.row_count() < 20_000 {
        pointing.add_row(template.clone()).expect("append pointing");
    }
    ms.save().expect("save heavy pointing");
    path
}
