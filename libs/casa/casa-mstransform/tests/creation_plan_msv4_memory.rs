// SPDX-License-Identifier: LGPL-3.0-or-later
//! A creation plan over an MSv4 input holds what it admits
//! ([`CreationPlan::charges`]): making it holds at most its planning charge,
//! and writing it at most its writing charge beyond what the plan keeps.
//!
//! This binary's global allocator counts the live heap; each law compares
//! a peak beyond the heap live before it with the charge.
#![cfg(feature = "msv4")]

#[path = "creation_plan_msv4_memory_cases/concat_msv4.rs"]
mod concat_msv4;
#[path = "../../../casacore/casa-ms/tests/common/creation_plan.rs"]
mod creation_plan;
#[path = "../../../../dev/casa-test-support/fixtures/counting_heap.rs"]
mod heap;

use casa_ms::observation_io::Msv4Codec;
use casa_ms::observation_io::creation::{CreationInput, CreationPlan, Destination, PaddingRows};
use casa_mstransform::concat::{ConcatRequest, concat_with_memory};
use casa_mstransform::convert::{ConversionOptions, to_msv4};
use creation_plan::{ACCEPT, holds_its_charges, options, track};

#[test]
fn a_creation_plan_over_msv4_holds_what_it_admits() {
    casa_tables::set_table_cache_budget_bytes(0);
    let root = tempfile::tempdir().expect("test root");
    let source = track(root.path(), "input0", (0.0, 6, 32));
    let destination = root.path().join("created.ms");
    let generous = 1 << 30;
    let msv4 = root.path().join("input0.ps.zarr");
    to_msv4(
        &source,
        &msv4,
        &ConversionOptions {
            data_groups: None,
            accept: ACCEPT.to_vec(),
            batch_bytes: 1 << 24,
            workers: 1,
            chunks: [5, 0, 0, 0],
            codec: Msv4Codec::BloscLz4,
            padding: PaddingRows::Flagged,
            creator: "casa-rs".to_string(),
            creation_date: "2026-10-29T00:00:00+00:00".to_string(),
        },
    )
    .expect("an MSv4 input");
    concat_checks_the_output_chunk(&msv4);
    let msv4 = [CreationInput::new(msv4)];
    CreationPlan::new(
        &msv4,
        &options(1 << 24, generous),
        Destination::New(destination.clone()),
    )
    .and_then(CreationPlan::write)
    .expect("warm");
    std::fs::remove_dir_all(&destination).expect("remove the output");
    holds_its_charges(&msv4, &destination, &options(1 << 24, generous));
}

/// The output time chunk has to carry all three visibility groups even
/// when each input batch holds a single integration.
fn concat_checks_the_output_chunk(input: &std::path::Path) {
    let output = input.with_file_name("combined.ps.zarr");
    let request = ConcatRequest {
        vis: vec![input.to_owned()],
        concatvis: output.clone(),
        freqtol: "".into(),
        dirtol: "".into(),
        respectname: false,
        timesort: false,
        copypointing: false,
        visweightscale: vec![],
        forcesingleephemfield: "".into(),
        outformat: "msv4".into(),
    };
    // Six times, 27 antennas without autocorrelations, 32 channels,
    // both parallel hands and three complex visibility arrays.
    let rows = 6 * (27 * 26 / 2);
    let visibility_bytes = rows * 32 * 2 * 3 * size_of::<num_complex::Complex32>();
    let limit = 2 << 20;
    let (refused, peak, _) = heap::measure(|| concat_with_memory(&request, limit));
    assert!(
        matches!(refused, Err(casa_observation::ObservationError::OverBudget {
            required, budget, ..
        }) if budget == limit && required >= visibility_bytes),
        "expected refusal within {limit} bytes, got {refused:?} with peak {peak}"
    );
    assert!(peak <= limit as u64, "refusal allocated {peak} bytes");
    assert!(!output.exists());
    let grant = 64 << 20;
    let (written, peak, _) = heap::measure(|| concat_with_memory(&request, grant));
    assert_eq!(written.expect("sufficient grant").rows, rows);
    assert!(peak <= grant as u64, "concat allocated {peak} bytes");
}
