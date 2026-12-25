// SPDX-License-Identifier: LGPL-3.0-or-later
//! A creation plan over an MSv4 input holds what it admits
//! ([`CreationPlan::charges`]): making it holds at most its planning charge,
//! and writing it at most its writing charge beyond what the plan keeps.
//!
//! This binary's global allocator counts the live heap; each law compares
//! a peak beyond the heap live before it with the charge.
#![cfg(feature = "msv4")]

#[path = "../../../casacore/casa-ms/tests/common/creation_plan.rs"]
mod creation_plan;
#[path = "../../../../dev/casa-test-support/fixtures/counting_heap.rs"]
mod heap;

use casa_ms::observation_io::Msv4Codec;
use casa_ms::observation_io::creation::{CreationInput, CreationPlan, Destination, PaddingRows};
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
