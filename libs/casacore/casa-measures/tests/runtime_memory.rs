// SPDX-License-Identifier: LGPL-3.0-or-later
//! Loading the measures runtime's catalogs holds at most
//! [`MeasuresRuntime::LOAD_BYTES`] of heap, so a caller can admit it before
//! the first lookup loads them, and keeps at most the residency the runtime
//! reports for them.
//!
//! This binary's global allocator counts the live heap.

#[path = "../../../../dev/casa-test-support/fixtures/counting_heap.rs"]
mod heap;

use casa_measures::{MeasuresRuntime, RuntimePolicy};

#[test]
fn loading_every_catalog_holds_at_most_the_load_bytes() {
    let ((_runtime, state), peak, baseline) = heap::measure(|| {
        let runtime = MeasuresRuntime::open_discovered(RuntimePolicy::default()).expect("runtime");
        let state = runtime.prepare_bounded_state().expect("catalogs");
        (runtime, state)
    });
    let held = heap::live() - baseline;
    eprintln!(
        "peak {peak} bytes, held {held} bytes, reported residency {} bytes",
        state.retained_heap_bytes()
    );
    assert!(
        peak <= MeasuresRuntime::LOAD_BYTES as u64,
        "loading held {peak} bytes, more than {}",
        MeasuresRuntime::LOAD_BYTES
    );
    assert!(
        held <= MeasuresRuntime::LOAD_BYTES as u64,
        "the loaded runtime holds {held} bytes, more than {}",
        MeasuresRuntime::LOAD_BYTES
    );
}
