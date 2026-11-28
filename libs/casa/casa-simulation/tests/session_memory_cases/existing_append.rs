// SPDX-License-Identifier: LGPL-3.0-or-later
//! Appending simulated rows keeps copying and writer scratch admitted.
use super::{
    ALLOWANCE_BYTES, EpochRef, MEpoch, REFERENCE_MJD, Simulator, SimulatorOptions, alone,
    charge_process_caches, configured, measured_close, resources, scan, scan_from,
};
const BUDGET: u64 = 512 << 20;

#[test]
fn existing_rows_are_copied_within_append_admission() {
    if !alone("existing_append::existing_rows_are_copied_within_append_admission") {
        return;
    }
    // As the existing patch laws: the process cache is charged separately,
    // so measure this close's buffers with that shared cache disabled.
    casa_tables::set_table_cache_budget_bytes(0);
    let policy = resources(BUDGET);
    charge_process_caches(policy.host(), policy.policy()).unwrap();
    let measures = casa_test_support::deterministic_measures_provider();
    let directory = tempfile::tempdir().unwrap();
    for (name, integrations, measure) in [
        ("warm", 60, false),
        ("short", 600, true),
        ("long", 6000, true),
        ("oversized", 2, true),
    ] {
        let path = directory.path().join(format!("{name}.ms"));
        let mut initial = configured(&path, &measures, BUDGET, 32);
        initial.observe(&scan(integrations)).unwrap();
        initial.close().unwrap();
        if name == "oversized" {
            use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};
            use casa_tables::{ColumnSchema, Table, TableOptions};
            let mut table = Table::open(TableOptions::new(&path)).unwrap();
            table
                .add_column(
                    ColumnSchema::array_variable("EXTRA_NUMBERS", PrimitiveType::Float64, Some(1)),
                    None,
                )
                .unwrap();
            table
                .add_column(
                    ColumnSchema::array_variable("EXTRA_WORDS", PrimitiveType::String, Some(1)),
                    None,
                )
                .unwrap();
            table
                .add_column(
                    ColumnSchema::scalar("EXTRA_TEXT", PrimitiveType::String),
                    Some(Value::Scalar(ScalarValue::String(String::new()))),
                )
                .unwrap();
            let values = ndarray::ArrayD::from_elem(ndarray::IxDyn(&[1 << 20]), 0.125);
            table
                .cell_accessor_mut(0, "EXTRA_NUMBERS")
                .unwrap()
                .set(Value::Array(ArrayValue::Float64(values)))
                .unwrap();
            let words = ndarray::ArrayD::from_elem(ndarray::IxDyn(&[64]), "a".repeat(32 * 1024));
            table
                .cell_accessor_mut(0, "EXTRA_WORDS")
                .unwrap()
                .set(Value::Array(ArrayValue::String(words)))
                .unwrap();
            table
                .cell_accessor_mut(0, "EXTRA_TEXT")
                .unwrap()
                .set(Value::Scalar(ScalarValue::String("b".repeat(1 << 20))))
                .unwrap();
            table.save(TableOptions::new(&path)).unwrap();
        }
        let mut sm = Simulator::open_from_ms(
            &path,
            SimulatorOptions {
                measures: measures.clone(),
                resources: resources(BUDGET),
                now: MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC),
            },
        )
        .unwrap();
        sm.set_times(10., false, MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC))
            .unwrap();
        sm.observe(&scan_from(integrations, 1)).unwrap();
        if measure {
            let excess_before = super::excess_now();
            super::EXCESS.store(excess_before, super::Ordering::Relaxed);
            let started = std::time::Instant::now();
            let (closed, _) = measured_close(sm, &path, false);
            println!(
                "append after {integrations} integrations: heap {}, admitted {}, wall {:.3}s",
                closed.heap,
                closed.admitted,
                started.elapsed().as_secs_f64()
            );
            assert!(
                closed.heap <= closed.admitted + ALLOWANCE_BYTES,
                "append copying and writer scratch exceed admission"
            );
            let beyond = super::EXCESS.load(super::Ordering::Relaxed) - excess_before;
            assert!(
                beyond <= ALLOWANCE_BYTES as i64,
                "append {name} exceeded admission by {beyond} at allocation"
            );
        } else {
            sm.close().unwrap();
        }
    }
}

#[test]
fn encoded_append_heap_fits_its_native_admission() {
    use casa_tables::publication::copy_locked_table_tree;
    use std::path::Path;

    if !alone("existing_append::encoded_append_heap_fits_its_native_admission") {
        return;
    }
    casa_tables::set_table_cache_budget_bytes(0);
    let policy = resources(24 << 20);
    charge_process_caches(policy.host(), policy.policy()).unwrap();
    let measures = casa_test_support::deterministic_measures_provider();
    let directory = tempfile::tempdir().unwrap();
    let source =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/sm_existing_append/base.ms");
    for name in ["warm.ms", "measured.ms"] {
        let path = directory.path().join(name);
        copy_locked_table_tree(&source, &path).unwrap();
        let mut sm = Simulator::open_from_ms(
            &path,
            SimulatorOptions {
                measures: measures.clone(),
                resources: policy.clone(),
                now: MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC),
            },
        )
        .unwrap();
        sm.set_times(10., false, MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC))
            .unwrap();
        sm.observe(&super::predict_support::scan("target", 40., 60.))
            .unwrap();
        if name == "warm.ms" {
            sm.close().unwrap();
            continue;
        }
        let excess = super::excess_now();
        super::EXCESS.store(excess, super::Ordering::Relaxed);
        let (closed, _) = measured_close(sm, &path, false);
        let beyond = super::EXCESS.load(super::Ordering::Relaxed) - excess;
        println!(
            "encoded append held {} bytes; admitted {}; excess {beyond}",
            closed.heap, closed.admitted
        );
        assert!(closed.heap <= closed.admitted + ALLOWANCE_BYTES);
        assert!(beyond <= ALLOWANCE_BYTES as i64);
    }
}
