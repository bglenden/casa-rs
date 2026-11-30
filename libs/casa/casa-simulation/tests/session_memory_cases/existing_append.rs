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
                resources: policy,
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

#[test]
fn an_overbudget_msv4_observe_does_not_clone_its_request() {
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_simulation::{ArrayConfig, CoordinateSystem, SimulatorFormat, SpectralWindowSpec};

    use super::heap::{LIVE, PEAK};
    use super::{CENTRE_RAD, Ordering};

    if !alone("existing_append::an_overbudget_msv4_observe_does_not_clone_its_request") {
        return;
    }
    let measures = casa_test_support::deterministic_measures_provider();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("source.ps.zarr");
    let options = |budget| SimulatorOptions {
        measures: measures.clone(),
        resources: casa_simulation::SessionResources::pinned(
            *resources(budget).host(),
            casa_imaging_runtime::ResourcePolicy::Explicit {
                workers: 2,
                memory: budget,
            },
            casa_simulation::BackendRequest::Cpu,
        )
        .unwrap(),
        now: MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC),
    };
    let mut initial = Simulator::open_with_format(&path, options(BUDGET), SimulatorFormat::Msv4);
    initial
        .set_config(&ArrayConfig {
            telescope: "ALMA".into(),
            x: vec![-1_601_185., -1_601_130.],
            y: vec![-5_041_977., -5_041_988.],
            z: vec![3_554_875., 3_554_901.],
            dish_diameter: vec![12.],
            offset: vec![0.],
            mount: vec!["alt-az".into()],
            antenna_names: vec!["DA00".into(), "DA01".into()],
            pad_names: vec!["A00".into(), "A01".into()],
            coordinate_system: CoordinateSystem::Global,
        })
        .unwrap();
    initial
        .set_spectral_window(&SpectralWindowSpec {
            name: "band6".into(),
            start_frequency_hz: 230e9,
            channel_width_hz: 1e6,
            resolution_hz: 1e6,
            frame: FrequencyRef::TOPO,
            channel_count: 1,
            stokes: "XX YY".into(),
        })
        .unwrap();
    initial
        .set_field(
            "target",
            &MDirection::from_angles(CENTRE_RAD[0], CENTRE_RAD[1], DirectionRef::J2000),
            "",
            0.,
        )
        .unwrap();
    initial
        .set_times(10., false, MEpoch::from_mjd(REFERENCE_MJD, EpochRef::UTC))
        .unwrap();
    initial.observe(&scan(2)).unwrap();
    initial.close().unwrap();

    let cap = 4 << 20;
    let mut reopened = Simulator::open_from_ms(&path, options(cap)).unwrap();
    let mut request = scan_from(2, 2);
    request.source = "target_0".into();
    request.spectral_window = "band6_0".into();
    request.add_observation = true;
    request.project = "P".repeat(cap as usize);
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    let error = reopened.observe(&request).unwrap_err();
    let extra = PEAK.load(Ordering::Relaxed).saturating_sub(baseline);
    assert!(error.to_string().contains("appended scan plan"));
    println!("refused MSv4 observe grew requested heap by {extra} bytes");
    assert!(extra < 256 << 10, "the refused call cloned its project");
    reopened.close().unwrap();
}
