// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in unit-test driver for the same-store MSv4 MFS aggregation gate.

use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use casa_observation::{AccessRequest, IoCounters, Roles};
use serde::Serialize;
use serde_json::{Map, Value, json};

use super::PartitionKey;
use crate::{BackendChoice, Cancel, HostResources, ImagingRequest, ResourcePolicy, RunContext};

struct Probe {
    small: bool,
    trace: bool,
    events: Mutex<Events>,
}

#[derive(Default)]
struct Events {
    grants: Vec<SourceGrant>,
    reads: Vec<Read>,
}

#[derive(Serialize)]
struct SourceGrant {
    reserved_bytes: u64,
    rows_per_block: usize,
    normal_times: Vec<Vec<usize>>,
}

struct Read {
    key: PartitionKey,
    partition: u32,
    roles: Roles,
    channels: Range<usize>,
    normal_times: usize,
    requested_times: usize,
    batch_bytes: usize,
    io: Option<IoCounters>,
}

// A pass fills blocks on its producer thread. The exact ignored test runs
// alone in one process so that every producer sees the same choice.
static PROBE: OnceLock<Probe> = OnceLock::new();

pub(super) fn one_integration() -> bool {
    PROBE.get().is_some_and(|probe| probe.small)
}

pub(super) fn record_grant(reserved_bytes: u64, rows: usize, normal_times: &[Vec<usize>]) {
    if let Some(probe) = PROBE.get() {
        probe.events.lock().unwrap().grants.push(SourceGrant {
            reserved_bytes,
            rows_per_block: rows,
            normal_times: normal_times.to_vec(),
        });
    }
}

pub(super) fn read_begin(
    key: PartitionKey,
    request: &AccessRequest,
    normal_times: usize,
    single_time: bool,
) {
    let Some(probe) = PROBE.get() else { return };
    if probe.trace {
        eprintln!("mfs_aggregation_begin {} {}", key.store, key.partition);
    }
    probe.events.lock().unwrap().reads.push(Read {
        key,
        partition: request.partitions[0].0,
        roles: request.roles,
        channels: request.channels.clone(),
        normal_times,
        requested_times: if single_time { 1 } else { normal_times },
        batch_bytes: request.batch_bytes,
        io: None,
    });
}

pub(super) fn read_end(key: PartitionKey, io: IoCounters) {
    let Some(probe) = PROBE.get() else { return };
    if probe.trace {
        eprintln!("mfs_aggregation_end {} {}", key.store, key.partition);
    }
    let mut events = probe.events.lock().unwrap();
    let read = events.reads.last_mut().expect("a begun read");
    assert_eq!(read.key, key);
    assert!(read.io.replace(io).is_none());
}

#[test]
#[ignore = "requires an independently prepared XRADIO continuum fixture"]
fn measure_msv4_mfs_aggregation() {
    let path = |name| PathBuf::from(std::env::var_os(name).expect(name));
    let environment = |name| std::env::var(name).expect(name);
    let input = path("CASA_RS_AGGREGATE_INPUT");
    let output = path("CASA_RS_AGGREGATE_OUTPUT");
    let batch = environment("CASA_RS_AGGREGATE_BATCH");
    assert!(batch == "small" || batch == "normal");
    assert!(casa_ms::observation_io::is_msv4_store(&input));
    let template = std::fs::File::open(path("CASA_RS_AGGREGATE_REQUEST")).expect("tclean JSON");
    let mut values: Map<String, Value> = serde_json::from_reader(template).expect("tclean values");
    values.insert("vis".into(), json!(input));
    values.insert("imagename".into(), json!(output));
    for (name, expected) in [
        ("backend", json!("cpu")),
        ("gridder", json!("standard")),
        ("specmode", json!("mfs")),
        ("weighting", json!("natural")),
        ("niter", json!(0)),
        ("savemodel", json!("none")),
        ("calcpsf", json!(true)),
        ("calcres", json!(true)),
    ] {
        assert_eq!(
            *values.entry(name).or_insert_with(|| expected.clone()),
            expected,
            "{name}"
        );
    }
    let request = ImagingRequest::from_tclean_with_defaults(&values).expect("valid tclean request");
    let workers = environment("CASA_RS_AGGREGATE_WORKERS")
        .parse()
        .expect("worker count");
    let memory = environment("CASA_RS_AGGREGATE_MEMORY")
        .parse()
        .expect("memory ceiling in bytes");
    let context = RunContext {
        host: HostResources::detect().expect("host resources"),
        policy: ResourcePolicy::Explicit { workers, memory },
        cancel: Cancel::new(),
        summary: None,
    };
    assert!(memory <= context.host.available_memory);
    let trace = std::env::var_os("CASA_RS_AGGREGATE_TRACE").is_some();
    assert!(
        PROBE
            .set(Probe {
                small: batch == "small",
                trace,
                events: Mutex::default(),
            })
            .is_ok()
    );

    if trace {
        eprintln!("mfs_aggregation_solve_begin");
    }
    let start = Instant::now();
    let outcome = crate::execute(&request, context).expect("canonical MFS execution");
    let solve_seconds = start.elapsed().as_secs_f64();
    if trace {
        eprintln!("mfs_aggregation_solve_end");
    }
    assert_eq!(outcome.summary.backend, BackendChoice::Cpu);
    assert_eq!(outcome.summary.capacity_bytes, memory);
    assert_eq!(outcome.major_cycle_count, 1);
    assert_eq!(outcome.total_minor_iterations, 0);
    assert!(!outcome.summary.products.is_empty());
    let events = PROBE.get().unwrap().events.lock().unwrap();
    assert!(!events.grants.is_empty());
    assert!(
        events
            .reads
            .iter()
            .any(|read| read.roles.values && read.normal_times > 1)
    );
    let reads = events
        .reads
        .iter()
        .map(|read| {
            let Read {
                key,
                partition,
                roles,
                channels,
                normal_times,
                requested_times,
                batch_bytes,
                io,
            } = read;
            assert_eq!(
                *requested_times,
                if batch == "small" { 1 } else { *normal_times }
            );
            let io = io.expect("a completed partition read");
            json!({
                "store": key.store, "partition": partition, "roles": format!("{roles:?}"),
                "channels": [channels.start, channels.end], "normal_times": normal_times,
                "requested_times": requested_times, "batch_bytes": batch_bytes,
                "batches": io.batches, "variable_reads": io.read_calls,
                "modeled_decode_units": io.decode_units, "delivered_bytes": io.delivered_bytes,
                "adapter_copied_elements": io.copied_elements, "buffer_growths": io.buffer_growths,
            })
        })
        .collect::<Vec<_>>();
    println!(
        "mfs_aggregation {}",
        json!({
            "batch": batch, "solve_seconds": solve_seconds, "source_grants": events.grants,
            "reads": reads, "summary": outcome.summary, "request": values,
        })
    );
}
