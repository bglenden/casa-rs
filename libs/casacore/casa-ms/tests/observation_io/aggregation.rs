// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in same-store MSv4 aggregation measurements. Run the exact ignored
//! test in separate processes for flags and update. Supply a new physical
//! copy as OUTPUT for each update run; copy and independent readback stay
//! outside the timer. The two profiles differ only in held times per batch.

use std::ops::Range;
use std::path::PathBuf;
use std::time::Instant;

use casa_ms::observation_io::{Msv4Observation, OpenOptions, UpdateSession, open_update};
use casa_observation::{
    AccessRequest, BatchBuffers, Observation, PartitionEstimate, PatchValues, ReadEvent, Roles,
    UpdateTarget, WritableRole,
};
use num_complex::Complex32;
use serde_json::{Value, json};

use super::{request, update::model};

enum Source<'a> {
    Flags(&'a Msv4Observation),
    Update(&'a UpdateSession),
}

impl Source<'_> {
    fn observation(&self) -> &dyn Observation {
        match self {
            Self::Flags(observation) => *observation,
            Self::Update(session) => session.observation(),
        }
    }

    fn selection(&self) -> (Range<usize>, Roles, usize) {
        match self {
            Self::Flags(_) => (
                0..8,
                Roles {
                    values: false,
                    uvw: false,
                    ..Roles::PAYLOAD
                },
                2,
            ),
            Self::Update(_) => (
                2..4,
                Roles {
                    flags: false,
                    weights: false,
                    uvw: false,
                    ..Roles::PAYLOAD
                },
                1,
            ),
        }
    }

    /// Extra storage beside the cursor's held bytes. The update's codec
    /// charge also covers decoding the same variable for the cursor before
    /// writing; it adds one private transformed patch for a full batch.
    fn workspace(
        &self,
        request: &AccessRequest,
        estimate: &PartitionEstimate,
        correlations: usize,
    ) -> usize {
        match self {
            Self::Flags(observation) => observation
                .payload_decode_bytes(request)
                .expect("flag decoder workspace"),
            Self::Update(session) => {
                session.write_bytes(request, &[0]).expect("write workspace")
                    + estimate.samples_per_batch()
                        * request.channels.len()
                        * correlations
                        * size_of::<Complex32>()
            }
        }
    }

    fn traverse(&self, plan: &Plan) -> Value {
        let started = Instant::now();
        let mut cursor = self
            .observation()
            .bind_read(&plan.request)
            .expect("bind read");
        let mut updater = match self {
            Self::Flags(_) => None,
            Self::Update(session) => {
                Some(session.updater(&plan.request, &[0]).expect("bind update"))
            }
        };
        let mut buffers = BatchBuffers::default();
        let (mut samples, mut flagged, mut nonfinite_weights) = (0, 0, 0);
        while let Some(event) = cursor.next(&mut buffers).expect("read batch") {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            samples += batch.samples();
            assert_eq!(batch.channels(), plan.request.channels);
            if let Some(updater) = &mut updater {
                let patch = batch.group.values.expect("values").mapv(model);
                updater
                    .write(&batch, &[PatchValues::visibilities(patch.view())])
                    .expect("write batch");
            } else {
                assert!(batch.group.values.is_none() && batch.group.uvw.is_none());
                flagged += batch
                    .group
                    .flags
                    .expect("flags")
                    .iter()
                    .filter(|&&flag| flag)
                    .count();
                nonfinite_weights += batch
                    .group
                    .weights
                    .expect("weights")
                    .iter()
                    .filter(|weight| !weight.is_finite())
                    .count();
            }
        }
        let finish_started = Instant::now();
        let report = updater.map(|writer| writer.finish().expect("finish update"));
        let finish_seconds = finish_started.elapsed().as_secs_f64();
        let elapsed = started.elapsed().as_secs_f64();
        let io = cursor.counters();
        assert_eq!(samples, plan.selected.times * plan.selected.baselines);
        assert_eq!(io.batches, plan.selected.batches);
        assert_eq!(io.read_calls, io.batches * plan.variables);
        let written = report.map(|report| {
            assert_eq!(report.samples, samples);
            assert_eq!(report.unaddressed, 0);
            assert_eq!(report.batches, io.batches);
            // One natural read batch per time chunk gives the unique native
            // chunks intersecting 2..4. In both layouts these are partial.
            assert_eq!(report.units_read, plan.natural.decode_units);
            assert_eq!(report.units_written, plan.natural.decode_units);
            json!({
                "batches": report.batches, "samples": report.samples,
                "unaddressed": report.unaddressed, "units_read": report.units_read,
                "units_written": report.units_written, "held_bytes": report.held_bytes,
                "finish_seconds": finish_seconds,
            })
        });
        json!({
            "partition": plan.selected.partition.0,
            "channels": [plan.request.channels.start, plan.request.channels.end],
            "roles": format!("{:?}", plan.request.roles),
            "seconds": elapsed, "samples": samples,
            "flagged_elements": flagged, "nonfinite_weight_elements": nonfinite_weights,
            "natural_times": plan.natural.natural_blocks.times,
            "natural_channels": plan.natural.natural_blocks.channels,
            "times_per_batch": plan.selected.times_per_batch,
            "batch_bytes": plan.request.batch_bytes,
            "batches": io.batches, "variable_reads": io.read_calls,
            "modeled_decode_units": io.decode_units, "delivered_bytes": io.delivered_bytes,
            "adapter_copied_elements": io.copied_elements, "buffer_growths": io.buffer_growths,
            "update": written,
        })
    }
}

struct Plan {
    request: AccessRequest,
    selected: PartitionEstimate,
    natural: PartitionEstimate,
    variables: usize,
}

fn measure(source: Source<'_>, phase: &str, mode: &str, memory: usize, trace: bool) {
    let observation = source.observation();
    let (channels, roles, variables) = source.selection();
    let mut planned_bytes = 0;
    let plans: Vec<_> = observation
        .catalogue()
        .partition_ids()
        .into_iter()
        .map(|partition| {
            let entry = observation.catalogue().partition(partition);
            assert_eq!(entry.frequencies_hz.len(), 8);
            let mut request = AccessRequest {
                partitions: vec![partition],
                roles,
                ..request(channels.clone(), usize::MAX)
            };
            let estimate = |request: &AccessRequest| {
                observation
                    .estimate(request)
                    .expect("estimate")
                    .partitions
                    .remove(0)
            };
            let whole = estimate(&request);
            assert!(matches!(whole.natural_blocks.channels, 4 | 8));
            assert!(whole.natural_blocks.times > 1 && whole.times > 1);
            let per_time = whole.held_bytes_per_time();
            request.batch_bytes = per_time * whole.natural_blocks.times;
            let natural = estimate(&request);
            let extra = source.workspace(&request, &natural, entry.correlations.len());
            planned_bytes = planned_bytes.max(request.batch_bytes + extra);
            assert!(
                planned_bytes <= memory,
                "normal profile needs {planned_bytes} B, cap is {memory} B"
            );
            if mode == "small" {
                request.batch_bytes = per_time;
            }
            let selected = estimate(&request);
            assert_eq!(selected.times, natural.times);
            assert_eq!(
                selected.times_per_batch,
                if mode == "small" {
                    1
                } else {
                    natural.times_per_batch
                }
            );
            Plan {
                request,
                selected,
                natural,
                variables,
            }
        })
        .collect();
    assert!(!plans.is_empty());
    if trace {
        eprintln!("flag_update_aggregation_{phase}_begin");
    }
    let started = Instant::now();
    let partitions: Vec<_> = plans.iter().map(|plan| source.traverse(plan)).collect();
    let seconds = started.elapsed().as_secs_f64();
    if trace {
        eprintln!("flag_update_aggregation_{phase}_end");
    }
    println!(
        "flag_update_aggregation {}",
        json!({
            "phase": phase, "batch": mode, "phase_seconds": seconds,
            "workspace_bytes": memory, "normal_planned_workspace_bytes": planned_bytes,
            "partitions": partitions,
        })
    );
}

#[test]
#[ignore = "requires independent eight-channel XRADIO input and a disposable copy for update"]
fn measure_msv4_flag_update_aggregation() {
    let env = |name| std::env::var(name).expect(name);
    let path = |name| {
        PathBuf::from(std::env::var_os(name).expect(name))
            .canonicalize()
            .expect(name)
    };
    let input = path("CASA_RS_AGGREGATE_INPUT");
    assert!(casa_ms::observation_io::is_msv4_store(&input));
    let phase = env("CASA_RS_AGGREGATE_PHASE");
    let mode = env("CASA_RS_AGGREGATE_BATCH");
    assert!(matches!(mode.as_str(), "small" | "normal"));
    let memory = env("CASA_RS_AGGREGATE_MEMORY")
        .parse()
        .expect("workspace ceiling in bytes");
    let trace = std::env::var_os("CASA_RS_AGGREGATE_TRACE").is_some();
    let options = OpenOptions::default();
    match phase.as_str() {
        "flags" => {
            let observation = Msv4Observation::open_with(input, &options).expect("open input");
            measure(Source::Flags(&observation), &phase, &mode, memory, trace);
        }
        "update" => {
            let copy = path("CASA_RS_AGGREGATE_OUTPUT");
            assert!(!copy.starts_with(&input) && !input.starts_with(&copy));
            assert!(casa_ms::observation_io::is_msv4_store(&copy));
            let session = open_update(
                copy,
                &options,
                &[UpdateTarget::new("base", WritableRole::Visibilities)],
            )
            .expect("open disposable update copy");
            measure(Source::Update(&session), &phase, &mode, memory, trace);
        }
        _ => panic!("phase must be flags or update"),
    }
}
