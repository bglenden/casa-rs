// SPDX-License-Identifier: LGPL-3.0-or-later
//! The source's counting law (#932, step 4): the observation's batches, as
//! the passes read them, hold at most what their admission charges them. A
//! whole run's counting law (`tests/admission_memory.rs`) cannot see the
//! source's charge beside the rest of the run's, so this reads the source
//! alone, through the traversals a run makes, on a route opened and
//! admitted as a run admits it. A request that writes visibilities back
//! also drives its write (step 5): the source and the sink of a writing
//! pass hold at most the route's charge and the write's.

use casa_imaging_model::{CompiledProblem, ReconstructionBasis};
use casa_imaging_operator::PlaneRange;
use casa_imaging_runtime::pass::{
    BoundedSource, NativeBlock, SampleContent, source_block_bytes_for_layout,
};
use num_complex::Complex32;

use crate::imaging::{self, ObservationSource, VisibilityWriteTarget};
use crate::{ApplicationDispatchError, ImagingRequest, RunContext};

#[cfg(test)]
mod memory_tests;
#[cfg(test)]
mod tests;

/// What [`drive_batch_source`] admitted and read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceDrive {
    /// Bytes admitted for the opened observation and the source: the
    /// route's charge without the passes' blocks.
    pub charged: u64,
    /// Bytes of the one block the drive fills
    /// ([`NativeBlock::capacity_bytes`]), which the passes' share holds.
    pub block: u64,
    /// Blocks filled, over every traversal.
    pub blocks: usize,
}

/// Compile `request`, admit its batch route as a run does, read its source
/// once, then call `mark` and read it again with
/// a fresh source: flags and weights over every plane, visibilities over
/// every plane and, for a cube, visibilities in restricted waves of
/// `planes_per_wave` planes. The first reading leaves the opened store's
/// own state (its storage managers' column caches, which the run's law
/// bounds by the MeasurementSet's size) and the process caches as a run's
/// later passes find them, so what a caller counts from `mark` on is the
/// source's: its batches, I/O staging, survey, pointing, geometry and
/// packing, and the block it fills. The admission is held until this returns. Kernel sets do
/// not ramp to the pointing here.
///
/// # Errors
///
/// When the request does not compile, the route is refused or not
/// admitted, or a traversal fails.
pub fn drive_batch_source(
    request: &ImagingRequest,
    context: &RunContext,
    planes_per_wave: u32,
    mark: &mut dyn FnMut(),
) -> Result<SourceDrive, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (false, false, false),
        &native.runtime,
    )?;
    let planes = planes(&problem);
    let source = || {
        ObservationSource::new(
            &problem,
            &admitted.value,
            planes,
            imaging::plane_bounds(&problem),
            false,
        )
    };
    read(source(), planes, planes_per_wave)?;
    mark();
    let (blocks, block) = read(source(), planes, planes_per_wave)?;
    // The passes' share of the charge: what they hold for blocks of the
    // source's largest.
    let passes = source_block_bytes_for_layout(source().maximum_block_layout());
    Ok(SourceDrive {
        charged: admitted.reservation.memory().saturating_sub(passes),
        block,
        blocks,
    })
}

/// Like [`drive_batch_source`], but constructs a [`casa_imaging_runtime::pass::WorkerTeam`]
/// with `context`'s streaming worker count before calling `mark` and drives
/// [`BoundedSource::fill_with`] with it; returns the drive summary and the
/// admitted parallel decode lanes.
///
/// # Errors
///
/// As [`drive_batch_source`].
pub fn drive_batch_source_with_team(
    request: &ImagingRequest,
    context: &RunContext,
    planes_per_wave: u32,
    mark: &mut dyn FnMut(),
) -> Result<(SourceDrive, usize), ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (false, false, false),
        &native.runtime,
    )?;
    let decode_lanes = admitted.value.batching.decode_lanes();
    let team = casa_imaging_runtime::pass::WorkerTeam::new(
        context.policy.cores(&context.host).streaming_workers,
    )
    .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?;
    let planes = planes(&problem);
    let source = || {
        ObservationSource::new(
            &problem,
            &admitted.value,
            planes,
            imaging::plane_bounds(&problem),
            false,
        )
    };
    read_with_team(source(), planes, planes_per_wave, Some(&team))?;
    mark();
    let (blocks, block) = read_with_team(source(), planes, planes_per_wave, Some(&team))?;
    let passes = source_block_bytes_for_layout(source().maximum_block_layout());
    Ok((
        SourceDrive {
            charged: admitted.reservation.memory().saturating_sub(passes),
            block,
            blocks,
        },
        decode_lanes,
    ))
}

/// Compile `request`, which writes visibilities back, admit its batch
/// route as a run does, read its source
/// once, then call `mark` and drive a writing pass: a sink begun for the
/// next traversal, every block of a fresh source's traversal of every
/// plane handed to it with a zero prediction for each sample, and the
/// write completed. What a caller counts from `mark` on is the source's and
/// the write's: the updaters, the patches and the provenance; `charged`
/// adds the write's charge (the batch route's `write_bytes`) to the
/// route's. The predictions handed to the sink are allocated before
/// `mark`: the passes hold them.
///
/// # Errors
///
/// As [`drive_batch_source`], and when the write fails.
pub fn drive_batch_write(
    request: &ImagingRequest,
    context: &RunContext,
    mark: &mut dyn FnMut(),
) -> Result<SourceDrive, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )?;
    let failed = |error: casa_imaging_runtime::pass::SourceError| {
        ApplicationDispatchError::Native(error.to_string().into())
    };
    let planes = planes(&problem);
    let source = || {
        ObservationSource::new(
            &problem,
            &admitted.value,
            planes,
            imaging::plane_bounds(&problem),
            false,
        )
    };
    read(source(), planes, planes)?;
    let target = VisibilityWriteTarget(&admitted.value);
    let write = target.write_charge().map_err(failed)?.bytes();
    let mut source = source();
    let layout = source.maximum_block_layout();
    let maximum = layout.shape;
    let mut block = NativeBlock::with_layout(layout);
    let predictions =
        vec![Complex32::default(); maximum.rows * maximum.channels() * maximum.correlations];
    mark();
    let mut writer = target
        .begin(problem.visibility_transform())
        .map_err(failed)?;
    source
        .begin(
            PlaneRange::new(0, planes),
            false,
            SampleContent::Visibilities,
        )
        .map_err(failed)?;
    let mut blocks = 0;
    while source.fill(&mut block).map_err(failed)? {
        let cells = block.len() * block.channels() * block.correlations();
        writer
            .write(&block, &predictions[..cells])
            .map_err(failed)?;
        blocks += 1;
    }
    writer.complete().map_err(failed)?;
    let passes = source_block_bytes_for_layout(layout);
    Ok(SourceDrive {
        charged: admitted.reservation.memory().saturating_sub(passes) + write,
        block: block.capacity_bytes(),
        blocks,
    })
}

/// Whether the ordinary visibility writer asks the source for the parent
/// prediction selection. A corrected-only write must use tuned rows.
///
/// # Errors
///
/// When the request, route or writer cannot be opened.
pub fn ordinary_write_uses_parent_selection(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<bool, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )?;
    let target = VisibilityWriteTarget(&admitted.value);
    let _writer = target
        .begin(problem.visibility_transform())
        .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?;
    Ok(admitted
        .value
        .write_back()
        .expect("a writing route")
        .parent_prediction())
}

/// The channels physically delivered by one parent-prediction block and
/// the first row's flags as the predictor sees them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredictionLayout {
    /// Native channel indices in the block's row order.
    pub channels: Vec<u32>,
    /// Flags over the first row's channels and correlations.
    pub flags: Vec<bool>,
}

/// Drive a writing traversal and return each distinct parent-prediction row
/// layout. Like [`drive_batch_write`], this writes zero model predictions to
/// the request's disposable observation; use it only on a test fixture.
///
/// # Errors
///
/// When compilation, source admission, traversal or write-back fails.
pub fn prediction_layouts(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<Vec<PredictionLayout>, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )?;
    let failed = |error: casa_imaging_runtime::pass::SourceError| {
        ApplicationDispatchError::Native(error.to_string().into())
    };
    let count = planes(&problem);
    let mut source = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        imaging::plane_bounds(&problem),
        false,
    );
    let layout = source.maximum_block_layout();
    let maximum = layout.shape;
    let mut block = NativeBlock::with_layout(layout);
    let predictions =
        vec![Complex32::default(); maximum.rows * maximum.channels() * maximum.correlations];
    let mut writer = VisibilityWriteTarget(&admitted.value)
        .begin_prediction(problem.visibility_transform())
        .map_err(failed)?;
    source
        .begin(PlaneRange::new(0, count), false, SampleContent::Prediction)
        .map_err(failed)?;
    let mut layouts = Vec::new();
    while source.fill(&mut block).map_err(failed)? {
        let layout = PredictionLayout {
            channels: block.channel_indices().to_vec(),
            flags: block.prediction_row(0, 0).flags.to_vec(),
        };
        if !layouts.contains(&layout) {
            layouts.push(layout);
        }
        let cells = block.len() * block.channels() * block.correlations();
        writer
            .write(&block, &predictions[..cells])
            .map_err(failed)?;
    }
    writer.complete().map_err(failed)?;
    Ok(layouts)
}

/// Return the distinct physical channel layouts delivered to a normal
/// gridding traversal. This reads the observation without writing it.
///
/// # Errors
///
/// When compilation, source admission or traversal fails.
pub fn gridding_layouts(
    request: &ImagingRequest,
    context: &RunContext,
) -> Result<Vec<Vec<u32>>, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (false, false, false),
        &native.runtime,
    )?;
    let failed = |error: casa_imaging_runtime::pass::SourceError| {
        ApplicationDispatchError::Native(error.to_string().into())
    };
    let count = planes(&problem);
    let mut source = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        imaging::plane_bounds(&problem),
        false,
    );
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    source
        .begin(
            PlaneRange::new(0, count),
            false,
            SampleContent::Visibilities,
        )
        .map_err(failed)?;
    let mut layouts = Vec::new();
    while source.fill(&mut block).map_err(failed)? {
        let channels = block.channel_indices();
        if !layouts.iter().any(|layout: &Vec<u32>| layout == channels) {
            layouts.push(channels.to_vec());
        }
    }
    Ok(layouts)
}

/// Summary of a multi-cycle traversal over one [`ObservationSource`] for
/// verifying compact cache hits, exact byte counting, spill fallback, and
/// write-back invalidation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceCycleDrive {
    /// Bytes admitted for the opened observation and source (including cache
    /// budget), excluding the passes' streaming blocks.
    pub charged: u64,
    /// Bytes of the block buffer filled.
    pub block: u64,
    /// Total blocks filled across all cycles.
    pub blocks: usize,
    /// Admitted compact cache budget in bytes.
    pub cache_budget_bytes: usize,
    /// Bytes currently held by the compact cache (including vector capacity).
    pub cached_bytes: usize,
    /// Compact blocks committed in the cache.
    pub cached_blocks: usize,
    /// Cache hits across traversal `begin` calls.
    pub hits: usize,
    /// Cache misses across traversal `begin` calls.
    pub misses: usize,
    /// Blocks actually read and packed from the observation store.
    pub ms_blocks_packed: usize,
    /// Number of times recording spilled due to budget exhaustion.
    pub spills: usize,
}

/// Compile `request`, admit its batch route, and traverse `cycles` full
/// visibility passes over one [`ObservationSource`], returning cache counters
/// and exact admission charge. When `mark` is called before the first cycle,
/// the caller can compare live heap bytes directly against `charged + block`.
///
/// # Errors
///
/// When compilation, admission, or traversal fails.
pub fn drive_batch_source_cycles(
    request: &ImagingRequest,
    context: &RunContext,
    cycles: usize,
    mark: &mut dyn FnMut(),
) -> Result<SourceCycleDrive, ApplicationDispatchError> {
    let resolved = std::cell::Cell::new(None);
    let (problem, input, native, _resident) = crate::compile_run(request, context, &resolved)?;
    let admitted = crate::native::batch_route(
        &problem,
        input.observation,
        (
            input.write_model_column,
            input.write_corrected_data,
            input.predicts_final_model,
        ),
        &native.runtime,
    )?;
    let count = planes(&problem);
    let mut source = ObservationSource::new(
        &problem,
        &admitted.value,
        count,
        imaging::plane_bounds(&problem),
        false,
    );
    let mut spare =
        casa_imaging_runtime::free_memory(&native.runtime.host, &native.runtime.resource_policy);
    source
        .admit_cache(
            &native.runtime.host,
            &native.runtime.resource_policy,
            spare / 2,
            &mut spare,
        )
        .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?;
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    let capacity = block.capacity_bytes();
    let all = PlaneRange::new(0, count);
    let mut blocks = 0;
    mark();
    for _ in 0..cycles {
        source
            .begin(all, false, SampleContent::Visibilities)
            .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?;
        while source
            .fill(&mut block)
            .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?
        {
            blocks += 1;
        }
    }
    let stats = source.cache_stats();
    let passes = source_block_bytes_for_layout(source.maximum_block_layout());
    Ok(SourceCycleDrive {
        charged: admitted
            .reservation
            .memory()
            .saturating_add(source.cache_reservation_bytes())
            .saturating_sub(passes),
        block: capacity,
        blocks,
        cache_budget_bytes: stats.budget_bytes,
        cached_bytes: stats.cached_bytes,
        cached_blocks: stats.cached_blocks,
        hits: stats.hits,
        misses: stats.misses,
        ms_blocks_packed: stats.ms_blocks_packed,
        spills: stats.spills,
    })
}

/// Read `source` through a run's traversals of `planes` planes, waves of
/// `planes_per_wave` included, into one block: the blocks filled, and the
/// block's bytes.
fn read(
    source: ObservationSource<'_>,
    planes: u32,
    planes_per_wave: u32,
) -> Result<(usize, u64), ApplicationDispatchError> {
    read_with_team(source, planes, planes_per_wave, None)
}

fn read_with_team(
    mut source: ObservationSource<'_>,
    planes: u32,
    planes_per_wave: u32,
    team: Option<&casa_imaging_runtime::pass::WorkerTeam>,
) -> Result<(usize, u64), ApplicationDispatchError> {
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    let capacity = block.capacity_bytes();
    let mut blocks = 0;
    let mut traverse = |range: PlaneRange, restrict: bool, content: SampleContent| {
        source.begin(range, restrict, content)?;
        while source.fill_with(&mut block, team)? {
            blocks += 1;
        }
        Ok::<_, casa_imaging_runtime::pass::SourceError>(())
    };
    let all = PlaneRange::new(0, planes);
    let step = planes_per_wave.clamp(1, planes);
    traverse(all, false, SampleContent::FlagsAndWeights)
        .and_then(|()| traverse(all, false, SampleContent::Visibilities))
        .and_then(|()| {
            (0..planes)
                .step_by(step as usize)
                .filter(|_| step < planes)
                .try_for_each(|start| {
                    traverse(
                        PlaneRange::new(start, (start + step).min(planes)),
                        true,
                        SampleContent::Visibilities,
                    )
                })
        })
        .map_err(|error| ApplicationDispatchError::Native(error.to_string().into()))?;
    if block.capacity_bytes() > capacity {
        return Err(ApplicationDispatchError::Native(
            "a traversal outgrew the source's maximum block".into(),
        ));
    }
    Ok((blocks, capacity))
}

/// The planes of `problem`'s basis a wave divides: a cube's channels, or
/// one.
fn planes(problem: &CompiledProblem) -> u32 {
    match problem.reconstruction().basis() {
        ReconstructionBasis::ChannelLocal { channels } => {
            u32::try_from(channels).expect("a cube's channels fit a plane index")
        }
        _ => 1,
    }
}

#[cfg(test)]
mod cache_cycle_tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::ResourcePolicy;
    use crate::counting_heap::{
        HOST, context, request as base_request,
        synthetic_observation::{CELL_ARCSEC, observation},
    };
    use crate::imaging::RouteStore;

    fn cache_request(
        ms: &std::path::Path,
        image: &std::path::Path,
        extra: Value,
    ) -> ImagingRequest {
        let mut values = json!({
            "vis": ms,
            "imagename": image,
            "imsize": 256,
            "cell": format!("{CELL_ARCSEC}arcsec"),
            "weighting": "natural",
            "niter": 10,
        });
        values
            .as_object_mut()
            .expect("object")
            .extend(extra.as_object().expect("extra object").clone());
        base_request(values)
    }

    #[test]
    fn visibility_cache_hits_across_major_cycles_and_counts_exact_bytes() {
        let root = tempfile::tempdir().expect("tempdir");
        let ms = observation(root.path(), 16);
        let req = cache_request(&ms, &root.path().join("hit"), json!({}));
        let ctx = RunContext {
            host: HOST,
            ..context(ResourcePolicy::Explicit {
                workers: 2,
                memory: 4 << 30,
            })
        };
        let mut noop = || {};
        let drive = drive_batch_source_cycles(&req, &ctx, 4, &mut noop).expect("cycles");
        assert!(drive.cache_budget_bytes > 0);
        assert!(drive.cached_bytes > 0);
        assert!(drive.cached_bytes <= drive.cache_budget_bytes);
        assert_eq!(drive.misses, 1);
        assert_eq!(drive.hits, 3);
        let per_cycle = drive.blocks / 4;
        assert!(per_cycle > 0);
        assert_eq!(drive.blocks, per_cycle * 4);
        assert_eq!(drive.cached_blocks, per_cycle);
        assert_eq!(drive.ms_blocks_packed, per_cycle);
        assert_eq!(drive.spills, 0);
    }

    #[test]
    fn visibility_cache_spills_gracefully_when_headroom_is_tight() {
        if !crate::counting_heap::alone(
            "source_law::cache_cycle_tests::visibility_cache_spills_gracefully_when_headroom_is_tight",
        ) {
            return;
        }
        let root = tempfile::tempdir().expect("tempdir");
        let ms = observation(root.path(), 64);
        let req = cache_request(&ms, &root.path().join("spill"), json!({}));
        let ample_mem = 4_u64 << 30;
        let ample_policy = ResourcePolicy::Explicit {
            workers: 2,
            memory: ample_mem,
        };
        let ample = RunContext {
            host: HOST,
            ..context(ample_policy)
        };
        let mut noop = || {};
        let ample_drive = drive_batch_source_cycles(&req, &ample, 1, &mut noop).expect("ample");
        assert!(ample_drive.cache_budget_bytes > 0);
        let budget = ample_drive.cache_budget_bytes as u64;
        // Compile under ample memory, then admit the batch route with only
        // 2× cache_budget of headroom above the non-cache source + pass blocks.
        // Since cache_headroom = remaining / 4 <= budget / 2 < budget, the
        // planner must spill the cache cleanly (`cache_budget == 0`) and stream.
        let resolved = std::cell::Cell::new(None);
        let (problem, input, mut native, _resident) =
            crate::compile_run(&req, &ample, &resolved).expect("compile");
        let held_now = ample_mem.saturating_sub(casa_imaging_runtime::free_memory(
            &native.runtime.host,
            &ample_policy,
        ));
        let opening: u64 = input
            .observation
            .stores
            .iter()
            .map(|store| store.reservation.memory())
            .sum();
        let non_cache_source = ample_drive.charged.saturating_sub(budget);
        let base_only = non_cache_source.saturating_sub(opening);
        let tight_mem = held_now
            .saturating_add(base_only)
            .saturating_add(2 * ample_drive.block)
            .saturating_add(budget);
        native.runtime.resource_policy = ResourcePolicy::Explicit {
            workers: 2,
            memory: tight_mem,
        };
        let admitted = crate::native::batch_route(
            &problem,
            input.observation,
            (false, false, false),
            &native.runtime,
        )
        .expect("tight route admits without cache");
        let count = planes(&problem);
        let mut source = ObservationSource::new(
            &problem,
            &admitted.value,
            count,
            imaging::plane_bounds(&problem),
            false,
        );
        let mut spare = casa_imaging_runtime::free_memory(
            &native.runtime.host,
            &native.runtime.resource_policy,
        );
        source
            .admit_cache(
                &native.runtime.host,
                &native.runtime.resource_policy,
                spare / 2,
                &mut spare,
            )
            .expect("admit_cache");
        assert_eq!(source.cache_stats().budget_bytes, 0);
        let mut block = NativeBlock::with_layout(source.maximum_block_layout());
        let all = PlaneRange::new(0, count);
        let mut blocks = 0;
        for _ in 0..2 {
            source
                .begin(all, false, SampleContent::Visibilities)
                .expect("begin");
            while source.fill(&mut block).expect("fill") {
                blocks += 1;
            }
        }
        let stats = source.cache_stats();
        assert_eq!(stats.budget_bytes, 0);
        assert_eq!(stats.cached_bytes, 0);
        assert_eq!(stats.cached_blocks, 0);
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.ms_blocks_packed, blocks);
    }

    #[test]
    fn savemodel_preserves_cached_data_and_model_read_invalidates_cache() {
        let root = tempfile::tempdir().expect("tempdir");
        let ms = observation(root.path(), 16);
        let req = cache_request(
            &ms,
            &root.path().join("savemodel"),
            json!({ "savemodel": "modelcolumn" }),
        );
        let ctx = RunContext {
            host: HOST,
            ..context(ResourcePolicy::Explicit {
                workers: 2,
                memory: 4 << 30,
            })
        };
        let resolved = std::cell::Cell::new(None);
        let (problem, input, native, _resident) =
            crate::compile_run(&req, &ctx, &resolved).expect("compile");
        let mut admitted = crate::native::batch_route(
            &problem,
            input.observation,
            (
                input.write_model_column,
                input.write_corrected_data,
                input.predicts_final_model,
            ),
            &native.runtime,
        )
        .expect("route");
        let count = planes(&problem);
        let all = PlaneRange::new(0, count);
        let target = VisibilityWriteTarget(&admitted.value);

        // Reading DATA while savemodel writes MODEL_DATA keeps cached DATA alive.
        {
            let mut source = ObservationSource::new(
                &problem,
                &admitted.value,
                count,
                imaging::plane_bounds(&problem),
                false,
            );
            let mut spare = casa_imaging_runtime::free_memory(
                &native.runtime.host,
                &native.runtime.resource_policy,
            );
            source
                .admit_cache(
                    &native.runtime.host,
                    &native.runtime.resource_policy,
                    spare / 2,
                    &mut spare,
                )
                .expect("admit_cache");
            let maximum = source.maximum_block();
            let mut block = NativeBlock::with_capacity(maximum);
            let predictions = vec![
                Complex32::default();
                maximum.rows * maximum.channels() * maximum.correlations
            ];
            // Cycle 1: populate cache from MS and snapshot rows for parity check.
            source
                .begin(all, false, SampleContent::Visibilities)
                .expect("cycle 1");
            let mut snapshot = Vec::new();
            while source.fill(&mut block).expect("fill 1") {
                for row in 0..block.len() {
                    let r = block.row(0, row);
                    snapshot.push((
                        r.uvw_m,
                        r.frequencies_hz.to_vec(),
                        r.values.to_vec(),
                        r.weights.to_vec(block.channels(), block.correlations()),
                        r.flags.to_vec(),
                    ));
                }
            }
            let after_fill = source.cache_stats();
            assert!(after_fill.cached_blocks > 0);
            assert_eq!(after_fill.misses, 1);
            // Writing pass: bypasses cache (to emit provenance) without dropping cached DATA.
            let mut writer = target
                .begin(problem.visibility_transform())
                .expect("writer");
            source
                .begin(all, false, SampleContent::Visibilities)
                .expect("write begin");
            while source.fill(&mut block).expect("write fill") {
                let cells = block.len() * block.channels() * block.correlations();
                writer
                    .write(&block, &predictions[..cells])
                    .expect("write block");
            }
            writer.complete().expect("complete writer");
            let after_write = source.cache_stats();
            assert_eq!(after_write.cached_blocks, after_fill.cached_blocks);
            assert_eq!(
                after_write.ms_blocks_packed,
                after_fill.ms_blocks_packed * 2
            );
            // Cycle 2: still hits cached DATA and replays identical rows.
            source
                .begin(all, false, SampleContent::Visibilities)
                .expect("cycle 2");
            let mut row_cursor = 0usize;
            while source.fill(&mut block).expect("fill 2") {
                for row in 0..block.len() {
                    let r = block.row(0, row);
                    let (uvw, freqs, vals, wgts, flags) = &snapshot[row_cursor];
                    assert_eq!(&r.uvw_m, uvw);
                    assert_eq!(r.frequencies_hz, freqs.as_slice());
                    assert_eq!(r.values, vals.as_slice());
                    assert_eq!(
                        r.weights.to_vec(block.channels(), block.correlations()),
                        *wgts
                    );
                    assert_eq!(r.flags.to_vec(), *flags);
                    row_cursor += 1;
                }
            }
            assert_eq!(row_cursor, snapshot.len());
            let after_hit = source.cache_stats();
            assert_eq!(after_hit.hits, 1);
            assert_eq!(after_hit.ms_blocks_packed, after_write.ms_blocks_packed);
        }

        // Reading MODEL_DATA while write_back writes MODEL_DATA clears and bypasses cache.
        if let Some(store) = admitted.value.stores.first_mut() {
            assert!(matches!(store.store, RouteStore::Write(_)));
            store.selection.data_group = "model".to_string();
        }
        let mut source = ObservationSource::new(
            &problem,
            &admitted.value,
            count,
            imaging::plane_bounds(&problem),
            false,
        );
        let mut spare = casa_imaging_runtime::free_memory(
            &native.runtime.host,
            &native.runtime.resource_policy,
        );
        source
            .admit_cache(
                &native.runtime.host,
                &native.runtime.resource_policy,
                spare / 2,
                &mut spare,
            )
            .expect("admit_cache");
        let mut block = NativeBlock::with_layout(source.maximum_block_layout());
        source
            .begin(all, false, SampleContent::Visibilities)
            .expect("model read begin");
        let stats = source.cache_stats();
        assert_eq!(stats.cached_blocks, 0);
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.misses, 0);
        // The MSv2 observation adapter does not expose a `model` data group,
        // so attempting to bind/fill returns InvalidRequest without caching.
        let _ = source.fill(&mut block);
        assert_eq!(source.cache_stats().cached_blocks, 0);
        assert_eq!(source.cache_stats().hits, 0);
        assert_eq!(source.cache_stats().misses, 0);
    }

    #[test]
    fn post_worker_cache_admission_preserves_minor_cycle_budget() {
        if !crate::counting_heap::alone(
            "source_law::cache_cycle_tests::post_worker_cache_admission_preserves_minor_cycle_budget",
        ) {
            return;
        }
        let root = tempfile::tempdir().expect("tempdir");
        let ms = observation(root.path(), 64);
        let req = |name: &str| {
            cache_request(
                &ms,
                &root.path().join(name),
                json!({
                    "imsize": 512,
                    "deconvolver": "mtmfs",
                    "nterms": 2,
                    "scales": [0, 4],
                    "weighting": "briggs",
                    "robust": 0.0,
                    "niter": 20,
                    "cycleniter": 5,
                    "backend": "cpu",
                }),
            )
        };
        let ample_ctx = RunContext {
            host: HOST,
            ..context(ResourcePolicy::Explicit {
                workers: 4,
                memory: 4 << 30,
            })
        };
        let ample = crate::execute(&req("ample"), ample_ctx).expect("ample execute");
        let base_peak = ample
            .summary
            .phases
            .iter()
            .map(|p| p.peak_reserved_bytes.saturating_sub(p.peak_extra_bytes))
            .max()
            .unwrap_or(ample.summary.workers_demand_bytes);
        let tight_mem = base_peak.saturating_add(base_peak / 4);
        let tight_ctx = RunContext {
            host: HOST,
            ..context(ResourcePolicy::Explicit {
                workers: 4,
                memory: tight_mem,
            })
        };
        let tight = crate::execute(&req("tight"), tight_ctx).expect("tight execute");
        assert!(tight.major_cycle_count >= 1);
        assert!(tight.total_minor_iterations > 0);
    }
}
