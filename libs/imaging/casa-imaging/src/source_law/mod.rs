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
use casa_imaging_runtime::pass::{BoundedSource, NativeBlock, SampleContent, source_block_bytes};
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
    let passes = source_block_bytes(source().maximum_block());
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
    let passes = source_block_bytes(source().maximum_block());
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
    let write = target.retained_bytes().map_err(failed)?;
    let mut source = source();
    let maximum = source.maximum_block();
    let mut block = NativeBlock::with_capacity(maximum);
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
    let passes = source_block_bytes(maximum);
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
    let maximum = source.maximum_block();
    let mut block = NativeBlock::with_capacity(maximum);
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
    let mut block = NativeBlock::with_capacity(source.maximum_block());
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
    let mut block = NativeBlock::with_capacity(source.maximum_block());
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
