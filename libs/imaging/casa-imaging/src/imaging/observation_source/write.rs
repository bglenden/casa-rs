// SPDX-License-Identifier: LGPL-3.0-or-later
//! The batch route's write-back (#932, step 5): the final model into the
//! `model` group (`MODEL_DATA`) and the continuum-subtracted data into the
//! `corrected` group (`CORRECTED_DATA`), through the update session the
//! route reads its batches from.
//!
//! The passes hand each block to their sink on the consumer thread, after
//! the source has refilled the batch's buffers, so the sink writes against
//! each batch's address ([`BatchAddress`]). While the writing traversal
//! runs, the source queues, in delivery order, each partition it binds
//! (its request, which the sink binds an updater to) and, for each block
//! it fills, its batch's address and the batch sample of each of its rows.
//! The runtime hands a writing pass's sink every block once, in source
//! order ([`casa_imaging_runtime::pass::VisibilitySink`]), so the sink
//! takes the queue's head and checks it against the block. It binds a
//! partition's updater before it finishes the last one's, so an MSv2
//! session holds MAIN's write lock from the first partition's updater (when
//! the first block reaches the sink, after creating and seeding a
//! `MODEL_DATA` it lacks) to the end of the pass. Today's route takes the
//! lock and creates the column when its writer begins, before the first
//! block is read.
//!
//! Each write leaves what it does not image: padding, samples the UV
//! selection excludes, the channels of a batch's span the selection leaves
//! out, the fit-only channels of a continuum transform, and the products
//! not routed. Flagged samples are written, as CASA writes them.
//!
//! Which of a time's channels are written follows CASA's final write. Its
//! last major cycle writes on the tuned selection of
//! `CubeMajorCycleAlgorithm`'s imager, whose iterator leaves a channel the
//! time's frequency bands miss out of the buffer it writes back
//! (`VisibilityIteratorImpl2::putColumnRows`), so that channel keeps its
//! contents. `SynthesisImagerVi2::predictModel`, which overwrites it where
//! tclean goes on to call it, reads the parent imager's selection, which is
//! not tuned: its per-time bands select the parent channels, including those
//! that do not reach the cube. The source keeps these predictions distinct
//! from the channels and flags used for gridding ([`WriteBack::by_band`]).

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use casa_core::measures::MjdHighPrec;
use casa_imaging_model::{
    CompiledProblem, InstrumentResponse, ReconstructionBasis, SequentialContinuumTransform,
};
use casa_imaging_runtime::pass::{NativeBlock, STREAM_SLOTS, SourceError};
use casa_ms::observation_io::UpdateSession;
use casa_observation::{
    AccessRequest, BatchAddress, Correlation, Deliver, ObservationError, PatchValues, UpdateTarget,
    Updater, WritableRole,
};
use ndarray::ArrayView3;
use num_complex::Complex32;

use super::BatchRoute;
use crate::compile::OpenedStore;
use crate::imaging::visibility_write::writes_channel;

/// What a writing traversal queues for its sink, in delivery order.
#[derive(Debug)]
pub(super) enum Delivered {
    /// A partition bound: its store, and the request the sink binds that
    /// store's updater to.
    Partition {
        /// The store's place in the route.
        store: usize,
        /// The partition's request.
        request: AccessRequest,
    },
    /// A block filled.
    Block(Provenance),
}

/// Where a block's rows come from.
#[derive(Debug)]
pub(super) struct Provenance {
    /// Its batch's address.
    pub(super) address: BatchAddress,
    /// The batch sample of each of its rows.
    pub(super) samples: Vec<u32>,
    /// Whether the window's frequency bands select each of the block's
    /// channels at each of the batch's times, `[time][channel]`; empty when
    /// every channel is written.
    pub(super) in_band: Vec<bool>,
    /// The spectral window key its rows carry ([`super::StoreKeys`]).
    pub(super) spectral_window: u32,
}

/// The provenance queue, and whether a sink waits for it.
#[derive(Debug, Default)]
struct Queue {
    armed: bool,
    parent_prediction: bool,
    entries: VecDeque<Delivered>,
}

/// What a writing run's stores share: the columns each store's update
/// session writes, and the queue between the source and its sink.
pub(crate) struct WriteBack {
    /// Whether the sessions' targets are the model's (first) and the
    /// corrected data's.
    model: bool,
    corrected: bool,
    /// Whether a time's frequency bands limit the channels written.
    by_band: bool,
    /// Whether CASA's continuum prediction suppresses every model
    /// correlation of a partly flagged native channel.
    collapse_model_flags: bool,
    queue: Mutex<Queue>,
}

impl WriteBack {
    /// The write-back of a run writing the model when `model` and the
    /// corrected data when `corrected`, limited at each time to the
    /// channels its frequency bands select when `by_band`.
    pub(crate) fn new(
        problem: &CompiledProblem,
        model: bool,
        corrected: bool,
        by_band: bool,
    ) -> Self {
        let equation = problem.science().measurement_equation();
        // GridFT and MosaicFT use FTMachine::getInterpolateArrays. Its direct
        // continuum path calls setSpectralFlag, which ORs correlations
        // for the non-pseudo-I imaging modes supported here. MultiTermFTNew
        // invokes the same GridFT for each Taylor term.
        let collapse_model_flags = model
            && problem.visibility_transform().is_none()
            && matches!(
                problem.reconstruction().basis(),
                ReconstructionBasis::Constant | ReconstructionBasis::Taylor { .. }
            )
            && matches!(
                equation.instrument_response(),
                InstrumentResponse::Scalar | InstrumentResponse::PrimaryBeam
            )
            && equation.w_projection().is_none()
            && equation.aw_projection().is_none()
            && problem.geometry().domains().iter().all(|domain| {
                !matches!(
                    domain.gridder_override(),
                    casa_imaging_model::DomainGridderOverride::WProjection(_)
                )
            });
        Self {
            model,
            corrected,
            by_band,
            collapse_model_flags,
            queue: Mutex::default(),
        }
    }

    /// An update session over `observation`, one store of the run, writing
    /// this write-back's columns. A MeasurementSet's `MODEL_DATA` or an
    /// MSv4's `model` data group (`VISIBILITY_MODEL` when created; an
    /// existing `model` group keeps its own variable name) is created and
    /// seeded from the initial model when missing. MSv2 can create
    /// `CORRECTED_DATA` from DATA. MSv4 updates its existing corrected group.
    ///
    /// # Errors
    ///
    /// When the session cannot open over the observation or a target
    /// cannot be resolved ([`UpdateSession::over_msv2`],
    /// [`UpdateSession::over_msv4`]).
    pub(crate) fn session(
        &self,
        observation: OpenedStore,
    ) -> Result<UpdateSession, ObservationError> {
        let mut targets = Vec::with_capacity(2);
        if self.model {
            targets.push(UpdateTarget {
                create: true,
                ..UpdateTarget::new("model", WritableRole::Visibilities)
            });
        }
        if self.corrected {
            targets.push(UpdateTarget {
                create: matches!(&observation, OpenedStore::V2(_)),
                ..UpdateTarget::new("corrected", WritableRole::Visibilities)
            });
        }
        match observation {
            OpenedStore::V2(observation) => UpdateSession::over_msv2(*observation, &targets),
            OpenedStore::V4(observation) => UpdateSession::over_msv4(observation, &targets),
        }
    }

    /// Whether a time's frequency bands limit the channels written.
    pub(super) const fn by_band(&self) -> bool {
        self.by_band
    }

    /// The sessions' targets, every one of which each write gives values
    /// for.
    fn targets(&self, model: bool, corrected: bool) -> Vec<usize> {
        let mut targets = Vec::with_capacity(2);
        if model {
            targets.push(0);
        }
        if corrected {
            targets.push(usize::from(self.model));
        }
        targets
    }

    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the visibility traversal beginning now writes back: a sink
    /// has begun and waits for it.
    ///
    /// # Errors
    ///
    /// When an earlier traversal's provenance was left unwritten.
    pub(super) fn writing(&self) -> Result<bool, SourceError> {
        let queue = self.queue();
        if !queue.entries.is_empty() {
            return Err(
                "a writing traversal began before the last one's blocks were written".into(),
            );
        }
        Ok(queue.armed)
    }

    /// Whether the armed traversal reads the untuned parent selection.
    pub(crate) fn parent_prediction(&self) -> bool {
        self.queue().parent_prediction
    }

    /// Whether this write needs CASA's separate final parent prediction.
    pub(crate) const fn predicts_final_model(&self) -> bool {
        self.model && !self.by_band
    }

    /// Whether the route writes continuum-corrected data.
    pub(crate) const fn writes_corrected(&self) -> bool {
        self.corrected
    }

    /// Whether the route writes predicted model visibilities.
    pub(crate) const fn writes_model(&self) -> bool {
        self.model
    }

    /// Queue `entry` for the sink.
    pub(super) fn deliver(&self, entry: Delivered) {
        self.queue().entries.push_back(entry);
    }

    /// What one partition's write holds beyond the passes', for its
    /// traversal `request` of its store's `session` ([`WriteCharge`]).
    /// `bands` says whether a time reads only some of its channels.
    pub(super) fn write_bytes(
        &self,
        session: &UpdateSession,
        request: &AccessRequest,
        bands: bool,
    ) -> Result<WriteCharge, SourceError> {
        let targets = self.targets(self.model, self.corrected);
        let updater = session.write_bytes(request, &targets)?;
        let estimate = session.observation().estimate(request)?;
        let partition = estimate
            .partitions
            .first()
            .ok_or("an estimate without its partition")?;
        let samples = partition.samples_per_batch();
        let entry = session
            .observation()
            .catalogue()
            .partition(partition.partition);
        let products = match &request.correlations.deliver {
            Deliver::These(products) => products.len(),
            _ => entry.correlations.len(),
        };
        let elements = samples * request.channels.len() * products;
        let patch = elements * (targets.len() * size_of::<Complex32>() + size_of::<bool>());
        let in_band = if bands {
            partition.times_per_batch * request.channels.len() * size_of::<bool>()
        } else {
            0
        };
        let block_provenance = samples * size_of::<u32>()
            + partition.times_per_batch * size_of::<f64>()
            + products * size_of::<Correlation>()
            + in_band;
        Ok(WriteCharge {
            updater: updater as u64,
            patch: patch as u64,
            block_provenance: block_provenance as u64,
            partition_bytes: access_request_heap_bytes(request),
            partition_count: 1,
        })
    }
}

/// Owned heap bytes retained by one queued `Delivered::Partition` request.
fn access_request_heap_bytes(request: &AccessRequest) -> u64 {
    let partitions = request.partitions.capacity() * size_of::<casa_observation::PartitionId>();
    let group = request.data_group.capacity();
    let fields = match &request.fields {
        casa_observation::FieldSelection::All => 0,
        casa_observation::FieldSelection::Only(fields) => {
            fields.capacity() * size_of::<casa_observation::FieldId>()
        }
    };
    let correlations = match &request.correlations.deliver {
        Deliver::All => 0,
        Deliver::These(products) => products.capacity() * size_of::<Correlation>(),
    };
    (partitions + group + fields + correlations) as u64
}

/// What a writing traversal holds beyond the passes', keeping per-block and
/// per-partition provenance costs separate until a caller supplies its maximum
/// in-flight block bound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WriteCharge {
    /// Largest updater writing its largest batch
    /// ([`UpdateSession::write_bytes`]).
    pub(crate) updater: u64,
    /// Largest patch assembled for one batch (each target's values and mask).
    pub(crate) patch: u64,
    /// Largest owned heap bytes of one queued block provenance record
    /// (excluding the queue's `Delivered` slot).
    pub(crate) block_provenance: u64,
    /// Summed owned heap bytes of all `Delivered::Partition` requests queued
    /// in one traversal (including empty partitions).
    pub(crate) partition_bytes: u64,
    /// Maximum partition-transition entries queued in one traversal.
    pub(crate) partition_count: usize,
}

impl WriteCharge {
    /// Queue-cost view passed into W-stacking planning and admission.
    pub(crate) fn wstack_queue(self) -> casa_imaging_runtime::pass::WStackWriteQueue {
        casa_imaging_runtime::pass::WStackWriteQueue {
            entry_slot_bytes: size_of::<Delivered>() as u64,
            block_bytes: self.block_provenance,
            partition_bytes: self.partition_bytes,
            partition_count: self.partition_count,
        }
    }

    /// Total bytes charged for the two-slot streaming pipeline (plus the
    /// block being written and all partition transitions).
    pub(crate) fn bytes(self) -> u64 {
        self.updater
            .saturating_add(self.patch)
            .saturating_add(self.wstack_queue().bytes(STREAM_SLOTS + 1))
    }
}

/// The sink of a writing pass on the batch route: each block's values
/// written to its batch, at the samples, channels and products the block
/// holds, through its store's update session.
pub(crate) struct BatchWriter<'a> {
    route: &'a BatchRoute,
    write_back: &'a WriteBack,
    transform: Option<&'a SequentialContinuumTransform>,
    model_target: bool,
    corrected_target: bool,
    updater: Option<Box<dyn Updater + 'a>>,
    /// The patch's mask and each column's values, reused from batch to
    /// batch.
    written: Vec<bool>,
    model: Vec<Complex32>,
    corrected: Vec<Complex32>,
    samples: u64,
}

impl<'a> BatchWriter<'a> {
    /// A sink for the next visibility traversal of `route`, which the
    /// source then records the provenance of. `CORRECTED_DATA` holds the
    /// output of `transform`.
    pub(crate) fn begin(
        route: &'a BatchRoute,
        transform: Option<&'a SequentialContinuumTransform>,
    ) -> Result<Self, SourceError> {
        let write_back = route
            .write_back()
            .ok_or("the batch route was opened to read only")?;
        Self::begin_targets(
            route,
            transform,
            write_back.model,
            write_back.corrected,
            false,
        )
    }

    /// A single-column traversal, either the parent model prediction or
    /// the tuned continuum-corrected data.
    pub(crate) fn begin_targets(
        route: &'a BatchRoute,
        transform: Option<&'a SequentialContinuumTransform>,
        model: bool,
        corrected: bool,
        parent_prediction: bool,
    ) -> Result<Self, SourceError> {
        let write_back = route
            .write_back()
            .ok_or("the batch route was opened to read only")?;
        if (model && !write_back.model)
            || (corrected && !write_back.corrected)
            || (!model && !corrected)
        {
            return Err("the traversal's write targets were not opened".into());
        }
        if corrected && transform.is_none() {
            return Err("CORRECTED_DATA is written only by a continuum transform".into());
        }
        let mut queue = write_back.queue();
        queue.entries = VecDeque::new();
        queue.armed = true;
        queue.parent_prediction = parent_prediction;
        drop(queue);
        Ok(Self {
            route,
            write_back,
            transform,
            model_target: model,
            corrected_target: corrected,
            updater: None,
            written: Vec::new(),
            model: Vec::new(),
            corrected: Vec::new(),
            samples: 0,
        })
    }

    /// Whether the write needs model predictions.
    pub(crate) const fn needs_predictions(&self) -> bool {
        self.model_target
    }

    /// Write `block`'s predictions, `[row][channel][correlation]`, to the
    /// model and its values to the corrected data, on the channels that
    /// reach the line output.
    pub(crate) fn write(
        &mut self,
        block: &NativeBlock,
        predictions: &[Complex32],
    ) -> Result<(), SourceError> {
        let provenance = self.next_block()?;
        check(block, &provenance)?;
        let Provenance {
            address,
            samples,
            in_band,
            ..
        } = provenance;
        let [batch_samples, channels, products] = address.shape();
        let first = address.channels().start;
        let entry = address.catalogue().partition(address.partition());
        let per_time = entry.baselines.len();
        let channel_of = block
            .channel_indices()
            .iter()
            .map(|channel| {
                (*channel as usize)
                    .checked_sub(first)
                    .filter(|channel| *channel < address.channels().len())
            })
            .collect::<Option<Vec<_>>>()
            .ok_or("a block holds a channel its batch does not deliver")?;
        let product_of = block
            .correlation_indices()
            .iter()
            .map(|index| {
                address
                    .correlations()
                    .iter()
                    .position(|product| *product == entry.correlations[*index as usize])
            })
            .collect::<Option<Vec<_>>>()
            .ok_or("a block holds a product its batch does not deliver")?;
        let len = batch_samples * channels * products;
        let (model, corrected) = (self.model_target, self.corrected_target);
        reset(&mut self.written, len, true, false);
        reset(&mut self.model, len, model, Complex32::default());
        reset(&mut self.corrected, len, corrected, Complex32::default());
        let cells = block.channels() * block.correlations();
        let columns = u64::from(model) + u64::from(corrected);
        for (row, sample) in samples.iter().enumerate() {
            let context = block.header(row).context;
            // A continuum transform reads one MeasurementSet (compile
            // refuses several), whose keys are its own numbers.
            let rule = self.transform.and_then(|transform| {
                transform.rule(context.field as i32, context.spectral_window)
            });
            let values = block.row(0, row).values;
            let model_flags = (model && self.write_back.collapse_model_flags)
                .then(|| block.prediction_row(0, row).flags);
            for (k, channel) in channel_of.iter().enumerate() {
                let read = in_band.is_empty()
                    || in_band[*sample as usize / per_time * block.channels() + k];
                if !read || !writes_channel(rule, block.channel_indices()[k]) {
                    continue;
                }
                let first_cell = k * block.correlations();
                let write_prediction = model
                    && model_flags
                        .is_none_or(|flags| !flags.channel_any_flagged(block.correlations(), k));
                // CASA starts its model buffer at zero and writes the
                // suppressed channels too, replacing any previous model.
                for (j, product) in product_of.iter().enumerate() {
                    let at = (*sample as usize * channels + channel) * products + product;
                    let cell = first_cell + j;
                    self.written[at] = true;
                    if write_prediction {
                        self.model[at] = predictions[row * cells + cell];
                    }
                    if corrected {
                        self.corrected[at] = values[cell];
                    }
                    self.samples += columns;
                }
            }
        }
        let shape = (batch_samples, channels, products);
        let written = ArrayView3::from_shape(shape, &self.written)?;
        let mut patch = Vec::with_capacity(2);
        for (writes, values) in [(model, &self.model), (corrected, &self.corrected)] {
            if writes {
                patch.push(PatchValues::Visibilities {
                    values: ArrayView3::from_shape(shape, values)?,
                    written: Some(written),
                });
            }
        }
        self.updater
            .as_mut()
            .ok_or("a block before its partition")?
            .write_at(&address, &patch)?;
        Ok(())
    }

    /// The next block's provenance, binding the updater of each partition
    /// queued before it.
    fn next_block(&mut self) -> Result<Provenance, SourceError> {
        loop {
            let next = self.write_back.queue().entries.pop_front();
            match next.ok_or("a block without its batch's provenance")? {
                Delivered::Partition { store, request } => self.bind(store, &request)?,
                Delivered::Block(provenance) => return Ok(provenance),
            }
        }
    }

    /// Bind the updater of the partition `request` of store `store` reads,
    /// then finish the last partition's: the two overlap, so an MSv2
    /// session keeps MAIN's lock from one of its partitions to the next.
    fn bind(&mut self, store: usize, request: &AccessRequest) -> Result<(), SourceError> {
        let session = self.route.stores[store]
            .session()
            .ok_or("a writing run's store was opened to read only")?;
        let updater = session.updater(
            request,
            &self
                .write_back
                .targets(self.model_target, self.corrected_target),
        )?;
        if let Some(last) = self.updater.replace(updater) {
            last.finish()?;
        }
        Ok(())
    }

    /// Finish the last partition's update; returns the cells written.
    pub(crate) fn complete(mut self) -> Result<u64, SourceError> {
        // Partitions bound after the last block hold nothing to write, but
        // their updaters prepare the columns as the others did.
        loop {
            let Some(entry) = self.write_back.queue().entries.pop_front() else {
                break;
            };
            let Delivered::Partition { store, request } = entry else {
                return Err("a block's provenance was left unwritten".into());
            };
            self.bind(store, &request)?;
        }
        if let Some(last) = self.updater.take() {
            last.finish()?;
        }
        Ok(self.samples)
    }
}

impl Drop for BatchWriter<'_> {
    fn drop(&mut self) {
        let mut queue = self.write_back.queue();
        queue.armed = false;
        queue.entries = VecDeque::new();
    }
}

/// `buffer` as `len` elements of `fill`, or empty when not `used`; grown to
/// exactly `len` when it holds less, so its capacity is the largest batch's.
fn reset<T: Copy>(buffer: &mut Vec<T>, len: usize, used: bool, fill: T) {
    buffer.clear();
    if used {
        buffer.reserve_exact(len);
        buffer.resize(len, fill);
    }
}

/// Refuse a block whose provenance is not its own: as many rows as the
/// samples recorded, each in the recorded spectral window, at its sample's
/// time and on its baseline. The times are the batch's own (the source
/// takes a row's from the same epochs), so a block of another batch of the
/// partition, which shares its baselines, is refused too, as is a block of
/// another window's partition at the same times.
fn check(block: &NativeBlock, provenance: &Provenance) -> Result<(), SourceError> {
    let Provenance {
        address,
        samples,
        in_band,
        spectral_window,
    } = provenance;
    let baselines = &address.catalogue().partition(address.partition()).baselines;
    let time = address.time();
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let matches = samples.len() == block.len()
        && (in_band.is_empty()
            || in_band.len() == address.samples() / baselines.len() * block.channels())
        && samples.iter().enumerate().all(|(row, sample)| {
            let sample = *sample as usize;
            let context = &block.header(row).context;
            sample < address.samples() && {
                let baseline = baselines[sample % baselines.len()];
                context.spectral_window == *spectral_window
                    && context.antennas == [baseline.antenna1.0, baseline.antenna2.0]
                    && context.time_s.to_bits()
                        == time
                            .seconds_since(sample / baselines.len(), mjd_zero)
                            .to_bits()
            }
        });
    if matches {
        Ok(())
    } else {
        Err("a block's rows are not the samples its source recorded for it".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_observation::{
        CorrelationRequest, FieldId, FieldSelection, FlagsFrom, Grouping, PartitionId, Roles,
        TimeSelection, WeightRequest,
    };

    #[test]
    fn write_charge_accounts_for_ring_capacity_and_request_heap() {
        let mut fields = Vec::with_capacity(8);
        fields.extend([FieldId(0), FieldId(2)]);
        let mut products = Vec::with_capacity(4);
        products.extend([Correlation::XX, Correlation::YY]);
        let mut group = String::with_capacity(16);
        group.push_str("DATA");
        let mut partitions = Vec::with_capacity(2);
        partitions.push(PartitionId(3));
        let request = AccessRequest {
            partitions,
            data_group: group,
            roles: Roles::PAYLOAD,
            weights: WeightRequest::Stored,
            channels: 0..16,
            times: TimeSelection::All,
            fields: FieldSelection::Only(fields),
            correlations: CorrelationRequest {
                deliver: Deliver::These(products),
                flags_from: FlagsFrom::Delivered,
            },
            grouping: Grouping::None,
            batch_bytes: 1024,
        };
        let expected_req = 2 * size_of::<PartitionId>()
            + 16
            + 8 * size_of::<FieldId>()
            + 4 * size_of::<Correlation>();
        assert_eq!(access_request_heap_bytes(&request), expected_req as u64);

        let charge = WriteCharge {
            updater: 1_000,
            patch: 2_000,
            block_provenance: 500,
            partition_bytes: 31 * expected_req as u64,
            partition_count: 31,
        };
        let q = charge.wstack_queue();
        assert_eq!(q.entry_slot_bytes, size_of::<Delivered>() as u64);
        // 310 blocks + 31 partitions = 341 entries => 512 ring slots.
        assert_eq!(
            q.bytes(310),
            512 * size_of::<Delivered>() as u64 + 310 * 500 + 31 * expected_req as u64
        );
        // 2-slot pipeline: 3 blocks + 31 partitions = 34 entries => 64 ring slots.
        assert_eq!(
            charge.bytes(),
            1_000 + 2_000 + 64 * size_of::<Delivered>() as u64 + 3 * 500 + 31 * expected_req as u64
        );
    }
}
