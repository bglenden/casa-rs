// SPDX-License-Identifier: LGPL-3.0-or-later
//! Internal chunk execution helpers for read-only lattice traversal.
//!
//! These helpers keep traversal/execution structure out of higher-level
//! algorithms such as statistics while remaining crate-internal for now.

use std::collections::BTreeMap;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread;

use crate::element::LatticeElement;
use crate::error::LatticeError;
use crate::lattice::Lattice;
use crate::traversal::{
    TraversalChunk, TraversalCursor, TraversalCursorIter, TraversalIter, TraversalSpec,
};

/// Caller-selected execution policy for lattice and image work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ExecutionPolicy {
    /// Derive a plan from explicit workload and resource inputs.
    #[default]
    Auto,
    /// Force a plain serial traversal.
    Serial,
    /// Use one worker and a bounded producer/consumer queue.
    Pipelined {
        /// Number of chunks buffered between producer and consumer.
        prefetch_depth: usize,
    },
    /// Use exactly the requested worker count and queue depth.
    Parallel {
        /// Number of worker threads (at least 2).
        workers: usize,
        /// Number of chunks buffered between stages (at least 1).
        prefetch_depth: usize,
    },
}

/// Whether the source can benefit from producer/consumer overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceResidency {
    /// Source pixels are already resident in process memory.
    Resident,
    /// Source pixels live on disk / paged storage.
    Persistent,
}

/// Resource limits assigned to an execution owner.
///
/// Application runtimes can reserve a slice from their process-level memory
/// ledger and pass it here. The planner never samples host state or competes
/// with other consumers on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionResources {
    /// Byte budget reserved for worker state and queued prefetch buffers.
    pub memory_budget_bytes: usize,
    /// Upper bound on worker threads for this operation.
    pub worker_limit: usize,
    /// Upper bound on queue depth for this operation.
    pub prefetch_cap: usize,
}

impl ExecutionResources {
    /// Resources that preserve the historical unconstrained library default.
    /// Applications should prefer an explicitly reserved budget.
    pub fn library_default() -> Self {
        Self {
            memory_budget_bytes: usize::MAX,
            worker_limit: std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1),
            prefetch_cap: usize::MAX,
        }
    }
}

impl Default for ExecutionResources {
    fn default() -> Self {
        Self::library_default()
    }
}

/// Exact workload and resource facts consumed by [`plan_execution`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionInputs {
    /// Total number of traversal chunks to process.
    pub task_count: usize,
    /// Estimated byte size of one chunk buffer.
    pub chunk_bytes: usize,
    /// Estimated byte size of per-worker state.
    pub per_worker_state_bytes: usize,
    /// Assigned memory budget in bytes.
    pub memory_budget_bytes: usize,
    /// Number of host workers available to the caller.
    pub available_workers: usize,
    /// Caller-imposed maximum worker count.
    pub requested_worker_limit: usize,
    /// Whether the underlying source is resident or persistent.
    pub source_residency: SourceResidency,
    /// Whether the execution path supports bounded prefetch queues.
    pub prefetch_capability: bool,
    /// Caller-configured cap on prefetch queue depth.
    pub configured_prefetch_cap: usize,
}

/// Resolved execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    /// Single-threaded traversal with no queue overlap.
    Serial,
    /// Single consumer overlapping with a producer through a bounded queue.
    Pipelined,
    /// Multiple workers consuming through bounded queues.
    Parallel,
}

/// Deterministic byte-aware execution plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionPlan {
    /// Selected execution mode.
    pub mode: ExecutionMode,
    /// Resolved number of workers.
    pub workers: usize,
    /// Resolved queue depth in chunks.
    pub prefetch_depth: usize,
    /// Charged worker-state bytes (`workers * per_worker_state_bytes.max(1)`).
    pub worker_state_bytes: usize,
    /// Charged prefetch-queue bytes (`prefetch_depth * chunk_bytes.max(1)`).
    pub prefetch_bytes: usize,
    /// Total planned resident bytes (`worker_state_bytes + prefetch_bytes`).
    pub planned_resident_bytes: usize,
}

/// Invalid workload, policy, or resource inputs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExecutionPlanError {
    /// Arithmetic overflow while calculating byte charges.
    #[error("execution planning overflow while computing {0}")]
    Overflow(&'static str),
    /// Requested policy violates workload or resource constraints.
    #[error("invalid execution policy: {0}")]
    InvalidPolicy(String),
    /// Assigned memory budget cannot cover the resolved plan.
    #[error("execution needs {required_bytes} bytes but only {budget_bytes} bytes were assigned")]
    InsufficientMemory {
        /// Minimum bytes needed for the plan.
        required_bytes: usize,
        /// Byte budget assigned by the caller.
        budget_bytes: usize,
    },
}

/// Resolves one execution plan from checked workload/resource formulas.
pub fn plan_execution(
    policy: ExecutionPolicy,
    inputs: ExecutionInputs,
) -> Result<ExecutionPlan, ExecutionPlanError> {
    if inputs.task_count == 0 {
        return Ok(ExecutionPlan {
            mode: ExecutionMode::Serial,
            workers: 0,
            prefetch_depth: 0,
            worker_state_bytes: 0,
            prefetch_bytes: 0,
            planned_resident_bytes: 0,
        });
    }
    if inputs.available_workers == 0 || inputs.requested_worker_limit == 0 {
        return Err(ExecutionPlanError::InvalidPolicy(
            "worker availability and caller worker limit must be positive".to_string(),
        ));
    }

    let state_charge = inputs.per_worker_state_bytes.max(1);
    let chunk_charge = inputs.chunk_bytes.max(1);
    let worker_cap = inputs
        .available_workers
        .min(inputs.requested_worker_limit)
        .min(inputs.task_count);

    let finish = |mode, workers: usize, prefetch_depth: usize| {
        let worker_state_bytes = workers
            .checked_mul(state_charge)
            .ok_or(ExecutionPlanError::Overflow("worker state bytes"))?;
        let prefetch_bytes = prefetch_depth
            .checked_mul(chunk_charge)
            .ok_or(ExecutionPlanError::Overflow("prefetch bytes"))?;
        let planned_resident_bytes = worker_state_bytes
            .checked_add(prefetch_bytes)
            .ok_or(ExecutionPlanError::Overflow("planned resident bytes"))?;
        if planned_resident_bytes > inputs.memory_budget_bytes {
            return Err(ExecutionPlanError::InsufficientMemory {
                required_bytes: planned_resident_bytes,
                budget_bytes: inputs.memory_budget_bytes,
            });
        }
        Ok(ExecutionPlan {
            mode,
            workers,
            prefetch_depth,
            worker_state_bytes,
            prefetch_bytes,
            planned_resident_bytes,
        })
    };

    match policy {
        ExecutionPolicy::Serial => finish(ExecutionMode::Serial, 1, 0),
        ExecutionPolicy::Pipelined { prefetch_depth } => {
            if !inputs.prefetch_capability || inputs.source_residency != SourceResidency::Persistent
            {
                return Err(ExecutionPlanError::InvalidPolicy(
                    "pipelining requires a persistent source with prefetch support".to_string(),
                ));
            }
            if prefetch_depth == 0 {
                return Err(ExecutionPlanError::InvalidPolicy(
                    "pipelined prefetch depth must be positive".to_string(),
                ));
            }
            if prefetch_depth > inputs.configured_prefetch_cap {
                return Err(ExecutionPlanError::InvalidPolicy(format!(
                    "prefetch depth {prefetch_depth} exceeds the configured cap"
                )));
            }
            if prefetch_depth > inputs.task_count {
                return Err(ExecutionPlanError::InvalidPolicy(format!(
                    "pipelined prefetch depth {prefetch_depth} exceeds {} available tasks",
                    inputs.task_count
                )));
            }
            finish(ExecutionMode::Pipelined, 1, prefetch_depth)
        }
        ExecutionPolicy::Parallel {
            workers,
            prefetch_depth,
        } => {
            if !inputs.prefetch_capability {
                return Err(ExecutionPlanError::InvalidPolicy(
                    "parallel execution requires prefetch support".to_string(),
                ));
            }
            if workers < 2 {
                return Err(ExecutionPlanError::InvalidPolicy(
                    "parallel execution requires at least two workers".to_string(),
                ));
            }
            if workers > worker_cap {
                return Err(ExecutionPlanError::InvalidPolicy(format!(
                    "parallel worker count {workers} exceeds the assigned work/resource cap {worker_cap}",
                )));
            }
            if prefetch_depth == 0 {
                return Err(ExecutionPlanError::InvalidPolicy(
                    "parallel prefetch depth must be positive".to_string(),
                ));
            }
            if prefetch_depth > inputs.configured_prefetch_cap {
                return Err(ExecutionPlanError::InvalidPolicy(format!(
                    "prefetch depth {prefetch_depth} exceeds the configured cap"
                )));
            }
            if prefetch_depth > inputs.task_count {
                return Err(ExecutionPlanError::InvalidPolicy(format!(
                    "parallel prefetch depth {prefetch_depth} exceeds {} available tasks",
                    inputs.task_count
                )));
            }
            finish(ExecutionMode::Parallel, workers, prefetch_depth)
        }
        ExecutionPolicy::Auto => {
            let max_workers = worker_cap.min(inputs.memory_budget_bytes / state_charge);
            if max_workers == 0 {
                return Err(ExecutionPlanError::InsufficientMemory {
                    required_bytes: state_charge,
                    budget_bytes: inputs.memory_budget_bytes,
                });
            }
            if inputs.prefetch_capability && inputs.configured_prefetch_cap > 0 {
                if let Some(budget_for_workers) =
                    inputs.memory_budget_bytes.checked_sub(chunk_charge)
                {
                    let parallel_workers = max_workers.min(budget_for_workers / state_charge);
                    if parallel_workers >= 2 {
                        let worker_state_bytes = parallel_workers
                            .checked_mul(state_charge)
                            .ok_or(ExecutionPlanError::Overflow("worker state bytes"))?;
                        let remaining_budget = inputs.memory_budget_bytes - worker_state_bytes;
                        let target_prefetch =
                            inputs.task_count.saturating_sub(parallel_workers).max(1);
                        let prefetch_depth = inputs
                            .configured_prefetch_cap
                            .min(target_prefetch)
                            .min(remaining_budget / chunk_charge);
                        if prefetch_depth > 0 {
                            return finish(
                                ExecutionMode::Parallel,
                                parallel_workers,
                                prefetch_depth,
                            );
                        }
                    }
                }
                if inputs.source_residency == SourceResidency::Persistent {
                    let remaining_budget = inputs.memory_budget_bytes - state_charge;
                    let remaining_tasks = inputs.task_count.saturating_sub(1);
                    let prefetch_depth = inputs
                        .configured_prefetch_cap
                        .min(remaining_tasks)
                        .min(remaining_budget / chunk_charge);
                    if prefetch_depth > 0 {
                        return finish(ExecutionMode::Pipelined, 1, prefetch_depth);
                    }
                }
            }
            finish(ExecutionMode::Serial, 1, 0)
        }
    }
}

/// Internal strategy selector for owned read-chunk execution.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadChunkExecutionStrategy {
    Serial,
    Pipelined(PipelinedReadChunkConfig),
    Parallel(ParallelReadChunkConfig),
}

/// Configuration for the internal overlap-only read-chunk pipeline.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PipelinedReadChunkConfig {
    pub prefetch_depth: usize,
}

/// Configuration for the internal parallel read-chunk pipeline.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParallelReadChunkConfig {
    pub workers: usize,
    pub prefetch_depth: usize,
}

/// Configuration for the internal cursor map/write pipeline.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CursorMapWriteConfig {
    pub prefetch_depth: usize,
}

/// Internal producer/worker/writer strategy for ordered cursor map/write
/// workloads with optional parallel mapping.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderedCursorMapWriteExecutionStrategy {
    Serial,
    Pipelined(CursorMapWriteConfig),
    Parallel(ParallelReadChunkConfig),
}

/// Owned read-only chunk task passed to internal execution helpers.
#[doc(hidden)]
#[derive(Debug)]
pub struct ChunkTask<T> {
    pub cursor: TraversalCursor,
    pub data: ndarray::ArrayD<T>,
}

impl<T> From<TraversalChunk<T>> for ChunkTask<T> {
    fn from(chunk: TraversalChunk<T>) -> Self {
        Self {
            cursor: chunk.cursor,
            data: chunk.data,
        }
    }
}

struct CancelState {
    cancelled: AtomicBool,
    first_error: Mutex<Option<LatticeError>>,
    signal_tx: Mutex<Option<crossbeam_channel::Sender<()>>>,
    signal_rx: crossbeam_channel::Receiver<()>,
}

impl CancelState {
    fn new() -> Self {
        let (signal_tx, signal_rx) = crossbeam_channel::bounded::<()>(0);
        Self {
            cancelled: AtomicBool::new(false),
            first_error: Mutex::new(None),
            signal_tx: Mutex::new(Some(signal_tx)),
            signal_rx,
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn fail(&self, err: LatticeError) {
        {
            let mut guard = self.first_error.lock().expect("lock not poisoned");
            if guard.is_none() {
                *guard = Some(err);
            }
        }
        self.cancelled.store(true, Ordering::Release);
        drop(self.signal_tx.lock().expect("lock not poisoned").take());
    }

    fn take_error(&self) -> Option<LatticeError> {
        self.first_error.lock().expect("lock not poisoned").take()
    }
}

fn send_cancellable<T>(tx: &crossbeam_channel::Sender<T>, item: T, cancel: &CancelState) -> bool {
    if cancel.is_cancelled() {
        return false;
    }
    crossbeam_channel::select! {
        send(tx, item) -> res => res.is_ok(),
        recv(cancel.signal_rx) -> _ => false,
    }
}

fn recv_cancellable<T>(rx: &crossbeam_channel::Receiver<T>, cancel: &CancelState) -> Option<T> {
    if cancel.is_cancelled() {
        return None;
    }
    crossbeam_channel::select! {
        recv(rx) -> res => res.ok(),
        recv(cancel.signal_rx) -> _ => None,
    }
}

#[cfg(test)]
/// Fold over owned read-only chunks in traversal order.
pub(crate) fn try_fold_read_chunks<T: LatticeElement, Acc>(
    lattice: &dyn Lattice<T>,
    spec: TraversalSpec,
    mut acc: Acc,
    mut f: impl FnMut(&mut Acc, ChunkTask<T>) -> Result<(), LatticeError>,
) -> Result<Acc, LatticeError> {
    for chunk in TraversalIter::new(lattice, spec) {
        f(&mut acc, chunk?.into())?;
    }
    Ok(acc)
}

/// Produce values from traversal cursors and consume them in traversal order
/// while allowing the mapping stage to run serially, pipelined, or in parallel.
#[doc(hidden)]
pub fn try_map_traversal_cursors_ordered_with_strategy<Out, State, Init, Map, Consume>(
    full_shape: &[usize],
    cursor_shape: &[usize],
    spec: TraversalSpec,
    strategy: OrderedCursorMapWriteExecutionStrategy,
    init_state: Init,
    map_cursor: Map,
    mut consume: Consume,
) -> Result<(), LatticeError>
where
    Out: Send,
    Init: Fn() -> State + Sync + Send,
    Map: Fn(&mut State, TraversalCursor) -> Result<Out, LatticeError> + Sync + Send,
    Consume: FnMut(Out) -> Result<(), LatticeError> + Send,
{
    match strategy {
        OrderedCursorMapWriteExecutionStrategy::Serial => {
            let mut state = init_state();
            for cursor in TraversalCursorIter::new(full_shape.to_vec(), cursor_shape.to_vec(), spec)
            {
                let item = map_cursor(&mut state, cursor?)?;
                consume(item)?;
            }
            Ok(())
        }
        OrderedCursorMapWriteExecutionStrategy::Pipelined(config) => run_ordered_pipelined(
            full_shape,
            cursor_shape,
            spec,
            config,
            init_state,
            map_cursor,
            consume,
        ),
        OrderedCursorMapWriteExecutionStrategy::Parallel(config) => run_ordered_parallel(
            full_shape,
            cursor_shape,
            spec,
            config,
            init_state,
            map_cursor,
            consume,
        ),
    }
}

fn run_ordered_pipelined<Out, State, Init, Map, Consume>(
    full_shape: &[usize],
    cursor_shape: &[usize],
    spec: TraversalSpec,
    config: CursorMapWriteConfig,
    init_state: Init,
    map_cursor: Map,
    mut consume: Consume,
) -> Result<(), LatticeError>
where
    Out: Send,
    Init: Fn() -> State + Sync + Send,
    Map: Fn(&mut State, TraversalCursor) -> Result<Out, LatticeError> + Sync + Send,
    Consume: FnMut(Out) -> Result<(), LatticeError> + Send,
{
    let prefetch_depth = config.prefetch_depth.max(1);
    let (task_tx, task_rx) = crossbeam_channel::bounded::<Out>(prefetch_depth);
    let cancel = CancelState::new();

    thread::scope(|scope| {
        let cancel_ref = &cancel;
        let consumer = scope.spawn(move || {
            while let Some(item) = recv_cancellable(&task_rx, cancel_ref) {
                if let Err(err) = consume(item) {
                    cancel_ref.fail(err);
                    break;
                }
            }
        });

        let mut state = init_state();
        for cursor in TraversalCursorIter::new(full_shape.to_vec(), cursor_shape.to_vec(), spec) {
            if cancel.is_cancelled() {
                break;
            }
            let item = match cursor.and_then(|cursor| map_cursor(&mut state, cursor)) {
                Ok(item) => item,
                Err(err) => {
                    cancel.fail(err);
                    break;
                }
            };
            if !send_cancellable(&task_tx, item, &cancel) {
                break;
            }
        }
        drop(task_tx);
        consumer
            .join()
            .expect("ordered cursor map/write worker panicked");

        if let Some(err) = cancel.take_error() {
            Err(err)
        } else {
            Ok(())
        }
    })
}

fn run_ordered_parallel<Out, State, Init, Map, Consume>(
    full_shape: &[usize],
    cursor_shape: &[usize],
    spec: TraversalSpec,
    config: ParallelReadChunkConfig,
    init_state: Init,
    map_cursor: Map,
    consume: Consume,
) -> Result<(), LatticeError>
where
    Out: Send,
    Init: Fn() -> State + Sync + Send,
    Map: Fn(&mut State, TraversalCursor) -> Result<Out, LatticeError> + Sync + Send,
    Consume: FnMut(Out) -> Result<(), LatticeError> + Send,
{
    let workers = config.workers.max(1);
    let prefetch_depth = config.prefetch_depth.max(1);
    // Bound the total in-flight index window (dispatched - consumed) so the
    // writer's out-of-order BTreeMap cannot grow unboundedly when an early
    // chunk stalls, while still guaranteeing chunk `next_index` is always
    // dispatched so the pipeline cannot deadlock.
    let max_in_flight = prefetch_depth.saturating_add(workers);
    let (permit_tx, permit_rx) = crossbeam_channel::bounded::<()>(max_in_flight);
    for _ in 0..max_in_flight {
        permit_tx.try_send(()).expect("permit channel has capacity");
    }
    let (cursor_tx, cursor_rx) =
        crossbeam_channel::bounded::<(usize, TraversalCursor)>(prefetch_depth);
    let (result_tx, result_rx) = crossbeam_channel::bounded::<(usize, Out)>(prefetch_depth);
    let cancel = CancelState::new();

    thread::scope(|scope| {
        let cancel_ref = &cancel;
        let writer = scope.spawn(move || {
            consume_in_index_order(result_rx, permit_tx, consume, cancel_ref);
        });

        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let rx = cursor_rx.clone();
            let tx = result_tx.clone();
            let init_state = &init_state;
            let map_cursor = &map_cursor;
            handles.push(scope.spawn(move || {
                let mut state = init_state();
                while let Some((index, cursor)) = recv_cancellable(&rx, cancel_ref) {
                    let item = match map_cursor(&mut state, cursor) {
                        Ok(item) => item,
                        Err(err) => {
                            cancel_ref.fail(err);
                            break;
                        }
                    };
                    if !send_cancellable(&tx, (index, item), cancel_ref) {
                        break;
                    }
                }
            }));
        }
        drop(cursor_rx);
        drop(result_tx);

        for (index, cursor) in
            TraversalCursorIter::new(full_shape.to_vec(), cursor_shape.to_vec(), spec).enumerate()
        {
            if recv_cancellable(&permit_rx, &cancel).is_none() {
                break;
            }
            let task = match cursor {
                Ok(cursor) => (index, cursor),
                Err(err) => {
                    cancel.fail(err);
                    break;
                }
            };
            if !send_cancellable(&cursor_tx, task, &cancel) {
                break;
            }
        }
        drop(cursor_tx);

        for handle in handles {
            handle
                .join()
                .expect("ordered cursor map/write worker panicked");
        }
        writer
            .join()
            .expect("ordered cursor map/write writer panicked");

        if let Some(err) = cancel.take_error() {
            Err(err)
        } else {
            Ok(())
        }
    })
}

#[cfg(test)]
/// Visit owned read-only chunks in traversal order.
pub(crate) fn try_for_each_read_chunk<T: LatticeElement>(
    lattice: &dyn Lattice<T>,
    spec: TraversalSpec,
    mut f: impl FnMut(ChunkTask<T>) -> Result<(), LatticeError>,
) -> Result<(), LatticeError> {
    try_fold_read_chunks(lattice, spec, (), |(), chunk| f(chunk))
}

/// Reduce over owned read-only chunks using either serial or producer/worker execution.
#[doc(hidden)]
pub fn try_reduce_read_chunks<T, Part, Init, Process, Merge>(
    lattice: &dyn Lattice<T>,
    spec: TraversalSpec,
    strategy: ReadChunkExecutionStrategy,
    make_partial: Init,
    process_chunk: Process,
    merge_partials: Merge,
) -> Result<Part, LatticeError>
where
    T: LatticeElement,
    Part: Send,
    Init: Fn() -> Part + Sync + Send,
    Process: Fn(&mut Part, ChunkTask<T>) -> Result<(), LatticeError> + Sync + Send,
    Merge: Fn(&mut Part, Part) -> Result<(), LatticeError> + Sync,
{
    match strategy {
        ReadChunkExecutionStrategy::Serial => {
            let mut partial = make_partial();
            for chunk in TraversalIter::new(lattice, spec) {
                process_chunk(&mut partial, chunk?.into())?;
            }
            Ok(partial)
        }
        ReadChunkExecutionStrategy::Pipelined(config) => {
            run_reduce_pipelined(lattice, spec, config, make_partial, process_chunk)
        }
        ReadChunkExecutionStrategy::Parallel(config) => run_reduce_parallel(
            lattice,
            spec,
            config,
            make_partial,
            process_chunk,
            merge_partials,
        ),
    }
}

fn run_reduce_pipelined<T, Part, Init, Process>(
    lattice: &dyn Lattice<T>,
    spec: TraversalSpec,
    config: PipelinedReadChunkConfig,
    make_partial: Init,
    process_chunk: Process,
) -> Result<Part, LatticeError>
where
    T: LatticeElement,
    Part: Send,
    Init: Fn() -> Part + Sync + Send,
    Process: Fn(&mut Part, ChunkTask<T>) -> Result<(), LatticeError> + Sync + Send,
{
    let prefetch_depth = config.prefetch_depth.max(1);
    let (task_tx, task_rx) = crossbeam_channel::bounded::<ChunkTask<T>>(prefetch_depth);
    let cancel = CancelState::new();

    thread::scope(|scope| {
        let cancel_ref = &cancel;
        let worker = scope.spawn(move || {
            let mut partial = make_partial();
            while let Some(chunk) = recv_cancellable(&task_rx, cancel_ref) {
                if let Err(err) = process_chunk(&mut partial, chunk) {
                    cancel_ref.fail(err);
                    break;
                }
            }
            partial
        });

        for chunk in TraversalIter::new(lattice, spec) {
            if cancel.is_cancelled() {
                break;
            }
            let task: ChunkTask<T> = match chunk {
                Ok(chunk) => chunk.into(),
                Err(err) => {
                    cancel.fail(err);
                    break;
                }
            };
            if !send_cancellable(&task_tx, task, &cancel) {
                break;
            }
        }
        drop(task_tx);

        let partial = worker.join().expect("read-chunk worker panicked");
        if let Some(err) = cancel.take_error() {
            Err(err)
        } else {
            Ok(partial)
        }
    })
}

fn run_reduce_parallel<T, Part, Init, Process, Merge>(
    lattice: &dyn Lattice<T>,
    spec: TraversalSpec,
    config: ParallelReadChunkConfig,
    make_partial: Init,
    process_chunk: Process,
    merge_partials: Merge,
) -> Result<Part, LatticeError>
where
    T: LatticeElement,
    Part: Send,
    Init: Fn() -> Part + Sync + Send,
    Process: Fn(&mut Part, ChunkTask<T>) -> Result<(), LatticeError> + Sync + Send,
    Merge: Fn(&mut Part, Part) -> Result<(), LatticeError> + Sync,
{
    let workers = config.workers.max(1);
    let prefetch_depth = config.prefetch_depth.max(1);
    let (task_tx, task_rx) = crossbeam_channel::bounded::<ChunkTask<T>>(prefetch_depth);
    let cancel = CancelState::new();

    thread::scope(|scope| {
        let cancel_ref = &cancel;
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let rx = task_rx.clone();
            let make_partial = &make_partial;
            let process_chunk = &process_chunk;
            handles.push(scope.spawn(move || {
                let mut partial = make_partial();
                while let Some(chunk) = recv_cancellable(&rx, cancel_ref) {
                    if let Err(err) = process_chunk(&mut partial, chunk) {
                        cancel_ref.fail(err);
                        break;
                    }
                }
                partial
            }));
        }
        drop(task_rx);

        for chunk in TraversalIter::new(lattice, spec) {
            if cancel.is_cancelled() {
                break;
            }
            let task: ChunkTask<T> = match chunk {
                Ok(chunk) => chunk.into(),
                Err(err) => {
                    cancel.fail(err);
                    break;
                }
            };
            if !send_cancellable(&task_tx, task, &cancel) {
                break;
            }
        }
        drop(task_tx);

        let mut partials = Vec::with_capacity(handles.len());
        for handle in handles {
            partials.push(handle.join().expect("read-chunk worker panicked"));
        }
        if let Some(err) = cancel.take_error() {
            return Err(err);
        }

        let mut iter = partials.into_iter();
        let mut reduced = iter.next().unwrap_or_else(&make_partial);
        for partial in iter {
            merge_partials(&mut reduced, partial)?;
        }
        Ok(reduced)
    })
}

/// Feed `(index, item)` pairs from `rx` to `consume` in index order, holding
/// items that arrive early until their predecessors are consumed, and
/// releasing one permit on `permit_tx` after each consumed item.
fn consume_in_index_order<Out, Consume>(
    rx: crossbeam_channel::Receiver<(usize, Out)>,
    permit_tx: crossbeam_channel::Sender<()>,
    mut consume: Consume,
    cancel: &CancelState,
) where
    Consume: FnMut(Out) -> Result<(), LatticeError>,
{
    let mut next_index = 0usize;
    let mut pending = BTreeMap::new();
    while let Some((index, item)) = recv_cancellable(&rx, cancel) {
        pending.insert(index, item);
        while let Some(item) = pending.remove(&next_index) {
            if let Err(err) = consume(item) {
                cancel.fail(err);
                return;
            }
            let _ = permit_tx.try_send(());
            next_index += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Condvar, Mutex, atomic::AtomicUsize};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::ArrayLattice;
    use ndarray::{ArrayD, IxDyn};

    #[test]
    fn fold_read_chunks_covers_all_values() {
        let data = ArrayD::from_shape_fn(IxDyn(&[6, 4]), |idx| (idx[0] * 4 + idx[1]) as f64);
        let lat = ArrayLattice::new(data.clone());
        let total = try_fold_read_chunks(
            &lat,
            crate::TraversalSpec::chunks(vec![3, 2]),
            0.0f64,
            |acc, chunk| {
                *acc += chunk.data.sum();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(total, data.sum());
    }

    #[test]
    fn for_each_read_chunk_preserves_cursor_metadata() {
        let lat = ArrayLattice::<f64>::zeros(vec![4, 3]);
        let mut cursors = Vec::new();
        try_for_each_read_chunk(&lat, crate::TraversalSpec::lines(0), |chunk| {
            cursors.push(chunk.cursor);
            Ok(())
        })
        .unwrap();
        assert_eq!(cursors.len(), 3);
        assert_eq!(cursors[0].position, vec![0, 0]);
        assert_eq!(cursors[0].shape, vec![4, 1]);
    }

    #[test]
    fn reduce_read_chunks_parallel_matches_serial() {
        let data = ArrayD::from_shape_fn(IxDyn(&[16, 8]), |idx| (idx[0] * 8 + idx[1]) as f64);
        let lat = ArrayLattice::new(data.clone());
        let make_calls = Arc::new(AtomicUsize::new(0));
        let serial = try_reduce_read_chunks(
            &lat,
            crate::TraversalSpec::chunks(vec![4, 2]),
            ReadChunkExecutionStrategy::Serial,
            || 0.0f64,
            |sum, chunk| {
                *sum += chunk.data.sum();
                Ok(())
            },
            |sum, partial| {
                *sum += partial;
                Ok(())
            },
        )
        .unwrap();
        let mc = Arc::clone(&make_calls);
        let parallel = try_reduce_read_chunks(
            &lat,
            crate::TraversalSpec::chunks(vec![4, 2]),
            ReadChunkExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: 3,
                prefetch_depth: 4,
            }),
            move || {
                mc.fetch_add(1, Ordering::SeqCst);
                0.0f64
            },
            |sum, chunk| {
                *sum += chunk.data.sum();
                Ok(())
            },
            |sum, partial| {
                *sum += partial;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(serial, data.sum());
        assert_eq!(parallel, data.sum());
        assert_eq!(make_calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn reduce_read_chunks_pipelined_matches_serial() {
        let data = ArrayD::from_shape_fn(IxDyn(&[16, 8]), |idx| (idx[0] * 8 + idx[1]) as f64);
        let lat = ArrayLattice::new(data.clone());
        let pipelined = try_reduce_read_chunks(
            &lat,
            crate::TraversalSpec::chunks(vec![4, 2]),
            ReadChunkExecutionStrategy::Pipelined(PipelinedReadChunkConfig { prefetch_depth: 3 }),
            || 0.0f64,
            |sum, chunk| {
                *sum += chunk.data.sum();
                Ok(())
            },
            |sum, partial| {
                *sum += partial;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(pipelined, data.sum());
    }

    #[test]
    fn reduce_read_chunks_parallel_preserves_first_error_and_skips_merge() {
        let lat = ArrayLattice::<f64>::zeros(vec![8, 8]);
        let merge_calls = Arc::new(AtomicUsize::new(0));
        let mg = Arc::clone(&merge_calls);
        let err = try_reduce_read_chunks(
            &lat,
            crate::TraversalSpec::chunks(vec![2, 2]),
            ReadChunkExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: 3,
                prefetch_depth: 2,
            }),
            || 0usize,
            |_count, chunk| {
                if chunk.cursor.position == vec![0, 0] {
                    Err(LatticeError::Table("root cause worker failure".into()))
                } else {
                    Ok(())
                }
            },
            move |_count, _partial| {
                mg.fetch_add(1, Ordering::SeqCst);
                Err(LatticeError::Interrupted)
            },
        )
        .unwrap_err();
        assert!(matches!(err, LatticeError::Table(msg) if msg.contains("root cause")));
        assert_eq!(merge_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ordered_map_traversal_cursors_pipelined_preserves_order() {
        let seen = std::sync::Mutex::new(Vec::new());
        try_map_traversal_cursors_ordered_with_strategy(
            &[5, 4],
            &[2, 3],
            crate::TraversalSpec::chunks(vec![2, 3]),
            OrderedCursorMapWriteExecutionStrategy::Pipelined(CursorMapWriteConfig {
                prefetch_depth: 2,
            }),
            || (),
            |_state, cursor| Ok((cursor.position, cursor.shape)),
            |item| {
                seen.lock().expect("lock not poisoned").push(item);
                Ok(())
            },
        )
        .unwrap();
        let seen = seen.into_inner().expect("lock not poisoned");
        assert_eq!(seen.len(), 6);
        assert_eq!(seen[0], (vec![0, 0], vec![2, 3]));
        assert_eq!(seen[5], (vec![4, 3], vec![1, 1]));
    }

    #[test]
    fn ordered_map_traversal_cursors_parallel_preserves_order() {
        let expected = std::sync::Mutex::new(Vec::new());
        try_map_traversal_cursors_ordered_with_strategy(
            &[6, 4],
            &[2, 2],
            crate::TraversalSpec::chunks(vec![2, 2]),
            OrderedCursorMapWriteExecutionStrategy::Serial,
            || (),
            |_state, cursor| Ok((cursor.position, cursor.shape)),
            |item| {
                expected.lock().expect("lock not poisoned").push(item);
                Ok(())
            },
        )
        .unwrap();
        let expected = expected.into_inner().expect("lock not poisoned");

        let seen = std::sync::Mutex::new(Vec::new());
        try_map_traversal_cursors_ordered_with_strategy(
            &[6, 4],
            &[2, 2],
            crate::TraversalSpec::chunks(vec![2, 2]),
            OrderedCursorMapWriteExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: 3,
                prefetch_depth: 4,
            }),
            || (),
            |_state, cursor| {
                // Force some out-of-order worker completion so the writer path
                // has to reorder before consuming.
                let delay_ms = (cursor.position[0] % 3) as u64;
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
                Ok((cursor.position, cursor.shape))
            },
            |item| {
                seen.lock().expect("lock not poisoned").push(item);
                Ok(())
            },
        )
        .unwrap();
        let seen = seen.into_inner().expect("lock not poisoned");
        assert_eq!(seen, expected);
    }

    #[test]
    fn ordered_map_traversal_cursors_parallel_bounds_in_flight_window_when_chunk_stalls() {
        struct TrackedOut {
            pos: usize,
            live: Arc<AtomicUsize>,
        }
        impl Drop for TrackedOut {
            fn drop(&mut self) {
                self.live.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let live = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let release_zero = Arc::new((Mutex::new(false), Condvar::new()));
        let seen = Mutex::new(Vec::new());

        let live_map = Arc::clone(&live);
        let peak_map = Arc::clone(&peak);
        let rel_map = Arc::clone(&release_zero);
        let rel_bg = Arc::clone(&release_zero);
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(40));
            let (lock, cvar) = &*rel_bg;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        });

        try_map_traversal_cursors_ordered_with_strategy(
            &[40],
            &[1],
            crate::TraversalSpec::chunks(vec![1]),
            OrderedCursorMapWriteExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: 2,
                prefetch_depth: 2,
            }),
            || (),
            |_state, cursor| {
                if cursor.position[0] == 0 {
                    let (lock, cvar) = &*rel_map;
                    let mut released = lock.lock().unwrap();
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while !*released {
                        let now = Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let (guard, _) = cvar.wait_timeout(released, deadline - now).unwrap();
                        released = guard;
                    }
                }
                let cur = live_map.fetch_add(1, Ordering::SeqCst) + 1;
                peak_map.fetch_max(cur, Ordering::SeqCst);
                Ok(TrackedOut {
                    pos: cursor.position[0],
                    live: Arc::clone(&live_map),
                })
            },
            |item| {
                seen.lock().unwrap().push(item.pos);
                Ok(())
            },
        )
        .unwrap();
        releaser.join().unwrap();

        let seen = seen.into_inner().unwrap();
        assert_eq!(seen, (0..40).collect::<Vec<_>>());
        assert_eq!(live.load(Ordering::SeqCst), 0);
        // Window is strictly capped at prefetch_depth + workers = 4.
        assert!(
            peak.load(Ordering::SeqCst) <= 4,
            "peak live items {} exceeded max_in_flight 4",
            peak.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn ordered_map_traversal_cursors_parallel_propagates_map_error() {
        let err = try_map_traversal_cursors_ordered_with_strategy(
            &[6, 4],
            &[2, 2],
            crate::TraversalSpec::chunks(vec![2, 2]),
            OrderedCursorMapWriteExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: 2,
                prefetch_depth: 2,
            }),
            || (),
            |_state, cursor| {
                if cursor.position == vec![2, 2] {
                    Err(LatticeError::InvalidTraversal(
                        "synthetic ordered map failure".into(),
                    ))
                } else {
                    Ok(cursor.position)
                }
            },
            |_item| Ok(()),
        )
        .unwrap_err();
        assert!(matches!(err, LatticeError::InvalidTraversal(_)));
    }

    #[test]
    fn ordered_map_traversal_cursors_pipelined_propagates_consume_error() {
        let err = try_map_traversal_cursors_ordered_with_strategy(
            &[4, 4],
            &[2, 2],
            crate::TraversalSpec::chunks(vec![2, 2]),
            OrderedCursorMapWriteExecutionStrategy::Pipelined(CursorMapWriteConfig {
                prefetch_depth: 2,
            }),
            || (),
            |_state, cursor| Ok(cursor.position),
            |position| {
                if position == vec![2, 0] {
                    Err(LatticeError::InvalidTraversal(
                        "synthetic ordered consume failure".into(),
                    ))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
        assert!(matches!(err, LatticeError::InvalidTraversal(_)));
    }

    fn planner_inputs() -> ExecutionInputs {
        ExecutionInputs {
            task_count: 8,
            chunk_bytes: 1_024,
            per_worker_state_bytes: 2_048,
            memory_budget_bytes: 32_768,
            available_workers: 8,
            requested_worker_limit: 4,
            source_residency: SourceResidency::Persistent,
            prefetch_capability: true,
            configured_prefetch_cap: 8,
        }
    }

    #[test]
    fn execution_planner_is_formula_driven_and_byte_bounded() {
        let plan = plan_execution(ExecutionPolicy::Auto, planner_inputs()).unwrap();
        assert_eq!(plan.mode, ExecutionMode::Parallel);
        assert_eq!(plan.workers, 4);
        assert_eq!(plan.prefetch_depth, 4);
        assert_eq!(plan.worker_state_bytes, 8_192);
        assert_eq!(plan.prefetch_bytes, 4_096);
        assert!(plan.planned_resident_bytes <= 32_768);
    }

    #[test]
    fn execution_planner_handles_zero_work_and_one_worker_deliberately() {
        let mut inputs = planner_inputs();
        inputs.task_count = 0;
        assert_eq!(
            plan_execution(ExecutionPolicy::Auto, inputs)
                .unwrap()
                .workers,
            0
        );

        let mut inputs = planner_inputs();
        inputs.available_workers = 1;
        inputs.requested_worker_limit = 1;
        let plan = plan_execution(ExecutionPolicy::Auto, inputs).unwrap();
        assert_eq!(plan.mode, ExecutionMode::Pipelined);
        assert_eq!(plan.workers, 1);
    }

    #[test]
    fn execution_planner_auto_never_emits_zero_prefetch_parallel_and_respects_capability() {
        let tight = ExecutionInputs {
            task_count: 8,
            chunk_bytes: 10_000_000,
            per_worker_state_bytes: 1_000,
            memory_budget_bytes: 2_000,
            available_workers: 4,
            requested_worker_limit: 4,
            source_residency: SourceResidency::Persistent,
            prefetch_capability: true,
            configured_prefetch_cap: 8,
        };
        let plan = plan_execution(ExecutionPolicy::Auto, tight).unwrap();
        assert_eq!(plan.mode, ExecutionMode::Serial);
        assert_eq!(plan.workers, 1);
        assert_eq!(plan.prefetch_depth, 0);

        let mut no_prefetch = planner_inputs();
        no_prefetch.prefetch_capability = false;
        let plan = plan_execution(ExecutionPolicy::Auto, no_prefetch).unwrap();
        assert_eq!(plan.mode, ExecutionMode::Serial);
        assert!(matches!(
            plan_execution(
                ExecutionPolicy::Parallel {
                    workers: 2,
                    prefetch_depth: 1,
                },
                no_prefetch,
            ),
            Err(ExecutionPlanError::InvalidPolicy(_))
        ));
    }

    #[test]
    fn explicit_policies_reject_requests_that_exceed_available_work() {
        let mut inputs = planner_inputs();
        inputs.task_count = 1;
        inputs.requested_worker_limit = 8;

        assert!(matches!(
            plan_execution(ExecutionPolicy::Pipelined { prefetch_depth: 4 }, inputs),
            Err(ExecutionPlanError::InvalidPolicy(_))
        ));

        assert!(matches!(
            plan_execution(
                ExecutionPolicy::Parallel {
                    workers: 8,
                    prefetch_depth: 16,
                },
                ExecutionInputs {
                    configured_prefetch_cap: 16,
                    ..inputs
                },
            ),
            Err(ExecutionPlanError::InvalidPolicy(_))
        ));
    }

    #[test]
    fn execution_planner_rejects_budget_policy_and_overflow_errors() {
        let mut inputs = planner_inputs();
        inputs.memory_budget_bytes = 2_047;
        assert!(matches!(
            plan_execution(ExecutionPolicy::Auto, inputs),
            Err(ExecutionPlanError::InsufficientMemory { .. })
        ));

        let inputs = planner_inputs();
        assert!(matches!(
            plan_execution(
                ExecutionPolicy::Parallel {
                    workers: 7,
                    prefetch_depth: 1,
                },
                inputs
            ),
            Err(ExecutionPlanError::InvalidPolicy(_))
        ));

        let mut inputs = planner_inputs();
        inputs.chunk_bytes = usize::MAX;
        inputs.memory_budget_bytes = usize::MAX;
        assert!(matches!(
            plan_execution(ExecutionPolicy::Pipelined { prefetch_depth: 2 }, inputs),
            Err(ExecutionPlanError::Overflow("prefetch bytes"))
        ));
    }
}
