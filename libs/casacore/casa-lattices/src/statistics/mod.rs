// SPDX-License-Identifier: LGPL-3.0-or-later
//! Lattice statistics computation.
//!
//! Provides [`LatticeStatistics<T>`], the Rust equivalent of C++
//! `LatticeStatistics<T>` from
//! `casacore/lattices/LatticeMath/LatticeStatistics.h`.
//!
//! The implementation follows the C++ classical algorithm: a single pass
//! accumulates `npts`, `sum`, `sumsq`, `min`, `max` and the centered
//! second moment used for variance and standard deviation. Order
//! statistics use quantile selection rather than full repeated sorts, while
//! preserving the relevant casacore-style median and fractile semantics.
//!
//! # Execution policy
//!
//! Rust exposes an explicit execution-policy knob for large workloads via
//! [`ExecutionPolicy`]. This is intentionally broader than the C++ casacore
//! API, which largely hides iterator/cache/threading choices behind internal
//! implementation details.
//!
//! The policy controls *how* the lattice is traversed and reduced, not *what*
//! statistic is returned:
//!
//! - [`ExecutionPolicy::Auto`] keeps the existing behavior of choosing a
//!   strategy from the lattice kind, traversal shape, and work size.
//! - [`ExecutionPolicy::Serial`] forces a single-threaded pass. This is often
//!   best for small in-memory arrays where chunking or extra threads would add
//!   overhead.
//! - [`ExecutionPolicy::Pipelined`] overlaps chunk reads with reduction work
//!   using a bounded producer/consumer pipeline. This is mainly useful for
//!   paged or persistent lattices where tile I/O is a visible cost.
//! - [`ExecutionPolicy::Parallel`] uses the same producer/read overlap but
//!   fans computation out across worker threads. This is usually the best
//!   choice for large compute-heavy workloads.
//!
//! Policy selection only affects future cache builds. Once a statistic family
//! is cached, subsequent calls reuse the cached results regardless of the
//! policy that produced them.
//!
//! # Relationship to C++
//!
//! | Rust                                  | C++ equivalent                          |
//! |---------------------------------------|-----------------------------------------|
//! | `LatticeStatistics::new`              | `LatticeStatistics::LatticeStatistics`  |
//! | `LatticeStatistics::set_axes`         | `LatticeStatistics::setAxes`            |
//! | `LatticeStatistics::set_include_range`| `LatticeStatistics::setInExCludeRange(include, {})` |
//! | `LatticeStatistics::set_exclude_range`| `LatticeStatistics::setInExCludeRange({}, exclude)` |
//! | `LatticeStatistics::set_pixel_mask`   | `SubLattice::setPixelMask`              |
//! | `LatticeStatistics::get_statistic`    | `LatticeStatistics::getStatistic`       |
//! | `LatticeStatistics::get_min_max_pos`  | `LatticeStatistics::getMinMaxPos`       |
//! | `Statistic` enum                      | `LatticeStatsBase::StatisticsTypes`     |

use std::cell::RefCell;
use std::cmp::Ordering;

use casa_core::cancellation::Cancellation;
use ndarray::{ArrayD, Dimension};

use crate::execution::{
    ChunkTask, ExecutionInputs, ExecutionMode, ExecutionPolicy, ExecutionResources,
    ParallelReadChunkConfig, PipelinedReadChunkConfig, ReadChunkExecutionStrategy, SourceResidency,
    plan_execution, try_reduce_read_chunks,
};
use crate::{
    Lattice, LatticeElement, LatticeError, TempStoragePolicy, TraversalCursorIter, TraversalSpec,
};

mod cache;
mod order;
pub(crate) mod progress;

use cache::{BasicStatsCache, OrderStatsCache};
pub(crate) use order::{
    OrderStatsSummary, framework_order_summary, nan_last_cmp, quartiles_and_median,
    selection_median,
};
use progress::{batches, check};

/// Marker trait for lattice element types that support numerical statistics.
///
/// Implemented for all numeric casacore-native types (bool, integers, floats).
/// Not implemented for [`String`], [`num_complex::Complex32`], or
/// [`num_complex::Complex64`]; those require separate handling.
///
/// Mirrors C++ `NumericTraits<T>::PrecisionType` by providing a conversion to
/// `f64` for accumulation.
pub trait StatsElement: LatticeElement {
    /// Convert self to `f64` for statistical accumulation.
    fn to_f64_stats(&self) -> f64;
}

impl StatsElement for bool {
    fn to_f64_stats(&self) -> f64 {
        if *self { 1.0 } else { 0.0 }
    }
}
impl StatsElement for u8 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for i16 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for u16 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for i32 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for u32 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for i64 {
    fn to_f64_stats(&self) -> f64 {
        *self as f64
    }
}
impl StatsElement for f32 {
    fn to_f64_stats(&self) -> f64 {
        f64::from(*self)
    }
}
impl StatsElement for f64 {
    fn to_f64_stats(&self) -> f64 {
        *self
    }
}

/// Statistics quantities that [`LatticeStatistics`] can compute.
///
/// Mirrors C++ `LatticeStatsBase::StatisticsTypes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Statistic {
    /// Number of unmasked, unfiltered pixels.
    Npts,
    /// Sum of pixel values.
    Sum,
    /// Sum of squared pixel values.
    SumSq,
    /// Minimum pixel value.
    Min,
    /// Maximum pixel value.
    Max,
    /// Arithmetic mean.
    Mean,
    /// Root-mean-square: `sqrt(sumsq / npts)`.
    Rms,
    /// Bessel-corrected sample variance.
    Variance,
    /// Bessel-corrected sample standard deviation (`sqrt(variance)`).
    Sigma,
    /// Median, averaging the two middle values for even-sized samples.
    Median,
    /// First quartile (25th percentile).
    Q1,
    /// Third quartile (75th percentile).
    Q3,
    /// Interquartile range `Q3 − Q1`.
    Quartile,
    /// Median absolute deviation from the median.
    MedAbsDevMed,
}

/// Execution policy for large lattice-statistics traversals.
///
/// This is a Rust-specific extension beyond C++ casacore's public
/// `LatticeStatistics` API. It lets callers choose whether statistics should
/// run serially, overlap tile I/O with reduction work, or also use worker
/// threads for compute.
///
/// The policy does not change statistical semantics or result shapes; it only
/// changes the execution strategy used to build the internal caches.
///
/// # Variants
///
/// - [`Auto`](crate::ExecutionPolicy::Auto): choose a strategy from the lattice type and work
///   size. This is the default.
/// - [`Serial`](crate::ExecutionPolicy::Serial): use one thread and the most direct traversal.
/// - [`Pipelined`](crate::ExecutionPolicy::Pipelined): use one producer and one consumer thread
///   with a bounded queue. This is mainly useful for paged lattices, where the
///   next tile can be read while the previous tile is being reduced.
/// - [`Parallel`](crate::ExecutionPolicy::Parallel): use one producer plus a worker pool. This
///   combines the same I/O overlap as `Pipelined` with threaded compute.
///
/// Explicit policies are validated against the assigned resources and amount
/// of work. Invalid worker or prefetch requests return an error rather than
/// silently selecting another execution mode.
///
/// # Examples
///
/// Force threaded compute for a large in-memory lattice:
///
/// ```
/// use casa_lattices::{ArrayLattice, ExecutionPolicy, LatticeStatistics, Statistic};
/// use ndarray::{ArrayD, IxDyn};
///
/// let workers = std::thread::available_parallelism()
///     .map(|parallelism| parallelism.get())
///     .unwrap_or(1)
///     .min(2);
/// if workers < 2 {
///     return;
/// }
/// let data = ArrayD::from_shape_fn(IxDyn(&[1024, 1024, 4]), |idx| {
///     (idx[0] + idx[1] * 1024 + idx[2] * 1024 * 1024) as f32
/// });
/// let lattice = ArrayLattice::new(data);
/// let mut stats = LatticeStatistics::new(&lattice);
/// stats.set_axes(vec![0, 1]);
/// stats.set_execution_policy(ExecutionPolicy::Parallel {
///     workers,
///     prefetch_depth: 2,
/// });
/// let mean = stats.get_statistic(Statistic::Mean).unwrap();
/// assert_eq!(mean.shape(), &[4]);
/// ```
///
/// For a large paged lattice, overlap-only execution can be a useful middle
/// ground when tile I/O matters more than raw compute:
///
/// ```no_run
/// use casa_lattices::{ExecutionPolicy, LatticeStatistics, PagedArray, Statistic};
///
/// # fn demo(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
/// let lattice = PagedArray::<f32>::open(path)?;
/// let mut stats = LatticeStatistics::new(&lattice);
/// stats.set_axes(vec![0, 1]);
/// stats.set_execution_policy(ExecutionPolicy::Pipelined { prefetch_depth: 4 });
/// let sigma = stats.get_statistic(Statistic::Sigma)?;
/// println!("first plane sigma = {}", sigma[[0]]);
/// # Ok(())
/// # }
/// ```
/// Computes statistics over an N-dimensional lattice.
///
/// Mirrors C++ `LatticeStatistics<T>` from
/// `casacore/lattices/LatticeMath/LatticeStatistics.h`.
///
/// By default statistics are computed over all pixels in the lattice.
/// Call [`set_axes`](Self::set_axes) to restrict the collapse to a subset of
/// dimensions; the result array is then indexed by the remaining axes.
///
/// Results are cached internally. The first request for any basic statistic
/// computes the whole basic family (`npts`, `sum`, `sumsq`, `min`, `max`,
/// `mean`, `rms`, `variance`, `sigma`) in one traversal. Likewise, the first
/// request for any order statistic computes the whole order-stat family in one
/// traversal and reuses it across subsequent calls.
///
/// The execution strategy used to build those caches is controlled by
/// [`ExecutionPolicy`]. Changing the execution policy invalidates the existing
/// caches so the next request rebuilds them with the new strategy.
pub struct LatticeStatistics<'a, T> {
    lattice: &'a dyn Lattice<T>,
    axes: Option<Vec<usize>>,
    include_range: Option<[f64; 2]>,
    exclude_range: Option<[f64; 2]>,
    mask: Option<ArrayD<bool>>,
    execution_policy: ExecutionPolicy,
    execution_resources: ExecutionResources,
    cache_storage: TempStoragePolicy,
    cancellation: Option<&'a Cancellation>,
    basic_cache: RefCell<Option<BasicStatsCache>>,
    order_cache: RefCell<Option<OrderStatsCache>>,
}

impl<'a, T: StatsElement> LatticeStatistics<'a, T> {
    /// Create a new statistics object wrapping `lattice`.
    pub fn new(lattice: &'a dyn Lattice<T>) -> Self {
        Self {
            lattice,
            axes: None,
            include_range: None,
            exclude_range: None,
            mask: None,
            execution_policy: ExecutionPolicy::Auto,
            execution_resources: ExecutionResources::default(),
            cache_storage: TempStoragePolicy::Memory,
            cancellation: None,
            basic_cache: RefCell::new(None),
            order_cache: RefCell::new(None),
        }
    }

    /// Specify which axes to collapse when computing statistics.
    pub fn set_axes(&mut self, axes: Vec<usize>) {
        self.axes = Some(axes);
        self.invalidate_caches();
    }

    /// Remove the axis restriction; subsequent calls produce global statistics.
    pub fn clear_axes(&mut self) {
        self.axes = None;
        self.invalidate_caches();
    }

    /// Only include pixels whose value falls in `[min, max]` (inclusive).
    ///
    /// Clears any previously set exclude range.
    pub fn set_include_range(&mut self, min: f64, max: f64) {
        self.include_range = Some([min, max]);
        self.exclude_range = None;
        self.invalidate_caches();
    }

    /// Exclude pixels whose value falls in `[min, max]` (inclusive).
    ///
    /// Clears any previously set include range.
    pub fn set_exclude_range(&mut self, min: f64, max: f64) {
        self.exclude_range = Some([min, max]);
        self.include_range = None;
        self.invalidate_caches();
    }

    /// Remove any include/exclude range filter.
    pub fn clear_range(&mut self) {
        self.include_range = None;
        self.exclude_range = None;
        self.invalidate_caches();
    }

    /// Exclude pixels where the mask is false.
    ///
    /// The mask must match the lattice shape exactly. Otherwise statistics
    /// queries return [`LatticeError::ShapeMismatch`] before reading pixels.
    pub fn set_pixel_mask(&mut self, mask: ArrayD<bool>) {
        self.mask = Some(mask);
        self.invalidate_caches();
    }

    /// Remove the pixel mask.
    pub fn clear_pixel_mask(&mut self) {
        self.mask = None;
        self.invalidate_caches();
    }

    /// Set the cooperative token for future traversals and order statistics.
    ///
    /// An interrupted computation leaves its cache unpopulated. Previously
    /// cached values remain available. Supply a fresh token to retry.
    pub fn set_cancellation(&mut self, cancellation: Option<&'a Cancellation>) {
        self.cancellation = cancellation;
    }

    /// Set the execution policy used for future cache builds.
    ///
    /// This is a Rust-specific performance control with no direct C++
    /// `LatticeStatistics` equivalent. It only affects how statistics are
    /// computed, not the returned values.
    ///
    /// Changing the policy clears the cached statistic families so the next
    /// request rebuilds them using the new strategy.
    pub fn set_execution_policy(&mut self, policy: ExecutionPolicy) {
        self.execution_policy = policy;
        self.invalidate_caches();
    }

    /// Assigns the memory/worker slice available to future cache builds.
    pub fn set_execution_resources(&mut self, resources: ExecutionResources) {
        if self.execution_resources != resources {
            self.execution_resources = resources;
            self.invalidate_caches();
        }
    }

    /// Choose where completed statistic columns are kept between requests.
    /// A paged cache writes these columns to temporary storage as each is
    /// formed. Existing caches are discarded when the policy changes.
    pub fn set_cache_storage(&mut self, storage: TempStoragePolicy) {
        if self.cache_storage != storage {
            self.cache_storage = storage;
            self.invalidate_caches();
        }
    }

    /// Switch to a different lattice, resetting all data-selection state.
    ///
    /// The execution and cache storage policies are preserved while
    /// retargeting the statistics object to a different lattice.
    pub fn set_new_lattice(&mut self, lattice: &'a dyn Lattice<T>) {
        self.lattice = lattice;
        self.axes = None;
        self.include_range = None;
        self.exclude_range = None;
        self.mask = None;
        self.invalidate_caches();
    }

    /// Compute the requested statistic over the lattice.
    ///
    /// Global statistics have shape `[1]`, or `[0]` when no samples pass
    /// the filters. Axis reductions keep the shape of the remaining axes.
    pub fn get_statistic(&self, stat: Statistic) -> Result<ArrayD<f64>, LatticeError> {
        if stat.is_order_stat() {
            self.ensure_order_cache()?;
            self.order_cache
                .borrow()
                .as_ref()
                .expect("order cache initialized")
                .get(stat)
        } else {
            self.ensure_basic_cache()?;
            self.basic_cache
                .borrow()
                .as_ref()
                .expect("basic cache initialized")
                .get(stat)
        }
    }

    /// Return the multi-dimensional positions of the global minimum and maximum.
    /// Ties select the first non-`NaN` pixel in casacore order (axis zero fastest).
    ///
    /// Returns `(None, None)` when no pixels pass the filters, all accepted pixels
    /// are `NaN`, or axis reductions via [`set_axes`](Self::set_axes) leave
    /// uncollapsed display axes.
    #[allow(clippy::type_complexity)]
    pub fn get_min_max_pos(
        &self,
    ) -> Result<(Option<Vec<usize>>, Option<Vec<usize>>), LatticeError> {
        self.ensure_basic_cache()?;
        let cache = self.basic_cache.borrow();
        let cache = cache.as_ref().expect("basic cache initialized");
        Ok((cache.global_min_pos.clone(), cache.global_max_pos.clone()))
    }

    fn invalidate_caches(&mut self) {
        *self.basic_cache.get_mut() = None;
        *self.order_cache.get_mut() = None;
    }

    fn ensure_basic_cache(&self) -> Result<(), LatticeError> {
        if self.basic_cache.borrow().is_none() {
            let cache = match self.validated_layout()? {
                None => self.build_global_basic_cache()?,
                Some(layout) => self.build_axis_basic_cache(&layout)?,
            };
            *self.basic_cache.borrow_mut() = Some(cache);
        }
        Ok(())
    }

    fn ensure_order_cache(&self) -> Result<(), LatticeError> {
        if self.order_cache.borrow().is_none() {
            let cache = match self.validated_layout()? {
                None => self.build_global_order_cache()?,
                Some(layout) => self.build_axis_order_cache(&layout)?,
            };
            *self.order_cache.borrow_mut() = Some(cache);
        }
        Ok(())
    }

    fn filter_state(&self) -> FilterState<'_> {
        FilterState {
            include_range: self.include_range,
            exclude_range: self.exclude_range,
            mask: self.mask.as_ref(),
        }
    }

    fn validated_layout(&self) -> Result<Option<AxisLayout>, LatticeError> {
        check(self.cancellation)?;
        let layout = match &self.axes {
            None => None,
            Some(axes) => self.axis_layout(axes)?,
        };
        if let Some(mask) = &self.mask
            && mask.shape() != self.lattice.shape()
        {
            return Err(LatticeError::ShapeMismatch {
                expected: self.lattice.shape().to_vec(),
                got: mask.shape().to_vec(),
            });
        }
        Ok(layout)
    }

    fn build_global_basic_cache(&self) -> Result<BasicStatsCache, LatticeError> {
        let cancellation = self.cancellation;
        let filters = self.filter_state();

        let strategy = self.execution_strategy(std::mem::size_of::<GlobalBasicPartial>())?;
        let partial = try_reduce_read_chunks(
            self.lattice,
            self.traversal_spec_for_strategy(strategy),
            strategy,
            GlobalBasicPartial::default,
            |partial, chunk| {
                check(cancellation)?;
                accumulate_global_basic_chunk(partial, &chunk, &filters)
            },
            |partial, other| {
                partial.merge(other);
                Ok(())
            },
        )?;

        check(self.cancellation)?;
        if partial.accum.npts == 0 {
            return BasicStatsCache::from_accumulators(&[0], &[], None, None, &self.cache_storage);
        }

        BasicStatsCache::from_accumulators(
            &[1],
            &[partial.accum],
            partial.min_pos,
            partial.max_pos,
            &self.cache_storage,
        )
    }

    fn build_axis_basic_cache(&self, layout: &AxisLayout) -> Result<BasicStatsCache, LatticeError> {
        let cancellation = self.cancellation;
        let filters = self.filter_state();
        let per_worker_state_bytes = layout
            .n_out
            .checked_mul(std::mem::size_of::<RunningStats>())
            .ok_or_else(|| {
                LatticeError::InvalidTraversal("statistics state byte overflow".into())
            })?;
        let strategy = self.execution_strategy(per_worker_state_bytes)?;
        let accumulators = try_reduce_read_chunks(
            self.lattice,
            self.traversal_spec_for_strategy(strategy),
            strategy,
            || vec![RunningStats::default(); layout.n_out],
            |accumulators, chunk| {
                check(cancellation)?;
                accumulate_axis_basic_chunk(accumulators, layout, &chunk, &filters)
            },
            |accumulators, other| {
                merge_running_stats(accumulators, other);
                Ok(())
            },
        )?;

        check(cancellation)?;
        BasicStatsCache::from_accumulators(
            &layout.out_shape,
            &accumulators,
            None,
            None,
            &self.cache_storage,
        )
    }

    fn build_global_order_cache(&self) -> Result<OrderStatsCache, LatticeError> {
        let cancellation = self.cancellation;
        let filters = self.filter_state();
        let reserve = global_order_reserve(self.lattice.nelements(), self.has_sparse_filter());
        let strategy =
            self.execution_strategy(reserve.checked_mul(std::mem::size_of::<f64>()).ok_or_else(
                || LatticeError::InvalidTraversal("statistics state byte overflow".into()),
            )?)?;
        let mut values = try_reduce_read_chunks(
            self.lattice,
            self.traversal_spec_for_strategy(strategy),
            strategy,
            || Vec::with_capacity(reserve),
            |values, chunk| {
                check(cancellation)?;
                accumulate_global_order_chunk(values, &chunk, &filters)
            },
            |values, other| merge_order_values(values, other, cancellation),
        )?;

        check(cancellation)?;
        if values.is_empty() {
            return OrderStatsCache::from_summaries(&[0], &[], &self.cache_storage);
        }

        let summary = compute_order_summary(&mut values, cancellation)?;
        OrderStatsCache::from_summaries(&[1], &[summary], &self.cache_storage)
    }

    fn build_axis_order_cache(&self, layout: &AxisLayout) -> Result<OrderStatsCache, LatticeError> {
        let cancellation = self.cancellation;
        let filters = self.filter_state();
        let reserve_per_bucket = axis_order_reserve(
            layout.collapsed_size,
            self.has_sparse_filter(),
            layout.n_out,
        );
        let per_worker_state_bytes = layout
            .n_out
            .checked_mul(reserve_per_bucket)
            .and_then(|value| value.checked_mul(std::mem::size_of::<f64>()))
            .ok_or_else(|| {
                LatticeError::InvalidTraversal("statistics state byte overflow".into())
            })?;
        let strategy = self.execution_strategy(per_worker_state_bytes)?;
        let buckets = try_reduce_read_chunks(
            self.lattice,
            self.traversal_spec_for_strategy(strategy),
            strategy,
            || {
                (0..layout.n_out)
                    .map(|_| Vec::with_capacity(reserve_per_bucket))
                    .collect::<Vec<_>>()
            },
            |buckets, chunk| {
                check(cancellation)?;
                accumulate_axis_order_chunk(buckets, layout, &chunk, &filters)
            },
            |buckets, other| merge_order_buckets(buckets, other, cancellation),
        )?;

        let mut summaries = Vec::with_capacity(layout.n_out);
        for mut values in buckets {
            check(cancellation)?;
            if values.is_empty() {
                summaries.push(OrderStatsSummary::nan());
            } else {
                summaries.push(compute_order_summary(&mut values, cancellation)?);
            }
        }

        OrderStatsCache::from_summaries(&layout.out_shape, &summaries, &self.cache_storage)
    }

    fn execution_strategy(
        &self,
        per_worker_state_bytes: usize,
    ) -> Result<ReadChunkExecutionStrategy, LatticeError> {
        let available = thread_parallelism();
        let task_count = self.chunked_task_count();
        let cursor_shape = if self.lattice.is_paged() || self.lattice.is_persistent() {
            self.lattice.nice_cursor_shape()
        } else {
            self.parallel_cursor_shape()
        };
        let chunk_elements = cursor_shape
            .iter()
            .try_fold(1usize, |product, &extent| product.checked_mul(extent));
        let chunk_bytes = chunk_elements
            .and_then(|elements| elements.checked_mul(std::mem::size_of::<T>()))
            .ok_or_else(|| {
                LatticeError::InvalidTraversal("statistics chunk byte overflow".into())
            })?;
        let persistent = self.lattice.is_paged() || self.lattice.is_persistent();
        let plan = plan_execution(
            self.execution_policy,
            ExecutionInputs {
                task_count,
                chunk_bytes,
                per_worker_state_bytes,
                memory_budget_bytes: self.execution_resources.memory_budget_bytes,
                available_workers: available,
                requested_worker_limit: self.execution_resources.worker_limit,
                source_residency: if persistent {
                    SourceResidency::Persistent
                } else {
                    SourceResidency::Resident
                },
                prefetch_capability: true,
                configured_prefetch_cap: self.execution_resources.prefetch_cap,
            },
        )
        .map_err(|error| LatticeError::InvalidTraversal(error.to_string()))?;
        Ok(match plan.mode {
            ExecutionMode::Serial => ReadChunkExecutionStrategy::Serial,
            ExecutionMode::Pipelined => {
                ReadChunkExecutionStrategy::Pipelined(PipelinedReadChunkConfig {
                    prefetch_depth: plan.prefetch_depth,
                })
            }
            ExecutionMode::Parallel => {
                ReadChunkExecutionStrategy::Parallel(ParallelReadChunkConfig {
                    workers: plan.workers,
                    prefetch_depth: plan.prefetch_depth,
                })
            }
        })
    }

    fn traversal_spec_for_strategy(&self, strategy: ReadChunkExecutionStrategy) -> TraversalSpec {
        if self.lattice.is_paged() || self.lattice.is_persistent() {
            TraversalSpec::tiles()
        } else if matches!(strategy, ReadChunkExecutionStrategy::Serial) {
            TraversalSpec::chunks(self.lattice.shape().to_vec())
        } else {
            TraversalSpec::chunks(self.parallel_cursor_shape())
        }
    }

    fn parallel_cursor_shape(&self) -> Vec<usize> {
        let full_shape = self.lattice.shape();
        self.lattice
            .nice_cursor_shape()
            .into_iter()
            .zip(full_shape.iter())
            .map(|(cursor, &extent)| cursor.clamp(1, extent.max(1)))
            .collect()
    }

    fn chunked_task_count(&self) -> usize {
        let full_shape = self.lattice.shape().to_vec();
        let cursor_shape = if self.lattice.is_paged() || self.lattice.is_persistent() {
            self.lattice.nice_cursor_shape()
        } else {
            self.parallel_cursor_shape()
        };
        let spec = if self.lattice.is_paged() || self.lattice.is_persistent() {
            TraversalSpec::tiles()
        } else {
            TraversalSpec::chunks(cursor_shape.clone())
        };
        TraversalCursorIter::new(full_shape, cursor_shape, spec)
            .size_hint()
            .1
            .unwrap_or(0)
    }

    fn axis_layout(&self, axes: &[usize]) -> Result<Option<AxisLayout>, LatticeError> {
        let axes = self.validated_axes(axes)?;
        let shape = self.lattice.shape();
        let ndim = shape.len();
        let out_axes: Vec<usize> = (0..ndim).filter(|axis| !axes.contains(axis)).collect();
        if out_axes.is_empty() {
            return Ok(None);
        }

        let out_shape: Vec<usize> = out_axes.iter().map(|&axis| shape[axis]).collect();
        let collapsed_size = axes.iter().try_fold(1usize, |product, &axis| {
            product.checked_mul(shape[axis]).ok_or_else(|| {
                LatticeError::InvalidTraversal("statistics collapsed shape overflow".into())
            })
        })?;
        let n_out = out_shape.iter().try_fold(1usize, |product, &extent| {
            product.checked_mul(extent).ok_or_else(|| {
                LatticeError::InvalidTraversal("statistics output shape overflow".into())
            })
        })?;
        let out_strides = checked_c_order_strides(&out_shape)?;
        Ok(Some(AxisLayout {
            out_axes,
            out_shape,
            out_strides,
            n_out,
            collapsed_size,
        }))
    }

    fn validated_axes(&self, axes: &[usize]) -> Result<Vec<usize>, LatticeError> {
        let ndim = self.lattice.ndim();
        let mut seen = vec![false; ndim];
        let mut normalized = Vec::with_capacity(axes.len());

        for &axis in axes {
            if axis >= ndim {
                return Err(LatticeError::IndexOutOfBounds {
                    index: vec![axis],
                    shape: vec![ndim],
                });
            }
            if seen[axis] {
                return Err(LatticeError::InvalidTraversal(format!(
                    "statistics axes contain duplicate axis {axis}"
                )));
            }
            seen[axis] = true;
            normalized.push(axis);
        }

        Ok(normalized)
    }

    fn has_sparse_filter(&self) -> bool {
        self.mask.is_some() || self.include_range.is_some() || self.exclude_range.is_some()
    }
}

#[derive(Clone, Copy)]
struct FilterState<'a> {
    include_range: Option<[f64; 2]>,
    exclude_range: Option<[f64; 2]>,
    mask: Option<&'a ArrayD<bool>>,
}

fn accumulate_global_basic_chunk<T: StatsElement>(
    partial: &mut GlobalBasicPartial,
    chunk: &ChunkTask<T>,
    filters: &FilterState<'_>,
) -> Result<(), LatticeError> {
    // A Fortran-order tile can still start before a previous tile's
    // extremum. Compare ties only if this tile could contain an earlier pixel.
    let ordered = chunk.data.view().reversed_axes().is_standard_layout();
    let compare_ties = |previous: Option<&[usize]>| {
        !ordered
            || previous
                .is_some_and(|pixel| chunk.cursor.position.iter().rev().lt(pixel.iter().rev()))
    };
    let compare_min = compare_ties(partial.min_pos.as_deref());
    let compare_max = compare_ties(partial.max_pos.as_deref());
    for_each_accepted_value_in_chunk(chunk, filters, |idx, value| {
        if !value.is_nan() {
            if partial.accum.min.is_nan() || value < partial.accum.min {
                store_position(&mut partial.min_pos, idx);
            } else if compare_min && value == partial.accum.min {
                keep_earlier_pixel(&mut partial.min_pos, idx);
            }
            if partial.accum.max.is_nan() || value > partial.accum.max {
                store_position(&mut partial.max_pos, idx);
            } else if compare_max && value == partial.accum.max {
                keep_earlier_pixel(&mut partial.max_pos, idx);
            }
        }
        partial.accum.push(value);
    })
}

fn store_position(position: &mut Option<Vec<usize>>, pixel: &[usize]) {
    match position {
        Some(previous) => previous.copy_from_slice(pixel),
        None => *position = Some(pixel.to_vec()),
    }
}

fn keep_earlier_pixel(position: &mut Option<Vec<usize>>, pixel: &[usize]) {
    let previous = position.get_or_insert_with(|| pixel.to_vec());
    // Axis zero varies fastest in casacore order. On a tie the slower axes
    // already agree, so a reversed run usually needs just one coordinate write.
    for axis in (0..pixel.len()).rev() {
        match pixel[axis].cmp(&previous[axis]) {
            Ordering::Equal => continue,
            Ordering::Greater => return,
            Ordering::Less => {
                previous[axis] = pixel[axis];
                if axis != 0 {
                    previous[..axis].copy_from_slice(&pixel[..axis]);
                }
                return;
            }
        }
    }
}

fn accumulate_axis_basic_chunk<T: StatsElement>(
    accumulators: &mut [RunningStats],
    layout: &AxisLayout,
    chunk: &ChunkTask<T>,
    filters: &FilterState<'_>,
) -> Result<(), LatticeError> {
    for_each_accepted_value_in_chunk(chunk, filters, |idx, value| {
        let out_flat = out_flat_index(idx, &layout.out_axes, &layout.out_strides);
        accumulators[out_flat].push(value);
    })
}

fn accumulate_global_order_chunk<T: StatsElement>(
    values: &mut Vec<f64>,
    chunk: &ChunkTask<T>,
    filters: &FilterState<'_>,
) -> Result<(), LatticeError> {
    for_each_accepted_value_in_chunk(chunk, filters, |_, value| values.push(value))
}

fn accumulate_axis_order_chunk<T: StatsElement>(
    buckets: &mut [Vec<f64>],
    layout: &AxisLayout,
    chunk: &ChunkTask<T>,
    filters: &FilterState<'_>,
) -> Result<(), LatticeError> {
    for_each_accepted_value_in_chunk(chunk, filters, |idx, value| {
        let out_flat = out_flat_index(idx, &layout.out_axes, &layout.out_strides);
        buckets[out_flat].push(value);
    })
}

fn for_each_accepted_value_in_chunk<T: StatsElement>(
    chunk: &ChunkTask<T>,
    filters: &FilterState<'_>,
    mut f: impl FnMut(&[usize], f64),
) -> Result<(), LatticeError> {
    let origin = &chunk.cursor.position;

    if let Some(values) = chunk.data.as_slice_memory_order() {
        if values.is_empty() {
            return Ok(());
        }
        let strides = chunk.data.strides();
        let mut full_idx = Vec::with_capacity(strides.len());
        let mut axes = Vec::with_capacity(strides.len());
        for (axis, &stride) in strides.iter().enumerate() {
            let low = origin[axis];
            let high = low + (chunk.cursor.shape[axis] - 1);
            // The lowest address lies at the high logical end of each reversed axis.
            let (first, last) = if stride < 0 { (high, low) } else { (low, high) };
            full_idx.push(first);
            axes.push(MemoryAxis { axis, first, last });
        }
        axes.sort_unstable_by_key(|a| (strides[a.axis].unsigned_abs(), a.axis));
        for value in values {
            let fv = value.to_f64_stats();
            if accept_idx_fast(filters, fv, &full_idx) {
                f(&full_idx, fv);
            }
            advance_position_in_axis_order(&mut full_idx, &axes);
        }
        return Ok(());
    }

    let mut full_idx = origin.clone();
    for (local_idx, value) in chunk.data.indexed_iter() {
        write_global_idx(&mut full_idx, origin, local_idx.slice());
        let fv = value.to_f64_stats();
        if accept_idx_fast(filters, fv, &full_idx) {
            f(&full_idx, fv);
        }
    }
    Ok(())
}

fn accept_idx_fast(filters: &FilterState<'_>, value: f64, idx: &[usize]) -> bool {
    if let Some(mask) = filters.mask
        && !mask[idx]
    {
        return false;
    }

    accept_value(filters, value)
}

fn accept_value(filters: &FilterState<'_>, value: f64) -> bool {
    if let Some([lo, hi]) = filters.include_range
        && !(lo <= value && value <= hi)
    {
        return false;
    }
    if let Some([lo, hi]) = filters.exclude_range
        && value >= lo
        && value <= hi
    {
        return false;
    }
    true
}

fn global_order_reserve(nelements: usize, sparse: bool) -> usize {
    if sparse {
        nelements.min(4096)
    } else {
        nelements.min(262_144)
    }
}

fn axis_order_reserve(collapsed_size: usize, sparse: bool, n_out: usize) -> usize {
    if sparse {
        collapsed_size.saturating_div(4).clamp(1, 4096)
    } else if n_out <= 1 {
        collapsed_size.min(262_144)
    } else {
        collapsed_size.min(8192)
    }
}

/// Classical sample moments and extrema accumulated without retaining data.
#[derive(Clone, Copy, Debug)]
pub struct RunningStats {
    npts: usize,
    sum: f64,
    sumsq: f64,
    origin: f64,
    mean: f64,
    centered_sumsq: f64,
    min: f64,
    max: f64,
}

impl Default for RunningStats {
    fn default() -> Self {
        Self {
            npts: 0,
            sum: 0.0,
            sumsq: 0.0,
            origin: 0.0,
            mean: 0.0,
            centered_sumsq: 0.0,
            min: f64::NAN,
            max: f64::NAN,
        }
    }
}

impl RunningStats {
    /// Add one valid, unweighted sample.
    pub fn push(&mut self, value: f64) {
        if self.npts == 0 {
            self.origin = value;
        }
        self.npts += 1;
        self.sum += value;
        self.sumsq += value * value;
        // Keep the running mean relative to the first sample so adjustments
        // smaller than the spacing of the original values are retained.
        let shifted = value - self.origin;
        let delta = shifted - self.mean;
        self.mean += delta / self.npts as f64;
        self.centered_sumsq += delta * (shifted - self.mean);
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    /// Return a moment, count, or extremum for a nonempty sample.
    /// An empty sample or a statistic that depends on order returns `None`.
    pub fn statistic(self, stat: Statistic) -> Option<f64> {
        match stat {
            Statistic::Median
            | Statistic::Q1
            | Statistic::Q3
            | Statistic::Quartile
            | Statistic::MedAbsDevMed => None,
            _ => (self.npts > 0).then(|| self.finish(stat)),
        }
    }

    fn merge(&mut self, other: Self) {
        if other.npts == 0 {
            return;
        }
        if self.npts == 0 {
            *self = other;
            return;
        }
        let first_count = self.npts as f64;
        let second_count = other.npts as f64;
        self.npts += other.npts;
        let delta = (other.origin - self.origin) + (other.mean - self.mean);
        let second_weight = second_count / self.npts as f64;
        self.mean += delta * second_weight;
        self.centered_sumsq += other.centered_sumsq + delta * delta * first_count * second_weight;
        self.sum += other.sum;
        self.sumsq += other.sumsq;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    pub(crate) fn finish(self, stat: Statistic) -> f64 {
        debug_assert!(self.npts > 0);
        let n = self.npts as f64;
        match stat {
            Statistic::Npts => n,
            Statistic::Sum => self.sum,
            Statistic::SumSq => self.sumsq,
            Statistic::Min => self.min,
            Statistic::Max => self.max,
            Statistic::Mean => {
                let mean = self.sum / n;
                if mean.is_finite() || !self.origin.is_finite() || !self.mean.is_finite() {
                    mean
                } else {
                    self.origin + self.mean
                }
            }
            Statistic::Rms => (self.sumsq / n).sqrt(),
            Statistic::Variance => {
                // casacore's `StatisticsUtilities::combine` gives a
                // zero variance, not an undefined one, below two
                // points.
                if self.npts < 2 {
                    0.0
                } else {
                    self.centered_sumsq / (n - 1.0)
                }
            }
            Statistic::Sigma => {
                if self.npts < 2 {
                    0.0
                } else {
                    self.finish(Statistic::Variance).sqrt()
                }
            }
            _ => unreachable!("order statistics require retained values"),
        }
    }
}

#[derive(Clone)]
struct AxisLayout {
    out_axes: Vec<usize>,
    out_shape: Vec<usize>,
    out_strides: Vec<usize>,
    n_out: usize,
    collapsed_size: usize,
}

#[derive(Default)]
struct GlobalBasicPartial {
    accum: RunningStats,
    min_pos: Option<Vec<usize>>,
    max_pos: Option<Vec<usize>>,
}

impl GlobalBasicPartial {
    fn merge(&mut self, other: Self) {
        if other.accum.npts == 0 {
            return;
        }
        if self.accum.npts == 0 {
            *self = other;
            return;
        }
        if !other.accum.min.is_nan() {
            if self.accum.min.is_nan() || other.accum.min < self.accum.min {
                self.min_pos = other.min_pos;
            } else if other.accum.min == self.accum.min
                && let Some(pixel) = other.min_pos.as_deref()
            {
                keep_earlier_pixel(&mut self.min_pos, pixel);
            }
        }
        if !other.accum.max.is_nan() {
            if self.accum.max.is_nan() || other.accum.max > self.accum.max {
                self.max_pos = other.max_pos;
            } else if other.accum.max == self.accum.max
                && let Some(pixel) = other.max_pos.as_deref()
            {
                keep_earlier_pixel(&mut self.max_pos, pixel);
            }
        }
        self.accum.merge(other.accum);
    }
}

fn merge_running_stats(accumulators: &mut [RunningStats], other: Vec<RunningStats>) {
    for (lhs, rhs) in accumulators.iter_mut().zip(other) {
        lhs.merge(rhs);
    }
}

fn merge_order_buckets(
    buckets: &mut [Vec<f64>],
    other: Vec<Vec<f64>>,
    cancellation: Option<&Cancellation>,
) -> Result<(), LatticeError> {
    for (lhs, rhs) in buckets.iter_mut().zip(other) {
        merge_order_values(lhs, rhs, cancellation)?;
    }
    Ok(())
}

fn merge_order_values(
    values: &mut Vec<f64>,
    other: Vec<f64>,
    cancellation: Option<&Cancellation>,
) -> Result<(), LatticeError> {
    if cancellation.is_none() {
        values.extend(other);
    } else {
        check(cancellation)?;
        for batch in batches(&other, cancellation) {
            values.extend_from_slice(batch?);
        }
    }
    Ok(())
}

struct MemoryAxis {
    axis: usize,
    first: usize,
    last: usize,
}

fn advance_position_in_axis_order(full_idx: &mut [usize], axes: &[MemoryAxis]) {
    for &MemoryAxis { axis, first, last } in axes {
        let index = &mut full_idx[axis];
        if *index < last {
            *index += 1;
            return;
        }
        if *index > last {
            *index -= 1;
            return;
        }
        *index = first;
    }
}

fn thread_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(|parallelism| parallelism.get())
        .unwrap_or(1)
}

fn checked_c_order_strides(shape: &[usize]) -> Result<Vec<usize>, LatticeError> {
    let mut strides = vec![1; shape.len()];
    let mut stride = 1usize;
    for axis in (0..shape.len()).rev() {
        strides[axis] = stride;
        stride = stride.checked_mul(shape[axis]).ok_or_else(|| {
            LatticeError::InvalidTraversal("statistics output stride overflow".into())
        })?;
    }
    Ok(strides)
}

fn out_flat_index(full_idx: &[usize], out_axes: &[usize], out_strides: &[usize]) -> usize {
    out_axes
        .iter()
        .zip(out_strides.iter())
        .map(|(&axis, &stride)| full_idx[axis] * stride)
        .sum()
}

fn write_global_idx(full_idx: &mut [usize], chunk_origin: &[usize], local_idx: &[usize]) {
    for ((dst, &origin), &offset) in full_idx
        .iter_mut()
        .zip(chunk_origin.iter())
        .zip(local_idx.iter())
    {
        *dst = origin + offset;
    }
}

impl Statistic {
    fn is_order_stat(self) -> bool {
        matches!(
            self,
            Self::Median | Self::Q1 | Self::Q3 | Self::Quartile | Self::MedAbsDevMed
        )
    }
}

fn compute_order_summary(
    values: &mut [f64],
    cancellation: Option<&Cancellation>,
) -> Result<OrderStatsSummary, LatticeError> {
    Ok(framework_order_summary(values, cancellation)?)
}

/// Median matching C++ `casacore::median(arr, takeEvenMean=true)`, returning
/// `f64::NAN` for an empty slice and sorting `NaN`s last via `nan_last_cmp`.
pub(crate) fn casacore_median_in_place(values: &mut [f64]) -> f64 {
    selection_median(values, None).expect("no cancellation token supplied")
}

/// Fractile (percentile) matching C++ `casacore::fractile(arr, fraction)`,
/// returning `f64::NAN` for an empty slice or `fraction` outside `[0.0, 1.0]`.
pub(crate) fn casacore_fractile_in_place(values: &mut [f64], frac: f64) -> f64 {
    let n = values.len();
    if n == 0 || !(0.0..=1.0).contains(&frac) {
        return f64::NAN;
    }
    let n2 = (((n - 1) as f64 * frac + 0.01) as usize).min(n - 1);
    *values.select_nth_unstable_by(n2, nan_last_cmp).1
}

/// Median absolute deviation from the median, matching C++ `casacore::madfm`,
/// returning `f64::NAN` for an empty slice.
pub(crate) fn casacore_madfm_in_place(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let med = casacore_median_in_place(values);
    for value in values.iter_mut() {
        *value = (*value - med).abs();
    }
    casacore_median_in_place(values)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod review_tests {
    use super::*;
    use crate::ArrayLattice;
    use ndarray::IxDyn;

    #[test]
    fn running_stats_handles_all_nan_and_huge_finite_mean() {
        let mut one_nan = RunningStats::default();
        one_nan.push(f64::NAN);
        assert!(one_nan.statistic(Statistic::Min).unwrap().is_nan());
        assert!(one_nan.statistic(Statistic::Max).unwrap().is_nan());
        assert_eq!(one_nan.statistic(Statistic::Sigma), Some(0.0));

        let mut two_nan = RunningStats::default();
        two_nan.push(f64::NAN);
        two_nan.push(-f64::NAN);
        assert!(two_nan.statistic(Statistic::Min).unwrap().is_nan());
        assert!(two_nan.statistic(Statistic::Max).unwrap().is_nan());
        assert!(two_nan.statistic(Statistic::Sigma).unwrap().is_nan());

        let mut huge = RunningStats::default();
        huge.push(1.0e308);
        huge.push(1.0e308);
        assert_eq!(huge.statistic(Statistic::Mean), Some(1.0e308));
        assert_eq!(huge.statistic(Statistic::Min), Some(1.0e308));
        assert_eq!(huge.statistic(Statistic::Max), Some(1.0e308));
    }

    #[test]
    fn lattice_stats_nan_and_infinity_extrema_positions_are_order_independent() {
        let all_nan = ArrayLattice::new(ArrayD::from_elem(IxDyn(&[3]), f64::NAN));
        let stats = LatticeStatistics::new(&all_nan);
        assert!(stats.get_statistic(Statistic::Min).unwrap()[[0]].is_nan());
        assert!(stats.get_statistic(Statistic::Max).unwrap()[[0]].is_nan());
        assert_eq!(stats.get_min_max_pos().unwrap(), (None, None));

        // Leading NaN followed by +Inf/-Inf must point min_pos/max_pos at the non-NaN pixel.
        let nan_pos_inf = ArrayLattice::new(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![f64::NAN, f64::INFINITY]).unwrap(),
        );
        let stats = LatticeStatistics::new(&nan_pos_inf);
        assert_eq!(
            stats.get_statistic(Statistic::Min).unwrap()[[0]],
            f64::INFINITY
        );
        assert_eq!(
            stats.get_min_max_pos().unwrap(),
            (Some(vec![1]), Some(vec![1]))
        );

        let nan_neg_inf = ArrayLattice::new(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![f64::NAN, f64::NEG_INFINITY]).unwrap(),
        );
        let stats = LatticeStatistics::new(&nan_neg_inf);
        assert_eq!(
            stats.get_statistic(Statistic::Max).unwrap()[[0]],
            f64::NEG_INFINITY
        );
        assert_eq!(
            stats.get_min_max_pos().unwrap(),
            (Some(vec![1]), Some(vec![1]))
        );

        // Merging an all-NaN partial with a [+Inf] partial must not pick the NaN chunk.
        let mut lhs = GlobalBasicPartial::default();
        lhs.accum.push(f64::NAN);
        let mut rhs = GlobalBasicPartial::default();
        rhs.accum.push(f64::INFINITY);
        rhs.min_pos = Some(vec![1]);
        rhs.max_pos = Some(vec![1]);
        lhs.merge(rhs);
        assert_eq!(lhs.accum.min, f64::INFINITY);
        assert_eq!(lhs.min_pos, Some(vec![1]));
        assert_eq!(lhs.max_pos, Some(vec![1]));
    }

    #[test]
    fn checked_strides_reject_overflow_and_median_handles_huge_values() {
        assert!(matches!(
            checked_c_order_strides(&[0, usize::MAX, 2]),
            Err(LatticeError::InvalidTraversal(_))
        ));
        assert_eq!(casacore_median_in_place(&mut [1.0e308, 1.0e308]), 1.0e308);
    }
}
