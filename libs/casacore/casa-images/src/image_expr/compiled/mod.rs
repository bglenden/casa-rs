// SPDX-License-Identifier: LGPL-3.0-or-later
//! Compiled, owned image-expression execution.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_coordinates::CoordinateSystem;
use casa_core::cancellation::Cancellation;
use casa_core::{ArrayD, RecordValue};
use casa_lattices::execution::{
    CursorMapWriteConfig, ExecutionInputs, ExecutionMode, ExecutionResources,
    OrderedCursorMapWriteExecutionStrategy, ParallelReadChunkConfig, SourceResidency,
    plan_execution, try_map_traversal_cursors_ordered_with_strategy,
};
use casa_lattices::{
    ExecutionPolicy, Lattice, LatticeError, LatticeMut, PagedArray, TiledShape,
    TraversalCursorIter, TraversalSpec,
};
use casa_tables::{TilePixel, TiledArrayStorage};
use ndarray::{IxDyn, Zip};

use crate::error::ImageError;
use crate::image::{ImageInterface, ImagePixel, PagedImage};
use crate::image_expr_lel::{
    IndexSelection, WelfordAccum, broadcast_array, broadcast_lattice_array, can_broadcast_to,
    choose_rhs_meta, combine_slice_masks, eval_indexin, eval_pa, eval_spectral_index,
    fractile_in_place, rebin_child_slice, rebin_mask_slice, rebin_reduce_slice,
    slice_for_broadcast_child,
};
use crate::image_expr_ops::{apply_binary, apply_unary};
use crate::image_info::ImageInfo;
use crate::temp_image::TempImage;

use super::{
    BinaryExprFn, ImageExprBinaryOp, ImageExprBuilder, ImageExprCompareOp, ImageExprMeta,
    ImageExprUnaryOp, ImageExprValue, MaskExprBuilder, MaskExprNode, MaskLogicalOp,
    NumericExprNode, ReductionOp, SectionSource, clamp_cursor_shape, thread_parallelism,
    validate_slice_request, work_balanced_cursor_shape, write_chunk_into_array,
};

mod compile;
mod execution;
mod mask;
mod numeric;

pub use execution::MemorySnapshotImage;
pub use execution::bounded_read_cursor;
use execution::*;

/// Precision accumulator operations for whole-lattice variance, standard deviation, and avdev.
pub trait StatsSum: Copy + Default + std::ops::Div<f64, Output = Self> {
    /// Online variance accumulator for this precision type.
    type Welford: Default;

    /// Incorporates one sample into the online variance accumulator.
    fn welford_update(acc: &mut Self::Welford, value: Self);
    /// Returns the number of accumulated samples.
    fn welford_count(acc: &Self::Welford) -> usize;
    /// Returns the running mean.
    fn welford_mean(acc: &Self::Welford) -> Self;
    /// Returns the sample variance, preserving `NaN` for single-sample `NaN` inputs.
    fn welford_variance(acc: &Self::Welford) -> Self;
    /// Returns the sample standard deviation (`sqrt(variance)`).
    fn welford_stddev(acc: &Self::Welford) -> Self;
    /// Returns `|self - mean|` as a real scalar for `avdev1d`.
    fn abs_deviation(self, mean: Self) -> f64;
    /// Reports whether all components are finite.
    fn is_finite_sum(self) -> bool;
}

/// Online real Welford accumulator delegating to [`WelfordAccum`].
#[derive(Default, Clone, Copy)]
pub struct RealWelfordAccum(WelfordAccum);

/// Online algebraic Welford accumulator matching casacore LEL complex variance (`sum((z - mean)^2) / (n - 1)`).
#[derive(Default, Clone, Copy)]
pub struct ComplexWelfordAccum {
    count: usize,
    mean: casa_core::Complex64,
    m2: casa_core::Complex64,
}

impl StatsSum for f64 {
    type Welford = RealWelfordAccum;

    fn welford_update(acc: &mut Self::Welford, value: Self) {
        acc.0.update(value);
    }

    fn welford_count(acc: &Self::Welford) -> usize {
        acc.0.count
    }

    fn welford_mean(acc: &Self::Welford) -> Self {
        acc.0.mean
    }

    fn welford_variance(acc: &Self::Welford) -> Self {
        if acc.0.count == 1 && acc.0.mean.is_nan() {
            f64::NAN
        } else {
            acc.0.variance()
        }
    }

    fn welford_stddev(acc: &Self::Welford) -> Self {
        if acc.0.count == 1 && acc.0.mean.is_nan() {
            f64::NAN
        } else {
            acc.0.stddev()
        }
    }

    fn abs_deviation(self, mean: Self) -> f64 {
        (self - mean).abs()
    }

    fn is_finite_sum(self) -> bool {
        self.is_finite()
    }
}

impl StatsSum for casa_core::Complex64 {
    type Welford = ComplexWelfordAccum;

    fn welford_update(acc: &mut Self::Welford, value: Self) {
        acc.count += 1;
        let delta = value - acc.mean;
        acc.mean += delta / acc.count as f64;
        let delta2 = value - acc.mean;
        acc.m2 += delta * delta2;
    }

    fn welford_count(acc: &Self::Welford) -> usize {
        acc.count
    }

    fn welford_mean(acc: &Self::Welford) -> Self {
        acc.mean
    }

    fn welford_variance(acc: &Self::Welford) -> Self {
        if acc.count > 1 {
            acc.m2 / (acc.count - 1) as f64
        } else if acc.count == 1 && (acc.mean.re.is_nan() || acc.mean.im.is_nan()) {
            Self::new(f64::NAN, f64::NAN)
        } else {
            Self::default()
        }
    }

    fn welford_stddev(acc: &Self::Welford) -> Self {
        Self::welford_variance(acc).sqrt()
    }

    fn abs_deviation(self, mean: Self) -> f64 {
        (self - mean).norm()
    }

    fn is_finite_sum(self) -> bool {
        self.re.is_finite() && self.im.is_finite()
    }
}

// LELFunction1D uses NumericTraits<T>::PrecisionType for SUM and MEAN1D.
// Keep both components of complex pixels until the final result is narrowed.
pub trait SumPixel {
    type Sum: StatsSum;
    fn add_to_sum(self, sum: &mut Self::Sum);
    fn from_sum(sum: Self::Sum) -> Self;
}

fn pixel_to_sum<T: ImageExprValue>(value: T) -> T::Sum {
    let mut sum = T::Sum::default();
    value.add_to_sum(&mut sum);
    sum
}

fn image_error_to_lattice(error: ImageError) -> LatticeError {
    match error {
        ImageError::Interrupted => LatticeError::Interrupted,
        ImageError::ShapeMismatch { expected, got } => {
            LatticeError::ShapeMismatch { expected, got }
        }
        other => LatticeError::Table(other.to_string()),
    }
}

fn checked_shape_product(shape: &[usize], label: &str) -> Result<usize, LatticeError> {
    shape
        .iter()
        .try_fold(1usize, |product, &extent| product.checked_mul(extent))
        .ok_or_else(|| LatticeError::InvalidTraversal(format!("{label} overflow")))
}

fn ensure_output_does_not_alias_paged_sources<T: ImageExprValue>(
    arena: &CompiledImageArena<T>,
    output_path: &Path,
) -> Result<(), ImageError> {
    let paths_overlap = |a: &Path, b: &Path| a == b || a.starts_with(b) || b.starts_with(a);
    let out_lex = casa_tables::lexical_absolute(output_path);
    let out_canon = std::fs::canonicalize(output_path).ok();
    for source in &arena.sources {
        let CompiledImageSourceKind::Paged { path, .. } = &source.kind else {
            continue;
        };
        let src_lex = casa_tables::lexical_absolute(path);
        let aliases = paths_overlap(&out_lex, &src_lex)
            || out_canon
                .as_ref()
                .zip(std::fs::canonicalize(path.as_path()).ok())
                .is_some_and(|(out, src)| paths_overlap(out, &src));
        if aliases {
            return Err(ImageError::InvalidMetadata(format!(
                "output image '{}' aliases a persistent input source of this expression",
                output_path.display()
            )));
        }
    }
    Ok(())
}

#[derive(Clone)]
enum CompiledImageSourceKind<T: ImageExprValue> {
    Snapshot(Arc<ArrayD<T>>),
    Sections(SectionSource<T>),
    Paged {
        path: Arc<PathBuf>,
        cache_bytes: usize,
        lock_reads: bool,
        tiled_sequence: Option<u32>,
    },
}

#[derive(Clone)]
struct CompiledImageSource<T: ImageExprValue> {
    kind: CompiledImageSourceKind<T>,
    shape: Vec<usize>,
    has_mask: bool,
    mask_snapshot: Option<Arc<ArrayD<bool>>>,
    tile_shape: Option<Vec<usize>>,
    reference_count: usize,
}

#[derive(Clone, Default)]
struct CompiledImageArena<T: ImageExprValue> {
    sources: Vec<CompiledImageSource<T>>,
}

impl<T: ImageExprValue> CompiledImageArena<T> {
    fn has_paged_sources(&self) -> bool {
        self.sources
            .iter()
            .any(|source| !matches!(source.kind, CompiledImageSourceKind::Snapshot(_)))
    }

    fn repeated_source_count(&self) -> usize {
        self.sources
            .iter()
            .filter(|source| source.reference_count > 1)
            .count()
    }
}

struct CompiledEvalContext<T: ImageExprValue> {
    cancellation: Option<Cancellation>,
    opened_sources: Vec<Option<PagedImage<T>>>,
    opened_tiled_sources: Vec<Option<TiledArrayStorage>>,
    cached_source_slices: Vec<Option<CachedSourceSlice<T>>>,
    numeric_scalars: std::collections::HashMap<usize, T>,
    numeric_scalar_masks: std::collections::HashMap<usize, bool>,
    boolean_scalars: std::collections::HashMap<usize, bool>,
    boolean_scalar_validities: std::collections::HashMap<usize, bool>,
}

struct CachedSourceSlice<T: ImageExprValue> {
    start: Vec<usize>,
    shape: Vec<usize>,
    stride: Vec<usize>,
    data: ArrayD<T>,
}

impl<T: ImageExprValue> CompiledEvalContext<T> {
    fn new(source_count: usize, cancellation: Option<&Cancellation>) -> Self {
        Self {
            cancellation: cancellation.cloned(),
            opened_sources: std::iter::repeat_with(|| None).take(source_count).collect(),
            opened_tiled_sources: std::iter::repeat_with(|| None).take(source_count).collect(),
            cached_source_slices: std::iter::repeat_with(|| None).take(source_count).collect(),
            numeric_scalars: Default::default(),
            numeric_scalar_masks: Default::default(),
            boolean_scalars: Default::default(),
            boolean_scalar_validities: Default::default(),
        }
    }

    fn check(&self) -> Result<(), LatticeError> {
        check_cancellation(self.cancellation.as_ref())
    }

    fn source_tiled_io_mut<'a>(
        &'a mut self,
        arena: &CompiledImageArena<T>,
        source_id: usize,
    ) -> Result<&'a mut TiledArrayStorage, LatticeError>
    where
        T: TilePixel,
    {
        if self.opened_tiled_sources[source_id].is_none() {
            let source = &arena.sources[source_id];
            let CompiledImageSourceKind::Paged {
                path,
                cache_bytes,
                tiled_sequence: Some(sequence),
                ..
            } = &source.kind
            else {
                return Err(LatticeError::InvalidTraversal(
                    "compiled paged source expected tiled persistent image".to_string(),
                ));
            };
            let tiled_io =
                TiledArrayStorage::open_with_cache::<T>(path.as_path(), *sequence, *cache_bytes)
                    .map_err(|e| LatticeError::Table(e.to_string()))?;
            self.opened_tiled_sources[source_id] = Some(tiled_io);
        }
        Ok(self.opened_tiled_sources[source_id]
            .as_mut()
            .expect("compiled paged tiled source opened"))
    }

    fn source_image_mut<'a>(
        &'a mut self,
        arena: &CompiledImageArena<T>,
        source_id: usize,
    ) -> Result<&'a mut PagedImage<T>, LatticeError> {
        if self.opened_sources[source_id].is_none() {
            let source = &arena.sources[source_id];
            let CompiledImageSourceKind::Paged {
                path,
                cache_bytes,
                lock_reads,
                ..
            } = &source.kind
            else {
                return Err(LatticeError::InvalidTraversal(
                    "compiled paged source expected persistent image".to_string(),
                ));
            };
            #[cfg(unix)]
            let image = if *lock_reads {
                PagedImage::<T>::open_read_locked_with_cache(path.as_path(), *cache_bytes)
            } else {
                PagedImage::<T>::open_with_cache(path.as_path(), *cache_bytes)
            };
            #[cfg(not(unix))]
            let image = {
                let _ = lock_reads;
                PagedImage::<T>::open_with_cache(path.as_path(), *cache_bytes)
            };
            let image = image.map_err(image_error_to_lattice)?;
            self.opened_sources[source_id] = Some(image);
        }
        Ok(self.opened_sources[source_id]
            .as_mut()
            .expect("compiled paged source opened"))
    }
}

impl<T: ImageExprValue> CompiledImageSource<T> {
    fn read_slice_uncached(
        &self,
        arena: &CompiledImageArena<T>,
        ctx: &mut CompiledEvalContext<T>,
        source_id: usize,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError>
    where
        T: TilePixel,
    {
        if shape.contains(&0) {
            validate_slice_request(&self.shape, start, shape, stride)?;
            return ArrayD::from_shape_vec(IxDyn(shape), Vec::new())
                .map_err(|e| LatticeError::InvalidTraversal(e.to_string()));
        }
        match &self.kind {
            CompiledImageSourceKind::Snapshot(data) => {
                slice_array_owned(data.as_ref(), start, shape, stride)
            }
            CompiledImageSourceKind::Sections(source) => {
                (source.read)(start, shape, stride).map_err(image_error_to_lattice)
            }
            CompiledImageSourceKind::Paged {
                lock_reads: false,
                tiled_sequence: Some(_),
                ..
            } if stride.iter().all(|&step| step == 1) => ctx
                .source_tiled_io_mut(arena, source_id)?
                .get_slice::<T>(start, shape)
                .map_err(|e| LatticeError::Table(e.to_string())),
            CompiledImageSourceKind::Paged { .. } => ctx
                .source_image_mut(arena, source_id)?
                .get_slice_with_stride(start, shape, stride)
                .map_err(image_error_to_lattice),
        }
    }

    fn eval_slice(
        &self,
        arena: &CompiledImageArena<T>,
        ctx: &mut CompiledEvalContext<T>,
        source_id: usize,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError>
    where
        T: TilePixel,
    {
        if self.reference_count <= 1 {
            return self.read_slice_uncached(arena, ctx, source_id, start, shape, stride);
        }
        if let Some(cached) = &ctx.cached_source_slices[source_id]
            && cached.start == start
            && cached.shape == shape
            && cached.stride == stride
        {
            return Ok(cached.data.clone());
        }
        let data = self.read_slice_uncached(arena, ctx, source_id, start, shape, stride)?;
        ctx.cached_source_slices[source_id] = Some(CachedSourceSlice {
            start: start.to_vec(),
            shape: shape.to_vec(),
            stride: stride.to_vec(),
            data: data.clone(),
        });
        Ok(data)
    }

    fn eval_mask_slice(
        &self,
        arena: &CompiledImageArena<T>,
        ctx: &mut CompiledEvalContext<T>,
        source_id: usize,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, LatticeError> {
        if !self.has_mask {
            return Ok(None);
        }
        if shape.contains(&0) {
            validate_slice_request(&self.shape, start, shape, stride)?;
            return ArrayD::from_shape_vec(IxDyn(shape), Vec::new())
                .map(Some)
                .map_err(|e| LatticeError::InvalidTraversal(e.to_string()));
        }
        if let Some(mask) = &self.mask_snapshot {
            return slice_array_owned(mask.as_ref(), start, shape, stride).map(Some);
        }
        if let CompiledImageSourceKind::Sections(source) = &self.kind {
            let Some(mask_reader) = &source.mask else {
                return Ok(None);
            };
            return mask_reader(start, shape, stride).map_err(image_error_to_lattice);
        }
        ctx.source_image_mut(arena, source_id)?
            .get_mask_slice(start, shape, stride)
            .map_err(image_error_to_lattice)
    }
}

#[derive(Clone)]
enum CompiledNumericExprNode<T: ImageExprValue> {
    Source(usize),
    Scalar(T),
    UnaryOp {
        op: ImageExprUnaryOp,
        child: Box<Self>,
    },
    BinaryOp {
        op: ImageExprBinaryOp,
        lhs: Box<Self>,
        lhs_shape: Vec<usize>,
        rhs: Box<Self>,
        rhs_shape: Vec<usize>,
    },
    CustomUnary {
        child: Box<Self>,
        func: BinaryOrUnary<T>,
    },
    CustomBinary {
        lhs: Box<Self>,
        lhs_shape: Vec<usize>,
        rhs: Box<Self>,
        rhs_shape: Vec<usize>,
        func: BinaryOrUnary<T>,
    },
    Reduction {
        op: ReductionOp,
        child: Box<Self>,
        child_shape: Vec<usize>,
        empty_value: Option<T>,
    },
    Fractile {
        child: Box<Self>,
        child_shape: Vec<usize>,
        fraction: f64,
    },
    FractileRange {
        child: Box<Self>,
        child_shape: Vec<usize>,
        fraction1: f64,
        fraction2: f64,
    },
    Conditional {
        condition: Box<CompiledMaskExprNode<T>>,
        cond_shape: Vec<usize>,
        if_true: Box<Self>,
        true_shape: Vec<usize>,
        if_false: Box<Self>,
        false_shape: Vec<usize>,
    },
    Masked {
        child: Box<Self>,
        condition: Box<CompiledMaskExprNode<T>>,
    },
    MaskCount {
        count_true: bool,
        mask: Box<CompiledMaskExprNode<T>>,
        mask_shape: Vec<usize>,
    },
    Replace {
        primary: Box<Self>,
        primary_shape: Vec<usize>,
        replacement: Box<Self>,
        replacement_shape: Vec<usize>,
        mask: Option<Arc<ArrayD<bool>>>,
    },
    StripMask {
        child: Box<Self>,
    },
    SpectralIndex {
        lhs: Box<Self>,
        lhs_shape: Vec<usize>,
        rhs: Box<Self>,
        rhs_shape: Vec<usize>,
        spec_axis_a: usize,
        freqs_a: Vec<f64>,
        spec_axis_b: usize,
        freqs_b: Vec<f64>,
    },
    Pa {
        u: Box<Self>,
        u_shape: Vec<usize>,
        q: Box<Self>,
        q_shape: Vec<usize>,
    },
    Rebin {
        child: Box<Self>,
        in_shape: Vec<usize>,
        factors: Vec<usize>,
    },
}

#[derive(Clone)]
enum BinaryOrUnary<T: ImageExprValue> {
    Unary(super::UnaryExprFn<T>),
    Binary(BinaryExprFn<T>),
}

#[derive(Clone)]
enum CompiledMaskExprNode<T: ImageExprValue> {
    CompareScalar {
        op: ImageExprCompareOp,
        expr: Box<CompiledNumericExprNode<T>>,
        scalar: T,
    },
    CompareExpr {
        op: ImageExprCompareOp,
        lhs: Box<CompiledNumericExprNode<T>>,
        lhs_shape: Vec<usize>,
        rhs: Box<CompiledNumericExprNode<T>>,
        rhs_shape: Vec<usize>,
    },
    Logical {
        op: MaskLogicalOp,
        lhs: Box<Self>,
        lhs_shape: Vec<usize>,
        rhs: Box<Self>,
        rhs_shape: Vec<usize>,
    },
    Not {
        child: Box<Self>,
    },
    IsNan {
        child: Box<CompiledNumericExprNode<T>>,
    },
    Validity {
        child: Box<CompiledNumericExprNode<T>>,
    },
    BooleanValidity {
        child: Box<Self>,
    },
    ConstantMask {
        mask: Arc<ArrayD<bool>>,
    },
    AllReduce {
        child: Box<Self>,
        child_shape: Vec<usize>,
    },
    AnyReduce {
        child: Box<Self>,
        child_shape: Vec<usize>,
    },
    IndexIn {
        axis: i64,
        indices: IndexSelection,
    },
}

#[derive(Clone)]
struct EvaluatedChunk<T> {
    position: Vec<usize>,
    data: ArrayD<T>,
}

struct EvaluatedSaveChunk<T> {
    position: Vec<usize>,
    data: ArrayD<T>,
    mask: Option<ArrayD<bool>>,
}

fn compiled_source_cache_bytes<T>(
    cursor_shape: &[usize],
    requested_cache_bytes: usize,
) -> Result<usize, ImageError> {
    if requested_cache_bytes > 0 {
        return Ok(requested_cache_bytes);
    }

    let tile_bytes = cursor_shape
        .iter()
        .try_fold(1usize, |product, &extent| product.checked_mul(extent))
        .and_then(|pixels| pixels.checked_mul(std::mem::size_of::<T>().max(1)))
        .ok_or_else(|| ImageError::Lattice("expression source cache byte overflow".into()))?;

    // Compiled evaluation reads the source chunk by chunk. Reusing the
    // unbounded `0` cache from `PagedImage::open()` would push reopened worker
    // handles through the flat-cache path, which is the wrong shape for this
    // workload. One exact cursor buffer is the owned cache allocation; queue
    // and worker buffers are budgeted separately by the execution planner.
    Ok(tile_bytes)
}

fn expand_tile_aligned_cursor_shape(
    full_shape: &[usize],
    tile_shape: &[usize],
    max_pixels: usize,
) -> Result<Vec<usize>, ImageError> {
    if full_shape.is_empty() {
        return Ok(vec![]);
    }
    if tile_shape.len() != full_shape.len() {
        return Err(ImageError::InvalidMetadata(format!(
            "tile shape rank {} does not match lattice rank {}",
            tile_shape.len(),
            full_shape.len(),
        )));
    }

    let mut cursor = tile_shape
        .iter()
        .zip(full_shape.iter())
        .map(|(&tile, &extent)| tile.min(extent).max(1))
        .collect::<Vec<_>>();
    let mut product = cursor
        .iter()
        .try_fold(1usize, |product, &extent| product.checked_mul(extent))
        .ok_or_else(|| ImageError::Lattice("tile cursor product overflow".into()))?
        .max(1);

    for axis in 0..cursor.len() {
        let tile = tile_shape[axis].max(1);
        let extent = full_shape[axis];
        if cursor[axis] >= extent {
            continue;
        }
        let other_axes = product / cursor[axis];
        let max_for_axis = (max_pixels / other_axes).min(extent);
        if max_for_axis <= cursor[axis] {
            continue;
        }
        let next = if max_for_axis == extent {
            extent
        } else {
            (max_for_axis / tile) * tile
        };
        if next > cursor[axis] {
            product = other_axes
                .checked_mul(next)
                .ok_or_else(|| ImageError::Lattice("tile cursor expansion overflow".into()))?;
            cursor[axis] = next;
        }
    }

    Ok(cursor)
}

fn work_balanced_pixel_target(
    full_shape: &[usize],
    worker_limit: usize,
) -> Result<usize, ImageError> {
    let total_pixels = full_shape
        .iter()
        .try_fold(1usize, |product, &extent| product.checked_mul(extent))
        .ok_or_else(|| ImageError::Lattice("expression shape product overflow".into()))?;
    Ok(total_pixels.div_ceil(worker_limit.max(1)).max(1))
}

fn mask_chunk_all(mask: &ArrayD<bool>) -> bool {
    mask.iter().all(|&value| value)
}

fn mask_chunk_none(mask: &ArrayD<bool>) -> bool {
    mask.iter().all(|&value| !value)
}

/// Owned, compiled numeric image expression that can use explicit execution
/// policy control during evaluation and materialization.
///
/// This is a Rust-specific performance API beyond C++ casacore's borrowed
/// `ImageExpr<T>` interface. Compilation replaces borrowed image references
/// with owned source descriptors:
///
/// - persistent paged images are reopened lazily on worker threads
/// - non-persistent or non-downcastable sources are snapshotted at compile time
///
/// The statistical or image values produced are unchanged; only the execution
/// strategy changes.
#[derive(Clone)]
pub struct ImageExpression<T: ImageExprValue> {
    node: CompiledNumericExprNode<T>,
    arena: Arc<CompiledImageArena<T>>,
    meta: ImageExprMeta,
    execution_policy: ExecutionPolicy,
    execution_resources: ExecutionResources,
    expr_string: Option<Arc<str>>,
    cancellation: Option<Cancellation>,
}

/// Owned, compiled boolean mask expression sharing the same compiled source arena.
#[derive(Clone)]
pub struct MaskExpression<T: ImageExprValue> {
    node: CompiledMaskExprNode<T>,
    arena: Arc<CompiledImageArena<T>>,
    shape: Vec<usize>,
    execution_policy: ExecutionPolicy,
    execution_resources: ExecutionResources,
    cancellation: Option<Cancellation>,
}

fn check_cancellation(cancellation: Option<&Cancellation>) -> Result<(), LatticeError> {
    if cancellation.is_some_and(Cancellation::is_cancelled) {
        return Err(LatticeError::Interrupted);
    }
    Ok(())
}

fn eval_child_slice_broadcast<T: ImageExprValue>(
    child: &CompiledNumericExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    ctx: &mut CompiledEvalContext<T>,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<ArrayD<T>, LatticeError> {
    if child_shape.is_empty() {
        // The compiled node stays at this address for the evaluation. Cache
        // reductions across cursor reads, but recompute on a later evaluation.
        let key = std::ptr::from_ref(child) as usize;
        let value = match ctx.numeric_scalars.get(&key) {
            Some(&value) => value,
            None => {
                let scalar = child.eval_slice(arena, ctx, &[], &[], &[])?;
                let value = scalar[IxDyn(&[])];
                ctx.numeric_scalars.insert(key, value);
                value
            }
        };
        return Ok(ArrayD::from_elem(IxDyn(shape), value));
    }
    if child_shape.len() == start.len() && !child_shape.contains(&1) {
        return child.eval_slice(arena, ctx, start, shape, stride);
    }
    let (c_start, c_shape, c_stride) = slice_for_broadcast_child(child_shape, start, shape, stride);
    let data = child.eval_slice(arena, ctx, &c_start, &c_shape, &c_stride)?;
    broadcast_lattice_array(data, shape)
}

fn eval_child_mask_slice_broadcast<T: ImageExprValue>(
    child: &CompiledNumericExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    ctx: &mut CompiledEvalContext<T>,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<Option<ArrayD<bool>>, LatticeError> {
    if !child.may_have_mask(arena) {
        return Ok(None);
    }
    if child_shape.is_empty() {
        let key = std::ptr::from_ref(child) as usize;
        let valid = match ctx.numeric_scalar_masks.get(&key) {
            Some(&valid) => valid,
            None => {
                let valid = child
                    .eval_mask_slice(arena, ctx, &[], &[], &[])?
                    .is_none_or(|mask| mask[IxDyn(&[])]);
                ctx.numeric_scalar_masks.insert(key, valid);
                valid
            }
        };
        return Ok((!valid).then(|| ArrayD::from_elem(IxDyn(shape), false)));
    }
    if child_shape.len() == start.len() && !child_shape.contains(&1) {
        return child.eval_mask_slice(arena, ctx, start, shape, stride);
    }
    let (c_start, c_shape, c_stride) = slice_for_broadcast_child(child_shape, start, shape, stride);
    let Some(mask) = child.eval_mask_slice(arena, ctx, &c_start, &c_shape, &c_stride)? else {
        return Ok(None);
    };
    broadcast_lattice_array(mask, shape).map(Some)
}

fn eval_bool_slice_broadcast<T: ImageExprValue>(
    child: &CompiledMaskExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    ctx: &mut CompiledEvalContext<T>,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<ArrayD<bool>, LatticeError> {
    if child.is_shape_polymorphic() {
        return child.eval_slice(arena, ctx, start, shape, stride);
    }
    if child_shape.is_empty() {
        let key = std::ptr::from_ref(child) as usize;
        let value = match ctx.boolean_scalars.get(&key) {
            Some(&value) => value,
            None => {
                let scalar = child.eval_slice(arena, ctx, &[], &[], &[])?;
                let value = scalar[IxDyn(&[])];
                ctx.boolean_scalars.insert(key, value);
                value
            }
        };
        return Ok(ArrayD::from_elem(IxDyn(shape), value));
    }
    if child_shape.len() == start.len() && !child_shape.contains(&1) {
        return child.eval_slice(arena, ctx, start, shape, stride);
    }
    let (c_start, c_shape, c_stride) = slice_for_broadcast_child(child_shape, start, shape, stride);
    let data = child.eval_slice(arena, ctx, &c_start, &c_shape, &c_stride)?;
    broadcast_lattice_array(data, shape)
}

fn eval_bool_validity_broadcast<T: ImageExprValue>(
    child: &CompiledMaskExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    ctx: &mut CompiledEvalContext<T>,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<Option<ArrayD<bool>>, LatticeError> {
    if !child.may_be_partially_invalid(arena) {
        return Ok(None);
    }
    if child.is_shape_polymorphic() {
        return child.eval_validity_slice(arena, ctx, start, shape, stride);
    }
    if child_shape.is_empty() {
        let key = std::ptr::from_ref(child) as usize;
        let valid = match ctx.boolean_scalar_validities.get(&key) {
            Some(&valid) => valid,
            None => {
                let valid = child
                    .eval_validity_slice(arena, ctx, &[], &[], &[])?
                    .is_none_or(|mask| mask[IxDyn(&[])]);
                ctx.boolean_scalar_validities.insert(key, valid);
                valid
            }
        };
        return Ok((!valid).then(|| ArrayD::from_elem(IxDyn(shape), false)));
    }
    if child_shape.len() == start.len() && !child_shape.contains(&1) {
        return child.eval_validity_slice(arena, ctx, start, shape, stride);
    }
    let (c_start, c_shape, c_stride) = slice_for_broadcast_child(child_shape, start, shape, stride);
    let Some(mask) = child.eval_validity_slice(arena, ctx, &c_start, &c_shape, &c_stride)? else {
        return Ok(None);
    };
    broadcast_lattice_array(mask, shape).map(Some)
}

impl<T: ImageExprValue> Lattice<T> for ImageExpression<T> {
    fn shape(&self) -> &[usize] {
        &self.meta.shape
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        ImageExpression::get_at(self, position).map_err(image_error_to_lattice)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        if stride.len() == self.ndim() && stride.iter().all(|&value| value == 1) {
            ImageExpression::get_slice(self, start, shape).map_err(image_error_to_lattice)
        } else {
            ImageExpression::get_slice_with_stride(self, start, shape, stride)
                .map_err(image_error_to_lattice)
        }
    }

    fn get(&self) -> Result<ArrayD<T>, LatticeError> {
        ImageExpression::get(self).map_err(image_error_to_lattice)
    }
}

impl<T: ImageExprValue> ImageInterface<T> for ImageExpression<T> {
    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }

    fn coordinates(&self) -> &CoordinateSystem {
        &self.meta.coords
    }

    fn units(&self) -> &str {
        &self.meta.units
    }

    fn misc_info(&self) -> RecordValue {
        self.meta.misc_info.clone()
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        Ok(self.meta.image_info.clone())
    }

    fn name(&self) -> Option<&Path> {
        self.meta.name.as_deref()
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        Ok(self.eval_full_mask()?.map(|arc| (*arc).clone()))
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        validate_slice_request(self.shape(), start, shape, stride)?;
        check_cancellation(self.cancellation.as_ref())?;
        if !self.node.may_have_mask(&self.arena) {
            return Ok(None);
        }
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        self.node
            .eval_mask_slice(&self.arena, &mut ctx, start, shape, stride)
            .map_err(Into::into)
    }
}

impl<T: ImageExprValue> Lattice<bool> for MaskExpression<T> {
    fn shape(&self) -> &[usize] {
        &self.shape
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<bool, LatticeError> {
        MaskExpression::get_at(self, position).map_err(image_error_to_lattice)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, LatticeError> {
        if stride.len() == self.ndim() && stride.iter().all(|&value| value == 1) {
            MaskExpression::get_slice(self, start, shape).map_err(image_error_to_lattice)
        } else {
            validate_slice_request(&self.shape, start, shape, stride)?;
            let mut ctx =
                CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
            ctx.check()?;
            self.node
                .eval_slice(&self.arena, &mut ctx, start, shape, stride)
        }
    }

    fn get(&self) -> Result<ArrayD<bool>, LatticeError> {
        MaskExpression::get(self).map_err(image_error_to_lattice)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod w11_mod_tests {
    use casa_core::{Complex32, Complex64};

    use super::*;

    fn temp_img<T: ImageExprValue>(
        shape: &[usize],
        values: Vec<T>,
        mask: Option<Vec<bool>>,
    ) -> TempImage<T> {
        let mut img = TempImage::<T>::new(
            shape.to_vec(),
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        img.put_slice(
            &ArrayD::from_shape_vec(IxDyn(shape), values).unwrap(),
            &vec![0; shape.len()],
        )
        .unwrap();
        if let Some(m) = mask {
            img.set_anonymous_mask(ArrayD::from_shape_vec(IxDyn(shape), m).unwrap())
                .unwrap();
        }
        img
    }

    #[test]
    fn complex_and_nan_and_0d_variance_stddev_avdev_match_casa() {
        let c1 = temp_img(
            &[2],
            vec![Complex32::new(1.0, 0.0), Complex32::new(-1.0, 0.0)],
            None,
        );
        let var1 = ImageExprBuilder::from_image(&c1)
            .unwrap()
            .variance_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        let std1 = ImageExprBuilder::from_image(&c1)
            .unwrap()
            .stddev_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        let avd1 = ImageExprBuilder::from_image(&c1)
            .unwrap()
            .avdev_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        assert!((var1 - Complex32::new(2.0, 0.0)).norm() < 1e-6);
        assert!((std1 - Complex32::new(2.0f32.sqrt(), 0.0)).norm() < 1e-6);
        assert!((avd1 - Complex32::new(1.0, 0.0)).norm() < 1e-6);

        let c2 = temp_img(
            &[3],
            vec![
                Complex64::new(1.0, 2.0),
                Complex64::new(3.0, 6.0),
                Complex64::new(100.0, 100.0),
            ],
            Some(vec![true, true, false]),
        );
        let var2 = ImageExprBuilder::from_image(&c2)
            .unwrap()
            .variance_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        let std2 = ImageExprBuilder::from_image(&c2)
            .unwrap()
            .stddev_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        let avd2 = ImageExprBuilder::from_image(&c2)
            .unwrap()
            .avdev_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        assert!((var2 - Complex64::new(-6.0, 8.0)).norm() < 1e-12);
        assert!((std2 - Complex64::new(2.0f64.sqrt(), 2.0 * 2.0f64.sqrt())).norm() < 1e-12);
        assert!((avd2 - Complex64::new(5.0f64.sqrt(), 0.0)).norm() < 1e-12);

        let c3 = temp_img(
            &[3],
            vec![
                Complex64::new(1.0, 0.0),
                Complex64::new(0.0, 1.0),
                Complex64::new(-1.0, 0.0),
            ],
            None,
        );
        let var3 = ImageExprBuilder::from_image(&c3)
            .unwrap()
            .variance_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        let avd3 = ImageExprBuilder::from_image(&c3)
            .unwrap()
            .avdev_reduce()
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        assert!((var3 - Complex64::new(2.0 / 3.0, 0.0)).norm() < 1e-12);
        let expected_avd3 = (2.0 * (10.0f64 / 9.0).sqrt() + 2.0 / 3.0) / 3.0;
        assert!((avd3 - Complex64::new(expected_avd3, 0.0)).norm() < 1e-12);

        let nan1 = temp_img(&[1], vec![f32::NAN], None);
        for op in [
            ReductionOp::Variance,
            ReductionOp::Stddev,
            ReductionOp::Avdev,
        ] {
            let v = ImageExprBuilder::from_image(&nan1)
                .unwrap()
                .make_reduction(op)
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap();
            assert!(v.is_nan(), "{op:?} on [NaN] was {v}");
            let v0 = ImageExprBuilder::scalar(f32::NAN)
                .make_reduction(op)
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap();
            assert!(v0.is_nan(), "{op:?} on 0-D NaN was {v0}");
        }

        let all_masked = temp_img(&[2], vec![5.0f32, 6.0], Some(vec![false, false]));
        for op in [
            ReductionOp::Variance,
            ReductionOp::Stddev,
            ReductionOp::Avdev,
        ] {
            let empty = ImageExprBuilder::from_image(&all_masked)
                .unwrap()
                .make_reduction_with_empty_value(op, Some(-1.0))
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap();
            assert_eq!(empty, -1.0, "{op:?} empty_value");
        }
        let nested_0d = ImageExprBuilder::from_image(&all_masked)
            .unwrap()
            .mean_reduce()
            .make_reduction_with_empty_value(ReductionOp::Mean, Some(-2.0))
            .compile()
            .unwrap()
            .get_at(&[])
            .unwrap();
        assert_eq!(nested_0d, -2.0);
    }

    #[test]
    fn lattice_stride_rank_cancellation_and_zero_extent_slices_behave_consistently() {
        let img = temp_img(&[2, 2], vec![1.0f32, 2.0, 3.0, 4.0], None);
        let mut expr = ImageExprBuilder::from_image(&img)
            .unwrap()
            .compile()
            .unwrap();
        let mut mask = ImageExprBuilder::from_image(&img)
            .unwrap()
            .gt_scalar(1.0)
            .compile()
            .unwrap();

        assert!(
            <ImageExpression<f32> as Lattice<f32>>::get_slice(&expr, &[0, 0], &[2, 2], &[])
                .is_err()
        );
        assert!(
            <ImageExpression<f32> as Lattice<f32>>::get_slice(&expr, &[0, 0], &[2, 2], &[1])
                .is_err()
        );
        assert!(
            <MaskExpression<f32> as Lattice<bool>>::get_slice(&mask, &[0, 0], &[2, 2], &[])
                .is_err()
        );
        assert!(
            <MaskExpression<f32> as Lattice<bool>>::get_slice(&mask, &[0, 0], &[2, 2], &[1])
                .is_err()
        );

        let token = Cancellation::new();
        token.cancel();
        expr.set_cancellation(Some(token.clone()));
        mask.set_cancellation(Some(token));
        assert!(matches!(
            <ImageExpression<f32> as Lattice<f32>>::get(&expr),
            Err(LatticeError::Interrupted)
        ));
        assert!(matches!(
            <ImageExpression<f32> as Lattice<f32>>::get_at(&expr, &[0, 0]),
            Err(LatticeError::Interrupted)
        ));
        assert!(matches!(
            <ImageExpression<f32> as Lattice<f32>>::get_slice(&expr, &[0, 0], &[2, 2], &[1, 1]),
            Err(LatticeError::Interrupted)
        ));
        assert!(matches!(
            ImageInterface::get_mask_slice(&expr, &[0, 0], &[2, 2], &[1, 1]),
            Err(ImageError::Interrupted)
        ));
        assert!(matches!(
            expr.get_mask_slice(&[0, 0], &[2, 2]),
            Err(ImageError::Interrupted)
        ));
        assert!(matches!(
            expr.eval_full_mask(),
            Err(ImageError::Interrupted)
        ));
        assert!(matches!(
            <MaskExpression<f32> as Lattice<bool>>::get_slice(&mask, &[0, 0], &[1, 1], &[2, 1]),
            Err(LatticeError::Interrupted)
        ));

        let dir = tempfile::tempdir().unwrap();
        let cancelled_out = dir.path().join("cancelled.image");
        assert!(matches!(
            expr.save_as(&cancelled_out),
            Err(ImageError::Interrupted)
        ));
        assert!(!cancelled_out.exists());

        // 0-D scalar visit_pixel_sections and MaskExpression::get_in_sections succeed.
        let scalar_expr = ImageExprBuilder::from_image(&img)
            .unwrap()
            .sum_reduce()
            .compile()
            .unwrap();
        let mut visited = Vec::new();
        scalar_expr
            .visit_pixel_sections(|pos, chunk| {
                visited.push((pos.to_vec(), chunk[IxDyn(&[])]));
                Ok(())
            })
            .unwrap();
        assert_eq!(visited, vec![(vec![], 10.0)]);

        let scalar_mask = ImageExprBuilder::from_image(&img)
            .unwrap()
            .gt_scalar(0.0)
            .all_reduce()
            .compile()
            .unwrap();
        assert!(scalar_mask.get_in_sections().unwrap()[IxDyn(&[])]);

        // 2D zero-extent snapshot visits 0 chunks and reduces cleanly.
        let empty_2d = MemorySnapshotImage {
            data: Arc::new(ArrayD::from_shape_vec(IxDyn(&[0, 4]), Vec::<f32>::new()).unwrap()),
            mask: None,
            coordinates: CoordinateSystem::new(),
            units: String::new(),
            image_info: ImageInfo::default(),
            misc_info: RecordValue::default(),
            legacy_coords: None,
        };
        let empty_expr = ImageExprBuilder::from_image(&empty_2d)
            .unwrap()
            .compile()
            .unwrap();
        let mut count = 0usize;
        empty_expr
            .visit_pixel_sections(|_, _| {
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(
            ImageExprBuilder::from_image(&empty_2d)
                .unwrap()
                .sum_reduce()
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap(),
            0.0
        );

        // PagedImage zero-extent strided slice succeeds (matching Snapshot behavior).
        let paged_path = dir.path().join("paged_zero.image");
        let mut paged =
            PagedImage::<f32>::create(vec![4, 2], CoordinateSystem::new(), &paged_path).unwrap();
        paged
            .put_slice(&ArrayD::from_elem(IxDyn(&[4, 2]), 7.0), &[0, 0])
            .unwrap();
        paged.save().unwrap();
        let paged_expr = ImageExprBuilder::from_image(&paged)
            .unwrap()
            .compile()
            .unwrap();
        assert_eq!(
            paged_expr
                .get_slice_with_stride(&[4, 1], &[0, 1], &[1, 1])
                .unwrap()
                .shape(),
            &[0, 1]
        );
    }

    #[test]
    fn save_as_rejects_aliased_paged_source_and_expands_cursor_in_o_ndim() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("src.image");
        let mut paged = PagedImage::<f32>::create_with_tile_shape(
            vec![4, 4],
            vec![2, 2],
            CoordinateSystem::new(),
            &src_path,
        )
        .unwrap();
        let orig =
            ArrayD::from_shape_vec(IxDyn(&[4, 4]), (0..16).map(|v| v as f32).collect()).unwrap();
        paged.put_slice(&orig, &[0, 0]).unwrap();
        paged.save().unwrap();

        let expr = ImageExprBuilder::from_image(&paged)
            .unwrap()
            .add_scalar(1.0)
            .compile()
            .unwrap();
        assert!(matches!(
            expr.save_as(&src_path),
            Err(ImageError::InvalidMetadata(_))
        ));
        assert!(matches!(
            expr.save_as(dir.path().join(".").join("src.image")),
            Err(ImageError::InvalidMetadata(_))
        ));
        assert_eq!(
            PagedImage::<f32>::open(&src_path).unwrap().get().unwrap(),
            orig
        );

        // StreamingMaskState backfills early all-valid chunks and handles post-open all-valid chunks.
        let mut masked_src = PagedImage::<f32>::create_with_tile_shape(
            vec![8, 8],
            vec![2, 2],
            CoordinateSystem::new(),
            dir.path().join("stream_src.image"),
        )
        .unwrap();
        masked_src
            .put_slice(&ArrayD::from_elem(IxDyn(&[8, 8]), 5.0), &[0, 0])
            .unwrap();
        let mut mask = ArrayD::from_elem(IxDyn(&[8, 8]), true);
        mask[[4, 4]] = false;
        masked_src.put_mask("mask0", &mask).unwrap();
        masked_src.set_default_mask("mask0").unwrap();
        masked_src.save().unwrap();
        let mut stream_expr = ImageExprBuilder::from_image(&masked_src)
            .unwrap()
            .add_scalar(2.0)
            .compile()
            .unwrap();
        stream_expr.set_execution_policy(ExecutionPolicy::Serial);
        stream_expr.set_execution_resources(ExecutionResources {
            worker_limit: 16,
            ..Default::default()
        });
        let (saved, valid_pixels) = stream_expr
            .save_as_with_full_metadata(
                dir.path().join("stream_out.image"),
                &CoordinateSystem::new(),
                "Jy",
                &ImageInfo::default(),
                &RecordValue::default(),
                None,
            )
            .unwrap();
        assert_eq!(valid_pixels, 63);
        assert_eq!(saved.default_mask().unwrap().as_ref(), Some(&mask));

        // O(ndim) expand_tile_aligned_cursor_shape and rank validation.
        assert_eq!(
            expand_tile_aligned_cursor_shape(&[1_000_000_000], &[1], 1_000_000_000).unwrap(),
            vec![1_000_000_000]
        );
        assert_eq!(
            expand_tile_aligned_cursor_shape(&[50], &[16], 40).unwrap(),
            vec![32]
        );
        assert_eq!(
            expand_tile_aligned_cursor_shape(&[50], &[16], 50).unwrap(),
            vec![50]
        );
        assert!(matches!(
            expand_tile_aligned_cursor_shape(&[4, 4], &[2], 16),
            Err(ImageError::InvalidMetadata(_))
        ));
    }
}
