// SPDX-License-Identifier: LGPL-3.0-or-later

mod fft;

use std::collections::HashMap;
use std::path::Path;

use casa_core::{ArrayD, RecordValue};
use casa_lattices::{TraversalCursor, TraversalCursorIter, TraversalSpec};
use ndarray::{Dimension, IxDyn, ShapeBuilder, Slice, Zip};
use rayon::prelude::*;

use crate::convolve2d::GaussianSamples;
use casa_images::bounded_read_cursor;
use casa_images::{ImageError, ImageInterface, ImagePixel, MutableImageInterface};

use super::super::axes::StridedSection;
use super::super::lel_mask::PreparedMask;
use super::read_window::PixelSections;
use super::{SubimageOptions, SubimagePlan, SubimageRegion};
use fft::{Plane2dScratch, Prepared2dKernel};

/// The real pixel precisions supported by general image convolution.
pub trait ConvolutionPixel: ImagePixel + Copy + Send + Sync + Into<f64> {
    /// Round a sample to the image's storage precision.
    fn from_f64(value: f64) -> Self;
}

impl ConvolutionPixel for f32 {
    fn from_f64(value: f64) -> Self {
        value as Self
    }
}

impl ConvolutionPixel for f64 {
    fn from_f64(value: f64) -> Self {
        value
    }
}

/// A real-valued kernel array or a native image whose raw pixels are used.
pub enum ConvolutionKernel<'a, T: ConvolutionPixel> {
    /// A caller-supplied n-dimensional pixel array.
    Array(&'a ArrayD<T>),
    /// A named kernel image. Its pixel mask and coordinate grid are ignored.
    Image(&'a dyn ImageInterface<T>),
}

impl<T: ConvolutionPixel> ConvolutionKernel<'_, T> {
    fn shape(&self) -> &[usize] {
        match self {
            Self::Array(array) => array.shape(),
            Self::Image(image) => image.shape(),
        }
    }

    fn read(&self, start: &[usize], shape: &[usize]) -> Result<ArrayD<T>, ImageError> {
        match self {
            Self::Image(image) => Ok(image.get_slice(start, shape, &vec![1; shape.len()])?),
            Self::Array(array) => Ok(array
                .slice_each_axis(|axis| slice(start[axis.axis.index()], shape[axis.axis.index()]))
                .to_owned()),
        }
    }
}

enum KernelInput<'a, T: ConvolutionPixel> {
    External(ConvolutionKernel<'a, T>),
    Gaussian {
        samples: GaussianSamples,
        axes: [usize; 2],
        shape: Vec<usize>,
    },
}

impl<T: ConvolutionPixel> KernelInput<'_, T> {
    fn shape(&self) -> &[usize] {
        match self {
            Self::External(kernel) => kernel.shape(),
            Self::Gaussian { shape, .. } => shape,
        }
    }

    fn read(&self, start: &[usize], shape: &[usize]) -> Result<ArrayD<T>, ImageError> {
        match self {
            Self::External(kernel) => kernel.read(start, shape),
            Self::Gaussian {
                samples,
                axes: [x, y],
                ..
            } => Ok(ArrayD::from_shape_fn(IxDyn(shape), |index| {
                T::from_f64(samples.sample(start[*x] + index[*x], start[*y] + index[*y]))
            })),
        }
    }

    fn sum(&self) -> Result<f64, ImageError> {
        let shape = self.shape();
        let mut sum = 0.0;
        for tile in tiles(shape, bounded_read_cursor(shape.to_vec())?) {
            let tile = tile?;
            for &value in &self.read(&tile.position, &tile.shape)? {
                sum += value.into();
            }
        }
        Ok(sum)
    }
}

/// A same-shape, zero-extended linear convolution of a selected image.
pub struct ImageConvolution {
    /// Shape, coordinates and stored metadata of the convolved selection.
    pub section: SubimagePlan,
}

impl ImageConvolution {
    /// Resolve the section in the original image and discard the restoring beam.
    ///
    /// # Errors
    /// The selected region or its coordinates cannot be interpreted.
    pub fn new<T: ConvolutionPixel>(
        image: &dyn ImageInterface<T>,
        record: RecordValue,
        region: Option<SubimageRegion<'_>>,
    ) -> Result<Self, ImageError> {
        let mut section = SubimagePlan::new(
            image,
            Some(record),
            SubimageOptions {
                region,
                dropdeg: false,
                keepaxes: &[],
            },
        )?;
        section.image_info.beam_set = Default::default();
        Ok(Self { section })
    }

    /// Convolve the selected pixels using an optional expression mask.
    ///
    /// # Errors
    /// The kernel or mask cannot be applied to the selected image, or input or
    /// output storage fails.
    pub fn copy_to<T: ConvolutionPixel>(
        &self,
        image: &dyn ImageInterface<T>,
        kernel: ConvolutionKernel<'_, T>,
        options: ConvolutionOptions<'_>,
        output: &mut dyn MutableImageInterface<T>,
    ) -> Result<(), ImageError> {
        let workspace = KernelPlan::new(
            KernelInput::External(kernel),
            &self.section.shape,
            options.scale,
            false,
        )?;
        let active = workspace.active(self.section.shape.len());
        self.copy_groups(
            image,
            options,
            ConvolutionGroups {
                active: &active,
                plane_axes: &[],
                workspace: KernelWorkspaces::Shared(&workspace),
            },
            output,
        )
    }

    pub(super) fn copy_groups<T: ConvolutionPixel>(
        &self,
        image: &dyn ImageInterface<T>,
        options: ConvolutionOptions<'_>,
        groups: ConvolutionGroups<'_, T>,
        output: &mut dyn MutableImageInterface<T>,
    ) -> Result<(), ImageError> {
        let shape = &self.section.shape;
        let active = groups.active;
        let has_active = active.contains(&true);
        let selection = &self.section.selection;
        let unit = vec![1; shape.len()];
        let input = StridedSection {
            start: &selection.start,
            shape,
            stride: selection.stride.as_deref().unwrap_or(&unit),
        };
        let reader = PixelSections {
            image,
            selection,
            mask: PreparedMask::new_for_output(
                options.mask,
                image.shape(),
                image.coordinates(),
                options.stretch,
                options.destination,
            )?,
        };
        let active_axes: Vec<usize> = active
            .iter()
            .enumerate()
            .filter_map(|(axis, &flag)| flag.then_some(axis))
            .collect();
        if active_axes.len() == 2
            && self.copy_groups_2d(
                image,
                &reader,
                &input,
                [active_axes[0], active_axes[1]],
                &groups,
                output,
            )?
        {
            return Ok(());
        }
        self.section.copy_metadata(image, output)?;
        let mut cursor = convolution_cursor(input.dense_shape(shape), active)?
            .iter()
            .zip(input.stride)
            .map(|(&extent, &stride)| extent.div_ceil(stride).max(1))
            .collect::<Vec<_>>();
        for &axis in groups.plane_axes {
            cursor[axis] = 1;
        }
        let group_shape = shape
            .iter()
            .zip(active)
            .map(|(&length, &active)| if active { 1 } else { length })
            .collect::<Vec<_>>();
        let mut have_mask = false;
        for group in tiles(&group_shape, cursor.clone()) {
            let group = group?;
            let selected;
            let workspace = match groups.workspace {
                KernelWorkspaces::Shared(workspace) => Some(workspace),
                KernelWorkspaces::PerPlane(function) => {
                    selected = function(&group.position)?;
                    selected.as_ref()
                }
            };
            let invalid_kernel = workspace.is_some_and(|workspace| workspace.nonfinite);
            let inner_shape = shape
                .iter()
                .zip(&group.shape)
                .zip(active)
                .map(|((&length, &width), &active)| if active { length } else { width })
                .collect::<Vec<_>>();
            let mut invalid_lanes = ArrayD::from_elem(IxDyn(&group.shape), false);
            for tile in tiles(&inner_shape, cursor.clone()) {
                let tile = offset_tile(tile?, &group.position);
                let (pixels, validity) = reader.read(
                    &input.source_start(&tile.position),
                    &tile.shape,
                    input.stride,
                )?;
                if workspace.is_some() && has_active && !invalid_kernel {
                    for (mut index, &sample) in pixels.indexed_iter() {
                        if !sample.into().is_finite()
                            && validity.as_ref().is_none_or(|mask| mask[&index])
                        {
                            for (pixel, &is_active) in index.slice_mut().iter_mut().zip(active) {
                                if is_active {
                                    *pixel = 0;
                                }
                            }
                            invalid_lanes[index] = true;
                        }
                    }
                }
                if let Some(mask) = validity.filter(|mask| mask.iter().any(|&valid| !valid)) {
                    if !have_mask {
                        output.create_filled_mask("mask0", true)?;
                        output.set_default_mask("mask0")?;
                        have_mask = true;
                    }
                    output.put_mask_slice("mask0", &mask, &tile.position)?;
                }

                let Some(workspace) = workspace else {
                    output.put_slice(&pixels, &tile.position)?;
                    continue;
                };
                drop(pixels);
                let initial = if invalid_kernel { f64::NAN } else { 0. };
                let mut result = ArrayD::from_elem(IxDyn(&tile.shape), initial);
                if !invalid_kernel {
                    workspace.convolve_tile(
                        &reader,
                        &input,
                        Window::from(&tile),
                        has_active,
                        &mut result,
                    )?;
                }
                output.put_slice(&result.mapv(T::from_f64), &tile.position)?;
            }
            if invalid_lanes.iter().any(|&invalid| invalid) {
                // A transform mixes a nonfinite *valid* sample through its
                // active axes, including the parts worked in other tiles.
                for tile in tiles(&inner_shape, cursor.clone()) {
                    let tile = offset_tile(tile?, &group.position);
                    let mut pixels = output.get_slice(&tile.position, &tile.shape, &unit)?;
                    let invalid = invalid_lanes
                        .broadcast(IxDyn(&tile.shape))
                        .expect("batch axes match");
                    Zip::from(&mut pixels)
                        .and(invalid)
                        .for_each(|value, &invalid| {
                            if invalid {
                                *value = T::from_f64(f64::NAN);
                            }
                        });
                    output.put_slice(&pixels, &tile.position)?;
                }
            }
        }
        Ok(())
    }

    fn copy_groups_2d<T: ConvolutionPixel>(
        &self,
        image: &dyn ImageInterface<T>,
        reader: &PixelSections<'_, T>,
        input: &StridedSection<'_>,
        axes: [usize; 2],
        groups: &ConvolutionGroups<'_, T>,
        output: &mut dyn MutableImageInterface<T>,
    ) -> Result<bool, ImageError> {
        let shape = &self.section.shape;
        let [ax0, ax1] = axes;
        let Some(kernels) = resolve_2d_kernels(shape, axes, groups)? else {
            return Ok(false);
        };

        self.section.copy_metadata(image, output)?;
        let other_axes: Vec<usize> = (0..shape.len())
            .filter(|&axis| axis != ax0 && axis != ax1)
            .collect();
        let batch_cursor = batch_2d_cursor(shape, axes, &other_axes);
        let mut have_mask = false;
        for batch in tiles(shape, batch_cursor) {
            let batch = batch?;
            let (pixels, validity) = reader.read(
                &input.source_start(&batch.position),
                &batch.shape,
                input.stride,
            )?;
            if let Some(mask) = validity
                .as_ref()
                .filter(|mask| mask.iter().any(|&valid| !valid))
            {
                if !have_mask {
                    output.create_filled_mask("mask0", true)?;
                    output.set_default_mask("mask0")?;
                    have_mask = true;
                }
                output.put_mask_slice("mask0", mask, &batch.position)?;
            }
            let out_batch = convolve_2d_batch(
                shape.len(),
                axes,
                &other_axes,
                groups.plane_axes,
                &batch,
                &pixels,
                validity.as_ref(),
                &kernels,
            )?;
            output.put_slice(&out_batch, &batch.position)?;
        }
        Ok(true)
    }
}

enum ResolvedKernels2d {
    Shared(PlaneKernel2d),
    PerPlane(HashMap<Vec<usize>, PlaneKernel2d>),
}

fn resolve_2d_kernels<T: ConvolutionPixel>(
    shape: &[usize],
    [ax0, ax1]: [usize; 2],
    groups: &ConvolutionGroups<'_, T>,
) -> Result<Option<ResolvedKernels2d>, ImageError> {
    let plane = [shape[ax0], shape[ax1]];
    match groups.workspace {
        KernelWorkspaces::Shared(plan) => Ok(plan
            .prepare_2d(ax0, ax1, plane)?
            .map(ResolvedKernels2d::Shared)),
        KernelWorkspaces::PerPlane(function) => {
            let mut per_plane_cache: HashMap<Vec<usize>, PlaneKernel2d> = HashMap::new();
            let mut plane_shape = vec![1; shape.len()];
            for &axis in groups.plane_axes {
                plane_shape[axis] = shape[axis];
            }
            for plane_pos in tiles(&plane_shape, vec![1; shape.len()]) {
                let pos = plane_pos?.position;
                let key: Vec<usize> = groups.plane_axes.iter().map(|&a| pos[a]).collect();
                if let std::collections::hash_map::Entry::Vacant(slot) = per_plane_cache.entry(key)
                {
                    let resolved = match function(&pos)? {
                        None => PlaneKernel2d::Passthrough,
                        Some(plan) => {
                            let Some(prepared) = plan.prepare_2d(ax0, ax1, plane)? else {
                                return Ok(None);
                            };
                            prepared
                        }
                    };
                    slot.insert(resolved);
                }
            }
            Ok(Some(ResolvedKernels2d::PerPlane(per_plane_cache)))
        }
    }
}

fn batch_2d_cursor(shape: &[usize], [ax0, ax1]: [usize; 2], other_axes: &[usize]) -> Vec<usize> {
    const MAX_BATCH_ELEMS: usize = 8 * 1024 * 1024;
    let plane_elems = shape[ax0].saturating_mul(shape[ax1]).max(1);
    let mut budget = (MAX_BATCH_ELEMS / plane_elems).max(1);
    let mut cursor = vec![1; shape.len()];
    cursor[ax0] = shape[ax0];
    cursor[ax1] = shape[ax1];
    for &axis in other_axes {
        let width = budget.min(shape[axis]).max(1);
        cursor[axis] = width;
        budget = (budget / width).max(1);
    }
    cursor
}

#[allow(clippy::too_many_arguments)]
fn convolve_2d_batch<T: ConvolutionPixel>(
    ndim: usize,
    [ax0, ax1]: [usize; 2],
    other_axes: &[usize],
    plane_axes: &[usize],
    batch: &TraversalCursor,
    pixels: &ArrayD<T>,
    validity: Option<&ArrayD<bool>>,
    kernels: &ResolvedKernels2d,
) -> Result<ArrayD<T>, ImageError> {
    let [nx, ny] = [batch.shape[ax0], batch.shape[ax1]];
    let plane_len = nx * ny;
    let n_planes: usize = other_axes.iter().map(|&axis| batch.shape[axis]).product();
    let plane_kernels: Vec<&PlaneKernel2d> = match kernels {
        ResolvedKernels2d::Shared(shared) => vec![shared; n_planes],
        ResolvedKernels2d::PerPlane(per_plane_cache) => {
            let mut key = vec![0; plane_axes.len()];
            (0..n_planes)
                .map(|p| {
                    let coords = plane_coords_in_batch(other_axes, &batch.shape, p);
                    for (slot, &axis) in key.iter_mut().zip(plane_axes) {
                        let local = other_axes
                            .iter()
                            .position(|&a| a == axis)
                            .map_or(0, |idx| coords[idx]);
                        *slot = batch.position[axis] + local;
                    }
                    &per_plane_cache[&key]
                })
                .collect()
        }
    };

    let mut out_batch = ArrayD::from_elem(IxDyn(&batch.shape).f(), T::from_f64(0.0));
    let contiguous_2d =
        ax0 == 0 && ax1 == 1 && is_f_contiguous(pixels) && validity.is_none_or(is_f_contiguous);
    if contiguous_2d {
        let in_slice = pixels.as_slice_memory_order().expect("f-contiguous pixels");
        let mask_slice = validity.map(|m| m.as_slice_memory_order().expect("f-contiguous mask"));
        let out_slice = out_batch
            .as_slice_memory_order_mut()
            .expect("f-contiguous output");
        out_slice
            .par_chunks_exact_mut(plane_len)
            .enumerate()
            .try_for_each_init(
                || PlaneWorker2d::new(plane_len),
                |worker, (p, dst)| -> Result<(), ImageError> {
                    let src = &in_slice[p * plane_len..(p + 1) * plane_len];
                    let msk = mask_slice.map(|m| &m[p * plane_len..(p + 1) * plane_len]);
                    convolve_single_plane_2d(plane_kernels[p], src, msk, dst, worker)
                },
            )?;
    } else {
        let planes_out: Vec<Vec<T>> = (0..n_planes)
            .into_par_iter()
            .map_init(
                || PlaneWorker2d::new(plane_len),
                |worker, p| -> Result<Vec<T>, ImageError> {
                    let coords = plane_coords_in_batch(other_axes, &batch.shape, p);
                    let mut idx = vec![0usize; ndim];
                    for (slot, &coord) in other_axes.iter().zip(&coords) {
                        idx[*slot] = coord;
                    }
                    let mut src = Vec::with_capacity(plane_len);
                    let mut msk = validity.map(|_| Vec::with_capacity(plane_len));
                    for j in 0..ny {
                        idx[ax1] = j;
                        for i in 0..nx {
                            idx[ax0] = i;
                            src.push(pixels[IxDyn(&idx)]);
                            if let (Some(dst_m), Some(mask_arr)) = (&mut msk, validity) {
                                dst_m.push(mask_arr[IxDyn(&idx)]);
                            }
                        }
                    }
                    let mut dst = vec![T::from_f64(0.0); plane_len];
                    convolve_single_plane_2d(
                        plane_kernels[p],
                        &src,
                        msk.as_deref(),
                        &mut dst,
                        worker,
                    )?;
                    Ok(dst)
                },
            )
            .collect::<Result<Vec<_>, _>>()?;
        let mut idx = vec![0usize; ndim];
        for (p, plane_vals) in planes_out.into_iter().enumerate() {
            let coords = plane_coords_in_batch(other_axes, &batch.shape, p);
            for (slot, &coord) in other_axes.iter().zip(&coords) {
                idx[*slot] = coord;
            }
            for j in 0..ny {
                idx[ax1] = j;
                for i in 0..nx {
                    idx[ax0] = i;
                    out_batch[IxDyn(&idx)] = plane_vals[i + j * nx];
                }
            }
        }
    }
    Ok(out_batch)
}

#[derive(Default)]
struct PlaneWorker2d {
    in_f64: Vec<f64>,
    out_f64: Vec<f64>,
    scratch: Plane2dScratch,
}

impl PlaneWorker2d {
    fn new(plane_len: usize) -> Self {
        Self {
            in_f64: vec![0.0; plane_len],
            out_f64: vec![0.0; plane_len],
            scratch: Plane2dScratch::default(),
        }
    }
}

enum PlaneKernel2d {
    Passthrough,
    Nonfinite,
    Prepared(Prepared2dKernel),
}

fn convolve_single_plane_2d<T: ConvolutionPixel>(
    kernel: &PlaneKernel2d,
    src: &[T],
    mask: Option<&[bool]>,
    dst: &mut [T],
    worker: &mut PlaneWorker2d,
) -> Result<(), ImageError> {
    match kernel {
        PlaneKernel2d::Passthrough => {
            dst.copy_from_slice(src);
            Ok(())
        }
        PlaneKernel2d::Nonfinite => {
            dst.fill(T::from_f64(f64::NAN));
            Ok(())
        }
        PlaneKernel2d::Prepared(prepared) => {
            let mut has_nonfinite = false;
            if let Some(mask) = mask {
                for ((slot, &val), &valid) in worker.in_f64.iter_mut().zip(src).zip(mask) {
                    if valid {
                        let f = val.into();
                        if !f.is_finite() {
                            has_nonfinite = true;
                            break;
                        }
                        *slot = f;
                    } else {
                        *slot = 0.0;
                    }
                }
            } else {
                for (slot, &val) in worker.in_f64.iter_mut().zip(src) {
                    let f = val.into();
                    if !f.is_finite() {
                        has_nonfinite = true;
                        break;
                    }
                    *slot = f;
                }
            }
            if has_nonfinite {
                dst.fill(T::from_f64(f64::NAN));
                return Ok(());
            }
            prepared.convolve_plane(&worker.in_f64, &mut worker.out_f64, &mut worker.scratch)?;
            for (slot, &val) in dst.iter_mut().zip(&worker.out_f64) {
                *slot = T::from_f64(val);
            }
            Ok(())
        }
    }
}

fn is_f_contiguous<U>(arr: &ArrayD<U>) -> bool {
    let mut expected = 1_isize;
    for (&len, &stride) in arr.shape().iter().zip(arr.strides()) {
        if len > 1 && stride != expected {
            return false;
        }
        expected *= len as isize;
    }
    arr.as_slice_memory_order().is_some()
}

fn plane_coords_in_batch(
    other_axes: &[usize],
    batch_shape: &[usize],
    mut linear: usize,
) -> Vec<usize> {
    let mut coords = Vec::with_capacity(other_axes.len());
    for &axis in other_axes {
        let len = batch_shape[axis];
        coords.push(linear % len);
        linear /= len;
    }
    coords
}

pub(super) struct ConvolutionGroups<'a, T: ConvolutionPixel> {
    pub(super) active: &'a [bool],
    pub(super) plane_axes: &'a [usize],
    pub(super) workspace: KernelWorkspaces<'a, T>,
}

type PlaneKernel<'a, T> =
    dyn Fn(&[usize]) -> Result<Option<KernelPlan<'static, T>>, ImageError> + 'a;

pub(super) enum KernelWorkspaces<'a, T: ConvolutionPixel> {
    Shared(&'a KernelPlan<'a, T>),
    PerPlane(&'a PlaneKernel<'a, T>),
}

pub(super) struct KernelPlan<'a, T: ConvolutionPixel> {
    kernel: KernelInput<'a, T>,
    scaling: Scaling,
    center: Vec<usize>,
    first: Vec<usize>,
    support: Vec<usize>,
    cursor: Vec<usize>,
    nonfinite: bool,
}

struct KernelPatch {
    weights: ArrayD<f64>,
    offsets: Vec<isize>,
}

impl<'a, T: ConvolutionPixel> KernelPlan<'a, T> {
    fn new(
        kernel: KernelInput<'a, T>,
        shape: &[usize],
        scale: f64,
        explicit_scale: bool,
    ) -> Result<Self, ImageError> {
        let rank = kernel.shape().len();
        if rank == 0 || kernel.shape().contains(&0) {
            return Err(ImageError::CasaSelection(
                "Kernel array cannot be empty".into(),
            ));
        }
        if rank > shape.len() {
            return Err(ImageError::CasaSelection(
                "Kernel lattice has more axes than the image!".into(),
            ));
        }
        let divisor = (!explicit_scale && scale <= 0.0)
            .then(|| kernel.sum())
            .transpose()?;
        let scaling = divisor.map_or(Scaling::Multiply(scale), Scaling::Divide);
        let mut center = kernel
            .shape()
            .iter()
            .map(|&width| width / 2)
            .collect::<Vec<_>>();
        center.resize(shape.len(), 0);
        let reach = &shape[..kernel.shape().len()];
        let first = center
            .iter()
            .zip(reach)
            .map(|(&mid, &len)| mid.saturating_sub(len - 1))
            .collect::<Vec<_>>();
        let support = kernel
            .shape()
            .iter()
            .zip(&center)
            .zip(&first)
            .zip(reach)
            .map(|(((&width, &mid), &low), &len)| width.min(mid.saturating_add(len)) - low)
            .collect::<Vec<_>>();
        let cursor = fft::limit_kernel_cursor(bounded_read_cursor(support.clone())?);
        let mut plan = Self {
            kernel,
            scaling,
            center,
            first,
            support,
            cursor,
            nonfinite: false,
        };
        plan.nonfinite = plan.support.iter().any(|&width| width > 1) && plan.has_nonfinite()?;
        Ok(plan)
    }

    pub(super) fn gaussian(
        samples: GaussianSamples,
        axes: [usize; 2],
        image_shape: &[usize],
        scale: f64,
    ) -> Result<KernelPlan<'static, T>, ImageError> {
        let mut shape = vec![1; image_shape.len()];
        for axis in axes {
            shape[axis] = samples.side;
        }
        KernelPlan::new(
            KernelInput::Gaussian {
                samples,
                axes,
                shape,
            },
            image_shape,
            scale,
            true,
        )
    }

    fn active(&self, rank: usize) -> Vec<bool> {
        (0..rank)
            .map(|axis| self.support.get(axis).is_some_and(|&width| width > 1))
            .collect()
    }

    fn prepare_2d(
        &self,
        ax0: usize,
        ax1: usize,
        plane: [usize; 2],
    ) -> Result<Option<PlaneKernel2d>, ImageError> {
        if self.nonfinite {
            return Ok(Some(PlaneKernel2d::Nonfinite));
        }
        let kx = self.support[ax0];
        let ky = self.support[ax1];
        if kx
            .checked_mul(ky)
            .is_none_or(|elems| elems > fft::MAX_PLANE_FFT_ELEMENTS)
        {
            return Ok(None);
        }
        let krank = self.kernel.shape().len();
        let mut start = vec![0; krank];
        start[ax0] = self.first[ax0];
        start[ax1] = self.first[ax1];
        let mut patch_shape = vec![1; krank];
        patch_shape[ax0] = kx;
        patch_shape[ax1] = ky;
        let raw = self.kernel.read(&start, &patch_shape)?;
        let mut idx = vec![0; krank];
        let mut weights = Vec::with_capacity(kx * ky);
        for j in 0..ky {
            idx[ax1] = j;
            for i in 0..kx {
                idx[ax0] = i;
                weights.push(self.scaling.apply::<T>(raw[IxDyn(&idx)].into()));
            }
        }
        let ox = self.center[ax0] - self.first[ax0];
        let oy = self.center[ax1] - self.first[ax1];
        Ok(Prepared2dKernel::new(plane, [kx, ky], [ox, oy], weights)?.map(PlaneKernel2d::Prepared))
    }

    fn patches(&self) -> impl Iterator<Item = Result<KernelPatch, ImageError>> + '_ {
        tiles(&self.support, self.cursor.clone()).map(|patch| {
            let patch = patch?;
            let start = patch
                .position
                .iter()
                .zip(&self.first)
                .map(|(&i, &lo)| i + lo)
                .collect::<Vec<_>>();
            let weights = self
                .kernel
                .read(&start, &patch.shape)?
                .mapv(|weight| self.scaling.apply::<T>(weight.into()));
            let offsets = self
                .center
                .iter()
                .enumerate()
                .map(|(axis, &mid)| {
                    start.get(axis).copied().unwrap_or_default() as isize - mid as isize
                })
                .collect();
            Ok(KernelPatch { weights, offsets })
        })
    }

    fn has_nonfinite(&self) -> Result<bool, ImageError> {
        for patch in self.patches() {
            if patch?.weights.iter().any(|weight| !weight.is_finite()) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn convolve_tile(
        &self,
        reader: &PixelSections<'_, T>,
        input: &StridedSection<'_>,
        output_region: Window<'_>,
        exclude_nonfinite: bool,
        result: &mut ArrayD<f64>,
    ) -> Result<(), ImageError> {
        for patch in self.patches() {
            let KernelPatch {
                weights,
                offsets: delta,
            } = patch?;
            let Some((origin, size)) = output_region.halo(input.shape, &delta, weights.shape())
            else {
                continue;
            };
            let halo_section = StridedSection {
                start: &input.source_start(&origin),
                shape: &size,
                stride: input.stride,
            };
            let active = (0..input.shape.len())
                .map(|axis| weights.shape().get(axis).is_some_and(|&width| width > 1))
                .collect::<Vec<_>>();
            let halo_cursor = fft::limit_source_cursor(
                convolution_cursor(halo_section.dense_shape(&size), &active)?,
                input.stride,
                weights.shape(),
            );
            for piece in halo_section.cursors(halo_cursor) {
                let piece = piece?;
                let (data, mask) = reader.read(
                    &halo_section.source_start(&piece.position),
                    &piece.shape,
                    input.stride,
                )?;
                let mut data = data.mapv(|value| {
                    let value = value.into();
                    if exclude_nonfinite && !value.is_finite() {
                        0.
                    } else {
                        value
                    }
                });
                if let Some(mask) = mask {
                    Zip::from(&mut data).and(&mask).for_each(|value, &valid| {
                        if !valid {
                            *value = 0.;
                        }
                    });
                }
                let data_start = piece
                    .position
                    .iter()
                    .zip(&origin)
                    .map(|(&i, &lo)| i + lo)
                    .collect::<Vec<_>>();
                let data_region = Window {
                    start: &data_start,
                    shape: &piece.shape,
                };
                if let Some(convolved) = fft::convolve_block(&data, &weights)? {
                    let block = Window {
                        start: &data_start,
                        shape: convolved.shape(),
                    };
                    accumulate(
                        result,
                        output_region,
                        &convolved,
                        block,
                        delta.iter().copied(),
                        1.,
                    );
                } else {
                    for (index, &weight) in weights.indexed_iter() {
                        let offsets = delta.iter().enumerate().map(|(axis, &lo)| {
                            lo + index.slice().get(axis).copied().unwrap_or_default() as isize
                        });
                        accumulate(result, output_region, &data, data_region, offsets, weight);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Scaling, optional mask and final native destination for a convolution.
pub struct ConvolutionOptions<'a> {
    /// A positive multiplier, or a nonpositive value for unit-sum scaling.
    pub scale: f64,
    /// The optional expression defining valid image pixels.
    pub mask: Option<&'a str>,
    /// Permit degenerate mask axes to extend across the image.
    pub stretch: bool,
    /// Final output path, for rejecting aliases of expression operands.
    pub destination: Option<&'a Path>,
}

enum Scaling {
    Multiply(f64),
    Divide(f64),
}

impl Scaling {
    fn apply<T: ConvolutionPixel>(&self, value: f64) -> f64 {
        let result = match *self {
            Self::Multiply(factor) => value * T::from_f64(factor).into(),
            Self::Divide(sum) => value / T::from_f64(sum).into(),
        };
        T::from_f64(result).into()
    }
}

fn accumulate(
    result: &mut ArrayD<f64>,
    destination: Window<'_>,
    input: &ArrayD<f64>,
    source: Window<'_>,
    offsets: impl Iterator<Item = isize>,
    weight: f64,
) {
    if let Some(overlap) = destination.overlap(source, offsets) {
        let source = input.slice_each_axis(|axis| overlap[axis.axis.index()].0);
        let target = result.slice_each_axis_mut(|axis| overlap[axis.axis.index()].1);
        Zip::from(target)
            .and(source)
            .for_each(|accum, &value| *accum += weight * value);
    }
}

// Extend a tile along the axes actually convolved before batching planes.
// A storage-major cube tile can otherwise contain one sample per FFT lane.
fn convolution_cursor(shape: Vec<usize>, active: &[bool]) -> Result<Vec<usize>, ImageError> {
    let axes = (0..shape.len())
        .filter(|&axis| active[axis])
        .chain((0..shape.len()).filter(|&axis| !active[axis]));
    let axis_order = axes.collect::<Vec<_>>();
    let mut cursor = vec![0; shape.len()];
    let ordered = bounded_read_cursor(axis_order.iter().map(|&axis| shape[axis]).collect())?;
    for (&axis, width) in axis_order.iter().zip(ordered) {
        cursor[axis] = width;
    }
    Ok(cursor)
}

fn tiles(shape: &[usize], cursor: Vec<usize>) -> TraversalCursorIter {
    TraversalCursorIter::new(shape.to_vec(), cursor, TraversalSpec::tiles())
}

fn slice(start: usize, length: usize) -> Slice {
    Slice::from(start..start + length)
}

#[derive(Clone, Copy)]
struct Window<'a> {
    start: &'a [usize],
    shape: &'a [usize],
}

impl<'a> From<&'a TraversalCursor> for Window<'a> {
    fn from(tile: &'a TraversalCursor) -> Self {
        Self {
            start: &tile.position,
            shape: &tile.shape,
        }
    }
}

fn offset_tile(mut tile: TraversalCursor, offset: &[usize]) -> TraversalCursor {
    for (position, &shift) in tile.position.iter_mut().zip(offset) {
        *position += shift;
    }
    tile
}

impl Window<'_> {
    fn halo(
        self,
        image: &[usize],
        low: &[isize],
        kernel_shape: &[usize],
    ) -> Option<(Vec<usize>, Vec<usize>)> {
        let mut start = Vec::with_capacity(image.len());
        let mut shape = Vec::with_capacity(image.len());
        for (axis, &length) in image.iter().enumerate() {
            let width = kernel_shape.get(axis).copied().unwrap_or(1);
            let high = low[axis] + (width - 1) as isize;
            let first = (self.start[axis] as isize - high).max(0) as usize;
            let end =
                (self.start[axis] as isize + self.shape[axis] as isize - low[axis]).max(0) as usize;
            let end = end.min(length);
            if first >= end {
                return None;
            }
            start.push(first);
            shape.push(end - first);
        }
        Some((start, shape))
    }

    fn overlap(
        self,
        input: Self,
        shifts: impl Iterator<Item = isize>,
    ) -> Option<Vec<(Slice, Slice)>> {
        shifts
            .enumerate()
            .map(|(axis, shift)| {
                let aligned = input.start[axis] as isize + shift;
                let first = (self.start[axis] as isize).max(aligned);
                let last = ((self.start[axis] + self.shape[axis]) as isize)
                    .min(aligned + input.shape[axis] as isize);
                if first >= last {
                    return None;
                }
                let length = (last - first) as usize;
                Some((
                    slice((first - aligned) as usize, length),
                    slice(first as usize - self.start[axis], length),
                ))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, LinearCoordinate, Projection, ProjectionType,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_images::TempImage;
    use casa_lattices::TempStoragePolicy;
    use ndarray::ShapeBuilder;

    #[test]
    fn fast_2d_convolution_matches_general_convolution_for_odd_and_even_grids() {
        for (nx, ny, kx, ky) in [(9, 11, 5, 5), (16, 14, 11, 9)] {
            let mut coords = CoordinateSystem::new();
            coords.add_coordinate(DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [0.0, 0.0],
                [-1e-5, 1e-5],
                [nx as f64 / 2.0, ny as f64 / 2.0],
            ));
            coords.add_coordinate(LinearCoordinate::new(1, vec![], vec![]));
            let shape = vec![nx, ny, 3];
            let mut input =
                TempImage::<f32>::new(shape.clone(), coords.clone(), TempStoragePolicy::Memory)
                    .unwrap();
            let pixels = ArrayD::from_shape_fn(IxDyn(&shape).f(), |idx| {
                ((idx[0] * 3 + idx[1] * 5 + idx[2] * 7) % 11) as f32 * 0.25
            });
            input.put_slice(&pixels, &[0, 0, 0]).unwrap();
            let mut mask = ArrayD::from_elem(IxDyn(&shape).f(), true);
            mask[[1, 2, 1]] = false;
            input.put_mask("m0", &mask).unwrap();
            input.set_default_mask("m0").unwrap();

            let kernel = ArrayD::from_shape_fn(IxDyn(&[kx, ky]).f(), |idx| {
                let dx = idx[0] as f32 - (kx / 2) as f32;
                let dy = idx[1] as f32 - (ky / 2) as f32;
                (-(dx * dx + dy * dy) / 6.0).exp()
            });
            let conv = ImageConvolution::new(&input, RecordValue::default(), None).unwrap();
            let mut out =
                TempImage::<f32>::new(shape.clone(), coords, TempStoragePolicy::Memory).unwrap();
            conv.copy_to(
                &input,
                ConvolutionKernel::Array(&kernel),
                ConvolutionOptions {
                    scale: -1.0,
                    mask: None,
                    stretch: false,
                    destination: None,
                },
                &mut out,
            )
            .unwrap();
            let got = out.get().unwrap();
            let sum: f64 = kernel.iter().map(|&v| f64::from(v)).sum();
            for p in 0..3 {
                for j in 0..ny {
                    for i in 0..nx {
                        let mut expected = 0.0_f64;
                        for kj in 0..ky {
                            let sy = j as isize + (ky / 2) as isize - kj as isize;
                            if sy < 0 || sy >= ny as isize {
                                continue;
                            }
                            for ki in 0..kx {
                                let sx = i as isize + (kx / 2) as isize - ki as isize;
                                if sx < 0 || sx >= nx as isize {
                                    continue;
                                }
                                let (sx, sy) = (sx as usize, sy as usize);
                                if mask[[sx, sy, p]] {
                                    expected += f64::from(pixels[[sx, sy, p]])
                                        * f64::from(kernel[[ki, kj]])
                                        / sum;
                                }
                            }
                        }
                        assert!(
                            (f64::from(got[[i, j, p]]) - expected).abs() < 1e-5,
                            "({i},{j},{p}) got={} exp={expected}",
                            got[[i, j, p]]
                        );
                    }
                }
            }
        }
    }
}
