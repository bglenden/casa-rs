// SPDX-License-Identifier: LGPL-3.0-or-later
//! Image subviews corresponding to C++ `SubImage<T>`.

use std::any::Any;
use std::path::Path;

use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::ArrayD;
use casa_lattices::{Lattice, LatticeError, LatticeMut, TraversalCursorIter, TraversalSpec};
use ndarray::{Dimension, IxDyn};

use crate::error::ImageError;
use crate::image::{ImageInterface, ImagePixel};
use crate::image_expr::bounded_read_cursor;
use crate::image_info::ImageInfo;

fn validate_subimage_args(
    parent_shape: &[usize],
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<(), ImageError> {
    let ndim = parent_shape.len();
    if start.len() != ndim || shape.len() != ndim || stride.len() != ndim {
        return Err(ImageError::ShapeMismatch {
            expected: parent_shape.to_vec(),
            got: shape.to_vec(),
        });
    }
    for axis in 0..ndim {
        if stride[axis] == 0 {
            return Err(ImageError::ShapeMismatch {
                expected: parent_shape.to_vec(),
                got: stride.to_vec(),
            });
        }
        if shape[axis] == 0 {
            if start[axis] > parent_shape[axis] {
                return Err(ImageError::ShapeMismatch {
                    expected: parent_shape.to_vec(),
                    got: start.to_vec(),
                });
            }
            continue;
        }
        let span = (shape[axis] - 1)
            .checked_mul(stride[axis])
            .ok_or_else(|| ImageError::InvalidMetadata("subimage bounds overflow".to_string()))?;
        let stop = start[axis]
            .checked_add(span)
            .ok_or_else(|| ImageError::InvalidMetadata("subimage bounds overflow".to_string()))?;
        if stop >= parent_shape[axis] {
            return Err(ImageError::ShapeMismatch {
                expected: parent_shape.to_vec(),
                got: shape.to_vec(),
            });
        }
    }
    Ok(())
}

fn map_subimage_position(
    sub_shape: &[usize],
    outer_start: &[usize],
    outer_stride: &[usize],
    position: &[usize],
) -> Result<Vec<usize>, LatticeError> {
    if position.len() != sub_shape.len() {
        return Err(LatticeError::NdimMismatch {
            expected: sub_shape.len(),
            got: position.len(),
        });
    }
    let mut parent = Vec::with_capacity(sub_shape.len());
    for axis in 0..sub_shape.len() {
        if position[axis] >= sub_shape[axis] {
            return Err(LatticeError::IndexOutOfBounds {
                index: position.to_vec(),
                shape: sub_shape.to_vec(),
            });
        }
        let offset = position[axis]
            .checked_mul(outer_stride[axis])
            .and_then(|step| outer_start[axis].checked_add(step))
            .ok_or_else(|| LatticeError::IndexOutOfBounds {
                index: position.to_vec(),
                shape: sub_shape.to_vec(),
            })?;
        parent.push(offset);
    }
    Ok(parent)
}

fn slice_out_of_bounds(
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
    sub_shape: &[usize],
) -> LatticeError {
    LatticeError::SliceOutOfBounds {
        start: start.to_vec(),
        slice_shape: shape.to_vec(),
        stride: stride.to_vec(),
        lattice_shape: sub_shape.to_vec(),
    }
}

fn map_subimage_slice(
    sub_shape: &[usize],
    outer_start: &[usize],
    outer_stride: &[usize],
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<(Vec<usize>, Vec<usize>), LatticeError> {
    let ndim = sub_shape.len();
    for candidate in [start.len(), shape.len(), stride.len()] {
        if candidate != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: candidate,
            });
        }
    }
    let mut parent_start = Vec::with_capacity(ndim);
    let mut parent_stride = Vec::with_capacity(ndim);
    for axis in 0..ndim {
        let inner = stride[axis];
        if inner == 0 {
            return Err(slice_out_of_bounds(start, shape, stride, sub_shape));
        }
        let count = shape[axis];
        if count == 0 {
            if start[axis] > sub_shape[axis] {
                return Err(slice_out_of_bounds(start, shape, stride, sub_shape));
            }
            parent_start.push(outer_start[axis]);
            parent_stride.push(1);
            continue;
        }
        let last = (count - 1)
            .checked_mul(inner)
            .and_then(|span| start[axis].checked_add(span))
            .ok_or_else(|| slice_out_of_bounds(start, shape, stride, sub_shape))?;
        if last >= sub_shape[axis] {
            return Err(slice_out_of_bounds(start, shape, stride, sub_shape));
        }
        let mapped_start = start[axis]
            .checked_mul(outer_stride[axis])
            .and_then(|offset| outer_start[axis].checked_add(offset))
            .ok_or_else(|| slice_out_of_bounds(start, shape, stride, sub_shape))?;
        // A single sample needs no step and two valid strides can overflow when composed.
        let mapped_stride = if count == 1 {
            1
        } else {
            inner
                .checked_mul(outer_stride[axis])
                .ok_or_else(|| slice_out_of_bounds(start, shape, stride, sub_shape))?
        };
        parent_start.push(mapped_start);
        parent_stride.push(mapped_stride);
    }
    Ok((parent_start, parent_stride))
}

fn find_system_axis(coords: &CoordinateSystem, kind: CoordinateType, ndim: usize) -> Option<usize> {
    coords
        .coordinate_pixel_axes(coords.find_coordinate(kind)?)?
        .into_iter()
        .flatten()
        .find(|&axis| axis < ndim)
}

fn subimage_image_info(
    mut info: ImageInfo,
    coords: &CoordinateSystem,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<ImageInfo, ImageError> {
    if !info.beam_set.is_multi() {
        return Ok(info);
    }
    let axis_indices = |kind: CoordinateType, length: usize| -> Vec<usize> {
        if length == 1 {
            return vec![0];
        }
        match find_system_axis(coords, kind, shape.len()) {
            Some(axis) => (0..shape[axis])
                .map(|i| start[axis] + i * stride[axis])
                .collect(),
            None => (0..length).collect(),
        }
    };
    let channels = axis_indices(CoordinateType::Spectral, info.beam_set.n_channels());
    let stokes = axis_indices(CoordinateType::Stokes, info.beam_set.n_stokes());
    info.beam_set = info.beam_set.subset(&channels, &stokes)?;
    Ok(info)
}

#[derive(Clone, Copy)]
struct SliceBounds<'a> {
    start: &'a [usize],
    shape: &'a [usize],
    stride: &'a [usize],
}

fn subimage_mask_slice<T: ImagePixel, I: ImageInterface<T>>(
    parent: &I,
    view: SliceBounds<'_>,
    request: SliceBounds<'_>,
) -> Result<Option<ArrayD<bool>>, ImageError> {
    // Check the view bounds before mapping. A request outside the view
    // can still be inside the parent.
    if request.shape.contains(&0)
        || request.stride.contains(&0)
        || validate_subimage_args(view.shape, request.start, request.shape, request.stride).is_err()
    {
        if !parent.has_pixel_mask() {
            return Ok(None);
        }
        return Err(ImageError::ShapeMismatch {
            expected: view.shape.to_vec(),
            got: request.start.to_vec(),
        });
    }
    let (parent_start, parent_stride) = map_subimage_slice(
        view.shape,
        view.start,
        view.stride,
        request.start,
        request.shape,
        request.stride,
    )?;
    parent.get_mask_slice(&parent_start, request.shape, &parent_stride)
}

fn subimage_named_mask_slice<T: ImagePixel, I: ImageInterface<T>>(
    parent: &I,
    name: &str,
    view: SliceBounds<'_>,
    request: SliceBounds<'_>,
) -> Result<ArrayD<bool>, ImageError> {
    if request.shape.contains(&0)
        || request.stride.contains(&0)
        || validate_subimage_args(view.shape, request.start, request.shape, request.stride).is_err()
    {
        return Err(ImageError::ShapeMismatch {
            expected: view.shape.to_vec(),
            got: request.start.to_vec(),
        });
    }
    let (parent_start, parent_stride) = map_subimage_slice(
        view.shape,
        view.start,
        view.stride,
        request.start,
        request.shape,
        request.stride,
    )?;
    parent.get_named_mask_slice(name, &parent_start, request.shape, &parent_stride)
}

/// Read-only image subview over a parent image or image-like lattice.
pub struct SubImage<'a, T: ImagePixel, I: ImageInterface<T>> {
    parent: &'a I,
    start: Vec<usize>,
    shape: Vec<usize>,
    stride: Vec<usize>,
    coords: CoordinateSystem,
    _pixel: std::marker::PhantomData<T>,
}

impl<'a, T: ImagePixel, I: ImageInterface<T>> SubImage<'a, T, I> {
    /// Creates a unit-stride subimage.
    pub fn new(parent: &'a I, start: Vec<usize>, shape: Vec<usize>) -> Result<Self, ImageError> {
        let stride = vec![1; parent.ndim()];
        Self::with_stride(parent, start, shape, stride)
    }

    /// Creates a strided subimage.
    pub fn with_stride(
        parent: &'a I,
        start: Vec<usize>,
        shape: Vec<usize>,
        stride: Vec<usize>,
    ) -> Result<Self, ImageError> {
        validate_subimage_args(parent.shape(), &start, &shape, &stride)?;
        Ok(Self {
            parent,
            start,
            shape,
            stride,
            coords: parent.coordinates().clone(),
            _pixel: std::marker::PhantomData,
        })
    }

    /// Returns the subimage origin in parent-pixel coordinates.
    pub fn start(&self) -> &[usize] {
        &self.start
    }

    /// Returns the subimage stride.
    pub fn stride(&self) -> &[usize] {
        &self.stride
    }
}

impl<'a, T: ImagePixel, I: ImageInterface<T>> Lattice<T> for SubImage<'a, T, I> {
    fn shape(&self) -> &[usize] {
        &self.shape
    }

    fn is_persistent(&self) -> bool {
        self.parent.is_persistent()
    }

    fn is_paged(&self) -> bool {
        self.parent.is_paged()
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        let parent_pos = map_subimage_position(&self.shape, &self.start, &self.stride, position)?;
        self.parent.get_at(&parent_pos)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        let (parent_start, parent_stride) =
            map_subimage_slice(&self.shape, &self.start, &self.stride, start, shape, stride)?;
        if shape.contains(&0) {
            return Ok(ArrayD::from_elem(IxDyn(shape), T::default()));
        }
        self.parent.get_slice(&parent_start, shape, &parent_stride)
    }
}

impl<'a, T: ImagePixel, I: ImageInterface<T>> ImageInterface<T> for SubImage<'a, T, I> {
    fn as_any(&self) -> Option<&dyn Any> {
        None
    }

    fn coordinates(&self) -> &CoordinateSystem {
        &self.coords
    }

    fn units(&self) -> &str {
        self.parent.units()
    }

    fn misc_info(&self) -> casa_core::RecordValue {
        self.parent.misc_info()
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        subimage_image_info(
            self.parent.image_info()?,
            &self.coords,
            &self.start,
            &self.shape,
            &self.stride,
        )
    }

    fn name(&self) -> Option<&Path> {
        self.parent.name()
    }

    fn has_pixel_mask(&self) -> bool {
        self.parent.has_pixel_mask()
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        self.parent
            .get_mask_slice(&self.start, &self.shape, &self.stride)
    }

    fn default_mask_name(&self) -> Option<String> {
        self.parent.default_mask_name()
    }

    fn mask_names(&self) -> Vec<String> {
        self.parent.mask_names()
    }

    fn get_named_mask(&self, name: &str) -> Result<ArrayD<bool>, ImageError> {
        self.parent
            .get_named_mask_slice(name, &self.start, &self.shape, &self.stride)
    }

    fn get_named_mask_slice(
        &self,
        name: &str,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        subimage_named_mask_slice(
            self.parent,
            name,
            SliceBounds {
                start: &self.start,
                shape: &self.shape,
                stride: &self.stride,
            },
            SliceBounds {
                start,
                shape,
                stride,
            },
        )
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        subimage_mask_slice(
            self.parent,
            SliceBounds {
                start: &self.start,
                shape: &self.shape,
                stride: &self.stride,
            },
            SliceBounds {
                start,
                shape,
                stride,
            },
        )
    }

    fn history(&self) -> Result<Vec<String>, ImageError> {
        self.parent.history()
    }
}

/// Mutable subimage view over a writable parent image.
pub struct SubImageMut<'a, T: ImagePixel, I: ImageInterface<T> + LatticeMut<T>> {
    parent: &'a mut I,
    start: Vec<usize>,
    shape: Vec<usize>,
    stride: Vec<usize>,
    coords: CoordinateSystem,
    _pixel: std::marker::PhantomData<T>,
}

impl<'a, T: ImagePixel, I: ImageInterface<T> + LatticeMut<T>> SubImageMut<'a, T, I> {
    /// Creates a mutable unit-stride subimage.
    pub fn new(
        parent: &'a mut I,
        start: Vec<usize>,
        shape: Vec<usize>,
    ) -> Result<Self, ImageError> {
        let stride = vec![1; parent.ndim()];
        Self::with_stride(parent, start, shape, stride)
    }

    /// Creates a mutable strided subimage.
    pub fn with_stride(
        parent: &'a mut I,
        start: Vec<usize>,
        shape: Vec<usize>,
        stride: Vec<usize>,
    ) -> Result<Self, ImageError> {
        validate_subimage_args(parent.shape(), &start, &shape, &stride)?;
        let coords = parent.coordinates().clone();
        Ok(Self {
            parent,
            start,
            shape,
            stride,
            coords,
            _pixel: std::marker::PhantomData,
        })
    }

    /// Returns the subimage origin in parent-pixel coordinates.
    pub fn start(&self) -> &[usize] {
        &self.start
    }

    /// Returns the subimage stride.
    pub fn stride(&self) -> &[usize] {
        &self.stride
    }
}

impl<'a, T: ImagePixel, I: ImageInterface<T> + LatticeMut<T>> Lattice<T> for SubImageMut<'a, T, I> {
    fn shape(&self) -> &[usize] {
        &self.shape
    }

    fn is_persistent(&self) -> bool {
        self.parent.is_persistent()
    }

    fn is_paged(&self) -> bool {
        self.parent.is_paged()
    }

    fn is_writable(&self) -> bool {
        self.parent.is_writable()
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        let parent_pos = map_subimage_position(&self.shape, &self.start, &self.stride, position)?;
        self.parent.get_at(&parent_pos)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        let (parent_start, parent_stride) =
            map_subimage_slice(&self.shape, &self.start, &self.stride, start, shape, stride)?;
        if shape.contains(&0) {
            return Ok(ArrayD::from_elem(IxDyn(shape), T::default()));
        }
        self.parent.get_slice(&parent_start, shape, &parent_stride)
    }
}

impl<'a, T: ImagePixel, I: ImageInterface<T> + LatticeMut<T>> LatticeMut<T>
    for SubImageMut<'a, T, I>
{
    fn put_at(&mut self, value: T, position: &[usize]) -> Result<(), LatticeError> {
        let parent_pos = map_subimage_position(&self.shape, &self.start, &self.stride, position)?;
        self.parent.put_at(value, &parent_pos)
    }

    fn put_slice(&mut self, data: &ArrayD<T>, start: &[usize]) -> Result<(), LatticeError> {
        let ndim = self.shape.len();
        if start.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: start.len(),
            });
        }
        if data.ndim() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: data.ndim(),
            });
        }
        let ones = vec![1; ndim];
        let (parent_start, _) = map_subimage_slice(
            &self.shape,
            &self.start,
            &self.stride,
            start,
            data.shape(),
            &ones,
        )?;
        if data.is_empty() {
            return Ok(());
        }
        if self.stride.iter().all(|&step| step == 1) {
            return self.parent.put_slice(data, &parent_start);
        }
        let mut parent_pos = vec![0; ndim];
        for (idx, value) in data.indexed_iter() {
            for (axis, &i) in idx.slice().iter().enumerate() {
                parent_pos[axis] = self.start[axis] + (start[axis] + i) * self.stride[axis];
            }
            self.parent.put_at(*value, &parent_pos)?;
        }
        Ok(())
    }

    fn set(&mut self, value: T) -> Result<(), LatticeError> {
        if self.shape.contains(&0) {
            return Ok(());
        }
        let cursor_shape = bounded_read_cursor(self.shape.clone())
            .map_err(|error| LatticeError::Table(error.to_string()))?;
        for cursor in
            TraversalCursorIter::new(self.shape.clone(), cursor_shape, TraversalSpec::tiles())
        {
            let cursor = cursor?;
            let fill = ArrayD::from_elem(IxDyn(&cursor.shape), value);
            self.put_slice(&fill, &cursor.position)?;
        }
        Ok(())
    }
}

impl<'a, T: ImagePixel, I: ImageInterface<T> + LatticeMut<T>> ImageInterface<T>
    for SubImageMut<'a, T, I>
{
    fn as_any(&self) -> Option<&dyn Any> {
        None
    }

    fn coordinates(&self) -> &CoordinateSystem {
        &self.coords
    }

    fn units(&self) -> &str {
        self.parent.units()
    }

    fn misc_info(&self) -> casa_core::RecordValue {
        self.parent.misc_info()
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        subimage_image_info(
            self.parent.image_info()?,
            &self.coords,
            &self.start,
            &self.shape,
            &self.stride,
        )
    }

    fn name(&self) -> Option<&Path> {
        self.parent.name()
    }

    fn default_mask_name(&self) -> Option<String> {
        self.parent.default_mask_name()
    }

    fn mask_names(&self) -> Vec<String> {
        self.parent.mask_names()
    }

    fn has_pixel_mask(&self) -> bool {
        self.parent.has_pixel_mask()
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        self.parent
            .get_mask_slice(&self.start, &self.shape, &self.stride)
    }

    fn get_named_mask(&self, name: &str) -> Result<ArrayD<bool>, ImageError> {
        self.parent
            .get_named_mask_slice(name, &self.start, &self.shape, &self.stride)
    }

    fn get_named_mask_slice(
        &self,
        name: &str,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        subimage_named_mask_slice(
            self.parent,
            name,
            SliceBounds {
                start: &self.start,
                shape: &self.shape,
                stride: &self.stride,
            },
            SliceBounds {
                start,
                shape,
                stride,
            },
        )
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        subimage_mask_slice(
            self.parent,
            SliceBounds {
                start: &self.start,
                shape: &self.shape,
                stride: &self.stride,
            },
            SliceBounds {
                start,
                shape,
                stride,
            },
        )
    }

    fn history(&self) -> Result<Vec<String>, ImageError> {
        self.parent.history()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temp_image::TempImage;
    use casa_coordinates::CoordinateSystem;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    #[test]
    fn readonly_subimage_reads_parent_region() {
        let mut image = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        image.put_at(7.0, &[2, 3]).unwrap();
        let sub = SubImage::new(&image, vec![1, 2], vec![3, 2]).unwrap();
        assert_eq!(sub.get_at(&[1, 1]).unwrap(), 7.0);
    }

    #[test]
    fn mutable_subimage_writes_parent_region() {
        let mut image = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        let mut sub = SubImageMut::new(&mut image, vec![1, 1], vec![2, 2]).unwrap();
        sub.put_at(3.5, &[1, 1]).unwrap();
        drop(sub);
        assert_eq!(image.get_at(&[2, 2]).unwrap(), 3.5);
    }

    #[test]
    fn mutable_subimage_masks_invalid_profile_samples_after_writes() {
        let mut image = TempImage::<f32>::new(
            vec![17, 19],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        let valid = ArrayD::from_shape_fn(IxDyn(&[17, 19]), |p| (2 * p[0] + 3 * p[1]) % 7 > 1);
        image.make_mask("quality", true, true).unwrap();
        image.put_mask("quality", &valid).unwrap();
        let mut view = image
            .sub_image_mut_with_stride(vec![1, 2], vec![7, 6], vec![2, 3])
            .unwrap();
        assert_eq!(view.default_mask_name().as_deref(), Some("quality"));
        assert!(view.has_pixel_mask());
        view.set(11.).unwrap();
        view.put_at(1e7, &[1, 1]).unwrap();
        let line = crate::get_slice(
            &view,
            &[0., 6.],
            &[1., 1.],
            [0, 1],
            &[-1],
            7,
            crate::RegridMethod::Nearest,
        )
        .unwrap();
        assert_eq!(line.mask, [true, false, true, false, true, true, true]);
        assert_eq!(line.pixels, [11., 0., 11., 0., 11., 11., 11.]);
        let inner = view
            .get_mask_slice(&[1, 1], &[3, 3], &[2, 2])
            .unwrap()
            .unwrap();
        assert_eq!(
            inner,
            ndarray::array![
                [false, true, false],
                [false, true, true],
                [true, true, true]
            ]
            .into_dyn()
        );
    }

    #[test]
    fn mutable_subimage_keeps_anonymous_mask_and_checks_local_bounds() {
        let mut image = TempImage::<f32>::new(
            vec![12],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        let view = image.sub_image_mut(vec![1], vec![3]).unwrap();
        assert!(view.get_mask_slice(&[0], &[1], &[1]).unwrap().is_none());
        image
            .set_anonymous_mask(ArrayD::from_shape_fn(IxDyn(&[12]), |p| p[0] != 5))
            .unwrap();
        let view = image
            .sub_image_mut_with_stride(vec![1], vec![3], vec![2])
            .unwrap();
        assert!(view.default_mask_name().is_none());
        assert!(view.has_pixel_mask());
        assert_eq!(
            view.get_mask().unwrap().unwrap(),
            ndarray::array![true, true, false].into_dyn()
        );
        let end = view
            .get_mask_slice(&[2], &[1], &[usize::MAX])
            .unwrap()
            .unwrap();
        assert_eq!(end, ndarray::array![false].into_dyn());
        for (start, count, stride) in [
            (3, 1, 1),
            (1, 2, 2),
            (0, 0, 1),
            (0, 2, 0),
            (1, 2, usize::MAX),
        ] {
            assert!(view.get_mask_slice(&[start], &[count], &[stride]).is_err());
        }
    }

    #[test]
    fn strided_subimage_reads_every_other_pixel() {
        let mut image = TempImage::<f32>::new(
            vec![5, 5],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        image.put_at(11.0, &[4, 4]).unwrap();
        let sub = SubImage::with_stride(&image, vec![0, 0], vec![3, 3], vec![2, 2]).unwrap();
        assert_eq!(sub.get_at(&[2, 2]).unwrap(), 11.0);
    }

    #[test]
    fn subimage_validation_rejects_mismatched_dimensions_and_bounds() {
        let image = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        assert!(matches!(
            SubImage::with_stride(&image, vec![0], vec![2, 2], vec![1, 1]),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            SubImage::with_stride(&image, vec![3, 3], vec![2, 2], vec![1, 1]),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            SubImage::with_stride(&image, vec![0, 0], vec![3, 3], vec![2, 2]),
            Err(ImageError::ShapeMismatch { .. })
        ));
    }

    #[test]
    fn readonly_subimage_get_slice_and_metadata_delegate_to_parent() {
        let mut image = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        image.set_units("Jy/beam").unwrap();
        image
            .set_misc_info(RecordValue::new(vec![RecordField::new(
                "observer",
                Value::Scalar(ScalarValue::String("demo".to_string())),
            )]))
            .unwrap();
        image
            .put_slice(
                &ArrayD::from_shape_vec(IxDyn(&[4, 4]), (0..16).map(|v| v as f32).collect())
                    .unwrap(),
                &[0, 0],
            )
            .unwrap();

        let sub = SubImage::with_stride(&image, vec![0, 0], vec![2, 2], vec![2, 2]).unwrap();
        let got = sub.get_slice(&[0, 0], &[2, 2], &[1, 1]).unwrap();

        assert_eq!(
            got,
            ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![0.0, 2.0, 8.0, 10.0]).unwrap()
        );
        assert_eq!(sub.start(), &[0, 0]);
        assert_eq!(sub.stride(), &[2, 2]);
        assert_eq!(sub.units(), "Jy/beam");
        assert_eq!(sub.misc_info(), image.misc_info());
        assert_eq!(sub.name(), None);
        assert!(!sub.is_writable());
    }

    #[test]
    fn mutable_subimage_put_slice_and_set_cover_parent_mapping() {
        let mut image = TempImage::<f32>::new(
            vec![5, 5],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        let mut sub =
            SubImageMut::with_stride(&mut image, vec![1, 1], vec![2, 2], vec![2, 2]).unwrap();
        sub.put_slice(
            &ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
            &[0, 0],
        )
        .unwrap();
        assert_eq!(
            sub.get_slice(&[0, 0], &[2, 2], &[1, 1]).unwrap(),
            ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 3.0, 4.0]).unwrap()
        );
        sub.set(9.0).unwrap();
        drop(sub);

        assert_eq!(image.get_at(&[1, 1]).unwrap(), 9.0);
        assert_eq!(image.get_at(&[3, 1]).unwrap(), 9.0);
        assert_eq!(image.get_at(&[1, 3]).unwrap(), 9.0);
        assert_eq!(image.get_at(&[3, 3]).unwrap(), 9.0);
    }

    #[test]
    fn mutable_subimage_reports_dimension_errors() {
        let mut image = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        let mut sub = SubImageMut::new(&mut image, vec![0, 0], vec![2, 2]).unwrap();
        assert!(matches!(
            sub.get_at(&[0, 0, 0]),
            Err(LatticeError::NdimMismatch { .. })
        ));
        assert!(matches!(
            sub.get_slice(&[0, 0, 0], &[1, 1], &[1, 1]),
            Err(LatticeError::NdimMismatch { .. })
        ));
        assert!(matches!(
            sub.put_at(1.0, &[0, 0, 0]),
            Err(LatticeError::NdimMismatch { .. })
        ));
        assert!(matches!(
            sub.put_slice(&ArrayD::from_elem(IxDyn(&[1, 1]), 1.0), &[0, 0, 0]),
            Err(LatticeError::NdimMismatch { .. })
        ));
    }

    #[test]
    fn subimage_enforces_view_bounds_zero_stride_overflow_and_ndim_got() {
        let mut image = TempImage::<f32>::new(
            vec![6, 6],
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        image.set(1.0).unwrap();
        image.put_at(9.0, &[4, 4]).unwrap();

        assert!(SubImage::with_stride(&image, vec![0, 0], vec![2, 2], vec![0, 1]).is_err());
        assert!(SubImage::with_stride(&image, vec![7, 0], vec![0, 2], vec![1, 1]).is_err());

        let sub = SubImage::new(&image, vec![1, 1], vec![2, 2]).unwrap();
        assert!(matches!(
            sub.get_at(&[3, 3]),
            Err(LatticeError::IndexOutOfBounds { .. })
        ));
        assert!(matches!(
            sub.get_slice(&[0, 0], &[3, 2], &[1, 1]),
            Err(LatticeError::SliceOutOfBounds { .. })
        ));
        assert!(matches!(
            sub.get_slice(&[0], &[1, 1], &[1, 1]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 1,
            })
        ));

        let mut sub_mut = SubImageMut::new(&mut image, vec![1, 1], vec![2, 2]).unwrap();
        assert!(sub_mut.is_writable());
        assert_eq!(sub_mut.start(), &[1, 1]);
        assert_eq!(sub_mut.stride(), &[1, 1]);
        assert!(matches!(
            sub_mut.put_at(42.0, &[3, 3]),
            Err(LatticeError::IndexOutOfBounds { .. })
        ));
        assert!(matches!(
            sub_mut.put_slice(&ArrayD::from_elem(IxDyn(&[3, 2]), 42.0), &[0, 0]),
            Err(LatticeError::SliceOutOfBounds { .. })
        ));
        assert!(matches!(
            sub_mut.put_slice(&ArrayD::from_elem(IxDyn(&[2]), 42.0), &[0, 0]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 1,
            })
        ));
        drop(sub_mut);
        // Parent pixel outside the [1..3, 1..3] subimage must remain untouched.
        assert_eq!(image.get_at(&[4, 4]).unwrap(), 9.0);
    }

    #[test]
    fn readonly_subimage_delegates_masks_and_subsets_per_plane_beams() {
        use crate::{GaussianBeam, ImageBeamSet, ImageInfo};
        use casa_coordinates::{SpectralCoordinate, StokesCoordinate, StokesType};
        use casa_core::measures::frequency::FrequencyRef;

        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1.0e6,
            0.0,
            1.4e9,
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I, StokesType::Q]));

        let mut image =
            TempImage::<f32>::new(vec![4, 2], coords, casa_lattices::TempStoragePolicy::Memory)
                .unwrap();
        let grid = vec![
            vec![
                GaussianBeam::new(1e-4, 5e-5, 0.0),
                GaussianBeam::new(1.1e-4, 5e-5, 0.1),
            ],
            vec![
                GaussianBeam::new(2e-4, 5e-5, 0.2),
                GaussianBeam::new(2.1e-4, 5e-5, 0.3),
            ],
            vec![
                GaussianBeam::new(3e-4, 5e-5, 0.4),
                GaussianBeam::new(3.1e-4, 5e-5, 0.5),
            ],
            vec![
                GaussianBeam::new(4e-4, 5e-5, 0.6),
                GaussianBeam::new(4.1e-4, 5e-5, 0.7),
            ],
        ];
        image
            .set_image_info(&ImageInfo {
                beam_set: ImageBeamSet::from_grid(grid.clone()),
                ..ImageInfo::default()
            })
            .unwrap();
        let valid = ArrayD::from_shape_fn(IxDyn(&[4, 2]), |p| (p[0] + p[1]) % 2 == 0);
        image.make_mask("m0", true, true).unwrap();
        image.put_mask("m0", &valid).unwrap();
        image.make_mask("alt", false, false).unwrap();

        let sub = SubImage::with_stride(&image, vec![1, 1], vec![2, 1], vec![2, 1]).unwrap();
        assert!(sub.has_pixel_mask());
        assert_eq!(sub.mask_names(), image.mask_names());
        assert_eq!(
            sub.get_mask_slice(&[0, 0], &[2, 1], &[1, 1]).unwrap(),
            Some(ndarray::array![[true], [true]].into_dyn())
        );
        assert!(sub.get_mask_slice(&[2, 0], &[1, 1], &[1, 1]).is_err());
        assert_eq!(
            sub.get_named_mask("alt").unwrap(),
            ndarray::array![[false], [false]].into_dyn()
        );
        let sub_info = sub.image_info().unwrap();
        assert_eq!(sub_info.beam_set.shape(), (2, 1));
        assert_eq!(*sub_info.beam_set.beam(0, 0), grid[1][1]);
        assert_eq!(*sub_info.beam_set.beam(1, 0), grid[3][1]);
    }
}
