// SPDX-License-Identifier: LGPL-3.0-or-later
//! Image subviews corresponding to C++ `SubImage<T>`.

use std::any::Any;
use std::path::Path;

use casa_coordinates::CoordinateSystem;
use casa_core::ArrayD;
use casa_lattices::{Lattice, LatticeError, LatticeMut};
use ndarray::{Dimension, IxDyn};

use crate::error::ImageError;
use crate::image::{ImageInterface, ImagePixel};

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
        let stop = start[axis]
            .checked_add(shape[axis].saturating_sub(1).saturating_mul(stride[axis]))
            .ok_or_else(|| ImageError::InvalidMetadata("subimage bounds overflow".to_string()))?;
        if shape[axis] > 0 && stop >= parent_shape[axis] {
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
    Ok(position
        .iter()
        .zip(outer_start.iter())
        .zip(outer_stride.iter())
        .map(|((&p, &s), &st)| s + p * st)
        .collect())
}

fn map_subimage_slice(
    sub_shape: &[usize],
    outer_start: &[usize],
    outer_stride: &[usize],
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<(Vec<usize>, Vec<usize>), LatticeError> {
    if start.len() != sub_shape.len()
        || shape.len() != sub_shape.len()
        || stride.len() != sub_shape.len()
    {
        return Err(LatticeError::NdimMismatch {
            expected: sub_shape.len(),
            got: start.len().max(shape.len()).max(stride.len()),
        });
    }
    let parent_start: Vec<usize> = start
        .iter()
        .zip(outer_start.iter())
        .zip(outer_stride.iter())
        .map(|((&p, &s), &st)| s + p * st)
        .collect();
    let parent_stride: Vec<usize> = stride
        .iter()
        .zip(outer_stride.iter())
        .zip(shape)
        // A single sample needs no step and two valid strides can overflow when composed.
        .map(|((&inner, &outer), &n)| {
            if n == 1 && inner != 0 && outer != 0 {
                1
            } else {
                inner * outer
            }
        })
        .collect();
    Ok((parent_start, parent_stride))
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

    fn image_info(&self) -> Result<crate::image_info::ImageInfo, ImageError> {
        self.parent.image_info()
    }

    fn name(&self) -> Option<&Path> {
        self.parent.name()
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        self.parent
            .get_mask_slice(&self.start, &self.shape, &self.stride)
    }

    fn default_mask_name(&self) -> Option<String> {
        self.parent.default_mask_name()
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
        if start.len() != self.shape.len() {
            return Err(LatticeError::NdimMismatch {
                expected: self.shape.len(),
                got: start.len(),
            });
        }
        if self.stride.iter().all(|&step| step == 1) {
            let parent_start: Vec<usize> = start
                .iter()
                .zip(self.start.iter())
                .map(|(&inner, &outer)| inner + outer)
                .collect();
            return self.parent.put_slice(data, &parent_start);
        }
        for (idx, value) in data.indexed_iter() {
            let parent_pos: Vec<usize> = idx
                .slice()
                .iter()
                .zip(start.iter())
                .zip(self.start.iter())
                .zip(self.stride.iter())
                .map(|(((&i, &inner_start), &outer_start), &step)| {
                    outer_start + (inner_start + i) * step
                })
                .collect();
            self.parent.put_at(*value, &parent_pos)?;
        }
        Ok(())
    }

    fn set(&mut self, value: T) -> Result<(), LatticeError> {
        let fill = ArrayD::from_elem(IxDyn(&self.shape), value);
        self.put_slice(&fill, &vec![0; self.shape.len()])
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

    fn image_info(&self) -> Result<crate::image_info::ImageInfo, ImageError> {
        self.parent.image_info()
    }

    fn name(&self) -> Option<&Path> {
        self.parent.name()
    }

    fn default_mask_name(&self) -> Option<String> {
        self.parent.default_mask_name()
    }

    fn has_pixel_mask(&self) -> bool {
        self.parent.has_pixel_mask()
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        self.parent
            .get_mask_slice(&self.start, &self.shape, &self.stride)
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        // Check the view bounds before mapping. A request outside the view
        // can still be inside the parent.
        if shape.contains(&0)
            || stride.contains(&0)
            || validate_subimage_args(&self.shape, start, shape, stride).is_err()
        {
            if !self.has_pixel_mask() {
                return Ok(None);
            }
            return Err(ImageError::ShapeMismatch {
                expected: self.shape.clone(),
                got: start.to_vec(),
            });
        }
        let (parent_start, parent_stride) =
            map_subimage_slice(&self.shape, &self.start, &self.stride, start, shape, stride)?;
        self.parent
            .get_mask_slice(&parent_start, shape, &parent_stride)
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
}
