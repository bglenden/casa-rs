// SPDX-License-Identifier: LGPL-3.0-or-later

//! Copy permuted image pixels and their validity mask a tile at a time.

use ndarray::{ArrayD, Axis, IxDyn};

use super::{
    ImageError, ImageInterface, MutableImageInterface, PagedImage, validate_mask_slice_write,
};
use casa_lattices::{LatticeMut, TraversalCursorIter, TraversalSpec};

/// Copy an image into an already allocated transposed image.
///
/// `order` names the old axis at each output axis. `reverse` is indexed by
/// the old axes and selects those that should count from the far edge.
/// If the source has a default pixel mask, its transposed result is the
/// destination's default `mask0`. A paged mask shares one bounded tile cache
/// across the copy and is flushed before it becomes the default.
///
/// # Errors
///
/// Returns an error for an invalid permutation, inconsistent output shape,
/// or an I/O failure.
pub fn copy_transposed_image(
    source: &dyn ImageInterface<f32>,
    output: &mut dyn MutableImageInterface<f32>,
    order: &[usize],
    reverse: &[bool],
) -> Result<(), ImageError> {
    let shape = source.shape();
    let rank = shape.len();
    if order.len() != rank || reverse.len() != rank {
        return Err(ImageError::CasaSelection(
            "Axis order must contain every input axis".into(),
        ));
    }
    let mut used = vec![false; rank];
    for &axis in order {
        if axis >= rank || std::mem::replace(&mut used[axis], true) {
            return Err(ImageError::CasaSelection(
                "Axis order must contain every input axis once".into(),
            ));
        }
    }
    let expected: Vec<_> = order.iter().map(|&axis| shape[axis]).collect();
    if output.shape() != expected {
        return Err(ImageError::ShapeMismatch {
            expected,
            got: output.shape().to_vec(),
        });
    }
    if let Some(dst) = output
        .as_any()
        .and_then(|o| o.downcast_ref::<PagedImage<f32>>())
    {
        dst.check_writable()?;
        if let Some(src) = source
            .as_any()
            .and_then(|s| s.downcast_ref::<PagedImage<f32>>())
            && let (Some(src_path), Some(dst_path)) = (src.name(), dst.name())
            && super::storage::paths_refer_to_same_dir(src_path, dst_path)
        {
            return Err(ImageError::CasaSelection(
                "Output image must not alias input image".into(),
            ));
        }
    }

    let ones = vec![1; rank];
    let mut tile = source.nice_cursor_shape();
    tile.resize(rank, 1);
    tile.iter_mut().for_each(|n| *n = (*n).max(1));
    let mut cursors = TraversalCursorIter::new(shape.to_vec(), tile, TraversalSpec::tiles());
    let mut mask_created = false;
    let mut paged_mask = None;
    let copied = cursors.try_for_each(|cursor| -> Result<(), ImageError> {
        let cursor = cursor?;
        let data = source.get_slice(&cursor.position, &cursor.shape, &ones)?;
        if data.shape() != cursor.shape.as_slice() {
            return Err(ImageError::ShapeMismatch {
                expected: cursor.shape.clone(),
                got: data.shape().to_vec(),
            });
        }
        let mask = source.get_mask_slice(&cursor.position, &cursor.shape, &ones)?;
        if let Some(mask) = &mask
            && mask.shape() != data.shape()
        {
            return Err(ImageError::ShapeMismatch {
                expected: data.shape().to_vec(),
                got: mask.shape().to_vec(),
            });
        }
        let start = order
            .iter()
            .map(|&axis| {
                let origin = cursor.position[axis];
                if reverse[axis] {
                    shape[axis] - origin - cursor.shape[axis]
                } else {
                    origin
                }
            })
            .collect::<Vec<_>>();
        let data = transpose(data, order, reverse);
        validate_mask_slice_write(&expected, data.shape(), &start)?;
        if let Some(mask) = mask {
            let mask = transpose(mask, order, reverse);
            if !mask_created {
                output.create_filled_mask("mask0", true)?;
                if let Some(image) = output
                    .as_any()
                    .and_then(|o| o.downcast_ref::<PagedImage<f32>>())
                {
                    image.check_writable()?;
                    paged_mask = image.open_mask_writer("mask0")?;
                }
                mask_created = true;
            }
            output.put_slice(&data, &start)?;
            if let Some(writer) = &mut paged_mask {
                writer.put_slice(&mask, &start)?;
            } else {
                output.put_mask_slice("mask0", &mask, &start)?;
            }
        } else {
            output.put_slice(&data, &start)?;
        }
        Ok(())
    });
    // Finish even after a failed read, preserving the first error. Flushing
    // each slice would discard the decoded mask tiles before the next write.
    let flushed = paged_mask.as_ref().map(|mask| mask.flush()).transpose();
    copied?;
    flushed?;
    if mask_created {
        output.set_default_mask("mask0")?;
    }
    Ok(())
}

fn transpose<T>(mut data: ArrayD<T>, order: &[usize], reverse: &[bool]) -> ArrayD<T> {
    for (axis, &flipped) in reverse.iter().enumerate() {
        if flipped {
            data.invert_axis(Axis(axis));
        }
    }
    data.permuted_axes(IxDyn(order))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image_info::ImageInfo;
    use casa_coordinates::CoordinateSystem;
    use casa_core::RecordValue;
    use casa_lattices::{ArrayLattice, Lattice, LatticeError};
    use std::any::Any;
    use std::path::Path;

    struct ShortCursorSource {
        pixels: ArrayLattice<f32>,
        mask: ArrayLattice<bool>,
        cursor: Vec<usize>,
    }

    impl Lattice<f32> for ShortCursorSource {
        fn shape(&self) -> &[usize] {
            self.pixels.shape()
        }
        fn nice_cursor_shape(&self) -> Vec<usize> {
            self.cursor.clone()
        }
        fn get_at(&self, pos: &[usize]) -> Result<f32, LatticeError> {
            self.pixels.get_at(pos)
        }
        fn get_slice(
            &self,
            start: &[usize],
            shape: &[usize],
            stride: &[usize],
        ) -> Result<ArrayD<f32>, LatticeError> {
            self.pixels.get_slice(start, shape, stride)
        }
    }

    impl ImageInterface<f32> for ShortCursorSource {
        fn as_any(&self) -> Option<&dyn Any> {
            None
        }
        fn coordinates(&self) -> &CoordinateSystem {
            static COORDS: std::sync::OnceLock<CoordinateSystem> = std::sync::OnceLock::new();
            COORDS.get_or_init(CoordinateSystem::new)
        }
        fn units(&self) -> &str {
            ""
        }
        fn misc_info(&self) -> RecordValue {
            RecordValue::default()
        }
        fn image_info(&self) -> Result<ImageInfo, ImageError> {
            Ok(ImageInfo::default())
        }
        fn name(&self) -> Option<&Path> {
            None
        }
        fn get_mask_slice(
            &self,
            start: &[usize],
            shape: &[usize],
            stride: &[usize],
        ) -> Result<Option<ArrayD<bool>>, ImageError> {
            Ok(Some(self.mask.get_slice(start, shape, stride)?))
        }
    }

    #[test]
    fn copy_transposed_handles_short_cursor_invalid_orders_and_self_aliasing() {
        let dir = tempfile::tempdir().unwrap();
        let shape = vec![2, 3, 2];
        let pixels =
            ArrayD::from_shape_fn(IxDyn(&shape), |p| (p[0] * 100 + p[1] * 10 + p[2]) as f32);
        let mask = ArrayD::from_shape_fn(IxDyn(&shape), |p| (p[0] + p[1] + p[2]) % 2 == 0);
        let source = ShortCursorSource {
            pixels: ArrayLattice::new(pixels.clone()),
            mask: ArrayLattice::new(mask.clone()),
            cursor: vec![2], // Shorter than rank 3.
        };
        let out_path = dir.path().join("transposed.image");
        let mut out =
            PagedImage::<f32>::create(vec![2, 2, 3], CoordinateSystem::new(), &out_path).unwrap();

        // Duplicate, OOB, and wrong-length orders are rejected.
        assert!(matches!(
            copy_transposed_image(&source, &mut out, &[0, 0, 1], &[false, false, false]),
            Err(ImageError::CasaSelection(_))
        ));
        assert!(matches!(
            copy_transposed_image(&source, &mut out, &[0, 1, 3], &[false, false, false]),
            Err(ImageError::CasaSelection(_))
        ));
        assert!(matches!(
            copy_transposed_image(&source, &mut out, &[0, 1], &[false, false, false]),
            Err(ImageError::CasaSelection(_))
        ));

        copy_transposed_image(&source, &mut out, &[2, 0, 1], &[false, true, false]).unwrap();
        out.save().unwrap();
        let got_pixels = out.get().unwrap();
        let got_mask = out.get_mask().unwrap().unwrap();
        for z in 0..2 {
            for x in 0..2 {
                for y in 0..3 {
                    assert_eq!(got_pixels[[z, x, y]], pixels[[x, 2 - y, z]]);
                    assert_eq!(got_mask[[z, x, y]], mask[[x, 2 - y, z]]);
                }
            }
        }

        // Aliasing same-path PagedImage handles must be rejected before mutation.
        let src_alias = PagedImage::<f32>::open(&out_path).unwrap();
        let mut dst_alias = PagedImage::<f32>::open(&out_path).unwrap();
        let err =
            copy_transposed_image(&src_alias, &mut dst_alias, &[0, 1, 2], &[false; 3]).unwrap_err();
        assert!(matches!(err, ImageError::CasaSelection(_)), "{err:?}");
    }
}
