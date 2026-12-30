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

    let ones = vec![1; rank];
    let mut tile = source.nice_cursor_shape();
    tile.truncate(rank);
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
