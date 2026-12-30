// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_coordinates::CoordinateType;
use casa_core::ArrayD;
use casa_lattices::{
    Lattice, LatticeMut, ScratchSpace, TempLattice, TempStoragePolicy, TraversalCursorIter,
    TraversalSpec,
};
use ndarray::IxDyn;

use casa_images::{ImageError, ImageInterface, ImagePixel, MutableImageInterface};

use super::{SubimagePlan, SubimageRegion, region::SubimageSelection};

/// The overlap between a source selection and the image receiving it.
pub struct ImageInsertion {
    source_selection: SubimageSelection,
    from: Vec<usize>,
    to: Vec<usize>,
    shape: Vec<usize>,
    stride: Vec<usize>,
}

impl ImageInsertion {
    /// Resolve source geometry, align or round the requested place, and clip.
    /// An empty plan has the same successful no-op result as CASA insert.
    /// # Errors
    /// The source region, dimensions, Stokes shape or destination is invalid.
    pub fn new<T: ImagePixel>(
        source: &dyn ImageInterface<T>,
        target: &dyn ImageInterface<T>,
        region: Option<SubimageRegion<'_>>,
        locate: &[f64],
    ) -> Result<Option<Self>, ImageError> {
        let (selection, stride) = SubimageSelection::resolve_for_insert(source, target, region)?;
        let dimensions = target.ndim();
        if selection.shape.len() != dimensions {
            return Err(ImageError::CasaSelection(
                "Exception: The input and output images must have the same number of dimensions."
                    .into(),
            ));
        }
        let by_ref = locate.is_empty() || matches!(locate, [value] if *value < 0.0);
        let (selection, source_ref) = if by_ref {
            let plan = SubimagePlan::from_selection(source, None, selection, false, &[], None)?;
            let pixels = plan
                .coordinates
                .reference_pixel()
                .into_iter()
                .zip(&stride)
                .map(|(pixel, &step)| pixel / step as f64)
                .collect();
            (plan.selection, pixels)
        } else {
            (selection, source.coordinates().reference_pixel())
        };
        let target_ref = target.coordinates().reference_pixel();
        if source_ref.len() != dimensions || target_ref.len() != dimensions {
            return Err(ImageError::InvalidMetadata(
                "Image coordinates do not match the pixel dimensions".into(),
            ));
        }
        let mut limits = Vec::with_capacity(dimensions);
        for (axis, (&input, &output)) in selection.shape.iter().zip(target.shape()).enumerate() {
            if target.coordinates().pixel_axis_type(axis) == Some(CoordinateType::Stokes)
                && input != output
            {
                return Err(ImageError::CasaSelection(
                    "Exception: It is not possible to change the shape of the Stokes axis.".into(),
                ));
            }
            let origin = if by_ref {
                target_ref[axis] - source_ref[axis]
            } else {
                locate
                    .get(axis)
                    .copied()
                    .unwrap_or((output as f64 - input as f64) / 2.0)
            };
            if !origin.is_finite() {
                return Err(ImageError::CasaSelection(
                    "Image insert location must be finite".into(),
                ));
            }
            // The integral conversion truncates toward zero, including for
            // negative locations after the half-pixel shift.
            let first = (origin + 0.5) as i64;
            let last = first.saturating_add(input as i64 - 1);
            limits.push((first, last, output as i64));
        }
        // CASA treats this as a no-op when no endpoint is inside a target axis.
        if !limits.iter().any(|&(first, last, length)| {
            (0..length).contains(&first) || (0..length).contains(&last)
        }) {
            return Ok(None);
        }

        let mut from = Vec::with_capacity(dimensions);
        let mut to = Vec::with_capacity(dimensions);
        let mut shape = Vec::with_capacity(dimensions);
        for (axis, (first, last, length)) in limits.into_iter().enumerate() {
            let low = first.max(0);
            let high = last.min(length - 1);
            if high < low {
                return Err(ImageError::CasaSelection("Slicer error:end<start".into()));
            }
            from.push(selection.start[axis] + (low - first) as usize * stride[axis]);
            to.push(low as usize);
            shape.push((high - low + 1) as usize);
        }
        Ok(Some(Self {
            source_selection: selection,
            from,
            to,
            shape,
            stride,
        }))
    }

    /// Insert the selected pixels and transfer validity to an existing default mask.
    /// # Errors
    /// Reading or writing the selected pixels or mask fails.
    pub fn copy<T: ImagePixel>(
        self,
        source: &dyn ImageInterface<T>,
        target: &mut dyn MutableImageInterface<T>,
    ) -> Result<(), ImageError> {
        let mut mask = target.active_pixel_mask_name();
        if let Some(name) = &mask
            && !target.named_mask_is_writable(name)?
        {
            mask = None;
        }
        let aliased = source.name().zip(target.name()).is_some_and(|(src, dst)| {
            src == dst
                || std::fs::canonicalize(src)
                    .ok()
                    .zip(std::fs::canonicalize(dst).ok())
                    .is_some_and(|(src, dst)| src == dst)
        });
        // A separate backing store preserves overlapping self-insertions.
        // Ordinary native and FITS inputs can transfer each cursor directly.
        let policy = || TempStoragePolicy::Auto {
            memory_budget_bytes: 8 * 1024 * 1024,
            scratch: ScratchSpace::SystemTemp,
        };
        let mut snapshot = aliased
            .then(|| TempLattice::new(self.shape.clone(), policy()))
            .transpose()?;
        let mut snapshot_mask = (aliased && mask.is_some())
            .then(|| TempLattice::new(self.shape.clone(), policy()))
            .transpose()?;
        let mut remaining = 1024 * 1024 / T::ELEM_SIZE;
        let cursor_shape: Vec<_> = source
            .nice_cursor_shape()
            .iter()
            .zip(&self.shape)
            .map(|(&preferred, &overlap)| {
                let length = preferred.max(1).min(overlap).min(remaining);
                remaining /= length;
                length
            })
            .collect();
        let cursors = || {
            TraversalCursorIter::new(
                self.shape.clone(),
                cursor_shape.clone(),
                TraversalSpec::tiles(),
            )
        };
        let stride = vec![1; self.shape.len()];
        for cursor in cursors() {
            let cursor = cursor?;
            let from: Vec<_> = self
                .from
                .iter()
                .zip(&cursor.position)
                .zip(&self.stride)
                .map(|((offset, position), step)| offset + position * step)
                .collect();
            let pixels = source.get_slice(&from, &cursor.shape, &self.stride)?;
            if pixels.shape() != cursor.shape.as_slice() {
                return Err(ImageError::ShapeMismatch {
                    expected: cursor.shape.clone(),
                    got: pixels.shape().to_vec(),
                });
            }
            let valid = if mask.is_some() {
                let mut valid = source.get_mask_slice(&from, &cursor.shape, &self.stride)?;
                if let Some(valid) = &valid
                    && valid.shape() != pixels.shape()
                {
                    return Err(ImageError::ShapeMismatch {
                        expected: pixels.shape().to_vec(),
                        got: valid.shape().to_vec(),
                    });
                }
                // A strided LCSlicer selects only a rectangular lattice section.
                if self.stride == stride {
                    self.source_selection
                        .apply_window_masks(&mut valid, &from, &cursor.shape);
                }
                Some(valid.unwrap_or_else(|| ArrayD::from_elem(IxDyn(&cursor.shape), true)))
            } else {
                None
            };
            if let Some(saved) = &mut snapshot {
                validate_insert_window(&self.shape, &cursor.position, &pixels, valid.as_ref())?;
                saved.put_slice(&pixels, &cursor.position)?;
                if let Some((saved, valid)) = snapshot_mask.as_mut().zip(valid) {
                    saved.put_slice(&valid, &cursor.position)?;
                }
            } else {
                self.write_window(
                    target,
                    &cursor.position,
                    &pixels,
                    mask.as_deref().zip(valid.as_ref()),
                )?;
            }
        }
        if let Some(saved) = snapshot {
            for cursor in cursors() {
                let cursor = cursor?;
                let pixels = saved.get_slice(&cursor.position, &cursor.shape, &stride)?;
                let valid = snapshot_mask
                    .as_ref()
                    .map(|mask| mask.get_slice(&cursor.position, &cursor.shape, &stride))
                    .transpose()?;
                self.write_window(
                    target,
                    &cursor.position,
                    &pixels,
                    mask.as_deref().zip(valid.as_ref()),
                )?;
            }
        }
        Ok(())
    }

    fn write_window<T: ImagePixel>(
        &self,
        target: &mut dyn MutableImageInterface<T>,
        position: &[usize],
        pixels: &ArrayD<T>,
        mask: Option<(&str, &ArrayD<bool>)>,
    ) -> Result<(), ImageError> {
        let to = self
            .to
            .iter()
            .zip(position)
            .map(|(&offset, &pos)| {
                offset
                    .checked_add(pos)
                    .ok_or_else(|| ImageError::ShapeMismatch {
                        expected: target.shape().to_vec(),
                        got: position.to_vec(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        validate_insert_window(target.shape(), &to, pixels, mask.map(|(_, valid)| valid))?;
        target.put_slice(pixels, &to)?;
        if let Some((name, valid)) = mask {
            target.put_mask_slice(name, valid, &to)?;
        }
        Ok(())
    }
}

fn validate_insert_window<T>(
    full_shape: &[usize],
    start: &[usize],
    pixels: &ArrayD<T>,
    valid: Option<&ArrayD<bool>>,
) -> Result<(), ImageError> {
    if let Some(valid) = valid
        && valid.shape() != pixels.shape()
    {
        return Err(ImageError::ShapeMismatch {
            expected: pixels.shape().to_vec(),
            got: valid.shape().to_vec(),
        });
    }
    if start.len() != full_shape.len() || pixels.ndim() != full_shape.len() {
        return Err(ImageError::ShapeMismatch {
            expected: full_shape.to_vec(),
            got: if pixels.ndim() != full_shape.len() {
                pixels.shape().to_vec()
            } else {
                start.to_vec()
            },
        });
    }
    if start
        .iter()
        .zip(pixels.shape())
        .zip(full_shape)
        .any(|((&origin, &extent), &limit)| {
            origin.checked_add(extent).is_none_or(|end| end > limit)
        })
    {
        return Err(ImageError::ShapeMismatch {
            expected: full_shape.to_vec(),
            got: start
                .iter()
                .zip(pixels.shape())
                .map(|(&s, &n)| s.saturating_add(n))
                .collect(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::RecordValue;
    use casa_core::measures::direction::DirectionRef;
    use casa_images::{ImageInfo, PagedImage};
    use casa_lattices::LatticeError;

    use super::*;

    fn make_coords_2d() -> CoordinateSystem {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-5, 1e-5],
            [0.0, 0.0],
        ));
        coords
    }

    type PixelReader = Box<dyn Fn(&[usize], &[usize]) -> Result<ArrayD<f32>, ImageError>>;
    type MaskReader = Box<dyn Fn(&[usize], &[usize]) -> Result<Option<ArrayD<bool>>, ImageError>>;

    struct ScriptedInsertSource {
        shape: Vec<usize>,
        name: Option<PathBuf>,
        read_pixels: PixelReader,
        read_mask: MaskReader,
    }

    impl Lattice<f32> for ScriptedInsertSource {
        fn shape(&self) -> &[usize] {
            &self.shape
        }

        fn nice_cursor_shape(&self) -> Vec<usize> {
            vec![2, 1]
        }

        fn get_at(&self, _position: &[usize]) -> Result<f32, LatticeError> {
            Err(LatticeError::InvalidTraversal("unused".into()))
        }

        fn get_slice(
            &self,
            start: &[usize],
            shape: &[usize],
            _stride: &[usize],
        ) -> Result<ArrayD<f32>, LatticeError> {
            (self.read_pixels)(start, shape).map_err(|error| LatticeError::Table(error.to_string()))
        }
    }

    impl ImageInterface<f32> for ScriptedInsertSource {
        fn as_any(&self) -> Option<&dyn Any> {
            None
        }

        fn coordinates(&self) -> &CoordinateSystem {
            static COORDS: std::sync::OnceLock<CoordinateSystem> = std::sync::OnceLock::new();
            COORDS.get_or_init(make_coords_2d)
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
            self.name.as_deref()
        }

        fn get_mask_slice(
            &self,
            start: &[usize],
            shape: &[usize],
            _stride: &[usize],
        ) -> Result<Option<ArrayD<bool>>, ImageError> {
            (self.read_mask)(start, shape)
        }
    }

    fn make_target(path: &Path, shape: &[usize]) -> (ArrayD<f32>, ArrayD<bool>) {
        let pixels = ArrayD::from_elem(IxDyn(shape), -1.0f32);
        let mut mask = ArrayD::from_elem(IxDyn(shape), false);
        mask[[0, 0]] = true;
        let mut image = PagedImage::<f32>::create_with_tile_shape(
            shape.to_vec(),
            vec![2, 2],
            make_coords_2d(),
            path,
        )
        .unwrap();
        image.put_slice(&pixels, &[0, 0]).unwrap();
        image.put_mask("mask0", &mask).unwrap();
        image.set_default_mask("mask0").unwrap();
        image.save().unwrap();
        (pixels, mask)
    }

    #[test]
    fn insert_rejects_mismatched_shapes_before_mutation_and_allows_retry() {
        let dir = tempfile::tempdir().unwrap();
        let shape = vec![4, 4];
        let cases = [
            ("2x1_vs_1x2", vec![2, 1], vec![1, 2]),
            ("rank1_mask", vec![2, 1], vec![2]),
            ("rank3_mask", vec![2, 1], vec![2, 1, 1]),
            ("pixel_1x2_vs_cursor", vec![1, 2], vec![1, 2]),
        ];
        for aliased in [false, true] {
            for (label, pix_shape, mask_shape) in &cases {
                let path = dir.path().join(format!("{aliased}_{label}.image"));
                let (sentinel_pix, sentinel_mask) = make_target(&path, &shape);
                let mut target = PagedImage::<f32>::open(&path).unwrap();
                let pix_shape = pix_shape.clone();
                let mask_shape = mask_shape.clone();
                let source = ScriptedInsertSource {
                    shape: shape.clone(),
                    name: aliased.then(|| path.clone()),
                    read_pixels: Box::new(move |_, _| {
                        Ok(ArrayD::from_elem(IxDyn(&pix_shape), 9.0))
                    }),
                    read_mask: Box::new(move |_, _| {
                        Ok(Some(ArrayD::from_elem(IxDyn(&mask_shape), true)))
                    }),
                };
                let plan = ImageInsertion::new(&source, &target, None, &[0.0, 0.0])
                    .unwrap()
                    .unwrap();
                let err = plan.copy(&source, &mut target).unwrap_err();
                assert!(
                    matches!(err, ImageError::ShapeMismatch { .. }),
                    "{aliased} {label}: {err:?}"
                );
                target.save().unwrap();
                drop(target);

                let mut reopened = PagedImage::<f32>::open(&path).unwrap();
                assert_eq!(reopened.get().unwrap(), sentinel_pix);
                assert_eq!(reopened.get_mask().unwrap(), Some(sentinel_mask));

                let good = ScriptedInsertSource {
                    shape: shape.clone(),
                    name: aliased.then(|| path.clone()),
                    read_pixels: Box::new(|start, count| {
                        Ok(ArrayD::from_shape_fn(IxDyn(count), |i| {
                            (start[0] + i[0] + 10 * (start[1] + i[1])) as f32
                        }))
                    }),
                    read_mask: Box::new(|start, count| {
                        Ok(Some(ArrayD::from_shape_fn(IxDyn(count), |i| {
                            (start[0] + i[0] + start[1] + i[1]) % 2 == 0
                        })))
                    }),
                };
                let plan = ImageInsertion::new(&good, &reopened, None, &[0.0, 0.0])
                    .unwrap()
                    .unwrap();
                plan.copy(&good, &mut reopened).unwrap();
                reopened.save().unwrap();
                drop(reopened);

                let final_img = PagedImage::<f32>::open(&path).unwrap();
                assert_eq!(
                    final_img.get().unwrap(),
                    ArrayD::from_shape_fn(IxDyn(&shape), |p| (p[0] + 10 * p[1]) as f32)
                );
                assert_eq!(
                    final_img.get_mask().unwrap(),
                    Some(ArrayD::from_shape_fn(IxDyn(&shape), |p| {
                        (p[0] + p[1]) % 2 == 0
                    }))
                );
            }
        }
    }

    #[test]
    fn insert_preserves_first_tile_and_rejects_mismatched_second_tile() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("second_tile.image");
        let shape = vec![4, 4];
        let (mut expected_pix, mut expected_mask) = make_target(&path, &shape);
        let mut target = PagedImage::<f32>::open(&path).unwrap();
        let calls = AtomicUsize::new(0);
        let source = ScriptedInsertSource {
            shape: shape.clone(),
            name: None,
            read_pixels: Box::new(|_, count| {
                Ok(ArrayD::from_shape_vec(IxDyn(count), vec![10.0, 11.0]).unwrap())
            }),
            read_mask: Box::new(move |_, _| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(Some(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![false, true]).unwrap(),
                    ))
                } else {
                    Ok(Some(
                        ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![true, true]).unwrap(),
                    ))
                }
            }),
        };
        let plan = ImageInsertion::new(&source, &target, None, &[0.0, 0.0])
            .unwrap()
            .unwrap();
        let err = plan.copy(&source, &mut target).unwrap_err();
        assert!(matches!(err, ImageError::ShapeMismatch { .. }), "{err:?}");
        target.save().unwrap();
        drop(target);

        expected_pix[[0, 0]] = 10.0;
        expected_pix[[1, 0]] = 11.0;
        expected_mask[[0, 0]] = false;
        expected_mask[[1, 0]] = true;
        let reopened = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(reopened.get().unwrap(), expected_pix);
        assert_eq!(reopened.get_mask().unwrap(), Some(expected_mask));
    }

    #[test]
    fn validate_insert_window_rejects_overflow_and_rank_mismatch() {
        let pixels = ArrayD::from_elem(IxDyn(&[2, 1]), 1.0f32);
        let bad_mask = ArrayD::from_elem(IxDyn(&[1, 2]), true);
        assert!(validate_insert_window(&[4, 4], &[0, 0], &pixels, Some(&bad_mask)).is_err());
        assert!(validate_insert_window(&[4, 4], &[usize::MAX, 0], &pixels, None).is_err());
        assert!(validate_insert_window(&[4, 4], &[3, 0], &pixels, None).is_err());
        assert!(
            validate_insert_window(
                &[4, 4],
                &[0, 0],
                &ArrayD::from_elem(IxDyn(&[2]), 1.0f32),
                None
            )
            .is_err()
        );
        assert!(validate_insert_window(&[4, 4], &[1, 1], &pixels, None).is_ok());
    }
}
