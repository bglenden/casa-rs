// SPDX-License-Identifier: LGPL-3.0-or-later
//! Geometry checks for CASA image concatenation.

use std::path::Path;

use casa_coordinates::{
    CoordinateModel, CoordinateSystem, CoordinateType, SpectralCoordinate, StokesCoordinate,
    TabularCoordinate,
};

use casa_lattices::{TraversalIter, TraversalSpec};

use crate::{
    ImageBeamSet, ImageError, ImageInfo, ImageInterface, ImagePixel, MutableImageInterface,
};

/// An input image's geometry and diagnostic name.
pub struct ConcatInput<'a> {
    /// The filename supplied to the image opener.
    pub path: &'a Path,
    /// CASA pixel shape.
    pub shape: &'a [usize],
    /// The image's coordinate system.
    pub coordinates: &'a CoordinateSystem,
    /// Image metadata, including restoring beams.
    pub image_info: &'a ImageInfo,
    /// Brightness unit as stored in the image.
    pub brightness_unit: &'a str,
}

/// Validated geometry for combining image pixels in order.
pub struct ConcatenationPlan {
    /// The concatenation axis in pixel order.
    pub axis: usize,
    /// Indices of the inputs in the order used for the result.
    pub order: Vec<usize>,
    /// Combined image shape.
    pub shape: Vec<usize>,
    /// Coordinate system of the output.
    pub coordinates: CoordinateSystem,
    /// The index of the rebuilt coordinate, if one changed.
    pub changed_coordinate: Option<usize>,
    /// Image metadata from the first image and the combined restoring beams.
    pub image_info: ImageInfo,
    /// Original beam source for each input after broadcast-equivalent beams are merged.
    pub beam_sources: Vec<usize>,
    /// Diagnostics for accepted differences between source grids.
    pub warnings: Vec<String>,
}

struct Axis {
    coordinate: usize,
    kind: CoordinateType,
    name: String,
    unit: String,
    reference_pixel: f64,
    reference_value: f64,
    increment: f64,
}

fn axes(coordinates: &CoordinateSystem) -> Result<Vec<Axis>, ImageError> {
    let mut output = Vec::new();
    for index in 0..coordinates.n_coordinates() {
        let coordinate = coordinates.coordinate(index);
        let kind = coordinate.coordinate_type();
        let names = coordinate.axis_names();
        let units = coordinate.axis_units();
        let increments = coordinate.increment();
        let pixels = coordinate.reference_pixel();
        let values = coordinate.reference_value();
        for (i, axis) in coordinates
            .coordinate_pixel_axes(index)
            .expect("existing coordinate")
            .into_iter()
            .enumerate()
        {
            let Some(axis) = axis else {
                continue;
            };
            let (
                Some(name),
                Some(unit),
                Some(&reference_pixel),
                Some(&reference_value),
                Some(&increment),
            ) = (
                names.get(i),
                units.get(i),
                pixels.get(i),
                values.get(i),
                increments.get(i),
            )
            else {
                return Err(ImageError::InvalidMetadata(
                    "coordinate pixel axis metadata is incomplete".into(),
                ));
            };
            output.push((
                axis,
                Axis {
                    coordinate: index,
                    kind,
                    name: name.clone(),
                    unit: unit.clone(),
                    reference_pixel,
                    reference_value,
                    increment,
                },
            ));
        }
    }
    output.sort_unstable_by_key(|(axis, _)| *axis);
    if output.len() != coordinates.n_pixel_axes()
        || output
            .iter()
            .enumerate()
            .any(|(expected, (axis, _))| *axis != expected)
    {
        return Err(ImageError::InvalidMetadata(
            "coordinate pixel axes are not contiguous".into(),
        ));
    }
    Ok(output.into_iter().map(|(_, axis)| axis).collect())
}

/// Sample one public pixel axis while keeping the other axes at their
/// reference pixels. Pixel and world order may differ between inputs.
struct AxisSampler<'a> {
    coordinates: &'a CoordinateSystem,
    pixel: Vec<f64>,
    pixel_axis: usize,
    world_axis: usize,
}

impl<'a> AxisSampler<'a> {
    // Fuse setup and conversion for isolated endpoints. Separate calls
    // here slow down contiguous joins, which never rebuild a grid.
    #[inline(always)]
    fn new(input: &ConcatInput<'a>, axes: &[Axis], axis: usize) -> Result<Self, ImageError> {
        let world_axis = input
            .coordinates
            .pixel_axis_to_world_axis(axis)
            .ok_or_else(|| {
                ImageError::InvalidMetadata(
                    "concatenation pixel axis has no visible world coordinate".into(),
                )
            })?;
        Ok(Self {
            coordinates: input.coordinates,
            pixel: axes.iter().map(|axis| axis.reference_pixel).collect(),
            pixel_axis: axis,
            world_axis,
        })
    }

    #[inline(always)]
    fn world_at(&mut self, pixel: f64) -> Result<f64, ImageError> {
        self.pixel[self.pixel_axis] = pixel;
        Ok(self.coordinates.to_world(&self.pixel)?[self.world_axis])
    }
}

fn world_at(
    input: &ConcatInput<'_>,
    axes: &[Axis],
    axis: usize,
    pixel: f64,
) -> Result<f64, ImageError> {
    AxisSampler::new(input, axes, axis)?.world_at(pixel)
}

fn near(lhs: f64, rhs: f64) -> bool {
    lhs == rhs || (lhs - rhs).abs() <= 1e-13 * lhs.abs().max(rhs.abs())
}

fn mismatch(warnings: &mut Vec<String>, relax: bool, message: &str) -> Result<(), ImageError> {
    if !relax {
        return Err(ImageError::CasaSelection(message.into()));
    }
    if !warnings.iter().any(|warning| warning == message) {
        warnings.push(message.to_string());
    }
    Ok(())
}

fn resolve_axis(
    inputs: &[ConcatInput<'_>],
    bases: &[Vec<Axis>],
    axis: i64,
) -> Result<usize, ImageError> {
    let mut selected_axis = None;
    for (input, axes) in inputs.iter().zip(bases) {
        let resolved = if axis >= 0 {
            let axis = axis as usize;
            if axis >= input.shape.len() {
                return Err(ImageError::CasaSelection(format!(
                    "Specified zero-based value of axis exceeds number of dimensions in {}",
                    input.path.display()
                )));
            }
            axis
        } else {
            axes.iter()
                .position(|axis| axis.kind == CoordinateType::Spectral)
                .ok_or_else(|| {
                    ImageError::CasaSelection(format!(
                        "Image {} has no spectral axis",
                        input.path.display()
                    ))
                })?
        };
        if selected_axis
            .replace(resolved)
            .is_some_and(|previous| previous != resolved)
        {
            return Err(ImageError::CasaSelection(
                "Spectral axis numbers between images are not the same".into(),
            ));
        }
        if axes.len() != input.shape.len() {
            return Err(ImageError::CasaSelection(
                "Pixel axis has been removed for concatenation axis".into(),
            ));
        }
        if input.shape.contains(&0) {
            return Err(ImageError::InvalidMetadata(
                "concatenation needs nonempty axes".into(),
            ));
        }
    }
    selected_axis.ok_or_else(|| ImageError::InvalidMetadata("no concatenation axis".into()))
}

impl ConcatenationPlan {
    /// Check dimensions and coordinates, optionally reordering inputs.
    /// A negative axis selects the spectral axis of each image.
    ///
    /// # Errors
    ///
    /// An invalid axis, incompatible shapes, or grids that CASA rejects.
    pub fn new(
        inputs: &[ConcatInput<'_>],
        axis: i64,
        relax: bool,
        reorder: bool,
    ) -> Result<Self, ImageError> {
        if inputs.len() < 2 {
            return Err(ImageError::CasaSelection(
                "You must provide at least two images to concatentate".into(),
            ));
        }
        Self::checked(inputs, axis, relax, reorder)
    }

    /// Validate the ordered members listed in a published concatenation.
    /// A published descriptor can list a single image.
    ///
    /// # Errors
    /// Returns an error for a missing member or incompatible geometry.
    pub fn from_manifest(inputs: &[ConcatInput<'_>], axis: i64) -> Result<Self, ImageError> {
        if inputs.is_empty() {
            return Err(ImageError::CasaSelection(
                "No lattices set in imageconcat.json".into(),
            ));
        }
        Self::checked(inputs, axis, true, false)
    }

    fn checked(
        inputs: &[ConcatInput<'_>],
        axis: i64,
        relax: bool,
        reorder: bool,
    ) -> Result<Self, ImageError> {
        let bases: Vec<_> = inputs
            .iter()
            .map(|input| axes(input.coordinates))
            .collect::<Result<_, _>>()?;
        let axis = resolve_axis(inputs, &bases, axis)?;
        let mut order: Vec<_> = (0..inputs.len()).collect();
        let increasing = bases[0][axis].increment > 0.0;
        if (!relax || reorder)
            && bases
                .iter()
                .any(|axes| (axes[axis].increment > 0.0) != increasing)
        {
            return Err(ImageError::CasaSelection(
                "Coordinate axes in different images with opposing increment signs is not permitted if relax=false or reorder=true".into(),
            ));
        }
        if reorder {
            let locations = inputs
                .iter()
                .zip(&bases)
                .map(|(input, axes)| {
                    let pixel = if increasing {
                        0.0
                    } else {
                        (input.shape[axis] - 1) as f64
                    };
                    world_at(input, axes, axis, pixel)
                })
                .collect::<Result<Vec<_>, _>>()?;
            order.sort_by(|&left, &right| {
                let order = locations[left].total_cmp(&locations[right]);
                if increasing { order } else { order.reverse() }
            });
        }
        let first = &inputs[order[0]];
        let reference = &bases[order[0]];
        let mut output = Self {
            axis,
            order,
            shape: first.shape.to_vec(),
            coordinates: first.coordinates.clone(),
            changed_coordinate: None,
            image_info: first.image_info.clone(),
            beam_sources: (0..inputs.len()).collect(),
            warnings: Vec::new(),
        };
        let mut previous = output.order[0];
        let mut first_gap = None;
        let selected = &reference[axis];
        let mut stokes = match first.coordinates.coordinate(selected.coordinate) {
            CoordinateModel::Stokes(coordinate) => coordinate.stokes().to_vec(),
            _ => Vec::new(),
        };
        for (position, &index) in output.order.iter().enumerate().skip(1) {
            let input = &inputs[index];
            let current = &bases[index];
            if input.shape.len() != first.shape.len() {
                return Err(ImageError::CasaSelection(
                    "Images do not have the same number of dimensions".into(),
                ));
            }
            if first
                .shape
                .iter()
                .zip(input.shape)
                .enumerate()
                .any(|(i, (a, b))| i != axis && a != b)
            {
                return Err(ImageError::CasaSelection(
                    "Lattice shapes are not the same on non-concatenation axes".into(),
                ));
            }
            if first.coordinates.n_coordinates() != input.coordinates.n_coordinates() {
                return Err(ImageError::CasaSelection(
                    "Images have inconsistent numbers of coordinates".into(),
                ));
            }
            if current[axis].kind != selected.kind {
                return Err(ImageError::CasaSelection(
                    "Coordinate types for concatenation axis are inconsistent".into(),
                ));
            }
            let next_len = output.shape[axis]
                .checked_add(input.shape[axis])
                .ok_or_else(|| {
                    ImageError::InvalidMetadata("concatenated axis length overflows".into())
                })?;
            let combined = combine_beams(
                &output.image_info.beam_set,
                &input.image_info.beam_set,
                selected.kind,
                [output.shape[axis], input.shape[axis]],
                relax,
                &mut output.warnings,
            )?;
            if !combined.is_empty()
                && combined == output.image_info.beam_set
                && match selected.kind {
                    CoordinateType::Spectral => combined.n_channels() == 1,
                    CoordinateType::Stokes => combined.n_stokes() == 1,
                    _ => false,
                }
            {
                output.beam_sources[index] = output.order[0];
            }
            output.image_info.beam_set = combined;
            if reference.iter().zip(current).any(|(a, b)| a.name != b.name) {
                mismatch(&mut output.warnings, relax, "Image axis names differ")?;
            }
            if reference.iter().zip(current).any(|(a, b)| a.unit != b.unit) {
                mismatch(&mut output.warnings, relax, "Image axis units differ")?;
            }
            if input.brightness_unit != first.brightness_unit {
                mismatch(
                    &mut output.warnings,
                    true,
                    &format!(
                        "Image units differ. Image units of the first image ({}) will be used for the output image",
                        first.brightness_unit
                    ),
                )?;
            }
            if first_gap.is_none() {
                let contiguous = if let CoordinateModel::Stokes(coordinate) =
                    input.coordinates.coordinate(current[axis].coordinate)
                {
                    if coordinate
                        .stokes()
                        .iter()
                        .any(|label| stokes.contains(label))
                    {
                        false
                    } else {
                        stokes.extend_from_slice(coordinate.stokes());
                        true
                    }
                } else {
                    let prior = &inputs[previous];
                    let last = world_at(
                        prior,
                        &bases[previous],
                        axis,
                        (prior.shape[axis] - 1) as f64,
                    )?;
                    let before = world_at(input, current, axis, -1.0)?;
                    (last - before).abs() <= 0.01 * bases[previous][axis].increment.abs()
                };
                if !contiguous {
                    first_gap = Some(position);
                    mismatch(
                        &mut output.warnings,
                        relax,
                        "Images are not contiguous along the concatenation axis",
                    )?;
                }
            }
            for (nonconcat, (old, new)) in reference.iter().zip(current).enumerate() {
                if nonconcat == axis {
                    continue;
                }
                for (matches, property) in [
                    (
                        near(old.reference_pixel, new.reference_pixel),
                        "reference pixels",
                    ),
                    (
                        near(old.reference_value, new.reference_value),
                        "reference values",
                    ),
                    (near(old.increment, new.increment), "increments"),
                ] {
                    if !matches {
                        mismatch(
                            &mut output.warnings,
                            relax,
                            &format!(
                                "Image {property} are different on non-concatenation axis {}",
                                nonconcat + 1
                            ),
                        )?;
                    }
                }
            }
            output.shape[axis] = next_len;
            previous = index;
        }
        if first_gap.is_none()
            && let CoordinateModel::Stokes(original) =
                first.coordinates.coordinate(selected.coordinate)
            && stokes.len() > original.stokes().len()
        {
            output
                .coordinates
                .replace_coordinate(selected.coordinate, StokesCoordinate::new(stokes));
            output.changed_coordinate = Some(selected.coordinate);
        }
        if let Some(first_gap) = first_gap {
            output.rebuild_axis(inputs, &bases, selected, first_gap)?;
        }
        Ok(output)
    }

    fn rebuild_axis(
        &mut self,
        inputs: &[ConcatInput<'_>],
        bases: &[Vec<Axis>],
        axis: &Axis,
        first_gap: usize,
    ) -> Result<(), ImageError> {
        let original = self.coordinates.coordinate(axis.coordinate);
        if original.n_pixel_axes() != 1 || original.n_world_axes() != 1 {
            self.warnings
                .push("CoordinateSystem set to that of first image".into());
            return Ok(());
        }
        let mut world: Vec<f64> = Vec::with_capacity(self.shape[self.axis]);
        let mut increment = None;
        let mut usable = 0;
        'inputs: for (position, &index) in self.order.iter().enumerate() {
            let mut sampler = AxisSampler::new(&inputs[index], &bases[index], self.axis)?;
            for pixel in 0..inputs[index].shape[self.axis] {
                let value = sampler.world_at(pixel as f64)?;
                if !value.is_finite() {
                    self.warnings
                        .push("CoordinateSystem set to that of first image".into());
                    break 'inputs;
                }
                if let Some(&previous) = world.last() {
                    let step = value - previous;
                    let first = *increment.get_or_insert(step);
                    if (step * first).partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
                        self.warnings
                            .push("CoordinateSystem set to that of first image".into());
                        break 'inputs;
                    }
                }
                world.push(value);
            }
            if position >= first_gap {
                usable = world.len();
            }
        }
        if usable < 2 {
            return Ok(());
        }
        // CASA keeps the most recent valid grid when a later input makes it nonmonotonic.
        world.truncate(usable);
        let pixels = (0..world.len()).map(|i| i as f64).collect();
        let coordinate = if let CoordinateModel::Spectral(spectral) = original {
            // Casacore derives the nominal increment from the endpoints of
            // the retained grid, even when the first channels are contiguous.
            let last = world.len() - 1;
            let reference = world[0];
            let increment = (world[last] - reference) / last as f64;
            world.shrink_to_fit();
            CoordinateModel::from(SpectralCoordinate::from_tabular(
                spectral.frequency_ref(),
                pixels,
                world,
                reference,
                increment,
                0.0,
                spectral.rest_frequency(),
            )?)
        } else {
            CoordinateModel::from(TabularCoordinate::new(
                pixels,
                world,
                axis.name.clone(),
                axis.unit.clone(),
            ))
        };
        self.coordinates
            .replace_coordinate(axis.coordinate, coordinate);
        self.changed_coordinate = Some(axis.coordinate);
        Ok(())
    }
}

fn combine_beams(
    original: &ImageBeamSet,
    next: &ImageBeamSet,
    kind: CoordinateType,
    lengths: [usize; 2],
    relax: bool,
    warnings: &mut Vec<String>,
) -> Result<ImageBeamSet, ImageError> {
    if original.is_empty() != next.is_empty() {
        mismatch(
            warnings,
            relax,
            "One image does not have a beam while another does",
        )?;
        return Ok(ImageBeamSet::empty());
    }
    if original.is_empty() {
        return Ok(ImageBeamSet::empty());
    }
    let [channels, stokes] = [
        [original.n_channels(), next.n_channels()],
        [original.n_stokes(), next.n_stokes()],
    ];
    let expand = |sizes: [usize; 2]| sizes[0] == sizes[1] || sizes.contains(&1);
    let shape_error = || ImageError::InvalidMetadata("incompatible restoring beam grid".into());
    let equivalent = original.equivalent(next);
    if kind == CoordinateType::Spectral {
        if !expand(stokes)
            || !channels
                .into_iter()
                .zip(lengths)
                .all(|(count, len)| count == 1 || count == len)
        {
            return Err(shape_error());
        }
        if channels[0] == 1 && equivalent {
            return Ok(original.clone());
        }
        let planes = stokes[0].max(stokes[1]);
        let grid = [(original, lengths[0]), (next, lengths[1])]
            .into_iter()
            .flat_map(|(set, count)| {
                (0..count).map(move |channel| {
                    (0..planes).map(|plane| *set.beam(channel, plane)).collect()
                })
            })
            .collect();
        return Ok(ImageBeamSet::from_grid(grid));
    }
    if kind == CoordinateType::Stokes {
        if !expand(channels)
            || !stokes
                .into_iter()
                .zip(lengths)
                .all(|(count, len)| count == 1 || count == len)
        {
            return Err(shape_error());
        }
        if stokes[0] == 1 && equivalent {
            return Ok(original.clone());
        }
        let grid = (0..channels[0].max(channels[1]))
            .map(|channel| {
                [(original, lengths[0]), (next, lengths[1])]
                    .into_iter()
                    .flat_map(|(set, count)| (0..count).map(move |plane| *set.beam(channel, plane)))
                    .collect()
            })
            .collect();
        return Ok(ImageBeamSet::from_grid(grid));
    }
    if !expand(channels) || !expand(stokes) {
        return Err(shape_error());
    }
    let max_channels = channels[0].max(channels[1]);
    let max_stokes = stokes[0].max(stokes[1]);
    for (index, set) in [original, next].into_iter().enumerate() {
        if channels[index] == max_channels && stokes[index] == max_stokes {
            if !equivalent {
                mismatch(warnings, relax, "Beams of images are not equivalent")?;
            }
            return Ok(set.clone());
        }
    }
    mismatch(
        warnings,
        relax,
        "One beam set varies in frequency, the other in polarization",
    )?;
    Ok(if channels[0] == max_channels {
        original
    } else {
        next
    }
    .clone())
}

/// Copy one input at `offset` along the concatenation axis in bounded tiles.
/// The output mask receives true where an input has no mask.
///
/// # Errors
///
/// An incompatible destination or a read or write failure.
pub fn copy_concatenated_input<T: ImagePixel>(
    input: &dyn ImageInterface<T>,
    output: &mut dyn MutableImageInterface<T>,
    axis: usize,
    offset: usize,
    mask: Option<&str>,
) -> Result<(), ImageError> {
    let input_shape = input.shape();
    let output_shape = output.shape();
    if axis >= input_shape.len()
        || input_shape.len() != output_shape.len()
        || input_shape
            .iter()
            .zip(output_shape)
            .enumerate()
            .any(|(i, (a, b))| i != axis && a != b)
        || offset
            .checked_add(input_shape[axis])
            .is_none_or(|end| end > output_shape[axis])
    {
        return Err(ImageError::ShapeMismatch {
            expected: output_shape.to_vec(),
            got: input_shape.to_vec(),
        });
    }
    let steps = vec![1; input_shape.len()];
    for chunk in TraversalIter::new(input, TraversalSpec::tiles()) {
        let chunk = chunk?;
        let mut destination = chunk.cursor.position.clone();
        destination[axis] += offset;
        if let Some(name) = mask {
            let valid = input
                .get_mask_slice(&chunk.cursor.position, chunk.data.shape(), &steps)?
                .unwrap_or_else(|| ndarray::ArrayD::from_elem(chunk.data.raw_dim(), true));
            output.put_mask_slice(name, &valid, &destination)?;
        }
        output.put_slice(&chunk.data, &destination)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GaussianBeam, TempImage, TempStoragePolicy};
    use casa_coordinates::StokesType;
    use casa_core::measures::frequency::FrequencyRef;

    #[test]
    fn gapped_spectral_increment_uses_the_retained_grid() {
        let info = ImageInfo::default();
        let systems = [1_421_000_000., 1_420_000_000., 1_421_000_000.].map(|first| {
            let mut coords = CoordinateSystem::new();
            coords.add_coordinate(SpectralCoordinate::new(
                FrequencyRef::LSRK,
                first,
                -125_000.,
                0.,
                1_420_405_752.,
            ));
            coords
        });
        let inputs = systems.each_ref().map(|coordinates| ConcatInput {
            path: Path::new("spectrum"),
            shape: &[4],
            coordinates,
            image_info: &info,
            brightness_unit: "",
        });

        // A repeated first band adds pixels but does not extend the last
        // monotonic lookup table. Both tables still span seven intervals.
        for count in [2, 3] {
            let plan = ConcatenationPlan::new(&inputs[..count], -1, true, false).unwrap();
            assert_eq!(plan.shape, [4 * count]);
            let restored = CoordinateSystem::from_record(&plan.coordinates.to_record()).unwrap();
            for cs in [&plan.coordinates, &restored] {
                assert_eq!(cs.to_world(&[4.]).unwrap(), [1_420_000_000.]);
                assert_eq!(cs.coordinate(0).increment(), [-1_375_000. / 7.]);
            }
        }
    }

    #[test]
    fn spectral_concat_merges_unequal_per_plane_beam_counts_without_panicking() {
        let b0 = GaussianBeam::new(1e-4, 5e-5, 0.0);
        let b1 = GaussianBeam::new(2e-4, 1e-4, 0.2);
        let b2 = GaussianBeam::new(3e-4, 1.5e-4, 0.4);
        let info_a = ImageInfo {
            beam_set: ImageBeamSet::from_grid(vec![vec![b0], vec![b1]]),
            ..ImageInfo::default()
        };
        let info_b = ImageInfo {
            beam_set: ImageBeamSet::from_grid(vec![vec![b0], vec![b1], vec![b2]]),
            ..ImageInfo::default()
        };
        let mut cs_a = CoordinateSystem::new();
        cs_a.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.0e9,
            1.0e6,
            0.0,
            1.0e9,
        ));
        let mut cs_b = CoordinateSystem::new();
        cs_b.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.002e9,
            1.0e6,
            0.0,
            1.0e9,
        ));
        let inputs = [
            ConcatInput {
                path: Path::new("a"),
                shape: &[2],
                coordinates: &cs_a,
                image_info: &info_a,
                brightness_unit: "Jy/beam",
            },
            ConcatInput {
                path: Path::new("b"),
                shape: &[3],
                coordinates: &cs_b,
                image_info: &info_b,
                brightness_unit: "Jy/beam",
            },
        ];
        let plan = ConcatenationPlan::new(&inputs, -1, false, false).unwrap();
        assert_eq!(plan.shape, [5]);
        assert_eq!(plan.image_info.beam_set.shape(), (5, 1));
        assert_eq!(*plan.image_info.beam_set.beam(0, 0), b0);
        assert_eq!(*plan.image_info.beam_set.beam(1, 0), b1);
        assert_eq!(*plan.image_info.beam_set.beam(2, 0), b0);
        assert_eq!(*plan.image_info.beam_set.beam(3, 0), b1);
        assert_eq!(*plan.image_info.beam_set.beam(4, 0), b2);
    }

    #[test]
    fn duplicate_stokes_with_relax_keeps_first_image_coordinate_system() {
        let info = ImageInfo::default();
        let coords = [StokesType::I, StokesType::Q, StokesType::Q].map(|stokes| {
            let mut cs = CoordinateSystem::new();
            cs.add_coordinate(StokesCoordinate::new(vec![stokes]));
            cs
        });
        let inputs = coords.each_ref().map(|coordinates| ConcatInput {
            path: Path::new("stokes"),
            shape: &[1],
            coordinates,
            image_info: &info,
            brightness_unit: "",
        });
        let plan = ConcatenationPlan::new(&inputs, 0, true, false).unwrap();
        assert_eq!(plan.shape, [3]);
        assert_eq!(plan.changed_coordinate, None);
        let CoordinateModel::Stokes(stokes) = plan.coordinates.coordinate(0) else {
            panic!("expected Stokes coordinate");
        };
        assert_eq!(stokes.stokes(), &[StokesType::I]);
        assert!(
            plan.warnings
                .iter()
                .any(|w| w == "CoordinateSystem set to that of first image")
        );
    }

    #[test]
    fn copy_concatenated_input_rejects_mismatched_shape_or_offset_before_writing() {
        let mut input = TempImage::<f32>::new(
            vec![2, 3],
            CoordinateSystem::new(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        input.set(5.0).unwrap();
        let mut output = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        output.set(1.0).unwrap();

        assert!(matches!(
            copy_concatenated_input(&input, &mut output, 0, 0, None),
            Err(ImageError::ShapeMismatch { .. })
        ));
        let mut valid_out = TempImage::<f32>::new(
            vec![3, 3],
            CoordinateSystem::new(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        valid_out.set(1.0).unwrap();
        assert!(matches!(
            copy_concatenated_input(&input, &mut valid_out, 0, 2, None),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            copy_concatenated_input(&input, &mut valid_out, 0, usize::MAX, None),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert_eq!(valid_out.get_at(&[0, 0]).unwrap(), 1.0);
    }
}
