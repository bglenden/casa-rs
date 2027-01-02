// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::ArrayD;
use ndarray::{Dimension, IxDyn};

use casa_images::{ImageError, ImageInterface, MutableImageInterface};

use super::super::super::axes::StridedSection;
use super::super::{SubimageOptions, SubimagePlan};
use super::{ComponentFitPixel, ImageComponentFit, SkyFit, fit_value};
use casa_images::bounded_read_cursor;

impl ImageComponentFit {
    /// Write requested model and residual products over the original image grid.
    ///
    /// Only fitted planes receive nonzero results. Output masks describe the
    /// source pixels, independently of the fitting region or expression mask.
    ///
    /// # Errors
    /// A product allocation, sample read, mask update or pixel write failed.
    pub fn write_images<'a, T: ComponentFitPixel>(
        &self,
        source: &dyn ImageInterface<T>,
        mut model: Option<&'a mut dyn MutableImageInterface<f32>>,
        mut residual: Option<&'a mut dyn MutableImageInterface<f32>>,
    ) -> Result<(), ImageError> {
        if model.is_none() && residual.is_none() {
            return Ok(());
        }
        let original = SubimagePlan::new(
            source,
            None,
            SubimageOptions {
                region: None,
                dropdeg: false,
                keepaxes: &[],
            },
        )?;
        let initial_validity = source.default_mask_name().is_some();
        let mut mask_names = [None, None];
        for (output, mask) in [&mut model, &mut residual].into_iter().zip(&mut mask_names) {
            if let Some(output) = output {
                original.copy_metadata(source, *output)?;
                if initial_validity {
                    *mask = Some(output.create_filled_pixel_mask(true)?);
                }
            }
        }
        let start = vec![0; source.ndim()];
        let stride = vec![1; source.ndim()];
        let section = StridedSection {
            start: &start,
            shape: source.shape(),
            stride: &stride,
        };
        for tile in section.cursors(bounded_read_cursor(source.shape().to_vec())?) {
            let tile = tile?;
            let position = tile.position;
            let shape = tile.shape;
            let valid = source.get_mask_slice(&position, &shape, &stride)?;
            if !self.tile_has_model(&position, &shape) {
                let zeros = ArrayD::zeros(IxDyn(&shape));
                for (output, mask) in [&mut model, &mut residual].into_iter().zip(&mut mask_names) {
                    if let Some(output) = output {
                        write_tile(*output, mask, &zeros, valid.as_ref(), &position)?;
                    }
                }
                continue;
            }
            let mut pixels = model.is_some().then(|| ArrayD::zeros(IxDyn(&shape)));
            let mut remainder = if residual.is_some() {
                Some(
                    source
                        .get_slice(&position, &shape, &stride)?
                        .mapv(T::fitting_value),
                )
            } else {
                None
            };
            let mut full_pixel = position.clone();
            for index in ndarray::indices(IxDyn(&shape)) {
                for ((absolute, &origin), &relative) in
                    full_pixel.iter_mut().zip(&position).zip(index.slice())
                {
                    *absolute = origin + relative;
                }
                if let Some(fit) = self.model_at(&full_pixel) {
                    let predicted = fit_value(fit, self.selected_xy(&full_pixel)) as f32;
                    if let Some(pixels) = &mut pixels {
                        pixels[&index] = predicted;
                    }
                    if let Some(remainder) = &mut remainder {
                        remainder[&index] -= predicted;
                    }
                } else if let Some(remainder) = &mut remainder {
                    remainder[&index] = 0.;
                }
            }
            for ((output, mask), slice) in [&mut model, &mut residual]
                .into_iter()
                .zip(&mut mask_names)
                .zip([pixels.as_ref(), remainder.as_ref()])
            {
                if let (Some(output), Some(slice)) = (output, slice) {
                    write_tile(*output, mask, slice, valid.as_ref(), &position)?;
                }
            }
        }
        Ok(())
    }

    fn tile_has_model(&self, position: &[usize], shape: &[usize]) -> bool {
        let selection = &self.selection;
        let contains = |axis: usize, coord: usize| {
            coord >= position[axis] && coord < position[axis] + shape[axis]
        };
        if selection
            .region
            .stokes_axis
            .is_some_and(|axis| !contains(axis, selection.stokes_pixel))
        {
            return false;
        }
        if selection
            .ancillary
            .iter()
            .any(|&(axis, index)| !contains(axis, index))
        {
            return false;
        }
        if let Some(axis) = selection.region.channel_axis {
            let start = position[axis];
            let end = start + shape[axis];
            let first = self.planes.partition_point(|plane| plane.channel < start);
            self.planes[first..]
                .iter()
                .take_while(|plane| plane.channel < end)
                .any(|plane| plane.model.is_some())
        } else {
            self.planes
                .first()
                .is_some_and(|plane| plane.model.is_some())
        }
    }

    fn model_at(&self, pixel: &[usize]) -> Option<&SkyFit> {
        let selection = &self.selection;
        if selection
            .region
            .stokes_axis
            .is_some_and(|axis| pixel[axis] != selection.stokes_pixel)
        {
            return None;
        }
        if selection
            .ancillary
            .iter()
            .any(|&(axis, index)| pixel[axis] != index)
        {
            return None;
        }
        let channel = selection.region.channel_axis.map_or(0, |axis| pixel[axis]);
        let index = self
            .planes
            .binary_search_by_key(&channel, |plane| plane.channel)
            .ok()?;
        self.planes[index].model.as_ref()
    }

    fn selected_xy(&self, pixel: &[usize]) -> [f64; 2] {
        std::array::from_fn(|i| {
            let axis = self.selection.sky_axes[i];
            (pixel[axis] as f64 - self.selection.region.start[axis] as f64)
                / self.selection.sky_stride[i] as f64
        })
    }
}

fn write_tile(
    output: &mut dyn MutableImageInterface<f32>,
    mask: &mut Option<String>,
    slice: &ArrayD<f32>,
    valid: Option<&ArrayD<bool>>,
    position: &[usize],
) -> Result<(), ImageError> {
    output.put_slice(slice, position)?;
    let has_non_finite = slice.iter().any(|value| !value.is_finite());
    if has_non_finite {
        let mut combined = valid.map_or_else(
            || ArrayD::from_elem(IxDyn(slice.shape()), true),
            Clone::clone,
        );
        for (index, &value) in slice.indexed_iter() {
            if !value.is_finite() {
                combined[index] = false;
            }
        }
        if mask.is_none() {
            *mask = Some(output.create_filled_pixel_mask(true)?);
        }
        if let Some(mask) = mask.as_deref() {
            output.put_mask_slice(mask, &combined, position)?;
        }
    } else if let Some(valid) = valid {
        if mask.is_none() && valid.iter().any(|&value| !value) {
            *mask = Some(output.create_filled_pixel_mask(true)?);
        }
        if let Some(mask) = mask.as_deref() {
            output.put_mask_slice(mask, valid, position)?;
        }
    }
    Ok(())
}
