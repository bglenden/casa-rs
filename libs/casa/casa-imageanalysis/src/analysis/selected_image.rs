// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared tile and publication controls for selected-image tasks.

use std::path::Path;

use casa_core::{ArrayD, cancellation::Cancellation};
use casa_images::{ImageError, ImageInterface, ImagePixel, MutableImageInterface};
use ndarray::{IxDyn, ShapeBuilder, Slice, Zip};

use super::axes::StridedSection;
use super::image_output::Destination;
use super::lel_mask::PreparedMask;

pub(super) fn check(cancellation: Option<&Cancellation>) -> Result<(), ImageError> {
    if cancellation.is_some_and(Cancellation::is_cancelled) {
        return Err(ImageError::Interrupted);
    }
    Ok(())
}

pub(super) fn publish(
    destination: &Destination,
    stage: tempfile::TempDir,
    product: &Path,
    cancellation: Option<&Cancellation>,
    validate: impl Fn(&Path) -> Result<(), ImageError>,
) -> Result<(), ImageError> {
    #[cfg(feature = "selected-image-test-hooks")]
    crate::selected_image_test_hooks::observe(
        crate::selected_image_test_hooks::Checkpoint::BeforePublication,
    );
    check(cancellation)?;
    #[cfg(feature = "selected-image-test-hooks")]
    crate::selected_image_test_hooks::observe(
        crate::selected_image_test_hooks::Checkpoint::PublicationAccepted,
    );
    destination.publish_validated(stage, product, validate)
}

pub(super) fn prepare_mask<T: ImagePixel>(
    image: &dyn ImageInterface<T>,
    section: &StridedSection<'_>,
    expression: Option<&str>,
    stretch: bool,
    destination: Option<&Path>,
    cancellation: Option<&Cancellation>,
) -> Result<Option<ArrayD<bool>>, ImageError> {
    check(cancellation)?;
    let Some(mut mask) = PreparedMask::new_for_output(
        expression,
        image.shape(),
        image.coordinates(),
        stretch,
        destination,
    )?
    else {
        return Ok(None);
    };
    mask.set_cancellation(cancellation);
    // Keep expression sources and scalar reductions cached across the internal
    // LEL cursors of a window instead of reopening them for each output tile.
    let mask = if section.stride.iter().all(|&step| step == 1) {
        mask.window(section.start, section.shape)?
    } else {
        mask.strided(section)?
    };
    Ok(Some(mask))
}

pub(super) fn merge_mask_tile(
    inherited: &mut Option<ArrayD<bool>>,
    explicit: Option<&ArrayD<bool>>,
    start: &[usize],
    shape: &[usize],
) {
    let Some(explicit) = explicit else { return };
    let window = explicit.slice_each_axis(|axis| {
        let i = axis.axis.index();
        Slice::from(start[i]..start[i] + shape[i])
    });
    if let Some(inherited) = inherited {
        Zip::from(inherited).and(window).for_each(|a, &b| *a &= b);
    } else {
        *inherited = Some(window.to_owned());
    }
}

/// A task's mask begins implicitly all-valid. Only retain materialized mask
/// tiles when they contain invalid pixels.
pub(super) struct SelectedMask {
    shape: Vec<usize>,
    data: Option<ArrayD<bool>>,
    invalid: usize,
}

impl SelectedMask {
    pub(super) fn new(shape: &[usize]) -> Self {
        Self {
            shape: shape.to_vec(),
            data: None,
            invalid: 0,
        }
    }

    pub(super) fn record(&mut self, start: &[usize], tile: Option<&ArrayD<bool>>) {
        let Some(tile) = tile else { return };
        let invalid = tile.iter().filter(|&&valid| !valid).count();
        if invalid == 0 {
            return;
        }
        self.invalid += invalid;
        self.data
            .get_or_insert_with(|| ArrayD::from_elem(IxDyn(&self.shape).f(), true))
            .slice_each_axis_mut(|axis| {
                let i = axis.axis.index();
                Slice::from(start[i]..start[i] + tile.shape()[i])
            })
            .assign(tile);
    }

    pub(super) fn finish<T: ImagePixel>(
        self,
        output: &mut dyn MutableImageInterface<T>,
        cancellation: Option<&Cancellation>,
    ) -> Result<usize, ImageError> {
        check(cancellation)?;
        if let Some(mask) = self.data {
            output.put_mask("mask0", &mask)?;
            output.set_default_mask("mask0")?;
        }
        Ok(self.shape.iter().product::<usize>() - self.invalid)
    }
}
