// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared tile and publication controls for selected-image tasks.

use std::path::Path;

use casa_core::{ArrayD, cancellation::Cancellation};
use casa_images::{ImageError, ImagePixel, MutableImageInterface};
use ndarray::{IxDyn, ShapeBuilder, Slice};

use super::image_output::Destination;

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
    destination.publish(stage, product)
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
