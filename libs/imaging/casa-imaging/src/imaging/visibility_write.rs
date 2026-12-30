// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibilities written back in the final pass: the final model into
//! `MODEL_DATA` and the continuum-subtracted data into `CORRECTED_DATA`,
//! through the update session of each of the batch route's stores.

use casa_imaging_model::{ContinuumFitRule, SequentialContinuumTransform};
use casa_imaging_runtime::pass::SourceError;

pub(crate) use super::observation_source::BatchWriter as VisibilityWriter;
use super::observation_source::{BatchRoute, WriteCharge};

/// Where the visibilities go: the update session of the batch route the
/// run reads.
#[derive(Clone, Copy)]
pub(crate) struct VisibilityWriteTarget<'a>(pub(crate) &'a BatchRoute);

impl<'a> VisibilityWriteTarget<'a> {
    /// Structured heap-byte breakdown the write holds at most
    /// ([`BatchRoute::write_charge`]).
    pub(crate) fn write_charge(&self) -> Result<WriteCharge, SourceError> {
        self.0.write_charge()
    }

    /// Whether CASA follows the final major cycle with a separate parent
    /// model prediction.
    pub(crate) fn predicts_final_model(&self) -> bool {
        self.0
            .write_back()
            .is_some_and(|write| write.predicts_final_model())
    }

    /// Whether a tuned pass must persist continuum-corrected values.
    pub(crate) fn writes_corrected(&self) -> bool {
        self.0
            .write_back()
            .is_some_and(|write| write.writes_corrected())
    }

    /// Whether a tuned pass must persist predicted model visibilities.
    pub(crate) fn writes_model(&self) -> bool {
        self.0
            .write_back()
            .is_some_and(|write| write.writes_model())
    }

    /// Begin a model-only traversal of the parent selection.
    pub(crate) fn begin_prediction(
        &self,
        transform: Option<&'a SequentialContinuumTransform>,
    ) -> Result<VisibilityWriter<'a>, SourceError> {
        VisibilityWriter::begin_targets(self.0, transform, true, false, true)
    }

    /// Begin a tuned, corrected-data-only traversal.
    pub(crate) fn begin_corrected(
        &self,
        transform: Option<&'a SequentialContinuumTransform>,
    ) -> Result<VisibilityWriter<'a>, SourceError> {
        VisibilityWriter::begin_targets(self.0, transform, false, true, false)
    }

    /// Begin the write; `transform` is the continuum transform whose output
    /// `CORRECTED_DATA` holds.
    pub(crate) fn begin(
        &self,
        transform: Option<&'a SequentialContinuumTransform>,
    ) -> Result<VisibilityWriter<'a>, SourceError> {
        VisibilityWriter::begin(self.0, transform)
    }
}

/// Whether a channel of a row under the continuum `rule` reaches the line
/// output, and so is written to either column: every channel without a
/// continuum transform; fit-only channels keep their contents.
pub(super) fn writes_channel(rule: Option<&ContinuumFitRule>, channel: u32) -> bool {
    rule.is_none_or(|rule| {
        rule.channel_use(channel)
            .is_some_and(|role| role.contributes_to_output())
    })
}
