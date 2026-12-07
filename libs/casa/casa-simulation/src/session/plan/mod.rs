// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ordered DATA phases. Each phase keeps one selection and the existing
//! fused prediction/corruption plan. Partial replacement, addition after
//! Jones and an append prediction after simple noise start a new phase.
//! All-row replacement discards previous phases.

mod phase;
use phase::DataStep;
pub(crate) use phase::{DataPhase, NoiseTerm};

use std::ops::Range;
use std::sync::Arc;

use super::prediction::Prediction;
use super::selection::DataSelection;
use crate::corrupt::NoiseApplication;
use crate::corrupt::jones::HeldTerm;
use crate::predict::{ComponentPrediction, SingleDishPrediction};

#[derive(Debug, Clone, Default)]
pub(crate) struct DataPlan {
    phases: Vec<DataPhase>,
    selection: DataSelection,
    replaced: bool,
}

impl DataPlan {
    pub(in crate::session) fn cloned_bytes(&self) -> usize {
        self.phases.len() * size_of::<DataPhase>()
            + self
                .phases
                .iter()
                .map(DataPhase::cloned_bytes)
                .sum::<usize>()
    }
    pub(crate) fn selection(&self) -> &DataSelection {
        &self.selection
    }
    pub(crate) fn phases(&self) -> &[DataPhase] {
        &self.phases
    }

    pub(crate) fn select(&mut self, selection: DataSelection) {
        self.selection = selection;
    }

    pub(crate) fn reset_selection(&mut self) {
        self.selection = DataSelection::All;
    }

    pub(crate) fn begin_prediction(
        &mut self,
        incremental: bool,
        appended_scans: Option<Range<usize>>,
    ) {
        if !incremental && self.selection.is_all() {
            self.phases.clear();
            self.replaced = true;
        }
        let after_append_noise =
            appended_scans.is_some_and(|scans| self.has_append_noise_phase(scans));
        let can_fuse = incremental
            && !after_append_noise
            && self.phases.last().is_some_and(|phase| {
                phase.selection == self.selection && !phase.corrupts_by_jones()
            });
        if !can_fuse {
            self.phases
                .push(DataPhase::new(self.selection.clone(), !incremental));
        }
    }

    /// Preserve the rounded noisy DATA before recording the prediction.
    /// Captured TaQL selections and close both execute the recorded phases.
    fn has_append_noise_phase(&self, appended: Range<usize>) -> bool {
        let [phase] = self.phases() else {
            return false;
        };
        phase.selection == self.selection
            && append_phase(phase)
            && matches!(phase.steps_for_scan(0), [step]
                if append_simple_noise(phase, step, appended.start)
                    || append_simple_noise(phase, step, appended.end))
    }

    fn prediction_phase(&mut self) -> &mut DataPhase {
        self.phases
            .last_mut()
            .expect("begin_prediction precedes prepared models")
    }

    pub(crate) fn predict(&mut self, prediction: Arc<Prediction>, scans: usize) {
        self.prediction_phase().predict(prediction, scans);
    }

    pub(crate) fn predict_components(
        &mut self,
        components: Arc<ComponentPrediction>,
        scans: usize,
    ) {
        self.prediction_phase()
            .predict_components(components, scans);
    }

    pub(crate) fn predict_single_dish(
        &mut self,
        prediction: Arc<SingleDishPrediction>,
        scans: usize,
    ) {
        self.prediction_phase()
            .predict_single_dish(prediction, scans);
    }

    pub(crate) fn corrupt(
        &mut self,
        applications: impl IntoIterator<Item = NoiseApplication>,
        jones: impl IntoIterator<Item = Arc<HeldTerm>>,
        scans: usize,
    ) {
        if self
            .phases
            .last()
            .is_none_or(|phase| phase.selection != self.selection)
        {
            self.phases
                .push(DataPhase::new(self.selection.clone(), false));
        }
        self.phases
            .last_mut()
            .expect("phase was installed")
            .corrupt(applications, jones, scans);
    }

    pub(crate) fn replaced(&self) -> bool {
        self.replaced
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.phases.iter().all(DataPhase::is_empty)
    }

    pub(crate) fn components_only(&self) -> bool {
        self.phases.iter().all(|phase| {
            phase
                .steps_for_scan(0)
                .iter()
                .all(|step| matches!(step, phase::DataStep::PredictComponents { .. }))
        })
    }

    pub(crate) fn direct_thermal_only(&self) -> bool {
        !self.is_empty()
            && self.phases.iter().all(|phase| {
                phase.steps_for_scan(0).iter().all(|step| {
                matches!(step, phase::DataStep::Corrupt { jones, .. } if jones.is_empty())
                }) && phase.noise_for_scan(0).iter().all(NoiseApplication::direct_thermal)
            })
    }

    /// Whether an operation was recorded before the first appended scan.
    pub(super) fn has_steps_before_append(&self, original_scans: usize) -> bool {
        self.phases.iter().any(|phase| {
            phase
                .steps_for_scan(0)
                .first()
                .is_some_and(|step| step.scans() <= original_scans)
        })
    }

    pub(super) fn single_incremental_component_prediction(&self, scans: usize) -> bool {
        let [phase] = self.phases() else {
            return false;
        };
        append_phase(phase)
            && matches!(phase.steps_for_scan(0), [DataStep::PredictComponents { scans: predicted, .. }]
                if *predicted == scans)
    }

    pub(super) fn single_simple_noise(&self, scans: usize) -> bool {
        let [phase] = self.phases() else {
            return false;
        };
        append_phase(phase)
            && matches!(phase.steps_for_scan(0), [step] if append_simple_noise(phase, step, scans))
    }

    /// A component prediction followed by simple noise. The operations may
    /// have different selections when prediction precedes the append.
    pub(super) fn components_then_simple_noise(&self, predicted: usize, corrupted: usize) -> bool {
        match self.phases() {
            [phase] if append_phase(phase) => matches!(
                phase.steps_for_scan(0),
                [DataStep::PredictComponents { scans, .. }, noise]
                    if *scans == predicted && append_simple_noise(phase, noise, corrupted)
            ),
            [prediction, noise]
                if predicted < corrupted && append_phase(prediction) && append_phase(noise) =>
            {
                matches!((prediction.steps_for_scan(0), noise.steps_for_scan(0)),
                    ([DataStep::PredictComponents { scans, .. }], [step])
                        if *scans == predicted && append_simple_noise(noise, step, corrupted))
            }
            _ => false,
        }
    }

    /// One incremental component prediction and one simple-noise corruption
    /// over the same selected scans, in either recorded call order.
    pub(super) fn append_simple_noise_and_components(&self, scans: usize) -> bool {
        self.components_then_simple_noise(scans, scans)
            || self.simple_noise_then_components(scans, scans)
    }

    /// Sequential phases retain the rounded noisy DATA before prediction.
    /// Across the append boundary the selections may be different.
    pub(super) fn simple_noise_then_components(&self, corrupted: usize, predicted: usize) -> bool {
        let [noise, prediction] = self.phases() else {
            return false;
        };
        append_phase(noise)
            && append_phase(prediction)
            && (corrupted < predicted || noise.selection == prediction.selection)
            && matches!((noise.steps_for_scan(0), prediction.steps_for_scan(0)),
                ([step], [DataStep::PredictComponents { scans, .. }])
                    if *scans == predicted && append_simple_noise(noise, step, corrupted))
    }

    pub(crate) fn updates_acquisition(&self, index: usize, scan: &super::observe::Scan) -> bool {
        self.phases.iter().any(|phase| {
            phase.selection.contains_scan(scan)
                && phase.touches_window(index, scan.spectral_window_id)
        })
    }

    pub(crate) fn predicts_acquisition(&self, index: usize, scan: &super::observe::Scan) -> bool {
        self.phases
            .iter()
            .any(|phase| phase.selection.contains_scan(scan) && phase.predicts_scan(index))
    }

    pub(crate) fn predicts_images(&self) -> bool {
        self.phases
            .iter()
            .any(|phase| phase.predictions().next().is_some())
    }

    pub(crate) fn has_banded_predictions(&self) -> bool {
        self.phases.iter().any(|phase| {
            phase
                .predictions()
                .any(|(prediction, _)| prediction.is_banded())
        })
    }

    pub(crate) fn predicts(&self) -> bool {
        self.phases.iter().any(DataPhase::predicts)
    }

    pub(crate) fn predicts_single_dish(&self) -> bool {
        self.phases.iter().any(DataPhase::predicts_single_dish)
    }

    pub(crate) fn corrupts_by_jones(&self) -> bool {
        self.phases.iter().any(DataPhase::corrupts_by_jones)
    }

    pub(crate) fn corrupts(&self) -> bool {
        self.phases.iter().any(DataPhase::corrupts)
    }

    pub(crate) fn has_selection(&self) -> bool {
        self.phases.iter().any(|phase| !phase.selection.is_all())
    }

    /// Partial operations need per-row scratch-column preservation even
    /// when the caller selected all rows.
    pub(crate) fn has_partial_rows(&self, scans: &[super::observe::Scan]) -> bool {
        self.has_selection()
            || scans.iter().enumerate().any(|(index, scan)| {
                if scan.row_count() == 0 {
                    return false;
                }
                let uncovered_prediction =
                    self.predicts() && !self.phases.iter().any(|phase| phase.predicts_scan(index));
                uncovered_prediction
                    || self
                        .phases
                        .iter()
                        .any(|phase| phase.has_uncovered_corruption(index, scan.spectral_window_id))
            })
    }

    pub(crate) fn has_query(&self) -> bool {
        self.phases.iter().any(|phase| phase.selection.has_query())
    }
}

fn append_phase(phase: &DataPhase) -> bool {
    !phase.replace && !phase.selection.has_query()
}

fn append_simple_noise(phase: &DataPhase, step: &DataStep, scans: usize) -> bool {
    matches!(step, DataStep::Corrupt { scans: corrupted, jones, .. }
        if *corrupted == scans && jones.is_empty())
        && matches!(phase.noise_for_scan(0), [noise] if noise.uniform().is_some())
}
