// SPDX-License-Identifier: LGPL-3.0-or-later
//! The deferred plan of DATA: what the session's DATA steps asked for,
//! applied when `close` writes each row.
//!
//! In CASA every step that changes DATA (`predict`, `corrupt`) rewrites the
//! rows that exist when it is called, which are those of the scans observed
//! so far; later scans are untouched. Each step here records how many scans
//! it covers, so for scan `s` DATA is the fold of the steps covering `s`, in
//! the order they were taken, over the zero DATA `observe` writes. Nothing
//! is read back from disk, and a sequence of steps costs one pass.
//!
//! A `predict` that replaces DATA covers every scan an earlier step covers
//! (each covers a prefix of the scans), so it clears the plan before it is
//! recorded. Without antenna-based terms every step left then adds: DATA is
//! the sum of the predictions covering the scan and the noise of the
//! corruptions covering it. A corruption with antenna-based terms (`G`,
//! `D`) multiplies: it corrupts the running DATA by its terms and then adds
//! its noise (`D ← J(D) + n`), so the corruptions covering a scan apply in
//! order ([`DataPhase::corruptions_for_scan`]) after its predictions. An
//! incremental prediction after such a corruption belongs to the next
//! phase, so it is added after this phase has corrupted DATA.
//!
//! Scans are only ever added, so each step covers at least the scans of the
//! one before it, and the steps covering a scan are the last ones taken.
//! Every corruption's applications are kept end to end in one list, so a
//! scan's noise is the end of that list: `close` reads it where it is, and
//! N interleaved scans and corruptions keep N lists' worth, not N²
//! (#853 review).

use std::ops::Range;
use std::sync::Arc;

use super::super::prediction::Prediction;
use super::super::selection::DataSelection;
use crate::corrupt::jones::HeldTerm;
use crate::corrupt::{NoiseApplication, NoiseLevel};
use crate::predict::{ComponentPrediction, SingleDishPrediction};

/// One `setnoise` term: CASA's `ANoise` calibration term (with, for
/// `tsys-manual`, the `T` that scales it), kept until `reset`.
#[derive(Debug, Clone)]
pub(crate) struct NoiseTerm {
    pub(crate) domain: Arc<crate::corrupt::noise_domain::NoiseDomain>,
    pub(crate) snapshot: Option<Arc<crate::corrupt::tsys_snapshot::TsysSnapshot>>,
    /// The seed in force at `setnoise`.
    pub(crate) seed: i32,
    /// How large its draws are.
    pub(crate) level: NoiseLevel,
    /// How many `corrupt` calls have applied the term.
    pub(crate) applications: u32,
}

impl NoiseTerm {
    pub(crate) fn application_level(&self, scans: usize) -> NoiseLevel {
        if scans > self.domain.scans
            && let Some(snapshot) = &self.snapshot
        {
            let scale = NoiseLevel::Snapshot(Arc::clone(snapshot));
            return match &self.level {
                NoiseLevel::ScaledFixed { field, .. } => NoiseLevel::ScaledFixed {
                    field: Arc::clone(field),
                    scale: Arc::new(scale),
                },
                _ => scale,
            };
        }
        self.level.clone()
    }
}

/// A step that changes DATA, covering the scans observed before it.
#[derive(Debug, Clone)]
pub(crate) enum DataStep {
    /// `predict`: add the model's prediction. A replacing `predict` is the
    /// first step of the plan, so adding to the zero DATA replaces it.
    Predict {
        /// The prepared model.
        prediction: Arc<Prediction>,
        /// The step covers scans `0..scans`.
        scans: usize,
    },
    /// `predict(complist=…)`: add the component list's visibilities. A
    /// `predict` of an image and a list records both steps, the list's
    /// first, as CASA predicts its components first.
    PredictComponents {
        /// The prepared list.
        components: Arc<ComponentPrediction>,
        /// The step covers scans `0..scans`.
        scans: usize,
    },
    /// `predict` after `setoptions(ftmachine='sd')`: add each pointing's
    /// total power to its autocorrelations.
    PredictSingleDish {
        /// The sampled model.
        prediction: Arc<SingleDishPrediction>,
        /// The step covers scans `0..scans`.
        scans: usize,
    },
    /// `corrupt`: corrupt DATA by each antenna-based term, then add each
    /// application's noise (`VisEquation::collapseForSim`).
    Corrupt {
        /// Its applications, one per noise term in the order the terms
        /// were set, as their range of the plan's noise.
        applications: Range<usize>,
        /// Its antenna-based terms in the order they corrupt DATA, as
        /// their range of the plan's terms.
        jones: Range<usize>,
        /// The step covers scans `0..scans`.
        scans: usize,
    },
}

impl DataStep {
    /// The step covers scans `0..scans()`.
    pub(crate) fn scans(&self) -> usize {
        match self {
            Self::Predict { scans, .. }
            | Self::PredictComponents { scans, .. }
            | Self::PredictSingleDish { scans, .. }
            | Self::Corrupt { scans, .. } => *scans,
        }
    }
}

/// The session's DATA steps, in the order they were taken.
#[derive(Debug, Clone, Default)]
pub(crate) struct DataPhase {
    /// Immutable row selection in force when this phase was recorded.
    pub(crate) selection: DataSelection,
    /// Replace selected DATA before adding this phase.
    pub(crate) replace: bool,
    steps: Vec<DataStep>,
    /// Every corruption's applications, in the order they were taken.
    noise: Vec<NoiseApplication>,
    /// Every corruption's antenna-based terms, in the order they were taken.
    jones: Vec<Arc<HeldTerm>>,
}

impl DataPhase {
    pub(super) fn cloned_bytes(&self) -> usize {
        self.steps.len() * size_of::<DataStep>()
            + self.noise.len() * size_of::<NoiseApplication>()
            + self.jones.len() * size_of::<Arc<HeldTerm>>()
            + self
                .noise
                .iter()
                .map(|noise| {
                    noise.baseline.len() * size_of::<Arc<crate::corrupt::offline::OfflineNoise>>()
                })
                .sum::<usize>()
    }
    pub(crate) fn new(selection: DataSelection, replace: bool) -> Self {
        Self {
            selection,
            replace,
            ..Self::default()
        }
    }

    /// Record a `predict` of `prediction` covering scans `0..scans`, after
    /// the steps already taken.
    pub(crate) fn predict(&mut self, prediction: Arc<Prediction>, scans: usize) {
        self.push(DataStep::Predict { prediction, scans });
    }

    /// Record a `predict` of the component list `components` covering scans
    /// `0..scans`, after the steps already taken.
    pub(crate) fn predict_components(
        &mut self,
        components: Arc<ComponentPrediction>,
        scans: usize,
    ) {
        self.push(DataStep::PredictComponents { components, scans });
    }

    /// Move the final incremental prediction after the preceding phase's
    /// corruption, retaining the selected rows and recorded scan extent.
    pub(super) fn split_last_prediction(&mut self) -> Self {
        let mut next = Self::new(self.selection.clone(), false);
        next.steps
            .push(self.steps.pop().expect("a recorded prediction"));
        next
    }

    /// Record a total-power `predict` of `prediction` covering scans
    /// `0..scans`, after the steps already taken.
    pub(crate) fn predict_single_dish(
        &mut self,
        prediction: Arc<SingleDishPrediction>,
        scans: usize,
    ) {
        self.push(DataStep::PredictSingleDish { prediction, scans });
    }

    /// Record a `corrupt` of scans `0..scans` by the antenna-based terms
    /// `jones`, in the order they corrupt DATA, and `applications`, after
    /// the steps already taken.
    pub(crate) fn corrupt(
        &mut self,
        applications: impl IntoIterator<Item = NoiseApplication>,
        jones: impl IntoIterator<Item = Arc<HeldTerm>>,
        scans: usize,
    ) {
        let start = self.noise.len();
        self.noise.extend(applications);
        let first_term = self.jones.len();
        self.jones.extend(jones);
        self.push(DataStep::Corrupt {
            applications: start..self.noise.len(),
            jones: first_term..self.jones.len(),
            scans,
        });
    }

    fn push(&mut self, step: DataStep) {
        debug_assert!(
            self.steps
                .last()
                .is_none_or(|last| last.scans() <= step.scans()),
            "a step covers at least the scans of the one before it"
        );
        self.steps.push(step);
    }

    /// Forget every step: a replacing `predict` overwrites what they did,
    /// and the DATA on disk.
    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.steps.clear();
        self.noise.clear();
        self.jones.clear();
    }

    /// Whether a step corrupts by an antenna-based term: a later
    /// incremental `predict` would add to gained DATA, which the plan does
    /// not yet fold.
    pub(crate) fn corrupts_by_jones(&self) -> bool {
        !self.jones.is_empty()
    }

    pub(super) fn corrupts(&self) -> bool {
        !self.noise.is_empty() || !self.jones.is_empty()
    }

    pub(crate) fn needs_corruption_steps(&self, scan: usize, window: usize) -> bool {
        self.corruptions_for_scan(scan).any(|(noise, jones)| {
            !jones.is_empty() || noise.iter().any(|term| !term.covers(window))
        })
    }

    /// The corruptions covering scan `scan`, in the order they were taken:
    /// each one's antenna-based terms, in the order they corrupt DATA, and
    /// its noise, added after them.
    pub(crate) fn corruptions_for_scan(
        &self,
        scan: usize,
    ) -> impl Iterator<Item = (&[NoiseApplication], &[Arc<HeldTerm>])> {
        self.steps_for_scan(scan)
            .iter()
            .filter_map(|step| match step {
                DataStep::Corrupt {
                    applications,
                    jones,
                    ..
                } => Some((
                    &self.noise[applications.clone()],
                    &self.jones[jones.clone()],
                )),
                DataStep::Predict { .. }
                | DataStep::PredictComponents { .. }
                | DataStep::PredictSingleDish { .. } => None,
            })
    }

    /// CASA gates an entire corruption step on every Jones term's coverage,
    /// including the noise that follows its Jones operators.
    pub(crate) fn corruptions_for_window(
        &self,
        scan: usize,
        window: usize,
    ) -> impl Iterator<Item = (&[NoiseApplication], &[Arc<HeldTerm>])> {
        self.corruptions_for_scan(scan)
            .filter(move |(noise, jones)| {
                noise.iter().all(|term| term.covers(window))
                    && jones.iter().all(|term| term.covers(window))
            })
    }

    /// Whether this phase changes rows of the given scan/window. An
    /// uncovered Jones term gates only its corruption step, not predictions
    /// or another corruption step in the same phase.
    pub(crate) fn touches_window(&self, scan: usize, window: usize) -> bool {
        self.predicts_scan(scan) || self.corruptions_for_window(scan, window).next().is_some()
    }

    pub(crate) fn has_uncovered_corruption(&self, scan: usize, window: usize) -> bool {
        self.corruptions_for_scan(scan).any(|(noise, jones)| {
            noise.iter().any(|term| !term.covers(window))
                || jones.iter().any(|term| !term.covers(window))
        })
    }

    /// Whether no step was taken (or every one was replaced by nothing).
    pub(crate) fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Whether any step predicts: CASA's `predict` sets MODEL_DATA to 1.
    pub(crate) fn predicts(&self) -> bool {
        self.steps.iter().any(|step| {
            matches!(
                step,
                DataStep::Predict { .. }
                    | DataStep::PredictComponents { .. }
                    | DataStep::PredictSingleDish { .. }
            )
        })
    }

    pub(crate) fn predicts_scan(&self, scan: usize) -> bool {
        self.steps_for_scan(scan).iter().any(|step| {
            matches!(
                step,
                DataStep::Predict { .. }
                    | DataStep::PredictComponents { .. }
                    | DataStep::PredictSingleDish { .. }
            )
        })
    }

    /// The steps covering scan `scan`, in the order they were taken: the
    /// last ones.
    pub(crate) fn steps_for_scan(&self, scan: usize) -> &[DataStep] {
        let first = self.steps.partition_point(|step| step.scans() <= scan);
        &self.steps[first..]
    }

    /// The noise to add to scan `scan`'s rows, in the order it was asked
    /// for: the applications of its corruptions, all of which add, which
    /// are the last ones taken.
    pub(crate) fn noise_for_scan(&self, scan: usize) -> &[NoiseApplication] {
        let start = self
            .steps_for_scan(scan)
            .iter()
            .find_map(|step| match step {
                DataStep::Corrupt { applications, .. } => Some(applications.start),
                DataStep::Predict { .. }
                | DataStep::PredictComponents { .. }
                | DataStep::PredictSingleDish { .. } => None,
            })
            .unwrap_or(self.noise.len());
        &self.noise[start..]
    }

    /// The predict steps covering scan `scan`, as indices of
    /// [`Self::predictions`], in the order they were taken: their
    /// predictions add. They are the last ones.
    pub(crate) fn predictions_for_scan(&self, scan: usize) -> Range<usize> {
        let all = self.predictions().count();
        let covering = self
            .steps_for_scan(scan)
            .iter()
            .filter(|step| matches!(step, DataStep::Predict { .. }))
            .count();
        all - covering..all
    }

    /// Every predict step's prepared model and the scans it covers, in the
    /// order they were taken.
    pub(crate) fn predictions(&self) -> impl Iterator<Item = (&Prediction, usize)> {
        self.steps.iter().filter_map(|step| match step {
            DataStep::Predict { prediction, scans } => Some((prediction.as_ref(), *scans)),
            DataStep::PredictComponents { .. }
            | DataStep::PredictSingleDish { .. }
            | DataStep::Corrupt { .. } => None,
        })
    }

    /// The component lists the steps covering scan `scan` predict, in the
    /// order they were taken: their visibilities add.
    pub(crate) fn components_for_scan(
        &self,
        scan: usize,
    ) -> impl Iterator<Item = &ComponentPrediction> {
        self.steps_for_scan(scan)
            .iter()
            .filter_map(|step| match step {
                DataStep::PredictComponents { components, .. } => Some(components.as_ref()),
                DataStep::Predict { .. }
                | DataStep::PredictSingleDish { .. }
                | DataStep::Corrupt { .. } => None,
            })
    }

    /// The total-power predictions covering scan `scan`, in the order they
    /// were taken: they add.
    pub(crate) fn single_dish_for_scan(
        &self,
        scan: usize,
    ) -> impl Iterator<Item = &SingleDishPrediction> {
        self.steps_for_scan(scan)
            .iter()
            .filter_map(|step| match step {
                DataStep::PredictSingleDish { prediction, .. } => Some(prediction.as_ref()),
                DataStep::Predict { .. }
                | DataStep::PredictComponents { .. }
                | DataStep::Corrupt { .. } => None,
            })
    }

    /// Whether any step predicts a component list.
    pub(crate) fn predicts_components(&self) -> bool {
        self.steps
            .iter()
            .any(|step| matches!(step, DataStep::PredictComponents { .. }))
    }

    /// Whether any step predicts total power.
    pub(crate) fn predicts_single_dish(&self) -> bool {
        self.steps
            .iter()
            .any(|step| matches!(step, DataStep::PredictSingleDish { .. }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(seed: i32, ordinal: u32) -> NoiseApplication {
        NoiseApplication {
            domain: crate::corrupt::noise_domain::NoiseDomain::unrestricted(),
            seed,
            level: NoiseLevel::Simple(0.5),
            ordinal,
            baseline: Vec::new(),
        }
    }

    #[test]
    fn a_step_covers_only_the_scans_observed_before_it() {
        let mut plan = DataPhase::default();
        plan.corrupt([noise(1, 0)], [], 1);
        plan.corrupt([noise(1, 1), noise(2, 0)], [], 3);
        assert_eq!(
            plan.noise_for_scan(0),
            [noise(1, 0), noise(1, 1), noise(2, 0)]
        );
        assert_eq!(plan.noise_for_scan(2), [noise(1, 1), noise(2, 0)]);
        assert_eq!(plan.noise_for_scan(3), []);
        assert_eq!(plan.steps_for_scan(1).len(), 1);
        assert!(plan.predictions_for_scan(0).is_empty());
        plan.clear();
        assert_eq!(plan.noise_for_scan(0), []);
    }

    #[test]
    fn interleaved_corruptions_share_their_applications() {
        let mut plan = DataPhase::default();
        for scans in 1..=4 {
            plan.corrupt([noise(1, scans as u32 - 1)], [], scans);
        }
        for scan in 0..4 {
            let expected = (scan as u32..4).map(|ordinal| noise(1, ordinal));
            assert!(plan.noise_for_scan(scan).iter().cloned().eq(expected));
        }
        // Each scan's noise is the end of the one list.
        let all = plan.noise_for_scan(0).as_ptr_range();
        assert_eq!(plan.noise_for_scan(3).as_ptr_range().end, all.end);
        assert_eq!(plan.noise_for_scan(4), []);
    }
}
