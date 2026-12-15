// SPDX-License-Identifier: LGPL-3.0-or-later
//! Record-driven CLEAN runs. Unlike tclean, callers supply the residual statistics,
//! can stop before the first major cycle and may merge several fields per cycle.
//! Retained history uses one i64 per major boundary and 7 or 17 f64 values
//! per minor sample, plus vector spare capacity. A details or summary call
//! copies the populated history once into a caller-owned snapshot.

use crate::controller::{CleanStop, Controller, ResidualStatistics};
use casa_imaging_model::CycleThresholdRule;
use ndarray::{ArrayView2, ArrayViewMut2};

/// Controls supplied to a modular CLEAN run. Fluxes are in Jy.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// Total iteration budget.
    pub niter: usize,
    /// Maximum iterations per plane per cycle.
    pub cycle_niter: usize,
    /// Global flux limit.
    pub threshold: f32,
    /// Explicit initial minor-cycle limit.
    pub cycle_threshold: Option<f32>,
    /// Recompute the threshold from the PSF after setup.
    pub mutable: bool,
    /// PSF sidelobe multiplier.
    pub factor: f32,
    /// Minimum PSF fraction.
    pub minimum: f32,
    /// Maximum PSF fraction.
    pub maximum: f32,
    /// Record seventeen fields per sample instead of seven.
    pub full: bool,
}

/// Iteration counters, merged residuals and summary history for one run.
#[derive(Clone)]
pub struct Iterations {
    settings: Settings,
    controller: Controller,
    stats: ResidualStatistics,
    mask: Option<f32>,
    cycle_done: usize,
    interactive_done: usize,
    stopped: bool,
    code: i32,
    major: Vec<i64>,
    // Append complete columns without copying the history at every merge.
    minor: Vec<f64>,
}

impl Iterations {
    /// Start a fresh run.
    #[must_use]
    pub fn new(settings: Settings) -> Self {
        Self {
            controller: Controller::from_limits(
                settings.niter,
                settings.cycle_niter,
                settings.threshold.into(),
            ),
            settings,
            stats: ResidualStatistics {
                mask_sum: 1,
                ..ResidualStatistics::empty()
            },
            mask: None,
            cycle_done: 0,
            interactive_done: 0,
            stopped: false,
            code: 0,
            major: vec![],
            minor: vec![],
        }
    }

    /// Parameters at setup.
    pub fn settings(&self) -> Settings {
        self.settings
    }

    /// Current minor-cycle flux limit before applying the global threshold.
    pub fn cycle_threshold(&self, initial: bool) -> f32 {
        let s = self.settings;
        if !s.mutable || (initial && s.cycle_threshold.is_some()) {
            return s.cycle_threshold.unwrap_or_default();
        }
        // CASA rounds the sidelobe fraction before applying it to the peak.
        self.stats.peak as f32
            * self.stats.psf_fraction(CycleThresholdRule {
                factor: s.factor.into(),
                minimum_psf_fraction: s.minimum.into(),
                maximum_psf_fraction: s.maximum.into(),
            }) as f32
    }

    /// CASA permits several fields to overspend the remaining iteration budget.
    pub fn remaining(&self) -> i64 {
        (self.settings.cycle_niter as i64).min(self.settings.niter as i64 - self.done() as i64)
    }

    /// Total iterations charged.
    pub fn done(&self) -> usize {
        self.controller.iterations()
    }
    /// Largest iteration count of any plane this cycle.
    pub fn cycle_done(&self) -> usize {
        self.cycle_done
    }
    /// Cumulative per-cycle maxima.
    pub fn interactive_done(&self) -> usize {
        self.interactive_done + self.cycle_done
    }
    /// Largest sidelobe in this cycle.
    pub fn sidelobe(&self) -> f64 {
        self.stats.psf_sidelobe
    }
    /// Last stop decision.
    pub fn code(&self) -> i32 {
        self.code
    }
    /// Whether the user requested a stop.
    pub fn stopped(&self) -> bool {
        self.stopped
    }
    /// Set or clear a user stop.
    pub fn set_stop(&mut self, stop: bool) {
        self.stopped = stop;
    }
    /// Iterations at each major cycle boundary.
    pub fn major(&self) -> &[i64] {
        &self.major
    }
    /// Minor summary as fields by samples.
    pub fn minor(&self) -> ArrayView2<'_, f64> {
        let fields = if self.settings.full { 17 } else { 7 };
        ArrayView2::from_shape((self.minor.len() / fields, fields), &self.minor)
            .expect("complete summary columns")
            .reversed_axes()
    }

    /// Transfer a snapshot's history without copying its samples a second time.
    pub fn into_history(self) -> (Vec<i64>, ndarray::Array2<f64>) {
        let fields = self.minor().nrows();
        let samples = self.minor.len() / fields;
        (
            self.major,
            ndarray::Array2::from_shape_vec((samples, fields), self.minor)
                .expect("complete summary columns")
                .reversed_axes(),
        )
    }

    fn append(
        &mut self,
        mut summary: ArrayViewMut2<'_, f64>,
        field: i32,
    ) -> Result<(), &'static str> {
        if summary.nrows() != self.minor().nrows() {
            return Err("Invalid shape of global minor-cycle summary record");
        }
        for mut sample in summary.columns_mut() {
            if self.settings.full {
                sample[7] += self.done() as f64;
                sample[8] += self.done() as f64;
                sample[15] = field.into();
            } else {
                sample[4] = field.into();
            }
            self.minor.extend(sample.iter().copied());
        }
        Ok(())
    }

    /// Merge a field before running the solvers. A mask sum of -1 means unchanged.
    pub fn initialize(
        &mut self,
        summary: ArrayViewMut2<'_, f64>,
        field: i32,
        stats: ResidualStatistics,
        mask: f32,
    ) -> Result<(), &'static str> {
        self.append(summary, field)?;
        self.stats.peak = self.stats.peak.max(stats.peak);
        self.stats.peak_no_mask = self.stats.peak_no_mask.max(stats.peak_no_mask);
        self.stats.psf_sidelobe = self.stats.psf_sidelobe.max(stats.psf_sidelobe);
        self.stats.nsigma_threshold = stats.nsigma_threshold;
        if mask != -1.0 {
            *self.mask.get_or_insert(0.0) += mask;
        }
        self.stats.mask_sum = usize::from(self.mask != Some(0.0));
        self.controller.seed_peaks(&self.stats);
        Ok(())
    }

    /// Charge an executed field after offsetting its local summary counters.
    pub fn execute(
        &mut self,
        summary: ArrayViewMut2<'_, f64>,
        field: i32,
        count: usize,
        maximum: usize,
        peak: f32,
    ) -> Result<(), &'static str> {
        self.append(summary, field)?;
        self.controller
            .record_minor_cycle(count, self.stats.peak.max(peak.into()));
        self.cycle_done = self.cycle_done.max(maximum);
        Ok(())
    }

    /// Discard the current cycle's residuals, preserving the noise threshold.
    pub fn reset(&mut self) {
        self.stats = ResidualStatistics {
            nsigma_threshold: self.stats.nsigma_threshold,
            mask_sum: 1,
            ..ResidualStatistics::empty()
        };
        self.cycle_done = 0;
        self.mask = None;
    }

    /// Record a major cycle boundary and begin a new cycle.
    pub fn end_major(&mut self) {
        self.interactive_done += self.cycle_done;
        self.controller.end_major_cycle();
        self.major.push(self.done() as i64);
        self.reset();
    }

    /// Check the global stopping rules. Last-cycle probes leave peak history alone.
    pub fn check(&mut self, last: bool, major_limit: bool) -> i32 {
        let reason = if last {
            self.controller.last_cycle_reason(&self.stats)
        } else {
            self.controller.clean_complete(&self.stats)
        };
        self.code = if self.major.is_empty() && self.done() == 0 && self.mask == Some(0.0) {
            7
        } else if self.stopped {
            3
        } else {
            reason.map_or(if major_limit { 9 } else { 0 }, CleanStop::code)
        };
        self.code
    }
}
