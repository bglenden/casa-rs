// SPDX-License-Identifier: LGPL-3.0-or-later
//! Opt-in phase evidence without changing CASA's return values.

pub(crate) const LOG_TARGET: &str = "casa_calibration::timing";

/// Scoped calibration phase timer that records elapsed time when dropped.
pub struct Phase {
    name: &'static str,
    start: Option<std::time::Instant>,
}

impl Phase {
    /// Starts a timer for the named calibration phase.
    pub fn start(name: &'static str) -> Self {
        Self {
            name,
            start: tracing::enabled!(target: LOG_TARGET, tracing::Level::DEBUG)
                .then(std::time::Instant::now),
        }
    }
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some(start) = self.start {
            tracing::debug!(
                target: LOG_TARGET,
                "calibration_phase {} {:.9}",
                self.name,
                start.elapsed().as_secs_f64()
            );
        }
    }
}

/// Linux's current address-space peak, excluding a parent's pre-exec peak
/// that can remain in `getrusage`. Report only for opt-in measurements.
pub fn report_process_memory() {
    #[cfg(target_os = "linux")]
    if tracing::enabled!(target: LOG_TARGET, tracing::Level::DEBUG)
        && let Ok(status) = std::fs::read_to_string("/proc/self/status")
        && let Some(peak) = status.lines().find_map(|line| {
            line.strip_prefix("VmHWM:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
    {
        tracing::debug!(target: LOG_TARGET, "calibration_peak_rss_kib {peak}");
    }
}
