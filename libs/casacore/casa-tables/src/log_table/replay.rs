// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared replay and output-configuration helpers.

use tracing::Level;

use super::SECONDS_PER_DAY;

/// Bounds MJD days well inside `casa_core::quanta::format::format_time`'s `i64`
/// calendar arithmetic (~2.7 billion years from MJD 0).
const MAX_FORMATTABLE_MJD_DAYS: f64 = 1e12;

/// Replay an INFO record through the configured sinks, preserving its time.
///
/// If no INFO sink is enabled and `fallback_to_text` is true, returns a
/// timestamped CASA-style text line for the task front end to display.
/// Otherwise returns `None`; an explicitly filtered INFO record is not
/// displayed. The original location and message are passed through unchanged.
#[must_use]
pub fn replay_info_record(
    time_mjd_seconds: f64,
    location: &str,
    message: &str,
    fallback_to_text: bool,
) -> Option<String> {
    if tracing::enabled!(Level::INFO) {
        tracing::info!(
            casa.time_mjd_seconds = time_mjd_seconds,
            casa.location = location,
            "{message}"
        );
        None
    } else if fallback_to_text {
        let mjd_days = time_mjd_seconds / SECONDS_PER_DAY;
        let timestamp = if mjd_days.is_finite()
            && (-MAX_FORMATTABLE_MJD_DAYS..=MAX_FORMATTABLE_MJD_DAYS).contains(&mjd_days)
        {
            casa_core::quanta::format::format_time(
                mjd_days,
                casa_core::quanta::format::FITS | casa_core::quanta::format::USE_SPACE,
                6,
            )
        } else {
            format!("{time_mjd_seconds}")
        };
        Some(format!("{timestamp}\tINFO\t{location}\t{message}"))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tracing_subscriber::layer::SubscriberExt;

    use super::*;
    use crate::log_table::{CasaLogLayer, CasaPriority, MemorySink};

    #[test]
    fn fallback_formats_valid_and_non_finite_timestamps_without_panicking() {
        let _guard = crate::tracing_test_lock();
        let sink = Arc::new(MemorySink::new(CasaPriority::Warn));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink));
        tracing::subscriber::with_default(subscriber, || {
            let valid = replay_info_record(58_849.5 * SECONDS_PER_DAY, "imhead", "ok", true);
            assert_eq!(
                valid.as_deref(),
                Some("2020-01-01 12:00:00\tINFO\timhead\tok")
            );

            assert_eq!(replay_info_record(0.0, "imhead", "suppressed", false), None);

            for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e30, -1e30] {
                let line = replay_info_record(bad, "imhead", "corrupt", true).unwrap();
                assert_eq!(line, format!("{bad}\tINFO\timhead\tcorrupt"));
            }
        });
    }
}
