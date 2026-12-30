// SPDX-License-Identifier: LGPL-3.0-or-later
//! UTC and TAI conversions using the runtime leap-second table.

use super::{MeasuresDataError, TaiUtcTable};

impl TaiUtcTable {
    pub(super) fn tai_minus_utc_seconds(&self, utc_mjd: f64) -> Result<f64, MeasuresDataError> {
        let entry = self
            .entries
            .iter()
            .rev()
            .find(|entry| utc_mjd >= entry.mjd)
            .or_else(|| self.entries.first())
            .ok_or_else(|| {
                MeasuresDataError::MissingData("TAI_UTC table contains no rows".to_string())
            })?;
        Ok(entry.d_utc + (utc_mjd - entry.offset) * entry.multiplier)
    }

    pub(super) fn utc_mjd_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, MeasuresDataError> {
        let mut utc_mjd = tai_mjd;
        for _ in 0..8 {
            let offset_days = self.tai_minus_utc_seconds(utc_mjd)? / 86_400.0;
            let next = tai_mjd - offset_days;
            if (next - utc_mjd).abs() < 1e-14 {
                return Ok(next);
            }
            utc_mjd = next;
        }
        // During 23:59:60 the two offsets put the estimate on opposite
        // sides of midnight. A scalar UTC day has no label for this second.
        // Leave historical frequency adjustments outside this policy.
        for pair in self.entries.windows(2).rev() {
            let (before, after) = (&pair[0], &pair[1]);
            if before.multiplier == 0.0
                && after.multiplier == 0.0
                && after.d_utc == before.d_utc + 1.0
                && tai_mjd >= after.mjd + before.d_utc / 86_400.0
                && tai_mjd < after.mjd + after.d_utc / 86_400.0
            {
                return Err(MeasuresDataError::MissingData(
                    "positive leap second cannot be represented as scalar UTC MJD".into(),
                ));
            }
        }
        Ok(utc_mjd)
    }
}
