// SPDX-License-Identifier: LGPL-3.0-or-later
//! Linear interpolation for EOP values.
//!
//! Interpolate the daily drift of UT1−UTC without spreading a leap second
//! over the preceding day.

use super::{EopEntry, EopValues};

/// Linearly interpolate EOP values at a given MJD from consecutive daily entries.
///
/// Returns `None` if `mjd` is outside the table range.
pub(crate) fn interpolate(entries: &[EopEntry], mjd: f64) -> Option<EopValues> {
    if entries.is_empty() {
        return None;
    }

    let first_mjd = entries[0].mjd;
    let last_mjd = entries[entries.len() - 1].mjd;

    if !(first_mjd..=last_mjd).contains(&mjd) {
        return None;
    }

    // Fast index calculation: entries are daily with ~1 day spacing
    let idx_f = mjd - first_mjd;
    let idx = idx_f as usize;

    if idx >= entries.len() - 1 {
        // At or past last entry — return the last entry
        let e = &entries[entries.len() - 1];
        return Some(EopValues {
            dut1_seconds: e.dut1_seconds,
            x_arcsec: e.x_arcsec,
            y_arcsec: e.y_arcsec,
            dx_mas: e.dx_mas,
            dy_mas: e.dy_mas,
            is_predicted: e.is_predicted,
        });
    }

    let e0 = &entries[idx];
    let e1 = &entries[idx + 1];

    // Fractional position between the two entries
    let t = (mjd - e0.mjd) / (e1.mjd - e0.mjd);

    // As in casacore's MeasIERS::get, remove the signed one-second step
    // from the upper sample. The new offset takes effect at midnight.
    let mut upper = e1.dut1_seconds;
    let change = upper - e0.dut1_seconds;
    if change.abs() > 0.5 {
        std::hint::cold_path();
        upper -= change.signum();
    }

    Some(EopValues {
        dut1_seconds: lerp(e0.dut1_seconds, upper, t),
        x_arcsec: lerp(e0.x_arcsec, e1.x_arcsec, t),
        y_arcsec: lerp(e0.y_arcsec, e1.y_arcsec, t),
        dx_mas: lerp(e0.dx_mas, e1.dx_mas, t),
        dy_mas: lerp(e0.dy_mas, e1.dy_mas, t),
        is_predicted: e0.is_predicted || e1.is_predicted,
    })
}

#[inline]
fn lerp(a: f64, b: f64, t: f64) -> f64 {
    a + t * (b - a)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entries(dut1s: &[(f64, f64)]) -> Vec<EopEntry> {
        dut1s
            .iter()
            .map(|&(mjd, dut1)| EopEntry {
                mjd,
                x_arcsec: 0.1,
                y_arcsec: 0.2,
                dut1_seconds: dut1,
                lod_seconds: 0.0,
                dx_mas: 0.0,
                dy_mas: 0.0,
                is_predicted: false,
            })
            .collect()
    }

    #[test]
    fn interpolate_midpoint() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        let v = interpolate(&entries, 51544.5).unwrap();
        assert!((v.dut1_seconds - 0.4).abs() < 1e-10);
    }

    #[test]
    fn interpolate_at_entry() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        let v = interpolate(&entries, 51544.0).unwrap();
        assert!((v.dut1_seconds - 0.3).abs() < 1e-10);
    }

    #[test]
    fn interpolate_outside_range() {
        let entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        assert!(interpolate(&entries, 51543.0).is_none());
        assert!(interpolate(&entries, 51546.0).is_none());
    }

    #[test]
    fn dut1_keeps_the_daily_drift_until_the_leap_takes_effect() {
        // IERSeop97 on 2016-12-31 and 2017-01-01. Only the 0.9464 ms
        // decrease is spread over the day. The extra second starts at midnight.
        let entries = make_entries(&[(57_753.0, -0.4077859), (57_754.0, 0.5912677)]);
        for (mjd, expected) in [
            (57_753.25, -0.4080225),
            (57_753.5, -0.4082591),
            (57_753.75, -0.4084957),
            (57_754.0, 0.5912677),
        ] {
            let value = interpolate(&entries, mjd).unwrap();
            assert!(
                (value.dut1_seconds - expected).abs() < 1e-12,
                "{mjd}: {value:?}"
            );
        }
    }

    #[test]
    fn dut1_removes_a_negative_step_with_the_opposite_sign() {
        let entries = make_entries(&[(51_544.0, 0.8), (51_545.0, -0.202)]);
        let value = interpolate(&entries, 51_544.75).unwrap();
        assert!((value.dut1_seconds - 0.7985).abs() < 1e-12);
    }

    #[test]
    fn interpolate_polar_motion() {
        let mut entries = make_entries(&[(51544.0, 0.3), (51545.0, 0.5)]);
        entries[0].x_arcsec = 0.1;
        entries[1].x_arcsec = 0.3;
        let v = interpolate(&entries, 51544.5).unwrap();
        assert!((v.x_arcsec - 0.2).abs() < 1e-10);
    }
}
