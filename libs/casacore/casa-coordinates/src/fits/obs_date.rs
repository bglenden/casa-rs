// SPDX-License-Identifier: LGPL-3.0-or-later
//! The observation date in a FITS header: `DATE-OBS` and `TIMESYS`.
//!
//! casacore's `ObsInfo::toFITS` writes the date with `FITSDateUtil::toFITS`:
//! `MVTime::string(MVTime::FITS, 12)` of the epoch in its own time scale,
//! `yyyy-mm-ddThh:mm:ss.ssssss`, with that scale in `TIMESYS`.
//! `FITSCoordinateUtil::getObsInfo` reads it back: `MJD-OBS` when the header
//! has it, else `DATE-OBS` (`FITSDateUtil::fromFITS`, which also reads
//! FITS's old `dd/mm/yy`), in the scale `TIMESYS` names, UTC without one.

use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::quanta::Quantity;
use casa_core::quanta::format::{FITS, format_time};

/// `DATE-OBS` and `TIMESYS` for `epoch`.
///
/// casacore names Terrestrial Time `TDT` and UT1 `UT`; this writes the FITS
/// standard's `TT` and `UT1`, which casacore reads as the same scales.
pub(super) fn fits_date(epoch: &MEpoch) -> (String, String) {
    // ObsInfo::toFITS constructs MVTime from obsDate().get("s").
    // Converting those seconds back into days can round by one f64 step.
    const SECONDS_IN_DAY: f64 = 86_400.0;
    let seconds = epoch.value().as_mjd() * SECONDS_IN_DAY;
    (
        format_time(seconds / SECONDS_IN_DAY, FITS, 12),
        epoch.refer().as_str().to_string(),
    )
}

/// The epoch of a header's `MJD-OBS`, or else its `DATE-OBS`, in the scale
/// of its `TIMESYS`; `None` when it has neither date, or the date or scale
/// does not decode. casa-rs then sets no date rather than guess a scale:
/// `FITSDateUtil::fromFITS` refuses an unknown one, though CASA 6.7.6's
/// `importfits`, which loses every `TIMESYS`, labels the date UTC.
pub(super) fn obs_epoch(
    mjd_obs: Option<f64>,
    date_obs: Option<&str>,
    timesys: Option<&str>,
) -> Option<MEpoch> {
    let reference = match timesys.map(str::trim) {
        None | Some("") => EpochRef::UTC,
        Some(name) => name.parse().ok()?,
    };
    let mjd = match (mjd_obs, date_obs) {
        (Some(mjd), _) if mjd.is_finite() => mjd,
        (Some(_), _) => return None,
        (None, Some(date)) => date_mjd(date.trim())?,
        (None, None) => return None,
    };
    Some(MEpoch::from_mjd(mjd, reference))
}

/// `date` in MJD days: `yyyy-mm-dd[Thh:mm:ss[.s…]]`, or the old `dd/mm/yy`
/// of the twentieth century.
fn date_mjd(date: &str) -> Option<f64> {
    if date.contains('/') {
        let parts = date.split('/').collect::<Vec<_>>();
        let [day, month, year] = parts.as_slice() else {
            return None;
        };
        let two_digits = |part: &&str| part.len() == 2 && part.bytes().all(|b| b.is_ascii_digit());
        if ![day, month, year].into_iter().all(two_digits) {
            return None;
        }
        return days(&format!("19{year}/{month}/{day}"));
    }
    // Require a FITS ISO-8601 calendar prefix (`yyyy-mm-dd[...]`) so Quantity::read
    // does not accept non-date day quantities such as `"5 d"`, `"today"`, or `"now"`.
    if !is_fits_iso_date_prefix(date) {
        return None;
    }
    days(date)
}

fn is_fits_iso_date_prefix(date: &str) -> bool {
    let date_part = date.split(['T', 't', ' ']).next().unwrap_or("");
    let mut parts = date_part.split('-');
    let (Some(year), Some(month), Some(day), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    year.len() >= 4
        && (1..=2).contains(&month.len())
        && (1..=2).contains(&day.len())
        && [year, month, day]
            .into_iter()
            .all(|part| part.bytes().all(|b| b.is_ascii_digit()))
}

/// `text` read as `MVTime::read` reads a date, in days.
fn days(text: &str) -> Option<f64> {
    let quantity = Quantity::read(text).ok()?;
    (quantity.unit().name() == "d" && quantity.value().is_finite()).then(|| quantity.value())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mjd(epoch: &MEpoch) -> f64 {
        epoch.value().as_mjd()
    }

    #[test]
    fn a_date_is_written_as_casa_writes_it() {
        // CASA 6.7.6's exportfits of an image observed at MJD
        // 51544.123456789 UTC, and of one at 59000.5 TAI.
        assert_eq!(
            fits_date(&MEpoch::from_mjd(51_544.123_456_789, EpochRef::UTC)),
            ("2000-01-01T02:57:46.666569".to_string(), "UTC".to_string())
        );
        assert_eq!(
            fits_date(&MEpoch::from_mjd(59_000.5, EpochRef::TAI)),
            ("2020-05-31T12:00:00.000000".to_string(), "TAI".to_string())
        );
    }

    #[test]
    fn fits_dates_round_trip_through_seconds_before_formatting() {
        for (epoch, expected) in [
            (61_364.609_530_936_24, "2026-11-20T14:37:43.472892"),
            (61_364.609_530_936_31, "2026-11-20T14:37:43.472896"),
        ] {
            assert_eq!(
                fits_date(&MEpoch::from_mjd(epoch, EpochRef::UTC)),
                (expected.to_string(), "UTC".to_string())
            );
        }
    }

    #[test]
    fn dates_at_day_and_leap_day_boundaries_are_written_as_casa_writes_them() {
        // CASA 6.7.6's exportfits of each epoch (#1020 review): the last
        // microsecond of a day, the last of a leap day and the next day's
        // first, and an epoch whose rounding would carry over midnight.
        for (value, reference, date) in [
            (
                59_000.999_999_999_99,
                EpochRef::UTC,
                "2020-05-31T23:59:59.999999",
            ),
            (
                59_001.0 - 5.0e-12,
                EpochRef::UTC,
                "2020-05-31T23:59:59.999999",
            ),
            (58_908.5, EpochRef::UTC, "2020-02-29T12:00:00.000000"),
            (
                58_908.999_999_999_99,
                EpochRef::UTC,
                "2020-02-29T23:59:59.999999",
            ),
            (58_909.0, EpochRef::UTC, "2020-03-01T00:00:00.000000"),
            // CASA names these scales UT and TDT; casa-rs writes the FITS
            // standard's UT1 and TT, which casacore reads alike.
            (59_000.25, EpochRef::UT1, "2020-05-31T06:00:00.000000"),
            (51_544.5, EpochRef::TT, "2000-01-01T12:00:00.000000"),
        ] {
            let (written, timesys) = fits_date(&MEpoch::from_mjd(value, reference));
            assert_eq!(written, date, "{value} {reference:?}");
            assert_eq!(timesys, reference.as_str());
        }
    }

    #[test]
    fn a_written_date_reads_back_in_its_scale() {
        for (value, reference) in [
            (51_544.123_456_789, EpochRef::UTC),
            (59_000.5, EpochRef::TAI),
            (60_000.25, EpochRef::TT),
            (59_000.25, EpochRef::UT1),
            (58_908.999_999_999_99, EpochRef::UTC),
        ] {
            let (date, timesys) = fits_date(&MEpoch::from_mjd(value, reference));
            let epoch = obs_epoch(None, Some(&date), Some(&timesys)).unwrap();
            assert_eq!(epoch.refer(), reference);
            // To the microsecond the date is written to.
            assert!((mjd(&epoch) - value).abs() * 86_400.0 < 1e-6, "{date}");
        }
    }

    #[test]
    fn headers_read_as_casacore_reads_them() {
        // No TIMESYS is UTC; casacore's aliases name their scales.
        let epoch = obs_epoch(None, Some("2020-05-31T12:00:00"), None).unwrap();
        assert_eq!((mjd(&epoch), epoch.refer()), (59_000.5, EpochRef::UTC));
        let epoch = obs_epoch(None, Some("2020-05-31"), Some("TDT ")).unwrap();
        assert_eq!((mjd(&epoch), epoch.refer()), (59_000.0, EpochRef::TT));
        // MJD-OBS before DATE-OBS.
        let epoch = obs_epoch(Some(51_544.5), Some("2020-05-31"), Some("IAT")).unwrap();
        assert_eq!((mjd(&epoch), epoch.refer()), (51_544.5, EpochRef::TAI));
        // FITS's old form, of the twentieth century.
        let epoch = obs_epoch(None, Some("31/12/99"), None).unwrap();
        assert_eq!(mjd(&epoch), 51_543.0);
    }

    #[test]
    fn a_date_or_scale_that_does_not_decode_gives_no_date() {
        // casa-rs's old placeholder, an unknown scale, non-finite MJD,
        // non-date day quantities, and no date at all.
        assert!(obs_epoch(None, Some("MJD 51544.0000000000"), None).is_none());
        assert!(obs_epoch(None, Some("2020-05-31"), Some("GPS-ish")).is_none());
        assert!(obs_epoch(None, Some("1/2/3"), None).is_none());
        assert!(obs_epoch(None, None, Some("UTC")).is_none());
        assert!(obs_epoch(Some(f64::NAN), Some("2020-05-31"), None).is_none());
        assert!(obs_epoch(Some(f64::INFINITY), None, None).is_none());
        assert!(obs_epoch(None, Some("5 d"), None).is_none());
        assert!(obs_epoch(None, Some("10.d"), None).is_none());
        assert!(obs_epoch(None, Some("today"), None).is_none());
        assert!(obs_epoch(None, Some("now"), None).is_none());
    }
}
