// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calendar/time formatting helpers for Modified Julian Date values.
//!
//! This module provides [`MvTime`], a lightweight Rust counterpart to C++
//! `casacore::MVTime`. Like `MVTime`, it stores its internal value as an MJD
//! day count and offers calendar extraction plus simple human-readable
//! formatting. The initial Rust implementation focuses on the subset currently
//! needed by MeasurementSet summary/reporting code.

/// MJD of the Unix epoch (1970-01-01).
const MJD_UNIX_EPOCH_DAYS: i64 = 40_587;
/// MJD of the Gregorian calendar adoption (1582-10-15).
const MJD_GREGORIAN_START_DAYS: i64 = -100_840;
/// MJD offset for Julian calendar epoch conversion (`-4712-01-01` -> MJD `-2400001`).
const JULIAN_MJD_OFFSET: i64 = 678_883;

/// The current time, UTC, ISO 8601 to the second.
pub fn utc_now_iso8601() -> String {
    let unix_seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let unix_days = (unix_seconds / 86_400) as i64;
    let rem = unix_seconds % 86_400;
    let (year, month, day) = civil_from_days(unix_days);
    let hour = rem / 3_600;
    let minute = (rem / 60) % 60;
    let second = rem % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}+00:00")
}

/// A calendar/time value stored as Modified Julian Date days.
///
/// This is the Rust counterpart to C++ `casacore::MVTime`. It intentionally
/// stores a single `f64` MJD day count, which is appropriate for formatting and
/// low-precision calendar conversion. Calendar conversions follow casacore's
/// `MVTime` convention (Gregorian from 1582-10-15, Julian before). For
/// high-precision epoch arithmetic use [`crate::measures::MjdHighPrec`] or
/// [`crate::measures::MEpoch`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MvTime {
    mjd_days: f64,
}

impl MvTime {
    /// Creates an `MvTime` from Modified Julian Date days.
    pub const fn from_mjd_days(mjd_days: f64) -> Self {
        Self { mjd_days }
    }

    /// Creates an `MvTime` from Modified Julian Date seconds.
    pub fn from_mjd_seconds(mjd_seconds: f64) -> Self {
        Self {
            mjd_days: mjd_seconds / 86_400.0,
        }
    }

    /// Returns the stored Modified Julian Date in days.
    pub const fn as_mjd_days(self) -> f64 {
        self.mjd_days
    }

    /// Returns the stored Modified Julian Date in seconds.
    pub fn as_mjd_seconds(self) -> f64 {
        self.mjd_days * 86_400.0
    }

    /// Creates an `MvTime` from a UTC calendar date/time.
    ///
    /// Uses the Gregorian calendar from 1582-10-15 and the Julian calendar
    /// before (rejecting the skipped Gregorian reform dates 1582-10-05..=14),
    /// matching C++ `casacore::MVTime`.
    pub fn from_ymd_hms_utc(
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: f64,
    ) -> Option<Self> {
        if !(1..=12).contains(&month) {
            return None;
        }
        if year == 1582 && month == 10 && (5..=14).contains(&day) {
            return None;
        }
        let max_day = days_in_month(year, month);
        if day == 0 || day > max_day || hour > 23 || minute > 59 || !(0.0..60.0).contains(&second) {
            return None;
        }

        let mjd_days = if is_gregorian_date(year, month, day) {
            days_from_civil(year, month, day) + MJD_UNIX_EPOCH_DAYS
        } else {
            julian_mjd_from_ymd(year, month, day)
        };
        let fractional_day = (hour as f64 * 3_600.0 + minute as f64 * 60.0 + second) / 86_400.0;
        Some(Self::from_mjd_days(mjd_days as f64 + fractional_day))
    }

    /// Returns the calendar year.
    pub fn year(self) -> i32 {
        self.date_parts().year
    }

    /// Returns the month number in the range `1..=12`.
    pub fn month(self) -> u32 {
        self.date_parts().month
    }

    /// Returns the day-of-month in the range `1..=31`.
    pub fn month_day(self) -> u32 {
        self.date_parts().day
    }

    /// Formats the value as `dd-Mon-yyyy`.
    pub fn format_dmy_date(self) -> String {
        if !self.mjd_days.is_finite() {
            return format!("{}", self.mjd_days);
        }
        let parts = self.date_parts();
        format!(
            "{:02}-{}-{:04}",
            parts.day,
            month_abbrev(parts.month as usize),
            parts.year
        )
    }

    /// Formats the time portion as `hh:mm:ss[.f...]`.
    pub fn format_time(self, second_decimals: usize) -> String {
        if !self.mjd_days.is_finite() {
            return format!("{}", self.mjd_days);
        }
        let parts = self.time_parts(second_decimals);
        format_time_parts(parts, second_decimals)
    }

    /// Formats the value as `dd-Mon-yyyy/hh:mm:ss[.f...]`.
    pub fn format_dmy(self, second_decimals: usize) -> String {
        if !self.mjd_days.is_finite() {
            return format!("{}", self.mjd_days);
        }
        let date = self.date_parts();
        let time = format_time_parts(self.time_parts(second_decimals), second_decimals);
        format!(
            "{:02}-{}-{:04}/{}",
            date.day,
            month_abbrev(date.month as usize),
            date.year,
            time
        )
    }

    fn date_parts(self) -> DateParts {
        // Bound day count well inside i64/i32 calendar arithmetic range.
        const MAX_CALENDAR_MJD: f64 = 7.0e11;
        let clamped = if self.mjd_days.is_finite() {
            self.mjd_days
                .floor()
                .clamp(-MAX_CALENDAR_MJD, MAX_CALENDAR_MJD)
        } else {
            0.0
        };
        let mjd_days = clamped as i64;
        let (year, month, day) = if mjd_days >= MJD_GREGORIAN_START_DAYS {
            civil_from_days(mjd_days - MJD_UNIX_EPOCH_DAYS)
        } else {
            ymd_from_julian_mjd(mjd_days)
        };

        DateParts { year, month, day }
    }

    fn time_parts(self, second_decimals: usize) -> TimeParts {
        let eff_dec = second_decimals.min(15);
        let scale = 10_u128.pow(eff_dec as u32);
        let day_floor = self.mjd_days.floor();
        let day_fraction = (self.mjd_days - day_floor).clamp(0.0, 1.0);
        let total_seconds = day_fraction * 86_400.0;
        let whole_sec = total_seconds.floor();
        let frac_sec = total_seconds - whole_sec;
        let mut fractional_second = (frac_sec * scale as f64).round() as u128;
        let mut whole_sec_u = whole_sec as u128;
        if fractional_second >= scale {
            whole_sec_u += 1;
            fractional_second -= scale;
        }

        let hour = (whole_sec_u / 3_600) as u32;
        let minute = ((whole_sec_u / 60) % 60) as u32;
        let second = (whole_sec_u % 60) as u32;

        TimeParts {
            hour,
            minute,
            second,
            fractional_second: fractional_second as u64,
            eff_dec,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DateParts {
    year: i32,
    month: u32,
    day: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimeParts {
    hour: u32,
    minute: u32,
    second: u32,
    fractional_second: u64,
    eff_dec: usize,
}

fn format_time_parts(parts: TimeParts, second_decimals: usize) -> String {
    if second_decimals == 0 {
        return format!("{:02}:{:02}:{:02}", parts.hour, parts.minute, parts.second);
    }
    let eff_dec = parts.eff_dec;
    let mut out = format!(
        "{:02}:{:02}:{:02}.{:0eff_dec$}",
        parts.hour, parts.minute, parts.second, parts.fractional_second,
    );
    for _ in eff_dec..second_decimals {
        out.push('0');
    }
    out
}

fn is_gregorian_date(year: i32, month: u32, day: u32) -> bool {
    year > 1582 || (year == 1582 && (month > 10 || (month == 10 && day >= 15)))
}

fn civil_from_days(days_since_unix_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_unix_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    (year as i32, month as u32, day as u32)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let year = i64::from(year) - if month <= 2 { 1 } else { 0 };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let month = i64::from(month);
    let day = i64::from(day);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn julian_mjd_from_ymd(year: i32, month: u32, day: u32) -> i64 {
    let year = i64::from(year) - if month <= 2 { 1 } else { 0 };
    let era = year.div_euclid(4);
    let yoe = year - era * 4;
    let month = i64::from(month);
    let day = i64::from(day);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + doy;
    era * 1_461 + doe - JULIAN_MJD_OFFSET
}

fn ymd_from_julian_mjd(mjd_days: i64) -> (i32, u32, u32) {
    let z = mjd_days + JULIAN_MJD_OFFSET;
    let era = z.div_euclid(1_461);
    let doe = z - era * 1_461;
    let yoe = (doe - doe / 1_460) / 365;
    let y = yoe + era * 4;
    let doy = doe - 365 * yoe;
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    (year as i32, month as u32, day as u32)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn is_leap_year(year: i32) -> bool {
    if year < 1582 {
        year % 4 == 0
    } else {
        (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
    }
}

fn month_abbrev(month: usize) -> &'static str {
    match month {
        1 => "Jan",
        2 => "Feb",
        3 => "Mar",
        4 => "Apr",
        5 => "May",
        6 => "Jun",
        7 => "Jul",
        8 => "Aug",
        9 => "Sep",
        10 => "Oct",
        11 => "Nov",
        12 => "Dec",
        _ => "???",
    }
}

#[cfg(test)]
mod tests {
    use super::MvTime;

    #[test]
    fn formats_j2000_noon() {
        let time = MvTime::from_mjd_days(51_544.5);
        assert_eq!(time.year(), 2000);
        assert_eq!(time.month(), 1);
        assert_eq!(time.month_day(), 1);
        assert_eq!(time.format_dmy_date(), "01-Jan-2000");
        assert_eq!(time.format_time(1), "12:00:00.0");
        assert_eq!(time.format_dmy(1), "01-Jan-2000/12:00:00.0");
    }

    #[test]
    fn rounds_across_day_boundary() {
        let time = MvTime::from_mjd_days(51_544.0 + (86_399.96 / 86_400.0));
        assert_eq!(time.format_dmy(1), "01-Jan-2000/24:00:00.0");
        assert_eq!(time.format_dmy_date(), "01-Jan-2000");
    }

    #[test]
    fn formats_high_precision_fractions_without_truncation_or_overflow() {
        let half_sec = MvTime::from_mjd_seconds(0.5);
        assert_eq!(half_sec.format_time(10), "00:00:00.5000000000");
        assert_eq!(half_sec.format_time(15), "00:00:00.500000000000000");
        assert_eq!(half_sec.format_time(18), "00:00:00.500000000000000000");
    }

    #[test]
    fn handles_nonfinite_mjd_and_extreme_years_without_panicking() {
        assert_eq!(MvTime::from_mjd_days(f64::NAN).format_dmy(1), "NaN");
        assert_eq!(MvTime::from_mjd_days(f64::INFINITY).format_dmy(1), "inf");
        assert_eq!(
            MvTime::from_mjd_days(f64::NEG_INFINITY).format_dmy_date(),
            "-inf"
        );
        let far = MvTime::from_ymd_hms_utc(6_000_000, 1, 1, 0, 0, 0.0).expect("valid far year");
        assert!(far.as_mjd_days().is_finite());
        let min_yr = MvTime::from_ymd_hms_utc(i32::MIN, 1, 1, 0, 0, 0.0).expect("valid min year");
        assert!(min_yr.as_mjd_days().is_finite());
    }

    #[test]
    fn matches_casacore_julian_gregorian_transition() {
        let greg = MvTime::from_ymd_hms_utc(1582, 10, 15, 0, 0, 0.0).unwrap();
        assert_eq!(greg.as_mjd_days(), -100_840.0);
        assert_eq!(greg.format_dmy_date(), "15-Oct-1582");

        let jul = MvTime::from_ymd_hms_utc(1582, 10, 4, 0, 0, 0.0).unwrap();
        assert_eq!(jul.as_mjd_days(), -100_841.0);
        assert_eq!(jul.format_dmy_date(), "04-Oct-1582");
        assert_eq!(
            MvTime::from_mjd_days(-100_840.5).format_dmy_date(),
            "04-Oct-1582"
        );

        // Gregorian reform skipped 1582-10-05..=14.
        assert!(MvTime::from_ymd_hms_utc(1582, 10, 10, 0, 0, 0.0).is_none());
        // 1500 is a leap year in the Julian calendar.
        assert!(MvTime::from_ymd_hms_utc(1500, 2, 29, 0, 0, 0.0).is_some());
        let y1000 = MvTime::from_ymd_hms_utc(1000, 1, 1, 0, 0, 0.0).unwrap();
        assert_eq!(y1000.as_mjd_days(), -313_693.0);
    }

    #[test]
    fn formats_mjd_zero() {
        let time = MvTime::from_mjd_days(0.0);
        assert_eq!(time.format_dmy(1), "17-Nov-1858/00:00:00.0");
    }

    #[test]
    fn converts_calendar_to_mjd() {
        let time = MvTime::from_ymd_hms_utc(2000, 1, 1, 12, 0, 0.0).expect("valid calendar");
        assert!((time.as_mjd_days() - 51_544.5).abs() < 1e-10);
    }

    #[test]
    fn rejects_invalid_calendar_components() {
        assert!(MvTime::from_ymd_hms_utc(2000, 2, 30, 0, 0, 0.0).is_none());
        assert!(MvTime::from_ymd_hms_utc(2000, 13, 1, 0, 0, 0.0).is_none());
        assert!(MvTime::from_ymd_hms_utc(2000, 1, 1, 24, 0, 0.0).is_none());
    }
}
