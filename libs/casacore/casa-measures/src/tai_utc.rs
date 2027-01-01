// SPDX-License-Identifier: LGPL-3.0-or-later
//! UTC and TAI conversions using the runtime leap-second table.

use std::path::Path;

use super::{MeasuresDataError, RuntimeTable, TaiUtcEntry, TaiUtcTable};

pub(super) fn load_tai_utc_from(root: &Path) -> Result<TaiUtcTable, MeasuresDataError> {
    let table = RuntimeTable::open(&root.join("geodetic/TAI_UTC"))?;
    let mjd = table.scalar_f64("MJD")?;
    let d_utc = table.scalar_f64("dUTC")?;
    let offset = table.scalar_f64("Offset")?;
    let multiplier = table.scalar_f64("Multiplier")?;
    build_tai_utc_table(&mjd, &d_utc, &offset, &multiplier)
}

fn build_tai_utc_table(
    mjd: &[f64],
    d_utc: &[f64],
    offset: &[f64],
    multiplier: &[f64],
) -> Result<TaiUtcTable, MeasuresDataError> {
    let row_count = mjd.len();
    if row_count == 0
        || d_utc.len() != row_count
        || offset.len() != row_count
        || multiplier.len() != row_count
    {
        return Err(MeasuresDataError::TableRead(
            "TAI_UTC table is empty or has mismatched column lengths".to_string(),
        ));
    }
    let mut entries = Vec::with_capacity(row_count);
    for row in 0..row_count {
        if !mjd[row].is_finite()
            || !d_utc[row].is_finite()
            || !offset[row].is_finite()
            || !multiplier[row].is_finite()
        {
            return Err(MeasuresDataError::TableRead(format!(
                "non-finite TAI_UTC value at row {row}"
            )));
        }
        if row > 0 && mjd[row] < mjd[row - 1] {
            return Err(MeasuresDataError::TableRead(format!(
                "unsorted TAI_UTC MJD at row {row}"
            )));
        }
        entries.push(TaiUtcEntry {
            mjd: mjd[row],
            d_utc: d_utc[row],
            offset: offset[row],
            multiplier: multiplier[row],
        });
    }
    Ok(TaiUtcTable { entries })
}

impl TaiUtcTable {
    pub(super) fn tai_minus_utc_seconds(&self, utc_mjd: f64) -> Result<f64, MeasuresDataError> {
        if !utc_mjd.is_finite() {
            return Err(MeasuresDataError::MissingData(
                "UTC MJD must be finite".into(),
            ));
        }
        let entry = self
            .entries
            .iter()
            .rev()
            .find(|entry| utc_mjd >= entry.mjd)
            .or_else(|| self.entries.first())
            .ok_or_else(|| {
                MeasuresDataError::MissingData("TAI_UTC table contains no rows".to_string())
            })?;
        let offset = entry.d_utc + (utc_mjd - entry.offset) * entry.multiplier;
        if !offset.is_finite() {
            return Err(MeasuresDataError::MissingData(
                "TAI-UTC offset is not finite".into(),
            ));
        }
        Ok(offset)
    }

    pub(super) fn utc_mjd_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, MeasuresDataError> {
        if !tai_mjd.is_finite() {
            return Err(MeasuresDataError::MissingData(
                "TAI MJD must be finite".into(),
            ));
        }
        if self.entries.is_empty() {
            return Err(MeasuresDataError::MissingData(
                "TAI_UTC table contains no rows".to_string(),
            ));
        }
        // During 23:59:60 a scalar UTC day has no label for this second.
        // Check positive leap intervals before iterating so exact 2^k MJD
        // transitions (e.g. MJD 65536.0) cannot round into day.next_down()
        // and falsely converge. Leave historical frequency adjustments outside
        // this policy.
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
        let mut utc_mjd = tai_mjd;
        for _ in 0..8 {
            let offset_days = self.tai_minus_utc_seconds(utc_mjd)? / 86_400.0;
            let next = tai_mjd - offset_days;
            if !next.is_finite() {
                return Err(MeasuresDataError::MissingData(
                    "UTC MJD conversion overflowed".into(),
                ));
            }
            if (next - utc_mjd).abs() < 1e-14 {
                return Ok(next);
            }
            utc_mjd = next;
        }
        Ok(utc_mjd)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{TaiUtcEntry, TaiUtcTable};

    fn sample_table() -> TaiUtcTable {
        TaiUtcTable {
            entries: vec![
                TaiUtcEntry {
                    mjd: 37_300.0,
                    d_utc: 1.422_818,
                    offset: 37_300.0,
                    multiplier: 0.001_296,
                },
                TaiUtcEntry {
                    mjd: 57_754.0,
                    d_utc: 36.0,
                    offset: 0.0,
                    multiplier: 0.0,
                },
                // Synthetic positive leap at exact 2^16 MJD (65536.0, 2038-04-22).
                TaiUtcEntry {
                    mjd: 65_536.0,
                    d_utc: 37.0,
                    offset: 0.0,
                    multiplier: 0.0,
                },
            ],
        }
    }

    #[test]
    fn non_finite_inputs_are_rejected() {
        let table = sample_table();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(table.tai_minus_utc_seconds(bad).is_err());
            assert!(table.utc_mjd_from_tai_mjd(bad).is_err());
        }
    }

    #[test]
    fn power_of_two_mjd_positive_leap_second_is_rejected_at_exact_start() {
        let table = sample_table();
        let day = 65_536.0_f64;
        let start = day + 36.0 / 86_400.0;
        let end = day + 37.0 / 86_400.0;
        for tai in [start, start.next_up(), (start + end) / 2.0, end.next_down()] {
            let err = table.utc_mjd_from_tai_mjd(tai).unwrap_err();
            assert!(err.to_string().contains("positive leap second"), "{err}");
        }
        assert_eq!(table.utc_mjd_from_tai_mjd(end).unwrap(), day);
        let before = table.utc_mjd_from_tai_mjd(start.next_down()).unwrap();
        assert!(before < day);
    }

    #[test]
    fn pre_1961_extrapolates_first_entry_matching_casa() {
        let table = sample_table();
        let offset = table.tai_minus_utc_seconds(0.0).unwrap();
        assert!((offset - (-46.917_982)).abs() < 1e-12);
    }

    #[test]
    fn empty_table_returns_error() {
        let empty = TaiUtcTable {
            entries: Vec::new(),
        };
        assert!(empty.tai_minus_utc_seconds(51_544.0).is_err());
        assert!(empty.utc_mjd_from_tai_mjd(51_544.0).is_err());
    }

    #[test]
    fn build_tai_utc_table_rejects_empty_non_finite_and_unsorted_rows() {
        assert!(super::build_tai_utc_table(&[], &[], &[], &[]).is_err());
        assert!(
            super::build_tai_utc_table(
                &[50_000.0, 49_999.0],
                &[1.0, 2.0],
                &[0.0, 0.0],
                &[0.0, 0.0]
            )
            .is_err()
        );
        assert!(super::build_tai_utc_table(&[50_000.0], &[f64::NAN], &[0.0], &[0.0]).is_err());
        assert!(
            super::build_tai_utc_table(
                &[50_000.0, 51_000.0],
                &[1.0, 2.0],
                &[0.0, 0.0],
                &[0.0, 0.0]
            )
            .is_ok()
        );
    }
}
