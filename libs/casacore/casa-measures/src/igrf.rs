// SPDX-License-Identifier: LGPL-3.0-or-later
//! IGRF coefficient loading, interpolation and date conversion.

use std::path::Path;

use casa_core::{ScalarValue, Value};

use super::{MeasuresDataError, RuntimeTable, ScientificStateHasher};

#[derive(Debug, Clone)]
pub(super) struct IgrfTable {
    years: Vec<f64>,
    mjd0: f64,
    step_days: f64,
    coeffs_by_year: Vec<Vec<f64>>,
    rates_by_year: Vec<Vec<f64>>,
    nmax: usize,
}

impl IgrfTable {
    pub(super) fn retained_heap_bytes(&self) -> Option<usize> {
        let mut bytes = self
            .years
            .capacity()
            .checked_mul(size_of::<f64>())?
            .checked_add(
                self.coeffs_by_year
                    .capacity()
                    .checked_mul(size_of::<Vec<f64>>())?,
            )?
            .checked_add(
                self.rates_by_year
                    .capacity()
                    .checked_mul(size_of::<Vec<f64>>())?,
            )?;
        for coefficients in self.coeffs_by_year.iter().chain(&self.rates_by_year) {
            bytes = bytes.checked_add(coefficients.capacity().checked_mul(size_of::<f64>())?)?;
        }
        Some(bytes)
    }

    pub(super) fn coefficients_at_mjd(
        &self,
        mjd: f64,
    ) -> Result<(Vec<f64>, usize), MeasuresDataError> {
        if !mjd.is_finite() || self.coeffs_by_year.is_empty() {
            return Err(MeasuresDataError::MissingData(
                "invalid IGRF model epoch or empty coefficient table".into(),
            ));
        }
        // casacore uses a uniform five-year grid. MJD0 is one interval
        // before the first row. The end rows supply extrapolation rates.
        let row = (((mjd - self.mjd0) / self.step_days) as usize)
            .saturating_sub(1)
            .min(self.coeffs_by_year.len() - 1);
        let row_mjd = self.mjd0 + (row + 1) as f64 * self.step_days;
        let years = 5.0 * (mjd - row_mjd) / self.step_days;
        if !years.is_finite() {
            return Err(MeasuresDataError::MissingData(
                "IGRF epoch offset is not finite".into(),
            ));
        }
        let mut values = Vec::with_capacity(self.coeffs_by_year[row].len());
        for (base, rate) in self.coeffs_by_year[row]
            .iter()
            .zip(&self.rates_by_year[row])
        {
            let value = base + rate * years;
            if !value.is_finite() {
                return Err(MeasuresDataError::MissingData(
                    "IGRF coefficient overflowed at requested epoch".into(),
                ));
            }
            values.push(value);
        }
        Ok((values, self.nmax))
    }

    pub(super) fn coefficients_for_decimal_year(
        &self,
        decimal_year: f64,
    ) -> Result<(Vec<f64>, usize), MeasuresDataError> {
        if !decimal_year.is_finite() {
            return Err(MeasuresDataError::MissingData(
                "IGRF decimal year must be finite".into(),
            ));
        }
        let min_year = *self.years.first().ok_or_else(|| {
            MeasuresDataError::MissingData("IGRF table has no year rows".to_string())
        })?;
        let last_year = *self.years.last().ok_or_else(|| {
            MeasuresDataError::MissingData("IGRF table has no year rows".to_string())
        })?;
        let max_year = last_year + 5.0;
        if decimal_year < min_year || decimal_year > max_year {
            return Err(MeasuresDataError::MissingData(format!(
                "IGRF date must be between {min_year:.0}-01-01 and {max_year:.0}-12-31"
            )));
        }

        let coeffs = if decimal_year >= last_year {
            extrapolate_coefficients(
                decimal_year,
                last_year,
                self.coeffs_by_year.last().ok_or_else(|| {
                    MeasuresDataError::MissingData("IGRF table has no coefficients".into())
                })?,
                self.rates_by_year.last().ok_or_else(|| {
                    MeasuresDataError::MissingData("IGRF table has no rates".into())
                })?,
            )
        } else {
            let lower = self
                .years
                .iter()
                .position(|year| *year > decimal_year)
                .and_then(|upper| upper.checked_sub(1))
                .ok_or_else(|| {
                    MeasuresDataError::MissingData("IGRF year grid is not ordered".into())
                })?;
            interpolate_coefficients(
                decimal_year,
                self.years[lower],
                &self.coeffs_by_year[lower],
                self.years[lower + 1],
                &self.coeffs_by_year[lower + 1],
            )
        };
        if coeffs.iter().any(|value| !value.is_finite()) {
            return Err(MeasuresDataError::MissingData(
                "IGRF interpolated coefficients are not finite".into(),
            ));
        }

        Ok((coeffs, self.nmax))
    }
}

impl IgrfTable {
    pub(super) fn hash_state(
        &self,
        state: &mut ScientificStateHasher,
    ) -> Result<(), MeasuresDataError> {
        state.sequence_len(self.years.len())?;
        for year in &self.years {
            state.float(*year);
        }
        state.sequence_len(self.coeffs_by_year.len())?;
        for coefficients in &self.coeffs_by_year {
            state.sequence_len(coefficients.len())?;
            for coefficient in coefficients {
                state.float(*coefficient);
            }
        }
        state.float(self.mjd0);
        state.float(self.step_days);
        state.sequence_len(self.rates_by_year.len())?;
        for rates in &self.rates_by_year {
            state.sequence_len(rates.len())?;
            for rate in rates {
                state.float(*rate);
            }
        }
        state.sequence_len(self.nmax)?;

        Ok(())
    }
}

pub(super) fn load_igrf_from(root: &Path) -> Result<IgrfTable, MeasuresDataError> {
    let table = RuntimeTable::open(&root.join("geodetic/IGRF"))?;
    let mjd = table.scalar_f64("MJD")?;
    let row_count = table.row_count();
    if row_count == 0 || mjd.len() != row_count {
        return Err(MeasuresDataError::MissingData(
            "IGRF table has no valid MJD rows".to_string(),
        ));
    }
    let mut years = Vec::with_capacity(row_count);
    let mut coeffs_by_year = Vec::with_capacity(row_count);
    let mut rates_by_year = Vec::with_capacity(row_count);
    let keyword = |name| match table.table.keywords().get(name) {
        Some(Value::Scalar(ScalarValue::Float64(value))) if value.is_finite() && *value > 0.0 => {
            Ok(*value)
        }
        _ => Err(MeasuresDataError::MissingData(format!(
            "invalid IGRF table keyword {name}"
        ))),
    };
    let mjd0 = keyword("MJD0")?;
    let step_days = keyword("dMJD")?;
    let mut expected_len = None;
    let mut nmax = 0usize;

    for (row, mjd_value) in mjd.iter().copied().enumerate() {
        if !mjd_value.is_finite() || (row > 0 && mjd_value <= mjd[row - 1]) {
            return Err(MeasuresDataError::MissingData(format!(
                "invalid or unsorted IGRF MJD at row {row}"
            )));
        }
        let year = decimal_year_from_mjd(mjd_value)?;
        if years.last().is_some_and(|prev| year <= *prev) {
            return Err(MeasuresDataError::MissingData(format!(
                "non-increasing IGRF year at row {row}"
            )));
        }
        years.push(year);
        let coeffs = table.array_f64_cell("COEF", row)?;
        let row_nmax = solve_igrf_nmax(coeffs.len())?;
        if let Some(len) = expected_len {
            if coeffs.len() != len {
                return Err(MeasuresDataError::MissingData(format!(
                    "inconsistent IGRF coefficient count at row {row}"
                )));
            }
        } else {
            expected_len = Some(coeffs.len());
            nmax = row_nmax;
        }
        if coeffs.iter().any(|value| !value.is_finite()) {
            return Err(MeasuresDataError::MissingData(format!(
                "non-finite IGRF coefficient at row {row}"
            )));
        }
        let rates = table.array_f64_cell("dCOEF", row)?;
        if rates.len() != coeffs.len() || rates.iter().any(|value| !value.is_finite()) {
            return Err(MeasuresDataError::MissingData(format!(
                "wrong or non-finite IGRF rates at row {row}"
            )));
        }
        coeffs_by_year.push(coeffs);
        rates_by_year.push(rates);
    }

    Ok(IgrfTable {
        years,
        coeffs_by_year,
        mjd0,
        step_days,
        rates_by_year,
        nmax,
    })
}

fn decimal_year_from_mjd(mjd: f64) -> Result<f64, MeasuresDataError> {
    if !mjd.is_finite() {
        return Err(MeasuresDataError::MissingData(
            "IGRF MJD must be finite".into(),
        ));
    }
    let jd = mjd + 2_400_000.5;
    let z = (jd + 0.5).floor();
    let f = (jd + 0.5) - z;
    let mut a = z;
    if z >= 2_299_161.0 {
        let alpha = ((z - 1_867_216.25) / 36_524.25).floor();
        a = z + 1.0 + alpha - (alpha / 4.0).floor();
    }
    let b = a + 1524.0;
    let c = ((b - 122.1) / 365.25).floor();
    let d = (365.25 * c).floor();
    let e = ((b - d) / 30.6001).floor();
    let day = b - d - (30.6001 * e).floor() + f;
    let month = if e < 14.0 { e - 1.0 } else { e - 13.0 };
    let year = if month > 2.0 { c - 4716.0 } else { c - 4715.0 };

    if !year.is_finite()
        || !month.is_finite()
        || !day.is_finite()
        || !(1.0..=12.0).contains(&month)
        || !(1.0..32.0).contains(&day)
    {
        return Err(MeasuresDataError::MissingData(format!(
            "invalid IGRF calendar date for MJD {mjd}"
        )));
    }
    let year_i = year as i32;
    let month_i = month as i32;
    let leap = if (year_i % 4 == 0) && ((year_i % 100 != 0) || (year_i % 400 == 0)) {
        1
    } else {
        0
    };
    const DAYS: [i32; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
    let mut day_in_year = f64::from(DAYS[(month_i - 1) as usize]) + (day - 1.0);
    if month_i > 2 {
        day_in_year += f64::from(leap);
    }
    Ok(f64::from(year_i) + (day_in_year / (365.0 + f64::from(leap))))
}

fn solve_igrf_nmax(coeff_len: usize) -> Result<usize, MeasuresDataError> {
    for nmax in 1..32 {
        if nmax * (nmax + 2) == coeff_len {
            return Ok(nmax);
        }
    }
    Err(MeasuresDataError::MissingData(format!(
        "unable to derive IGRF nmax from coefficient length {coeff_len}"
    )))
}

fn interpolate_coefficients(
    date: f64,
    year1: f64,
    coeffs1: &[f64],
    year2: f64,
    coeffs2: &[f64],
) -> Vec<f64> {
    let factor = (date - year1) / (year2 - year1);
    coeffs1
        .iter()
        .zip(coeffs2.iter())
        .map(|(lhs, rhs)| lhs + factor * (rhs - lhs))
        .collect()
}

fn extrapolate_coefficients(date: f64, base_year: f64, main: &[f64], sv: &[f64]) -> Vec<f64> {
    let factor = date - base_year;
    main.iter()
        .zip(sv.iter())
        .map(|(main_coeff, sv_coeff)| main_coeff + factor * sv_coeff)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_table() -> IgrfTable {
        IgrfTable {
            years: vec![1900.0, 1905.0],
            mjd0: 13_193.75,
            step_days: 1_826.25,
            coeffs_by_year: vec![vec![1.0, 2.0, 3.0], vec![6.0, 7.0, 8.0]],
            rates_by_year: vec![vec![1.0, 1.0, 1.0], vec![2.0, 2.0, 2.0]],
            nmax: 1,
        }
    }

    #[test]
    fn decimal_year_maps_january_first_exactly_and_rejects_non_finite() {
        assert_eq!(decimal_year_from_mjd(15_020.0).unwrap(), 1900.0);
        assert_eq!(decimal_year_from_mjd(51_544.0).unwrap(), 2000.0);
        let dec31_leap = decimal_year_from_mjd(51_909.0).unwrap();
        assert!((dec31_leap - (2000.0 + 365.0 / 366.0)).abs() < 1e-12);
        assert!(decimal_year_from_mjd(f64::NAN).is_err());
        assert!(decimal_year_from_mjd(f64::INFINITY).is_err());
    }

    #[test]
    fn decimal_year_lookup_rejects_nan_and_accepts_exact_first_epoch() {
        let table = sample_table();
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(table.coefficients_for_decimal_year(bad).is_err());
        }
        let (coeffs, nmax) = table.coefficients_for_decimal_year(1900.0).unwrap();
        assert_eq!(nmax, 1);
        assert_eq!(coeffs, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn mjd_lookup_rejects_overflowed_extrapolation() {
        let table = sample_table();
        assert!(table.coefficients_at_mjd(f64::MAX).is_err());
        assert!(table.coefficients_at_mjd(f64::NAN).is_err());
    }
}
