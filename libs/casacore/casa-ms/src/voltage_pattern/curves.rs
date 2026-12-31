// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sampled radial beam laws stored by CASA VPManager.

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_numerics::BeamPattern;

use super::{VoltagePatternError, radial_pattern, reference_radius};

/// Return the peak and retained bytes of a saved radial lookup. The input
/// record is covered by the caller's table reservation.
#[must_use]
pub fn radial_curve_storage(record: &RecordValue) -> (u64, u64) {
    let len = |field| match record.get(field) {
        Some(Value::Array(ArrayValue::Float64(value))) => value.len() as u64,
        _ => 0,
    };
    let lookup = BeamPattern::BYTES.saturating_add(128);
    match name(record) {
        Some("IPOLY") if record.get("fitfreqs").is_some() => {
            let elems = len("coeff").saturating_add(len("fitfreqs"));
            let retained = 256u64.saturating_add(elems.saturating_mul(size_of::<f64>() as u64));
            (retained, retained)
        }
        Some("COSPOLY") => (
            lookup.saturating_add(len("scale").saturating_mul(size_of::<f64>() as u64)),
            lookup,
        ),
        Some("NUMERIC") => (
            lookup.saturating_add(
                len("vect").saturating_mul((size_of::<f32>() + size_of::<f64>()) as u64),
            ),
            lookup,
        ),
        _ => (lookup, lookup),
    }
}

/// Compile a Gaussian, Airy, polynomial, inverse polynomial, cosine
/// polynomial or sinc-interpolated radial pattern from its CASA record.
/// The caller reserves the memory reported by [`radial_curve_storage`].
///
/// # Errors
/// The record is malformed, has no valid radial lookup, or uses another law.
pub fn radial_lookup(record: &RecordValue) -> Result<BeamPattern, VoltagePatternError> {
    let name = name(record);
    if matches!(name, Some("GAUSS" | "AIRY")) {
        return Ok(radial_pattern(record)?.pattern());
    }
    let (radius, ghz) = reference_radius(record)?;
    let Some(Value::Scalar(ScalarValue::Bool(voltage))) = record.get("isthisvp") else {
        return Err(VoltagePatternError::read("missing boolean isthisvp"));
    };
    let voltage = *voltage;
    let lookup = match name {
        Some("POLY") => BeamPattern::polynomial(radius, numbers(record, "coeff")?, false, voltage),
        Some("IPOLY") if record.get("fitfreqs").is_some() => {
            frequency_curve(record, radius, voltage)?
        }
        Some("IPOLY") => BeamPattern::polynomial(radius, numbers(record, "coeff")?, true, voltage),
        Some("COSPOLY") => BeamPattern::cosine_polynomial(
            radius,
            numbers(record, "coeff")?,
            &numbers(record, "scale")?
                .iter()
                .map(|scale| scale / ghz)
                .collect::<Vec<_>>(),
            voltage,
        ),
        Some("NUMERIC") => BeamPattern::numeric(
            radius,
            &numbers(record, "vect")?
                .iter()
                .map(|value| *value as f32)
                .collect::<Vec<_>>(),
            voltage,
        ),
        _ => {
            return Err(VoltagePatternError::read(
                "expected a saved radial beam law",
            ));
        }
    };
    lookup
        .ok_or_else(|| VoltagePatternError::read("invalid radial coefficients or voltage samples"))
}

fn name(record: &RecordValue) -> Option<&str> {
    match record.get("name") {
        Some(Value::Scalar(ScalarValue::String(name))) => Some(name),
        _ => None,
    }
}

fn numbers<'a>(record: &'a RecordValue, name: &str) -> Result<&'a [f64], VoltagePatternError> {
    if let Some(Value::Array(ArrayValue::Float64(values))) = record.get(name)
        && values.ndim() == 1
        && let Some(values) = values.as_slice()
        && !values.is_empty()
        && values.iter().all(|value| value.is_finite())
    {
        return Ok(values);
    }
    Err(VoltagePatternError::read(format!(
        "invalid numeric vector {name}"
    )))
}

fn frequency_curve(
    record: &RecordValue,
    radius: f64,
    voltage: bool,
) -> Result<Option<BeamPattern>, VoltagePatternError> {
    let Some(Value::Array(ArrayValue::Float64(coefficients))) = record.get("coeff") else {
        return Err(VoltagePatternError::read("missing coefficient matrix"));
    };
    let frequencies = numbers(record, "fitfreqs")?;
    if coefficients.ndim() != 2 || coefficients.shape()[1] != frequencies.len() {
        return Err(VoltagePatternError::read(
            "coefficient columns and fit frequencies do not match",
        ));
    }
    let mut columns = Vec::with_capacity(coefficients.len());
    for column in coefficients.axis_iter(ndarray::Axis(1)) {
        columns.extend(column.iter().copied());
    }
    Ok(BeamPattern::frequency_inverse_polynomial(
        radius,
        columns,
        frequencies.to_vec(),
        voltage,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::RecordField;
    use ndarray::ArrayD;

    fn qty(value: f64, unit: &str) -> Value {
        Value::Record(RecordValue::new(vec![
            RecordField::new("value", ScalarValue::Float64(value).into()),
            RecordField::new("unit", ScalarValue::String(unit.into()).into()),
        ]))
    }

    fn f64_vec(vals: &[f64]) -> Value {
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).unwrap(),
        ))
    }

    fn base_curve(name: &str, maxrad_arcmin: f64, reffreq_ghz: f64, isthisvp: bool) -> RecordValue {
        RecordValue::new(vec![
            RecordField::new("name", ScalarValue::String(name.into()).into()),
            RecordField::new("maxrad", qty(maxrad_arcmin, "arcmin")),
            RecordField::new("reffreq", qty(reffreq_ghz, "GHz")),
            RecordField::new("isthisvp", ScalarValue::Bool(isthisvp).into()),
        ])
    }

    #[test]
    fn radial_lookup_compiles_poly_ipoly_cospoly_numeric_and_wideband_ipoly() {
        let mut poly = base_curve("POLY", 10.0, 2.0, true);
        poly.upsert("coeff", f64_vec(&[1.0, -1e-3]));
        let pat = radial_lookup(&poly).unwrap();
        assert_eq!(pat.maximum_radius_arcmin_ghz(), 20.0);
        assert!((pat.at_frequency(1e9).voltage(0.0) - 1.0).abs() < 1e-6);

        let mut ipoly = base_curve("IPOLY", 10.0, 1.0, true);
        ipoly.upsert("coeff", f64_vec(&[1.0, 1e-2]));
        let ipat = radial_lookup(&ipoly).unwrap();
        assert!((ipat.at_frequency(1e9).voltage(10.0) - 0.5).abs() < 1e-3);

        // COSPOLY divides scale by reffreq in GHz (PBMath1DCosPoly::PBMath1DCosPoly).
        let mut cospoly = base_curve("COSPOLY", 30.0, 2.0, true);
        cospoly.upsert("coeff", f64_vec(&[1.0]));
        cospoly.upsert("scale", f64_vec(&[0.04]));
        let (peak, retained) = radial_curve_storage(&cospoly);
        assert_eq!(peak, retained + 8);
        let cpat = radial_lookup(&cospoly).unwrap();
        let expected = (0.02_f64 * 10.0).cos() as f32;
        assert!((cpat.at_frequency(1e9).voltage(10.0) - expected).abs() < 1e-3);

        // NUMERIC rejects values that overflow f32.
        let mut num_bad = base_curve("NUMERIC", 10.0, 1.0, true);
        num_bad.upsert("vect", f64_vec(&[1.0, 1e100]));
        assert!(radial_lookup(&num_bad).is_err());

        let mut num_ok = base_curve("NUMERIC", 10.0, 1.0, false);
        num_ok.upsert("vect", f64_vec(&[1.0, 0.8, 0.5, 0.1]));
        let (n_peak, n_retained) = radial_curve_storage(&num_ok);
        assert_eq!(n_peak, n_retained + 4 * 12);
        assert!(radial_lookup(&num_ok).unwrap().at_frequency(1e9).power(0.0) > 0.99);

        // Wideband 2D IPOLY extracts columns per fit frequency.
        let mut wide = base_curve("IPOLY", 20.0, 1.0, true);
        wide.upsert(
            "coeff",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![2, 2], vec![1.0, 1.0, 0.01, 0.02]).unwrap(),
            )),
        );
        wide.upsert("fitfreqs", f64_vec(&[100e9, 200e9]));
        let (w_peak, w_ret) = radial_curve_storage(&wide);
        assert_eq!(w_peak, w_ret);
        assert_eq!(w_ret, 256 + (4 + 2) * 8);
        let wpat = radial_lookup(&wide).unwrap();
        assert!((wpat.at_frequency(100e9).voltage(10.0) - 0.5).abs() < 1e-3);
        assert!((wpat.at_frequency(200e9).voltage(10.0) - (1.0 / 3.0)).abs() < 1e-3);

        // Mismatched matrix column count fails cleanly.
        wide.upsert("fitfreqs", f64_vec(&[100e9]));
        assert!(radial_lookup(&wide).is_err());
    }
}
