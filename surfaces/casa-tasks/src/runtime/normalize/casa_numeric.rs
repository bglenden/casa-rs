// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA parameter conventions for numeric values and CLEAN thresholds.

use casa_contracts::ParameterValue;

pub(super) fn boolean_as_integer(value: &ParameterValue) -> ParameterValue {
    match value {
        ParameterValue::Bool(value) => ParameterValue::Integer(i64::from(*value)),
        ParameterValue::Array(values) => {
            ParameterValue::Array(values.iter().map(boolean_as_integer).collect())
        }
        // NumPy bool is not a Python int; preserve its type for validation.
        other => other.clone(),
    }
}

/// The CLEAN stopping flux is per synthesized beam. Both 1mJy and
/// 1mJy/beam mean the same thing here. Other flux parameters retain
/// their dimensional checks, and dirty replies echo the original text.
pub(super) fn clean_threshold(value: &ParameterValue) -> ParameterValue {
    if let ParameterValue::String(text) = value
        && let Some(flux) = casa_core::quanta::casacore::flux_per_beam_numerator(text)
    {
        return ParameterValue::String(flux.into());
    }
    value.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_contracts::{NumpyScalarType, builtin_surface_catalog};

    #[test]
    fn clean_threshold_accepts_flux_and_flux_per_beam_only() {
        let catalog = builtin_surface_catalog().unwrap();
        let concept = catalog
            .catalog
            .concepts
            .iter()
            .find(|c| c.id.as_str() == "image.deconvolution.threshold")
            .unwrap();
        let normalize = |text: &str| {
            super::super::normalize_value(&ParameterValue::String(text.into()), concept)
        };
        for v in ["1mJy/beam", "1mJy", "0.001Jy/beam"] {
            assert_eq!(
                normalize(v).unwrap(),
                ParameterValue::String("0.001Jy".into())
            );
        }
        for v in ["1K", "1Jy/pixel", "1Jy/beam/beam", "1/beam"] {
            assert!(normalize(v).is_err(), "{v}");
        }
    }

    #[test]
    fn casa_numeric_bool_coercion_is_opt_in_and_keeps_numpy_bool_distinct() {
        let catalog = builtin_surface_catalog().unwrap();
        let mut concept = catalog
            .catalog
            .concepts
            .iter()
            .find(|c| c.id.as_str() == "scaling.fitorder" && c.semantic_revision.0 == 2)
            .unwrap()
            .clone();
        assert_eq!(
            super::super::normalize_value(&ParameterValue::Bool(true), &concept).unwrap(),
            ParameterValue::Integer(1)
        );
        let numpy = ParameterValue::NumpyScalar {
            dtype: NumpyScalarType::Bool,
            value: Box::new(ParameterValue::Bool(true)),
        };
        assert!(super::super::normalize_value(&numpy, &concept).is_err());
        concept.normalization = casa_contracts::NormalizationRule::Identity;
        assert!(super::super::normalize_value(&ParameterValue::Bool(true), &concept).is_err());
        assert_eq!(
            boolean_as_integer(&ParameterValue::Array(vec![ParameterValue::Bool(false)])),
            ParameterValue::Array(vec![ParameterValue::Integer(0)])
        );
    }
}
