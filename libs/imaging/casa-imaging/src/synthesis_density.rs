// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared single-field CASA gridwt metadata for the imager and normalizer.

use crate::synthesis_store::invalid;
use casa_core::{ArrayD, ArrayValue as A, RecordValue, ScalarValue as S, Value as V};
use casa_images::{ImageError, PagedImage};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Density {
    pub(crate) field: i32,
    pub(crate) f2: f32,
    pub(crate) d2: f32,
}

impl Density {
    pub(crate) fn read(image: &PagedImage<f32>) -> Result<Option<Self>, ImageError> {
        if image.default_mask_name().is_some() {
            return Err(invalid("Expected an unmasked density (#2751, #2756)"));
        }
        Self::parse(&image.misc_info())
    }

    fn parse(info: &RecordValue) -> Result<Option<Self>, ImageError> {
        // Older image stores may contain only the density pixels.
        if [
            "d2",
            "f2",
            "multimapsize",
            "numfield",
            "val0",
            "key0",
            "dofilter",
        ]
        .iter()
        .all(|key| info.get(key).is_none())
        {
            return Ok(None);
        }
        let error = || invalid("Expected one matching global field and no taper (#2751, #2756)");
        let one = |k| matches!(info.get(k), Some(V::Scalar(S::Int32(1) | S::UInt32(1))));
        if !one("numfield")
            || !one("multimapsize")
            || !matches!(
                info.get("val0"),
                Some(V::Scalar(S::Int32(0) | S::UInt32(0)))
            )
            || info.get("dofilter").is_some()
        {
            return Err(error());
        }
        let Some(V::Scalar(S::String(key))) = info.get("key0") else {
            return Err(error());
        };
        let field = key
            .strip_prefix("0_")
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|id| *id >= 0 && key == &format!("0_{id}"))
            .ok_or_else(error)?;
        let coefficient = |name| match info.get(name) {
            Some(V::Array(A::Float32(a))) if a.shape() == [1] => Ok(a[[0]]),
            _ => Err(invalid(format!("Missing density coefficient {name}"))),
        };
        let (f2, d2) = (coefficient("f2")?, coefficient("d2")?);
        if !f2.is_finite() || !d2.is_finite() || f2 < 0. || d2 < 0. || (d2 == 0. && f2 == 0.) {
            return Err(invalid("Invalid density coefficients"));
        }
        Ok(Some(Self { field, f2, d2 }))
    }

    pub(crate) fn record(self) -> RecordValue {
        let mut info = RecordValue::default();
        for (name, value) in [("f2", self.f2), ("d2", self.d2)] {
            info.upsert(name, vector(value));
        }
        info.upsert("key0", S::String(format!("0_{}", self.field)).into());
        info.upsert("multimapsize", S::UInt32(1).into());
        info.upsert("numfield", S::Int32(1).into());
        info.upsert("val0", S::Int32(0).into());
        info
    }
}

fn vector(value: f32) -> V {
    A::Float32(ArrayD::from_elem(vec![1], value)).into()
}

pub(crate) fn check_pixels(pixels: &ArrayD<f32>) -> Result<(), ImageError> {
    if pixels.iter().any(|v| !v.is_finite() || *v < 0.) {
        return Err(invalid("Invalid density values"));
    }
    Ok(())
}

/// CASA's SynthesisNormalizer::gatherWeightDensity uses d2=1 for normalized
/// Briggs. Each part contributes f2 times its squared norm. The denominator
/// is the squared norm of the sum, including products of overlapping cells.
pub(crate) struct DensitySum {
    full: Option<Density>,
    numerator: f64,
}

fn squared_norm(plane: &ArrayD<f32>) -> f64 {
    plane.iter().map(|&x| f64::from(x).powi(2)).sum()
}

impl DensitySum {
    pub(crate) fn new(full: Option<Density>) -> Self {
        Self {
            full,
            numerator: 0.,
        }
    }

    pub(crate) fn check(&self, part: Option<Density>) -> Result<(), ImageError> {
        match (self.full, part) {
            (None, None) => Ok(()),
            (Some(a), Some(b))
                if a.field == b.field && a.d2 == b.d2 && (a.d2 == 1. || a.f2 == b.f2) =>
            {
                Ok(())
            }
            _ => Err(invalid("Incompatible density partitions (#2756)")),
        }
    }

    pub(crate) fn add(
        &mut self,
        part: Option<Density>,
        data: &ArrayD<f32>,
    ) -> Result<(), ImageError> {
        self.check(part)?;
        check_pixels(data)?;
        if let Some(p) = part
            && p.d2 == 1.
        {
            self.numerator += f64::from(p.f2) * squared_norm(data);
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        sum: &ArrayD<f32>,
        info: &mut RecordValue,
    ) -> Result<(), ImageError> {
        if self.full.is_some_and(|p| p.d2 == 1.) {
            let denominator = squared_norm(sum);
            let f2 = if denominator > 0. {
                (self.numerator / denominator) as f32
            } else {
                0.
            };
            if !f2.is_finite() {
                return Err(invalid("Invalid combined density coefficient"));
            }
            info.upsert("f2", vector(f2));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BRIGGS: Density = Density {
        field: 7,
        f2: 2.,
        d2: 1.,
    };

    #[test]
    fn imaging_density_round_trip_requires_a_complete_single_map() {
        let mut info = BRIGGS.record();
        assert_eq!(Density::parse(&info).unwrap(), Some(BRIGGS));
        assert_eq!(Density::parse(&RecordValue::default()).unwrap(), None);
        for (name, value) in [
            ("key0", S::String("1_7".into()).into()),
            ("multimapsize", S::UInt32(2).into()),
            ("dofilter", S::Bool(true).into()),
            ("f2", vector(f32::NAN)),
            ("d2", vector(-1.)),
        ] {
            let mut bad = info.clone();
            bad.upsert(name, value);
            assert!(Density::parse(&bad).is_err(), "{name}");
        }
        info.remove("f2");
        assert!(Density::parse(&info).is_err());
    }

    #[test]
    fn density_sum_preserves_unrelated_info_and_includes_cross_terms() {
        let mut sum = DensitySum::new(Some(BRIGGS));
        let a = ArrayD::from_elem(vec![2], 3.);
        let b = ArrayD::from_elem(vec![2], 1.);
        sum.add(Some(BRIGGS), &a).unwrap();
        sum.add(Some(Density { f2: 6., ..BRIGGS }), &b).unwrap();
        let mut info = BRIGGS.record();
        info.upsert("tag", S::Int32(4).into());
        sum.finish(&(a + b), &mut info).unwrap();
        // (2 * 9 + 6 * 1) / 16
        assert_eq!(Density::parse(&info).unwrap().unwrap().f2, 1.5);
        assert_eq!(info.get("tag"), Some(&S::Int32(4).into()));
    }

    #[test]
    fn empty_density_is_finite_and_mismatched_parts_are_refused() {
        let mut sum = DensitySum::new(Some(BRIGGS));
        assert!(sum.check(None).is_err());
        for bad in [Density { field: 2, ..BRIGGS }, Density { d2: 0., ..BRIGGS }] {
            assert!(sum.check(Some(bad)).is_err());
        }
        let zero = ArrayD::zeros(vec![4]);
        sum.add(Some(BRIGGS), &zero).unwrap();
        let mut info = BRIGGS.record();
        sum.finish(&zero, &mut info).unwrap();
        assert_eq!(Density::parse(&info).unwrap().unwrap().f2, 0.);
        for value in [-1., f32::INFINITY, f32::NAN] {
            assert!(check_pixels(&ArrayD::from_elem(vec![1], value)).is_err());
        }
    }
}
