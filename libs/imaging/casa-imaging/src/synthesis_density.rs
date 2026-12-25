// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared CASA `.gridwt` metadata for the modular imager and normalizer.
//!
//! Supports single-map 4D continuum and cube grids (`[nx, ny, 1, nchan]`),
//! multi-map 5D grids (`[nx, ny, 1, nchan, nmaps]`), normalized Briggs
//! (`d2 == 1`), absolute Briggs (`d2 != 1`, `rmode="abs"`), uniform
//! (`d2 == 0`), multi-field `key*`/`val*` maps (`mergeWeightDensityInfo`),
//! and Gaussian UV taper metadata (`dofilter`, `rbmaj`, `rbmin`, `cospa`,
//! `sinpa`).

use crate::synthesis_store::invalid;
use casa_core::{ArrayD, ArrayValue as A, RecordValue, ScalarValue as S, Value as V};
use casa_images::{ImageError, PagedImage};

/// Single-field untapered density metadata for `synthesisimager`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Density {
    pub(crate) field: i32,
    pub(crate) f2: f32,
    pub(crate) d2: f32,
}

/// Gaussian UV taper parameters stored by `VisImagingWeight::toImageInterface`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TaperFilter {
    pub(crate) rbmaj: f64,
    pub(crate) rbmin: f64,
    pub(crate) cospa: f64,
    pub(crate) sinpa: f64,
}

/// Generalized CASA `.gridwt` metadata covering single/multi-map, Briggs,
/// absolute Briggs, uniform, per-channel, and UV-tapered weight density grids.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DensityInfo {
    /// Numerator factors `f2` (length 1, `nmaps`, `nchan`, or `nchan * nmaps`).
    pub(crate) f2: Vec<f32>,
    /// Denominator offsets `d2` (same length as `f2`).
    pub(crate) d2: Vec<f32>,
    /// Field-key to density-map index pairs `(key{k}, val{k})` in table order.
    pub(crate) fields: Vec<(String, i32)>,
    /// Optional `numfield` count recorded by `VisImagingWeight`.
    pub(crate) numfield: Option<i32>,
    /// Optional Gaussian UV taper metadata (`dofilter = true`).
    pub(crate) filter: Option<TaperFilter>,
}

/// How coefficient slots in `f2` / `d2` map onto `(chan, map)` planes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoefficientLayout {
    /// One global coefficient pair across all channels (CASA 4D `else` branch).
    Single,
    /// One coefficient pair per 5th-axis density map (`nmaps > 1`).
    PerMap,
    /// One coefficient pair per spectral channel (`4D` cube with `nchan > 1`).
    PerChannel,
    /// One coefficient pair per `(map, chan)` plane (`5D` cube).
    PerChannelAndMap,
}

impl CoefficientLayout {
    pub(crate) fn for_counts(
        coeff_len: usize,
        nchan: usize,
        nmaps: usize,
    ) -> Result<Self, ImageError> {
        if coeff_len == 0 {
            return Err(invalid("Empty density coefficient vector"));
        }
        if nmaps == 1 && nchan == 1 && coeff_len == 1 {
            Ok(Self::Single)
        } else if nmaps > 1 && nchan == 1 && coeff_len == nmaps {
            Ok(Self::PerMap)
        } else if nmaps == 1 && nchan > 1 && coeff_len == 1 {
            Ok(Self::Single)
        } else if nmaps == 1 && nchan > 1 && coeff_len == nchan {
            Ok(Self::PerChannel)
        } else if nmaps > 1 && nchan > 1 && coeff_len == nmaps {
            Ok(Self::PerMap)
        } else if nmaps > 1 && nchan > 1 && coeff_len == nchan.saturating_mul(nmaps) {
            Ok(Self::PerChannelAndMap)
        } else {
            Err(invalid(format!(
                "Density coefficient length {coeff_len} does not match grid depth ({nchan} channels, {nmaps} maps)"
            )))
        }
    }

    pub(crate) fn slot(self, chan: usize, map: usize, nchan: usize) -> usize {
        match self {
            Self::Single => 0,
            Self::PerMap => map,
            Self::PerChannel => chan,
            Self::PerChannelAndMap => map * nchan + chan,
        }
    }
}

const DENSITY_META_KEYS: [&str; 12] = [
    "d2",
    "f2",
    "multimapsize",
    "numfield",
    "val0",
    "key0",
    "dofilter",
    "rbmaj",
    "rbmin",
    "cospa",
    "sinpa",
    "bwtaper",
];

fn read_nonneg_int(info: &RecordValue, key: &str) -> Result<Option<i32>, ImageError> {
    match info.get(key) {
        None => Ok(None),
        Some(V::Scalar(S::Int32(v))) if *v >= 0 => Ok(Some(*v)),
        Some(V::Scalar(S::UInt32(v))) => i32::try_from(*v)
            .map(Some)
            .map_err(|_| invalid(format!("Density integer {key} overflows i32"))),
        Some(V::Scalar(S::Int64(v))) => i32::try_from(*v)
            .ok()
            .filter(|v| *v >= 0)
            .map(Some)
            .ok_or_else(|| invalid(format!("Invalid density integer {key}"))),
        _ => Err(invalid(format!("Invalid density integer {key}"))),
    }
}

fn read_f64(info: &RecordValue, key: &str) -> Result<f64, ImageError> {
    let val = match info.get(key) {
        Some(V::Scalar(S::Float64(v))) => *v,
        Some(V::Scalar(S::Float32(v))) => f64::from(*v),
        _ => return Err(invalid(format!("Missing or invalid taper field {key}"))),
    };
    if !val.is_finite() {
        return Err(invalid(format!("Nonfinite taper field {key}")));
    }
    Ok(val)
}

fn read_coeff_vec(info: &RecordValue, key: &str) -> Result<Vec<f32>, ImageError> {
    match info.get(key) {
        Some(V::Array(A::Float32(a))) if a.ndim() == 1 && !a.is_empty() => {
            Ok(a.iter().copied().collect())
        }
        _ => Err(invalid(format!("Missing density coefficient {key}"))),
    }
}

fn parse_filter(info: &RecordValue) -> Result<Option<TaperFilter>, ImageError> {
    let has_taper_fields = ["rbmaj", "rbmin", "cospa", "sinpa"]
        .iter()
        .any(|k| info.get(k).is_some());
    match info.get("dofilter") {
        None => {
            if has_taper_fields {
                return Err(invalid("Taper coefficients present without dofilter"));
            }
            Ok(None)
        }
        Some(V::Scalar(S::Bool(false))) => {
            if has_taper_fields {
                let rbmaj = read_f64(info, "rbmaj")?;
                let rbmin = read_f64(info, "rbmin")?;
                let _ = (read_f64(info, "cospa")?, read_f64(info, "sinpa")?);
                if rbmaj < 0. || rbmin < 0. {
                    return Err(invalid("Negative taper filter width"));
                }
            }
            Ok(None)
        }
        Some(V::Scalar(S::Bool(true))) => {
            let rbmaj = read_f64(info, "rbmaj")?;
            let rbmin = read_f64(info, "rbmin")?;
            let cospa = read_f64(info, "cospa")?;
            let sinpa = read_f64(info, "sinpa")?;
            if rbmaj < 0. || rbmin < 0. {
                return Err(invalid("Negative taper filter width"));
            }
            Ok(Some(TaperFilter {
                rbmaj,
                rbmin,
                cospa,
                sinpa,
            }))
        }
        Some(_) => Err(invalid("Invalid dofilter flag in density metadata")),
    }
}

impl DensityInfo {
    /// Read and validate CASA `.gridwt` metadata for an image with `nchan`
    /// spectral planes and `nmaps` 5th-axis density maps.
    pub(crate) fn read(
        image: &PagedImage<f32>,
        nchan: usize,
        nmaps: usize,
    ) -> Result<Option<Self>, ImageError> {
        if image.default_mask_name().is_some() {
            return Err(invalid("Expected an unmasked density image"));
        }
        Self::parse(&image.misc_info(), nchan, nmaps)
    }

    pub(crate) fn parse(
        info: &RecordValue,
        nchan: usize,
        nmaps: usize,
    ) -> Result<Option<Self>, ImageError> {
        if DENSITY_META_KEYS.iter().all(|key| info.get(key).is_none()) {
            return Ok(None);
        }
        let f2 = read_coeff_vec(info, "f2")?;
        let d2 = read_coeff_vec(info, "d2")?;
        if f2.len() != d2.len() {
            return Err(invalid("Density f2 and d2 length mismatch"));
        }
        let _ = CoefficientLayout::for_counts(d2.len(), nchan, nmaps)?;
        for (&f, &d) in f2.iter().zip(&d2) {
            if !f.is_finite() || !d.is_finite() || f < 0. || d < 0. || (f == 0. && d == 0.) {
                return Err(invalid("Invalid density coefficients"));
            }
        }
        let mapsize = read_nonneg_int(info, "multimapsize")?
            .ok_or_else(|| invalid("Missing multimapsize in density metadata"))?
            as usize;
        let numfield = read_nonneg_int(info, "numfield")?;
        let mut fields = Vec::with_capacity(mapsize);
        for idx in 0..mapsize {
            let key_name = format!("key{idx}");
            let val_name = format!("val{idx}");
            let Some(V::Scalar(S::String(key))) = info.get(&key_name) else {
                return Err(invalid(format!(
                    "Missing or invalid density map key {key_name}"
                )));
            };
            if key.is_empty() {
                return Err(invalid(format!("Empty density map key {key_name}")));
            }
            let val = read_nonneg_int(info, &val_name)?
                .ok_or_else(|| invalid(format!("Missing density map value {val_name}")))?;
            if (val as usize) >= nmaps {
                return Err(invalid(format!(
                    "Density map index {val} out of range for {nmaps} maps"
                )));
            }
            if let Some((_, existing)) = fields.iter().find(|(k, _)| k == key)
                && *existing != val
            {
                return Err(invalid(format!(
                    "Conflicting density map assignment for key {key}"
                )));
            }
            fields.push((key.clone(), val));
        }
        let filter = parse_filter(info)?;
        Ok(Some(Self {
            f2,
            d2,
            fields,
            numfield,
            filter,
        }))
    }
}

impl Density {
    /// Strict single-field untapered reader used by `synthesisimager`.
    pub(crate) fn read(image: &PagedImage<f32>) -> Result<Option<Self>, ImageError> {
        if image.default_mask_name().is_some() {
            return Err(invalid("Expected an unmasked density (#2751, #2756)"));
        }
        Self::parse(&image.misc_info())
    }

    fn parse(info: &RecordValue) -> Result<Option<Self>, ImageError> {
        let Some(parsed) = DensityInfo::parse(info, 1, 1)? else {
            return Ok(None);
        };
        let error = || invalid("Expected one matching global field and no taper (#2751, #2756)");
        if parsed.numfield != Some(1)
            || parsed.fields.len() != 1
            || parsed.fields[0].1 != 0
            || parsed.filter.is_some()
            || info.get("dofilter").is_some()
            || parsed.f2.len() != 1
        {
            return Err(error());
        }
        let key = &parsed.fields[0].0;
        let field = key
            .strip_prefix("0_")
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|id| *id >= 0 && key == &format!("0_{id}"))
            .ok_or_else(error)?;
        Ok(Some(Self {
            field,
            f2: parsed.f2[0],
            d2: parsed.d2[0],
        }))
    }

    pub(crate) fn record(self) -> RecordValue {
        let mut info = RecordValue::default();
        for (name, value) in [("f2", self.f2), ("d2", self.d2)] {
            info.upsert(name, vector(&[value]));
        }
        info.upsert("key0", S::String(format!("0_{}", self.field)).into());
        info.upsert("multimapsize", S::UInt32(1).into());
        info.upsert("numfield", S::Int32(1).into());
        info.upsert("val0", S::Int32(0).into());
        info
    }
}

fn vector(values: &[f32]) -> V {
    A::Float32(ArrayD::from_shape_vec(vec![values.len()], values.to_vec()).expect("1D f32 vector"))
        .into()
}

pub(crate) fn check_pixels(pixels: &ArrayD<f32>) -> Result<(), ImageError> {
    if pixels.iter().any(|v| !v.is_finite() || *v < 0.) {
        return Err(invalid("Invalid density values"));
    }
    Ok(())
}

fn squared_norm(plane: &ArrayD<f32>) -> f64 {
    plane.iter().map(|&x| f64::from(x).powi(2)).sum()
}

/// CASA's `SynthesisNormalizer::gatherWeightDensity` accumulator across
/// single or multiple density maps and optional per-channel slots.
///
/// For any slot with `d2[slot] == 1.0` (normalized Briggs), each partition
/// contributes `f2_part[slot] * ||grid_part[slot]||_2^2`, and the combined
/// coefficient divides by `||sum_grid[slot]||_2^2` (including cross terms
/// between overlapping cells). Slots with `d2[slot] != 1.0` (uniform `d2=0`
/// or `briggsabs` `d2=2*noise^2`) retain their checked constant `f2[slot]`.
///
/// Retained state is `O(slots + keys)` scalars, never whole density planes.
pub(crate) struct DensitySum {
    full: Option<DensityInfo>,
    layout: CoefficientLayout,
    numerators: Vec<f64>,
    denominators: Vec<f64>,
    merged_fields: Vec<(String, i32)>,
}

impl DensitySum {
    pub(crate) fn new(
        full: Option<DensityInfo>,
        nchan: usize,
        nmaps: usize,
    ) -> Result<Self, ImageError> {
        let (layout, slots, merged_fields) = match &full {
            Some(meta) => (
                CoefficientLayout::for_counts(meta.d2.len(), nchan, nmaps)?,
                meta.d2.len(),
                meta.fields.clone(),
            ),
            None => (CoefficientLayout::Single, 0, Vec::new()),
        };
        Ok(Self {
            full,
            layout,
            numerators: vec![0.0; slots],
            denominators: vec![0.0; slots],
            merged_fields,
        })
    }

    pub(crate) fn slot(&self, chan: usize, map: usize, nchan: usize) -> usize {
        self.layout.slot(chan, map, nchan)
    }

    /// Check partition metadata compatibility without mutating accumulated state.
    pub(crate) fn check(&self, part: Option<&DensityInfo>) -> Result<(), ImageError> {
        match (&self.full, part) {
            (None, None) => Ok(()),
            (Some(a), Some(b)) => {
                if a.d2 != b.d2 || a.filter != b.filter {
                    return Err(invalid("Incompatible density partitions"));
                }
                for ((&d, &fa), &fb) in a.d2.iter().zip(&a.f2).zip(&b.f2) {
                    if d != 1.0 && fa != fb {
                        return Err(invalid("Incompatible density partitions"));
                    }
                }
                for (key, val) in &b.fields {
                    if let Some((_, existing)) = self.merged_fields.iter().find(|(k, _)| k == key)
                        && existing != val
                    {
                        return Err(invalid(format!(
                            "Conflicting density map assignment for key {key}"
                        )));
                    }
                }
                Ok(())
            }
            _ => Err(invalid("Incompatible density partitions")),
        }
    }

    /// Validate and merge partition field-map keys (`mergeWeightDensityInfo`).
    pub(crate) fn merge_part_meta(&mut self, part: Option<&DensityInfo>) -> Result<(), ImageError> {
        self.check(part)?;
        if let Some(p) = part {
            for (key, val) in &p.fields {
                if !self.merged_fields.iter().any(|(k, _)| k == key) {
                    self.merged_fields.push((key.clone(), *val));
                }
            }
        }
        Ok(())
    }

    /// Add one partition's plane contribution to its coefficient slot.
    pub(crate) fn add_plane(
        &mut self,
        part: Option<&DensityInfo>,
        slot: usize,
        data: &ArrayD<f32>,
    ) -> Result<(), ImageError> {
        check_pixels(data)?;
        if let Some(p) = part
            && p.d2[slot] == 1.0
        {
            self.numerators[slot] += f64::from(p.f2[slot]) * squared_norm(data);
        }
        Ok(())
    }

    /// Accumulate the summed plane's squared norm into its coefficient slot.
    pub(crate) fn add_sum_plane(&mut self, slot: usize, sum: &ArrayD<f32>) {
        if let Some(p) = &self.full
            && p.d2[slot] == 1.0
        {
            self.denominators[slot] += squared_norm(sum);
        }
    }

    /// Write merged field keys and recomputed `f2` coefficients into `info`,
    /// preserving `d2`, taper filter fields, and unrelated keys.
    pub(crate) fn finish(&self, info: &mut RecordValue) -> Result<(), ImageError> {
        let Some(full) = &self.full else {
            return Ok(());
        };
        for (idx, (key, val)) in self.merged_fields.iter().enumerate() {
            info.upsert(format!("key{idx}"), S::String(key.clone()).into());
            info.upsert(format!("val{idx}"), S::Int32(*val).into());
        }
        let mapsize = u32::try_from(self.merged_fields.len())
            .map_err(|_| invalid("Density field map size overflows u32"))?;
        info.upsert("multimapsize", S::UInt32(mapsize).into());

        if full.d2.contains(&1.0) {
            let mut f2_out = full.f2.clone();
            for (slot, &d) in full.d2.iter().enumerate() {
                if d == 1.0 {
                    let denom = self.denominators[slot];
                    let val = if denom > 0.0 {
                        (self.numerators[slot] / denom) as f32
                    } else {
                        0.0
                    };
                    if !val.is_finite() {
                        return Err(invalid("Invalid combined density coefficient"));
                    }
                    f2_out[slot] = val;
                }
            }
            info.upsert("f2", vector(&f2_out));
        }
        Ok(())
    }

    /// Measured heap capacity (bytes) retained by this density accumulator.
    /// Scales strictly with `O(slots + keys)` and never with spatial pixels.
    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        let info_bytes = self.full.as_ref().map_or(0, |info| {
            info.f2.capacity() * size_of::<f32>()
                + info.d2.capacity() * size_of::<f32>()
                + info.fields.capacity() * size_of::<(String, i32)>()
                + info.fields.iter().map(|(k, _)| k.capacity()).sum::<usize>()
        });
        let merged_bytes = self.merged_fields.capacity() * size_of::<(String, i32)>()
            + self
                .merged_fields
                .iter()
                .map(|(k, _)| k.capacity())
                .sum::<usize>();
        info_bytes
            + merged_bytes
            + (self.numerators.capacity() + self.denominators.capacity()) * size_of::<f64>()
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
            ("f2", vector(&[f32::NAN])),
            ("d2", vector(&[-1.])),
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
        let full_info = DensityInfo::parse(&BRIGGS.record(), 1, 1).unwrap();
        let mut sum = DensitySum::new(full_info.clone(), 1, 1).unwrap();
        let a = ArrayD::from_elem(vec![2], 3.);
        let b = ArrayD::from_elem(vec![2], 1.);
        let part_b = DensityInfo::parse(&Density { f2: 6., ..BRIGGS }.record(), 1, 1).unwrap();
        sum.merge_part_meta(full_info.as_ref()).unwrap();
        sum.add_plane(full_info.as_ref(), 0, &a).unwrap();
        sum.merge_part_meta(part_b.as_ref()).unwrap();
        sum.add_plane(part_b.as_ref(), 0, &b).unwrap();
        sum.add_sum_plane(0, &(a + b));
        let mut info = BRIGGS.record();
        info.upsert("tag", S::Int32(4).into());
        sum.finish(&mut info).unwrap();
        // (2 * 9 + 6 * 1) / 16
        assert_eq!(Density::parse(&info).unwrap().unwrap().f2, 1.5);
        assert_eq!(info.get("tag"), Some(&S::Int32(4).into()));
    }

    #[test]
    fn multimap_taper_and_briggsabs_metadata_round_trip_and_merge() {
        let mut rec0 = RecordValue::default();
        rec0.upsert("d2", vector(&[1.0, 1.0]));
        rec0.upsert("f2", vector(&[2.0, 5.0]));
        rec0.upsert("key0", S::String("0_0".into()).into());
        rec0.upsert("val0", S::Int32(0).into());
        rec0.upsert("multimapsize", S::UInt32(1).into());
        rec0.upsert("numfield", S::Int32(2).into());
        rec0.upsert("dofilter", S::Bool(true).into());
        rec0.upsert("rbmaj", S::Float64(1.25).into());
        rec0.upsert("rbmin", S::Float64(0.75).into());
        rec0.upsert("cospa", S::Float64(0.8).into());
        rec0.upsert("sinpa", S::Float64(0.6).into());

        let mut rec1 = rec0.clone();
        rec1.upsert("f2", vector(&[6.0, 9.0]));
        rec1.upsert("key0", S::String("0_1".into()).into());
        rec1.upsert("val0", S::Int32(1).into());

        let m0 = DensityInfo::parse(&rec0, 1, 2).unwrap().unwrap();
        let m1 = DensityInfo::parse(&rec1, 1, 2).unwrap().unwrap();
        assert_eq!(
            m0.filter,
            Some(TaperFilter {
                rbmaj: 1.25,
                rbmin: 0.75,
                cospa: 0.8,
                sinpa: 0.6,
            })
        );

        let mut sum = DensitySum::new(Some(m0.clone()), 1, 2).unwrap();
        sum.merge_part_meta(Some(&m0)).unwrap();
        sum.merge_part_meta(Some(&m1)).unwrap();

        let a0 = ArrayD::from_elem(vec![2], 3.0);
        let b0 = ArrayD::from_elem(vec![2], 1.0);
        let a1 = ArrayD::from_elem(vec![2], 2.0);
        let b1 = ArrayD::zeros(vec![2]);
        sum.add_plane(Some(&m0), 0, &a0).unwrap();
        sum.add_plane(Some(&m1), 0, &b0).unwrap();
        sum.add_sum_plane(0, &(a0 + b0));
        sum.add_plane(Some(&m0), 1, &a1).unwrap();
        sum.add_plane(Some(&m1), 1, &b1).unwrap();
        sum.add_sum_plane(1, &(a1 + b1));

        let mut out = rec0.clone();
        sum.finish(&mut out).unwrap();
        let combined = DensityInfo::parse(&out, 1, 2).unwrap().unwrap();
        assert_eq!(combined.f2, vec![1.5, 5.0]);
        assert_eq!(combined.d2, vec![1.0, 1.0]);
        assert_eq!(
            combined.fields,
            vec![("0_0".to_string(), 0), ("0_1".to_string(), 1)]
        );
        assert_eq!(combined.filter, m0.filter);

        // Mismatched taper is refused.
        let mut bad_taper = rec1.clone();
        bad_taper.upsert("rbmaj", S::Float64(2.0).into());
        let bad = DensityInfo::parse(&bad_taper, 1, 2).unwrap().unwrap();
        assert!(sum.check(Some(&bad)).is_err());

        // briggsabs (d2 != 1) preserves constant f2 and refuses mismatched f2.
        let mut abs_rec = RecordValue::default();
        abs_rec.upsert("d2", vector(&[0.5]));
        abs_rec.upsert("f2", vector(&[0.25]));
        abs_rec.upsert("key0", S::String("0_0".into()).into());
        abs_rec.upsert("val0", S::Int32(0).into());
        abs_rec.upsert("multimapsize", S::UInt32(1).into());
        let abs_m = DensityInfo::parse(&abs_rec, 1, 1).unwrap().unwrap();
        let mut abs_sum = DensitySum::new(Some(abs_m.clone()), 1, 1).unwrap();
        abs_sum.merge_part_meta(Some(&abs_m)).unwrap();
        abs_sum
            .add_plane(Some(&abs_m), 0, &ArrayD::from_elem(vec![2], 4.0))
            .unwrap();
        let mut abs_out = abs_rec.clone();
        abs_sum.finish(&mut abs_out).unwrap();
        assert_eq!(
            DensityInfo::parse(&abs_out, 1, 1).unwrap().unwrap().f2,
            vec![0.25]
        );
        let mut abs_mismatch = abs_rec.clone();
        abs_mismatch.upsert("f2", vector(&[0.5]));
        let abs_bad = DensityInfo::parse(&abs_mismatch, 1, 1).unwrap().unwrap();
        assert!(abs_sum.check(Some(&abs_bad)).is_err());
    }

    #[test]
    fn empty_density_is_finite_and_mismatched_parts_are_refused() {
        let full = DensityInfo::parse(&BRIGGS.record(), 1, 1).unwrap();
        let mut sum = DensitySum::new(full.clone(), 1, 1).unwrap();
        assert!(sum.check(None).is_err());
        for bad in [Density { field: 2, ..BRIGGS }, Density { d2: 0., ..BRIGGS }] {
            let b = DensityInfo::parse(&bad.record(), 1, 1).unwrap();
            if bad.d2 == 0. {
                assert!(sum.check(b.as_ref()).is_err());
            } else {
                // Disjoint field key mapping to same plane index 0 is allowed by CASA
                // (mergeWeightDensityInfo merges unseen keys), while conflicting index
                // for the same key is refused.
                assert!(sum.check(b.as_ref()).is_ok());
            }
        }
        // Conflicting val for the same key is refused.
        let mut conflict = RecordValue::default();
        conflict.upsert("d2", vector(&[1.0, 1.0]));
        conflict.upsert("f2", vector(&[2.0, 2.0]));
        conflict.upsert("key0", S::String("0_0".into()).into());
        conflict.upsert("val0", S::Int32(0).into());
        conflict.upsert("multimapsize", S::UInt32(1).into());
        let c0 = DensityInfo::parse(&conflict, 1, 2).unwrap();
        let mut conflict2 = conflict.clone();
        conflict2.upsert("val0", S::Int32(1).into());
        let c1 = DensityInfo::parse(&conflict2, 1, 2).unwrap();
        let csum = DensitySum::new(c0, 1, 2).unwrap();
        assert!(csum.check(c1.as_ref()).is_err());

        let zero = ArrayD::zeros(vec![4]);
        sum.add_plane(full.as_ref(), 0, &zero).unwrap();
        sum.add_sum_plane(0, &zero);
        let mut info = BRIGGS.record();
        sum.finish(&mut info).unwrap();
        assert_eq!(Density::parse(&info).unwrap().unwrap().f2, 0.);
        for value in [-1., f32::INFINITY, f32::NAN] {
            assert!(check_pixels(&ArrayD::from_elem(vec![1], value)).is_err());
        }
    }
}
