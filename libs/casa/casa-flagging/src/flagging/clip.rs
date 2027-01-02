// SPDX-License-Identifier: LGPL-3.0-or-later
//! Numerical clip tests for stored correlations and derived Stokes products.

use casa_core::{ArrayValue, Complex32, Complex64};
use ndarray::{ArrayD, Ix2};

use super::correlation::{ClipMetric, ClipProjection, StokesCombination};
use super::{FlaggingError, is_casa_clip, is_casa_clip_complex32, is_casa_clip_complex64};

#[derive(Debug, Clone, Copy)]
pub(super) struct ClipOptions<'a> {
    pub(super) zeros: bool,
    pub(super) signed_zeros: bool,
    pub(super) bounds: Option<[f64; 2]>,
    pub(super) outside: bool,
    pub(super) projections: Option<&'a [ClipProjection]>,
    pub(super) metric: Option<ClipMetric>,
}

impl ClipMetric {
    pub(super) fn apply32(self, value: Complex32) -> f32 {
        match self {
            Self::Amplitude => value.norm(),
            Self::Real => value.re,
            Self::Imaginary => value.im,
            Self::Phase => value.arg(),
            Self::SquaredMagnitude => value.norm_sqr(),
        }
    }

    pub(super) fn apply64(self, value: Complex64) -> f64 {
        match self {
            Self::Amplitude => value.norm(),
            Self::Real => value.re,
            Self::Imaginary => value.im,
            Self::Phase => value.arg(),
            Self::SquaredMagnitude => value.norm_sqr(),
        }
    }
}

impl StokesCombination {
    fn apply32(self, left: Complex32, right: Complex32) -> Complex32 {
        match self {
            Self::Sum => (left + right) / 2.0,
            Self::Difference => (left - right) / 2.0,
            // Scale first to avoid overflowing the division's numerator.
            // Complex division preserves signed zero at the phase boundary.
            Self::ImaginaryDifference => ((left - right) / 2.0) / Complex32::i(),
        }
    }

    pub(super) fn apply64(self, left: Complex64, right: Complex64) -> Complex64 {
        match self {
            Self::Sum => (left + right) / 2.0,
            Self::Difference => (left - right) / 2.0,
            Self::ImaginaryDifference => ((left - right) / 2.0) / Complex64::i(),
        }
    }
}

impl ClipOptions<'_> {
    #[inline]
    fn matches_range(&self, value: f64) -> bool {
        self.bounds.is_some_and(|[lower, upper]| {
            if self.outside {
                value < lower || value > upper
            } else {
                value >= lower && value <= upper
            }
        })
    }

    #[inline]
    fn matches_scalar(&self, value: f64) -> bool {
        is_casa_clip(
            if self.signed_zeros {
                value
            } else {
                value.abs()
            },
            self.zeros,
        ) || self.matches_range(value)
    }

    #[inline]
    pub(super) fn matches_complex32(&self, value: Complex32) -> bool {
        if let Some(metric) = self.metric {
            self.matches_scalar(f64::from(metric.apply32(value)))
        } else {
            is_casa_clip_complex32(value, self.zeros) || self.matches_range(f64::from(value.norm()))
        }
    }

    #[inline]
    fn matches_complex64(&self, value: Complex64) -> bool {
        if let Some(metric) = self.metric {
            self.matches_scalar(metric.apply64(value))
        } else {
            is_casa_clip_complex64(value, self.zeros) || self.matches_range(value.norm())
        }
    }
}

pub(super) fn apply_clip_array(
    data: &ArrayValue,
    flags: &ArrayD<bool>,
    channels: Option<&[usize]>,
    options: ClipOptions<'_>,
    path: &str,
    row: usize,
    changed: &mut Vec<(usize, usize)>,
) -> Result<(), FlaggingError> {
    apply_clip_array_with_mode(data, flags, channels, options, true, path, row, changed)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_clip_array_with_mode(
    data: &ArrayValue,
    flags: &ArrayD<bool>,
    channels: Option<&[usize]>,
    options: ClipOptions<'_>,
    skip_flagged: bool,
    path: &str,
    row: usize,
    changed: &mut Vec<(usize, usize)>,
) -> Result<(), FlaggingError> {
    let flags = flags
        .view()
        .into_dimensionality::<Ix2>()
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: format!("FLAG row {row} must be rank-2: {source}"),
        })?;
    let flag_view = skip_flagged.then_some(flags);
    let projections = options.projections;
    match data {
        ArrayValue::Complex32(values) => clip_cells(
            values,
            flags.dim(),
            flag_view,
            channels,
            projections,
            changed,
            |value| options.matches_complex32(value),
            StokesCombination::apply32,
        ),
        ArrayValue::Complex64(values) => clip_cells(
            values,
            flags.dim(),
            flag_view,
            channels,
            projections,
            changed,
            |value| options.matches_complex64(value),
            StokesCombination::apply64,
        ),
        ArrayValue::Float32(values) => clip_cells(
            values,
            flags.dim(),
            flag_view,
            channels,
            projections,
            changed,
            |value| options.matches_scalar(f64::from(value)),
            |combination, left, right| combination.apply32(left.into(), right.into()).re,
        ),
        ArrayValue::Float64(values) => clip_cells(
            values,
            flags.dim(),
            flag_view,
            channels,
            projections,
            changed,
            |value| options.matches_scalar(value),
            |combination, left, right| combination.apply64(left.into(), right.into()).re,
        ),
        other => {
            return Err(FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!("DATA row {row} must be a numeric array, found {other:?}"),
            });
        }
    }
    .map_err(|reason| FlaggingError::MutateFlags {
        path: path.to_string(),
        reason: format!("DATA row {row} {reason}"),
    })
}

/// Each matching stored plane affected by a matching product. When `flags` is
/// `Some`, cells that are already flagged are skipped; when `None` (unflagging),
/// all selected cells are evaluated.
#[allow(clippy::too_many_arguments)]
fn clip_cells<T: Copy>(
    values: &ArrayD<T>,
    expected_dim: (usize, usize),
    flags: Option<ndarray::ArrayView2<'_, bool>>,
    channels: Option<&[usize]>,
    projections: Option<&[ClipProjection]>,
    changed: &mut Vec<(usize, usize)>,
    clip: impl Fn(T) -> bool,
    combine: impl Fn(StokesCombination, T, T) -> T,
) -> Result<(), String> {
    let values = values
        .view()
        .into_dimensionality::<Ix2>()
        .map_err(|source| format!("must be rank-2: {source}"))?;
    if values.dim() != expected_dim {
        return Err(format!(
            "and FLAG shapes differ: {:?} vs {:?}",
            values.dim(),
            expected_dim
        ));
    }
    if let Some(chans) = channels
        && let Some(&bad) = chans.iter().find(|&&chan| chan >= values.ncols())
    {
        return Err(format!(
            "selected channel {bad} out of bounds for {} channels",
            values.ncols()
        ));
    }
    let is_flagged = |plane: usize, chan: usize| flags.is_some_and(|matrix| matrix[(plane, chan)]);
    let mut visit = |projection| match projection {
        ClipProjection::Stored(plane) if plane < values.nrows() => {
            for_selected_channel(channels, values.ncols(), |chan| {
                if !is_flagged(plane, chan) && clip(values[(plane, chan)]) {
                    changed.push((plane, chan));
                }
            });
        }
        ClipProjection::Stokes(left, right, combination)
            if left < values.nrows() && right < values.nrows() =>
        {
            for_selected_channel(channels, values.ncols(), |chan| {
                let left_flagged = is_flagged(left, chan);
                let right_flagged = is_flagged(right, chan);
                if (!left_flagged || !right_flagged)
                    && clip(combine(
                        combination,
                        values[(left, chan)],
                        values[(right, chan)],
                    ))
                {
                    if !left_flagged {
                        changed.push((left, chan));
                    }
                    if !right_flagged {
                        changed.push((right, chan));
                    }
                }
            });
        }
        _ => {}
    };
    match projections {
        Some(projections) => projections.iter().copied().for_each(visit),
        None => {
            for plane in 0..values.nrows() {
                visit(ClipProjection::Stored(plane));
            }
        }
    }
    Ok(())
}

fn for_selected_channel(channels: Option<&[usize]>, count: usize, visit: impl FnMut(usize)) {
    match channels {
        Some(channels) => channels.iter().copied().for_each(visit),
        None => (0..count).for_each(visit),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ndarray::array;

    #[test]
    fn clip_skips_products_requiring_a_missing_plane() {
        let values = array![[0.0_f32, 0.0], [0.0, 0.0]].into_dyn();
        let flags = array![[false, false], [false, false]];
        let projections = [
            ClipProjection::Stored(2),
            ClipProjection::Stokes(0, 2, StokesCombination::Sum),
            ClipProjection::Stored(0),
        ];
        let mut changed = Vec::new();
        clip_cells(
            &values,
            flags.dim(),
            Some(flags.view()),
            None,
            Some(&projections),
            &mut changed,
            |value| value == 0.0,
            |combination, left, right| combination.apply32(left.into(), right.into()).re,
        )
        .unwrap();
        assert_eq!(changed, [(0, 0), (0, 1)]);
    }

    #[test]
    fn apply_clip_array_rejects_mismatched_shape_oob_channel_and_non_numeric() {
        let flags = array![[false, false], [false, false]].into_dyn();
        let opts = ClipOptions {
            zeros: true,
            signed_zeros: false,
            bounds: Some([0.5, 1.5]),
            outside: true,
            projections: None,
            metric: Some(ClipMetric::Amplitude),
        };
        let mut changed = Vec::new();

        let mismatched = ArrayValue::Float32(array![[1.0_f32, 2.0, 3.0]].into_dyn());
        assert!(
            apply_clip_array(&mismatched, &flags, None, opts, "test", 0, &mut changed).is_err()
        );

        let valid = ArrayValue::Float32(array![[1.0_f32, 2.0], [1.0, 2.0]].into_dyn());
        assert!(
            apply_clip_array(&valid, &flags, Some(&[0, 5]), opts, "test", 0, &mut changed).is_err()
        );

        let non_numeric = ArrayValue::Int32(array![[1_i32, 2], [3, 4]].into_dyn());
        assert!(
            apply_clip_array(&non_numeric, &flags, None, opts, "test", 0, &mut changed).is_err()
        );
    }

    #[test]
    fn apply_clip_array_with_mode_unflag_evaluates_already_flagged_cells() {
        let data = ArrayValue::Complex32(
            array![
                [Complex32::new(1.0, 0.0), Complex32::new(f32::NAN, 0.0)],
                [Complex32::new(5.0, 0.0), Complex32::new(0.0, 0.0)]
            ]
            .into_dyn(),
        );
        let flags = array![[true, true], [true, true]].into_dyn();
        let opts = ClipOptions {
            zeros: false,
            signed_zeros: false,
            bounds: Some([0.5, 2.0]),
            outside: false,
            projections: None,
            metric: Some(ClipMetric::Amplitude),
        };
        let mut flagged_mode = Vec::new();
        apply_clip_array_with_mode(
            &data,
            &flags,
            None,
            opts,
            true,
            "test",
            0,
            &mut flagged_mode,
        )
        .unwrap();
        assert!(flagged_mode.is_empty());

        let mut unflag_mode = Vec::new();
        apply_clip_array_with_mode(
            &data,
            &flags,
            None,
            opts,
            false,
            "test",
            0,
            &mut unflag_mode,
        )
        .unwrap();
        assert_eq!(unflag_mode, [(0, 0), (0, 1)]);
    }
}
