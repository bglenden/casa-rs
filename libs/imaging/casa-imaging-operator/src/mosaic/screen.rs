// SPDX-License-Identifier: LGPL-3.0-or-later
//! A mosaic set's screens and cells: each dish pair's beam products on the
//! screen and their transforms (`HetArrayConvFunc::findConvFunction`), the
//! weight plane's support (`supportAndNormalizeLatt`), and the crop,
//! normalisation and Lanczos resampling (`resample`, `interpLanczos`) that
//! make the cells.

use casa_numerics::{BeamPattern, FrequencyPattern};
use num_complex::{Complex32, Complex64};

use super::MOSAIC_OVERSAMPLING;
use crate::convolution::DenseCell;
use crate::dense::{OversampledPlane, dense_cell};
use crate::error::OperatorError;
use crate::fft::PlaneFft;

/// `HetArrayConvFunc::supportAndNormalizeLatt`: the support ends where the
/// weight plane falls below this fraction of its peak along both axes.
const SUPPORT_CUT_LEVEL: f32 = 2.5e-2;
/// `HetArrayConvFunc::interpLanczos`: the Lanczos window order.
pub(super) const LANCZOS_A: i64 = 3;
/// Maximum allowed full-sky primary-beam error (both exact Parseval L2 NRMS
/// and worst-case pointwise L1 tap spillover relative to the pointing-centre
/// DC gain) when trimming an imaging kernel's support below the weight plane's
/// support.
///
/// Kept at `1e-6` so trimmed imaging CFs preserve `<= 1e-6` PSF and dirty
/// parity against CASA and avoid CLEAN/self-calibration divergence on ALMA
/// mosaics (e.g., IRAS 16293 Band 9 `imsize=720`, Antennae South `imsize=750`).
const IMAGING_BEAM_NRMS_TOLERANCE: f64 = 1.0e-6;

/// The quarter-cropped imaging and weight lattices of one pair at one
/// frequency, `side × side`, x fastest, origin at `side/2`.
#[derive(Debug)]
pub(super) struct PairLattices {
    pub(super) imaging: Vec<Complex32>,
    pub(super) weight: Vec<Complex32>,
}

/// `findConvFunction`'s screens for one dish pair at `frequency_hz`:
/// `VP_k · VP_j` and `PB_k · PB_j` over the centred screen
/// (`PBMath1D::apply` with `iPower` 1 and 2), transformed and
/// quarter-cropped to `convSize/4`. With conjugate beams at
/// `conjugate_hz` (`findConvFunction` on a one-channel image with
/// `getConjConvFunc`) the weight screen is the imaging one times the
/// voltage patterns there, `VP_k(ν) VP_j(ν) VP_k(ν_c) VP_j(ν_c)`.
pub(super) fn screen_pair(
    fft: &mut PlaneFft<f64>,
    screen: &mut [Complex64],
    conv_size: usize,
    increment_deg: [f64; 2],
    dishes: [&(BeamPattern, f64); 2],
    frequency_hz: f64,
    conjugate_hz: Option<f64>,
) -> Result<PairLattices, OperatorError> {
    let centre = conv_size / 2;
    // `PBMath1D::apply`: squared pixel offsets in degrees² held as Float.
    let axis = |increment: f64| {
        (0..conv_size)
            .map(|index| (increment * (index as f64 - centre as f64)).powi(2) as f32)
            .collect::<Vec<_>>()
    };
    let rx2 = axis(increment_deg[0]);
    let ry2 = axis(increment_deg[1]);
    // `PBMath1DEVLA` takes the fit of each beam frequency
    // (`nearestVPArray`); an Airy table serves every frequency.
    let at = |hz: f64| dishes.map(|dish| PatternAt::new(dish, hz));
    let [first, second] = at(frequency_hz);
    let conjugate = conjugate_hz.map(at);
    let mut imaging = vec![Complex32::default(); conv_size * conv_size];
    let mut weight = vec![Complex32::default(); conv_size * conv_size];
    for (iy, ry2) in ry2.iter().enumerate() {
        for (ix, rx2) in rx2.iter().enumerate() {
            let r2 = rx2 + ry2;
            let vk = first.voltage(r2);
            let vj = second.voltage(r2);
            let index = iy * conv_size + ix;
            imaging[index] = Complex32::new(vk * vj, 0.0);
            weight[index] = Complex32::new(
                match &conjugate {
                    None => (vk * vk) * (vj * vj),
                    Some([ck, cj]) => ((vk * vj) * ck.voltage(r2)) * cj.voltage(r2),
                },
                0.0,
            );
        }
    }
    transform_pair(fft, screen, conv_size, &imaging, &weight)
}

/// Transform and quarter-crop the two scalar beam screens.
pub(super) fn transform_pair(
    fft: &mut PlaneFft<f64>,
    screen: &mut [Complex64],
    conv_size: usize,
    imaging: &[Complex32],
    weight: &[Complex32],
) -> Result<PairLattices, OperatorError> {
    let lattice = conv_size / 4;
    let quarter = lattice * 3 / 2;
    let mut transform = |values: &[Complex32]| -> Result<Vec<Complex32>, OperatorError> {
        for (target, value) in screen.iter_mut().zip(values) {
            *target = Complex64::new(f64::from(value.re), f64::from(value.im));
        }
        fft.transform(screen, false)?;
        let mut cropped = Vec::with_capacity(lattice * lattice);
        for y in 0..lattice {
            for x in 0..lattice {
                let value = screen[(quarter + y) * conv_size + quarter + x];
                cropped.push(Complex32::new(value.re as f32, value.im as f32));
            }
        }
        Ok(cropped)
    };
    Ok(PairLattices {
        imaging: transform(imaging)?,
        weight: transform(weight)?,
    })
}

/// A dish's voltage pattern at one frequency, as `PBMath1D::apply` looks it
/// up on a screen.
struct PatternAt<'p> {
    pattern: FrequencyPattern<'p>,
    /// `(r_max · GHz / (60 · ν/GHz))²`, in degrees².
    rmax2: f64,
    /// `60 · ν/GHz`: arcmin·GHz per degree.
    factor: f64,
}

impl<'p> PatternAt<'p> {
    fn new(
        (pattern, maximum_radius_arcmin_ghz): &'p (BeamPattern, f64),
        frequency_hz: f64,
    ) -> Self {
        let factor = 60.0 * frequency_hz / 1.0e9;
        Self {
            pattern: pattern.at_frequency(frequency_hz),
            rmax2: (maximum_radius_arcmin_ghz / factor).powi(2),
            factor,
        }
    }

    /// The voltage at the squared offset `r2`, in degrees² held as `Float`.
    fn voltage(&self, r2: f32) -> f32 {
        if f64::from(r2) > self.rmax2 {
            0.0
        } else {
            let radius = (f64::from(r2).sqrt() * self.factor) as f32;
            self.pattern.voltage(f64::from(radius))
        }
    }
}

/// `HetArrayConvFunc::supportAndNormalizeLatt` at screen sampling 1: the
/// first radius from the weight plane's peak where both axes fall below
/// the cut level, plus one; at least six when the lattice allows; capped
/// below half the lattice.
pub(super) fn weight_plane_support(
    plane: &[Complex32],
    side: usize,
) -> Result<usize, OperatorError> {
    let sampling = 1_usize;
    let (mut max_abs, mut min_abs, mut max_pos) = (f32::NEG_INFINITY, f32::INFINITY, [0, 0]);
    for y in 0..side {
        for x in 0..side {
            let value = plane[y * side + x].norm();
            if value > max_abs {
                max_abs = value;
                max_pos = [x, y];
            }
            min_abs = min_abs.min(value);
        }
    }
    let cut = SUPPORT_CUT_LEVEL * max_abs;
    let mut found = false;
    let mut trial = 0;
    // CASA walks from the peak towards the origin; a peak nearer the
    // origin than the walk ends it early.
    let limit = side
        .saturating_sub(max_pos[0].max(max_pos[1]) + 2)
        .min(max_pos[0].min(max_pos[1]) + 1);
    while trial < limit {
        if plane[max_pos[1] * side + max_pos[0] - trial].norm() < cut
            && plane[(max_pos[1] - trial) * side + max_pos[0]].norm() < cut
        {
            found = true;
            break;
        }
        trial += 1;
    }
    // `supportAndNormalizeLatt`'s fallbacks reach `side/2 − 4·sampling`;
    // a screen too small for that has no usable beam.
    let fallback =
        (side / 2)
            .checked_sub(4 * sampling)
            .ok_or(OperatorError::ConvolutionFunction {
                reason: "the mosaic screen is too small for its beam support",
            })?;
    if !found {
        if max_abs - min_abs > cut {
            found = true;
        }
        trial = fallback;
    }
    if !found {
        return Err(OperatorError::ConvolutionFunction {
            reason: "the mosaic weight convolution function has no support",
        });
    }
    if trial < 5 * sampling {
        trial = if 10 * sampling < side {
            5 * sampling
        } else {
            fallback
        };
    }
    let mut support = (0.5 + trial as f64 / sampling as f64) as usize + 1;
    if support * sampling >= side / 2 {
        support = side / 2 / sampling - 1;
    }
    Ok(support)
}

/// The simulator's `HetArrayConvFunc::supportAndNormalizeLatt`
/// (`TransformMachines/`, [`MosaicRules::Simulator`](super::MosaicRules::Simulator)) at screen sampling 1:
/// walking in from `side/2 − 2` towards the centre, the first offset `t`
/// where the weight plane exceeds the cut level at `(c − t − 1, c − 1)` or
/// `(c − 1, c − t − 1)`, with `c = side/2`, is widened to `⌊√(2t²)⌋`; no
/// such offset takes the same fallbacks as tclean's search. At least five,
/// plus one, and capped below half the lattice.
pub(super) fn simulator_weight_plane_support(
    plane: &[Complex32],
    side: usize,
) -> Result<usize, OperatorError> {
    let sampling = 1_usize;
    let (mut max_abs, mut min_abs) = (f32::NEG_INFINITY, f32::INFINITY);
    for value in plane.iter().map(|value| value.norm()) {
        max_abs = max_abs.max(value);
        min_abs = min_abs.min(value);
    }
    let cut = SUPPORT_CUT_LEVEL * max_abs;
    let centre = side / 2;
    let mut found = false;
    let mut trial = 0_usize;
    if centre >= 2 {
        for candidate in (1..=centre - 2).rev() {
            let along_x = plane[(centre - 1) * side + centre - candidate - 1].norm();
            let along_y = plane[(centre - candidate - 1) * side + centre - 1].norm();
            if along_x > cut || along_y > cut {
                found = true;
                // `Int(sqrt(2.0*Float(trial*trial)))`, in double precision.
                trial = (2.0 * f64::from((candidate * candidate) as f32)).sqrt() as usize;
                break;
            }
        }
    }
    let fallback =
        (side / 2)
            .checked_sub(4 * sampling)
            .ok_or(OperatorError::ConvolutionFunction {
                reason: "the mosaic screen is too small for its beam support",
            })?;
    let floor = || {
        if 10 * sampling < side {
            5 * sampling
        } else {
            fallback
        }
    };
    if !found {
        if max_abs - min_abs > cut {
            found = true;
        }
        trial = floor();
    }
    if !found {
        return Err(OperatorError::ConvolutionFunction {
            reason: "the mosaic weight convolution function has no support",
        });
    }
    if trial < 5 * sampling {
        trial = floor();
    }
    let mut support = (0.5 + trial as f64 / sampling as f64) as usize + 1;
    if support * sampling >= side / 2 {
        support = side / 2 / sampling - 1;
    }
    Ok(support)
}

/// One pair's cells at one beam frequency: imaging, weight and, with
/// conjugate beams, the imaging cell at the conjugate frequency, which
/// gridding takes in place of the imaging one.
pub(super) struct PairCells {
    pub(super) imaging: DenseCell,
    pub(super) weight: DenseCell,
    pub(super) conjugate: Option<DenseCell>,
}

/// Maximum imaging half-support that can be non-zero in a Lanczos-3 resampled
/// `crop × crop` plane (`crop >= 2 * (LANCZOS_A + 1)`), bounded by `window_support`.
pub(super) fn max_imaging_half_support(crop: usize, window_support: usize) -> usize {
    if crop / 2 > LANCZOS_A as usize {
        (crop / 2 - LANCZOS_A as usize).min(window_support)
    } else {
        window_support
    }
}

/// Find the smallest symmetric half-support `h <= max_h` from per-ring L2 and
/// L1 tap norms (`ring_l2[r]`, `ring_l1[r]` for Chebyshev radius `r` in
/// `0..=max_h`) whose full-sky primary beam agrees with the `max_h` reference
/// to within [`IMAGING_BEAM_NRMS_TOLERANCE`]:
///
/// - Exact full-sky NRMS via Parseval's theorem:
///   `sqrt(sum_{r > h} ring_l2[r] / sum_{r <= max_h} ring_l2[r]) <= tol`.
/// - Worst-case full-sky pointwise beam error (and pointing-centre DC gain)
///   via the triangle inequality without opposite-sign ring cancellation:
///   `sum_{r > h} ring_l1[r] / ref_sum <= tol`.
/// - When `lanczos_halo` is `true` (pre-resampling `HetArrayConvFunc` lattice),
///   includes the Lanczos-3 half-cell spillover from the three kept boundary
///   rings (`h`, `h - 1`, `h - 2`) into ring `h + 1`.
pub(super) fn trim_ring_support(
    ring_l2: &[f64],
    ring_l1: &[f64],
    ref_sum: f64,
    lanczos_halo: bool,
) -> usize {
    let max_h = ring_l2.len().saturating_sub(1);
    if max_h <= 1 || !ref_sum.is_finite() || ref_sum <= 0.0 {
        return max_h;
    }
    let total_l2: f64 = ring_l2.iter().sum();
    if !total_l2.is_finite() || total_l2 <= 0.0 {
        return max_h;
    }
    let tol2 = IMAGING_BEAM_NRMS_TOLERANCE * IMAGING_BEAM_NRMS_TOLERANCE;
    let (mut outer_l2, mut outer_l1) = (0.0_f64, 0.0_f64);
    let mut kept = max_h;
    for candidate in (1..max_h).rev() {
        let dropped = candidate + 1;
        outer_l2 += ring_l2[dropped];
        outer_l1 += ring_l1[dropped];
        if outer_l2 > tol2 * total_l2 {
            break;
        }
        let mut bound_l1 = outer_l1;
        if lanczos_halo {
            // Lanczos-3 at half-cell fine offset ±0.5 leaks energy from rings
            // `candidate`, `candidate - 1`, `candidate - 2` into `candidate + 1`
            // with peak weights |L3(0.5)| ≈ 0.608, |L3(1.5)| ≈ 0.135, |L3(2.5)| ≈ 0.024.
            const L3_HALO: [f64; 3] = [0.65, 0.15, 0.03];
            for (d, &w) in L3_HALO.iter().enumerate() {
                if let Some(r) = candidate.checked_sub(d) {
                    bound_l1 += w * ring_l1[r];
                }
            }
        }
        if bound_l1 > IMAGING_BEAM_NRMS_TOLERANCE * ref_sum {
            break;
        }
        kept = candidate;
    }
    kept
}

/// Find the smallest symmetric half-support `h <= max_h` for a grid-sampled
/// imaging kernel (`plane`, side `side`, centre `side / 2`) satisfying
/// [`trim_ring_support`].
pub(super) fn trim_imaging_support(
    plane: &[Complex32],
    side: usize,
    max_h: usize,
    lanczos_halo: bool,
) -> usize {
    if max_h <= 1 || side < 2 * max_h + 1 {
        return max_h;
    }
    let centre = side / 2;
    let mut ring_l2 = vec![0.0_f64; max_h + 1];
    let mut ring_l1 = vec![0.0_f64; max_h + 1];
    let mut ref_sum = 0.0_f64;
    for y in centre - max_h..=centre + max_h {
        let dy = y.abs_diff(centre);
        let row = y * side;
        for x in centre - max_h..=centre + max_h {
            let r = dy.max(x.abs_diff(centre));
            let value = plane[row + x];
            let re = f64::from(value.re);
            let im = f64::from(value.im);
            let n2 = re * re + im * im;
            ring_l2[r] += n2;
            ring_l1[r] += n2.sqrt();
            ref_sum += re;
        }
    }
    trim_ring_support(&ring_l2, &ring_l1, ref_sum, lanczos_halo)
}

/// `supportAndNormalizeLatt`'s normalisation over `support`,
/// `findConvFunction`'s crop to `crop` and the Lanczos resampling to
/// [`MOSAIC_OVERSAMPLING`], then the dense cells of `imaging_taps` (for
/// imaging and conjugate cells) and `weight_taps` (for weight cells) taps on
/// each side of the centre; with conjugate beams of frequency ratio `ν_c/ν`,
/// also the imaging cell of the resampled plane scaled by it
/// ([`conjugate_plane`]).
pub(super) fn finish_pair(
    lattices: &PairLattices,
    side: usize,
    (support, crop, imaging_taps, weight_taps): (usize, usize, usize, usize),
    conjugate_ratio: Option<f64>,
) -> Result<PairCells, OperatorError> {
    let imaging_half = u16::try_from(imaging_taps).expect("support fits u16");
    let weight_half = u16::try_from(weight_taps).expect("support fits u16");
    let out_side = crop * usize::from(MOSAIC_OVERSAMPLING);
    let cell = |values: &[Complex32], half: u16| {
        let plane = OversampledPlane {
            values,
            side: out_side,
            centre: [out_side / 2; 2],
            sampling: MOSAIC_OVERSAMPLING,
        };
        dense_cell(&[plane], [half, half])
    };
    let resample = |plane: &[Complex32]| -> Result<Vec<Complex32>, OperatorError> {
        let integral = block_sum_re(plane, side, support);
        if !integral.is_finite() || integral <= 0.0 {
            return Err(OperatorError::ConvolutionFunction {
                reason: "the mosaic convolution function integral is not positive",
            });
        }
        let scale = (1.0 / integral) as f32;
        let offset = side / 2 - crop / 2;
        let mut cropped = Vec::with_capacity(crop * crop);
        for y in 0..crop {
            for x in 0..crop {
                cropped.push(plane[(offset + y) * side + offset + x] * scale);
            }
        }
        Ok(lanczos_resample(&cropped, crop, out_side))
    };
    // One resampled plane at a time ([`super::MosaicScreens::kernel_bytes`]).
    let (imaging, conjugate) = {
        let plane = resample(&lattices.imaging)?;
        let conjugate = conjugate_ratio
            .map(|ratio| cell(&conjugate_plane(&plane, out_side, ratio), weight_half));
        (cell(&plane, imaging_half), conjugate)
    };
    Ok(PairCells {
        imaging,
        weight: cell(&resample(&lattices.weight)?, weight_half),
        conjugate,
    })
}

/// The side of a `side`-cell plane resampled by `ratio`: `Int(n · r/2) · 2`
/// (`HetArrayConvFunc::resample`).
pub(super) fn conjugate_side(side: usize, ratio: f64) -> usize {
    (side as f64 * ratio / 2.0) as usize * 2
}

/// `HetArrayConvFunc::fillConjConvFunc` on one oversampled imaging plane of
/// `side × side` cells: the plane resampled by `ratio = ν_c/ν`
/// ([`conjugate_side`]), its centre `side` cells kept when `ν_c > ν` and
/// set in the centre of a zero plane otherwise, and scaled by the inverse
/// of the area ratio `(resampled side / side)²`.
pub(super) fn conjugate_plane(plane: &[Complex32], side: usize, ratio: f64) -> Vec<Complex32> {
    let scaled = conjugate_side(side, ratio);
    let resampled = lanczos_resample(plane, side, scaled);
    let area = scaled as f64 / side as f64;
    let renorm = Complex32::new((1.0 / (area * area)) as f32, 0.0);
    let mut out = vec![Complex32::default(); side * side];
    if ratio > 1.0 {
        let begin = (scaled - side) / 2;
        for (y, row) in out.chunks_exact_mut(side).enumerate() {
            row.copy_from_slice(&resampled[(begin + y) * scaled + begin..][..side]);
        }
    } else {
        let begin = (side - scaled) / 2;
        for (y, row) in resampled.chunks_exact(scaled).enumerate() {
            out[(begin + y) * side + begin..][..scaled].copy_from_slice(row);
        }
    }
    for value in &mut out {
        *value *= renorm;
    }
    out
}

/// `Re Σ` over the `[−support, support]²` block about the lattice centre.
fn block_sum_re(plane: &[Complex32], side: usize, support: usize) -> f64 {
    let centre = side / 2;
    let mut sum = 0.0;
    for y in centre - support..=centre + support {
        for x in centre - support..=centre + support {
            sum += f64::from(plane[y * side + x].re);
        }
    }
    sum
}

/// `HetArrayConvFunc::resample`: the `side × side` plane resampled to
/// `out_side` per axis, output pixel `j` reading input coordinate
/// `j · side / out_side` through the separable Lanczos-3 window on the real
/// and imaginary parts, zero within three input pixels of the edges.
///
/// Precomputes 1D Lanczos-3 tap weights once per output coordinate and reuses
/// a six-row complex ring cache so each input row is horizontally resampled
/// at most once.
fn lanczos_resample(input: &[Complex32], side: usize, out_side: usize) -> Vec<Complex32> {
    const TAPS: usize = (2 * LANCZOS_A) as usize;
    let mut out = vec![Complex32::default(); out_side * out_side];
    let x_axis = AxisTaps::build(side, out_side);
    if x_axis.entries.is_empty() {
        return out;
    }
    let nx = x_axis.entries.len();
    let mut row_cache = vec![Complex64::default(); TAPS * nx];
    let mut cached_rows = [usize::MAX; TAPS];
    let scale = side as f64 / out_side as f64;
    for (k, out_row) in out.chunks_exact_mut(out_side).enumerate() {
        let Some((y_start, wy)) = lanczos_taps(k as f64 * scale, side) else {
            continue;
        };
        for offset in 0..TAPS {
            let input_row = y_start + offset;
            let slot = input_row % TAPS;
            if cached_rows[slot] != input_row {
                let src = &input[input_row * side..][..side];
                let dst = &mut row_cache[slot * nx..][..nx];
                for (target, tap) in dst.iter_mut().zip(&x_axis.entries) {
                    let mut acc = Complex64::default();
                    for (&sample, &wx) in src[tap.start..][..TAPS].iter().zip(&tap.weights) {
                        acc.re += f64::from(sample.re) * wx;
                        acc.im += f64::from(sample.im) * wx;
                    }
                    *target = acc;
                }
                cached_rows[slot] = input_row;
            }
        }
        let target = &mut out_row[x_axis.start_out..][..nx];
        for (j, slot_out) in target.iter_mut().enumerate() {
            let mut acc = Complex64::default();
            for (offset, &w) in wy.iter().enumerate() {
                let cached = row_cache[((y_start + offset) % TAPS) * nx + j];
                acc.re += cached.re * w;
                acc.im += cached.im * w;
            }
            *slot_out = Complex32::new(acc.re as f32, acc.im as f32);
        }
    }
    out
}

/// One output coordinate's six-tap Lanczos-3 support and weights.
struct LanczosTaps {
    start: usize,
    weights: [f64; (2 * LANCZOS_A) as usize],
}

/// Precomputed horizontal Lanczos-3 taps over the contiguous interior output range.
struct AxisTaps {
    start_out: usize,
    entries: Vec<LanczosTaps>,
}

impl AxisTaps {
    fn build(side: usize, out_side: usize) -> Self {
        let scale = side as f64 / out_side as f64;
        let mut start_out = out_side;
        let mut entries = Vec::new();
        for j in 0..out_side {
            if let Some((start, weights)) = lanczos_taps(j as f64 * scale, side) {
                if start_out == out_side {
                    start_out = j;
                }
                entries.push(LanczosTaps { start, weights });
            }
        }
        Self { start_out, entries }
    }
}

/// Six-tap Lanczos-3 weights centered on `coord`, or `None` within three pixels of an edge.
fn lanczos_taps(coord: f64, side: usize) -> Option<(usize, [f64; (2 * LANCZOS_A) as usize])> {
    let floor = coord.floor() as i64;
    let n = side as i64;
    if floor < LANCZOS_A || floor >= n - LANCZOS_A {
        return None;
    }
    let a = LANCZOS_A as f64;
    let first = floor - LANCZOS_A + 1;
    let mut weights = [0.0_f64; (2 * LANCZOS_A) as usize];
    for (offset, weight) in weights.iter_mut().enumerate() {
        let d = coord - (first + offset as i64) as f64;
        *weight = sinc(d) * sinc(d / a);
    }
    Some((first as usize, weights))
}

/// `HetArrayConvFunc::sinc`: `sin(πx)/(πx)`, one at zero.
fn sinc(x: f64) -> f64 {
    if x == 0.0 {
        1.0
    } else {
        let px = std::f64::consts::PI * x;
        px.sin() / px
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lanczos_resample_reproduces_a_smooth_plane_away_from_the_edges() {
        let side = 16;
        let gaussian = |x: f64, y: f64| (-((x - 8.0).powi(2) + (y - 8.0).powi(2)) / 18.0).exp();
        let input = (0..side * side)
            .map(|index| {
                Complex32::new(
                    gaussian((index % side) as f64, (index / side) as f64) as f32,
                    0.0,
                )
            })
            .collect::<Vec<_>>();
        let out = lanczos_resample(&input, side, 4 * side);
        let out_side = side * 4;
        assert_eq!(out.len(), out_side * out_side);
        // Output pixel (j, k) samples input (j/4, k/4): exact on input
        // pixels, and within the Lanczos-3 window's gain droop (its
        // weights sum to 0.994 at a half-pixel offset, as in CASA)
        // between them.
        assert_eq!(f64::from(out[32 * out_side + 32].re), gaussian(8.0, 8.0));
        for (j, k) in [(30, 35), (25, 40), (40, 20)] {
            let want = gaussian(j as f64 / 4.0, k as f64 / 4.0);
            let got = f64::from(out[k * out_side + j].re);
            assert!(
                (got - want).abs() < 1.5e-2 * want,
                "({j}, {k}): {got} vs {want}"
            );
        }
        // Within three input pixels of an edge the window is zero.
        assert_eq!(out[32 * out_side + 11].re, 0.0);
        assert_eq!(out[32 * out_side + (side - 3) * 4].re, 0.0);
    }

    #[test]
    fn weight_support_is_the_cut_radius_plus_one_within_the_rules() {
        let side = 64;
        let centre = side / 2;
        // A Gaussian weight plane: |w| < 2.5 % of peak at radius ≈ 2.72 σ.
        let sigma = 4.0;
        let plane = (0..side * side)
            .map(|index| {
                let dx = (index % side) as f64 - centre as f64;
                let dy = (index / side) as f64 - centre as f64;
                Complex32::new(
                    (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32,
                    0.0,
                )
            })
            .collect::<Vec<_>>();
        // trial 11: exp(−121/32) = 0.0228 < 0.025 → support 12.
        assert_eq!(weight_plane_support(&plane, side).expect("support"), 12);
        // A narrow plane stops at the minimum of five, plus one.
        let narrow = (0..side * side)
            .map(|index| {
                let dx = (index % side) as f64 - centre as f64;
                let dy = (index / side) as f64 - centre as f64;
                Complex32::new((-(dx * dx + dy * dy) / 0.5).exp() as f32, 0.0)
            })
            .collect::<Vec<_>>();
        assert_eq!(weight_plane_support(&narrow, side).expect("support"), 6);
    }

    fn lanczos_resample_2d_ref(
        input: &[Complex32],
        side: usize,
        out_side: usize,
    ) -> Vec<Complex32> {
        let interp = |x: f64, y: f64, get: &dyn Fn(usize) -> f32| -> f32 {
            let floor_x = x.floor() as i64;
            let floor_y = y.floor() as i64;
            let n = side as i64;
            if floor_x < LANCZOS_A
                || floor_x >= n - LANCZOS_A
                || floor_y < LANCZOS_A
                || floor_y >= n - LANCZOS_A
            {
                return 0.0;
            }
            let a = LANCZOS_A as f64;
            let mut result = 0.0_f64;
            for i in floor_x - LANCZOS_A + 1..=floor_x + LANCZOS_A {
                let wx = sinc(x - i as f64) * sinc((x - i as f64) / a);
                for j in floor_y - LANCZOS_A + 1..=floor_y + LANCZOS_A {
                    let wy = sinc(y - j as f64) * sinc((y - j as f64) / a);
                    result += f64::from(get((j * n + i) as usize)) * wx * wy;
                }
            }
            result as f32
        };
        let mut out = Vec::with_capacity(out_side * out_side);
        for k in 0..out_side {
            let y = k as f64 / out_side as f64 * side as f64;
            for j in 0..out_side {
                let x = j as f64 / out_side as f64 * side as f64;
                out.push(Complex32::new(
                    interp(x, y, &|idx| input[idx].re),
                    interp(x, y, &|idx| input[idx].im),
                ));
            }
        }
        out
    }

    #[test]
    fn separable_lanczos_matches_2d_reference_on_complex_planes() {
        for (side, out_side) in [(16, 64), (24, 24), (28, 19), (6, 24)] {
            let input = (0..side * side)
                .map(|index| {
                    let x = (index % side) as f64 - side as f64 / 2.0;
                    let y = (index / side) as f64 - side as f64 / 2.0;
                    let env = (-(x * x + y * y) / 18.0).exp();
                    Complex32::new(
                        (env * (0.4 * x - 0.3 * y).cos()) as f32,
                        (env * (0.4 * x + 0.2 * y).sin()) as f32,
                    )
                })
                .collect::<Vec<_>>();
            let got = lanczos_resample(&input, side, out_side);
            let want = lanczos_resample_2d_ref(&input, side, out_side);
            assert_eq!(got.len(), want.len(), "({side} -> {out_side})");
            let max_diff = got
                .iter()
                .zip(&want)
                .map(|(a, b)| (*a - *b).norm())
                .fold(0.0_f32, f32::max);
            assert!(
                max_diff <= 1.0e-6,
                "({side} -> {out_side}): max_diff={max_diff}"
            );
        }
    }

    fn trim_test_cases() -> Vec<(
        &'static str,
        crate::geometry::GridGeometry,
        f64,
        Vec<casa_numerics::PrimaryBeam>,
    )> {
        use super::super::AiryDish;
        use crate::geometry::{GridGeometry, GridPadding, ImageExtent};
        use casa_numerics::PrimaryBeam;
        let make_geom = |n: usize, cell_arcsec: f64| {
            let cell = (cell_arcsec / 3600.0_f64).to_radians();
            GridGeometry::new(
                ImageExtent {
                    shape: [n, n],
                    increment_rad: [-cell, cell],
                    reference_pixel: [n / 2, n / 2],
                },
                GridPadding::None,
            )
            .expect("geometry")
        };
        let g_sunspot = make_geom(512, 0.4);
        let g_3c391 = make_geom(480, 2.5);
        let g_320 = make_geom(320, 0.3);
        let g_64 = make_geom(64, 2.0e-5_f64.to_degrees() * 3600.0);
        let g_evla64 = make_geom(64, 20.0);
        let g_alma_big = make_geom(512, 1.0);
        let g_iras = make_geom(720, 0.028);
        let g_ant_n = make_geom(500, 0.13);
        let g_ant_s = make_geom(750, 0.13);
        vec![
            (
                "iras16293_720_0.028as_687.5GHz_12m",
                g_iras.clone(),
                687.5e9,
                vec![AiryDish::casa_alma(12.0, &g_iras).into()],
            ),
            (
                "antennae_north_500_0.13as_343.91GHz_12m",
                g_ant_n.clone(),
                343.91e9,
                vec![AiryDish::casa_alma(12.0, &g_ant_n).into()],
            ),
            (
                "antennae_south_750_0.13as_343.91GHz_12m",
                g_ant_s.clone(),
                343.91e9,
                vec![AiryDish::casa_alma(12.0, &g_ant_s).into()],
            ),
            (
                "sunspot_512_0.4as_248GHz_12m",
                g_sunspot.clone(),
                248.0e9,
                vec![AiryDish::casa_alma(12.0, &g_sunspot).into()],
            ),
            (
                "sunspot_512_0.4as_230GHz_12m7m",
                g_sunspot.clone(),
                230.0e9,
                vec![
                    AiryDish::casa_alma(12.0, &g_sunspot).into(),
                    AiryDish::casa_alma(7.0, &g_sunspot).into(),
                ],
            ),
            (
                "3c391_480_2.5as_4.664GHz_EVLA",
                g_3c391.clone(),
                4.664e9,
                vec![PrimaryBeam::Evla],
            ),
            (
                "probe_320_0.3as_230GHz_12m7m",
                g_320.clone(),
                230.0e9,
                vec![
                    AiryDish::casa_alma(12.0, &g_320).into(),
                    AiryDish::casa_alma(7.0, &g_320).into(),
                ],
            ),
            (
                "laws_64_4.1as_100GHz_12m7m",
                g_64.clone(),
                100.0e9,
                vec![
                    AiryDish::casa_alma(12.0, &g_64).into(),
                    AiryDish::casa_alma(7.0, &g_64).into(),
                ],
            ),
            (
                "evla_64_20as_1.5GHz",
                g_evla64,
                1.5e9,
                vec![PrimaryBeam::Evla],
            ),
            (
                "alma_bigfov_512_1.0as_230GHz_12m7m",
                g_alma_big.clone(),
                230.0e9,
                vec![
                    AiryDish::casa_alma(12.0, &g_alma_big).into(),
                    AiryDish::casa_alma(7.0, &g_alma_big).into(),
                ],
            ),
        ]
    }

    fn random_mosaic_block(
        geom: &crate::geometry::GridGeometry,
        pairs: usize,
        win_sup: usize,
    ) -> crate::sample::SampleBuffer {
        use crate::sample::{CfKey, Placement, SampleBuffer};
        let [nx, _] = geom.grid_shape();
        let mut state = 0x517c_c1b7_2722_0a95_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as f64 / u64::MAX as f64
        };
        let mut block = SampleBuffer::new(2);
        let scale = 1.0 / geom.scale()[0];
        let max_u = (nx as f64 / 2.0 - (win_sup as f64 + 2.0)).max(1.0) * 0.6;
        for i in 0..40 {
            let g = (i % pairs) as u16;
            let p_x = (next() * 2.0 - 1.0) * 4.0 * geom.image().increment_rad[0];
            let p_y = (next() * 2.0 - 1.0) * 4.0 * geom.image().increment_rad[1];
            block.push(
                Placement {
                    u: (next() * 2.0 - 1.0) * max_u * scale,
                    v: (next() * 2.0 - 1.0) * max_u * scale,
                    w: 0.0,
                    prediction_w_positive: false,
                    phase: (next() * 2.0 - 1.0) * 0.5,
                    plane: 0,
                    spectral: 0.0,
                    cf: CfKey::new(g, 0),
                    gradient: geom.pointing_gradient([p_x, p_y]),
                },
                &[
                    Complex32::new(next() as f32 * 2.0 - 1.0, next() as f32 * 2.0 - 1.0),
                    Complex32::new(next() as f32 * 2.0 - 1.0, next() as f32 * 2.0 - 1.0),
                ],
                &[1.0 + next() as f32, 1.0 + next() as f32],
            );
        }
        block
    }

    fn assert_operator_matches_full_box(
        name: &str,
        geom: &crate::geometry::GridGeometry,
        routing: &crate::polarization::PolarizationRouting,
        set_trimmed: super::super::MosaicPb,
        set_full: super::super::MosaicPb,
        (pairs, win_sup): (usize, usize),
    ) {
        use crate::accumulator::Mode;
        use crate::operator::MeasurementOperator;
        use crate::{
            Basis, CpuBackend, GridBackend, GridPrecision, ModeSet, ModelImages, ModelPlane,
            ModelPrescale, PlaneRange, Work,
        };
        use ndarray::Array2;
        let op_trim = MeasurementOperator::new(
            geom.clone(),
            Basis::Constant,
            routing.clone(),
            Box::new(set_trimmed),
            GridPrecision::F64,
        );
        let op_full = MeasurementOperator::new(
            geom.clone(),
            Basis::Constant,
            routing.clone(),
            Box::new(set_full),
            GridPrecision::F64,
        );
        let [nx, ny] = geom.grid_shape();
        let block = random_mosaic_block(geom, pairs, win_sup);
        let run_grid = |op: &MeasurementOperator, mode: Mode| {
            let modes = ModeSet {
                data: mode == Mode::Data,
                psf: mode == Mode::Psf,
                weight: mode == Mode::Weight,
            };
            let mut acc = op.accumulator(PlaneRange::single(0), None, modes);
            CpuBackend::new()
                .apply(
                    &block.block(),
                    op.cf(),
                    Work::Grid {
                        mode,
                        acc: &mut acc,
                    },
                )
                .expect("grid");
            let normal = op.finish(acc).expect("finish");
            match mode {
                Mode::Data => (
                    normal.data(0, 0, 0).iter().copied().collect::<Vec<_>>(),
                    normal.data_sumwt(0, 0, 0),
                ),
                Mode::Psf => (
                    normal.psf(0, 0, 0).iter().copied().collect::<Vec<_>>(),
                    normal.psf_sumwt(0, 0, 0),
                ),
                Mode::Weight => (
                    normal
                        .weight(0, 0, 0)
                        .expect("weight image")
                        .iter()
                        .copied()
                        .collect::<Vec<_>>(),
                    normal.weight_sumwt(0, 0, 0),
                ),
            }
        };
        let (dirty_t, sw_t) = run_grid(&op_trim, Mode::Data);
        let (dirty_f, sw_f) = run_grid(&op_full, Mode::Data);
        let (psf_t, _) = run_grid(&op_trim, Mode::Psf);
        let (psf_f, _) = run_grid(&op_full, Mode::Psf);
        let (wt_t, _) = run_grid(&op_trim, Mode::Weight);
        let (wt_f, _) = run_grid(&op_full, Mode::Weight);
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane {
                images: vec![Array2::from_shape_fn((ny, nx), |(y, x)| {
                    let dx = x as f64 - nx as f64 / 2.0;
                    let dy = y as f64 - ny as f64 / 2.0;
                    (-(dx * dx + dy * dy) / 20.0).exp() as f32
                })],
            }],
        };
        let run_pred = |op: &MeasurementOperator| {
            let prepared = op
                .prepare_model(&model, ModelPrescale::Unit)
                .expect("prepared");
            let mut out = vec![Complex32::default(); block.len() * 2];
            CpuBackend::new()
                .apply(
                    &block.block(),
                    op.cf(),
                    Work::Predict {
                        model: &prepared,
                        out: &mut out,
                    },
                )
                .expect("predict");
            out
        };
        let pred_t = run_pred(&op_trim);
        let pred_f = run_pred(&op_full);
        let pred_e2: f64 = pred_t
            .iter()
            .zip(&pred_f)
            .map(|(a, b)| ((a - b).norm() as f64).powi(2))
            .sum();
        let pred_r2: f64 = pred_f.iter().map(|b| (b.norm() as f64).powi(2)).sum();
        let pred_nrms = (pred_e2 / pred_r2).sqrt();
        let wt_peak = wt_f.iter().copied().fold(0.0_f32, f32::max);
        let nrms_pb = |a: &[f32], b: &[f32]| {
            let (mut e2, mut r2) = (0.0_f64, 0.0_f64);
            for ((&av, &bv), &wv) in a.iter().zip(b).zip(&wt_f) {
                if wv >= 0.04 * wt_peak {
                    e2 += (f64::from(av) - f64::from(bv)).powi(2);
                    r2 += f64::from(bv).powi(2);
                }
            }
            (e2 / r2).sqrt()
        };
        let nrms_all = |a: &[f32], b: &[f32]| {
            let (mut e2, mut r2) = (0.0_f64, 0.0_f64);
            for (&av, &bv) in a.iter().zip(b) {
                e2 += (f64::from(av) - f64::from(bv)).powi(2);
                r2 += f64::from(bv).powi(2);
            }
            (e2 / r2).sqrt()
        };
        let dirty_pb = nrms_pb(&dirty_t, &dirty_f);
        let psf_pb = nrms_pb(&psf_t, &psf_f);
        let dirty_all = nrms_all(&dirty_t, &dirty_f);
        let psf_all = nrms_all(&psf_t, &psf_f);
        assert_eq!(sw_t, sw_f, "{name}: sumwt identical");
        assert_eq!(wt_t, wt_f, "{name}: weight image bitwise identical");
        assert!(pred_nrms <= 1.0e-6, "{name}: predict nrms={pred_nrms}");
        assert!(
            dirty_pb <= 1.0e-6 && psf_pb <= 1.0e-6 && dirty_all <= 1.0e-6 && psf_all <= 1.0e-6,
            "{name}: dirty_pb={dirty_pb:.3e} psf_pb={psf_pb:.3e} dirty_all={dirty_all:.3e} psf_all={psf_all:.3e} pred={pred_nrms:.3e}"
        );
    }

    #[test]
    fn trimmed_imaging_support_preserves_primary_beam_and_matches_full_box() {
        use super::super::{MosaicPb, MosaicRules, MosaicWindow};
        use crate::convolution::ConvolutionFunctionSet;
        use crate::polarization::PolarizationRouting;
        use casa_core::Correlation;
        use casa_imaging_model::PolarizationCoordinate;

        let routing = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("routing");

        for (name, geom, hz, dishes) in trim_test_cases() {
            let windows = [MosaicWindow {
                spectral_window: 0,
                window_frequencies_hz: vec![hz],
                channel_width_hz: 1.0e6,
                selected_frequencies_hz: vec![hz],
                buffer_band: None,
            }];
            let screens_trimmed =
                MosaicPb::screens(MosaicRules::Tclean, &geom, &routing, hz, &dishes, &windows)
                    .expect("screens");
            let lattice = screens_trimmed.lattice;
            let win_sup = screens_trimmed.window_support[0];
            let crop = screens_trimmed.crop(win_sup);
            let max_h = max_imaging_half_support(crop, win_sup);
            let pair_info: Vec<usize> = screens_trimmed
                .screened
                .iter()
                .map(|pair| pair.imaging_support)
                .collect();
            let mut full_imaging = Vec::new();
            let mut full_weight = Vec::new();
            for pair in &screens_trimmed.screened {
                let cells = finish_pair(
                    &pair.lattices[0],
                    lattice,
                    (pair.weight_support, crop, win_sup, win_sup),
                    None,
                )
                .expect("full finish_pair");
                // Every tap outside `[-max_h, +max_h]²` across all 121 fine
                // offsets is identically zero from Lanczos-3 edge zeroing.
                let full_side = 2 * win_sup + 1;
                let border = win_sup - max_h;
                for tile in cells.imaging.data().chunks_exact(full_side * full_side) {
                    for y in 0..full_side {
                        for x in 0..full_side {
                            if x < border
                                || x >= full_side - border
                                || y < border
                                || y >= full_side - border
                            {
                                assert_eq!(
                                    tile[y * full_side + x],
                                    Complex32::default(),
                                    "{name}: non-zero tap outside max_h={max_h} at ({x},{y})"
                                );
                            }
                        }
                    }
                }
                full_imaging.push(cells.imaging);
                full_weight.push(cells.weight);
            }
            let set_trimmed = screens_trimmed.finish().expect("trimmed finish");
            let mut set_full = set_trimmed.clone();
            set_full.imaging = full_imaging;
            set_full.weight = full_weight;
            assert!(set_trimmed.resident_bytes() <= set_full.resident_bytes());
            assert_eq!(set_trimmed.max_half_support(), set_full.max_half_support());

            let pairs = dishes.len() * (dishes.len() + 1) / 2;
            let mut hold = crate::convolution::CellHold::new();
            for (g, &isup) in pair_info.iter().enumerate() {
                let key = crate::sample::CfKey::new(g as u16, 0);
                assert_eq!(
                    set_trimmed.taps(key, &mut hold).half_support(),
                    [isup as u16; 2]
                );
                assert_eq!(
                    set_trimmed
                        .weight_taps(key, &mut hold)
                        .expect("weight")
                        .half_support(),
                    [win_sup as u16; 2]
                );
                assert_eq!(
                    set_trimmed.placement_half_support(key, &mut hold),
                    [win_sup as u16; 2]
                );
                assert!(isup <= win_sup);
                // Lanczos zero-border trimming always drops the outer zero ring
                // (`win_sup - 1`) without sacrificing accuracy on CASA Airy/EVLA beams.
                if win_sup > max_h {
                    assert!(isup <= max_h, "{name}: isup={isup} > max_h={max_h}");
                }
            }
            assert_operator_matches_full_box(
                name,
                &geom,
                &routing,
                set_trimmed,
                set_full,
                (pairs, win_sup),
            );
        }
    }

    #[test]
    fn trim_imaging_support_trims_negligible_tails_and_preserves_ringing_taps() {
        let side = 32;
        let centre = side / 2;
        let max_h = 10;
        let make_gaussian = |sigma: f64| {
            (0..side * side)
                .map(|idx| {
                    let dx = (idx % side) as f64 - centre as f64;
                    let dy = (idx / side) as f64 - centre as f64;
                    Complex32::new(
                        (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32,
                        0.0,
                    )
                })
                .collect::<Vec<_>>()
        };
        // Rapidly decaying Gaussian: outer rings < 1e-6 are trimmed cleanly.
        let narrow = make_gaussian(1.0);
        let h_narrow = trim_imaging_support(&narrow, side, max_h, true);
        assert!(h_narrow < max_h, "narrow gaussian should trim: {h_narrow}");
        let h_no_halo = trim_imaging_support(&narrow, side, max_h, false);
        assert!(
            h_no_halo <= h_narrow,
            "Lanczos halo bound must be at least as conservative: {h_no_halo} vs {h_narrow}"
        );
        // Wide Gaussian whose ring 10 carries > 1e-4 energy must not trim.
        let wide = make_gaussian(2.5);
        assert_eq!(trim_imaging_support(&wide, side, max_h, true), max_h);
    }
}
