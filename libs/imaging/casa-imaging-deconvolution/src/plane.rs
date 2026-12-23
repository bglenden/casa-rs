// SPDX-License-Identifier: LGPL-3.0-or-later
//! Plane layout, the cleanable support, and CASA's peak searches.

/// The shape of one image plane.
///
/// Pixels are stored x-major: pixel `(x, y)` is at `x * ny + y`. That is the
/// layout of the normal state, masks and model the minor cycle is fed from,
/// so no plane is transposed on the way in or out. casacore scans arrays
/// x fastest; the peak searches below reproduce its tie order explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlaneShape {
    /// Pixels along x (the first image axis).
    pub nx: usize,
    /// Pixels along y (the second image axis).
    pub ny: usize,
}

impl PlaneShape {
    /// A plane of `nx` by `ny` pixels.
    #[must_use]
    pub const fn new(nx: usize, ny: usize) -> Self {
        Self { nx, ny }
    }

    /// Number of pixels.
    #[must_use]
    pub const fn len(self) -> usize {
        self.nx * self.ny
    }

    /// Whether the plane has no pixels.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Storage index of pixel `(x, y)`.
    #[must_use]
    pub const fn index(self, x: usize, y: usize) -> usize {
        x * self.ny + y
    }

    /// Pixel `[x, y]` of a storage index.
    #[must_use]
    pub const fn pixel(self, index: usize) -> [usize; 2] {
        [index / self.ny, index % self.ny]
    }

    /// The image centre `(nx/2, ny/2)`, where CASA centres PSFs and scale
    /// functions.
    #[must_use]
    pub const fn centre(self) -> [usize; 2] {
        [self.nx / 2, self.ny / 2]
    }

    /// Whether storage index `a` comes before `b` in casacore's x-fastest
    /// scan order.
    #[must_use]
    pub const fn scans_before(self, a: usize, b: usize) -> bool {
        let [ax, ay] = self.pixel(a);
        let [bx, by] = self.pixel(b);
        ay < by || (ay == by && ax < bx)
    }
}

/// The pixels a component may be placed on: the clean mask and the valid
/// model support (the primary-beam limit) together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Support {
    shape: PlaneShape,
    pixels: Vec<bool>,
    count: usize,
}

impl Support {
    /// Support from one flag per pixel, in storage order.
    ///
    /// # Panics
    ///
    /// When the flags do not cover the plane.
    #[must_use]
    pub fn new(shape: PlaneShape, pixels: Vec<bool>) -> Self {
        assert_eq!(pixels.len(), shape.len(), "support covers its plane");
        let count = pixels.iter().filter(|pixel| **pixel).count();
        Self {
            shape,
            pixels,
            count,
        }
    }

    /// Every pixel of the plane.
    #[must_use]
    pub fn full(shape: PlaneShape) -> Self {
        Self::new(shape, vec![true; shape.len()])
    }

    /// The plane this support covers.
    #[must_use]
    pub const fn shape(&self) -> PlaneShape {
        self.shape
    }

    /// Whether storage index `index` is supported.
    #[must_use]
    pub fn contains(&self, index: usize) -> bool {
        self.pixels[index]
    }

    /// The flags in storage order.
    #[must_use]
    pub fn as_slice(&self) -> &[bool] {
        &self.pixels
    }

    /// Number of supported pixels (CASA's mask sum).
    #[must_use]
    pub const fn count(&self) -> usize {
        self.count
    }

    /// Whether no pixel is supported.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// The supported pixel of largest absolute value, as the Fortran `hclean`
/// peak search finds it: a pixel replaces the best only when strictly
/// larger, so among equal magnitudes the first in x-fastest order wins.
/// NaN values are skipped ([`crate::run_plane`] refuses a nonfinite plane).
/// Returns the index and the signed value; `None` when nothing is supported.
#[must_use]
pub fn first_peak(values: &[f64], support: &Support) -> Option<(usize, f64)> {
    let shape = support.shape();
    let mut best: Option<(usize, f64)> = None;
    for (index, (&value, &supported)) in values.iter().zip(support.as_slice()).enumerate() {
        if !supported || value.is_nan() {
            continue;
        }
        let magnitude = value.abs();
        if best.is_none_or(|(at, peak)| {
            magnitude > peak.abs() || (magnitude == peak.abs() && shape.scans_before(index, at))
        }) {
            best = Some((index, value));
        }
    }
    best
}

/// casacore's `findMaxAbsMask`: the signed extreme of largest magnitude
/// over the supported pixels, taken from `minMax`. The maximum and the
/// minimum are each the first occurrence in x-fastest order, and the
/// minimum wins only when strictly larger in magnitude.
///
/// Unsupported pixels take part as zeros (casacore multiplies by the mask),
/// so with no supported pixel the result is `(0, 0.0)`.
#[must_use]
pub fn casacore_max_abs(values: &[f64], support: &Support) -> (usize, f64) {
    let shape = support.shape();
    let mut maximum = (0, f64::NEG_INFINITY);
    let mut minimum = (0, f64::INFINITY);
    for (index, (&value, &supported)) in values.iter().zip(support.as_slice()).enumerate() {
        let value = if supported { value } else { 0.0 };
        if value > maximum.1 || (value == maximum.1 && shape.scans_before(index, maximum.0)) {
            maximum = (index, value);
        }
        if value < minimum.1 || (value == minimum.1 && shape.scans_before(index, minimum.0)) {
            minimum = (index, value);
        }
    }
    if minimum.1.abs() > maximum.1.abs() {
        minimum
    } else {
        maximum
    }
}

/// Parallel version of [`casacore_max_abs`] across column strips inside the
/// current rayon pool when `lanes > 1` and `values` has at least `65_536`
/// elements, preserving the exact `scans_before` tie order.
pub(crate) fn casacore_max_abs_parallel(
    values: &[f64],
    support: &Support,
    lanes: usize,
) -> (usize, f64) {
    use rayon::prelude::*;

    let shape = support.shape();
    let active = crate::scales::active_lanes(lanes, shape.nx);
    if values.len() < 65_536 || active == 1 || shape.ny == 0 {
        return casacore_max_abs(values, support);
    }
    let block_cols = shape.nx.div_ceil(active);
    let block_len = block_cols * shape.ny;
    let block_count = shape.nx.div_ceil(block_cols);
    let support_slice = support.as_slice();
    let (maximum, minimum) = (0..block_count)
        .into_par_iter()
        .map(|block| {
            let start = block * block_len;
            let end = (start + block_len).min(values.len());
            let mut local_max = (0, f64::NEG_INFINITY);
            let mut local_min = (0, f64::INFINITY);
            for (offset, (&value, &supported)) in values[start..end]
                .iter()
                .zip(&support_slice[start..end])
                .enumerate()
            {
                let index = start + offset;
                let value = if supported { value } else { 0.0 };
                if value > local_max.1
                    || (value == local_max.1 && shape.scans_before(index, local_max.0))
                {
                    local_max = (index, value);
                }
                if value < local_min.1
                    || (value == local_min.1 && shape.scans_before(index, local_min.0))
                {
                    local_min = (index, value);
                }
            }
            (local_max, local_min)
        })
        .reduce(
            || ((0, f64::NEG_INFINITY), (0, f64::INFINITY)),
            |(max_a, min_a), (max_b, min_b)| {
                let maximum = if max_b.1 > max_a.1
                    || (max_b.1 == max_a.1 && shape.scans_before(max_b.0, max_a.0))
                {
                    max_b
                } else {
                    max_a
                };
                let minimum = if min_b.1 < min_a.1
                    || (min_b.1 == min_a.1 && shape.scans_before(min_b.0, min_a.0))
                {
                    min_b
                } else {
                    min_a
                };
                (maximum, minimum)
            },
        );
    if minimum.1.abs() > maximum.1.abs() {
        minimum
    } else {
        maximum
    }
}

/// Inclusive `[low, high]` target pixel bounds modified by
/// `crate::patch::subtract_window` for `target_shape`, `source_shape`,
/// `centre`, `at`, and `half`, or `None` when the clipped box is empty.
#[must_use]
pub(crate) fn subtract_window_bounds(
    target_shape: PlaneShape,
    source_shape: PlaneShape,
    centre: [usize; 2],
    at: [usize; 2],
    half: [usize; 2],
) -> Option<([usize; 2], [usize; 2])> {
    let axis = |at: usize, centre: usize, half: usize, target: usize, source: usize| {
        let low = at.min(half).min(centre);
        let high = target
            .saturating_sub(at)
            .min(half)
            .min(source.saturating_sub(centre));
        if low == 0 && high == 0 {
            None
        } else {
            Some((at - low, at + high - 1))
        }
    };
    let (x0, x1) = axis(at[0], centre[0], half[0], target_shape.nx, source_shape.nx)?;
    let (y0, y1) = axis(at[1], centre[1], half[1], target_shape.ny, source_shape.ny)?;
    Some(([x0, y0], [x1, y1]))
}

/// The largest absolute value over the supported pixels; zero when none is.
#[must_use]
pub fn peak_magnitude(values: &[f64], support: &Support) -> f64 {
    values
        .iter()
        .zip(support.as_slice())
        .filter(|(_, supported)| **supported)
        .fold(0.0_f64, |peak, (value, _)| peak.max(value.abs()))
}

/// The PSF peak as CASA's `MatrixCleaner::findPSFMaxAbs` finds it: the
/// largest magnitude inside the central `findBeamPatch(0, nx, ny, 4, 20)`
/// box, scanned x fastest with strictly-greater replacement. The box's
/// upper bounds are exclusive, as in casacore, and an axis no longer than
/// the patch is searched from 0 to its last pixel exclusive.
#[must_use]
pub fn psf_peak<T: Copy + Into<f64>>(psf: &[T], shape: PlaneShape) -> Option<usize> {
    let support = beam_patch(0.0, shape);
    let bounds = |extent: usize| {
        if extent > support {
            (extent / 2 - support / 2, extent / 2 + support / 2)
        } else {
            (0, extent.saturating_sub(1))
        }
    };
    let (x0, x1) = bounds(shape.nx);
    let (y0, y1) = bounds(shape.ny);
    let mut best: Option<(usize, f64)> = None;
    for y in y0..y1 {
        for x in x0..x1 {
            let index = shape.index(x, y);
            let magnitude = psf[index].into().abs();
            if best.is_none_or(|(_, peak)| magnitude > peak) {
                best = Some((index, magnitude));
            }
        }
    }
    best.map(|(index, _)| index)
}

/// `MatrixCleaner::findBeamPatch(maxScaleSize, nx, ny, 4, 20)`: the even
/// side of the PSF patch the multi-term cleaner updates within, at least
/// 80 pixels and at most the smaller image axis.
#[must_use]
pub fn beam_patch(maximum_scale_px: f64, shape: PlaneShape) -> usize {
    const PSF_BEAM: f64 = 4.0;
    const BEAMS: f64 = 20.0;
    let mut support =
        ((PSF_BEAM * PSF_BEAM + maximum_scale_px * maximum_scale_px).sqrt() * BEAMS) as usize;
    if (support as f64) < PSF_BEAM * BEAMS {
        support = (PSF_BEAM * BEAMS) as usize;
    }
    if support > shape.nx || support > shape.ny {
        support = shape.nx.min(shape.ny);
    }
    if !support.is_multiple_of(2) {
        support -= 1;
    }
    support
}

/// CASA's robust noise of one plane (`SIImageStore::calcRobustRMS` with
/// `fastnoise=True`): casacore's classical median of the supported values
/// and 1.4826 times their median absolute deviation. `None` when nothing
/// is supported.
#[must_use]
pub fn robust_noise(values: &[f64], support: &Support) -> Option<RobustNoise> {
    let mut samples = values
        .iter()
        .zip(support.as_slice())
        .filter(|(_, supported)| **supported)
        .map(|(value, _)| *value)
        .collect::<Vec<_>>();
    crate::noise::classical_noise(&mut samples)
}

/// The robust statistics of one residual plane.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RobustNoise {
    /// Median of the supported values.
    pub median: f64,
    /// 1.4826 times the median absolute deviation
    /// ([`crate::noise::CASA_MAD_TO_RMS`]).
    pub rms: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hclean_ties_go_to_the_first_pixel_in_x_fastest_order() {
        let shape = PlaneShape::new(3, 4);
        let mut values = vec![0.0; shape.len()];
        // (2, 1) precedes (0, 3) in x-fastest order although it is stored later.
        values[shape.index(0, 3)] = -2.0;
        values[shape.index(2, 1)] = 2.0;
        let support = Support::full(shape);
        assert_eq!(
            first_peak(&values, &support),
            Some((shape.index(2, 1), 2.0))
        );
        values[shape.index(1, 0)] = -2.0;
        assert_eq!(
            first_peak(&values, &support),
            Some((shape.index(1, 0), -2.0))
        );
        let masked = Support::new(
            shape,
            (0..shape.len()).map(|i| i != shape.index(1, 0)).collect(),
        );
        assert_eq!(first_peak(&values, &masked), Some((shape.index(2, 1), 2.0)));
        assert_eq!(
            first_peak(&values, &Support::new(shape, vec![false; 12])),
            None
        );
    }

    #[test]
    fn casacore_max_abs_prefers_the_maximum_on_equal_magnitude() {
        let shape = PlaneShape::new(4, 3);
        let mut values = vec![0.5; shape.len()];
        values[shape.index(0, 0)] = -3.0;
        values[shape.index(3, 2)] = 3.0;
        let support = Support::full(shape);
        assert_eq!(
            casacore_max_abs(&values, &support),
            (shape.index(3, 2), 3.0)
        );
        values[shape.index(1, 1)] = -3.5;
        assert_eq!(
            casacore_max_abs(&values, &support),
            (shape.index(1, 1), -3.5)
        );
        // Masked pixels count as zeros.
        let only_low = Support::new(shape, (0..12).map(|i| values[i] == 0.5).collect());
        assert_eq!(casacore_max_abs(&values, &only_low).1, 0.5);
        let none = Support::new(shape, vec![false; 12]);
        assert_eq!(casacore_max_abs(&values, &none), (0, 0.0));
    }

    #[test]
    fn the_psf_peak_is_searched_in_the_central_patch_with_exclusive_bounds() {
        // 100 pixels: patch 80, box 10..90 on both axes.
        let shape = PlaneShape::new(100, 100);
        let mut psf = vec![0.0; shape.len()];
        psf[shape.index(50, 50)] = 1.0;
        psf[shape.index(5, 50)] = 2.0;
        psf[shape.index(50, 90)] = 2.0;
        assert_eq!(psf_peak(&psf, shape), Some(shape.index(50, 50)));
        // An axis no longer than the patch ends one short of its last pixel.
        let small = PlaneShape::new(9, 7);
        let mut psf = vec![0.0; small.len()];
        psf[small.index(8, 3)] = 5.0;
        psf[small.index(4, 3)] = 1.0;
        assert_eq!(psf_peak(&psf, small), Some(small.index(4, 3)));
    }

    #[test]
    fn beam_patch_is_even_and_bounded_by_the_image() {
        assert_eq!(beam_patch(0.0, PlaneShape::new(512, 512)), 80);
        assert_eq!(beam_patch(10.0, PlaneShape::new(512, 512)), 214);
        assert_eq!(beam_patch(0.0, PlaneShape::new(100, 75)), 74);
        assert_eq!(beam_patch(0.0, PlaneShape::new(64, 64)), 64);
    }

    #[test]
    fn robust_noise_is_the_scaled_median_absolute_deviation_of_the_support() {
        let shape = PlaneShape::new(1, 5);
        let values = [1.0, 2.0, 3.0, 100.0, -50.0];
        let support = Support::new(shape, vec![true, true, true, false, false]);
        let noise = robust_noise(&values, &support).expect("support");
        assert_eq!(noise.median, 2.0);
        assert_eq!(noise.rms, crate::noise::CASA_MAD_TO_RMS);
        assert_eq!(
            robust_noise(&values, &Support::new(shape, vec![false; 5])),
            None
        );
    }

    #[test]
    fn casacore_max_abs_parallel_matches_serial_with_ties_and_masks() {
        let shape = PlaneShape::new(257, 260);
        let values = (0..shape.len())
            .map(|i| ((i % 97) as f64 - 48.0) * 0.25)
            .collect::<Vec<_>>();
        let support = Support::new(shape, (0..shape.len()).map(|i| i % 5 != 0).collect());
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let serial = casacore_max_abs(&values, &support);
        let parallel = pool.install(|| casacore_max_abs_parallel(&values, &support, 4));
        assert_eq!(parallel, serial);

        let all_masked = Support::new(shape, vec![false; shape.len()]);
        assert_eq!(
            pool.install(|| casacore_max_abs_parallel(&values, &all_masked, 4)),
            casacore_max_abs(&values, &all_masked)
        );
    }

    #[test]
    fn subtract_window_bounds_matches_mutated_pixels_exhaustively() {
        for (target_shape, source_shape, centre, half) in [
            (PlaneShape::new(1, 1), PlaneShape::new(1, 1), [0, 0], [0, 0]),
            (PlaneShape::new(7, 5), PlaneShape::new(6, 9), [2, 5], [3, 2]),
            (
                PlaneShape::new(13, 9),
                PlaneShape::new(13, 9),
                [10, 1],
                [6, 4],
            ),
        ] {
            let source = vec![1.0; source_shape.len()];
            for at in 0..target_shape.len() {
                let at_px = target_shape.pixel(at);
                let mut target = vec![0.0; target_shape.len()];
                crate::patch::subtract_window(
                    &mut target,
                    target_shape,
                    &source,
                    source_shape,
                    centre,
                    at_px,
                    half,
                    1.0,
                )
                .unwrap();
                let bounds =
                    subtract_window_bounds(target_shape, source_shape, centre, at_px, half);
                for x in 0..target_shape.nx {
                    for y in 0..target_shape.ny {
                        let changed = target[target_shape.index(x, y)] != 0.0;
                        let inside = bounds.is_some_and(|(lo, hi)| {
                            x >= lo[0] && x <= hi[0] && y >= lo[1] && y <= hi[1]
                        });
                        assert_eq!(
                            changed, inside,
                            "mismatch at ({x}, {y}) for target={target_shape:?} at={at_px:?}"
                        );
                    }
                }
            }
        }
    }
}
