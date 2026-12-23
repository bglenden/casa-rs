// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's multiscale scale functions and the plane transforms that convolve
//! with them (`MatrixCleaner::makeScale`, `spheroidal`, `makePsfScales`).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use casa_fft::RealFft2;
use num_complex::Complex64;

use crate::Error;
use crate::plane::{PlaneShape, Support};

/// Conservative per-lane bookkeeping charge (rayon `in_place_scope` job handle,
/// local result vector header, [`PlaneFft`] wrapper, and plan cache slot) when
/// scale or term convolutions fan out across `lanes > 1`.
pub(crate) const LANE_OVERHEAD_BYTES: u64 = 2048;

/// Concurrent lane count bounded by `requested`, `jobs`, and the current rayon
/// pool's worker count (never spawning onto rayon's global pool).
pub(crate) fn active_lanes(requested: usize, jobs: usize) -> usize {
    if requested <= 1 || jobs <= 1 || rayon::current_thread_index().is_none() {
        1
    } else {
        requested.min(jobs).min(rayon::current_num_threads()).max(1)
    }
}

/// Run `jobs` work items across up to `lanes` concurrent workers of the current
/// rayon pool (or inline when `active_lanes == 1`), returning outputs in `0..jobs`
/// order while bounding live lane states at `active_lanes`.
pub(crate) fn run_lanes<S, T, Init, F>(
    lanes: usize,
    jobs: usize,
    init: Init,
    work: F,
) -> Result<Vec<T>, Error>
where
    S: Send,
    T: Send,
    Init: Fn() -> Result<S, Error> + Sync,
    F: Fn(&mut S, usize) -> Result<T, Error> + Sync,
{
    if jobs == 0 {
        return Ok(Vec::new());
    }
    let active = active_lanes(lanes, jobs);
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let run_lane = || -> Result<Vec<(usize, T)>, Error> {
        let mut state = init()?;
        let mut local = Vec::new();
        loop {
            if failed.load(Ordering::Relaxed) {
                break;
            }
            let job = next.fetch_add(1, Ordering::Relaxed);
            if job >= jobs {
                break;
            }
            match work(&mut state, job) {
                Ok(value) => local.push((job, value)),
                Err(error) => {
                    failed.store(true, Ordering::Relaxed);
                    return Err(error);
                }
            }
        }
        Ok(local)
    };
    let mut lane_results: Vec<Result<Vec<(usize, T)>, Error>> =
        (0..active).map(|_| Ok(Vec::new())).collect();
    if active == 1 {
        lane_results[0] = run_lane();
    } else {
        let (first, rest) = lane_results.split_first_mut().expect("active >= 2");
        rayon::in_place_scope(|scope| {
            for slot in rest {
                scope.spawn(|_| *slot = run_lane());
            }
            *first = run_lane();
        });
    }
    if active == 1 {
        return Ok(lane_results
            .into_iter()
            .next()
            .expect("single lane")?
            .into_iter()
            .map(|(_, value)| value)
            .collect());
    }
    let mut pairs = Vec::with_capacity(jobs);
    for lane in lane_results {
        pairs.extend(lane?);
    }
    pairs.sort_unstable_by_key(|(job, _)| *job);
    Ok(pairs.into_iter().map(|(_, value)| value).collect())
}

/// Heap bytes of one `f64` plane of `shape`.
pub(crate) const fn plane_bytes(shape: PlaneShape) -> u64 {
    (shape.len() * size_of::<f64>()) as u64
}

/// Heap bytes of one half spectrum of `shape` ([`PlaneFft::forward`]).
pub(crate) const fn spectrum_bytes(shape: PlaneShape) -> u64 {
    match RealFft2::<f64>::spectrum_len([shape.nx, shape.ny]) {
        Some(len) => (len * size_of::<Complex64>()) as u64,
        None => u64::MAX,
    }
}

/// Plan storage outside the shared cache, including oversized single-thread plans.
pub(crate) const fn owned_plan_bytes(shape: PlaneShape, threads: usize) -> u64 {
    casa_fft::uncached_plan_bytes([shape.nx, shape.ny], threads) as u64
}

/// Heap bytes planning the half-spectrum transform of `shape` holds while
/// FFTW plans it ([`casa_fft::planning_bytes`]).
pub(crate) const fn planning_bytes(shape: PlaneShape) -> u64 {
    match RealFft2::<f64>::spectrum_len([shape.nx, shape.ny]) {
        Some(len) => casa_fft::planning_bytes::<f64>(len),
        None => u64::MAX,
    }
}

/// Heap bytes one [`ScaleBank::convolve`] holds while it runs: the product
/// spectrum, then the plane it returns.
pub(crate) const fn convolve_bytes(shape: PlaneShape) -> u64 {
    spectrum_bytes(shape) + plane_bytes(shape)
}

/// Real two-dimensional transforms of one plane shape, in double precision
/// on `threads` FFTW threads. Threaded transforms own their plans, outside
/// the process cache ([`owned_plan_bytes`]).
pub(crate) struct PlaneFft {
    shape: PlaneShape,
    fft: RealFft2<f64>,
}

impl PlaneFft {
    pub(crate) fn new(shape: PlaneShape, threads: usize) -> Result<Self, Error> {
        let fft = RealFft2::with_threads([shape.nx, shape.ny], threads.max(1))?;
        Ok(Self {
            shape,
            fft: if threads > 1 {
                fft.with_owned_plan()
            } else {
                fft
            },
        })
    }

    /// Half-spectrum storage length in complex bins.
    pub(crate) fn storage_len(&self) -> usize {
        self.fft.storage_len()
    }

    /// The half spectrum of `plane`.
    pub(crate) fn forward(&mut self, plane: &[f64]) -> Result<Vec<Complex64>, Error> {
        let mut storage = vec![Complex64::default(); self.fft.storage_len()];
        let stride = self.fft.real_row_stride();
        let real: &mut [f64] = bytemuck::cast_slice_mut(&mut storage);
        for x in 0..self.shape.nx {
            real[x * stride..][..self.shape.ny]
                .copy_from_slice(&plane[x * self.shape.ny..][..self.shape.ny]);
        }
        self.fft.forward(&mut storage)?;
        Ok(storage)
    }

    /// The half spectrum of one [`crate::solver::Delta`] term, writing sparse
    /// entries directly into the transform buffer without allocating a full
    /// dense `f64` plane.
    pub(crate) fn forward_delta(
        &mut self,
        delta: &crate::solver::Delta,
        term: usize,
    ) -> Result<Vec<Complex64>, Error> {
        if let Some(dense) = delta.as_dense(term, self.shape.len()) {
            return self.forward(dense);
        }
        let mut storage = vec![Complex64::default(); self.fft.storage_len()];
        let stride = self.fft.real_row_stride();
        let real: &mut [f64] = bytemuck::cast_slice_mut(&mut storage);
        for (index, flux) in delta.term(term) {
            let [x, y] = self.shape.pixel(index);
            real[x * stride + y] = flux;
        }
        self.fft.forward(&mut storage)?;
        Ok(storage)
    }

    /// The half spectrum of `plane` circularly shifted so `origin` sits at
    /// `[0, 0]`, without allocating a separate shifted `f64` plane.
    pub(crate) fn forward_centered(
        &mut self,
        plane: &[f64],
        origin: [usize; 2],
    ) -> Result<Vec<Complex64>, Error> {
        let mut storage = vec![Complex64::default(); self.fft.storage_len()];
        let stride = self.fft.real_row_stride();
        let real: &mut [f64] = bytemuck::cast_slice_mut(&mut storage);
        let [px, py] = origin;
        for dx in 0..self.shape.nx {
            let sx = (px + dx) % self.shape.nx;
            let src_row = &plane[sx * self.shape.ny..][..self.shape.ny];
            let dst_row = &mut real[dx * stride..][..self.shape.ny];
            let tail = self.shape.ny - py;
            dst_row[..tail].copy_from_slice(&src_row[py..]);
            dst_row[tail..].copy_from_slice(&src_row[..py]);
        }
        self.fft.forward(&mut storage)?;
        Ok(storage)
    }

    /// Invert `spectrum` in place and inspect the padded real scalar plane
    /// `(real, stride, norm)` without allocating a full-plane `Vec<f64>`.
    pub(crate) fn inverse_real<R>(
        &mut self,
        mut spectrum: Vec<Complex64>,
        f: impl FnOnce(&[f64], usize, f64) -> R,
    ) -> Result<R, Error> {
        self.fft.inverse(&mut spectrum)?;
        let stride = self.fft.real_row_stride();
        let scale = 1.0 / self.shape.len() as f64;
        let real: &[f64] = bytemuck::cast_slice(&spectrum);
        Ok(f(real, stride, scale))
    }

    /// The plane of a half spectrum, normalised by the pixel count.
    pub(crate) fn inverse(&mut self, spectrum: Vec<Complex64>) -> Result<Vec<f64>, Error> {
        let shape = self.shape;
        self.inverse_real(spectrum, |real, stride, scale| {
            let mut plane = vec![0.0; shape.len()];
            for x in 0..shape.nx {
                for (value, &sample) in plane[x * shape.ny..][..shape.ny]
                    .iter_mut()
                    .zip(&real[x * stride..][..shape.ny])
                {
                    *value = sample * scale;
                }
            }
            plane
        })
    }
}

/// `MatrixCleaner::spheroidal`: the rational approximation to the
/// prolate spheroidal function the scales are tapered by.
#[must_use]
pub fn spheroidal(nu: f64) -> f64 {
    if nu <= 0.0 {
        return 1.0;
    }
    if nu >= 1.0 {
        return 0.0;
    }
    let (p, q, end) = if nu < 0.75 {
        (
            [
                8.203343e-2,
                -3.644705e-1,
                6.278660e-1,
                -5.335581e-1,
                2.312756e-1,
            ],
            [1.0, 8.212018e-1, 2.078043e-1],
            0.75,
        )
    } else {
        (
            [
                4.028559e-3,
                -3.697768e-2,
                1.021332e-1,
                -1.201436e-1,
                6.412774e-2,
            ],
            [1.0, 9.599102e-1, 2.918724e-1],
            1.0,
        )
    };
    let delta = nu * nu - end * end;
    let top = p
        .iter()
        .rev()
        .fold(0.0, |sum, coefficient| sum * delta + coefficient);
    let bottom = q
        .iter()
        .rev()
        .fold(0.0, |sum, coefficient| sum * delta + coefficient);
    if bottom == 0.0 { 0.0 } else { top / bottom }
}

/// One scale function: `(1 − r²)·spheroidal(r)` inside radius `size`
/// pixels, normalised to unit sum, as its nonzero offsets from the centre.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ScaleFunction {
    /// The scale size in pixels.
    pub(crate) size: f64,
    /// `(dx, dy, value)` of every nonzero sample.
    pub(crate) samples: Vec<(isize, isize, f64)>,
}

impl ScaleFunction {
    /// `MatrixCleaner::makeScale` centred at `centre` of `shape`: a delta for
    /// size 0, otherwise the tapered disc sampled within the plane.
    pub(crate) fn new(size: f64, shape: PlaneShape) -> Self {
        let [cx, cy] = shape.centre();
        if size == 0.0 {
            return Self {
                size,
                samples: vec![(0, 0, 1.0)],
            };
        }
        let low = |centre: usize| ((centre as f64 - size) as isize).max(0);
        let high = |centre: usize, extent: usize| {
            ((centre as f64 + size) as isize).min(extent as isize - 1)
        };
        let mut samples = Vec::new();
        let mut volume = 0.0;
        for y in low(cy)..=high(cy, shape.ny) {
            let y_part = ((cy as f64 - y as f64) / size).powi(2);
            for x in low(cx)..=high(cx, shape.nx) {
                let r2 = y_part + ((cx as f64 - x as f64) / size).powi(2);
                if r2 < 1.0 {
                    let value = (1.0 - r2) * spheroidal(r2.max(0.0).sqrt());
                    volume += value;
                    samples.push((x - cx as isize, y - cy as isize, value));
                }
            }
        }
        for sample in &mut samples {
            sample.2 /= volume;
        }
        samples.retain(|sample| sample.2 != 0.0);
        Self { size, samples }
    }

    /// The function as a plane centred at the origin, wrapping negative
    /// offsets, so that a product of transforms is a centred convolution.
    fn wrapped(&self, shape: PlaneShape) -> Vec<f64> {
        let mut plane = vec![0.0; shape.len()];
        for &(dx, dy, value) in &self.samples {
            let x = dx.rem_euclid(shape.nx as isize) as usize;
            let y = dy.rem_euclid(shape.ny as isize) as usize;
            plane[shape.index(x, y)] += value;
        }
        plane
    }
}

/// The scales of one solve with their transforms and small-scale biases.
pub(crate) struct ScaleBank {
    shape: PlaneShape,
    pub(crate) functions: Vec<ScaleFunction>,
    pub(crate) bias: Vec<f64>,
    transforms: Vec<Vec<Complex64>>,
    pub(crate) fft: PlaneFft,
}

impl ScaleBank {
    /// Heap bytes a bank of `sizes` on `shape` with transforms on
    /// `fft_threads` threads and up to `convolution_lanes` concurrent FFT
    /// lanes holds: each scale's spectrum and samples, owned plans when
    /// threaded ([`owned_plan_bytes`]), one wrapped plane per active lane,
    /// planning workspace, and lane bookkeeping.
    pub(crate) fn bytes(
        sizes: &[f64],
        shape: PlaneShape,
        fft_threads: usize,
        convolution_lanes: usize,
    ) -> u64 {
        let lanes = convolution_lanes.max(1);
        let active = lanes.min(sizes.len()).max(1) as u64;
        let lane_extra = if lanes > 1 && sizes.len() > 1 {
            active * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        Self::resident_bytes(sizes, shape)
            + owned_plan_bytes(shape, fft_threads)
            + active * plane_bytes(shape)
            + spectrum_bytes(shape)
            + planning_bytes(shape)
            + lane_extra
    }

    /// Heap bytes a built bank of `sizes` on `shape` keeps: each scale's
    /// spectrum and samples.
    pub(crate) fn resident_bytes(sizes: &[f64], shape: PlaneShape) -> u64 {
        let samples = sizes
            .iter()
            .map(|&size| {
                let count = Self::scale_cells(size, shape).next_power_of_two();
                (count * size_of::<(isize, isize, f64)>()) as u64
            })
            .sum::<u64>();
        sizes.len() as u64 * spectrum_bytes(shape) + samples
    }

    /// Samples one scale function of `size` pixels has at most on `shape`:
    /// the disc's bounding square, as [`ScaleFunction::new`] scans it.
    fn scale_cells(size: f64, shape: PlaneShape) -> usize {
        let side = 2 * size as usize + 3;
        (side * side).min(shape.len())
    }

    /// Pixels a component of any of `sizes` covers at most on `shape`.
    pub(crate) fn support_cells(sizes: &[f64], shape: PlaneShape) -> usize {
        sizes
            .iter()
            .map(|&size| Self::scale_cells(size, shape))
            .max()
            .unwrap_or(1)
    }

    /// Heap bytes [`Self::masks`] holds while it runs for `scales` scales
    /// across up to `convolution_lanes`, besides the masks it returns.
    pub(crate) fn masks_bytes(shape: PlaneShape, scales: usize, convolution_lanes: usize) -> u64 {
        let lanes = convolution_lanes.max(1);
        let active = lanes.min(scales).max(1) as u64;
        if lanes > 1 && scales > 1 {
            (plane_bytes(shape) + spectrum_bytes(shape) + planning_bytes(shape))
                .max((1 + active) * spectrum_bytes(shape) + active * LANE_OVERHEAD_BYTES)
        } else {
            plane_bytes(shape) + spectrum_bytes(shape) + convolve_bytes(shape)
        }
    }

    /// The scales `sizes` (ascending) with CASA's bias
    /// `1 − bias·size/largest` (1 for a single scale); `small_scale_bias`
    /// is clamped to [−1, 1] as `SDAlgorithmMSClean` does. Single-FFT stages run
    /// on `fft_threads` threads; independent scale transforms use up to
    /// `convolution_lanes` concurrent workers when inside a rayon pool.
    pub(crate) fn new(
        sizes: &[f64],
        small_scale_bias: f64,
        shape: PlaneShape,
        fft_threads: usize,
        convolution_lanes: usize,
    ) -> Result<Self, Error> {
        let small_scale_bias = small_scale_bias.clamp(-1.0, 1.0);
        let largest = sizes.last().copied().unwrap_or(0.0);
        let bias = sizes
            .iter()
            .map(|size| {
                if sizes.len() > 1 {
                    1.0 - small_scale_bias * size / largest
                } else {
                    1.0
                }
            })
            .collect();
        let functions = sizes
            .iter()
            .map(|&size| ScaleFunction::new(size, shape))
            .collect::<Vec<_>>();
        // Reuse the cached single-thread plan warmed by concurrent lanes instead
        // of paying a second FFTW_MEASURE pass for lone single-FFT stages.
        let single_fft_threads = if active_lanes(convolution_lanes, functions.len()) > 1 {
            1
        } else {
            fft_threads
        };
        let mut fft = PlaneFft::new(shape, single_fft_threads)?;
        let transforms = if active_lanes(convolution_lanes, functions.len()) > 1 {
            run_lanes(
                convolution_lanes,
                functions.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, scale| {
                    let wrapped = functions[scale].wrapped(shape);
                    lane_fft.forward(&wrapped)
                },
            )?
        } else {
            functions
                .iter()
                .map(|function| fft.forward(&function.wrapped(shape)))
                .collect::<Result<Vec<_>, _>>()?
        };
        Ok(Self {
            shape,
            functions,
            bias,
            transforms,
            fft,
        })
    }

    /// Number of scales.
    pub(crate) fn len(&self) -> usize {
        self.functions.len()
    }

    /// Convolve `spectrum` with `scales` on caller-owned `fft`, invoking `f`
    /// with the padded inverse real slice `(real, stride, norm)`.
    pub(crate) fn convolve_real<R>(
        &self,
        fft: &mut PlaneFft,
        spectrum: &[Complex64],
        scales: &[usize],
        f: impl FnOnce(&[f64], usize, f64) -> R,
    ) -> Result<R, Error> {
        convolve_transforms_real(&self.transforms, fft, spectrum, scales, f)
    }

    /// Convolve `spectrum` with `scales` on caller-owned `fft`, returning an
    /// unpadded `Vec<f64>` plane.
    pub(crate) fn convolve_with(
        &self,
        fft: &mut PlaneFft,
        spectrum: &[Complex64],
        scales: &[usize],
    ) -> Result<Vec<f64>, Error> {
        let shape = self.shape;
        self.convolve_real(fft, spectrum, scales, |real, stride, scale| {
            let mut plane = vec![0.0; shape.len()];
            for x in 0..shape.nx {
                for (value, &sample) in plane[x * shape.ny..][..shape.ny]
                    .iter_mut()
                    .zip(&real[x * stride..][..shape.ny])
                {
                    *value = sample * scale;
                }
            }
            plane
        })
    }

    /// `spectrum` times the transforms of the listed scales, invoking `f` with
    /// `(real, stride, norm)` without allocating a full-plane `Vec<f64>`.
    pub(crate) fn convolve_self_real<R>(
        &mut self,
        spectrum: &[Complex64],
        scales: &[usize],
        f: impl FnOnce(&[f64], usize, f64) -> R,
    ) -> Result<R, Error> {
        convolve_transforms_real(&self.transforms, &mut self.fft, spectrum, scales, f)
    }

    /// `spectrum` times the transforms of the listed scales, back in the
    /// image domain: the centred circular convolution with each.
    pub(crate) fn convolve(
        &mut self,
        spectrum: &[Complex64],
        scales: &[usize],
    ) -> Result<Vec<f64>, Error> {
        let shape = self.shape;
        self.convolve_self_real(spectrum, scales, |real, stride, scale| {
            let mut plane = vec![0.0; shape.len()];
            for x in 0..shape.nx {
                for (value, &sample) in plane[x * shape.ny..][..shape.ny]
                    .iter_mut()
                    .zip(&real[x * stride..][..shape.ny])
                {
                    *value = sample * scale;
                }
            }
            plane
        })
    }

    /// The support convolved with each scale, above `threshold`, with the
    /// `border(size)` pixels at every edge removed (`makeScaleMasks`,
    /// `setupUserMask`). `skip_point_border` keeps the edge of the point
    /// scale, as the multi-term cleaner does.
    pub(crate) fn masks(
        &mut self,
        support: &Support,
        threshold: f64,
        skip_point_border: bool,
        convolution_lanes: usize,
    ) -> Result<Vec<Support>, Error> {
        let shape = self.shape;
        let plane = support
            .as_slice()
            .iter()
            .map(|supported| f64::from(u8::from(*supported)))
            .collect::<Vec<_>>();
        let spectrum = self.fft.forward(&plane)?;
        drop(plane);
        if active_lanes(convolution_lanes, self.len()) > 1 {
            run_lanes(
                convolution_lanes,
                self.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, scale| {
                    threshold_scale_mask(
                        shape,
                        &self.transforms,
                        &self.functions,
                        lane_fft,
                        &spectrum,
                        scale,
                        threshold,
                        skip_point_border,
                    )
                },
            )
        } else {
            (0..self.len())
                .map(|scale| {
                    threshold_scale_mask(
                        shape,
                        &self.transforms,
                        &self.functions,
                        &mut self.fft,
                        &spectrum,
                        scale,
                        threshold,
                        skip_point_border,
                    )
                })
                .collect()
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn threshold_scale_mask(
    shape: PlaneShape,
    transforms: &[Vec<Complex64>],
    functions: &[ScaleFunction],
    fft: &mut PlaneFft,
    spectrum: &[Complex64],
    scale: usize,
    threshold: f64,
    skip_point_border: bool,
) -> Result<Support, Error> {
    let border = if skip_point_border && scale == 0 {
        None
    } else {
        Some((functions[scale].size * 1.5) as usize)
    };
    convolve_transforms_real(transforms, fft, spectrum, &[scale], |real, stride, norm| {
        let mut pixels = vec![false; shape.len()];
        for x in 0..shape.nx {
            let x_inside = border.is_none_or(|b| x > b && x + b + 1 < shape.nx);
            if !x_inside {
                continue;
            }
            let out_row = &mut pixels[x * shape.ny..][..shape.ny];
            let real_row = &real[x * stride..][..shape.ny];
            for (y, (dst, &sample)) in out_row.iter_mut().zip(real_row).enumerate() {
                let y_inside = border.is_none_or(|b| y > b && y + b + 1 < shape.ny);
                *dst = y_inside && sample * norm > threshold;
            }
        }
        Support::new(shape, pixels)
    })
}

fn convolve_transforms_real<R>(
    transforms: &[Vec<Complex64>],
    fft: &mut PlaneFft,
    spectrum: &[Complex64],
    scales: &[usize],
    f: impl FnOnce(&[f64], usize, f64) -> R,
) -> Result<R, Error> {
    let mut product = spectrum.to_vec();
    for &scale in scales {
        for (value, kernel) in product.iter_mut().zip(&transforms[scale]) {
            *value *= kernel;
        }
    }
    fft.inverse_real(product, f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_functions_have_unit_sum_and_the_casa_radius() {
        let shape = PlaneShape::new(64, 48);
        for size in [0.0, 1.5, 6.0, 10.0] {
            let function = ScaleFunction::new(size, shape);
            let sum = function.samples.iter().map(|sample| sample.2).sum::<f64>();
            assert!((sum - 1.0).abs() < 1e-12, "size {size}: sum {sum}");
            assert!(
                function
                    .samples
                    .iter()
                    .all(|&(dx, dy, _)| ((dx * dx + dy * dy) as f64) < size * size || size == 0.0)
            );
        }
        assert_eq!(spheroidal(0.0), 1.0);
        assert_eq!(spheroidal(1.0), 0.0);
        // Continuous across the 0.75 break.
        assert!((spheroidal(0.749_999_9) - spheroidal(0.75)).abs() < 1e-5);
    }

    /// Transform products are centred convolutions: a delta convolved with a
    /// scale is the scale centred on the delta, wrapping at the edges.
    #[test]
    fn convolution_is_centred_and_circular() {
        let shape = PlaneShape::new(15, 12);
        let mut bank = ScaleBank::new(&[0.0, 3.0], 0.6, shape, 1, 1).unwrap();
        assert_eq!(bank.bias, vec![1.0, 0.4]);
        let mut delta = vec![0.0; shape.len()];
        delta[shape.index(1, 10)] = 2.0;
        let spectrum = bank.fft.forward(&delta).unwrap();
        let convolved = bank.convolve(&spectrum, &[1]).unwrap();
        let mut expected = vec![0.0; shape.len()];
        for &(dx, dy, value) in &bank.functions[1].samples {
            let x = (1 + dx).rem_euclid(15) as usize;
            let y = (10 + dy).rem_euclid(12) as usize;
            expected[shape.index(x, y)] += 2.0 * value;
        }
        for (a, e) in convolved.iter().zip(&expected) {
            assert!((a - e).abs() < 1e-12);
        }
    }

    #[test]
    fn scale_masks_drop_the_border_and_partial_overlaps() {
        let shape = PlaneShape::new(32, 32);
        let mut bank = ScaleBank::new(&[0.0, 4.0], 0.0, shape, 1, 1).unwrap();
        let support = Support::new(
            shape,
            (0..shape.len())
                .map(|index| {
                    let [x, y] = shape.pixel(index);
                    (8..24).contains(&x) && (8..24).contains(&y)
                })
                .collect(),
        );
        let masks = bank.masks(&support, 0.9, false, 1).unwrap();
        // The point scale keeps the box; a full-image support loses its ring.
        assert_eq!(masks[0], support);
        let full = bank.masks(&Support::full(shape), 0.9, false, 1).unwrap();
        assert!(!full[0].contains(shape.index(0, 5)) && full[0].contains(shape.index(1, 1)));
        assert!(bank.masks(&Support::full(shape), 0.1, true, 1).unwrap()[0].contains(0));
        // The 4-pixel scale needs 90% of its weight inside the box.
        assert!(masks[1].contains(shape.index(16, 16)));
        assert!(!masks[1].contains(shape.index(8, 16)));
        assert!(masks[1].count() < support.count());
    }

    #[test]
    fn concurrent_scale_bank_and_masks_match_serial() {
        let shape = PlaneShape::new(45, 38);
        let scales = [0.0, 2.5, 5.0, 8.0];
        let support = Support::new(
            shape,
            (0..shape.len())
                .map(|index| {
                    let [x, y] = shape.pixel(index);
                    (6..39).contains(&x) && (5..33).contains(&y)
                })
                .collect(),
        );
        let mut serial_bank = ScaleBank::new(&scales, 0.6, shape, 1, 1).unwrap();
        let serial_masks = serial_bank.masks(&support, 0.4, false, 1).unwrap();

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let (par_transforms, par_masks) = pool.install(|| {
            let mut par_bank = ScaleBank::new(&scales, 0.6, shape, 1, 4).unwrap();
            let par_masks = par_bank.masks(&support, 0.4, false, 4).unwrap();
            (par_bank.transforms, par_masks)
        });
        assert_eq!(serial_bank.transforms, par_transforms);
        assert_eq!(serial_masks, par_masks);
    }

    #[test]
    fn run_lanes_preserves_order_and_propagates_errors() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let values = pool
            .install(|| run_lanes(4, 19, || Ok(10_usize), |bias, job| Ok(*bias + job * 3)))
            .unwrap();
        assert_eq!(values, (0..19).map(|j| 10 + j * 3).collect::<Vec<_>>());

        let failed = pool.install(|| {
            run_lanes(
                4,
                16,
                || Ok(()),
                |(), job| {
                    if job == 7 {
                        Err(Error::NonFinite)
                    } else {
                        Ok(job)
                    }
                },
            )
        });
        assert_eq!(failed, Err(Error::NonFinite));
    }
}
