// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{ArrayD, Complex64};
use casa_fft::{Fft2, FftError, RealFft2};
use ndarray::{Axis, IxDyn, Slice, Zip};

use casa_images::ImageError;

const MAX_FFT_SAMPLES: usize = 1 << 19;
const MIN_DIRECT_PRODUCTS: usize = 1 << 16;
const MIN_FFT_KERNEL: usize = 32;
pub(super) const MAX_PLANE_FFT_ELEMENTS: usize = 4_194_304;

pub(super) fn limit_kernel_cursor(cursor: Vec<usize>) -> Vec<usize> {
    limit_cursor(cursor, |shape| {
        shape
            .iter()
            .try_fold(1usize, |total, &length| {
                total.checked_mul(length).filter(|&n| n <= MAX_FFT_SAMPLES)
            })
            .is_some()
    })
}

pub(super) fn fast_length_even(n: usize) -> usize {
    (n.max(2)..)
        .find(|&m| {
            if !m.is_multiple_of(2) {
                return false;
            }
            let mut rest = m / 2;
            for p in [2, 3, 5, 7] {
                while rest % p == 0 {
                    rest /= p;
                }
            }
            rest == 1
        })
        .expect("an even length with small prime factors exists")
}

pub(super) struct Prepared2dKernel {
    plane: [usize; 2],
    kernel_shape: [usize; 2],
    offset: [usize; 2],
    mode: Kernel2dMode,
}

enum Kernel2dMode {
    Direct {
        weights: Vec<f64>,
    },
    Fft {
        padded: [usize; 2],
        spectrum: Vec<Complex64>,
        norm: f64,
    },
}

#[derive(Default)]
pub(super) struct Plane2dScratch {
    fft: Option<([usize; 2], RealFft2<f64>)>,
    buffer: Vec<Complex64>,
}

impl Plane2dScratch {
    fn acquire(
        &mut self,
        padded: [usize; 2],
        storage_len: usize,
    ) -> Result<(&mut RealFft2<f64>, &mut [Complex64]), ImageError> {
        let needs_new = self.fft.as_ref().is_none_or(|(shape, _)| *shape != padded);
        if needs_new {
            let transform = RealFft2::<f64>::with_threads([padded[1], padded[0]], 1)
                .map_err(fft_error)?
                .with_estimated_plan();
            self.fft = Some((padded, transform));
        }
        if self.buffer.len() < storage_len {
            self.buffer.resize(storage_len, Complex64::default());
        }
        let (_, transform) = self.fft.as_mut().expect("fft plan initialized");
        Ok((transform, &mut self.buffer[..storage_len]))
    }
}

impl Prepared2dKernel {
    pub(super) fn new(
        plane: [usize; 2],
        kernel_shape: [usize; 2],
        offset: [usize; 2],
        weights: Vec<f64>,
    ) -> Result<Option<Self>, ImageError> {
        let [nx, ny] = plane;
        let [kx, ky] = kernel_shape;
        let klen = kx.saturating_mul(ky);
        if klen <= 25 || nx.saturating_mul(ny).saturating_mul(klen) < (1 << 14) {
            return Ok(Some(Self {
                plane,
                kernel_shape,
                offset,
                mode: Kernel2dMode::Direct { weights },
            }));
        }
        let px = fast_length_even(nx.saturating_add(kx.saturating_sub(1)));
        let py = fast_length_even(ny.saturating_add(ky.saturating_sub(1)));
        if px
            .checked_mul(py)
            .is_none_or(|elems| elems > MAX_PLANE_FFT_ELEMENTS)
        {
            return Ok(None);
        }
        let mut fft = RealFft2::<f64>::with_threads([py, px], 1)
            .map_err(fft_error)?
            .with_estimated_plan();
        let mut spectrum = vec![Complex64::default(); fft.storage_len()];
        let complex_stride = px / 2 + 1;
        for j in 0..ky {
            let row = &mut spectrum[j * complex_stride..(j + 1) * complex_stride];
            let src = &weights[j * kx..(j + 1) * kx];
            for (pair, chunk) in row.iter_mut().zip(src.as_chunks::<2>().0) {
                pair.re = chunk[0];
                pair.im = chunk[1];
            }
            if !kx.is_multiple_of(2) {
                row[kx / 2].re = src[kx - 1];
            }
        }
        fft.forward(&mut spectrum).map_err(fft_error)?;
        Ok(Some(Self {
            plane,
            kernel_shape,
            offset,
            mode: Kernel2dMode::Fft {
                padded: [px, py],
                spectrum,
                norm: 1.0 / (px * py) as f64,
            },
        }))
    }

    pub(super) fn convolve_plane(
        &self,
        input: &[f64],
        output: &mut [f64],
        scratch: &mut Plane2dScratch,
    ) -> Result<(), ImageError> {
        let [nx, ny] = self.plane;
        let [ox, oy] = self.offset;
        match &self.mode {
            Kernel2dMode::Direct { weights } => {
                let [kx, ky] = self.kernel_shape;
                for j in 0..ny {
                    let kj_start = (j as isize + oy as isize + 1 - ny as isize).max(0) as usize;
                    let kj_end = ky.min(j + oy + 1);
                    let out_row = &mut output[j * nx..(j + 1) * nx];
                    for (i, slot) in out_row.iter_mut().enumerate() {
                        let ki_start = (i as isize + ox as isize + 1 - nx as isize).max(0) as usize;
                        let ki_end = kx.min(i + ox + 1);
                        let mut sum = 0.0;
                        for kj in kj_start..kj_end {
                            let in_row = &input[(j + oy - kj) * nx..];
                            let w_row = &weights[kj * kx..];
                            for ki in ki_start..ki_end {
                                sum += in_row[i + ox - ki] * w_row[ki];
                            }
                        }
                        *slot = sum;
                    }
                }
                Ok(())
            }
            Kernel2dMode::Fft {
                padded,
                spectrum,
                norm,
            } => {
                let [px, _] = *padded;
                let (fft, buf) = scratch.acquire(*padded, spectrum.len())?;
                buf.fill(Complex64::default());
                let complex_stride = px / 2 + 1;
                for j in 0..ny {
                    let row = &mut buf[j * complex_stride..(j + 1) * complex_stride];
                    let src = &input[j * nx..(j + 1) * nx];
                    for (pair, chunk) in row.iter_mut().zip(src.as_chunks::<2>().0) {
                        pair.re = chunk[0];
                        pair.im = chunk[1];
                    }
                    if !nx.is_multiple_of(2) {
                        row[nx / 2].re = src[nx - 1];
                    }
                }
                fft.forward(buf).map_err(fft_error)?;
                for (value, &weight) in buf.iter_mut().zip(spectrum) {
                    *value *= weight;
                }
                fft.inverse(buf).map_err(fft_error)?;
                let norm = *norm;
                for j in 0..ny {
                    let row = &buf[(j + oy) * complex_stride..];
                    let dst = &mut output[j * nx..(j + 1) * nx];
                    let base = ox / 2;
                    if ox.is_multiple_of(2) {
                        for (chunk, &pair) in
                            dst.as_chunks_mut::<2>().0.iter_mut().zip(&row[base..])
                        {
                            chunk[0] = pair.re * norm;
                            chunk[1] = pair.im * norm;
                        }
                        if !nx.is_multiple_of(2) {
                            dst[nx - 1] = row[base + nx / 2].re * norm;
                        }
                    } else {
                        dst[0] = row[base].im * norm;
                        let rem = nx - 1;
                        for (chunk, &pair) in dst[1..]
                            .as_chunks_mut::<2>()
                            .0
                            .iter_mut()
                            .zip(&row[base + 1..])
                        {
                            chunk[0] = pair.re * norm;
                            chunk[1] = pair.im * norm;
                        }
                        if !rem.is_multiple_of(2) {
                            dst[nx - 1] = row[base + 1 + rem / 2].re * norm;
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

pub(super) fn limit_source_cursor(
    cursor: Vec<usize>,
    stride: &[usize],
    kernel: &[usize],
) -> Vec<usize> {
    if kernel.iter().product::<usize>() < MIN_FFT_KERNEL {
        return cursor;
    }
    limit_cursor(cursor, |shape| {
        let source: Vec<_> = shape
            .iter()
            .zip(stride)
            .map(|(&length, &step)| length.div_ceil(step))
            .collect();
        fft_shapes(&source, kernel).is_some()
    })
}

fn limit_cursor(mut cursor: Vec<usize>, fits: impl Fn(&[usize]) -> bool) -> Vec<usize> {
    while !fits(&cursor) {
        let Some(width) = cursor.iter_mut().max() else {
            break;
        };
        if *width == 1 {
            break;
        }
        *width = width.div_ceil(2);
    }
    cursor
}

/// Compute a full zero-padded linear convolution of two bounded blocks.
/// A singleton kernel axis is a batch axis and is not transformed.
pub(super) fn convolve_block(
    source: &ArrayD<f64>,
    kernel: &ArrayD<f64>,
) -> Result<Option<ArrayD<f64>>, ImageError> {
    if kernel.len() < MIN_FFT_KERNEL
        || source.len().saturating_mul(kernel.len()) < MIN_DIRECT_PRODUCTS
    {
        return Ok(None);
    }
    let Some(shapes) = fft_shapes(source.shape(), kernel.shape()) else {
        return Ok(None);
    };
    let BlockShapes {
        convolution,
        grid,
        kernel: kernel_grid,
        axes,
    } = shapes;
    if axes.iter().all(|&axis| source.shape()[axis] == 1) {
        return Ok(None);
    }

    let mut transformed_source = ArrayD::zeros(IxDyn(&grid));
    let mut transformed_kernel = ArrayD::zeros(IxDyn(&kernel_grid));
    embed(&mut transformed_source, source.view());
    let mut weights = kernel.view();
    for axis in kernel.ndim()..source.ndim() {
        weights = weights.insert_axis(Axis(axis));
    }
    embed(&mut transformed_kernel, weights);
    let mut plan = BlockTransform::new(&axes, &grid)?;
    plan.apply(&mut transformed_source, false)?;
    plan.apply(&mut transformed_kernel, false)?;
    let transfer = transformed_kernel
        .broadcast(IxDyn(&grid))
        .expect("kernel grid fits");
    Zip::from(&mut transformed_source)
        .and(transfer)
        .for_each(|value, &weight| *value *= weight);
    plan.apply(&mut transformed_source, true)?;
    let elements = axes.iter().map(|&i| grid[i]).product::<usize>() as f64;
    let answer = transformed_source
        .slice_each_axis(|axis| Slice::from(..convolution[axis.axis.index()]))
        .mapv(|value| value.re / elements);
    Ok(Some(answer))
}

struct BlockShapes {
    convolution: Vec<usize>,
    grid: Vec<usize>,
    kernel: Vec<usize>,
    axes: Vec<usize>,
}

fn fft_shapes(source: &[usize], kernel: &[usize]) -> Option<BlockShapes> {
    let mut convolution = source.to_vec();
    let mut grid = convolution.clone();
    let mut kernel_grid = vec![1; source.len()];
    let mut axes = Vec::new();
    for (axis, &width) in kernel.iter().enumerate() {
        if width > 1 {
            convolution[axis] = convolution[axis].checked_add(width - 1)?;
            let length = convolution[axis].checked_next_power_of_two()?;
            grid[axis] = length;
            kernel_grid[axis] = length;
            axes.push(axis);
        }
    }
    grid.iter().try_fold(1usize, |total, &length| {
        total.checked_mul(length).filter(|&n| n <= MAX_FFT_SAMPLES)
    })?;
    Some(BlockShapes {
        convolution,
        grid,
        kernel: kernel_grid,
        axes,
    })
}

fn embed(target: &mut ArrayD<Complex64>, input: ndarray::ArrayViewD<'_, f64>) {
    let destination =
        target.slice_each_axis_mut(|axis| Slice::from(..input.shape()[axis.axis.index()]));
    Zip::from(destination)
        .and(input)
        .for_each(|value, &pixel| *value = Complex64::new(pixel, 0.0));
}

fn fft_error(error: FftError) -> ImageError {
    ImageError::InvalidMetadata(format!("convolve FFT: {error}"))
}

struct BlockTransform {
    transforms: Vec<(Axis, Fft2<f64>)>,
    line: Vec<Complex64>,
}

impl BlockTransform {
    fn new(axes: &[usize], shape: &[usize]) -> Result<Self, ImageError> {
        let transforms = axes
            .iter()
            .map(|&axis| {
                let transform = Fft2::with_threads([1, shape[axis]], 1)
                    .map_err(fft_error)?
                    .with_estimated_plan();
                Ok((Axis(axis), transform))
            })
            .collect::<Result<Vec<_>, ImageError>>()?;
        let longest = axes
            .iter()
            .map(|&axis| shape[axis])
            .max()
            .expect("active axes");
        Ok(Self {
            transforms,
            line: vec![Complex64::default(); longest],
        })
    }

    fn apply(&mut self, grid: &mut ArrayD<Complex64>, inverse: bool) -> Result<(), ImageError> {
        for (axis, transform) in &mut self.transforms {
            for mut lane in grid.lanes_mut(*axis) {
                if let Some(values) = lane.as_slice_mut() {
                    transform.transform(values, inverse).map_err(fft_error)?;
                } else {
                    let line = &mut self.line[..lane.len()];
                    for (buffered, &value) in line.iter_mut().zip(&lane) {
                        *buffered = value;
                    }
                    transform.transform(line, inverse).map_err(fft_error)?;
                    for (value, &buffered) in lane.iter_mut().zip(line.iter()) {
                        *value = buffered;
                    }
                }
            }
        }
        Ok(())
    }
}
