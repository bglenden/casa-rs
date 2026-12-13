// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish contribution to the shared cube major cycle.
use crate::{ApplicationError, ApplicationRuntime};
use casa_coordinates::{CoordinateModel, CoordinateSystem, CoordinateType, StokesType};
use casa_imageanalysis::{
    FeatherOptions, feather_plane,
    regrid::{RegridTemplate, regrid},
};
use casa_images::{GaussianBeam, PagedImage, SubImage, resample::RegridMethod};
use casa_imaging_deconvolution::{DEFAULT_PSF_FIT_CUTOFF, ModelGeneration, PassImages};
use casa_imaging_model::CompiledProblem;
use casa_imaging_products::{RestoringBeam, fft_convolve, fit_restoring_beam, gaussian_beam_image};
use casa_imaging_runtime::{OwnerBytes, Reservation};
use std::path::PathBuf;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Inputs {
    pub image: PathBuf,
    pub psf: Option<PathBuf>,
    pub joint: bool,
    pub diameter: f32,
    pub gain: f32,
}

pub(crate) struct Cube {
    planes: Vec<Plane>,
    coordinates: CoordinateSystem,
    cell: [f64; 2],
    options: Option<FeatherOptions>,
    cutoff: f32,
    mask_dish: bool,
    _charge: Reservation,
}
struct Plane {
    observed: Vec<f32>,
    psf: Vec<f32>,
    low: GaussianBeam,
    high: Option<GaussianBeam>,
    sum: f32,
    sensitivity: Option<Vec<f32>>,
    empty: bool,
}

// CASA extracts Stokes I before direction-only regridding.
fn stokes_i(
    image: &PagedImage<f32>,
) -> Result<(SubImage<'_, f32, PagedImage<f32>>, usize), ApplicationError> {
    let coords = image.coordinates();
    let axis = coords
        .find_coordinate(CoordinateType::Stokes)
        .ok_or("missing single-dish Stokes axis")?;
    if coords.coordinate_pixel_axes(axis).as_deref() != Some(&[Some(2)]) {
        return Err("SDINT expects Stokes on pixel axis 2 (#2750)".into());
    }
    let CoordinateModel::Stokes(stokes) = coords.coordinate(axis) else {
        return Err("invalid Stokes axis".into());
    };
    let i = stokes
        .stokes()
        .iter()
        .position(|s| *s == StokesType::I)
        .ok_or("missing single-dish Stokes I")?;
    let mut shape = image.shape().to_vec();
    shape[2] = 1;
    Ok((SubImage::new(image, vec![0, 0, i, 0], shape)?, i))
}

impl Cube {
    pub(crate) fn prepare(
        input: Inputs,
        problem: &CompiledProblem,
        coords: &CoordinateSystem,
        runtime: &ApplicationRuntime,
    ) -> Result<Box<Self>, ApplicationError> {
        let domain = &problem.geometry().domains()[0];
        let shape = domain.shape().pixels();
        let [nx, ny] = shape;
        let channels = problem.geometry().spectral().output_channels();
        let cell = domain.direction().increment_rad();
        let image = PagedImage::<f32>::open_with_cache(input.image, 1 << 20)?;
        let psf = input
            .psf
            .map(|p| PagedImage::<f32>::open_with_cache(p, 1 << 20))
            .transpose()?;
        let template = RegridTemplate {
            coordinates: coords.clone(),
            shape: vec![nx, ny, 1, channels],
        };
        let mut source = 0usize;
        for im in std::iter::once(&image).chain(psf.iter()) {
            let dims = im.shape();
            if dims.len() != 4 || dims[2] == 0 || dims[3] != channels {
                return Err("SDINT requires matching Stokes I cube grids (#2750)".into());
            }
            source = source.max(dims[0] * dims[1]);
        }
        let beams = image.image_info()?.beam_set;
        if beams.is_empty()
            || (beams.n_channels() != 1 && beams.n_channels() != channels)
            || (beams.n_stokes() != 1 && beams.n_stokes() != image.shape()[2])
        {
            return Err("SDINT requires a restoring beam for each input plane (#2750)".into());
        }
        // Retain two f32 cubes plus one f32 mosaic sensitivity cube.
        // During regridding allow input, output, masks
        // and interpolation buffers. Per-plane FFT scratch includes two doubled
        // f32 arrays, two padded f64 transforms, result, model and transfer buffers.
        let demand = (nx as u64)
            .checked_mul(ny as u64)
            .and_then(|n| n.checked_mul(192 + 32 * channels as u64))
            .and_then(|n| n.checked_add((source as u64).checked_mul(16 * channels as u64)?))
            .and_then(|n| n.checked_add(4 << 20))
            .ok_or("SDINT memory demand overflow")?;
        let charge = OwnerBytes {
            scratch: demand,
            ..Default::default()
        }
        .admit(
            &runtime.host,
            &runtime.resource_policy,
            "SDINT channel imaging",
        )?;
        let (image, stokes) = stokes_i(&image)?;
        let regridded = regrid(&image, &template, RegridMethod::Cubic)?;
        // SDINT addmask replaces an existing default mask. If regridding
        // sampled the entire grid, the dish has no mask to replace and
        // the sky outside the INT beam still enters the Fourier transform.
        let mask_dish = regridded.mask.iter().any(|valid| !valid);
        let data = regridded.data;
        let kernels = psf
            .as_ref()
            .map(|im| -> Result<_, ApplicationError> {
                Ok(regrid(&stokes_i(im)?.0, &template, RegridMethod::Cubic)?)
            })
            .transpose()?;
        let mut planes = Vec::with_capacity(channels);
        for channel in 0..channels {
            let low = *beams.beam(channel, stokes);
            let read = |a: &ndarray::ArrayD<f32>| {
                a.slice(ndarray::s![.., .., 0, channel])
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            };
            let observed = read(&data);
            let empty = observed.iter().all(|x| *x == 0.0);
            let psf = if let Some(k) = &kernels {
                read(&k.data)
            } else {
                let beam = RestoringBeam::new(low.major, low.minor, low.position_angle)?;
                gaussian_beam_image(shape, &beam, cell)
                    .iter()
                    .copied()
                    .collect()
            };
            planes.push(Plane {
                observed,
                psf,
                low,
                high: None,
                sum: 0.0,
                sensitivity: None,
                empty,
            });
        }
        Ok(Box::new(Self {
            planes,
            mask_dish,
            cutoff: problem.products().validity().primary_beam().cutoff().abs(),
            cell,
            coordinates: coords.clone(),
            options: input.joint.then_some(FeatherOptions {
                sdfactor: input.gain,
                effdishdiam: input.diameter,
                lowpassfiltersd: false,
            }),
            _charge: charge,
        }))
    }

    pub(crate) fn combine(
        &mut self,
        images: &mut PassImages,
        model: Option<&ModelGeneration>,
    ) -> Result<(), ApplicationError> {
        if images.polarizations != 1 || images.domain != 0 {
            return Err("SDINT needs a single Stokes I grid (#2750)".into());
        }
        let [nx, ny] = images.shape;
        let cells = nx * ny;
        for (index, ch) in images.channels.clone().enumerate() {
            let p = &mut self.planes[ch];
            let range = index * cells..(index + 1) * cells;
            let residual = &mut images.residual[range.clone()];
            if let Some(psfs) = &mut images.psf {
                p.sum = images.published_sum_weights[index] as f32;
                p.empty |= p.sum <= 0.0 || residual.iter().all(|v| *v == 0.0);
                if let Some(weights) = &images.weight {
                    let mut response = weights[range.clone()].to_vec();
                    let limit = response.iter().copied().fold(0.0, f32::max) * self.cutoff.powi(2);
                    for v in &mut response {
                        if *v <= limit {
                            *v = 0.0;
                        }
                    }
                    p.sensitivity = Some(response);
                }
                p.combine_psf(
                    &mut psfs[range],
                    images.shape,
                    self.cell,
                    self.options,
                    &self.coordinates,
                    ch,
                )?;
            }
            if p.empty {
                residual.fill(0.0);
                continue;
            }
            let mut sd = p.observed.clone();
            if let Some(model) = model {
                let samples = model.read_plane(0, ch, 0)?;
                let pixels: Vec<_> = (0..cells)
                    .map(|i| samples[(i % ny) * nx + i / ny].value().value() as f32)
                    .collect();
                if pixels.iter().any(|v| *v != 0.0) {
                    subtract_response(&mut sd, &pixels, &p.psf, images.shape);
                }
            }
            let joint = if let Some(options) = self.options {
                // Feather in sky units. With a mosaic the two PB factors
                // (flat-noise normalization, then PB correction) cancel
                // the scalar sum and leave the raw gridded sensitivity.
                for (i, (high, low)) in residual.iter_mut().zip(&mut sd).enumerate() {
                    let weight = p.weight(i);
                    if weight > 0.0 {
                        *high /= weight;
                    } else {
                        *high = 0.0;
                        if self.mask_dish {
                            *low = 0.0;
                        }
                    }
                }
                feather_plane(
                    images.shape,
                    residual,
                    &sd,
                    (p.high.ok_or("missing interferometer beam")?, p.low),
                    &self.coordinates,
                    ch,
                    options,
                )?
            } else {
                sd
            };
            for (i, (out, v)) in residual.iter_mut().zip(joint).enumerate() {
                *out = v * p.weight(i);
            }
        }
        Ok(())
    }
}

impl Plane {
    fn weight(&self, index: usize) -> f32 {
        self.sensitivity
            .as_ref()
            .map_or(self.sum, |weights| weights[index])
    }

    fn combine_psf(
        &mut self,
        psf: &mut [f32],
        shape: [usize; 2],
        cell: [f64; 2],
        options: Option<FeatherOptions>,
        coords: &CoordinateSystem,
        ch: usize,
    ) -> Result<(), ApplicationError> {
        if self.empty {
            psf.fill(0.0);
            return Ok(());
        }
        let Some(options) = options else {
            psf.copy_from_slice(&self.psf);
            return Ok(());
        };
        let peak = psf.iter().copied().fold(0.0, f32::max);
        if peak <= 0.0 {
            return Err("SDINT interferometer PSF has no peak".into());
        }
        psf.iter_mut().for_each(|v| *v /= peak);
        let b = fit_restoring_beam(psf, shape, cell, DEFAULT_PSF_FIT_CUTOFF)?;
        let high = GaussianBeam::new(
            b.major_fwhm_rad(),
            b.minor_fwhm_rad(),
            b.position_angle_rad(),
        );
        self.high = Some(high);
        let joint = feather_plane(shape, psf, &self.psf, (high, self.low), coords, ch, options)?;
        psf.copy_from_slice(&joint);
        Ok(())
    }
}

// Linear convolution with zero exterior, matching SDINT's doubled FFT.
fn subtract_response(residual: &mut [f32], model: &[f32], psf: &[f32], [nx, ny]: [usize; 2]) {
    let pad = |data: &[f32]| {
        let mut padded = vec![0.0; 4 * nx * ny];
        for (x, row) in data.chunks_exact(ny).enumerate() {
            let start = (x + nx - nx / 2) * 2 * ny + ny - ny / 2;
            padded[start..start + ny].copy_from_slice(row);
        }
        padded
    };
    let smoothed = fft_convolve(&pad(model), &pad(psf), [2 * nx, 2 * ny]);
    for (x, row) in residual.chunks_exact_mut(ny).enumerate() {
        let start = (x + nx - nx / 2) * 2 * ny + ny - ny / 2;
        for (value, correction) in row.iter_mut().zip(&smoothed[start..start + ny]) {
            *value -= correction;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sd_residual_subtracts_shifted_psf_without_wraparound() {
        let mut psf = vec![0.; 24];
        psf[3 * 4 + 2] = 1.;
        psf[4 * 4 + 2] = 0.5;
        let mut model = vec![0.; 24];
        model[1] = 2.;
        model[5 * 4 + 1] = 3.;
        let mut residual = vec![0.; 24];
        subtract_response(&mut residual, &model, &psf, [6, 4]);
        let mut expected = vec![0.; 24];
        expected[1] = -2.;
        expected[5] = -1.;
        expected[21] = -3.;
        for (v, r) in residual.iter().zip(expected) {
            assert!((v - r).abs() < 1e-6);
        }
    }
}
