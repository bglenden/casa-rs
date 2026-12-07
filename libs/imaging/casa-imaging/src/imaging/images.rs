// SPDX-License-Identifier: LGPL-3.0-or-later
//! Conversions between the operator's images and the reconstruction's
//! normal-state and model representations.

use std::ops::Range;

use casa_imaging_deconvolution::{ModelGeneration, PassImages};
use casa_imaging_model::ModelSupport;
use casa_imaging_operator::{
    Basis, MeasurementOperator, ModelImages, ModelPlane, ModelPrescale, NormalImages, PlaneRange,
    PreparedModelGrids,
};
use casa_imaging_runtime::pass::WorkerTeam;
use ndarray::Array2;

use super::ImagingError;
use super::charts::FacetBox;

/// The pass images of domain `domain` in the normal state's x-major layout.
///
/// Data images become the residual planes `[channel][term][pol]`; on an
/// initial pass the PSF moments, their `sumwt` and the `sumwt` CASA
/// publishes for `basis` come along. A pass that formed the PSF alone
/// (`calcres=False`) leaves the residual empty, for its caller to set.
pub(crate) fn pass_images(
    domain: usize,
    images: &NormalImages,
    initial: bool,
    basis: Basis,
    team: Option<&WorkerTeam>,
) -> PassImages {
    let first_image = images.planes[0]
        .data
        .first()
        .or_else(|| images.planes[0].psf.first())
        .expect("a pass forms data or PSF images");
    let (height, width) = first_image.dim();
    let first = images.first_plane as usize;
    let cells = height * width;
    let planes = images.planes.len() * images.pols;
    let data_images: usize = images.planes.iter().map(|plane| plane.data.len()).sum();
    let mut residual = vec![0.0_f32; data_images * cells];
    let (mut psf, sum_weights, published_sum_weights, mut weight) = if initial {
        let moments = planes * images.psf_terms;
        let psf_images: usize = images.planes.iter().map(|plane| plane.psf.len()).sum();
        let weight_images: usize = images.planes.iter().map(|plane| plane.weight.len()).sum();
        let psf = vec![0.0_f32; psf_images * cells];
        let mut sum_weights = Vec::with_capacity(moments);
        let mut published_sum_weights = Vec::with_capacity(moments);
        let weight = (weight_images > 0).then(|| vec![0.0_f32; weight_images * cells]);
        let taylor = matches!(basis, Basis::Taylor { .. });
        for index in 0..images.planes.len() {
            // CASA's `.sumwt`, which `SIImageStore` divides the residual
            // and the weight image by. `FTMachine::finalizeToSkyNew`
            // writes it once, from the PSF gridding, and keeps it through
            // the data passes, whose own sums it discards (they differ for
            // a set whose PSF kernel is not its data kernel, `AWProjectFT`'s
            // `cfwts2_p`). `MultiTermFTNew::finalizeToSkyNew` instead
            // rewrites each term's `.sumwt` from every data pass, so a
            // Taylor residual divides by the data gridding's sum while its
            // weight keeps the PSF's.
            for term in 0..images.psf_terms {
                for pol in 0..images.pols {
                    sum_weights.push(images.psf_sumwt(index, term, pol));
                    published_sum_weights.push(if taylor && term < images.data_terms {
                        images.data_sumwt(index, term, pol)
                    } else {
                        images.psf_sumwt(index, term, pol)
                    });
                }
            }
        }
        (Some(psf), sum_weights, published_sum_weights, weight)
    } else {
        (None, Vec::new(), Vec::new(), None)
    };
    transpose_pass_buffers(
        images,
        [width, height],
        (&mut residual, psf.as_deref_mut(), weight.as_deref_mut()),
        team,
    );
    PassImages {
        domain,
        shape: [width, height],
        channels: first..first + images.planes.len(),
        polarizations: images.pols,
        residual,
        psf,
        sum_weights,
        published_sum_weights,
        weight,
    }
}

fn transpose_pass_buffers(
    images: &NormalImages,
    [width, height]: [usize; 2],
    (residual, psf, weight): (&mut [f32], Option<&mut [f32]>, Option<&mut [f32]>),
    team: Option<&WorkerTeam>,
) {
    let cells = width * height;
    if cells == 0 {
        return;
    }
    let mut pairs: Vec<(&Array2<f32>, &mut [f32])> = Vec::new();
    for (src, dst) in images
        .planes
        .iter()
        .flat_map(|plane| plane.data.iter())
        .zip(residual.chunks_exact_mut(cells))
    {
        pairs.push((src, dst));
    }
    if let Some(psf) = psf {
        for (src, dst) in images
            .planes
            .iter()
            .flat_map(|plane| plane.psf.iter())
            .zip(psf.chunks_exact_mut(cells))
        {
            pairs.push((src, dst));
        }
    }
    if let Some(weight) = weight {
        for (src, dst) in images
            .planes
            .iter()
            .flat_map(|plane| plane.weight.iter())
            .zip(weight.chunks_exact_mut(cells))
        {
            pairs.push((src, dst));
        }
    }
    if let Some(team) = team.filter(|team| team.workers() > 1)
        && !pairs.is_empty()
    {
        let workers = team.workers();
        let strips = if pairs.len() >= workers * 2 {
            1
        } else {
            (workers * 4).div_ceil(pairs.len()).clamp(1, width)
        };
        let mut tasks: Vec<(&Array2<f32>, Range<usize>, &mut [f32])> =
            Vec::with_capacity(pairs.len() * strips);
        for (src, dst) in pairs {
            let mut rest = dst;
            for strip in 0..strips {
                let x0 = strip * width / strips;
                let x1 = (strip + 1) * width / strips;
                let (slice, tail) = rest.split_at_mut((x1 - x0) * height);
                rest = tail;
                tasks.push((src, x0..x1, slice));
            }
            debug_assert!(rest.is_empty());
        }
        team.for_each_mut(&mut tasks, |_, (src, x_range, dst)| {
            transpose_strip_to_x_major(src, x_range.clone(), dst);
            Ok::<_, std::convert::Infallible>(())
        })
        .expect("in-memory transpose cannot fail");
    } else {
        for (src, dst) in pairs {
            transpose_strip_to_x_major(src, 0..width, dst);
        }
    }
}

fn transpose_strip_to_x_major(src: &Array2<f32>, x_range: Range<usize>, dst: &mut [f32]) {
    const TILE: usize = 32;
    let (height, width) = src.dim();
    let x0 = x_range.start;
    let x1 = x_range.end;
    if let Some(raw) = src.as_slice() {
        for yb in (0..height).step_by(TILE) {
            let y_end = (yb + TILE).min(height);
            for xb in (x0..x1).step_by(TILE) {
                let x_end = (xb + TILE).min(x1);
                for y in yb..y_end {
                    let src_row = &raw[y * width..];
                    for x in xb..x_end {
                        dst[(x - x0) * height + y] = src_row[x];
                    }
                }
            }
        }
    } else {
        for x in x0..x1 {
            let dst_col = &mut dst[(x - x0) * height..];
            for y in 0..height {
                dst_col[y] = src[(y, x)];
            }
        }
    }
}

/// Model images of `planes` on domain `domain` of `generation`, cropped to
/// a facet's `window` when it has one (each CASA facet mapper degrids its
/// own window, `SIMapperCollection::degrid`): one plane per output channel
/// of a channel-local basis, the Taylor terms of one plane otherwise.
/// Pixels outside the model's support or owned by a later field predict nothing.
pub(crate) fn model_images(
    generation: &ModelGeneration,
    (domain, window): (usize, Option<FacetBox>),
    planes: PlaneRange,
    channel_local: bool,
) -> Result<ModelImages, ImagingError> {
    let shape = generation.shape();
    let full_width = shape.domains()[domain].pixels()[0];
    let (origin, [width, height]) = window
        .map_or(([0, 0], shape.domains()[domain].pixels()), |window| {
            (window.origin, window.shape())
        });
    let pols = shape.polarizations();
    let terms = if channel_local {
        1
    } else {
        shape.coefficients()
    };
    let mut model_planes = Vec::with_capacity(planes.len());
    for plane in planes.start..planes.end {
        let mut images = Vec::with_capacity(terms * pols);
        for term in 0..terms {
            let coefficient = if channel_local { plane as usize } else { term };
            for pol in 0..pols {
                let samples = generation.prediction_plane(domain, coefficient, pol)?;
                images.push(Array2::from_shape_fn((height, width), |(y, x)| {
                    let sample = samples[(origin[1] + y) * full_width + origin[0] + x];
                    match sample.support() {
                        ModelSupport::Valid => sample.value().value() as f32,
                        ModelSupport::Invalid => 0.0,
                    }
                }));
            }
        }
        model_planes.push(ModelPlane { images });
    }
    Ok(ModelImages {
        first_plane: planes.start,
        planes: model_planes,
    })
}

/// Prepared model grids of `planes` of a chart: domain `domain`, or its
/// facet `window`.
pub(crate) fn prepare_model(
    operator: &MeasurementOperator,
    generation: &ModelGeneration,
    chart: (usize, Option<FacetBox>),
    planes: PlaneRange,
    half_plane: bool,
    team: Option<&WorkerTeam>,
) -> Result<PreparedModelGrids, ImagingError> {
    let channel_local = matches!(operator.basis(), Basis::ChannelLocal { .. });
    let images = model_images(generation, chart, planes, channel_local)?;
    match (half_plane, team) {
        (true, Some(team)) => {
            Ok(operator.prepare_model_half_plane_with(&images, ModelPrescale::Unit, team)?)
        }
        (true, None) => Ok(operator.prepare_model_half_plane(&images, ModelPrescale::Unit)?),
        (false, Some(team)) => {
            Ok(operator.prepare_model_with(&images, ModelPrescale::Unit, team)?)
        }
        (false, None) => Ok(operator.prepare_model(&images, ModelPrescale::Unit)?),
    }
}

#[cfg(test)]
mod tests {
    use casa_imaging_operator::NormalPlane;

    use super::*;

    /// One plane of `data_terms` data and `psf_terms` PSF images with one
    /// polarization and a weight image; `sumwt` in the plane's order.
    fn images(data_terms: usize, psf_terms: usize, sumwt: Vec<f64>) -> NormalImages {
        let image = || Array2::<f32>::zeros((2, 3));
        NormalImages {
            first_plane: 0,
            pols: 1,
            data_terms,
            psf_terms,
            planes: vec![NormalPlane {
                data: (0..data_terms).map(|_| image()).collect(),
                psf: (0..psf_terms).map(|_| image()).collect(),
                weight: vec![image()],
                sumwt,
            }],
        }
    }

    #[test]
    fn the_published_sumwt_follows_the_psf_gridding_unless_the_basis_is_taylor() {
        let constant = pass_images(
            0,
            &images(1, 1, vec![3.0, 8.0, 9.0]),
            true,
            Basis::Constant,
            None,
        );
        assert_eq!(constant.sum_weights, vec![8.0]);
        assert_eq!(constant.published_sum_weights, vec![8.0]);
        let taylor = pass_images(
            0,
            &images(2, 3, vec![3.0, 3.1, 8.0, 8.1, 8.2, 9.0]),
            true,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            None,
        );
        assert_eq!(taylor.sum_weights, vec![8.0, 8.1, 8.2]);
        assert_eq!(taylor.published_sum_weights, vec![3.0, 3.1, 8.2]);
        let residual = pass_images(
            0,
            &images(1, 0, vec![3.0, 9.0]),
            false,
            Basis::Constant,
            None,
        );
        assert!(residual.sum_weights.is_empty() && residual.published_sum_weights.is_empty());
    }

    #[test]
    fn parallel_pass_images_transpose_matches_serial_bit_for_bit() {
        let [width, height] = [67_usize, 53_usize];
        let filled = |salt: usize| {
            Array2::from_shape_fn((height, width), |(y, x)| {
                ((salt * 131 + y * 97 + x * 17) as f32) * 0.125 - 3.5
            })
        };
        let multi = NormalImages {
            first_plane: 0,
            pols: 1,
            data_terms: 2,
            psf_terms: 3,
            planes: vec![NormalPlane {
                data: vec![filled(1), filled(2)],
                psf: vec![filled(3), filled(4), filled(5)],
                weight: vec![filled(6), filled(7), filled(8)],
                sumwt: vec![1.0; 8],
            }],
        };
        let single_residual = NormalImages {
            first_plane: 0,
            pols: 1,
            data_terms: 1,
            psf_terms: 0,
            planes: vec![NormalPlane {
                data: vec![filled(9)],
                psf: Vec::new(),
                weight: Vec::new(),
                sumwt: vec![1.0],
            }],
        };
        let team = WorkerTeam::new(4).expect("4-worker team");
        let taylor = Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        };
        assert_eq!(
            pass_images(0, &multi, true, taylor, Some(&team)),
            pass_images(0, &multi, true, taylor, None),
        );
        assert_eq!(
            pass_images(0, &single_residual, false, Basis::Constant, Some(&team)),
            pass_images(0, &single_residual, false, Basis::Constant, None),
        );
    }
}
