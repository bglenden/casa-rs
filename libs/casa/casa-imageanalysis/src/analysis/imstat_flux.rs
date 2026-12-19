// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA task flux density and spectral integration for selected image planes.

use super::*;

pub(super) enum ImstatFlux {
    Uniform(f64),
    PerBeam {
        beams: ImageBeamSet,
        spectral: Option<usize>,
        stokes: Option<usize>,
        integrate: Option<usize>,
    },
}

impl ImstatFlux {
    pub(super) fn new<T: ImagePixel>(
        image: &PagedImage<T>,
        selection: &Selection,
        axes: &AxisSelection,
    ) -> Option<Self> {
        let collapsed = |axis: usize| match axes {
            AxisSelection::All => true,
            AxisSelection::Collapsed(named) => named.contains(&axis),
        };
        let kinds = image.axis_types();
        if !kinds
            .iter()
            .enumerate()
            .any(|(axis, kind)| *kind == CoordinateType::Direction && collapsed(axis))
        {
            return None;
        }
        let spectral = image.find_axis(CoordinateType::Spectral);
        let integrate = spectral.filter(|&axis| collapsed(axis) && selection.shape[axis] > 1);
        let units = image.units();
        let mut beams = image.image_info().ok().map(|info| info.beam_set);
        if let Some(beams) = beams.take_if(|set| set.is_multi()) {
            let stokes = image.find_axis(CoordinateType::Stokes);
            // CASA suppresses flux for explicitly named beam axes even if
            // the selection leaves that axis degenerate. Implicit global
            // statistics integrate the individual channel flux densities.
            if let AxisSelection::Collapsed(named) = axes
                && [spectral, stokes]
                    .into_iter()
                    .flatten()
                    .any(|axis| named.contains(&axis))
            {
                return None;
            }
            if kinds.iter().enumerate().any(|(axis, kind)| {
                collapsed(axis)
                    && selection.shape[axis] > 1
                    && !matches!(kind, CoordinateType::Direction | CoordinateType::Spectral)
            }) {
                return None;
            }
            if integrate.is_some()
                && let Some(index) = image
                    .coordinates()
                    .find_coordinate(CoordinateType::Spectral)
                && let CoordinateModel::Spectral(model) = image.coordinates().coordinate(index)
                && !model.has_linear_mapping()
            {
                return None;
            }
            if let Some((brightness, _)) = units.split_once("/beam") {
                use casa_core::quanta::{Quantity, Unit};
                Quantity::new(1.0, brightness)
                    .ok()?
                    .get_value_in(&Unit::new("Jy").ok()?)
                    .ok()?;
                return Some(Self::PerBeam {
                    beams,
                    spectral,
                    stokes,
                    integrate,
                });
            }
        }
        let channels = integrate.map(|axis| [selection.start[axis], selection.start[axis] + 1]);
        let beam = beams.and_then(|set| set.single_beam());
        statistics_flux_scale(image.coordinates(), units, beam, channels).map(Self::Uniform)
    }

    pub(super) fn integration_axis(&self) -> Option<usize> {
        match self {
            Self::Uniform(_) => None,
            Self::PerBeam { integrate, .. } => *integrate,
        }
    }

    pub(super) fn scale<T: ImagePixel>(
        &self,
        image: &PagedImage<T>,
        position: &[usize],
    ) -> Option<f64> {
        match self {
            Self::Uniform(scale) => Some(*scale),
            Self::PerBeam {
                beams,
                spectral,
                stokes,
                ..
            } => {
                let channel = spectral.map_or(0, |axis| position[axis]);
                let pol = stokes.map_or(0, |axis| position[axis]);
                if (beams.n_channels() > 1 && channel >= beams.n_channels())
                    || (beams.n_stokes() > 1 && pol >= beams.n_stokes())
                {
                    return None;
                }
                let beam = *beams.beam(channel, pol);
                statistics_flux_scale(image.coordinates(), image.units(), Some(beam), None)
            }
        }
    }
}

/// Reuse the already selected, Fortran-ordered global sample. A gap or a
/// fully masked channel contributes zero without invoking an estimator on
/// an empty sample. The offsets remain relative to the selection's origin.
pub(super) fn sample_channel_sums(
    sample: &mut [SamplePoint],
    shape: &[usize],
    axis: usize,
    algorithm: &StatisticsAlgorithm,
    cancellation: Option<&Cancellation>,
) -> Result<Vec<f64>, ImageError> {
    let stride = shape[..axis].iter().product::<usize>() as u64;
    let channel = |point: &SamplePoint| (point.position / stride) as usize % shape[axis];
    // The usual spectral-last image already has consecutive channel runs.
    // For other layouts group in place, retaining the order within each run.
    if shape[axis + 1..].iter().any(|&length| length > 1) {
        check_imstat_cancelled(cancellation)?;
        sample.sort_unstable_by_key(|point| (channel(point), point.position));
    }
    let mut sums = vec![0.0; shape[axis]];
    for group in sample.chunk_by(|a, b| channel(a) == channel(b)) {
        if let RobustStats::Sample(stats) =
            compute_robust_stats_with_cancellation(group, algorithm, cancellation)?
        {
            sums[channel(&group[0])] = stats.sum;
        }
    }
    Ok(sums)
}
