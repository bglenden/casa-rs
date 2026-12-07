// SPDX-License-Identifier: LGPL-3.0-or-later
//! Model metadata retained for channel-band grid preparation during `close`.

use super::*;
use crate::predict::image_beam::ImageBeam;

/// Bounded tile cache used when reopening a banded sky model per band pass.
pub(super) const BAND_MODEL_CACHE_BYTES: usize = 4 << 20;

/// Model header and beam configuration retained for channel-band passes.
pub(super) struct BandModel {
    pub(super) model: SkyModel,
    pub(super) beam: BandBeam,
}

/// Primary beam configuration attached to a [`BandModel`].
pub(super) enum BandBeam {
    None,
    Radial {
        pattern: BeamPattern,
        centres: Vec<([u64; 2], [f64; 2])>,
    },
    Image {
        image: ImageBeam,
        centres: Vec<image_beams::BeamCentre>,
        visits: Vec<image_beams::BeamVisit>,
        timed: bool,
        observer_position_itrf_m: Option<[f64; 3]>,
    },
}

impl Simulator {
    pub(super) fn hold_for_channel_bands_radial(
        &self,
        model: SkyModel,
        operator: &ModelOperator,
        pattern: Option<BeamPattern>,
        pointings: &[[f64; 2]],
    ) -> SimulatorResult<(StepGrids, Reservation)> {
        let resources = &self.options.resources;
        let (host, policy) = (resources.host(), resources.policy());
        let model = model
            .with_cache_limit(BAND_MODEL_CACHE_BYTES)
            .map_err(model_error)?;
        let (beam, beam_bytes) = match pattern {
            Some(pattern) => {
                let centres = pointings
                    .iter()
                    .map(|&pointing| {
                        Ok((
                            pointing.map(f64::to_bits),
                            model.pixel_of(pointing).map_err(model_error)?,
                        ))
                    })
                    .collect::<SimulatorResult<Vec<_>>>()?;
                let bytes = BeamPattern::BYTES
                    + (centres.capacity() * size_of::<([u64; 2], [f64; 2])>()) as u64;
                (BandBeam::Radial { pattern, centres }, bytes)
            }
            None => (BandBeam::None, 0),
        };
        let kept = size_of::<BandModel>() as u64 + beam_bytes;
        let reservation = admit(
            host,
            policy,
            &Demand {
                phase: MODEL_PHASE,
                memory: kept,
            },
        )
        .map_err(SimulatorError::admission)?;
        drop(
            admit(
                host,
                policy,
                &Demand {
                    phase: MODEL_PHASE,
                    memory: operator.single_plane_grid_bytes()
                        + operator.plane_scratch_bytes(&model)
                        + model.cache_bytes(),
                },
            )
            .map_err(SimulatorError::admission)?,
        );
        tracing::info!(
            planes = model.planes(),
            pointings = pointings.len(),
            single_plane_grid_bytes = operator.single_plane_grid_bytes(),
            cache_bytes = model.cache_bytes(),
            "held the model {} for channel-band grids",
            model.path().display()
        );
        Ok((
            StepGrids::ChannelBands(Box::new(BandModel { model, beam })),
            reservation,
        ))
    }

    pub(super) fn hold_for_channel_bands_image(
        &self,
        model: SkyModel,
        operator: ModelOperator,
        image: ImageBeam,
        kernels: Reservation,
        phase_centres: Option<&super::super::from_ms::polynomial::PhaseCentres>,
    ) -> SimulatorResult<Prediction> {
        let resources = &self.options.resources;
        let (host, policy) = (resources.host(), resources.policy());
        let model = model
            .with_cache_limit(BAND_MODEL_CACHE_BYTES)
            .map_err(model_error)?;
        let kept = size_of::<BandModel>() as u64 + (16 << 10);
        let mut reservation = admit(
            host,
            policy,
            &Demand {
                phase: MODEL_PHASE,
                memory: kept,
            },
        )
        .map_err(SimulatorError::admission)?;
        let dynamic = !crate::predict::fixed_direction_frame(model.tangent_direction().refer());
        let (centres, visits) =
            self.image_beam_visits(phase_centres, &mut reservation, kept, dynamic)?;
        drop(
            admit(
                host,
                policy,
                &Demand {
                    phase: MODEL_PHASE,
                    memory: operator.single_plane_grid_bytes()
                        + operator.image_beam_scratch_bytes(&model)
                        + model.cache_bytes(),
                },
            )
            .map_err(SimulatorError::admission)?,
        );
        let tangent = model.tangent_direction().clone();
        tracing::info!(
            planes = model.planes(),
            pointings = centres.len(),
            single_plane_grid_bytes = operator.single_plane_grid_bytes(),
            cache_bytes = model.cache_bytes(),
            "held the image-beam model {} for channel-band grids",
            model.path().display()
        );
        Ok(Prediction {
            model: operator,
            tangent,
            frame_measures: self.options.measures.clone(),
            frame_position_itrf_m: self.prediction_location_itrf_m,
            phase_centres: None,
            focus: None,
            distance_m: 0.,
            grids: StepGrids::ChannelBands(Box::new(BandModel {
                model,
                beam: BandBeam::Image {
                    image,
                    centres,
                    visits,
                    timed: self.beam_angle_increment_rad < std::f64::consts::TAU,
                    observer_position_itrf_m: dynamic.then_some(self.antennas[0].position_itrf_m),
                },
            })),
            pointings: Vec::new(),
            mosaic_geometry: None,
            antenna_types: Vec::new(),
            _reservation: reservation,
            _kernels: kernels,
        })
    }
}
