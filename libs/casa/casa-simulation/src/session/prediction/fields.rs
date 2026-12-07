// SPDX-License-Identifier: LGPL-3.0-or-later
//! Grids retained or prepared for a simulation pointing.
use casa_imaging_operator::PlaneRange;

use super::*;

impl Prediction {
    pub(super) fn is_image_beam(&self) -> bool {
        match &self.grids {
            StepGrids::ImageBeam(_) => true,
            StepGrids::ChannelBands(held) => matches!(held.beam, bands::BandBeam::Image { .. }),
            StepGrids::Prepared(..) | StepGrids::PerField(_) => false,
        }
    }

    /// Whether this step prepares grids per channel band during `close`.
    pub(crate) fn is_banded(&self) -> bool {
        matches!(self.grids, StepGrids::ChannelBands(_))
    }

    /// Bytes held by a single prepared model plane's grids.
    pub(crate) fn single_plane_bytes(&self) -> u64 {
        self.model.single_plane_grid_bytes()
    }

    /// Nearest model plane covering `frequency_hz`, or `None` when out of band.
    pub(crate) fn nearest_plane(&self, frequency_hz: f64) -> Option<u32> {
        self.model.nearest_plane(frequency_hz)
    }

    /// Contiguous model plane range needed to predict MS channels at `frequencies_hz`.
    pub(crate) fn plane_range_for_frequencies(&self, frequencies_hz: &[f64]) -> Option<PlaneRange> {
        match &self.grids {
            StepGrids::ChannelBands(_) => {
                let mut bounds: Option<(u32, u32)> = None;
                for &frequency in frequencies_hz {
                    let Some(plane) = self.model.nearest_plane(frequency) else {
                        continue;
                    };
                    bounds = Some(match bounds {
                        None => (plane, plane),
                        Some((min, max)) => (min.min(plane), max.max(plane)),
                    });
                }
                bounds.map(|(min, max)| PlaneRange::new(min, max + 1))
            }
            StepGrids::Prepared(..) | StepGrids::PerField(_) | StepGrids::ImageBeam(_) => {
                Some(PlaneRange::new(0, self.model.model_planes() as u32))
            }
        }
    }

    /// Index the grids by antenna beam direction, independently of FIELD.
    pub(crate) fn grid_id(&self, scan: &super::super::observe::Scan) -> usize {
        match &self.grids {
            StepGrids::Prepared(..) => 0,
            StepGrids::ImageBeam(_) => self
                .image_visit(scan, None)
                .expect("prepared image-beam visit"),
            StepGrids::PerField(held) => held
                .centres
                .binary_search_by_key(&scan.pointing_rad.map(f64::to_bits), |(direction, _)| {
                    *direction
                })
                .expect("prepared pointing"),
            StepGrids::ChannelBands(held) => match &held.beam {
                bands::BandBeam::None => 0,
                bands::BandBeam::Radial { centres, .. } => centres
                    .binary_search_by_key(&scan.pointing_rad.map(f64::to_bits), |(direction, _)| {
                        *direction
                    })
                    .expect("prepared pointing"),
                bands::BandBeam::Image { .. } => self
                    .image_visit(scan, None)
                    .expect("prepared image-beam visit"),
            },
        }
    }

    pub(crate) fn grid_id_at(&self, scan: &super::super::observe::Scan, time: f64) -> usize {
        if self.is_image_beam() {
            self.image_visit(scan, Some(time))
                .expect("prepared timed image-beam visit")
        } else {
            self.grid_id(scan)
        }
    }

    pub(crate) fn has_timed_grids(&self) -> bool {
        match &self.grids {
            StepGrids::ImageBeam(held) => held.timed,
            StepGrids::ChannelBands(held) => {
                matches!(&held.beam, bands::BandBeam::Image { timed: true, .. })
            }
            StepGrids::Prepared(..) | StepGrids::PerField(_) => false,
        }
    }

    pub(super) fn image_visit(
        &self,
        scan: &super::super::observe::Scan,
        time: Option<f64>,
    ) -> Option<usize> {
        let visits = match &self.grids {
            StepGrids::ImageBeam(held) => &held.visits,
            StepGrids::ChannelBands(held) => match &held.beam {
                bands::BandBeam::Image { visits, .. } => visits,
                _ => return None,
            },
            _ => return None,
        };
        let visit = image_beams::visit_key(scan);
        let first = visits.partition_point(|((known, _), _)| *known < visit);
        let index = time.map_or(first, |time| {
            visits
                .partition_point(|((known, epoch), _)| {
                    *known < visit || (*known == visit && *epoch <= time)
                })
                .saturating_sub(1)
                .max(first)
        });
        visits
            .get(index)
            .filter(|((known, _), _)| *known == visit)
            .map(|(_, grid)| *grid)
    }

    /// Where the grids rows of `field` are predicted from come from; `None`
    /// for a field the step did not observe.
    pub(crate) fn grids_for(&self, field: usize) -> Option<FieldGrids<'_>> {
        match &self.grids {
            StepGrids::Prepared(grid_field, grids) => grid_field
                .is_none_or(|grid_field| grid_field == field)
                .then_some(FieldGrids::Prepared(grids)),
            StepGrids::PerField(held) => held.centres.get(field).map(|_| FieldGrids::PerField),
            StepGrids::ImageBeam(held) => held.centres.get(field).map(|_| FieldGrids::PerField),
            StepGrids::ChannelBands(held) => match &held.beam {
                bands::BandBeam::None => (field == 0).then_some(FieldGrids::PerField),
                bands::BandBeam::Radial { centres, .. } => {
                    centres.get(field).map(|_| FieldGrids::PerField)
                }
                bands::BandBeam::Image { centres, .. } => {
                    centres.get(field).map(|_| FieldGrids::PerField)
                }
            },
        }
    }

    /// Bytes the grids prepared at `predict` hold: one set, or none when
    /// `close` prepares each field's.
    pub(crate) fn prepared_bytes(&self) -> u64 {
        match &self.grids {
            StepGrids::Prepared(_, grids) => grids.bytes(),
            StepGrids::PerField(_) | StepGrids::ImageBeam(_) | StepGrids::ChannelBands(_) => 0,
        }
    }

    /// Whether `close` prepares each field's grids
    /// ([`Self::prepare_field_range`]).
    pub(crate) fn per_field(&self) -> bool {
        matches!(
            self.grids,
            StepGrids::PerField(_) | StepGrids::ImageBeam(_) | StepGrids::ChannelBands(_)
        )
    }

    /// Bytes preparing `band_planes` planes of a field's grids holds beside them on
    /// `workers` workers.
    pub(crate) fn preparation_bytes_for(&self, band_planes: usize, workers: usize) -> u64 {
        match &self.grids {
            StepGrids::Prepared(..) => 0,
            StepGrids::ImageBeam(held) => {
                workers.clamp(1, band_planes.max(1)) as u64
                    * self.model.image_beam_scratch_bytes(&held.model)
            }
            StepGrids::PerField(held) => {
                workers.clamp(1, band_planes.max(1)) as u64
                    * self.model.plane_scratch_bytes(&held.model)
            }
            StepGrids::ChannelBands(held) => {
                let scratch = match &held.beam {
                    bands::BandBeam::Image { .. } => {
                        self.model.image_beam_scratch_bytes(&held.model)
                    }
                    bands::BandBeam::None | bands::BandBeam::Radial { .. } => {
                        self.model.plane_scratch_bytes(&held.model)
                    }
                };
                held.model.cache_bytes() + workers.clamp(1, band_planes.max(1)) as u64 * scratch
            }
        }
    }

    /// Prepare the grids of `field` across model plane range `planes` on `team`.
    pub(crate) fn prepare_field_range(
        &self,
        field: usize,
        planes: PlaneRange,
        team: &WorkerTeam,
    ) -> SimulatorResult<PreparedModelGrids> {
        match &self.grids {
            StepGrids::ImageBeam(held) => self.prepare_image_beam_range(
                &held.model,
                &held.image,
                &held.centres,
                held.observer_position_itrf_m,
                field,
                planes,
                team,
            ),
            StepGrids::PerField(held) => {
                let centre = held
                    .centres
                    .get(field)
                    .map(|(_, centre)| *centre)
                    .ok_or_else(|| {
                        SimulatorError::raised(format!("predict did not observe field {field}"))
                    })?;
                self.model
                    .prepare_range(
                        &held.model,
                        planes,
                        Some((&held.pattern, centre)),
                        Some(team),
                    )
                    .map_err(model_error)
            }
            StepGrids::ChannelBands(held) => {
                let result = match &held.beam {
                    bands::BandBeam::None => {
                        if field != 0 {
                            Err(SimulatorError::raised(format!(
                                "predict did not observe field {field}"
                            )))
                        } else {
                            self.model
                                .prepare_range(&held.model, planes, None, Some(team))
                                .map_err(model_error)
                        }
                    }
                    bands::BandBeam::Radial { pattern, centres } => {
                        let centre =
                            centres
                                .get(field)
                                .map(|(_, centre)| *centre)
                                .ok_or_else(|| {
                                    SimulatorError::raised(format!(
                                        "predict did not observe field {field}"
                                    ))
                                })?;
                        self.model
                            .prepare_range(&held.model, planes, Some((pattern, centre)), Some(team))
                            .map_err(model_error)
                    }
                    bands::BandBeam::Image {
                        image,
                        centres,
                        observer_position_itrf_m,
                        ..
                    } => self.prepare_image_beam_range(
                        &held.model,
                        image,
                        centres,
                        *observer_position_itrf_m,
                        field,
                        planes,
                        team,
                    ),
                };
                held.model.close_payload();
                result
            }
            StepGrids::Prepared(..) => Err(SimulatorError::raised(
                "the step's grids were prepared at predict",
            )),
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "image-beam preparation parameters"
    )]
    fn prepare_image_beam_range(
        &self,
        model: &SkyModel,
        image: &crate::predict::image_beam::ImageBeam,
        centres: &[image_beams::BeamCentre],
        observer_position_itrf_m: Option<[f64; 3]>,
        field: usize,
        planes: PlaneRange,
        team: &WorkerTeam,
    ) -> SimulatorResult<PreparedModelGrids> {
        let (key, angle, time) = centres
            .get(field)
            .ok_or_else(|| SimulatorError::raised("image-beam pointing was not prepared"))?;
        let frame = observer_position_itrf_m.map(|[x, y, z]| {
            use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame};
            MeasFrame::new()
                .with_measures(self.frame_measures.clone())
                .with_position(MPosition::new_itrf(x, y, z))
                .with_epoch(MEpoch::from_mjd(time / 86400., EpochRef::UTC))
        });
        self.model
            .prepare_image_beam_range(
                model,
                planes,
                image,
                key.0.map(f64::from_bits),
                *angle,
                frame.as_ref(),
                team,
            )
            .map_err(model_error)
    }
}
