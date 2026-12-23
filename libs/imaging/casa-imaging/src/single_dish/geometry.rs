// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve automatic spatial geometry (`cell`, `phasecenter`, `imsize`) and moving-source modes.

use std::f64::consts::{PI, TAU};
use std::sync::Arc;

use casa_coordinates::{DirectionCoordinate, Projection, ProjectionType};
use casa_core::measures::MeasuresProvider;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frame::MeasFrame;
use casa_core::quanta::{Quantity, Unit};
use casa_imaging_runtime::{Demand, admit};
use casa_observation::{
    AccessRequest, AntennaId, BatchBuffers, Catalogue, CorrelationRequest, FieldId, FieldSelection,
    Grouping, Observation, PartitionId, ReadEvent, Roles, ScanId, TimeSelection, WeightRequest,
};
use serde_json::Value;

use super::{MovingSource, TotalPowerError, failure, pointing};
use crate::RunContext;

const GEOMETRY_BATCH_BYTES: usize = 4 << 20;
const ARCSEC_PER_RAD: f64 = 180.0 * 3600.0 / PI;

pub(super) struct GeometrySpec<'a> {
    pub(super) size_arg: &'a [Value],
    pub(super) cell_arg: &'a [Value],
    pub(super) phasecenter: &'a str,
    pub(super) frequency_hz: f64,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_direction_and_size(
    observation: &dyn Observation,
    partitions: &[PartitionId],
    selected_fields: &[FieldId],
    selected_antennas: &[AntennaId],
    selected_scans: &[ScanId],
    spec: GeometrySpec<'_>,
    context: &RunContext,
) -> Result<(DirectionCoordinate, [usize; 2], Option<MovingSource>), TotalPowerError> {
    let catalogue = observation.catalogue();
    let dish_m = first_selected_dish_diameter_m(catalogue, partitions[0], selected_antennas)?;
    let cell = resolve_cell_from_dish(dish_m, spec.cell_arg, spec.frequency_hz)?;
    let parsed_phase = parse_phasecenter(catalogue, spec.phasecenter)?;
    let need_extent = needs_pointing_extent(spec.size_arg, parsed_phase);

    let (center, extent, base_frame, moving_source) = if need_extent {
        let base_frame = parsed_phase.frame();
        let moving = parsed_phase.moving();
        let _admit = admit(
            &context.host,
            &context.policy,
            &Demand {
                phase: "total-power automatic geometry",
                memory: (4 * GEOMETRY_BATCH_BYTES) as u64,
            },
        )
        .map_err(failure)?;
        let _measures_admit = admit(
            &context.host,
            &context.policy,
            &Demand {
                phase: "total-power geometry measures",
                memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
            },
        )
        .map_err(failure)?;
        let measures = casa_ms::open_measures_runtime().map_err(failure)?;
        let mut bounds = SkyBounds::default();
        let mut first_moving_center = None;
        accumulate_pointing_extent(
            observation,
            partitions,
            selected_fields,
            selected_antennas,
            selected_scans,
            base_frame,
            moving,
            &measures,
            &mut bounds,
            &mut first_moving_center,
            context,
        )?;
        let stats = bounds.finish(first_moving_center)?;
        let center = match parsed_phase {
            PhaseSpec::Fixed { center, .. } => center,
            PhaseSpec::Auto { .. } | PhaseSpec::Moving { .. } => task_center(stats.center)?,
        };
        (center, Some(stats.extent), base_frame, moving)
    } else {
        let PhaseSpec::Fixed { frame, center } = parsed_phase else {
            unreachable!("explicit fixed phasecenter handled when extent not required");
        };
        (center, None, frame, None)
    };

    build_direction_and_size(
        base_frame,
        center,
        cell,
        spec.size_arg,
        extent,
        moving_source,
    )
}

/// Resolve spatial geometry across multiple observations opened sequentially.
pub(super) fn resolve_direction_and_size_multi<F>(
    first_catalogue: &Catalogue,
    first_dish_m: Option<f64>,
    spec: GeometrySpec<'_>,
    measures: &Arc<dyn MeasuresProvider>,
    context: &RunContext,
    visit_observations: F,
) -> Result<(DirectionCoordinate, [usize; 2], Option<MovingSource>), TotalPowerError>
where
    F: FnOnce(
        &mut SkyBounds,
        &mut Option<[f64; 2]>,
        DirectionRef,
        Option<MovingSource>,
    ) -> Result<(), TotalPowerError>,
{
    let cell = resolve_cell_from_dish(first_dish_m, spec.cell_arg, spec.frequency_hz)?;
    let parsed_phase = parse_phasecenter(first_catalogue, spec.phasecenter)?;
    let need_extent = needs_pointing_extent(spec.size_arg, parsed_phase);
    let _ = measures;

    let (center, extent, base_frame, moving_source) = if need_extent {
        let base_frame = parsed_phase.frame();
        let moving = parsed_phase.moving();
        let _admit = admit(
            &context.host,
            &context.policy,
            &Demand {
                phase: "total-power automatic geometry",
                memory: (4 * GEOMETRY_BATCH_BYTES) as u64,
            },
        )
        .map_err(failure)?;
        let mut bounds = SkyBounds::default();
        let mut first_moving_center = None;
        visit_observations(&mut bounds, &mut first_moving_center, base_frame, moving)?;
        let stats = bounds.finish(first_moving_center)?;
        let center = match parsed_phase {
            PhaseSpec::Fixed { center, .. } => center,
            PhaseSpec::Auto { .. } | PhaseSpec::Moving { .. } => task_center(stats.center)?,
        };
        (center, Some(stats.extent), base_frame, moving)
    } else {
        let PhaseSpec::Fixed { frame, center } = parsed_phase else {
            unreachable!("explicit fixed phasecenter handled when extent not required");
        };
        (center, None, frame, None)
    };

    build_direction_and_size(
        base_frame,
        center,
        cell,
        spec.size_arg,
        extent,
        moving_source,
    )
}

fn needs_pointing_extent(size_arg: &[Value], parsed_phase: PhaseSpec) -> bool {
    size_arg.is_empty()
        || size_arg.iter().any(|v| v.as_i64().is_some_and(|n| n <= 0))
        || matches!(
            parsed_phase,
            PhaseSpec::Auto { .. } | PhaseSpec::Moving { .. }
        )
}

fn build_direction_and_size(
    base_frame: DirectionRef,
    center: [f64; 2],
    cell: [f64; 2],
    size_arg: &[Value],
    extent: Option<[f64; 2]>,
    moving_source: Option<MovingSource>,
) -> Result<(DirectionCoordinate, [usize; 2], Option<MovingSource>), TotalPowerError> {
    let size = resolve_imsize(size_arg, extent, cell)?;
    let direction = DirectionCoordinate::new(
        base_frame,
        Projection::new(ProjectionType::SIN),
        center,
        [-cell[0], cell[1]],
        [(size[0] / 2) as f64, (size[1] / 2) as f64],
    );
    Ok((direction, size, moving_source))
}

/// First selected autocorrelation antenna's dish diameter in metres.
pub(super) fn first_selected_dish_diameter_m(
    catalogue: &Catalogue,
    first_partition: PartitionId,
    selected_antennas: &[AntennaId],
) -> Result<Option<f64>, TotalPowerError> {
    let entry = catalogue.partition(first_partition);
    let ant_id = if let Some(&id) = selected_antennas.first() {
        Some(id)
    } else {
        entry
            .baselines
            .iter()
            .find(|b| b.is_auto())
            .map(|b| b.antenna1)
    };
    let Some(ant_id) = ant_id else {
        return Ok(None);
    };
    let dish_m = catalogue
        .antennas
        .get(ant_id.0 as usize)
        .ok_or_else(|| failure("invalid antenna index"))?
        .dish_diameter
        .get_value_in(&Unit::new("m").map_err(failure)?)
        .map_err(failure)?;
    Ok(Some(dish_m))
}

/// `task_tsdimaging._get_pointing_extent` passes the formatted direction
/// to the gridder. At solar map scales a fraction of a pixel can change
/// the lookup of a gridding-kernel tap and the weight mask.
fn task_center(center: [f64; 2]) -> Result<[f64; 2], TotalPowerError> {
    let component = |angle: f64, format: &str| {
        let radians = Quantity::new(angle, "rad").map_err(failure)?;
        let text = casa_core::quanta::casacore::formxxx(&radians, format, 2)
            .map_err(failure)?
            .ok_or_else(|| failure("invalid phase center format"))?;
        quantity(&text, "rad")
    };
    Ok([component(center[0], "hms")?, component(center[1], "dms")?])
}

#[derive(Clone, Copy)]
enum PhaseSpec {
    Auto {
        frame: DirectionRef,
    },
    Fixed {
        frame: DirectionRef,
        center: [f64; 2],
    },
    Moving {
        source: MovingSource,
        frame: DirectionRef,
    },
}

impl PhaseSpec {
    fn frame(self) -> DirectionRef {
        match self {
            Self::Auto { frame } | Self::Fixed { frame, .. } | Self::Moving { frame, .. } => frame,
        }
    }

    fn moving(self) -> Option<MovingSource> {
        match self {
            Self::Moving { source, .. } => Some(source),
            _ => None,
        }
    }
}

fn parse_phasecenter(
    catalogue: &Catalogue,
    phasecenter: &str,
) -> Result<PhaseSpec, TotalPowerError> {
    let trimmed = phasecenter.trim();
    if trimmed.is_empty() {
        return Ok(PhaseSpec::Auto {
            frame: DirectionRef::J2000,
        });
    }
    let upper = trimmed.to_ascii_uppercase();
    if upper == "TRACKFIELD" {
        return Ok(PhaseSpec::Moving {
            source: MovingSource::TrackField,
            frame: DirectionRef::J2000,
        });
    }
    if is_ephemeris_body_name(&upper)
        && let Ok(body_ref) = upper.parse::<DirectionRef>()
    {
        return Ok(PhaseSpec::Moving {
            source: MovingSource::Body(body_ref),
            frame: DirectionRef::J2000,
        });
    }
    if trimmed.chars().all(|c| c.is_ascii_digit())
        && let Ok(field_id) = trimmed.parse::<usize>()
    {
        let field = catalogue
            .fields
            .get(field_id)
            .ok_or_else(|| failure(format!("field id {field_id} is out of range")))?;
        if field.ephemeris.is_some() {
            return Ok(PhaseSpec::Auto {
                frame: DirectionRef::J2000,
            });
        }
        let (lon, lat) = field.phase_centre.as_angles();
        return Ok(PhaseSpec::Fixed {
            frame: field.phase_centre.refer(),
            center: [lon, lat],
        });
    }
    let parts: Vec<_> = trimmed.split_whitespace().collect();
    let [frame, longitude, latitude] = parts.as_slice() else {
        return Err(failure(
            "phasecenter requires a frame, longitude and latitude",
        ));
    };
    let frame = frame.parse::<DirectionRef>().map_err(failure)?;
    Ok(PhaseSpec::Fixed {
        frame,
        center: [quantity(longitude, "rad")?, quantity(latitude, "rad")?],
    })
}

fn is_ephemeris_body_name(upper: &str) -> bool {
    matches!(
        upper,
        "MERCURY"
            | "VENUS"
            | "MARS"
            | "JUPITER"
            | "SATURN"
            | "URANUS"
            | "NEPTUNE"
            | "PLUTO"
            | "SUN"
            | "MOON"
    )
}

fn resolve_cell_from_dish(
    dish_m: Option<f64>,
    cell_arg: &[Value],
    frequency_hz: f64,
) -> Result<[f64; 2], TotalPowerError> {
    if cell_arg.is_empty() || cell_arg.iter().all(|v| v == "") {
        let dish_m =
            dish_m.ok_or_else(|| failure("no antenna found to compute automatic cell size"))?;
        if !dish_m.is_finite() || dish_m <= 0.0 || !frequency_hz.is_finite() || frequency_hz <= 0.0
        {
            return Err(failure(
                "dish diameter and frequency must be positive to compute cell size",
            ));
        }
        // Matches CASA task_tsdimaging.py:_calc_PB (1.175 * lambda / D) / 3.0.
        let wavelength_m = 0.299_792_4 / (frequency_hz / 1.0e9);
        let pb_arcsec = 1.175 * (wavelength_m / dish_m) * ARCSEC_PER_RAD;
        let cell_rad = (pb_arcsec / 3.0) / ARCSEC_PER_RAD;
        return Ok([cell_rad, cell_rad]);
    }
    let axis_cell = |axis: usize| -> Result<f64, TotalPowerError> {
        let text = cell_arg
            .get(axis)
            .unwrap_or(&cell_arg[0])
            .as_str()
            .ok_or_else(|| failure("cell must contain angular quantities"))?;
        let cell = quantity(text, "rad")?.abs();
        if !cell.is_finite() || cell == 0.0 {
            return Err(failure("cell must be finite and nonzero"));
        }
        Ok(cell)
    };
    Ok([axis_cell(0)?, axis_cell(1)?])
}

fn resolve_imsize(
    size_arg: &[Value],
    extent: Option<[f64; 2]>,
    cell: [f64; 2],
) -> Result<[usize; 2], TotalPowerError> {
    if !size_arg.is_empty() && size_arg.iter().all(|v| v.as_i64().is_some_and(|n| n > 0)) {
        let axis_size = |axis: usize| -> Result<usize, TotalPowerError> {
            size_arg
                .get(axis)
                .unwrap_or(&size_arg[0])
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| failure("imsize requires one or two positive integer dimensions"))
        };
        return Ok([axis_size(0)?, axis_size(1)?]);
    }
    let [width, height] =
        extent.ok_or_else(|| failure("cannot compute automatic imsize without pointing extent"))?;
    let nx = (width / cell[0]).ceil().max(1.0) as usize + 1;
    let ny = (height / cell[1]).ceil().max(1.0) as usize + 1;
    Ok([nx, ny])
}

struct PointingExtent {
    center: [f64; 2],
    extent: [f64; 2],
}

#[allow(clippy::too_many_arguments)]
pub(super) fn accumulate_pointing_extent(
    observation: &dyn Observation,
    partitions: &[PartitionId],
    selected_fields: &[FieldId],
    selected_antennas: &[AntennaId],
    selected_scans: &[ScanId],
    out_frame: DirectionRef,
    moving_source: Option<MovingSource>,
    measures: &Arc<dyn MeasuresProvider>,
    bounds: &mut SkyBounds,
    first_moving_center: &mut Option<[f64; 2]>,
    context: &RunContext,
) -> Result<(), TotalPowerError> {
    let fields_sel = if selected_fields.is_empty() {
        FieldSelection::All
    } else {
        FieldSelection::Only(selected_fields.to_vec())
    };
    let filter_scans = !selected_scans.is_empty();

    for &partition in partitions {
        let entry = observation.catalogue().partition(partition);
        let group = ["corrected", "float", "base"]
            .into_iter()
            .find_map(|name| entry.data_group(name).map(|(_, group)| group))
            .ok_or_else(|| failure("no total-power data group"))?;
        let access = AccessRequest {
            partitions: vec![partition],
            data_group: group.name.clone(),
            roles: Roles {
                values: false,
                flags: false,
                weights: false,
                uvw: false,
                time_centroid: false,
                interval: true,
                exposure: false,
                scan: filter_scans,
            },
            weights: WeightRequest::Stored,
            channels: 0..1,
            times: TimeSelection::All,
            fields: fields_sel.clone(),
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: GEOMETRY_BATCH_BYTES,
        };
        let mut traversal = observation.bind_read(&access).map_err(failure)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(failure)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            let per_time = batch.samples_per_time();
            let mut row_idx = 0usize;
            pointing::visit_directions(
                observation,
                &batch,
                out_frame,
                measures,
                selected_antennas,
                selected_fields,
                context,
                |entry| {
                    let row = row_idx;
                    row_idx += 1;
                    if filter_scans
                        && let Some(scans) = batch.scan
                        && !selected_scans.contains(&scans[row / per_time])
                    {
                        return Ok(());
                    }
                    let Some(sample) = entry else { return Ok(()) };
                    let mut lon = sample.direction_rad[0];
                    let mut lat = sample.direction_rad[1];
                    if let Some(source) = moving_source {
                        let frame = MeasFrame::new()
                            .with_measures(measures.clone())
                            .with_epoch(sample.epoch.clone())
                            .with_position(sample.antenna_position.clone());
                        let act = moving_direction(
                            source,
                            sample.field_ephemeris.as_deref(),
                            &frame,
                            out_frame,
                        )?;
                        let (act_lon, act_lat) = act.as_angles();
                        let first = *first_moving_center.get_or_insert([act_lon, act_lat]);
                        lon = lon + first[0] - act_lon;
                        lat = lat + first[1] - act_lat;
                    }
                    bounds.add(lon, lat);
                    Ok(())
                },
            )?;
        }
    }
    Ok(())
}

pub(super) fn moving_direction(
    source: MovingSource,
    ephemeris: Option<&casa_observation::FieldEphemeris>,
    frame: &MeasFrame,
    out_frame: DirectionRef,
) -> Result<MDirection, TotalPowerError> {
    let body_dir = match source {
        MovingSource::Body(body_ref) => MDirection::from_angles(0.0, 0.0, body_ref),
        MovingSource::TrackField => {
            let ephem = ephemeris.ok_or_else(|| {
                failure("TRACKFIELD requested for a field without an attached ephemeris")
            })?;
            let epoch = frame
                .epoch()
                .ok_or_else(|| failure("missing sample epoch for ephemeris"))?;
            let tdb_mjd = epoch
                .convert_to(casa_core::measures::epoch::EpochRef::TDB, frame)
                .map_err(failure)?
                .value()
                .as_mjd();
            let sample = ephem
                .sample(tdb_mjd)
                .ok_or_else(|| failure("epoch outside field ephemeris coverage"))?;
            let obs_pos = frame
                .position()
                .ok_or_else(|| failure("missing antenna position for ephemeris"))?;
            let j2000 = casa_core::measures::ephemeris::topocentric_j2000(
                sample.position_m,
                ephem.frame(),
                obs_pos,
                frame,
            )
            .map_err(failure)?;
            let azel = j2000
                .convert_to(DirectionRef::AZEL, frame)
                .map_err(failure)?;
            return azel.convert_to(out_frame, frame).map_err(failure);
        }
    };
    let azel = body_dir
        .convert_to(DirectionRef::AZEL, frame)
        .map_err(failure)?;
    azel.convert_to(out_frame, frame).map_err(failure)
}

/// Keep both possible unwraps while computing the sample variance. This
/// avoids retaining two vectors of sky coordinates across traversal batches.
#[derive(Default)]
pub(super) struct SkyBounds {
    count: usize,
    mean: f64,
    m2: f64,
    longitude: [[f64; 2]; 3],
    latitude: [f64; 2],
}

impl SkyBounds {
    fn add(&mut self, lon: f64, lat: f64) {
        let update = |bounds: &mut [f64; 2], x: f64| {
            *bounds = if self.count == 0 {
                [x, x]
            } else {
                [bounds[0].min(x), bounds[1].max(x)]
            };
        };
        update(&mut self.latitude, lat);
        update(&mut self.longitude[0], lon);
        update(
            &mut self.longitude[1],
            if lon < 0. { lon + TAU } else { lon },
        );
        update(
            &mut self.longitude[2],
            if lon < PI { lon + TAU } else { lon },
        );
        self.count += 1;
        let delta = lon - self.mean;
        self.mean += delta / self.count as f64;
        self.m2 += delta * (lon - self.mean);
    }

    fn longitude_range(&self) -> Result<[f64; 2], TotalPowerError> {
        if self.count == 0 {
            return Err(failure(
                "Failed to derive map extent from the MSs: no valid pointing samples.",
            ));
        }
        if self.count > 1 && (self.m2 / (self.count - 1) as f64).sqrt() > TAU / 3.0 {
            if self.mean.abs() < PI / 2. {
                return Ok(self.longitude[1]);
            }
            if (self.mean - PI).abs() < PI / 2. {
                return Ok(self.longitude[2]);
            }
        }
        Ok(self.longitude[0])
    }

    fn finish(
        &self,
        first_moving_center: Option<[f64; 2]>,
    ) -> Result<PointingExtent, TotalPowerError> {
        let [min_lon, max_lon] = self.longitude_range()?;
        let [min_lat, max_lat] = self.latitude;
        let center =
            first_moving_center.unwrap_or([0.5 * (min_lon + max_lon), 0.5 * (min_lat + max_lat)]);
        let decl_corr = center[1].cos().abs().max(1.0e-8);
        Ok(PointingExtent {
            center,
            extent: [(max_lon - min_lon) * decl_corr, max_lat - min_lat],
        })
    }
}

fn quantity(text: &str, unit: &str) -> Result<f64, TotalPowerError> {
    Quantity::read(text)
        .map_err(failure)?
        .get_value_in(&Unit::new(unit).map_err(failure)?)
        .map_err(failure)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_center_matches_casa_task_angle_precision() {
        // PM03, ALMA Sunspot Band 6. The public task passed
        // J2000 17:44:09.96 -023.23.13.143 to the synthesis imager.
        let center = task_center([4.643300300491827, -0.4081798779904005]).unwrap();
        assert!((center[0] - 4.643300121944494).abs() < 1e-14);
        assert!((center[1] + 0.4081798758201157).abs() < 1e-14);
        let wrap = task_center([-1e-14, 0.0]).unwrap();
        assert!(wrap[0].sin().abs() < 1e-13);
    }

    #[test]
    fn extent_keeps_the_short_arc_across_either_longitude_wrap() {
        assert!(SkyBounds::default().longitude_range().is_err());
        for (input, start) in [
            ([0.2, 0.3], 0.2),
            ([-PI + 0.05, PI - 0.05], PI - 0.05),
            ([TAU - 0.05, 0.05], TAU - 0.05),
        ] {
            let mut b = SkyBounds::default();
            for i in 0..100_000 {
                b.add(input[i % 2], i as f64 * 1e-6);
            }
            let [lo, hi] = b.longitude_range().unwrap();
            assert!((lo - start).abs() < 1e-12 && (hi - lo - 0.1).abs() < 1e-12);
            assert_eq!(b.latitude, [0., 99_999. * 1e-6]);
        }
    }

    #[test]
    fn parses_guide27_sexagesimal_phasecenter() {
        let cat = Catalogue::default();
        let PhaseSpec::Fixed { frame, center } =
            parse_phasecenter(&cat, "J2000 12h22m54.9 +15d49m15").unwrap()
        else {
            panic!("expected fixed J2000 phasecenter");
        };
        assert_eq!(frame, DirectionRef::J2000);
        let expected_ra = (12.0_f64 + 22.0 / 60.0 + 54.9 / 3600.0) * 15.0_f64.to_radians();
        let expected_dec = (15.0_f64 + 49.0 / 60.0 + 15.0 / 3600.0).to_radians();
        assert!((center[0] - expected_ra).abs() < 1e-12);
        assert!((center[1] - expected_dec).abs() < 1e-12);
    }
}
