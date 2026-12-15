// SPDX-License-Identifier: LGPL-3.0-or-later

//! The image centre (a fixed direction, the selected fields' ephemerides, or
//! a named or external ephemeris), its direction coordinate, and the image
//! coordinate system the products are written in.

use std::path::Path;

use casa_coordinates::{
    CoordinateSystem, CoordinateType, ObsInfo, SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::measures::{
    MeasFrame,
    direction::{DirectionRef, MDirection},
    epoch::MEpoch,
    frequency::FrequencyRef,
};
use casa_imaging_model::{
    DirectionCoordinateSpec, DirectionFrame, PhaseCentreLaw, PolarizationCoordinate, Projection,
    SkyDirection,
};
use casa_imaging_products::PrimaryBeamCentres;
use casa_ms::{EphemerisBudget, PhaseCentreEphemeris};
use casa_observation::Catalogue;

use super::PrepareError;
use super::domains::PreparedImageDomain;
use super::opening::OpenedStore;
use super::survey::Survey;
use crate::ImagingRequest;

/// The bytes a phase-centre ephemeris may hold, within the run's fixed
/// charges.
const EPHEMERIS_BUDGET: EphemerisBudget =
    EphemerisBudget::new(casa_imaging_runtime::BOOTSTRAP_SOURCE_BYTES);

/// The resolved image centre.
pub(super) struct Centre {
    pub(super) law: PhaseCentreLaw,
    pub(super) ephemeris: Option<PhaseCentreEphemeris>,
    /// The J2000 phase centre frame conversions are evaluated at.
    pub(super) phase: MDirection,
    /// The image's reference direction, in the frame the image records.
    pub(super) image_centre: MDirection,
    pub(super) direction: DirectionCoordinateSpec,
    /// The selected `FIELD_ID` used for spectral and visibility metadata.
    pub(super) field_id: usize,
}

/// Resolve the request's image centre over the surveyed fields.
pub(super) fn resolve_centre(
    request: &ImagingRequest,
    catalogue: &Catalogue,
    survey: &Survey,
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<Centre, PrepareError> {
    let default_field = *survey.fields.first().expect("nonempty selection");
    let phase_field = request.phasecenter_field.unwrap_or(default_field);
    let phase_field_id = usize::try_from(phase_field)
        .ok()
        .filter(|&id| id < catalogue.fields.len())
        .ok_or(PrepareError::PhaseCentreField {
            field: phase_field,
            field_count: catalogue.fields.len(),
        })?;
    // CASA reads the direction from the FIELD table independently of the
    // visibility selection. An unselected FIELD only supplies the direction.
    let reference_field = if survey.fields.contains(&phase_field) {
        phase_field
    } else {
        default_field
    };
    let field_id = usize::try_from(reference_field).expect("a surveyed field is a FIELD row");
    let mut stored_phase = catalogue.fields[phase_field_id].phase_centre.clone();
    let anchor_time = survey.image_time_mjd_seconds;
    let ephemeris_direction = |name: &str, ephemeris: &PhaseCentreEphemeris| {
        let direction = engine.ephemeris_direction_j2000(anchor_time, field_id, name, ephemeris)?;
        let (longitude, latitude) = direction.as_angles();
        Ok::<_, PrepareError>(SkyDirection::new(
            DirectionFrame::J2000,
            longitude,
            latitude,
        ))
    };
    let (law, ephemeris, main_direction) = match (
        request.phasecenter.as_deref(),
        request
            .phasecenter
            .as_deref()
            .and_then(main_phase_center_reference),
    ) {
        (None, _) => {
            let field_direction = field_reference_direction(
                survey,
                phase_field_id,
                engine,
                anchor_time,
                &mut stored_phase,
            )?;
            (
                PhaseCentreLaw::Fixed(field_direction),
                None,
                field_direction,
            )
        }
        (Some(text), Some(reference)) => {
            let [longitude, latitude] = parse_phase_center_angles(text)?;
            stored_phase = MDirection::from_angles(longitude, latitude, reference);
            let frame =
                engine.spectral_frame_observatory_direction(anchor_time, stored_phase.clone())?;
            let direction = j2000_phase_direction(&stored_phase, &frame)?;
            (PhaseCentreLaw::Fixed(direction), None, direction)
        }
        (Some("TRACKFIELD"), None) => {
            let ephemeris = PhaseCentreEphemeris::tracked_fields(
                catalogue,
                survey
                    .fields
                    .iter()
                    .map(|field| usize::try_from(*field).expect("a surveyed field is a FIELD row")),
            )?;
            let direction = ephemeris_direction("TRACKFIELD", &ephemeris)?;
            (
                PhaseCentreLaw::Ephemeris("TRACKFIELD".to_string()),
                Some(ephemeris),
                direction,
            )
        }
        (Some(text), None) => {
            let ephemeris = named_ephemeris(text, survey, engine)?;
            let direction = ephemeris_direction(text, &ephemeris)?;
            (
                PhaseCentreLaw::Ephemeris(text.to_string()),
                Some(ephemeris),
                direction,
            )
        }
    };
    let phase = MDirection::from_angles(
        main_direction.longitude_rad(),
        main_direction.latitude_rad(),
        DirectionRef::J2000,
    );
    let (image_centre, frame) = image_centre(
        request,
        engine,
        anchor_time,
        &phase,
        stored_phase,
        ephemeris.is_some(),
    )?;
    let (longitude, latitude) = image_centre.as_angles();
    refuse_ncp_at_equator(request.projection, latitude)?;
    Ok(Centre {
        law,
        ephemeris,
        phase,
        direction: direction_spec(
            request.imsize,
            request.cell,
            request.projection,
            frame,
            [longitude, latitude],
        ),
        image_centre,
        field_id,
    })
}

/// Where an analytic primary beam is centred on each image domain: the
/// pixel of every selected field's phase direction, in the domain's frame.
///
/// CASA centres one beam per field on its `PHASE_DIR` and sums them on every
/// image, outliers included (`SynthesisImagerVi2::makePrimaryBeam`,
/// `SIMapper::addPB`, `PBMath1D::apply`'s `toPixel`). A pointing 90° or more
/// from a domain's centre adds nothing there; CASA's `toPixel` fails for it
/// and `PBMath1D::apply` uses whatever pixel the failed call left.
///
/// Under a moving phase centre CASA shifts each field's beam with the source
/// ([`moving_pointings`]).
///
/// # Errors
///
/// A selected field that follows an ephemeris under a fixed phase centre;
/// a selected field whose `PHASE_DIR` polynomial has a nonzero rate, which
/// CASA evaluates at the field's first selected time; unreadable field
/// directions or ephemerides, frame conversions or projections.
pub(super) fn primary_beam_centres(
    domains: &[PreparedImageDomain],
    store: &OpenedStore,
    survey: &Survey,
    centre: &Centre,
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<PrimaryBeamCentres, PrepareError> {
    let pointings = match (&centre.ephemeris, &centre.law) {
        (Some(ephemeris), PhaseCentreLaw::Ephemeris(name)) => {
            moving_pointings(survey, centre, (name, ephemeris), engine)?
        }
        (Some(_), _) => return Err(PrepareError::MovingAnalyticPrimaryBeam),
        (None, _) => fixed_pointings(store, survey, engine)?,
    };
    domains
        .iter()
        .map(|domain| {
            let frame = domain
                .direction
                .reference_direction()
                .frame()
                .direction_ref();
            let coordinate = domain.coordinates.coordinate(
                domain
                    .coordinates
                    .find_coordinate(CoordinateType::Direction)
                    .expect("an image domain has a direction coordinate"),
            );
            let mut centres = Vec::with_capacity(pointings.len());
            for (field_id, pointing) in &pointings {
                let pointing = if frame == DirectionRef::J2000 {
                    pointing.clone()
                } else {
                    let measures = engine.spectral_frame_observatory_direction(
                        survey.image_time_mjd_seconds,
                        pointing.clone(),
                    )?;
                    pointing.convert_to(frame, &measures)?
                };
                let (longitude, latitude) = pointing.as_angles();
                let pixel =
                    pointing_pixel(coordinate, [longitude, latitude]).map_err(|source| {
                        PrepareError::PrimaryBeamPointing {
                            field_id: *field_id,
                            source,
                        }
                    })?;
                centres.extend(pixel);
            }
            Ok((domain.role.clone(), centres))
        })
        .collect()
}

/// Each selected field's fixed phase direction, in J2000.
fn fixed_pointings(
    store: &OpenedStore,
    survey: &Survey,
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<Vec<(usize, MDirection)>, PrepareError> {
    // Only an MSv2 states a field's direction as a polynomial in time; the
    // catalogue keeps its constant term.
    let field = store
        .msv2()
        .map(|observation| observation.measurement_set().field())
        .transpose()?;
    survey
        .fields
        .iter()
        .map(|field_id| {
            let field_id = usize::try_from(*field_id).expect("selected FIELD_IDs are nonnegative");
            if engine.field_moves(field_id) {
                return Err(PrepareError::MovingAnalyticPrimaryBeam);
            }
            if let Some(field) = &field
                && phase_direction_varies(field.phase_dir(field_id)?)
            {
                return Err(PrepareError::PolynomialFieldPrimaryBeam { field_id });
            }
            Ok((field_id, engine.field_direction_j2000(field_id)?.clone()))
        })
        .collect()
}

/// Each selected field's beam centre under a moving phase centre, as
/// `SynthesisImagerVi2::makePrimaryBeam` places it: the field's phase
/// centre at its first selected time, shifted by the source's motion
/// between then and the image epoch (`getMovingDirection` at both, their
/// difference of longitude and latitude added as `MDirection::shift` with
/// `trueAngle=False` adds it). For a field that tracks the source this is
/// the source at the image epoch, plus the field's offset from it.
fn moving_pointings(
    survey: &Survey,
    centre: &Centre,
    (name, ephemeris): (&str, &PhaseCentreEphemeris),
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<Vec<(usize, MDirection)>, PrepareError> {
    let image_epoch = survey.image_time_mjd_seconds;
    let (origin_longitude, origin_latitude) = engine
        .ephemeris_direction_j2000(image_epoch, centre.field_id, name, ephemeris)?
        .as_angles();
    survey
        .fields
        .iter()
        .map(|field_id| {
            let time = survey.first_time_of(*field_id).unwrap_or(image_epoch);
            let field_id = usize::try_from(*field_id).expect("selected FIELD_IDs are nonnegative");
            let (longitude, latitude) = engine
                .observation_direction_j2000(time, field_id)?
                .as_angles();
            let (moved_longitude, moved_latitude) = engine
                .ephemeris_direction_j2000(time, field_id, name, ephemeris)?
                .as_angles();
            let [longitude, latitude] = shifted_angles(
                [longitude, latitude],
                [
                    origin_longitude - moved_longitude,
                    origin_latitude - moved_latitude,
                ],
            );
            Ok((
                field_id,
                MDirection::from_angles(longitude, latitude, DirectionRef::J2000),
            ))
        })
        .collect()
}

/// casacore's `MVDirection::shift(lng, lat, False)`: the offsets added to
/// longitude and latitude, a latitude past a pole folded back over it.
fn shifted_angles(
    [longitude, latitude]: [f64; 2],
    [d_longitude, d_latitude]: [f64; 2],
) -> [f64; 2] {
    use std::f64::consts::{FRAC_PI_2, PI};
    let (longitude, latitude) = (longitude + d_longitude, latitude + d_latitude);
    if latitude > FRAC_PI_2 {
        [longitude + PI, PI - latitude]
    } else if latitude < -FRAC_PI_2 {
        [longitude + PI, -PI - latitude]
    } else {
        [longitude, latitude]
    }
}

/// Whether a `PHASE_DIR` polynomial, shaped `[2, NUM_POLY + 1]`, has a
/// nonzero rate term. A zero rate is the constant direction exactly.
fn phase_direction_varies(coefficients: &casa_core::ArrayValue) -> bool {
    match coefficients {
        casa_core::ArrayValue::Float64(coefficients) => coefficients
            .indexed_iter()
            .any(|(index, value)| index[1] > 0 && *value != 0.0),
        _ => false,
    }
}

/// The pixel of `pointing`, `[longitude, latitude]` in radians, on the
/// direction coordinate `coordinate`, or `None` when it lies 90° or more
/// from the coordinate's reference direction. The SIN projection would
/// otherwise mirror such a pointing onto the near hemisphere.
pub(crate) fn pointing_pixel(
    coordinate: &casa_coordinates::CoordinateModel,
    pointing: [f64; 2],
) -> Result<Option<[f64; 2]>, casa_coordinates::CoordinateError> {
    let reference = coordinate.reference_value();
    let cosine = reference[1].sin() * pointing[1].sin()
        + reference[1].cos() * pointing[1].cos() * (pointing[0] - reference[0]).cos();
    if cosine <= 0.0 {
        return Ok(None);
    }
    let pixel = coordinate.to_pixel(&pointing)?;
    Ok(Some([pixel[0], pixel[1]]))
}

/// casacore's `phaseDirMeas(field_id)` asked at no time, in J2000: the
/// field's `PHASE_DIR`, or, for a field that follows an ephemeris, the
/// body's direction at its FIELD row's `TIME` (an MSv4's: the field's first
/// selected time) offset by `PHASE_DIR`
/// (`MsCalEngine::moving_field_reference_direction`), which then also
/// replaces `stored`, the direction the image records. CASA's `tclean`
/// centres an image without a phase centre there and holds it fixed, also
/// over a field that moves (#987).
fn field_reference_direction(
    survey: &Survey,
    field_id: usize,
    engine: &casa_ms::derived::engine::MsCalEngine,
    anchor_time: f64,
    stored: &mut MDirection,
) -> Result<SkyDirection, PrepareError> {
    let first_time = survey
        .first_time_of(i32::try_from(field_id).expect("a FIELD row is an i32 id"))
        .unwrap_or(anchor_time);
    let j2000 = match engine.moving_field_reference_direction(field_id, first_time)? {
        Some(reference) => {
            let frame =
                engine.spectral_frame_observatory_direction(anchor_time, reference.clone())?;
            let j2000 = reference.convert_to(DirectionRef::J2000, &frame)?;
            *stored = reference;
            j2000
        }
        None => engine.field_direction_j2000(field_id)?.clone(),
    };
    let (longitude, latitude) = j2000.as_angles();
    Ok(SkyDirection::new(
        DirectionFrame::J2000,
        longitude,
        latitude,
    ))
}

/// The image's reference direction and the frame it records: ICRS at the
/// anchor time for a moving source, or the original frame of an admitted
/// literal or the selected field's stored direction for a fixed source.
fn image_centre(
    request: &ImagingRequest,
    engine: &casa_ms::derived::engine::MsCalEngine,
    anchor_time: f64,
    phase: &MDirection,
    stored_phase: MDirection,
    moving: bool,
) -> Result<(MDirection, DirectionFrame), PrepareError> {
    if moving {
        let frame = engine.spectral_frame_observatory_direction(anchor_time, phase.clone())?;
        return Ok((
            phase.convert_to(DirectionRef::ICRS, &frame)?,
            DirectionFrame::Icrs,
        ));
    }
    let fixed_literal = request
        .phasecenter
        .as_deref()
        .and_then(main_phase_center_reference)
        .is_some();
    let centre = if (request.phasecenter.is_none() || fixed_literal)
        && matches!(
            stored_phase.refer(),
            DirectionRef::J2000 | DirectionRef::ICRS | DirectionRef::B1950 | DirectionRef::GALACTIC
        ) {
        stored_phase
    } else {
        phase.clone()
    };
    let frame = match centre.refer() {
        DirectionRef::ICRS => DirectionFrame::Icrs,
        DirectionRef::B1950 => DirectionFrame::B1950,
        DirectionRef::GALACTIC => DirectionFrame::Galactic,
        _ => DirectionFrame::J2000,
    };
    Ok((centre, frame))
}

/// A named ephemeris (or an external table).
fn named_ephemeris(
    text: &str,
    survey: &Survey,
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<PhaseCentreEphemeris, PrepareError> {
    let ephemeris = if Path::new(text).is_dir() {
        PhaseCentreEphemeris::external(text, EPHEMERIS_BUDGET)?
    } else {
        PhaseCentreEphemeris::named(text, EPHEMERIS_BUDGET)?
    };
    // The engine observes each attached field towards its own body
    // (`MsCalEngine::with_field_ephemerides`); a body followed over fields
    // of which only some move is refused.
    let mut moving = 0;
    for field_id in &survey.fields {
        let field_id = usize::try_from(*field_id).expect("a surveyed field is a FIELD row");
        moving += usize::from(engine.field_moves(field_id));
    }
    if moving != 0 && moving != survey.fields.len() {
        return Err(PrepareError::MixedEphemerisFields);
    }
    Ok(ephemeris)
}

/// The image's observation record: telescope and observer of the selected
/// observations, the first selected time and the image centre. ALMA/ACA
/// combinations keep the first selected observation's label, as CASA does;
/// their heterogeneous dish response is planned separately.
pub(super) fn observation_info(
    catalogue: &Catalogue,
    survey: &Survey,
    centre: &Centre,
    engine: &casa_ms::derived::engine::MsCalEngine,
) -> Result<ObsInfo, PrepareError> {
    let mut labels = std::collections::BTreeSet::new();
    for id in &survey.observation_ids {
        let id = usize::try_from(*id).expect("a surveyed observation is an OBSERVATION row");
        labels.insert(match catalogue.observations.get(id) {
            Some(observation) => (
                observation.telescope.clone(),
                observation.observers.join(", "),
            ),
            None => (String::new(), String::new()),
        });
    }
    let alma_aca = labels
        .iter()
        .all(|(telescope, _)| matches!(telescope.as_str(), "ALMA" | "ACA"))
        && labels
            .iter()
            .map(|(_, observer)| observer)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == 1;
    if labels.len() != 1 && !alma_aca {
        return Err(PrepareError::ObservationLabels {
            observation_ids: survey.observation_ids.clone(),
            labels,
        });
    }
    let (telescope_name, observer) = if labels.len() == 1 {
        labels.pop_first().expect("one label pair")
    } else {
        let id = *survey
            .observation_ids
            .first()
            .expect("selected observations") as usize;
        let observation = &catalogue.observations[id];
        (
            observation.telescope.clone(),
            observation.observers.join(", "),
        )
    };
    // ObsInfo::toRecord uses MVDirection::get, preserving the signed atan2
    // endpoint rather than mapping an exactly positive pi to negative pi.
    let [pointing_x, pointing_y, _] = centre.image_centre.cosines();
    let pointing_longitude = if pointing_x == 0.0 && pointing_y == 0.0 {
        0.0
    } else {
        pointing_y.atan2(pointing_x)
    };
    Ok(ObsInfo::new(telescope_name)
        .with_observer(observer)
        .with_date(MEpoch::from_mjd(
            survey.image_time_mjd_seconds / 86_400.0,
            engine.time_reference(),
        ))
        .with_telescope_position(engine.observatory_position().clone())
        .with_pointing_center(pointing_longitude, centre.image_centre.as_angles().1))
}

/// Refuse `projection='NCP'` for an image centred on the celestial
/// equator, where its slant `cot δ₀` is infinite.
pub(super) fn refuse_ncp_at_equator(
    projection: Projection,
    latitude_rad: f64,
) -> Result<(), PrepareError> {
    if projection == Projection::Ncp && !(1.0 / latitude_rad.tan()).is_finite() {
        return Err(PrepareError::NcpAtEquator);
    }
    Ok(())
}

/// The direction coordinate of `image_size` (x, y) cells of `cell_arcsec`
/// (x, y) in `projection`, centred on `[longitude, latitude]` in `frame`,
/// as CASA's `buildCoordinateSystem` makes it. Its poles are WCSLIB's
/// defaults, which casacore takes when given none: the native pole's
/// longitude is 180° for a zenithal projection, whose latitude it fixes,
/// and for one that puts the reference on the native equator (`CAR`,
/// `SFL`, `MER`, `AIT`) 0°, or 180° for a reference south of the celestial
/// equator, with the celestial pole sought nearest +90°.
pub(super) fn direction_spec(
    image_size: [usize; 2],
    cell_arcsec: [f64; 2],
    projection: Projection,
    frame: DirectionFrame,
    [longitude, latitude]: [f64; 2],
) -> DirectionCoordinateSpec {
    let [cell_x, cell_y] = cell_arcsec.map(|cell| cell * std::f64::consts::PI / (180.0 * 3600.0));
    let poles = if projection.zenithal() {
        [180.0, 90.0]
    } else if latitude >= 0.0 {
        [0.0, 90.0]
    } else {
        [180.0, 90.0]
    };
    DirectionCoordinateSpec::new(
        projection,
        SkyDirection::new(frame, longitude, latitude),
        image_reference_pixel(image_size),
        [-cell_x, cell_y],
        [[1.0, 0.0], [0.0, 1.0]],
        poles,
    )
}

/// The spectral axis an image header records.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ImageSpectralCoordinate {
    pub(crate) frequency_reference: FrequencyRef,
    pub(crate) reference_frequency_hz: f64,
    pub(crate) increment_hz: f64,
    pub(crate) channel_table_hz: Option<Vec<f64>>,
    pub(crate) rest_frequency_hz: f64,
    /// The rest frequencies CASA lists after the active one: tclean's
    /// `restfreq` entries after its first (`buildCoordinateSystemCore`'s
    /// `setRestFrequencies(..., 0, true)`).
    pub(crate) additional_rest_frequencies_hz: Vec<f64>,
    /// Whether the axis declares no frame (`MFrequency::Undefined`), as
    /// CASA's `buildCoordinateSystemCore` writes a `cubedata` cube's axis
    /// unless it is in the rest frame: the data's frequencies, uncorrected.
    pub(crate) undefined_frame: bool,
}

impl ImageSpectralCoordinate {
    /// CASA's nominal increment is the mean of the stored table intervals.
    pub(super) fn tabular_increment_hz(table: &[f64]) -> f64 {
        let last = table.len() - 1;
        (table[last] - table[0]) / last.max(1) as f64
    }

    /// The native and CASA product-header coordinate use the same table.
    pub(super) fn coordinate(&self) -> SpectralCoordinate {
        let axis = match &self.channel_table_hz {
            Some(table) => SpectralCoordinate::from_tabular(
                self.frequency_reference,
                (0..table.len()).map(|pixel| pixel as f64).collect(),
                table.clone(),
                table[0],
                ImageSpectralCoordinate::tabular_increment_hz(table),
                0.0,
                self.rest_frequency_hz,
            )
            .expect("the compiled optical spectral table is nonempty"),
            None => SpectralCoordinate::new(
                self.frequency_reference,
                self.reference_frequency_hz,
                self.increment_hz,
                0.0,
                self.rest_frequency_hz,
            ),
        };
        let mut axis = axis.with_rest_frequencies(
            std::iter::once(self.rest_frequency_hz)
                .chain(self.additional_rest_frequencies_hz.iter().copied())
                .collect(),
        );
        if self.undefined_frame {
            axis = axis.with_undefined_frame();
        }
        axis
    }
}

/// The coordinate system of one image domain's products.
pub(super) fn image_coordinates(
    direction: DirectionCoordinateSpec,
    image_size: [usize; 2],
    polarizations: &[PolarizationCoordinate],
    spectral: &ImageSpectralCoordinate,
    observation: &ObsInfo,
) -> CoordinateSystem {
    let mut coordinates = CoordinateSystem::new();
    // The specification's coordinate, with the poles `direction_spec`
    // states (WCSLIB's defaults).
    debug_assert_eq!(
        direction.reference_pixel(),
        image_reference_pixel(image_size)
    );
    coordinates.add_coordinate(direction.coordinate());
    coordinates.add_coordinate(StokesCoordinate::new(
        polarizations.iter().copied().map(stokes_type).collect(),
    ));
    coordinates.add_coordinate(spectral.coordinate());
    *coordinates.obs_info_mut() = observation.clone();
    coordinates
}

/// CASA's direction reference pixel: half the image extent on each axis.
fn image_reference_pixel(image_size: [usize; 2]) -> [f64; 2] {
    image_size.map(|side| side as f64 / 2.0)
}

const fn stokes_type(coordinate: PolarizationCoordinate) -> StokesType {
    match coordinate {
        PolarizationCoordinate::StokesI => StokesType::I,
        PolarizationCoordinate::StokesQ => StokesType::Q,
        PolarizationCoordinate::StokesU => StokesType::U,
        PolarizationCoordinate::StokesV => StokesType::V,
        PolarizationCoordinate::CircularRr => StokesType::RR,
        PolarizationCoordinate::CircularRl => StokesType::RL,
        PolarizationCoordinate::CircularLr => StokesType::LR,
        PolarizationCoordinate::CircularLl => StokesType::LL,
        PolarizationCoordinate::LinearXx => StokesType::XX,
        PolarizationCoordinate::LinearXy => StokesType::XY,
        PolarizationCoordinate::LinearYx => StokesType::YX,
        PolarizationCoordinate::LinearYy => StokesType::YY,
    }
}

/// Express the fixed tracking direction in the planner's J2000 frame.
fn j2000_phase_direction(
    direction: &MDirection,
    frame: &MeasFrame,
) -> Result<SkyDirection, PrepareError> {
    let converted = direction.convert_to(DirectionRef::J2000, frame)?;
    let (longitude, latitude) = converted.as_angles();
    Ok(SkyDirection::new(
        DirectionFrame::J2000,
        longitude,
        latitude,
    ))
}

/// The frame of a fixed literal in the main image's phasecenter. A bare
/// ICRS token takes CASA's source-name route and is refused there.
fn main_phase_center_reference(text: &str) -> Option<DirectionRef> {
    let mut pieces = text.split_ascii_whitespace();
    match pieces.next()? {
        "J2000" => Some(DirectionRef::J2000),
        "B1950" => Some(DirectionRef::B1950),
        "ICRS" if pieces.next().is_some() => Some(DirectionRef::ICRS),
        _ => None,
    }
}

/// A fixed `J2000/B1950 <lon> <lat>` literal used by the existing alternate
/// PSF and outlier paths, with sexagesimal, degree or radian angles.
pub(super) fn parse_phase_center_direction(text: &str) -> Result<SkyDirection, PrepareError> {
    let frame = match text.split_whitespace().next() {
        Some(frame) if frame.eq_ignore_ascii_case("J2000") => DirectionFrame::J2000,
        Some(frame) if frame.eq_ignore_ascii_case("B1950") => DirectionFrame::B1950,
        _ => {
            return Err(PrepareError::PhaseCentreSyntax {
                text: text.to_string(),
            });
        }
    };
    let [longitude, latitude] = parse_phase_center_angles(text)?;
    Ok(SkyDirection::new(frame, longitude, latitude))
}

fn parse_phase_center_angles(text: &str) -> Result<[f64; 2], PrepareError> {
    let mut parts = text.split_whitespace();
    let (Some(_), Some(longitude), Some(latitude), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(PrepareError::PhaseCentreSyntax {
            text: text.to_string(),
        });
    };
    Ok([
        parse_phase_center_angle(longitude, true)?,
        parse_phase_center_angle(latitude, false)?,
    ])
}

fn parse_phase_center_angle(text: &str, longitude: bool) -> Result<f64, PrepareError> {
    let lower = text.to_ascii_lowercase();
    let angle = if let Some(radians) = lower.strip_suffix("rad") {
        radians.trim().parse::<f64>().ok()
    } else if let Some(degrees) = lower.strip_suffix("deg") {
        degrees.trim().parse::<f64>().ok().map(f64::to_radians)
    } else if longitude {
        parse_sexagesimal(text, true).map(|hours| hours * std::f64::consts::PI / 12.0)
    } else {
        parse_sexagesimal(text, false).map(f64::to_radians)
    };
    angle.ok_or_else(|| PrepareError::PhaseCentreAngle {
        angle: text.to_string(),
    })
}

fn parse_sexagesimal(text: &str, hours: bool) -> Option<f64> {
    let trimmed = text.trim();
    let sign = if trimmed.starts_with('-') { -1.0 } else { 1.0 };
    let body = trimmed.trim_start_matches(['+', '-']);
    let fields = if body.contains(':') {
        body.split(':').map(str::to_owned).collect::<Vec<_>>()
    } else if body.contains('h') || body.contains('d') || body.contains('m') || body.contains('s') {
        body.replace(['h', 'd', 'm', 's'], " ")
            .split_whitespace()
            .map(str::to_owned)
            .collect()
    } else if !hours && body.matches('.').count() >= 2 {
        let mut split = body.split('.');
        let major = split.next()?.to_owned();
        let minutes = split.next()?.to_owned();
        let seconds = split.collect::<Vec<_>>().join(".");
        vec![major, minutes, seconds]
    } else {
        return None;
    };
    let [major, minutes, seconds] = fields.as_slice() else {
        return None;
    };
    let major = major.parse::<f64>().ok()?;
    let minutes = minutes.parse::<f64>().ok()?;
    let seconds = seconds.parse::<f64>().ok()?;
    if !(major.is_finite()
        && minutes.is_finite()
        && seconds.is_finite()
        && (0.0..60.0).contains(&minutes)
        && (0.0..60.0).contains(&seconds))
    {
        return None;
    }
    Some(sign * (major.abs() + minutes / 60.0 + seconds / 3600.0))
}

#[cfg(test)]
mod tests {
    use casa_coordinates::{
        CoordinateModel, CoordinateType, DirectionCoordinate, Projection as CoordinateProjection,
        ProjectionType,
    };

    use super::*;

    /// `MVDirection::shift(lng, lat, False)` adds the offsets and folds a
    /// latitude past a pole back over it, half a turn round.
    #[test]
    fn a_shift_adds_the_offsets_and_folds_over_a_pole() {
        use std::f64::consts::{FRAC_PI_2, PI};
        assert_eq!(shifted_angles([1.0, 0.5], [0.25, -0.125]), [1.25, 0.375]);
        let [longitude, latitude] = shifted_angles([1.0, FRAC_PI_2 - 0.1], [0.0, 0.3]);
        assert!((longitude - (1.0 + PI)).abs() < 1e-15);
        assert!((latitude - (FRAC_PI_2 - 0.2)).abs() < 1e-15);
        let [longitude, latitude] = shifted_angles([0.0, -FRAC_PI_2 + 0.1], [0.0, -0.3]);
        assert!((longitude - PI).abs() < 1e-15);
        assert!((latitude - (-FRAC_PI_2 + 0.2)).abs() < 1e-15);
    }

    #[test]
    fn casa_direction_reference_pixel_uses_half_the_image_extent() {
        assert_eq!(image_reference_pixel([16, 16]), [8.0, 8.0]);
        assert_eq!(image_reference_pixel([120, 80]), [60.0, 40.0]);
        assert_eq!(image_reference_pixel([15, 16]), [7.5, 8.0]);
    }

    #[test]
    fn a_direction_coordinate_takes_each_axis_size_and_cell() {
        let spec = direction_spec(
            [120, 80],
            [8.0, 6.0],
            Projection::Sin,
            DirectionFrame::J2000,
            [0.0, 0.0],
        );
        let arcsec = std::f64::consts::PI / (180.0 * 3600.0);
        assert_eq!(spec.reference_pixel(), [60.0, 40.0]);
        let [x, y] = spec.increment_rad();
        assert!((x + 8.0 * arcsec).abs() < 1.0e-18 && (y - 6.0 * arcsec).abs() < 1.0e-18);
    }

    #[test]
    fn casa_phase_center_literal_preserves_recentered_chart_coordinates() {
        let direction = parse_phase_center_direction("J2000 19:58:40.895 +40.55.58.543")
            .expect("CASA outlier phase center");
        let expected_ra = (19.0 + 58.0 / 60.0 + 40.895 / 3600.0) * std::f64::consts::PI / 12.0;
        let expected_dec = (40.0 + 55.0 / 60.0 + 58.543 / 3600.0) * std::f64::consts::PI / 180.0;
        assert!((direction.longitude_rad() - expected_ra).abs() < 1.0e-14);
        assert!((direction.latitude_rad() - expected_dec).abs() < 1.0e-14);
    }

    #[test]
    fn an_explicit_icrs_phase_centre_is_a_fixed_main_direction() {
        let text = "ICRS -1.0494884409453524rad 0.7108217103529783rad";
        assert_eq!(main_phase_center_reference(text), Some(DirectionRef::ICRS));
        assert_eq!(
            parse_phase_center_angles(text).unwrap(),
            [-1.0494884409453524, 0.7108217103529783],
        );
        let [longitude, latitude] = parse_phase_center_angles(text).unwrap();
        let raw = MDirection::from_angles(longitude, latitude, DirectionRef::ICRS);
        let tracking = j2000_phase_direction(&raw, &MeasFrame::new()).unwrap();
        assert_eq!(tracking.frame(), DirectionFrame::J2000);
        // CASA's J2000 direction that was converted to the ICRS literal.
        let ra_error = (tracking.longitude_rad() + 1.0494882958398402 + std::f64::consts::PI)
            .rem_euclid(std::f64::consts::TAU)
            - std::f64::consts::PI;
        assert!(ra_error.abs() < 1e-12);
        assert!((tracking.latitude_rad() - 0.7108216989007741).abs() < 1e-12);
        assert_eq!(main_phase_center_reference("ICRS"), None);
        assert_eq!(main_phase_center_reference("ICRS "), None);
        assert!(matches!(
            parse_phase_center_angles("ICRS 19:59:28.500"),
            Err(PrepareError::PhaseCentreSyntax { .. })
        ));
        assert!(parse_phase_center_direction(text).is_err());
    }

    #[test]
    fn a_missing_or_unknown_phase_centre_frame_is_refused() {
        assert_eq!(
            parse_phase_center_direction("B1950 0rad 0rad")
                .unwrap()
                .frame(),
            DirectionFrame::B1950
        );
        for text in ["UNKNOWN 0rad 0rad", "J2000 0rad"] {
            assert!(
                matches!(
                    parse_phase_center_direction(text),
                    Err(PrepareError::PhaseCentreSyntax { .. })
                ),
                "{text}"
            );
        }
    }

    #[test]
    fn the_stokes_axis_lists_the_imaged_coordinate() {
        let coordinates = image_coordinates(
            direction_spec(
                [64, 64],
                [8.0, 8.0],
                Projection::Sin,
                DirectionFrame::J2000,
                [0.0, 0.0],
            ),
            [64, 64],
            &[PolarizationCoordinate::StokesQ],
            &ImageSpectralCoordinate {
                frequency_reference: FrequencyRef::LSRK,
                reference_frequency_hz: 1.0e9,
                increment_hz: 1.0,
                rest_frequency_hz: 1.0e9,
                channel_table_hz: None,
                additional_rest_frequencies_hz: Vec::new(),
                undefined_frame: false,
            },
            &ObsInfo::default(),
        );
        let index = coordinates
            .find_coordinate(CoordinateType::Stokes)
            .expect("polarization coordinate");
        let CoordinateModel::Stokes(stokes) = coordinates.coordinate(index) else {
            panic!("polarization coordinate has the wrong type");
        };
        assert_eq!(stokes.stokes(), [StokesType::Q]);
    }

    /// A pointing on the far hemisphere adds no beam. SIN now refuses that
    /// projection (#1808); imaging excludes it without requesting a pixel.
    #[test]
    fn a_pointing_beyond_ninety_degrees_has_no_pixel() {
        let cell = 1.0e-5;
        let coordinate = CoordinateModel::from(DirectionCoordinate::new(
            DirectionRef::J2000,
            CoordinateProjection::new(ProjectionType::SIN),
            [1.0, 0.4],
            [-cell, cell],
            [32.0, 32.0],
        ));
        let near = pointing_pixel(&coordinate, [1.0 + 10.0 * cell / 0.4_f64.cos(), 0.4])
            .expect("projection")
            .expect("a near pointing has a pixel");
        assert!((near[0] - 22.0).abs() < 1.0e-3, "{near:?}");
        assert!((near[1] - 32.0).abs() < 1.0e-3, "{near:?}");
        let antipode = [1.0 + std::f64::consts::PI, -0.4];
        assert!(matches!(
            coordinate.to_pixel(&antipode),
            Err(casa_coordinates::CoordinateError::OutsideProjectionDomain(
                _
            ))
        ));
        assert_eq!(
            pointing_pixel(&coordinate, antipode).expect("projection"),
            None
        );
        let beyond = [1.0 + 1.6, 0.0];
        assert_eq!(
            pointing_pixel(&coordinate, beyond).expect("projection"),
            None
        );
    }

    /// Only a nonzero rate makes a `PHASE_DIR` polynomial time-varying.
    #[test]
    fn a_phase_direction_varies_only_with_a_nonzero_rate() {
        use ndarray::ShapeBuilder as _;
        // Fortran order, as casacore stores it: lon0, lat0, lon1, lat1, ...
        let polynomial = |coefficients: &[f64]| {
            casa_core::ArrayValue::Float64(
                ndarray::ArrayD::from_shape_vec(
                    ndarray::IxDyn(&[2, coefficients.len() / 2]).f(),
                    coefficients.to_vec(),
                )
                .expect("[2, NUM_POLY + 1]"),
            )
        };
        assert!(!phase_direction_varies(&polynomial(&[1.0, 0.4])));
        assert!(!phase_direction_varies(&polynomial(&[1.0, 0.4, 0.0, 0.0])));
        assert!(phase_direction_varies(&polynomial(&[
            1.0, 0.4, 1.0e-9, 0.0
        ])));
        assert!(phase_direction_varies(&polynomial(&[
            1.0, 0.4, 0.0, -1.0e-9
        ])));
    }

    /// Each projection's direction coordinate, as `direction_spec` states
    /// it for tclean's image, places pixels as CASA 6.7.6.14 does: the world
    /// directions of six pixels of the 100 × 100 image of 8″ cells tclean
    /// makes of refim_twochan.ms in each projection, read with casatools
    /// (`tests/data/projections-casa-6.7.6.14.json`, written by
    /// `tools/casa-compat/probe_tclean_projections.py`), and of the same
    /// images centred at declination −40.7°, where a projection whose
    /// reference is on its native equator takes the native pole at 180°,
    /// and at 0°, where that native pole is the celestial north pole.
    /// CASA writes every projection with the parameters `[0, 0]` and NCP as
    /// a slanted SIN.
    /// NCP is undefined for an image centred on the celestial equator,
    /// where its slant `cot δ₀` is infinite: casa-rs refuses it where CASA
    /// writes `[0, inf]` and places every pixel at NaN.
    #[test]
    fn ncp_on_the_celestial_equator_is_refused() {
        assert!(matches!(
            refuse_ncp_at_equator(Projection::Ncp, 0.0),
            Err(PrepareError::NcpAtEquator)
        ));
        assert!(refuse_ncp_at_equator(Projection::Ncp, 1e-6).is_ok());
        assert!(refuse_ncp_at_equator(Projection::Sin, 0.0).is_ok());
        assert!(refuse_ncp_at_equator(Projection::Car, 0.0).is_ok());
    }

    #[test]
    fn each_projection_places_pixels_as_casa_does() {
        let casa: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/data/projections-casa-6.7.6.14.json"
        ))
        .expect("CASA's projections");
        let numbers = |value: &serde_json::Value| -> Vec<f64> {
            value
                .as_array()
                .expect("an array")
                .iter()
                .map(|value| value.as_f64().expect("a number"))
                .collect()
        };
        let native_equator = [
            ("CAR", Projection::Car),
            ("SFL", Projection::Sfl),
            ("PAR", Projection::Par),
            ("MOL", Projection::Mol),
            ("PCO", Projection::Pco),
            ("TSC", Projection::Tsc),
            ("CSC", Projection::Csc),
            ("QSC", Projection::Qsc),
            ("MER", Projection::Mer),
            ("AIT", Projection::Ait),
        ];
        let north = [
            ("AZP", Projection::Azp),
            ("SZP", Projection::Szp),
            ("AIR", Projection::Air),
            ("SIN", Projection::Sin),
            ("NCP", Projection::Ncp),
            ("TAN", Projection::Tan),
            ("ARC", Projection::Arc),
            ("STG", Projection::Stg),
            ("ZEA", Projection::Zea),
        ];
        let south = [
            ("AZP", Projection::Azp),
            ("SZP", Projection::Szp),
            ("AIR", Projection::Air),
            ("SIN", Projection::Sin),
            ("NCP", Projection::Ncp),
            ("TAN", Projection::Tan),
        ];
        let equator = [("SIN", Projection::Sin), ("TAN", Projection::Tan)];
        let cases = [
            (&casa["projections"], north.as_slice()),
            (&casa["south"]["projections"], south.as_slice()),
            (&casa["equator"]["projections"], equator.as_slice()),
        ]
        .into_iter()
        .flat_map(|(images, additional)| {
            additional
                .iter()
                .copied()
                .chain(native_equator)
                .map(move |kind| (images, kind))
        });
        for (images, (name, projection)) in cases {
            let entry = &images[name];
            let reference = numbers(&entry["crval_rad"]);
            let spec = direction_spec(
                [100, 100],
                [8.0, 8.0],
                projection,
                DirectionFrame::J2000,
                [reference[0], reference[1]],
            );
            let coordinate = spec.coordinate();
            assert_eq!(
                coordinate.projection().name(),
                entry["projection"].as_str().expect("a name"),
                "{name}"
            );
            assert_eq!(
                coordinate.projection().parameters(),
                numbers(&entry["projection_parameters"]),
                "{name}"
            );
            let pixels = entry["pixels"].as_array().expect("pixels");
            let worlds = entry["worlds_rad"].as_array().expect("worlds");
            let back_pixels = entry["pixels_from_world"].as_array().unwrap_or(pixels);
            assert_eq!(pixels.len(), worlds.len());
            assert_eq!(pixels.len(), back_pixels.len());
            for ((pixel, world), back_pixel) in pixels.iter().zip(worlds).zip(back_pixels) {
                let pixel = numbers(pixel);
                let world = numbers(world);
                let ours = coordinate
                    .pixel_to_world([pixel[0], pixel[1]])
                    .expect("a direction");
                let longitude = (ours[0] - world[0] + std::f64::consts::PI)
                    .rem_euclid(std::f64::consts::TAU)
                    - std::f64::consts::PI;
                assert!(
                    longitude.abs() < 1e-12 && (ours[1] - world[1]).abs() < 1e-12,
                    "{name} {pixel:?}: {ours:?}, CASA {world:?}"
                );
                let back = coordinate
                    .world_to_pixel([world[0], world[1]])
                    .expect("a pixel");
                let expected = numbers(back_pixel);
                assert!(
                    (back[0] - expected[0]).abs() < 1e-7 && (back[1] - expected[1]).abs() < 1e-7,
                    "{name} {world:?}: {back:?}, CASA's {expected:?}"
                );
            }
        }
    }
}
