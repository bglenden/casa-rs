// SPDX-License-Identifier: LGPL-3.0-or-later
//! The engine of an observation's catalogue, whatever its store
//! ([`MsCalEngine::from_catalogue`]).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use casa_core::measures::MeasuresProvider;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::epoch::EpochRef;
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::position::MPosition;
use casa_observation::Catalogue;

use super::{AttachedFieldEphemeris, FeedMount, FieldMotion, MsCalEngine};
use crate::error::MsResult;

impl MsCalEngine {
    /// An engine over the observation `catalogue` describes, whatever its
    /// store, evaluating every frame conversion with `measures`: what
    /// [`Self::with_measures`] and [`Self::with_field_ephemerides`] read from
    /// a MeasurementSet's subtables, read from the catalogue. Its antennas
    /// and their mounts, the observatory its first observation's telescope
    /// names (else its first antenna, as CASA's array reference), its
    /// fields' phase centres, the epochs they are stated at and the
    /// ephemerides they follow, and the time scale of its partitions' times
    /// (`UTC` without a partition).
    ///
    /// For a MeasurementSet's catalogue this is the engine
    /// [`Self::with_measures`] builds, field ephemerides attached: the MSv2
    /// adapter reads the same subtables the same way (law
    /// `the_catalogue_engine_is_the_measurement_set_engine`).
    ///
    /// # Errors
    ///
    /// A field's phase centre that cannot be converted to J2000.
    pub fn from_catalogue(
        catalogue: &Catalogue,
        measures: Arc<dyn MeasuresProvider>,
    ) -> MsResult<Self> {
        let antenna_positions = catalogue
            .antennas
            .iter()
            .map(|antenna| {
                let [x, y, z] = antenna.position.as_itrf();
                MPosition::new_itrf(x, y, z)
            })
            .collect::<Vec<_>>();
        let antenna_mount_alt_az = catalogue
            .antennas
            .iter()
            .map(casa_observation::AntennaEntry::alt_az)
            .collect::<Vec<_>>();
        let antenna_feed_mounts = catalogue
            .antennas
            .iter()
            .map(|antenna| FeedMount::parse(&antenna.mount))
            .collect::<Vec<_>>();
        let observatory_position = MPosition::casa_array_reference(
            catalogue
                .observations
                .first()
                .map(|observation| observation.telescope.as_str()),
            antenna_positions.first(),
            measures.as_ref(),
        );
        let mut field_directions = Vec::with_capacity(catalogue.fields.len());
        let mut field_phase_offsets = Vec::with_capacity(catalogue.fields.len());
        let mut field_phase_references = Vec::with_capacity(catalogue.fields.len());
        let mut field_reference_epochs = Vec::with_capacity(catalogue.fields.len());
        let mut field_motions = Vec::with_capacity(catalogue.fields.len());
        for field in &catalogue.fields {
            let (longitude, latitude) = field.phase_centre.as_angles();
            field_phase_offsets.push([longitude, latitude]);
            field_phase_references.push(field.phase_centre.refer());
            let refer = field.phase_centre.refer();
            field_directions.push(
                if refer == DirectionRef::J2000 || refer == DirectionRef::COMET {
                    field.phase_centre.clone()
                } else if refer.casacore_code() >= 32 {
                    match &field.reference_epoch {
                        Some(epoch) if epoch.value().as_mjd().is_finite() => {
                            let frame = MeasFrame::new()
                                .with_epoch(epoch.clone())
                                .with_position(observatory_position.clone())
                                .with_measures(Arc::clone(&measures));
                            field
                                .phase_centre
                                .convert_to(DirectionRef::J2000, &frame)
                                .unwrap_or_else(|_| field.phase_centre.clone())
                        }
                        _ => field.phase_centre.clone(),
                    }
                } else {
                    let frame = MeasFrame::new()
                        .with_position(observatory_position.clone())
                        .with_measures(Arc::clone(&measures));
                    let frame = match &field.reference_epoch {
                        Some(epoch) => frame.with_epoch(epoch.clone()),
                        None => frame,
                    };
                    field.phase_centre.convert_to(DirectionRef::J2000, &frame)?
                },
            );
            field_reference_epochs.push(field.reference_epoch.clone());
            field_motions.push(match &field.ephemeris {
                Some(ephemeris) => {
                    FieldMotion::Ephemeris(AttachedFieldEphemeris::Inertial(Arc::clone(ephemeris)))
                }
                None => FieldMotion::Fixed,
            });
        }
        let time_reference = catalogue
            .partitions
            .first()
            .map_or(EpochRef::UTC, |partition| partition.time_scale);
        Ok(Self {
            antenna_positions: antenna_positions.into_boxed_slice(),
            antenna_mount_alt_az: antenna_mount_alt_az.into_boxed_slice(),
            antenna_feed_mounts: antenna_feed_mounts.into_boxed_slice(),
            field_directions: field_directions.into_boxed_slice(),
            field_phase_offsets: field_phase_offsets.into_boxed_slice(),
            field_phase_references: field_phase_references.into_boxed_slice(),
            field_motions: field_motions.into_boxed_slice(),
            calibration_field_directions: false,
            field_reference_epochs: field_reference_epochs.into_boxed_slice(),
            observatory_position,
            time_reference,
            measures: Some(measures),
            azel_cache: RwLock::new(HashMap::new()),
            hadec_cache: RwLock::new(HashMap::new()),
            parallactic_angle_cache: RwLock::new(HashMap::new()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::MDirection;
    use casa_core::quanta::Quantity;
    use casa_observation::{AntennaEntry, FieldEntry};

    fn minimal_catalogue(fields: Vec<FieldEntry>) -> Catalogue {
        Catalogue {
            antennas: vec![AntennaEntry {
                name: "VLA01".into(),
                station: "N01".into(),
                position: MPosition::new_itrf(-1_601_185.4, -5_041_977.5, 3_554_875.9),
                mount: "ALT-AZ".into(),
                dish_diameter: Quantity::new(25.0, "m").unwrap(),
                flagged: Some(false),
            }],
            fields,
            scans: Vec::new(),
            observations: Vec::new(),
            partitions: Vec::new(),
            windows: Vec::new(),
            sources: Vec::new(),
            states: Vec::new(),
            processors: Vec::new(),
        }
    }

    fn field_entry(name: &str, phase_centre: MDirection) -> FieldEntry {
        FieldEntry {
            name: name.into(),
            phase_centre,
            reference_epoch: None,
            source_name: None,
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: Some(false),
            ephemeris: None,
        }
    }

    #[test]
    fn from_catalogue_accepts_comet_and_tracks_solar_system_planets_dynamically() {
        let catalogue = minimal_catalogue(vec![
            field_entry(
                "CometField",
                MDirection::from_angles(0.0, 0.0, DirectionRef::COMET),
            ),
            field_entry(
                "MarsField",
                MDirection::from_angles(0.0, 0.0, DirectionRef::MARS),
            ),
        ]);
        let engine = MsCalEngine::from_catalogue(
            &catalogue,
            casa_test_support::deterministic_measures_provider(),
        )
        .expect("COMET and epoch-less MARS fields must not fail engine construction");

        // Unattached COMET field still fails cleanly when queried rather than at construction.
        assert!(engine.field_direction_j2000(0).is_err());
        assert!(
            engine
                .observation_direction_j2000(59_000.5 * 86_400.0, 0)
                .is_err()
        );

        // MARS field has no static J2000 direction when reference_epoch is None,
        // but dynamically tracks Mars across distinct observation epochs.
        assert!(engine.field_direction_j2000(1).is_err());
        let d1 = engine
            .observation_direction_j2000(59_000.0 * 86_400.0, 1)
            .unwrap();
        let d2 = engine
            .observation_direction_j2000(59_030.0 * 86_400.0, 1)
            .unwrap();
        assert_eq!(d1.refer(), DirectionRef::J2000);
        assert_eq!(d2.refer(), DirectionRef::J2000);
        let (ra1, dec1) = d1.as_angles();
        let (ra2, dec2) = d2.as_angles();
        assert!(
            (ra1 - ra2).abs() + (dec1 - dec2).abs() > 0.05,
            "Mars must move over 30 days: ({ra1}, {dec1}) vs ({ra2}, {dec2})"
        );
    }

    fn make_engine_ms(time_ref: &str, field_ref: &str, field_time_s: f64) -> crate::MeasurementSet {
        use crate::builder::MeasurementSetBuilder;
        use crate::schema;
        use crate::test_helpers::default_value_for_def;
        use casa_core::{ArrayD, ArrayValue, RecordField, RecordValue, ScalarValue, Value};
        use casa_measures::table_measures::{MeasureType, TableMeasDesc};
        use ndarray::ShapeBuilder;

        const VLA: [f64; 3] = [-1_601_185.4, -5_041_977.5, 3_554_875.9];
        let mut ms = crate::MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        TableMeasDesc::new_fixed("TIME", MeasureType::Epoch, time_ref)
            .write(ms.main_table_mut())
            .unwrap();
        {
            let mut ant = ms.antenna_mut().unwrap();
            ant.add_antenna("A0", "S0", "GROUND-BASED", "ALT-AZ", VLA, [0.0; 3], 25.0)
                .unwrap();
            ant.add_antenna(
                "A1",
                "S1",
                "GROUND-BASED",
                "EQUATORIAL",
                [VLA[0] + 100.0, VLA[1] + 200.0, VLA[2] - 50.0],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        }
        let phase = ArrayValue::Float64(
            ArrayD::from_shape_vec(ndarray::IxDyn(&[2, 1]).f(), vec![0.4, 0.7]).unwrap(),
        );
        let rows: Vec<RecordField> = schema::field::REQUIRED_COLUMNS
            .iter()
            .map(|col| match col.name {
                "NAME" => {
                    RecordField::new(col.name, Value::Scalar(ScalarValue::String("F".into())))
                }
                "TIME" => {
                    RecordField::new(col.name, Value::Scalar(ScalarValue::Float64(field_time_s)))
                }
                "PHASE_DIR" | "DELAY_DIR" | "REFERENCE_DIR" => {
                    RecordField::new(col.name, Value::Array(phase.clone()))
                }
                _ => RecordField::new(col.name, default_value_for_def(col)),
            })
            .collect();
        let field_tab = ms.subtable_mut(schema::SubtableId::Field).unwrap();
        field_tab.add_row(RecordValue::new(rows)).unwrap();
        TableMeasDesc::new_fixed("PHASE_DIR", MeasureType::Direction, field_ref)
            .write(field_tab)
            .unwrap();
        ms
    }

    #[test]
    fn uvw_j2000_matches_casacore_right_handed_full_frame_and_tai_time() {
        let measures = casa_test_support::deterministic_measures_provider();
        let ms_utc = make_engine_ms("UTC", "J2000", 59_000.5 * 86_400.0);
        let ms_tai = make_engine_ms("TAI", "J2000", 59_000.5 * 86_400.0);
        let eng_utc = MsCalEngine::with_measures(&ms_utc, Arc::clone(&measures)).unwrap();
        let eng_tai = MsCalEngine::with_measures(&ms_tai, Arc::clone(&measures)).unwrap();
        let t = 59_000.5 * 86_400.0;

        // Fixed-field uvw_j2000 must equal -IntegrationUvwProjection (pos2-pos1 vs pos1-pos2)
        // with full precession/nutation/polar-motion/aberration and right-handed u.
        let uvw = eng_utc.uvw_j2000(t, 0, 0, 1).unwrap();
        let proj = eng_utc
            .integration_uvw_projection(t, 0, DirectionRef::J2000)
            .unwrap();
        let calcuvw = proj.baseline_uvw(0, 1).unwrap();
        for axis in 0..3 {
            // IntegrationUvwProjection matches MCFrame::getLASTr's as_mjd().fract()
            // (~6e-12 rad), differing from UvwFrame by ~1.4 nm on a 230 m baseline.
            assert!(
                (uvw[axis] + calcuvw[axis]).abs() < 1e-8,
                "axis {axis}: uvw={} calcuvw={}",
                uvw[axis],
                calcuvw[axis]
            );
        }
        assert_eq!(eng_utc.uvw_j2000(t, 0, 0, 0).unwrap(), [0.0, 0.0, 0.0]);

        // TAI and UTC epochs at the same numeric timestamp differ by ~37 s (~2.7e-3 rad).
        let last_utc = eng_utc.last(t, 0).unwrap();
        let last_tai = eng_tai.last(t, 0).unwrap();
        let dlast = ((last_utc - last_tai + std::f64::consts::PI)
            .rem_euclid(std::f64::consts::TAU)
            - std::f64::consts::PI)
            .abs();
        assert!(
            dlast > 2.0e-3 && dlast < 3.5e-3,
            "TAI/UTC LAST diff={dlast}"
        );
        assert!((eng_tai.last(t, 0).unwrap() - eng_tai.last_observatory(t).unwrap()).abs() < 1e-12);
        let uvw_tai = eng_tai.uvw_j2000(t, 0, 0, 1).unwrap();
        let diff_m = (0..3)
            .map(|i| (uvw[i] - uvw_tai[i]).powi(2))
            .sum::<f64>()
            .sqrt();
        assert!(
            diff_m > 0.1,
            "TAI/UTC UVW diff should be ~0.6m on 230m baseline, got {diff_m}"
        );
    }

    #[test]
    fn comet_planet_guards_and_with_field_ephemerides_cache_clear() {
        let measures = casa_test_support::deterministic_measures_provider();
        let ms_comet = make_engine_ms("UTC", "COMET", 0.0);
        let eng_comet = MsCalEngine::with_measures(&ms_comet, Arc::clone(&measures))
            .expect("COMET field must not crash MsCalEngine construction");
        assert!(eng_comet.field_direction_j2000(0).is_err());

        // Planet field with FIELD.TIME = 0.0 (1858, outside 1900-2100) still constructs and moves.
        let ms_mars = make_engine_ms("UTC", "MARS", 0.0);
        let eng_mars = MsCalEngine::with_measures(&ms_mars, Arc::clone(&measures))
            .expect("MARS field with TIME=0 must construct");
        let d1 = eng_mars
            .observation_direction_j2000(59_000.0 * 86_400.0, 0)
            .unwrap();
        let d2 = eng_mars
            .observation_direction_j2000(59_030.0 * 86_400.0, 0)
            .unwrap();
        assert!((d1.as_angles().0 - d2.as_angles().0).abs() > 0.05);

        // Bounds, non-finite guards, and cache invalidation on with_field_ephemerides.
        let ms_utc = make_engine_ms("UTC", "J2000", 59_000.5 * 86_400.0);
        let eng = MsCalEngine::with_measures(&ms_utc, measures).unwrap();
        let t = 59_000.5 * 86_400.0;
        let _ = eng.azel(t, 0, 0).unwrap();
        let _ = eng.hadec(t, 0, 0).unwrap();
        let _ = eng.parallactic_angle(t, 0, 0).unwrap();
        assert_eq!(eng.azel_cache.read().unwrap().len(), 1);
        assert_eq!(eng.hadec_cache.read().unwrap().len(), 1);
        assert_eq!(eng.parallactic_angle_cache.read().unwrap().len(), 1);
        let eng = eng.with_field_ephemerides(&ms_utc).unwrap();
        assert!(eng.azel_cache.read().unwrap().is_empty());
        assert!(eng.hadec_cache.read().unwrap().is_empty());
        assert!(eng.parallactic_angle_cache.read().unwrap().is_empty());

        assert!(eng.parallactic_angle(t, 99, 1).is_err());
        assert!(
            eng.reproject_raw_uvw_between_fields([1.0, 2.0, 3.0], 99, 99)
                .is_err()
        );
        assert!(eng.project_itrf_offset_to_uvw(t, 99, 0, [0.0; 3]).is_err());
        assert!(eng.uvw_j2000(f64::NAN, 0, 0, 1).is_err());
        assert!(eng.uvw_j2000(f64::INFINITY, 0, 0, 1).is_err());
        assert!(eng.last(f64::INFINITY, 0).is_err());
        assert!(eng.azel(f64::NAN, 0, 0).is_err());
        assert!(
            eng.project_itrf_offset_to_uvw(f64::NAN, 0, 0, [1.0, 0.0, 0.0])
                .is_err()
        );
        assert!(
            eng.project_itrf_offset_to_uvw(t, 0, 0, [f64::NAN, 0.0, 0.0])
                .is_err()
        );
    }
}
