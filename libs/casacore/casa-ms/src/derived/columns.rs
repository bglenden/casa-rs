// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-row derived column accessors for the MS main table.
//!
//! [`DerivedColumns`] wraps an [`MsCalEngine`] and provides per-row
//! accessors that read ANTENNA1, ANTENNA2, TIME, and FIELD_ID from
//! the main table and delegate to the engine for computation.
//!
//! Cf. C++ `DerivedColumn`.

use casa_tables::Table;

use crate::error::{MsError, MsResult};
use crate::ms::MeasurementSet;
use crate::subtables::{get_f64, get_i32};

use super::engine::MsCalEngine;

/// Per-row derived column accessors.
///
/// Reads TIME, FIELD_ID, ANTENNA1, ANTENNA2 from each row of the main
/// table and computes derived quantities via the [`MsCalEngine`].
///
/// # Example
///
/// ```rust,no_run
/// use casa_ms::derived::columns::DerivedColumns;
/// use casa_ms::MeasurementSet;
///
/// # fn example(ms: &MeasurementSet) -> casa_ms::MsResult<()> {
/// let derived = DerivedColumns::from_measurement_set(ms)?;
/// for row in 0..ms.row_count() {
///     let ha1 = derived.ha1(row)?;
///     let pa1 = derived.pa1(row)?;
///     println!("Row {row}: HA1={ha1:.4}, PA1={pa1:.4}");
/// }
/// # Ok(())
/// # }
/// ```
///
/// Cf. C++ `DerivedColumn`.
pub struct DerivedColumns<'a> {
    table: &'a Table,
    engine: MsCalEngine,
}

impl<'a> DerivedColumns<'a> {
    /// Read derived values from an MS, including its time-dependent field directions.
    ///
    /// # Errors
    ///
    /// Returns an error if antenna, time or field metadata cannot be opened.
    pub fn from_measurement_set(ms: &'a MeasurementSet) -> MsResult<Self> {
        let engine = MsCalEngine::for_calibration(ms)?;
        Ok(Self::new(ms.main_table(), engine))
    }

    /// Create derived column accessors for the given main table and engine.
    pub fn new(table: &'a Table, engine: MsCalEngine) -> Self {
        Self { table, engine }
    }

    /// The underlying engine.
    pub fn engine(&self) -> &MsCalEngine {
        &self.engine
    }

    // ---- Row metadata readers ----

    fn time(&self, row: usize) -> MsResult<f64> {
        get_f64(self.table, row, "TIME")
    }

    fn checked_index(&self, row: usize, column: &str) -> MsResult<usize> {
        let value = get_i32(self.table, row, column)?;
        usize::try_from(value)
            .map_err(|_| MsError::InvalidInput(format!("negative {column} {value}")))
    }

    fn field_id(&self, row: usize) -> MsResult<usize> {
        self.checked_index(row, "FIELD_ID")
    }

    fn antenna1(&self, row: usize) -> MsResult<usize> {
        self.checked_index(row, "ANTENNA1")
    }

    fn antenna2(&self, row: usize) -> MsResult<usize> {
        self.checked_index(row, "ANTENNA2")
    }

    // ---- Hour angle ----

    /// Hour angle (radians) for ANTENNA1 at the given row.
    pub fn ha1(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna1(row)?;
        self.engine.hour_angle(time, field, ant)
    }

    /// Hour angle (radians) for ANTENNA2 at the given row.
    pub fn ha2(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna2(row)?;
        self.engine.hour_angle(time, field, ant)
    }

    /// Hour angle (radians) using the observatory position.
    pub fn ha(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        self.engine.hour_angle_observatory(time, field)
    }

    // ---- Parallactic angle ----

    /// Parallactic angle (radians) for ANTENNA1 at the given row.
    pub fn pa1(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna1(row)?;
        self.engine.parallactic_angle(time, field, ant)
    }

    /// Parallactic angle (radians) for ANTENNA2 at the given row.
    pub fn pa2(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna2(row)?;
        self.engine.parallactic_angle(time, field, ant)
    }

    // ---- Azimuth / Elevation ----

    /// Azimuth and elevation (radians) for ANTENNA1 at the given row.
    pub fn azel1(&self, row: usize) -> MsResult<(f64, f64)> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna1(row)?;
        self.engine.azel(time, field, ant)
    }

    /// Azimuth and elevation (radians) for ANTENNA2 at the given row.
    pub fn azel2(&self, row: usize) -> MsResult<(f64, f64)> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna2(row)?;
        self.engine.azel(time, field, ant)
    }

    /// Azimuth and elevation (radians) using the observatory position.
    pub fn azel(&self, row: usize) -> MsResult<(f64, f64)> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        self.engine.azel_observatory(time, field)
    }

    // ---- Local Apparent Sidereal Time ----

    /// LAST (radians) for ANTENNA1 at the given row.
    pub fn last1(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let ant = self.antenna1(row)?;
        self.engine.last(time, ant)
    }

    /// LAST (radians) for ANTENNA2 at the given row.
    pub fn last2(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        let ant = self.antenna2(row)?;
        self.engine.last(time, ant)
    }

    /// LAST (radians) using the observatory position.
    pub fn last(&self, row: usize) -> MsResult<f64> {
        let time = self.time(row)?;
        self.engine.last_observatory(time)
    }

    // ---- UVW in J2000 ----

    /// UVW in J2000 frame for the baseline at the given row.
    pub fn uvw_j2000(&self, row: usize) -> MsResult<[f64; 3]> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant1 = self.antenna1(row)?;
        let ant2 = self.antenna2(row)?;
        self.engine.uvw_j2000(time, field, ant1, ant2)
    }

    // ---- HADEC ----

    /// Hour angle and declination (radians) for ANTENNA1 at the given row.
    pub fn hadec1(&self, row: usize) -> MsResult<(f64, f64)> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna1(row)?;
        self.engine.hadec(time, field, ant)
    }

    /// Hour angle and declination (radians) for ANTENNA2 at the given row.
    pub fn hadec2(&self, row: usize) -> MsResult<(f64, f64)> {
        let time = self.time(row)?;
        let field = self.field_id(row)?;
        let ant = self.antenna2(row)?;
        self.engine.hadec(time, field, ant)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::ms::MeasurementSet;
    use crate::test_helpers::default_value;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    fn make_ms_with_row() -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();

        // Add two antennas at VLA
        {
            let mut ant = ms.antenna_mut().unwrap();
            ant.add_antenna(
                "VLA01",
                "N01",
                "GROUND-BASED",
                "ALT-AZ",
                [-1601185.4, -5041977.5, 3554875.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
            ant.add_antenna(
                "VLA02",
                "N02",
                "GROUND-BASED",
                "ALT-AZ",
                [-1601085.4, -5041977.5, 3554875.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        }

        // Add a field
        {
            use crate::schema;
            use crate::test_helpers::default_value_for_def;
            use casa_core::ArrayValue;
            use ndarray::ArrayD;

            let field_table = ms.subtable_mut(crate::schema::SubtableId::Field).unwrap();
            let fields: Vec<RecordField> = schema::field::REQUIRED_COLUMNS
                .iter()
                .map(|c| {
                    if c.name == "PHASE_DIR" {
                        let ra = 0.5;
                        let dec = 0.8;
                        RecordField::new(
                            "PHASE_DIR",
                            Value::Array(ArrayValue::Float64(
                                ArrayD::from_shape_vec(vec![2, 1], vec![ra, dec]).unwrap(),
                            )),
                        )
                    } else {
                        RecordField::new(c.name, default_value_for_def(c))
                    }
                })
                .collect();
            field_table.add_row(RecordValue::new(fields)).unwrap();
        }

        // Add a main table row
        let time = 59000.5 * 86400.0;
        let schema = ms.main_table().schema().unwrap().clone();
        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| match col.name() {
                "TIME" => RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                "FIELD_ID" => RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                "ANTENNA1" => RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                "ANTENNA2" => RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(1))),
                name => RecordField::new(name, default_value(name)),
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();

        ms
    }

    #[test]
    fn derived_ha_pa_finite() {
        let ms = make_ms_with_row();
        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        let ha1 = derived.ha1(0).unwrap();
        let pa1 = derived.pa1(0).unwrap();
        assert!(ha1.is_finite());
        assert!(pa1.is_finite());
    }

    #[test]
    fn derived_last_positive() {
        let ms = make_ms_with_row();
        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        let last = derived.last1(0).unwrap();
        assert!((0.0..2.0 * std::f64::consts::PI).contains(&last));
    }

    #[test]
    fn derived_uvw_j2000_finite() {
        let ms = make_ms_with_row();
        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        let uvw = derived.uvw_j2000(0).unwrap();
        assert!(uvw[0].is_finite());
        assert!(uvw[1].is_finite());
        assert!(uvw[2].is_finite());
    }

    #[test]
    fn derived_accessors_cover_all_public_wrappers() {
        let ms = make_ms_with_row();
        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        assert!(derived.ha1(0).unwrap().is_finite());
        assert!(derived.ha2(0).unwrap().is_finite());
        assert!(derived.ha(0).unwrap().is_finite());
        assert!(derived.pa1(0).unwrap().is_finite());
        assert!(derived.pa2(0).unwrap().is_finite());
        assert!(derived.azel1(0).unwrap().0.is_finite());
        assert!(derived.azel2(0).unwrap().0.is_finite());
        assert!(derived.azel(0).unwrap().0.is_finite());
        assert!(derived.last1(0).unwrap().is_finite());
        assert!(derived.last2(0).unwrap().is_finite());
        assert!(derived.last(0).unwrap().is_finite());
        assert!(derived.uvw_j2000(0).unwrap()[0].is_finite());
        assert!(derived.hadec1(0).unwrap().0.is_finite());
        assert!(derived.hadec2(0).unwrap().0.is_finite());
    }

    #[test]
    fn derived_accessors_reject_out_of_bounds_rows() {
        let ms = make_ms_with_row();
        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        assert!(derived.ha1(1).is_err());
        assert!(derived.ha2(1).is_err());
        assert!(derived.pa1(1).is_err());
        assert!(derived.azel(1).is_err());
        assert!(derived.last(1).is_err());
        assert!(derived.uvw_j2000(1).is_err());
        assert!(derived.hadec2(1).is_err());
    }

    #[test]
    fn array_center_columns_use_observatory_not_antenna1() {
        let mut ms = make_ms_with_row();
        // Shift ANTENNA2 ~50 km away from observatory (ANTENNA0), and add row with ANTENNA1=1.
        {
            let mut ant = ms.antenna_mut().unwrap();
            ant.add_antenna(
                "VLA_FAR",
                "W99",
                "GROUND-BASED",
                "EQUATORIAL",
                [-1_651_185.4, -5_001_977.5, 3_554_875.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        }
        let time = 59_000.5 * 86_400.0;
        let schema = ms.main_table().schema().unwrap().clone();
        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| match col.name() {
                "TIME" => RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                "FIELD_ID" => RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                "ANTENNA1" => RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(2))),
                "ANTENNA2" => RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(0))),
                name => RecordField::new(name, default_value(name)),
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();

        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        let ha_obs = derived.engine().hour_angle_observatory(time, 0).unwrap();
        let azel_obs = derived.engine().azel_observatory(time, 0).unwrap();
        let last_obs = derived.engine().last_observatory(time).unwrap();

        assert!((derived.ha(1).unwrap() - ha_obs).abs() < 1e-12);
        assert!((derived.ha(1).unwrap() - derived.ha1(1).unwrap()).abs() > 1e-4);
        assert!((derived.azel(1).unwrap().0 - azel_obs.0).abs() < 1e-12);
        assert!((derived.azel(1).unwrap().1 - azel_obs.1).abs() < 1e-12);
        assert!((derived.azel(1).unwrap().0 - derived.azel1(1).unwrap().0).abs() > 1e-4);
        assert!((derived.last(1).unwrap() - last_obs).abs() < 1e-12);
        assert!((derived.last(1).unwrap() - derived.last1(1).unwrap()).abs() > 1e-4);

        // Derived UVW_J2000 uses (pos2 - pos1), opposite of IntegrationUvwProjection (pos1 - pos2).
        let uvw_derived = derived.uvw_j2000(0).unwrap();
        let proj = derived
            .engine()
            .integration_uvw_projection(
                time,
                0,
                casa_core::measures::direction::DirectionRef::J2000,
            )
            .unwrap();
        let uvw_calcuvw = proj.baseline_uvw(0, 1).unwrap();
        for axis in 0..3 {
            assert!(
                (uvw_derived[axis] + uvw_calcuvw[axis]).abs() < 1e-9,
                "axis {axis}: derived={} calcuvw={}",
                uvw_derived[axis],
                uvw_calcuvw[axis]
            );
        }
    }

    #[test]
    fn derived_accessors_reject_negative_field_and_antenna_ids() {
        let mut ms = make_ms_with_row();
        // Add an equatorial antenna so pa1/pa2 would silently return 0 if field_id were skipped.
        ms.antenna_mut()
            .unwrap()
            .add_antenna(
                "EQ01",
                "E01",
                "GROUND-BASED",
                "EQUATORIAL",
                [-1_601_185.4, -5_041_977.5, 3_554_875.9],
                [0.0; 3],
                25.0,
            )
            .unwrap();
        let time = 59_000.5 * 86_400.0;
        let schema = ms.main_table().schema().unwrap().clone();
        let add_bad_row = |ms: &mut MeasurementSet, fid: i32, a1: i32, a2: i32| {
            let fields: Vec<RecordField> = schema
                .columns()
                .iter()
                .map(|col| match col.name() {
                    "TIME" => RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    "FIELD_ID" => {
                        RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(fid)))
                    }
                    "ANTENNA1" => {
                        RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(a1)))
                    }
                    "ANTENNA2" => {
                        RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(a2)))
                    }
                    name => RecordField::new(name, default_value(name)),
                })
                .collect();
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        };
        add_bad_row(&mut ms, -1, 2, 0);
        add_bad_row(&mut ms, 0, -1, 0);
        add_bad_row(&mut ms, 0, 0, -1);

        let engine =
            MsCalEngine::with_measures(&ms, casa_test_support::deterministic_measures_provider())
                .unwrap();
        let derived = DerivedColumns::new(ms.main_table(), engine);

        assert!(matches!(derived.ha(1), Err(MsError::InvalidInput(_))));
        assert!(matches!(derived.pa1(1), Err(MsError::InvalidInput(_))));
        assert!(matches!(derived.azel(1), Err(MsError::InvalidInput(_))));
        assert!(matches!(derived.ha1(2), Err(MsError::InvalidInput(_))));
        assert!(matches!(derived.last1(2), Err(MsError::InvalidInput(_))));
        assert!(matches!(
            derived.uvw_j2000(2),
            Err(MsError::InvalidInput(_))
        ));
        assert!(matches!(derived.ha2(3), Err(MsError::InvalidInput(_))));
        assert!(matches!(derived.last2(3), Err(MsError::InvalidInput(_))));
        assert!(matches!(
            derived.uvw_j2000(3),
            Err(MsError::InvalidInput(_))
        ));
    }
}
