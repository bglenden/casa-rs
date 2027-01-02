// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native FIELD directions for MeasurementSet metadata.

use std::path::{Path, PathBuf};

use casa_core::measures::direction::MDirection;
use casa_core::measures::ephemeris::offset_true_angle;
use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame};
use casa_core::quanta::casacore::casacore_unit;
use casa_core::quanta::{Dimension, UnitDim};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::CometTable;
use casa_tables::Table;

use crate::ephemeris::{PhaseCentreEphemerisError, find_ephemeris_in_field};
use crate::{MeasurementSet, MsError, MsResult, SubTable, open_measures_runtime};

use super::MsField;
use super::metadata_measure::{DirectionCell, MetadataDirection, field_epoch_reference};

/// The FIELD direction to evaluate at an epoch.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FieldDirectionColumn {
    /// The delay direction, with its FIELD offset when attached to an ephemeris.
    Delay,
    /// The phase centre, with its FIELD offset when attached to an ephemeris.
    Phase,
    /// The reference direction, with its FIELD offset when attached to an ephemeris.
    Reference,
    /// The apparent ephemeris direction without a FIELD offset, or the
    /// reference direction when the field has no ephemeris.
    Ephemeris,
}

enum DirectionTime<'a> {
    Epoch(Option<&'a MEpoch>),
    FieldSeconds(f64),
}

/// A time-dependent FIELD direction and its CASA measure reference.
pub struct FieldDirectionPolynomial {
    origin: f64,
    direction: MetadataDirection,
    terms: Vec<[f64; 2]>,
}

impl FieldDirectionPolynomial {
    fn read(
        origin: f64,
        direction: MetadataDirection,
        terms: impl Iterator<Item = MsResult<MetadataDirection>>,
    ) -> MsResult<Self> {
        let terms = terms
            .map(|term| term.map(|term| signed_angles(&term.direction)))
            .collect::<MsResult<_>>()?;
        Ok(Self {
            origin,
            direction,
            terms,
        })
    }

    /// Evaluate the stored direction polynomial at an absolute MS epoch in seconds.
    pub fn at_seconds(&self, seconds: f64) -> MetadataDirection {
        let mut direction = self.direction.clone();
        let delta = seconds - self.origin;
        if self.terms.is_empty() || seconds < 1. || delta.abs() <= 1e-13 {
            return direction;
        }
        let mut angles = signed_angles(&direction.direction);
        let [mut lon_acc, mut lat_acc] = [0.0, 0.0];
        for term in self.terms.iter().rev() {
            lon_acc = lon_acc * delta + term[0];
            lat_acc = lat_acc * delta + term[1];
        }
        angles[0] += lon_acc * delta;
        angles[1] += lat_acc * delta;
        direction.direction =
            MDirection::from_angles(angles[0], angles[1], direction.direction.refer());
        direction
    }
}

impl MeasurementSet {
    /// Evaluate the FIELD phase centre or reference direction as a metadata
    /// measure. The stored frame is retained for a fixed or polynomial field.
    /// An attached ephemeris provides its own frame and FIELD offsets apply
    /// as true angles. Without an epoch, use the constant polynomial term or
    /// the ephemeris at FIELD.TIME.
    ///
    /// # Errors
    ///
    /// The FIELD row, measure record or attached ephemeris is invalid, or the
    /// epoch is outside the ephemeris interpolation interval.
    pub fn metadata_field_direction(
        &self,
        row: usize,
        reference: bool,
        epoch: Option<&MEpoch>,
    ) -> MsResult<MetadataDirection> {
        let column = if reference {
            FieldDirectionColumn::Reference
        } else {
            FieldDirectionColumn::Phase
        };
        self.field()?
            .metadata_direction(row, column, DirectionTime::Epoch(epoch))
    }
}

impl MsField<'_> {
    /// Read a phase polynomial once for an operation with many integration epochs.
    pub fn phase_direction_polynomial(
        &self,
        row: usize,
    ) -> MsResult<Option<FieldDirectionPolynomial>> {
        let order = polynomial_order(self.num_poly(row)?)?;
        if order == 0 {
            return Ok(None);
        }
        let values = self.phase_dir(row)?;
        let origin = self.field_time_seconds(row)?;
        let cell = DirectionCell::new(self.table(), "PHASE_DIR", row, values)?;
        cell.check_polynomial_len(order)?;
        FieldDirectionPolynomial::read(
            origin,
            cell.coefficient(0)?,
            (1..=order).map(|index| cell.coefficient(index)),
        )
        .map(Some)
    }

    /// Return the FIELD direction at `seconds` in the row's FIELD.TIME frame.
    /// A zero epoch uses the stored FIELD time. Coefficients and measure
    /// references follow the chosen direction column.
    ///
    /// # Errors
    /// The row or measure is invalid, or the requested epoch has no
    /// ephemeris sample.
    pub fn metadata_direction_at_seconds(
        &self,
        row: usize,
        column: FieldDirectionColumn,
        seconds: f64,
    ) -> MsResult<MetadataDirection> {
        self.metadata_direction(row, column, DirectionTime::FieldSeconds(seconds))
    }

    /// Resolve a field’s radial velocity from its metadata at an MS epoch in seconds.
    pub fn metadata_radial_velocity_at_seconds(
        &self,
        row: usize,
        seconds: f64,
    ) -> MsResult<Option<MRadialVelocity>> {
        let Some(path) = self.ephemeris_path(row)? else {
            return Ok(None);
        };
        let (seconds, origin, reference) =
            self.direction_time(row, DirectionTime::FieldSeconds(seconds))?;
        let mjd = ephemeris_mjd(seconds, origin, reference)?;
        let table =
            CometTable::open(&path).map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let velocity = table
            .radial_velocity_m_s(mjd)
            .map_err(|error| MsError::InvalidInput(error.to_string()))?
            .ok_or_else(|| {
                MsError::InvalidInput(format!("No valid field ephemeris entry for MJD {mjd}"))
            })?;
        let reference = if table.topocentre_m().is_some() {
            RadialVelocityRef::TOPO
        } else {
            RadialVelocityRef::GEO
        };
        Ok(Some(MRadialVelocity::new(velocity, reference)))
    }

    fn field_time_seconds(&self, row: usize) -> MsResult<f64> {
        let scale = time_seconds_scale_for_row(self.table(), "TIME", row)?;
        let origin = self.time(row)? * scale;
        if !origin.is_finite() {
            return Err(MsError::InvalidInput("Nonfinite FIELD TIME".into()));
        }
        Ok(origin)
    }

    fn metadata_direction(
        &self,
        row: usize,
        kind: FieldDirectionColumn,
        time: DirectionTime<'_>,
    ) -> MsResult<MetadataDirection> {
        if row >= self.row_count() {
            return Err(MsError::InvalidIndex {
                context: "FIELD".into(),
                index: row,
                max: self.row_count(),
            });
        }
        let order = polynomial_order(self.num_poly(row)?)?;
        let ephemeris = if order == 0 || kind == FieldDirectionColumn::Ephemeris {
            self.ephemeris_path(row)?
        } else {
            None
        };
        if kind == FieldDirectionColumn::Ephemeris
            && let Some(path) = ephemeris.as_ref()
        {
            let (seconds, origin, reference) = self.direction_time(row, time)?;
            return ephemeris_direction(path, seconds, origin, reference)
                .map(MetadataDirection::new);
        }

        let (column, values) = match kind {
            FieldDirectionColumn::Delay => ("DELAY_DIR", self.delay_dir(row)?),
            FieldDirectionColumn::Phase => ("PHASE_DIR", self.phase_dir(row)?),
            FieldDirectionColumn::Reference | FieldDirectionColumn::Ephemeris => {
                ("REFERENCE_DIR", self.reference_dir(row)?)
            }
        };
        let cell = DirectionCell::new(self.table(), column, row, values)?;
        let direction = cell.coefficient(0)?;
        if order == 0 && ephemeris.is_none() {
            return Ok(direction);
        }
        let (seconds, origin, reference) = self.direction_time(row, time)?;
        if order != 0 {
            if seconds < 1. || (seconds - origin).abs() <= 1e-13 {
                return Ok(direction);
            }
            cell.check_polynomial_len(order)?;
            return FieldDirectionPolynomial::read(
                origin,
                direction,
                (1..=order).map(|index| cell.coefficient(index)),
            )
            .map(|polynomial| polynomial.at_seconds(seconds));
        }
        let path = ephemeris.expect("a constant field without ephemeris already returned");
        let sample = ephemeris_direction(&path, seconds, origin, reference)?;
        Ok(MetadataDirection::new(offset_true_angle(
            &sample,
            signed_angles(&direction.direction),
        )?))
    }

    fn ephemeris_path(&self, row: usize) -> MsResult<Option<PathBuf>> {
        let Some(id) = self.ephemeris_id(row)?.filter(|&id| id >= 0) else {
            return Ok(None);
        };
        let field_path = self.table().path().ok_or_else(|| {
            MsError::InvalidInput("field ephemeris requires an on-disk MeasurementSet".into())
        })?;
        let result = find_ephemeris_in_field(field_path, id);
        if matches!(
            result,
            Err(PhaseCentreEphemerisError::MissingEphemerisTable { .. })
        ) && let Some(source) = self.table().physical_row_path(row)?
            && source != field_path
        {
            return find_ephemeris_in_field(&source, id)
                .map(Some)
                .map_err(|error| MsError::InvalidInput(error.to_string()));
        }
        result
            .map(Some)
            .map_err(|error| MsError::InvalidInput(error.to_string()))
    }

    fn direction_time(
        &self,
        row: usize,
        time: DirectionTime<'_>,
    ) -> MsResult<(f64, f64, EpochRef)> {
        let reference = field_epoch_reference(self.table(), row)?;
        let origin = self.field_time_seconds(row)?;
        let seconds = match time {
            DirectionTime::FieldSeconds(seconds) => seconds,
            DirectionTime::Epoch(Some(epoch))
                if epoch.refer() == reference && epoch.offset().is_none() && !epoch.is_razing() =>
            {
                let value = epoch.value();
                value.day() * 86_400.0 + value.frac_as_seconds()
            }
            DirectionTime::Epoch(Some(epoch)) => {
                let frame = MeasFrame::new().with_measures(open_measures_runtime()?);
                let converted = epoch.convert_to(reference, &frame)?;
                let value = converted.value();
                value.day() * 86_400.0 + value.frac_as_seconds()
            }
            DirectionTime::Epoch(None) => 0.,
        };
        if !seconds.is_finite() {
            return Err(MsError::InvalidInput("Nonfinite direction epoch".into()));
        }
        Ok((seconds, origin, reference))
    }
}

fn polynomial_order(value: i32) -> MsResult<usize> {
    usize::try_from(value)
        .map_err(|_| MsError::InvalidInput("FIELD polynomial order must be nonnegative".into()))
}

fn ephemeris_direction(
    path: &Path,
    seconds: f64,
    origin: f64,
    reference: EpochRef,
) -> MsResult<MDirection> {
    let table = CometTable::open(path).map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let utc_mjd = ephemeris_mjd(seconds, origin, reference)?;
    table
        .direction_at(utc_mjd)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?
        .map(|sample| sample.direction)
        .ok_or_else(|| {
            MsError::InvalidInput(format!("No valid field ephemeris entry for MJD {utc_mjd}"))
        })
}

fn ephemeris_mjd(seconds: f64, origin: f64, reference: EpochRef) -> MsResult<f64> {
    let time = if seconds == 0. { origin } else { seconds };
    if !time.is_finite() {
        return Err(MsError::InvalidInput("Nonfinite ephemeris epoch".into()));
    }
    if reference == EpochRef::UTC {
        return Ok(MEpoch::from_mjd_seconds(time, EpochRef::UTC)
            .value()
            .as_mjd());
    }
    let frame = MeasFrame::new().with_measures(open_measures_runtime()?);
    Ok(MEpoch::from_mjd_seconds(time, reference)
        .convert_to(EpochRef::UTC, &frame)?
        .value()
        .as_mjd())
}

pub(super) fn signed_angles(direction: &MDirection) -> [f64; 2] {
    let [x, y, z] = direction.cosines();
    [
        if x == 0. && y == 0. { 0. } else { y.atan2(x) },
        z.clamp(-1.0, 1.0).asin(),
    ]
}

fn parse_unit_factor(
    column: &str,
    unit: &str,
    base_name: &str,
    dimension: Dimension,
    kind_label: &str,
) -> MsResult<f64> {
    if unit == base_name {
        return Ok(1.0);
    }
    let parsed = casacore_unit(unit).map_err(|error| MsError::InvalidInput(error.to_string()))?;
    if parsed.val().dim != UnitDim::basis(dimension) {
        return Err(MsError::InvalidInput(format!(
            "{column} requires {kind_label} units"
        )));
    }
    let factor = parsed.val().factor;
    if !factor.is_finite() || factor <= 0.0 {
        return Err(MsError::InvalidInput(format!(
            "{column} has an invalid {kind_label} unit scale"
        )));
    }
    Ok(factor)
}

fn extract_unit_strings(column: &str, value: &Value, max_len: usize) -> MsResult<Vec<String>> {
    match value {
        Value::Scalar(ScalarValue::String(unit)) => Ok(vec![unit.clone()]),
        Value::Array(ArrayValue::String(values)) => {
            if values.ndim() != 1 || values.is_empty() || values.len() > max_len {
                return Err(MsError::InvalidInput(format!(
                    "{column} unit keyword must be a nonempty 1-D string array of length <= {max_len}"
                )));
            }
            Ok(values.iter().cloned().collect())
        }
        _ => Err(MsError::InvalidInput(format!(
            "{column} unit keyword must be a string or 1-D string array"
        ))),
    }
}

fn resolve_column_units(
    table: &Table,
    column: &str,
    row: Option<usize>,
    max_len: usize,
) -> MsResult<Option<Vec<String>>> {
    let Some(keywords) = table.column_keywords(column) else {
        return Ok(None);
    };
    if let Some(var_units) = keywords.get("VariableUnits") {
        let Value::Scalar(ScalarValue::String(units_col)) = var_units else {
            return Err(MsError::InvalidInput(format!(
                "{column} VariableUnits keyword must be a string"
            )));
        };
        if units_col.is_empty() {
            return Err(MsError::InvalidInput(format!(
                "{column} VariableUnits keyword must be nonempty"
            )));
        }
        let Some(row) = row else {
            return Err(MsError::InvalidInput(format!(
                "{column} uses VariableUnits ({units_col}), which requires a row index"
            )));
        };
        let cell = table
            .cell_accessor(row, units_col)?
            .value()?
            .ok_or_else(|| {
                MsError::InvalidInput(format!("Missing VariableUnits in {units_col} row {row}"))
            })?;
        return extract_unit_strings(column, cell, max_len).map(Some);
    }
    match keywords.get("QuantumUnits") {
        Some(value) => extract_unit_strings(column, value, max_len).map(Some),
        None => Ok(None),
    }
}

pub(crate) fn direction_radians(table: &Table, column: &str) -> MsResult<[f64; 2]> {
    resolve_direction_radians(table, column, None)
}

pub(super) fn direction_radians_for_row(
    table: &Table,
    column: &str,
    row: usize,
) -> MsResult<[f64; 2]> {
    resolve_direction_radians(table, column, Some(row))
}

fn resolve_direction_radians(
    table: &Table,
    column: &str,
    row: Option<usize>,
) -> MsResult<[f64; 2]> {
    let Some(units) = resolve_column_units(table, column, row, 2)? else {
        return Ok([1.0, 1.0]);
    };
    let axis0 = parse_unit_factor(column, &units[0], "rad", Dimension::Angle, "angular")?;
    let axis1 = match units.get(1) {
        Some(unit) => parse_unit_factor(column, unit, "rad", Dimension::Angle, "angular")?,
        None => axis0,
    };
    Ok([axis0, axis1])
}

pub(super) fn time_seconds_scale_for_row(table: &Table, column: &str, row: usize) -> MsResult<f64> {
    let Some(units) = resolve_column_units(table, column, Some(row), 1)? else {
        return Ok(1.0);
    };
    parse_unit_factor(column, &units[0], "s", Dimension::Time, "time")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::{RecordField, RecordValue};
    use ndarray::ArrayD;

    fn make_field_row(num_poly: i32, dir: ArrayValue, time: f64) -> RecordValue {
        RecordValue::new(vec![
            RecordField::new("CODE", Value::Scalar(ScalarValue::String("T".into()))),
            RecordField::new("DELAY_DIR", Value::Array(dir.clone())),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("F0".into()))),
            RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(num_poly))),
            RecordField::new("PHASE_DIR", Value::Array(dir.clone())),
            RecordField::new("REFERENCE_DIR", Value::Array(dir)),
            RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
        ])
    }

    #[test]
    fn direction_radians_rejects_malformed_empty_multid_and_variable_units() {
        let schema = build_table_schema(schema::field::REQUIRED_COLUMNS).unwrap();
        let mut table = Table::with_schema(schema);

        for bad in [
            Value::Scalar(ScalarValue::Int32(7)),
            Value::Array(ArrayValue::from_string_vec(Vec::new())),
            Value::Array(ArrayValue::String(
                ArrayD::from_shape_vec(vec![1, 2], vec!["rad".into(), "rad".into()]).unwrap(),
            )),
            Value::Array(ArrayValue::from_string_vec(vec![
                "rad".into(),
                "rad".into(),
                "rad".into(),
            ])),
            Value::Array(ArrayValue::from_string_vec(vec!["m".into()])),
        ] {
            let mut kw = RecordValue::default();
            kw.upsert("QuantumUnits", bad);
            table.set_column_keywords("PHASE_DIR", kw);
            assert!(direction_radians(&table, "PHASE_DIR").is_err());
        }

        let mut var_kw = RecordValue::default();
        var_kw.upsert(
            "VariableUnits",
            Value::Scalar(ScalarValue::String("UNITS_COL".into())),
        );
        table.set_column_keywords("PHASE_DIR", var_kw);
        assert!(direction_radians(&table, "PHASE_DIR").is_err());
    }

    #[test]
    fn polynomial_horner_shape_time_units_and_nonfinite_guards() {
        // Horner avoids delta^k overflow producing 0.0 * inf = NaN when trailing term is 0.
        let poly = FieldDirectionPolynomial {
            origin: 100.0,
            direction: MetadataDirection::new(MDirection::from_angles(
                0.2,
                0.1,
                DirectionRef::J2000,
            )),
            terms: vec![[1e-162, 0.0], [0.0, 0.0]],
        };
        let evaluated = poly.at_seconds(1e160);
        let (lon, lat) = evaluated.direction.as_angles();
        assert!(lon.is_finite() && lat.is_finite());
        assert!((lon - 0.21).abs() < 1e-12);

        // signed_angles clamps slight pole overshoot instead of returning NaN.
        let over_pole = MDirection::from_cosines([0.0, 0.0, 1.0 + 1e-15], DirectionRef::J2000);
        let angles = signed_angles(&over_pole);
        assert!(angles[0].is_finite() && angles[1].is_finite());

        // Short polynomial shape and non-finite FIELD.TIME / epoch are rejected.
        let schema = build_table_schema(schema::field::REQUIRED_COLUMNS).unwrap();
        let mut table = Table::with_schema(schema);
        let short_dir = ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 2], vec![0.1, 0.01, 0.2, 0.0]).unwrap(),
        );
        table.add_row(make_field_row(2, short_dir, 100.0)).unwrap();
        assert!(MsField::new(&table).phase_direction_polynomial(0).is_err());

        // FIELD.TIME declared in days scales to seconds for polynomial evaluation.
        let mut day_table =
            Table::with_schema(build_table_schema(schema::field::REQUIRED_COLUMNS).unwrap());
        let lin_dir = ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![2, 2], vec![0.1, 0.001, 0.2, 0.0]).unwrap(),
        );
        day_table.add_row(make_field_row(1, lin_dir, 1.0)).unwrap();
        let mut time_kw = RecordValue::default();
        time_kw.upsert(
            "QuantumUnits",
            Value::Array(ArrayValue::from_string_vec(vec!["d".into()])),
        );
        day_table.set_column_keywords("TIME", time_kw);
        let dir = MsField::new(&day_table)
            .metadata_direction_at_seconds(0, FieldDirectionColumn::Phase, 86_410.0)
            .unwrap();
        let (lon, _) = dir.direction.as_angles();
        assert!((lon - 0.11).abs() < 1e-12);
        assert!(
            MsField::new(&day_table)
                .metadata_direction_at_seconds(0, FieldDirectionColumn::Phase, f64::NAN)
                .is_err()
        );
        assert!(ephemeris_mjd(f64::NAN, 0.0, EpochRef::UTC).is_err());
    }
}
