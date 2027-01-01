// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direction of a named planet from the casacore JPL reference table.

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MeasFrame};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_tables::{
    RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, Table, TableColumn,
    TableOptions,
};

use super::MeasuresDataError;

/// Casacore's default DE200 coefficients, read one time block at a time.
pub struct PlanetaryEphemeris {
    ephemeris: PlanetaryTable,
    body: usize,
}

/// Casacore's DE200 table shared across directions to different bodies.
#[derive(Debug)]
pub struct PlanetaryTable {
    table: Table,
    coefficients: [[usize; 13]; 3],
    first_mjd: f64,
    step_days: f64,
    au_km: f64,
    light_speed: f64,
    sun_mass: f64,
    sun_radius: f64,
    earth_moon_ratio: f64,
}

impl PlanetaryEphemeris {
    /// Bind the named body to the discovered runtime's DE200 table.
    pub fn open_discovered(name: &str) -> Result<Self, MeasuresDataError> {
        Ok(Self {
            body: body_index(&name.to_ascii_uppercase())?,
            ephemeris: PlanetaryTable::open_discovered()?,
        })
    }

    /// Instantaneous geocentric line-of-sight velocity in metres per second.
    /// Like MSUtil's source-frame Doppler correction this evaluates both
    /// bodies at the observation epoch, without a light-time correction.
    pub fn radial_velocity_ms(&self, frame: &MeasFrame) -> Result<f64, MeasuresDataError> {
        let time = frame
            .epoch()
            .ok_or_else(|| invalid("planetary velocity needs an epoch"))?
            .convert_to(EpochRef::TDB, frame)
            .map_err(scientific_error)?
            .value()
            .as_mjd();
        let table = &self.ephemeris;
        let mut relative = table.state(self.body, time)?;
        if self.body != 9 {
            let emb = table.state(2, time)?;
            let moon = table.state(9, time)?;
            for i in 0..2 {
                for j in 0..3 {
                    relative[i][j] -= emb[i][j] - moon[i][j] / table.earth_moon_ratio;
                }
            }
        }
        let distance = norm(relative[0]);
        let projected = dot(relative[0], relative[1]);
        if !(distance > 0.0 && distance.is_finite()) || !projected.is_finite() {
            return Err(invalid("degenerate or non-finite planetary state"));
        }
        let velocity = projected / distance * table.au_km * 1000. / 86400.;
        if !velocity.is_finite() {
            return Err(invalid("non-finite planetary radial velocity"));
        }
        Ok(velocity)
    }

    /// Evaluate the light-time and parallax corrected direction at the
    /// epoch and observatory in the frame.
    pub fn direction(&self, frame: &MeasFrame) -> Result<MDirection, MeasuresDataError> {
        let (direction, distance) = self.ephemeris.geocentric(self.body, None, frame)?;
        topocentric(direction, distance * self.ephemeris.au_km * 1000., frame)
    }
}

fn body_index(name: &str) -> Result<usize, MeasuresDataError> {
    Ok(match name {
        "MERCURY" => 0,
        "VENUS" => 1,
        "MARS" => 3,
        "JUPITER" => 4,
        "SATURN" => 5,
        "URANUS" => 6,
        "NEPTUNE" => 7,
        "PLUTO" => 8,
        "MOON" => 9,
        "SUN" => 10,
        _ => {
            return Err(invalid(format!(
                "unknown CASA planetary direction {name:?}"
            )));
        }
    })
}

impl PlanetaryTable {
    /// Open the DE200 table in the configured measures runtime.
    pub fn open_discovered() -> Result<Self, MeasuresDataError> {
        let root = crate::discover_complete_root()?;
        let table = Table::open(TableOptions::new(root.join("ephemerides/DE200")))?;
        let keys = table.keywords();
        let first_mjd = keyword_min(keys, "MJD0", 10_000.0, false)?;
        let step_days = keyword_min(keys, "dMJD", 8.0, false)?;
        let au_km = keyword_min(keys, "AU", 1e8, false)?;
        let light_speed = 86400. * keyword_min(keys, "CLIGHT", 2e5, false)? / au_km;
        let sun_mass = keyword_min(keys, "GMS", 2e-4, false)? / light_speed.powi(2);
        let sun_radius = keyword_min(keys, "RADS", 6e5, true)
            .or_else(|_| keyword_min(keys, "ASUN", 6e5, true))?
            / au_km;
        let earth_moon_ratio = 1. + keyword_min(keys, "EMRAT", 10.0, false)?;
        let Some(x_keywords) = table.column_keywords("x") else {
            return Err(invalid("missing JPL coefficient description"));
        };
        if !matches!(
            x_keywords.get("Rows"),
            Some(Value::Scalar(ScalarValue::Int32(3)))
        ) || !matches!(
            x_keywords.get("Columns"),
            Some(Value::Scalar(ScalarValue::Int32(13)))
        ) {
            return Err(invalid("invalid JPL coefficient layout"));
        }
        let Some(Value::Array(ArrayValue::Int32(layout))) = x_keywords.get("Description") else {
            return Err(invalid("missing JPL coefficient description"));
        };
        let layout = layout
            .as_slice()
            .filter(|layout| layout.len() == 39)
            .ok_or_else(|| invalid("invalid JPL coefficient description"))?;
        let mut coefficients = [[0; 13]; 3];
        for (row, indices) in coefficients.iter_mut().enumerate() {
            for (column, index) in indices.iter_mut().enumerate() {
                *index = usize::try_from(layout[13 * row + column])
                    .map_err(|_| invalid("negative JPL coefficient index"))?;
            }
        }
        validate_endpoint(&table, first_mjd, step_days)?;
        Ok(Self {
            table,
            coefficients,
            first_mjd,
            step_days,
            au_km,
            light_speed,
            sun_mass,
            sun_radius,
            earth_moon_ratio,
        })
    }

    /// Resolve a solar-system direction in the geocentric JNAT reference
    /// and return its geocentric parallax distance in metres.
    ///
    /// The frame supplies the epoch. A direction with a latitude of +90°
    /// denotes the default position of the body. Otherwise the direction's
    /// angles shift its DE200 position before solar deflection, as in
    /// casacore's `MCDirection::R_PLANET`.
    pub fn geocentric_direction(
        &self,
        model: &MDirection,
        frame: &MeasFrame,
    ) -> Result<(MDirection, f64), MeasuresDataError> {
        let body = body_index(model.refer().as_str())?;
        let offset = (model.cosines()[2] != 1.).then(|| model.as_angles());
        if let Some((lon, lat)) = offset
            && (!lon.is_finite() || !lat.is_finite())
        {
            return Err(invalid("planetary direction offset must be finite"));
        }
        let (direction, distance_au) = self.geocentric(body, offset, frame)?;
        Ok((
            MDirection::from_cosines(direction, DirectionRef::JNAT),
            distance_au * self.au_km * 1000.0,
        ))
    }

    fn geocentric(
        &self,
        body_index: usize,
        offset: Option<(f64, f64)>,
        frame: &MeasFrame,
    ) -> Result<([f64; 3], f64), MeasuresDataError> {
        let epoch = frame
            .epoch()
            .ok_or_else(|| invalid("planetary direction needs an epoch"))?;
        let time = epoch
            .convert_to(EpochRef::TDB, frame)
            .map_err(scientific_error)?
            .value()
            .as_mjd();
        // Emission can fall in the preceding block. Share the column across
        // bodies, but select each row using the time being evaluated.
        let coefficients = self.table.column_accessor("x")?;
        let position = |body, time| {
            self.interpolate::<1>(&coefficients, body, time)
                .map(|[p]| p)
        };
        let emb = position(2, time)?;
        let moon = position(9, time)?;
        let earth = std::array::from_fn(|axis| emb[axis] - moon[axis] / self.earth_moon_ratio);
        let earth_sun = subtract(earth, position(10, time)?);
        let earth_distance = norm(earth_sun);
        if !(earth_distance > 0.0 && earth_distance.is_finite()) {
            return Err(invalid("degenerate Earth-Sun distance in DE200"));
        }
        let mut light_time = 0.;
        for _ in 0..16 {
            let emission = time - light_time;
            let mut body = position(body_index, emission)?;
            if body_index == 9 {
                let barycentre = position(2, emission)?;
                body = std::array::from_fn(|axis| body[axis] + barycentre[axis]);
            }
            let body_sun = subtract(body, position(10, emission)?);
            let delta = subtract(body, earth);
            let distance = norm(delta);
            if !(distance > 0.0 && distance.is_finite()) {
                return Err(invalid("degenerate geocentric distance in DE200"));
            }
            let elongation_sum = earth_distance + norm(body_sun);
            let delay = if body_index == 10 {
                distance
            } else {
                // At conjunction the Sun is sampled at two different times.
                // Reject an undefined delay before using it as an emission time.
                let denominator = elongation_sum - distance;
                if denominator <= 0. {
                    return Err(invalid(
                        "DE200 light-time logarithm is undefined (nonpositive denominator)",
                    ));
                }
                distance + 2. * self.sun_mass * ((elongation_sum + distance) / denominator).ln()
            } / self.light_speed;
            if (delay - light_time).abs() <= 1e-9 * delay {
                let mut direction = delta.map(|coordinate| coordinate / distance);
                if let Some((longitude_offset, latitude_offset)) = offset {
                    let [x, y, z] = direction;
                    direction = MDirection::from_angles(
                        y.atan2(x) + longitude_offset,
                        z.atan2(x.hypot(y)) + latitude_offset,
                        DirectionRef::JNAT,
                    )
                    .cosines();
                }
                let earth_unit = earth_sun.map(|coordinate| coordinate / earth_distance);
                let body_distance = norm(body_sun);
                let projection = dot(direction, earth_unit);
                if body_index != 10
                    && body_distance > 0.
                    && (projection - 1.).abs() > 1. - (self.sun_radius / earth_distance).cos()
                {
                    let body_unit = body_sun.map(|coordinate| coordinate / body_distance);
                    let deflect_denom = earth_distance * (1. + dot(body_unit, earth_unit));
                    if deflect_denom > 0. && deflect_denom.is_finite() {
                        let scale = 2. * self.sun_mass / deflect_denom;
                        let forward = dot(direction, body_unit);
                        direction = std::array::from_fn(|axis| {
                            direction[axis]
                                + scale
                                    * (forward * earth_unit[axis] - projection * body_unit[axis])
                        });
                    }
                }
                return Ok((direction, distance));
            }
            light_time = delay;
        }
        Err(invalid("JPL light-time calculation did not converge"))
    }

    fn state(&self, body: usize, time: f64) -> Result<[[f64; 3]; 2], MeasuresDataError> {
        self.interpolate::<2>(&self.table.column_accessor("x")?, body, time)
    }

    // Evaluate a DE200 Chebyshev series. Table positions are in km.
    // The first derivative of each Chebyshev polynomial follows by
    // differentiating the same recurrence. Position-only calls skip it.
    fn interpolate<const N: usize>(
        &self,
        coefficients: &TableColumn<'_>,
        body: usize,
        time: f64,
    ) -> Result<[[f64; 3]; N], MeasuresDataError> {
        let block = (time - self.first_mjd) / self.step_days;
        if !(block >= 1. && block < coefficients.row_count() as f64 + 1.) {
            return Err(invalid(format!(
                "planetary epoch MJD {time} is outside DE200"
            )));
        }
        let ArrayValue::Float64(values) = coefficients.array_cell(block as usize - 1)? else {
            return Err(invalid("invalid JPL coefficient column"));
        };
        let [offset, order, subdivisions] = self.coefficients.map(|row| row[body]);
        if !(1..=18).contains(&order) || subdivisions == 0 || offset < 3 {
            return Err(invalid("invalid JPL coefficients for body"));
        }
        let subinterval = block.fract() * subdivisions as f64;
        let sub_idx = (subinterval as usize).min(subdivisions - 1);
        let x = 2. * subinterval.fract() - 1.;
        let values = slice_jpl_coefficients(values.as_slice(), offset, order, sub_idx)
            .ok_or_else(|| invalid("truncated JPL data row"))?;
        if values.iter().any(|value| !value.is_finite()) {
            return Err(invalid("non-finite JPL Chebyshev coefficient"));
        }
        let mut chebyshev = [0.; 18];
        chebyshev[0] = 1.;
        chebyshev[1] = x;
        for n in 2..order {
            chebyshev[n] = 2. * x * chebyshev[n - 1] - chebyshev[n - 2];
        }
        let mut derivative = [0.; 18];
        if N > 1 {
            derivative[1] = 1.;
            for n in 2..order {
                derivative[n] =
                    2. * chebyshev[n - 1] + 2. * x * derivative[n - 1] - derivative[n - 2];
            }
        }
        Ok(std::array::from_fn(|part| {
            let (basis, scale) = if part == 0 {
                (&chebyshev, 1.)
            } else {
                (&derivative, 2. * subdivisions as f64 / self.step_days)
            };
            std::array::from_fn(|axis| {
                (0..order)
                    .rev()
                    .map(|n| basis[n] * values[axis * order + n])
                    .sum::<f64>()
                    * scale
                    / self.au_km
            })
        }))
    }
}

fn slice_jpl_coefficients(
    row: Option<&[f64]>,
    offset: usize,
    order: usize,
    sub_idx: usize,
) -> Option<&[f64]> {
    let span = 3usize.checked_mul(order)?;
    let base = offset.checked_sub(3)?;
    let start = base.checked_add(span.checked_mul(sub_idx)?)?;
    let end = start.checked_add(span)?;
    row?.get(start..end)
}

fn topocentric(
    direction: [f64; 3],
    distance_m: f64,
    frame: &MeasFrame,
) -> Result<MDirection, MeasuresDataError> {
    if !(distance_m > 0.0 && distance_m.is_finite()) {
        return Err(invalid("degenerate planetary parallax distance"));
    }
    let apparent = MDirection::from_cosines(direction, DirectionRef::JNAT)
        .convert_to(DirectionRef::APP, frame)
        .map_err(scientific_error)?;
    let position = frame
        .position()
        .ok_or_else(|| invalid("planetary direction needs an observatory"))?;
    let [x, y, z] = position.as_itrf();
    let radius = x.hypot(y);
    let epoch = frame
        .epoch()
        .ok_or_else(|| invalid("planetary direction needs an epoch"))?;
    let last = epoch
        .convert_to(EpochRef::LAST, frame)
        .map_err(scientific_error)?
        .value()
        .as_mjd()
        .fract();
    let (sin_last, cos_last) = (std::f64::consts::TAU * last).sin_cos();
    let offset = [radius * cos_last, radius * sin_last, z].map(|axis| axis / distance_m);
    Ok(MDirection::from_cosines(
        subtract(apparent.cosines(), offset),
        DirectionRef::APP,
    ))
}

fn subtract(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    std::array::from_fn(|axis| a[axis] - b[axis])
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a.into_iter().zip(b).map(|(a, b)| a * b).sum()
}

fn norm(a: [f64; 3]) -> f64 {
    a[0].hypot(a[1]).hypot(a[2])
}

/// Check the terminal `MJD` row against `MJD0 + row_count * dMJD`, matching
/// casacore's `MeasJPL::doInitMeas`. This stays O(1) (one bucket read in
/// `IncrementalStMan`, no full-column scan or cache retention). It catches
/// missing/extra rows and corrupted `MJD0`, `dMJD`, or terminal `MJD` labels;
/// arbitrary edits to interior `MJD` labels with row count and endpoint
/// intact are not detected without scanning every row (matching `MeasJPL.cc`).
fn validate_endpoint(
    table: &Table,
    first_mjd: f64,
    step_days: f64,
) -> Result<(), MeasuresDataError> {
    let row_count = table.row_count();
    if row_count == 0 {
        return Err(invalid("empty JPL table"));
    }
    let (Some(mjd0), Some(dmjd)) = (exact_i32(first_mjd), exact_i32(step_days)) else {
        return Err(invalid("non-integer JPL grid keywords"));
    };
    let rows = i64::try_from(row_count).map_err(|_| invalid("JPL row count overflow"))?;
    let expected = i64::from(mjd0)
        .checked_add(
            rows.checked_mul(i64::from(dmjd))
                .ok_or_else(|| invalid("JPL date grid overflow"))?,
        )
        .filter(|value| value.unsigned_abs() <= (1u64 << 53))
        .ok_or_else(|| invalid("JPL date grid overflow"))? as f64;
    let mut terminal = Vec::with_capacity(1);
    table.required_scalar_columns_for_rows_into(
        &[row_count - 1],
        &mut [RequiredScalarColumnDestination::new(
            "MJD",
            RequiredScalarColumnValuesMut::Float64(&mut terminal),
        )],
    )?;
    let Some(&actual) = terminal.first() else {
        return Err(invalid("missing terminal JPL MJD"));
    };
    if !actual.is_finite() || actual != expected {
        return Err(invalid(format!(
            "inconsistent JPL date grid: terminal MJD {actual} != expected {expected}"
        )));
    }
    Ok(())
}

fn exact_i32(value: f64) -> Option<i32> {
    (value.is_finite()
        && value.fract() == 0.0
        && value >= f64::from(i32::MIN)
        && value <= f64::from(i32::MAX))
    .then_some(value as i32)
}

fn keyword_min(
    record: &RecordValue,
    key: &str,
    min: f64,
    strict: bool,
) -> Result<f64, MeasuresDataError> {
    match record.get(key) {
        Some(Value::Scalar(ScalarValue::Float64(value)))
            if value.is_finite() && if strict { *value > min } else { *value >= min } =>
        {
            Ok(*value)
        }
        _ => Err(invalid(format!("invalid JPL keyword {key}"))),
    }
}

fn invalid(reason: impl Into<String>) -> MeasuresDataError {
    MeasuresDataError::MissingData(reason.into())
}

fn scientific_error(error: casa_core::measures::MeasureError) -> MeasuresDataError {
    invalid(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_jpl_coefficients_guards_overflow_and_bounds() {
        let row = [1.0_f64; 12];
        assert_eq!(
            slice_jpl_coefficients(Some(&row), 3, 2, 0),
            Some(&row[0..6])
        );
        assert_eq!(
            slice_jpl_coefficients(Some(&row), 3, 2, 1),
            Some(&row[6..12])
        );
        assert!(slice_jpl_coefficients(Some(&row), 2, 2, 0).is_none());
        assert!(slice_jpl_coefficients(Some(&row), 3, 2, 2).is_none());
        assert!(slice_jpl_coefficients(Some(&row), usize::MAX, 18, 1).is_none());
        assert!(slice_jpl_coefficients(Some(&row), 3, 18, usize::MAX).is_none());
    }

    #[test]
    fn topocentric_rejects_zero_and_non_finite_distance() {
        let frame = MeasFrame::new();
        assert!(topocentric([1.0, 0.0, 0.0], 0.0, &frame).is_err());
        assert!(topocentric([1.0, 0.0, 0.0], -1.0, &frame).is_err());
        assert!(topocentric([1.0, 0.0, 0.0], f64::NAN, &frame).is_err());
        assert!(topocentric([1.0, 0.0, 0.0], f64::INFINITY, &frame).is_err());
    }

    #[test]
    fn geocentric_direction_rejects_non_finite_offset() {
        let temp = tempfile::tempdir().unwrap();
        let archive = std::env::var_os("CASA_RS_PACKAGED_SNAPSHOT")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("data/casa-measures-runtime.tar.gz")
            });
        crate::install_packaged_snapshot(&archive, temp.path()).unwrap();
        let _guard = crate::tests::ENV_LOCK.lock().unwrap();
        let prev = std::env::var_os("CASA_RS_MEASURESPATH");
        unsafe { std::env::set_var("CASA_RS_MEASURESPATH", temp.path()) };
        let table = PlanetaryTable::open_discovered().unwrap();
        unsafe {
            match prev {
                Some(v) => std::env::set_var("CASA_RS_MEASURESPATH", v),
                None => std::env::remove_var("CASA_RS_MEASURESPATH"),
            }
        }
        let frame = MeasFrame::new().with_epoch(casa_core::measures::MEpoch::from_mjd(
            58_001.0,
            EpochRef::TDB,
        ));
        let bad_mars = MDirection::from_cosines([f64::NAN, 0.0, 0.0], DirectionRef::MARS);
        assert!(table.geocentric_direction(&bad_mars, &frame).is_err());
    }
}
