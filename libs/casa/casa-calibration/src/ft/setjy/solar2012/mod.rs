// SPDX-License-Identifier: LGPL-3.0-or-later
//! Butler–JPL-Horizons 2012 brightness, Doppler shift, and resolved disks.

use std::path::PathBuf;

use casa_components::{ComponentShape, Flux, ShapeType, SkyComponent, SpectralKind, SpectralModel};
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::doppler::{DopplerRef, MDoppler};
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::MFrequency;
use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::MeasuresRuntime;
use casa_ms::MsResult;
use casa_tables::{Table, TableOptions};

use crate::ft::{invalid, setjy::sampled_shape};

use super::solar2010::scalar;

mod brightness;
mod interpolate;

use brightness::Brightness;
use interpolate::window;

const AU_METRES: f64 = 1.495_978_706_6e11;
const LIGHT_SPEED: f64 = 299_792_458.;

/// Butler-JPL-Horizons 2012 apparent disk model for a Solar System body at a specified epoch.
pub struct Solar2012 {
    ephemeris: Ephemeris,
    brightness: Brightness,
}

impl Solar2012 {
    /// Opens the body's ephemeris and samples it at the requested Modified Julian Date in days.
    /// Missing models and uncovered epochs return an error.
    pub fn open(body: &str, mjd: f64) -> MsResult<Self> {
        if !mjd.is_finite() {
            return Err(invalid("Solar System epoch must be finite"));
        }
        let body = canonical_body(body).ok_or_else(|| {
            invalid(format!(
                "Solar System object {body:?} is not supported by Butler-JPL-Horizons 2012"
            ))
        })?;
        let roots: Vec<_> = MeasuresRuntime::discover_candidates()
            .map_err(invalid)?
            .into_iter()
            .map(|runtime| runtime.path)
            .collect();
        let ephemeris = Ephemeris::read(&roots, body, mjd)?;
        let models = roots
            .iter()
            .map(|root| root.join("alma/SolarSystemModels"))
            .find(|root| root.is_dir())
            .ok_or_else(|| invalid("Missing Tb or fd models in the data directory"))?;
        let brightness = Brightness::read(&models, body, mjd)?;
        Ok(Self {
            ephemeris,
            brightness,
        })
    }

    /// Borrows the apparent sky direction with its measure frame.
    pub fn direction(&self) -> &MDirection {
        &self.ephemeris.direction
    }

    /// Produces a disk component whose flux density is averaged over the requested frequency bands.
    pub fn component(
        &self,
        direction: MDirection,
        frame: &MeasFrame,
        frequencies: &[MFrequency],
        bands: &[[f64; 2]],
        by_channel: bool,
    ) -> MsResult<(SkyComponent, f64, bool)> {
        let first_frequency = frequencies
            .first()
            .ok_or_else(|| invalid("empty Solar System frequency list"))?;
        if bands.is_empty() {
            return Err(invalid("no Solar System frequency bands"));
        }
        if by_channel && bands.len() != frequencies.len() {
            return Err(invalid(format!(
                "Solar System band count ({}) does not match frequency count ({})",
                bands.len(),
                frequencies.len()
            )));
        }
        if frequencies
            .iter()
            .any(|frequency| !frequency.hz().is_finite() || frequency.hz() <= 0.)
        {
            return Err(invalid(
                "Solar System flux needs positive finite frequencies",
            ));
        }
        let topocentric =
            MRadialVelocity::new(self.ephemeris.radial_velocity, RadialVelocityRef::GEO)
                .convert_to(RadialVelocityRef::TOPO, frame)
                .map_err(invalid)?;
        let ratio =
            MDoppler::new(topocentric.ms() / LIGHT_SPEED, DopplerRef::BETA).as_frequency_ratio();
        let shift = 2. - ratio;
        if !shift.is_finite() || shift <= 0. {
            return Err(invalid("invalid Solar System Doppler frequency shift"));
        }
        let area = if self.brightness.absolute_flux {
            1.
        } else {
            1e26 * std::f64::consts::PI * self.ephemeris.major * self.ephemeris.minor * 0.25
        };
        let mut supported = false;
        let fluxes = bands
            .iter()
            .map(|&[low, high]| {
                let flux = self.brightness.sample([low * shift, high * shift]);
                supported |= flux.is_some();
                [flux.unwrap_or_default() * area, 0., 0., 0.]
            })
            .collect::<Vec<_>>();
        let first = fluxes[0][0];
        // The return and scratch model retain a zero for an unsupported band
        // if a component can still be computed for the field.
        let shape = ComponentShape::from_parameters(
            ShapeType::Disk,
            direction,
            &[
                self.ephemeris.major,
                self.ephemeris.minor,
                self.ephemeris.angle,
            ],
            None,
        )
        .map_err(invalid)?;
        let component = if by_channel && frequencies.len() > 1 {
            sampled_shape(shape, frequencies, fluxes)?.0
        } else {
            let ref_hz = if bands[0][0].is_finite() && bands[0][0] > 0. {
                bands[0][0]
            } else {
                first_frequency.hz()
            };
            let reference = MFrequency::new(ref_hz, first_frequency.refer());
            let spectrum = if by_channel {
                SpectralKind::SpectralIndex(casa_components::SpectralIndex::new(2.))
            } else {
                SpectralKind::Constant
            };
            SkyComponent::new(
                Flux::stokes_jy(first, 0., 0., 0.),
                shape,
                SpectralModel::new(reference, spectrum),
            )
        };
        Ok((component, first, supported))
    }
}

fn canonical_body(name: &str) -> Option<&'static str> {
    [
        "Venus", "Mars", "Jupiter", "Uranus", "Neptune", "Io", "Europa", "Ganymede", "Callisto",
        "Titan", "Ceres", "Juno", "Pallas", "Vesta", "Hygeia",
    ]
    .into_iter()
    .find(|body| name.eq_ignore_ascii_case(body))
}

struct Ephemeris {
    direction: MDirection,
    major: f64,
    minor: f64,
    angle: f64,
    radial_velocity: f64,
}

impl Ephemeris {
    fn read(roots: &[PathBuf], body: &str, mjd: f64) -> MsResult<Self> {
        let table = find_ephemeris(roots, body, mjd)?;
        let count = table.row_count();
        if count == 0 {
            return Err(invalid("empty 2012 Solar System ephemeris"));
        }
        let time = table.column_accessor("MJD")?;
        let (mut lower, mut upper) = (0, count - 1);
        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            let value = scalar(&time, middle)?;
            if !value.is_finite() {
                return Err(invalid("non-finite MJD in 2012 Solar System ephemeris"));
            }
            if value < mjd {
                lower = middle + 1;
            } else {
                upper = middle;
            }
        }
        let prior = lower.saturating_sub(1);
        let t_prior = scalar(&time, prior)?;
        let t_lower = scalar(&time, lower)?;
        if !t_prior.is_finite() || !t_lower.is_finite() {
            return Err(invalid("non-finite MJD in 2012 Solar System ephemeris"));
        }
        let nearest = if mjd < t_prior + (t_lower - t_prior) * 0.5 {
            prior
        } else {
            lower
        };
        let rows = window(count, nearest);
        let times = rows
            .clone()
            .map(|row| scalar(&time, row))
            .collect::<MsResult<Vec<_>>>()?;
        if times.iter().any(|t| !t.is_finite()) || !times.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(invalid(
                "2012 Solar System ephemeris MJD grid is not strictly increasing",
            ));
        }
        // Interpolation windows are chosen from the original grid. Passing a
        // second window here keeps exactly those already selected rows.
        let sample = |name: &str| -> MsResult<f64> {
            let column = table.column_accessor(name)?;
            let values = rows
                .clone()
                .map(|row| scalar(&column, row))
                .collect::<MsResult<Vec<_>>>()?;
            if values.iter().any(|value| !value.is_finite()) {
                return Err(invalid(format!(
                    "non-finite value in 2012 ephemeris column {name}"
                )));
            }
            let interpolated = interpolate::interpolate_window(&times, &values, mjd);
            if !interpolated.is_finite() {
                return Err(invalid(format!(
                    "non-finite interpolated value for 2012 ephemeris column {name}"
                )));
            }
            Ok(interpolated)
        };
        let optional_angle = |name: &str| -> MsResult<f64> {
            if !table
                .schema()
                .is_some_and(|schema| schema.column(name).is_some())
            {
                return Ok(0.);
            }
            let value = sample(name)?;
            Ok(if value == -999. { 0. } else { value })
        };
        let [radius_a, radius_b, radius_c] = radii_km(&table)?;
        if ![radius_a, radius_b, radius_c]
            .iter()
            .all(|radius| radius.is_finite() && *radius > 0.)
        {
            return Err(invalid("invalid Solar System radius or range"));
        }
        let distance = sample("Rho")? * AU_METRES;
        let equatorial = 500. * (radius_a + radius_b);
        let polar = 1000. * radius_c;
        // The model applies sin/cos directly to the tabulated DiskLat.
        let (sin, cos) = optional_angle("DiskLat")?.sin_cos();
        let apparent_pole = (equatorial * sin).hypot(polar * cos);
        if !distance.is_finite()
            || distance <= 0.
            || !equatorial.is_finite()
            || equatorial <= 0.
            || !apparent_pole.is_finite()
            || apparent_pole <= 0.
        {
            return Err(invalid("invalid Solar System radius or range"));
        }
        let major = 2. * equatorial / distance;
        let minor = 2. * apparent_pole / distance;
        let angle = optional_angle("NP_ang")?.to_radians();
        let radial_velocity = sample("RadVel")? * AU_METRES / 86_400.;
        if !major.is_finite()
            || major <= 0.
            || !minor.is_finite()
            || minor <= 0.
            || !angle.is_finite()
            || !radial_velocity.is_finite()
        {
            return Err(invalid(
                "invalid Solar System ephemeris geometry or velocity",
            ));
        }
        Ok(Self {
            direction: MDirection::from_angles(
                sample("RA")?.to_radians(),
                sample("DEC")?.to_radians(),
                DirectionRef::J2000,
            ),
            major,
            minor,
            angle,
            radial_velocity,
        })
    }
}

fn find_ephemeris(roots: &[PathBuf], body: &str, mjd: f64) -> MsResult<Table> {
    let prefix = format!("{body}_");
    for root in roots {
        let entries = std::fs::read_dir(root.join("ephemerides/JPL-Horizons"))
            .into_iter()
            .flatten()
            .flatten();
        for entry in entries {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.starts_with(&prefix) || !name.ends_with("J2000.tab") {
                continue;
            }
            let table = Table::open(TableOptions::new(path))?;
            let Some(Value::Scalar(ScalarValue::String(name))) = table.keywords().get("NAME")
            else {
                continue;
            };
            if name.eq_ignore_ascii_case(body)
                && endpoint(&table, "earliest").is_some_and(|first| first < mjd)
                && endpoint(&table, "latest").is_some_and(|last| mjd < last)
            {
                return Ok(table);
            }
        }
    }
    Err(invalid(format!(
        "no JPL-Horizons 2012 ephemeris for {body} at MJD {mjd}"
    )))
}

fn endpoint(table: &Table, name: &str) -> Option<f64> {
    let Value::Record(epoch) = table.keywords().get(name)? else {
        return None;
    };
    let Value::Record(m0) = epoch.get("m0")? else {
        return None;
    };
    let Value::Scalar(ScalarValue::Float64(value)) = m0.get("value")? else {
        return None;
    };
    value.is_finite().then_some(*value)
}

fn radii_km(table: &Table) -> MsResult<[f64; 3]> {
    let Some(Value::Record(radii)) = table.keywords().get("radii") else {
        return Err(invalid("the 2012 ephemeris has no radii"));
    };
    let Some(Value::Array(ArrayValue::Float64(values))) = radii.get("value") else {
        return Err(invalid("invalid 2012 ephemeris radii"));
    };
    values
        .iter()
        .copied()
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| invalid("expected three 2012 ephemeris radii"))
}

/// Returns edge pairs in hertz. A channel uses its center plus or minus half
/// its absolute width. A combined multi-channel window spans the extreme
/// channel centers.
pub fn bands(centers: &[f64], widths: &[f64], by_channel: bool) -> Vec<[f64; 2]> {
    if centers.is_empty() {
        return Vec::new();
    }
    if by_channel || centers.len() == 1 {
        centers
            .iter()
            .zip(widths)
            .map(|(&center, &width)| {
                let half = width.abs() * 0.5;
                [center - half, center + half]
            })
            .collect()
    } else if centers.iter().any(|center| !center.is_finite()) {
        vec![[f64::NAN, f64::NAN]]
    } else {
        let minimum = centers.iter().copied().fold(f64::INFINITY, f64::min);
        let maximum = centers.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        vec![[minimum, maximum]]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::Array1;

    fn epoch_kw(mjd: f64) -> Value {
        let m0 = RecordValue::new(vec![
            RecordField::new("value", Value::Scalar(ScalarValue::Float64(mjd))),
            RecordField::new("unit", Value::Scalar(ScalarValue::String("d".into()))),
        ]);
        Value::Record(RecordValue::new(vec![RecordField::new(
            "m0",
            Value::Record(m0),
        )]))
    }

    fn write_j2000_ephemeris(path: &std::path::Path, radii: [f64; 3], rhos: &[f64]) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("MJD", PrimitiveType::Float64),
            ColumnSchema::scalar("RA", PrimitiveType::Float64),
            ColumnSchema::scalar("DEC", PrimitiveType::Float64),
            ColumnSchema::scalar("Rho", PrimitiveType::Float64),
            ColumnSchema::scalar("RadVel", PrimitiveType::Float64),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for (i, &rho) in rhos.iter().enumerate() {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new(
                        "MJD",
                        Value::Scalar(ScalarValue::Float64(58000.0 + i as f64)),
                    ),
                    RecordField::new(
                        "RA",
                        Value::Scalar(ScalarValue::Float64(120.0 + 0.1 * i as f64)),
                    ),
                    RecordField::new("DEC", Value::Scalar(ScalarValue::Float64(10.0))),
                    RecordField::new("Rho", Value::Scalar(ScalarValue::Float64(rho))),
                    RecordField::new("RadVel", Value::Scalar(ScalarValue::Float64(0.001))),
                ]))
                .unwrap();
        }
        table
            .keywords_mut()
            .upsert("NAME", Value::Scalar(ScalarValue::String("Mars".into())));
        table.keywords_mut().upsert("earliest", epoch_kw(58000.0));
        table
            .keywords_mut()
            .upsert("latest", epoch_kw(58000.0 + (rhos.len() - 1) as f64));
        let rrec = RecordValue::new(vec![RecordField::new(
            "value",
            Value::Array(ArrayValue::Float64(
                Array1::from_vec(radii.to_vec()).into_dyn(),
            )),
        )]);
        table.keywords_mut().upsert("radii", Value::Record(rrec));
        table.save(TableOptions::new(path)).unwrap();
    }

    #[test]
    fn bands_handles_empty_signed_width_and_nan() {
        assert!(bands(&[], &[], false).is_empty());
        assert!(bands(&[], &[], true).is_empty());
        assert_eq!(bands(&[345.9e9], &[-1e9], false), vec![[345.4e9, 346.4e9]]);
        assert_eq!(
            bands(&[100e9, 102e9, 101e9], &[1e9, 1e9, 1e9], false),
            vec![[100e9, 102e9]]
        );
        let nan_band = bands(&[100e9, f64::NAN, 102e9], &[1e9, 1e9, 1e9], false);
        assert_eq!(nan_band.len(), 1);
        assert!(nan_band[0][0].is_nan() && nan_band[0][1].is_nan());
    }

    #[test]
    fn find_ephemeris_skips_regular_files_and_validates_radii_and_rho() {
        let dir = tempfile::tempdir().unwrap();
        let eph_dir = dir.path().join("ephemerides/JPL-Horizons");
        std::fs::create_dir_all(&eph_dir).unwrap();
        // A regular file matching the naming pattern must be skipped, not abort discovery.
        std::fs::write(eph_dir.join("Mars_00000-99999dUTC_J2000.tab"), b"stray").unwrap();
        let valid_tab = eph_dir.join("Mars_58000-58004dUTC_J2000.tab");
        write_j2000_ephemeris(
            &valid_tab,
            [3396.2, 3396.2, 3376.2],
            &[1.0, 1.01, 1.02, 1.03, 1.04],
        );

        let eph = Ephemeris::read(&[dir.path().to_path_buf()], "Mars", 58001.5).unwrap();
        assert!(eph.major > 0. && eph.minor > 0. && eph.major.is_finite());

        // Reject negative or NaN radii / NaN Rho.
        let bad_dir = tempfile::tempdir().unwrap();
        let bad_eph = bad_dir.path().join("ephemerides/JPL-Horizons");
        std::fs::create_dir_all(&bad_eph).unwrap();
        write_j2000_ephemeris(
            &bad_eph.join("Mars_58000-58004dUTC_J2000.tab"),
            [3396.2, -500.0, 3376.2],
            &[1.0, 1.0, 1.0, 1.0, 1.0],
        );
        assert!(Ephemeris::read(&[bad_dir.path().to_path_buf()], "Mars", 58001.5).is_err());

        assert!(Solar2012::open("Mars", f64::NAN).is_err());
        assert_eq!(canonical_body("mars"), Some("Mars"));
        assert_eq!(canonical_body("Pluto"), None);
    }

    #[test]
    fn solar2012_component_guards_empty_and_mismatched_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let eph_dir = dir.path().join("ephemerides/JPL-Horizons");
        std::fs::create_dir_all(&eph_dir).unwrap();
        write_j2000_ephemeris(
            &eph_dir.join("Mars_58000-58004dUTC_J2000.tab"),
            [3396.2, 3396.2, 3376.2],
            &[1.0, 1.0, 1.0, 1.0, 1.0],
        );
        let ephemeris = Ephemeris::read(&[dir.path().to_path_buf()], "Mars", 58001.5).unwrap();
        let model_file = dir.path().join("Mars_Tb.dat");
        std::fs::write(&model_file, "30.0 200.0\n1000.0 200.0\n").unwrap();
        let brightness = Brightness::read_static_for_test(&model_file).unwrap();
        let solar = Solar2012 {
            ephemeris,
            brightness,
        };
        let frame = MeasFrame::new();
        let dir_j2000 = solar.direction().clone();
        let f100 = MFrequency::new(100e9, FrequencyRef::TOPO);
        // Empty frequencies or bands or mismatched lengths return Err rather than panicking.
        assert!(
            solar
                .component(dir_j2000.clone(), &frame, &[], &[[99e9, 101e9]], false)
                .is_err()
        );
        assert!(
            solar
                .component(
                    dir_j2000.clone(),
                    &frame,
                    std::slice::from_ref(&f100),
                    &[],
                    false
                )
                .is_err()
        );
        assert!(
            solar
                .component(
                    dir_j2000,
                    &frame,
                    &[f100.clone(), f100],
                    &[[99e9, 101e9]],
                    true
                )
                .is_err()
        );
    }
}
