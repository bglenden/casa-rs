// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fixed and time-dependent calibrator flux polynomials.

use std::path::{Path, PathBuf};

use casa_core::measures::direction::MDirection;
use casa_core::{ArrayValue, ScalarValue};
use casa_measures::MeasuresRuntime;
use casa_ms::MsResult;
use casa_tables::{Table, TableOptions};
use time::{Date, Month};

use crate::ft::invalid;
use crate::interpolation::{self, Curve};

pub mod fixed;
mod sources;
pub use sources::source_direction;

use fixed::{FixedScale, FixedSpectrum};

#[derive(Clone, Copy)]
/// A supported absolute calibrator flux-density standard.
pub enum FluxScale {
    /// Standard evaluated from coefficients in the measures runtime.
    Table(CatalogScale),
    /// Standard with fixed spectrum coefficients compiled into the library.
    Fixed(FixedScale),
}

/// Match the descriptive scale strings accepted by the legacy imager.
pub fn canonical_tool_standard(name: &str) -> Option<&'static str> {
    let name = name.to_ascii_lowercase();
    let patterns: &[(&str, &[&str])] = &[
        ("Perley 90", &["perley", "90"]),
        ("Perley-Taylor 95", &["perley", "taylor", "95"]),
        ("Perley-Taylor 99", &["perley", "taylor", "99"]),
        ("Perley-Butler 2010", &["perley", "butler", "10"]),
        ("Perley-Butler 2013", &["perley", "butler", "13"]),
        ("Perley-Butler 2017", &["perley", "butler", "17"]),
        ("Scaife-Heald 2012", &["scaife", "heald", "12"]),
        ("Stevens-Reynolds 2016", &["stevens", "reynolds", "16"]),
        ("Baars", &["baars"]),
        ("Butler-JPL-Horizons 2010", &["jpl"]),
        ("Butler-JPL-Horizons 2010", &["horizons"]),
    ];
    patterns.iter().find_map(|&(standard, words)| {
        words
            .iter()
            .all(|word| name.contains(word))
            .then_some(standard)
    })
}

impl FluxScale {
    /// Resolves the exact canonical CASA name of a supported non-Solar-System standard.
    pub fn named(name: &str) -> Option<Self> {
        Some(match name {
            "Perley-Butler 2017" => Self::Table(CatalogScale::PerleyButler2017),
            "Perley-Butler 2013" => Self::Table(CatalogScale::PerleyButler2013),
            "Scaife-Heald 2012" => Self::Table(CatalogScale::ScaifeHeald2012),
            "Baars" => Self::Fixed(FixedScale::Baars),
            "Perley 90" => Self::Fixed(FixedScale::Perley90),
            "Perley-Taylor 95" => Self::Fixed(FixedScale::PerleyTaylor95),
            "Perley-Taylor 99" => Self::Fixed(FixedScale::PerleyTaylor99),
            "Perley-Butler 2010" => Self::Fixed(FixedScale::PerleyButler2010),
            "Stevens-Reynolds 2016" => Self::Fixed(FixedScale::StevensReynolds2016),
            _ => return None,
        })
    }

    /// Reports whether this standard supports interpolation across coefficient epochs.
    pub fn time_interpolation(self) -> bool {
        matches!(self, Self::Table(scale) if scale.time_interpolation())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
/// Flux standards whose coefficients come from a CASA reference table.
pub enum CatalogScale {
    /// Perley–Butler 2017 coefficient table.
    PerleyButler2017,
    /// Perley–Butler 2013 coefficient table.
    PerleyButler2013,
    /// Scaife–Heald 2012 low-frequency coefficient table.
    ScaifeHeald2012,
}

impl CatalogScale {
    fn time_interpolation(self) -> bool {
        self != Self::ScaifeHeald2012
    }

    fn table(self) -> &'static str {
        match self {
            Self::PerleyButler2017 => "PerleyButler2017Coeffs",
            Self::PerleyButler2013 => "PerleyButler2013Coeffs",
            Self::ScaifeHeald2012 => "ScaifeHeald2012Coeffs",
        }
    }
}

/// An open flux-density standard and any positional calibrator catalog available to identify
/// sources.
pub struct FluxCatalog {
    cone_table: Option<PathBuf>,
    coefficients: Coefficients,
}

enum Coefficients {
    Table(TabulatedCoefficients),
    Fixed(FixedScale),
}

struct TabulatedCoefficients {
    scale: CatalogScale,
    table: Box<Table>,
    epochs: Vec<f64>,
}

/// Outcome of identifying a calibrator and resolving its spectrum for the selected standard.
pub enum CatalogMatch<'a> {
    /// Identified calibrator with an evaluable spectrum.
    Spectrum(CalibratorSpectrum<'a>),
    /// Neither source name nor catalog position identifies a supported calibrator.
    UnknownSource,
    /// Identified calibrator without coefficients in this standard, with the canonical source name.
    MissingCoefficients(&'static str),
}

/// Calibrator spectrum for a particular standard and observation epoch.
pub enum CalibratorSpectrum<'a> {
    /// Table-backed spectrum borrowing the coefficient epoch grid.
    Table(TabulatedSpectrum<'a>),
    /// Spectrum evaluated from fixed coefficients.
    Fixed(FixedSpectrum),
}

/// Table-backed flux-density spectrum with coefficient interpolation at the requested Modified
/// Julian Date.
pub struct TabulatedSpectrum<'a> {
    scale: CatalogScale,
    coefficients: Vec<Vec<f32>>,
    epochs: &'a [f64],
    time_mjd: f64,
    interpolation: Curve,
}

impl FluxCatalog {
    /// Opens a standard using discovered measures roots. Missing or malformed required coefficient
    /// tables return an error.
    pub fn open(scale: FluxScale) -> MsResult<Self> {
        let candidates = MeasuresRuntime::discover_candidates().map_err(invalid)?;
        let roots: Vec<_> = candidates
            .into_iter()
            .map(|candidate| candidate.path.join("nrao/VLA/standards"))
            .collect();
        let cone_table = find_table("fluxcalibrator.data", &roots);
        let coefficients = match scale {
            FluxScale::Table(scale) => {
                Coefficients::Table(TabulatedCoefficients::open(scale, &roots)?)
            }
            FluxScale::Fixed(scale) => Coefficients::Fixed(scale),
        };
        Ok(Self {
            cone_table,
            coefficients,
        })
    }

    /// Returns the canonical CASA name of the open flux standard.
    pub fn standard_name(&self) -> &'static str {
        match &self.coefficients {
            Coefficients::Table(table) => match table.scale {
                CatalogScale::PerleyButler2017 => "Perley-Butler 2017",
                CatalogScale::PerleyButler2013 => "Perley-Butler 2013",
                CatalogScale::ScaifeHeald2012 => "Scaife-Heald 2012",
            },
            Coefficients::Fixed(scale) => match scale {
                FixedScale::Baars => "Baars",
                FixedScale::Perley90 => "Perley 90",
                FixedScale::PerleyTaylor95 => "Perley-Taylor 95",
                FixedScale::PerleyTaylor99 => "Perley-Taylor 99",
                FixedScale::PerleyButler2010 => "Perley-Butler 2010",
                FixedScale::StevensReynolds2016 => "Stevens-Reynolds 2016",
            },
        }
    }

    /// Builds the diagnostic for a known source absent from the current standard's coefficients.
    pub fn missing_coefficients(&self, source: &str) -> casa_ms::MsError {
        let table = match &self.coefficients {
            Coefficients::Table(coefficients) => coefficients.table.path().map_or_else(
                || coefficients.scale.table().into(),
                |path| path.display().to_string(),
            ),
            Coefficients::Fixed(_) => "the requested standard".into(),
        };
        invalid(format!("{source} does not appears to be in {table}"))
    }

    /// Looks up a calibrator by field name or measured sky position, selecting coefficients for the
    /// requested MJD in days and interpolation method.
    pub fn spectrum(
        &self,
        field: &str,
        direction: &MDirection,
        time_mjd: f64,
        interpolation: Curve,
    ) -> MsResult<CatalogMatch<'_>> {
        if !time_mjd.is_finite() {
            return Err(invalid("flux standard epoch must be finite"));
        }
        let Some(name) = sources::identify(field, direction, self.cone_table.as_deref())? else {
            return Ok(CatalogMatch::UnknownSource);
        };
        match &self.coefficients {
            Coefficients::Table(coefficients) => {
                coefficients.spectrum(name, time_mjd, interpolation)
            }
            Coefficients::Fixed(scale) => Ok(match scale.spectrum(name) {
                Some(spectrum) => CatalogMatch::Spectrum(CalibratorSpectrum::Fixed(spectrum)),
                None => CatalogMatch::UnknownSource,
            }),
        }
    }
}

impl TabulatedCoefficients {
    fn open(scale: CatalogScale, roots: &[PathBuf]) -> MsResult<Self> {
        let path = find_table(scale.table(), roots).ok_or_else(|| {
            invalid(format!(
                "VLA flux standard table {} was not found",
                scale.table()
            ))
        })?;
        let table = Box::new(Table::open(TableOptions::new(path))?);
        let epochs = read_epochs(&table)?;
        Ok(Self {
            scale,
            table,
            epochs,
        })
    }

    fn spectrum(
        &self,
        name: &'static str,
        time_mjd: f64,
        interpolation: Curve,
    ) -> MsResult<CatalogMatch<'_>> {
        let name = if name == "0133-3629" {
            "J0133-3629"
        } else {
            name
        };
        let column_name = format!("{name}_coeffs");
        if self
            .table
            .schema()
            .and_then(|schema| schema.column(&column_name))
            .is_none()
        {
            return Ok(CatalogMatch::MissingCoefficients(name));
        }
        let column = self.table.column_accessor(&column_name)?;
        let variable =
            self.scale.time_interpolation() && matches!(name, "3C48" | "3C138" | "3C147");
        let count = if variable { self.epochs.len() } else { 1 };
        if variable && count < 4 {
            return Err(invalid(format!(
                "flux standard for {name} needs four distinct epochs"
            )));
        }
        let coefficients = (0..count)
            .map(|row| match column.array_cell(row)? {
                ArrayValue::Float32(coefficients)
                    if !coefficients.is_empty() && coefficients.iter().all(|c| c.is_finite()) =>
                {
                    Ok(coefficients.iter().copied().collect())
                }
                _ => Err(invalid(format!(
                    "invalid flux calibrator coefficients for {name}"
                ))),
            })
            .collect::<MsResult<_>>()?;
        Ok(CatalogMatch::Spectrum(CalibratorSpectrum::Table(
            TabulatedSpectrum {
                scale: self.scale,
                coefficients,
                epochs: &self.epochs[..count],
                time_mjd,
                interpolation,
            },
        )))
    }
}

impl CalibratorSpectrum<'_> {
    /// Evaluates flux density in janskys at the input frequency in hertz.
    pub fn flux(&self, frequency_hz: f64) -> f64 {
        match self {
            Self::Table(spectrum) => spectrum.flux(frequency_hz),
            Self::Fixed(spectrum) => spectrum.flux(frequency_hz),
        }
    }
}

impl TabulatedSpectrum<'_> {
    fn flux(&self, frequency_hz: f64) -> f64 {
        if !frequency_hz.is_finite() || frequency_hz <= 0. {
            return f64::NAN;
        }
        if self.scale == CatalogScale::ScaifeHeald2012 {
            let log_freq = (frequency_hz / 150e6).log10();
            let coefficients = &self.coefficients[0];
            let log_flux = coefficients[1..]
                .iter()
                .rev()
                .fold(0., |acc, &coefficient| {
                    (acc + f64::from(coefficient)) * log_freq
                });
            return f64::from(coefficients[0]) * 10_f64.powf(log_flux);
        }
        let log_freq = (frequency_hz * 1e-9).log10();
        let value =
            |row: usize| 10_f64.powf(log_polynomial(&self.coefficients[row], log_freq)) as f32;
        if self.epochs.len() == 1 {
            return f64::from(value(0));
        }
        if self.interpolation == Curve::Nearest {
            // Interpolate1D selects the previous epoch until half a day
            // before the next one and holds both ends outside the table.
            let next = self.epochs.partition_point(|&epoch| epoch < self.time_mjd);
            let index = match self.epochs.get(next) {
                Some(&epoch) if epoch - self.time_mjd < 0.5 => next,
                _ => next.saturating_sub(1),
            };
            return f64::from(value(index));
        }
        let points = self
            .epochs
            .iter()
            .enumerate()
            .map(|(row, &epoch)| (epoch, value(row), 0.))
            .collect::<Vec<_>>();
        let second = if self.interpolation == Curve::Spline {
            // casacore Interpolate1D leaves the first interior value at
            // its forward-elimination result, as does InterpolateArray1D.
            interpolation::array_spline_derivatives(&points)
        } else {
            Vec::new()
        };
        f64::from(
            interpolation::sample_extrapolating(
                &points,
                self.time_mjd,
                self.interpolation,
                &second,
            )
            .0,
        )
    }
}

fn log_polynomial(coefficients: &[f32], log_frequency: f64) -> f64 {
    coefficients.iter().rev().fold(0., |acc, &coefficient| {
        acc * log_frequency + f64::from(coefficient)
    })
}

fn find_table(name: &str, roots: &[PathBuf]) -> Option<PathBuf> {
    std::iter::once(PathBuf::from(name))
        .chain(roots.iter().map(|root| root.join(name)))
        .find(|path| Path::is_dir(path))
}

fn read_epochs(table: &Table) -> MsResult<Vec<f64>> {
    let column = table.column_accessor("Epoch")?;
    let mut epochs = Vec::new();
    let mut days_in_year = 365.;
    for row in 0..table.row_count() {
        let ScalarValue::Float64(epoch) = column.scalar_cell(row)? else {
            return Err(invalid(
                "flux standard Epoch must be a double-precision fractional year",
            ));
        };
        if !epoch.is_finite() || *epoch < 0. || epoch.trunc() > f64::from(i32::MAX) {
            return Err(invalid("invalid flux standard epoch"));
        }
        let year = epoch.trunc() as i32;
        let start = Date::from_calendar_date(year, Month::January, 1).map_err(invalid)?;
        if time::util::is_leap_year(year) {
            // The CASA table reader retains 366 for subsequent rows.
            days_in_year = 366.;
        }
        let days = (epoch.fract() * days_in_year) as f32;
        let mjd = f64::from(start.to_julian_day() - 2_400_001) + f64::from(days);
        if !mjd.is_finite() {
            return Err(invalid("invalid flux standard epoch"));
        }
        epochs.push(mjd);
    }
    if epochs.is_empty() || !epochs.is_sorted_by(|a, b| a < b) {
        return Err(invalid("invalid flux standard epoch grid"));
    }
    Ok(epochs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::Array1;

    fn write_coeff_table(path: &Path, epochs: &[f64], col_name: &str, coeffs: &[Vec<f32>]) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("Epoch", PrimitiveType::Float64),
            ColumnSchema::array_variable(col_name, PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for (&epoch, values) in epochs.iter().zip(coeffs) {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("Epoch", Value::Scalar(ScalarValue::Float64(epoch))),
                    RecordField::new(
                        col_name,
                        Value::Array(ArrayValue::Float32(
                            Array1::from_vec(values.clone()).into_dyn(),
                        )),
                    ),
                ]))
                .unwrap();
        }
        table.save(TableOptions::new(path)).unwrap();
    }

    #[test]
    fn canonical_tool_standard_and_named_scales() {
        assert_eq!(
            canonical_tool_standard("Perley & Butler 17"),
            Some("Perley-Butler 2017")
        );
        assert_eq!(canonical_tool_standard("BAARS 77"), Some("Baars"));
        assert_eq!(
            canonical_tool_standard("Butler-JPL-Horizons 2012"),
            Some("Butler-JPL-Horizons 2010")
        );
        assert_eq!(canonical_tool_standard("Perley-Butler"), None);
        assert!(
            FluxScale::named("Perley-Butler 2017")
                .unwrap()
                .time_interpolation()
        );
        assert!(
            !FluxScale::named("Scaife-Heald 2012")
                .unwrap()
                .time_interpolation()
        );
        assert!(!FluxScale::named("Baars").unwrap().time_interpolation());
    }

    #[test]
    fn tabulated_spectrum_nearest_half_day_rule_and_guards() {
        let dir = tempfile::tempdir().unwrap();
        let table_path = dir.path().join("PerleyButler2017Coeffs");
        write_coeff_table(
            &table_path,
            &[2010.0, 2011.0, 2012.0, 2017.0],
            "3C48_coeffs",
            &[vec![1.0], vec![1.1], vec![1.2], vec![1.3]],
        );
        let coeffs = TabulatedCoefficients::open(
            CatalogScale::PerleyButler2017,
            &[dir.path().to_path_buf()],
        )
        .unwrap();
        let catalog = FluxCatalog {
            cone_table: None,
            coefficients: Coefficients::Table(coeffs),
        };
        let origin = MDirection::from_angles(0., 0., DirectionRef::J2000);

        // Non-finite MJD must be rejected instead of silently picking epoch 0.
        assert!(
            catalog
                .spectrum("3C48", &origin, f64::NAN, Curve::Nearest)
                .is_err()
        );
        assert!(
            catalog
                .spectrum("3C48", &origin, f64::INFINITY, Curve::Nearest)
                .is_err()
        );

        // Epoch 2017.0 is MJD 57754.0: 0.6d prior stays on 2012.0, 0.4d prior switches to 2017.0.
        let CatalogMatch::Spectrum(before) = catalog
            .spectrum("3C48", &origin, 57753.4, Curve::Nearest)
            .unwrap()
        else {
            panic!("expected 3C48 spectrum");
        };
        let CatalogMatch::Spectrum(after) = catalog
            .spectrum("3C48", &origin, 57753.6, Curve::Nearest)
            .unwrap()
        else {
            panic!("expected 3C48 spectrum");
        };
        assert!((before.flux(1e9) - 10_f64.powf(1.2)).abs() < 1e-4);
        assert!((after.flux(1e9) - 10_f64.powf(1.3)).abs() < 1e-4);

        // Non-positive and non-finite frequencies return NaN.
        for bad in [0.0, -1e9, f64::NAN, f64::INFINITY] {
            assert!(before.flux(bad).is_nan(), "expected NaN for {bad}");
        }
    }

    #[test]
    fn tabulated_coefficients_reject_nonfinite_coeffs_and_bad_epochs() {
        let dir = tempfile::tempdir().unwrap();
        let bad_coeff_path = dir.path().join("ScaifeHeald2012Coeffs");
        write_coeff_table(
            &bad_coeff_path,
            &[2012.0],
            "3C286_coeffs",
            &[vec![27.477, f32::NAN]],
        );
        let coeffs =
            TabulatedCoefficients::open(CatalogScale::ScaifeHeald2012, &[dir.path().to_path_buf()])
                .unwrap();
        assert!(coeffs.spectrum("3C286", 58000.0, Curve::Nearest).is_err());

        let neg_epoch_path = dir.path().join("PerleyButler2013Coeffs");
        write_coeff_table(&neg_epoch_path, &[-2010.5], "3C286_coeffs", &[vec![1.0]]);
        assert!(
            TabulatedCoefficients::open(
                CatalogScale::PerleyButler2013,
                &[dir.path().to_path_buf()],
            )
            .is_err()
        );
    }
}
