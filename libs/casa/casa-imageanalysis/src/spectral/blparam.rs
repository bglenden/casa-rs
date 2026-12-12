// SPDX-License-Identifier: LGPL-3.0-or-later
//! Variable baseline parameter (`blparam`) parsing and CSV diagnostic output (`bloutput`) for `imbaseline`.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use casa_numerics::baseline::basis::{PolynomialFamily, validate_sinusoid_context};
use casa_numerics::baseline::line_finder::MadLineFinder;

/// Baseline function family for a single image spectrum.
#[derive(Debug, Clone)]
pub(crate) enum SpectrumBasisSpec {
    Polynomial {
        family: PolynomialFamily,
        order: usize,
    },
    CubicSpline {
        pieces: usize,
    },
    Sinusoid {
        waves: Vec<usize>,
    },
}

/// Per-spectrum settings parsed from one row of a `blparam` file.
#[derive(Debug, Clone)]
pub(crate) struct VariableEntry {
    pub(crate) mask: String,
    pub(crate) clip_sigma: f64,
    pub(crate) max_fits: usize,
    pub(crate) line_finder: Option<MadLineFinder>,
    pub(crate) basis: SpectrumBasisSpec,
}

/// Collection of per-spectrum baseline settings keyed by `(row, pol)`.
#[derive(Debug, Clone)]
pub(crate) struct VariableBaselineTable {
    entries: BTreeMap<(usize, usize), VariableEntry>,
    context_limits: [Option<usize>; 4],
}

impl VariableBaselineTable {
    pub(crate) fn open(path: &Path) -> Result<Self, String> {
        let file = File::open(path).map_err(|error| {
            format!(
                "Cannot open baseline parameter file '{}': {error}",
                path.display()
            )
        })?;
        let reader = BufReader::new(file);
        let mut entries = BTreeMap::new();
        let mut context_limits = [None::<usize>; 4];
        for (index, line) in reader.lines().enumerate() {
            let line = line.map_err(|error| error.to_string())?;
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, entry, (family, order)) =
                parse_line(&line).map_err(|error| format!("line {}: {error}", index + 1))?;
            context_limits[family] =
                Some(context_limits[family].map_or(order, |old| old.max(order)));
            entries.insert(key, entry);
        }
        Ok(Self {
            entries,
            context_limits,
        })
    }

    pub(crate) fn get(&self, row: usize, pol: usize) -> Option<&VariableEntry> {
        self.entries.get(&(row, pol))
    }

    pub(crate) fn validate_contexts(&self, channels: usize) -> Result<(), String> {
        let [polynomial, chebyshev, spline, wave] = self.context_limits;
        if polynomial.is_some_and(|order| order >= channels)
            || chebyshev.is_some_and(|order| order >= channels)
            || spline.is_some_and(|pieces| pieces == 0 || pieces + 3 > channels)
        {
            return Err("sakura_CreateLSQFitContextFloat() failed -- InvalidArgument".into());
        }
        if let Some(wave) = wave {
            validate_sinusoid_context(wave, channels)?;
        }
        Ok(())
    }
}

type ParsedLine = ((usize, usize), VariableEntry, (usize, usize));

fn parse_line(line: &str) -> Result<ParsedLine, String> {
    let mut values = line.split(',');
    let mut field = || values.next().unwrap_or_default();
    let row = number(field(), "row")?;
    let pol = number(field(), "polarization")?;
    let mask = field().to_owned();
    let iterations = field();
    if iterations.is_empty() {
        return Err("Number of maximum clip iteration is mandatory".into());
    }
    let iterations: u16 = number(iterations, "clip iteration")?;
    let clip_sigma = f64::from(optional(field(), "clip threshold", 3.0_f32)?);
    if !clip_sigma.is_finite() || clip_sigma <= 0.0 {
        return Err("clip threshold must be positive".into());
    }
    let lf_enabled = field() == "true";
    let lf_thresh = field();
    let left = field();
    let right = field();
    let average = field();
    let line_finder = if lf_enabled {
        let threshold = f64::from(optional(lf_thresh, "line threshold", 5.0_f32)?);
        let avg: i64 = optional(average, "channel average limit", 0_i64)?;
        let left_edge: i64 = optional(left, "left edge", 0_i64)?;
        let right_edge: i64 = optional(right, "right edge", 0_i64)?;
        Some(MadLineFinder::from_params(
            threshold,
            avg,
            4,
            &[left_edge, right_edge],
        ))
    } else {
        None
    };
    let family = field();
    let order = field();
    let pieces = field();
    let (basis, context) = match family {
        "cspline" => {
            if pieces.is_empty() {
                return Err("Baseline type 'cspline' requires num_piece value.".into());
            }
            let pieces: usize = number(pieces, "num_piece")?;
            if pieces > usize::from(u16::MAX) {
                return Err("num_piece is larger than max of uint16_t".into());
            }
            (SpectrumBasisSpec::CubicSpline { pieces }, (2, pieces))
        }
        "sinusoid" => {
            let waves = bracketed_waves(line)?;
            let maximum = *waves.last().expect("nonempty wavenumbers") as u16;
            (
                SpectrumBasisSpec::Sinusoid { waves },
                (3, usize::from(maximum)),
            )
        }
        _ => {
            if order.is_empty() {
                return Err("Baseline type 'poly' and 'chebyshev' require order value.".into());
            }
            let order: u16 = number(order, "polynomial order")?;
            let order = usize::from(order);
            let is_cheb = family == "chebyshev";
            let poly_family = if is_cheb {
                PolynomialFamily::Chebyshev
            } else {
                PolynomialFamily::Monomial
            };
            (
                SpectrumBasisSpec::Polynomial {
                    family: poly_family,
                    order,
                },
                (usize::from(is_cheb), order),
            )
        }
    };
    Ok((
        (row, pol),
        VariableEntry {
            mask,
            clip_sigma,
            max_fits: usize::from(iterations.wrapping_add(1)),
            line_finder,
            basis,
        },
        context,
    ))
}

fn number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T, String> {
    text.trim()
        .parse()
        .map_err(|_| format!("Invalid {name}: {text:?}"))
}

fn optional<T: std::str::FromStr>(text: &str, name: &str, default: T) -> Result<T, String> {
    if text.is_empty() {
        Ok(default)
    } else {
        number(text, name)
    }
}

fn bracketed_waves(line: &str) -> Result<Vec<usize>, String> {
    for tail in line.split('[').skip(1) {
        let Some((contents, _)) = tail.split_once(']') else {
            continue;
        };
        let mut waves = Vec::new();
        if contents.split(',').all(|word| {
            let word = word.trim();
            if !word.bytes().all(|byte| byte.is_ascii_digit()) {
                return false;
            }
            match word.parse::<usize>() {
                Ok(wave) => {
                    waves.push(wave);
                    true
                }
                Err(_) => false,
            }
        }) {
            waves.sort_unstable();
            waves.dedup();
            return Ok(waves);
        }
    }
    Err("Incorrect format or empty nwave list given. Use a list such as [1,2].".into())
}

/// One fitted spectrum diagnostic row for `bloutput` CSV export.
#[derive(Debug, Clone)]
pub(crate) struct BaselineCsvRecord {
    pub(crate) row: usize,
    pub(crate) time: f64,
    pub(crate) mask_ranges: Vec<u32>,
    pub(crate) basis: SpectrumBasisSpec,
    pub(crate) coefficients: Vec<f64>,
    pub(crate) rms: f32,
    pub(crate) clipped: usize,
}

/// Write `bloutput` CSV file matching `casatasks.sdbaseline(blformat="csv")`.
pub(crate) fn write_bloutput_csv(path: &Path, records: &[BaselineCsvRecord]) -> Result<(), String> {
    use std::fmt::Write as _;

    let file = File::create(path).map_err(|e| e.to_string())?;
    let mut writer = BufWriter::new(file);
    let mut line = String::with_capacity(256);
    for rec in records {
        line.clear();
        let _ = write!(line, "{},0,0,0,", rec.row);
        push_significant(&mut line, rec.time, 12);
        line.push(',');
        push_ranges(&mut line, &rec.mask_ranges);
        line.push(',');
        match &rec.basis {
            SpectrumBasisSpec::Polynomial {
                family: PolynomialFamily::Monomial,
                order,
            } => {
                let _ = write!(line, "poly,{order},");
            }
            SpectrumBasisSpec::Polynomial {
                family: PolynomialFamily::Chebyshev,
                order,
            } => {
                let _ = write!(line, "chebyshev,{order},");
            }
            SpectrumBasisSpec::CubicSpline { pieces } => {
                let _ = write!(line, "cspline,{pieces},");
            }
            SpectrumBasisSpec::Sinusoid { waves } => {
                line.push_str("sinusoid,");
                for (i, w) in waves.iter().enumerate() {
                    if i != 0 {
                        line.push(';');
                    }
                    let _ = write!(line, "{w}");
                }
                line.push(',');
            }
        }
        for (i, &v) in rec.coefficients.iter().enumerate() {
            if i != 0 {
                line.push(',');
            }
            push_significant(&mut line, f64::from(v as f32), 8);
        }
        line.push(',');
        push_significant(&mut line, f64::from(rec.rms), 8);
        let _ = writeln!(line, ",{}", rec.clipped);
        writer
            .write_all(line.as_bytes())
            .map_err(|e| e.to_string())?;
    }
    writer.flush().map_err(|e| e.to_string())
}

pub(crate) fn mask_ranges(mask: &[bool]) -> Vec<u32> {
    let mut ranges = Vec::new();
    let mut start = None;
    for (index, &included) in mask.iter().enumerate() {
        if included {
            start.get_or_insert(index as u32);
        } else if let Some(first) = start.take() {
            ranges.extend([first, index as u32 - 1]);
        }
    }
    if let Some(first) = start {
        ranges.extend([first, mask.len() as u32 - 1]);
    }
    ranges
}

fn push_ranges(out: &mut String, mask: &[u32]) {
    use std::fmt::Write as _;

    out.push('[');
    for (index, pair) in mask.as_chunks::<2>().0.iter().enumerate() {
        if index != 0 {
            out.push(';');
        }
        let _ = write!(out, "[{};{}]", pair[0], pair[1]);
    }
    out.push(']');
}

fn push_significant(out: &mut String, value: f64, precision: usize) {
    use std::fmt::Write as _;

    if !value.is_finite() || value == 0.0 {
        let _ = write!(out, "{value}");
        return;
    }
    let start = out.len();
    let _ = write!(out, "{:.*e}", precision - 1, value);
    let exponent = {
        let slice = &out[start..];
        let (_, exponent) = slice.split_once('e').expect("scientific notation");
        exponent.parse::<i32>().expect("scientific exponent")
    };
    if exponent < -4 || exponent >= precision as i32 {
        let e_pos = start + out[start..].find('e').expect("scientific e");
        let mantissa_trimmed_len = trim_decimals(&out[start..e_pos]).len();
        out.truncate(start + mantissa_trimmed_len);
        let _ = write!(out, "e{exponent:+03}");
    } else {
        out.truncate(start);
        let decimals = (precision as i32 - 1 - exponent) as usize;
        let _ = write!(out, "{value:.decimals$}");
        let trimmed_len = trim_decimals(&out[start..]).len();
        out.truncate(start + trimmed_len);
    }
}

fn trim_decimals(value: &str) -> &str {
    if value.contains('.') {
        value.trim_end_matches('0').trim_end_matches('.')
    } else {
        value
    }
}
