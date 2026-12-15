// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sofue & Reich (1979) Pressed-out polynomial baseline subtraction (`sdfixscan` `mode='model'`).

use std::path::Path;

use casa_core::quanta::{Quantity, Unit};
use casa_imageanalysis::tool::AttachedImage;
use casa_imageanalysis::tool::pixels::{PixelChunk, write_chunk_casa};
use casa_numerics::baseline::basis::{
    ChebyshevQr, chebyshev_conditioned_x, evaluate_chebyshev, evaluate_monomial,
};
use casa_numerics::solve_symmetric_positive_definite;
use ndarray::ArrayD;

use super::{
    FixScanPressedOut, FixScanReport, FixScanSize, StagedImageOutput, Threshold, for_each_plane,
    inspect_image_layout, read_mask_plane, read_pixel_plane,
};

pub(super) fn run(
    infile: &Path,
    options: &FixScanPressedOut,
    direction: f64,
    threshold: Threshold,
    outfile: &Path,
    overwrite: bool,
) -> Result<FixScanReport, String> {
    let fit_axis_kind = match direction {
        0.0 => 0usize,
        90.0 => 1usize,
        _ => {
            return Err(
                "Sorry, the task don't support inclined scan with respect to horizontal or vertical axis, right now."
                    .into(),
            );
        }
    };
    validate_pressed_out_beam(options)?;

    let layout = inspect_image_layout(infile)?;
    let [nx, ny] = [
        layout.shape[layout.dir_axes[0]],
        layout.shape[layout.dir_axes[1]],
    ];
    let terms = options
        .numpoly
        .checked_add(1)
        .ok_or_else(|| "numpoly overflows polynomial terms.".to_string())?;

    let input = AttachedImage::open(infile).map_err(|error| error.to_string())?;
    let staged = StagedImageOutput::prepare(infile, outfile, overwrite)?;
    let output = AttachedImage::open(&staged.product).map_err(|error| error.to_string())?;

    for_each_plane(
        &layout.shape,
        layout.dir_axes,
        &layout.non_dir_axes,
        |blc, trc| {
            let mut plane = read_pixel_plane(&input, blc, trc, nx, ny)?;
            let mask = layout
                .has_mask
                .then(|| read_mask_plane(&input, blc, trc, nx, ny))
                .transpose()?;
            subtract_polynomial_scan(
                &mut plane,
                mask.as_ref(),
                fit_axis_kind,
                terms,
                threshold,
                layout.is_float32,
            )?;
            let out_plane = reshape_plane_to_image(&layout.shape, layout.dir_axes, plane)?;
            write_chunk_casa(
                &output,
                PixelChunk::Double(out_plane),
                blc,
                &[],
                false,
                false,
                None,
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        },
    )?;

    drop(output);
    drop(input);
    let history = format!(
        "sdfixscan(infiles={:?}, mode='model', numpoly={}, direction={}, tmax={}, tmin={}, outfile={:?}, overwrite={})",
        infile.display().to_string(),
        options.numpoly,
        direction,
        threshold.max.unwrap_or(0.0),
        threshold.min.unwrap_or(0.0),
        outfile.display().to_string(),
        overwrite,
    );
    staged.publish(&history)?;

    Ok(FixScanReport {
        outfile: outfile.to_path_buf(),
        shape: layout.shape,
    })
}

fn validate_pressed_out_beam(options: &FixScanPressedOut) -> Result<(), String> {
    let arcsec = Unit::new("arcsec").expect("arcsec unit is valid");
    let beam = parse_angular_size(&options.beamsize, &arcsec, "beamsize")?;
    let smooth = match &options.smoothsize {
        FixScanSize::Quantity(text) => {
            let q = Quantity::read(text.trim())
                .map_err(|error| format!("Invalid smoothsize {text:?}: {error}"))?;
            let val = q.get_value_in(&arcsec).map_err(|_| {
                "Exception: The units of the major axis must be angular.".to_string()
            })?;
            if !val.is_finite() || val <= 0.0 {
                return Err(
                    "Gaussian2DParam<T>::setMajorAxis(const T &width) - width must be positive"
                        .into(),
                );
            }
            val
        }
        FixScanSize::Numeric(scale) => {
            if !scale.is_finite() {
                return Err("smoothsize must be finite.".into());
            }
            let width = beam * *scale;
            if !width.is_finite() || width <= 0.0 {
                return Err(
                    "Gaussian2DParam<T>::setMajorAxis(const T &width) - width must be positive"
                        .into(),
                );
            }
            width
        }
    };
    if smooth <= 0.0 {
        return Err(
            "Gaussian2DParam<T>::setMajorAxis(const T &width) - width must be positive".into(),
        );
    }
    Ok(())
}

fn parse_angular_size(size: &FixScanSize, arcsec: &Unit, name: &str) -> Result<f64, String> {
    match size {
        FixScanSize::Numeric(value) => {
            if !value.is_finite() {
                return Err(format!("{name} must be finite."));
            }
            Ok(*value)
        }
        FixScanSize::Quantity(text) => {
            let q = Quantity::read(text.trim())
                .map_err(|error| format!("Invalid {name} {text:?}: {error}"))?;
            q.get_value_in(arcsec)
                .map_err(|_| format!("{name} {text:?} must have angular units."))
        }
    }
}

fn is_cell_valid(
    plane: &ArrayD<f64>,
    mask: Option<&ArrayD<bool>>,
    fit_axis_kind: usize,
    threshold: Threshold,
    pos: usize,
    other: usize,
) -> bool {
    let idx = if fit_axis_kind == 0 {
        [pos, other]
    } else {
        [other, pos]
    };
    let value = plane[idx.as_slice()];
    mask.is_none_or(|m| m[idx.as_slice()]) && value.is_finite() && threshold.accepts(value)
}

fn subtract_polynomial_scan(
    plane: &mut ArrayD<f64>,
    mask: Option<&ArrayD<bool>>,
    fit_axis_kind: usize,
    terms: usize,
    threshold: Threshold,
    is_float32: bool,
) -> Result<(), String> {
    let shape = plane.shape().to_vec();
    let (line_len, other_len) = if fit_axis_kind == 0 {
        (shape[0], shape[1])
    } else {
        (shape[1], shape[0])
    };
    // CASA's `numpy.ma.polyfit(x, mdata, deg)` uses `mask_rows` on 2D arrays, keeping only
    // scan-axis coordinates unmasked across every perpendicular slice. Keep that behavior when
    // shared coordinates exist for exact parity (`test101`/`test102`), and fall back to per-line
    // masking if disjoint masks leave no shared coordinate.
    let shared_positions: Vec<usize> = (0..line_len)
        .filter(|&pos| {
            (0..other_len)
                .all(|other| is_cell_valid(plane, mask, fit_axis_kind, threshold, pos, other))
        })
        .collect();

    let mut samples = Vec::with_capacity(line_len);
    for other in 0..other_len {
        samples.clear();
        if shared_positions.is_empty() {
            for pos in 0..line_len {
                if is_cell_valid(plane, mask, fit_axis_kind, threshold, pos, other) {
                    let idx = if fit_axis_kind == 0 {
                        [pos, other]
                    } else {
                        [other, pos]
                    };
                    samples.push((pos, plane[idx.as_slice()]));
                }
            }
        } else {
            for &pos in &shared_positions {
                let idx = if fit_axis_kind == 0 {
                    [pos, other]
                } else {
                    [other, pos]
                };
                samples.push((pos, plane[idx.as_slice()]));
            }
        }
        if samples.is_empty() {
            return Err("All pixels along a scan line are masked; cannot fit polynomial.".into());
        }

        let first = samples[0].0;
        let last = samples[samples.len() - 1].0;
        let model = fit_scan_line(&samples, terms, first, last)?;
        for pos in 0..line_len {
            let idx = if fit_axis_kind == 0 {
                [pos, other]
            } else {
                [other, pos]
            };
            let fitted = model.evaluate(pos);
            if is_float32 {
                // CASA writes the f64 polynomial model into a Float image (`tmppolyname`) and
                // subtracts via `ia.imagecalc`, matching f32 quantization before subtraction.
                let orig = plane[idx.as_slice()] as f32;
                plane[idx.as_slice()] = f64::from(orig - fitted as f32);
            } else {
                plane[idx.as_slice()] -= fitted;
            }
        }
    }
    Ok(())
}

enum LineModel {
    Constant(f64),
    Chebyshev {
        coefficients: Vec<f64>,
        lower: usize,
        upper: usize,
    },
    ScaledPowers {
        coefficients: Vec<f64>,
        divisor: f64,
    },
    Single {
        pos: usize,
        terms: usize,
        observed: f64,
    },
}

impl LineModel {
    fn evaluate(&self, pos: usize) -> f64 {
        match self {
            Self::Constant(value) => *value,
            Self::Chebyshev {
                coefficients,
                lower,
                upper,
            } => evaluate_chebyshev(chebyshev_conditioned_x(pos, *lower, *upper), coefficients),
            Self::ScaledPowers {
                coefficients,
                divisor,
            } => evaluate_monomial(pos as f64 / divisor, coefficients),
            Self::Single {
                pos: fit_pos,
                terms,
                observed,
            } => {
                if pos == *fit_pos || *observed == 0.0 {
                    *observed
                } else if pos == 0 {
                    observed / *terms as f64
                } else {
                    let ratio = (pos as f64 / *fit_pos as f64).ln();
                    (observed / *terms as f64) * ((ratio * *terms as f64).exp_m1() / ratio.exp_m1())
                }
            }
        }
    }
}

fn fit_scan_line(
    samples: &[(usize, f64)],
    terms: usize,
    first: usize,
    last: usize,
) -> Result<LineModel, String> {
    if terms == 1 {
        let sum: f64 = samples.iter().map(|&(_, v)| v).sum();
        return Ok(LineModel::Constant(sum / samples.len() as f64));
    }
    if samples.len() == 1 {
        if samples[0].0 == 0 {
            return Ok(LineModel::Constant(samples[0].1));
        }
        return Ok(LineModel::Single {
            pos: samples[0].0,
            terms,
            observed: samples[0].1,
        });
    }
    if samples.len() < terms {
        return fit_underdetermined(terms, samples)
            .ok_or_else(|| "Failed to solve underdetermined polynomial fit.".into());
    }
    let mut qr = ChebyshevQr::new(terms, first, last)
        .ok_or_else(|| "Polynomial order exceeds workspace limits.".to_string())?;
    for &(pos, value) in samples {
        qr.add(pos, value);
    }
    let coefficients = qr
        .solve()
        .ok_or_else(|| "Polynomial fit along scan line was singular.".to_string())?;
    Ok(LineModel::Chebyshev {
        coefficients,
        lower: first,
        upper: last,
    })
}

fn fit_underdetermined(terms: usize, samples: &[(usize, f64)]) -> Option<LineModel> {
    let size = samples.len();
    let divisor = samples.last()?.0 as f64;
    let x: Vec<f64> = samples
        .iter()
        .map(|&(pos, _)| pos as f64 / divisor)
        .collect();
    let values: Vec<f64> = samples.iter().map(|&(_, v)| v).collect();
    let mut powers = vec![1.0; size];
    let mut gram = vec![0.0; size * size];
    for _ in 0..terms {
        let norm_sq: f64 = powers.iter().map(|v| v * v).sum();
        for (row, &power) in gram.chunks_exact_mut(size).zip(&powers) {
            for (elem, &other) in row.iter_mut().zip(&powers) {
                *elem += power * other / norm_sq;
            }
        }
        for (power, &xi) in powers.iter_mut().zip(&x) {
            *power *= xi;
        }
    }
    let dual = solve_symmetric_positive_definite(&gram, &values)?;
    powers.fill(1.0);
    let mut coefficients = Vec::with_capacity(terms);
    for _ in 0..terms {
        let norm_sq: f64 = powers.iter().map(|v| v * v).sum();
        let prod: f64 = powers.iter().zip(&dual).map(|(p, w)| p * w).sum();
        coefficients.push(prod / norm_sq);
        for (power, &xi) in powers.iter_mut().zip(&x) {
            *power *= xi;
        }
    }
    Some(LineModel::ScaledPowers {
        coefficients,
        divisor,
    })
}

pub(super) fn reshape_plane_to_image(
    full_shape: &[usize],
    dir_axes: [usize; 2],
    mut plane: ArrayD<f64>,
) -> Result<ArrayD<f64>, String> {
    for axis in 0..full_shape.len() {
        if axis != dir_axes[0] && axis != dir_axes[1] {
            plane = plane.insert_axis(ndarray::Axis(axis));
        }
    }
    Ok(plane)
}
