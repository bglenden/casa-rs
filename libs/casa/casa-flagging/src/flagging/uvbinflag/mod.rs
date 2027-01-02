// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native CASA `msuvbinflag` UV-grid outlier flagging algorithms.
//!
//! Implements both methods from CASA 6.7.6.14's `UVGridFlag`:
//! - `radial_mean_annular` (`flagViaBin_radial`)
//! - `radial_per_plane` (`flag_radial_per_plane`)

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, Complex64, ScalarValue, Value};
use casa_ms::{
    MeasurementSet, MeasurementSetMutationBatch, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, MsError, VisibilityWriteDestination,
    maximum_visibility_cell_elements,
};
use casa_numerics::solve_weighted_least_squares;
use casa_tables::{Table, TableOptions};
use ndarray::Ix2;

use crate::flagging::FlaggingError;

/// Flagging algorithm for [`msuvbinflag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsUvBinFlagMethod {
    /// Accumulate all channels/pols onto a continuum UV grid, bin into 30
    /// log-spaced radial annuli, compute mean + MAD per annulus, and flag outliers.
    RadialMeanAnnular,
    /// Fit a degree-5 radial polynomial per `(chan, pol)` plane weighted by
    /// `WEIGHT_SPECTRUM`, then flag samples above `fit(r) + nsigma * sigma_maxsens`.
    RadialPerPlane,
}

/// Options matching CASA 6.7.6.14 `msuvbinflag`.
#[derive(Debug, Clone)]
pub struct MsUvBinFlagOptions {
    /// Path to the UV-gridded MeasurementSet produced by `msuvbin`.
    pub binned_vis: PathBuf,
    /// Outlier detection algorithm.
    pub method: MsUvBinFlagMethod,
    /// Threshold in robust sigma units (`nsigma`).
    pub nsigma: f64,
    /// Compute optional diagnostic profile curves for plotting.
    pub doplot: bool,
}

/// Summary and optional plot curves returned by [`msuvbinflag`].
#[derive(Debug, Clone)]
pub struct MsUvBinFlagReport {
    /// Number of newly flagged cells across `(pol, chan, row)`.
    pub flagged_cells: usize,
    /// Total cells before flagging.
    pub prior_flagged_cells: usize,
    /// Annular radii (metres) when `method == RadialMeanAnnular` and `doplot`.
    pub annuli_m: Vec<f64>,
    /// Annular mean amplitudes when `method == RadialMeanAnnular` and `doplot`.
    pub radial_mean: Vec<f64>,
    /// Annular MAD-derived standard deviations when `method == RadialMeanAnnular` and `doplot`.
    pub radial_mad: Vec<f64>,
}

/// Run CASA 6.7.6.14-compatible `msuvbinflag` in place on `options.binned_vis`.
///
/// # Errors
/// Returns an error if `binned_vis` lacks an `MSUVBIN` keyword, `nx != ny` for
/// `RadialPerPlane`, or reading/writing `FLAG`/`DATA`/`WEIGHT_SPECTRUM` fails.
pub fn msuvbinflag(options: &MsUvBinFlagOptions) -> Result<MsUvBinFlagReport, FlaggingError> {
    if !options.nsigma.is_finite() {
        return Err(err(
            &options.binned_vis,
            format!("nsigma must be finite, got {}", options.nsigma),
        ));
    }
    let meta = read_msuvbin_meta(&options.binned_vis)?;
    match options.method {
        MsUvBinFlagMethod::RadialMeanAnnular => run_radial_mean_annular(options, &meta),
        MsUvBinFlagMethod::RadialPerPlane => run_radial_per_plane(options, &meta),
    }
}

struct MsuvbinMeta {
    nx: usize,
    ny: usize,
    npol: usize,
    nchan: usize,
    cell_elements: usize,
}

fn read_msuvbin_meta(path: &Path) -> Result<MsuvbinMeta, FlaggingError> {
    let fail = |msg: String| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: msg,
    };
    let table = Table::open(TableOptions::new(path)).map_err(|e| fail(e.to_string()))?;
    let Some(Value::Record(kw)) = table.keywords().get("MSUVBIN") else {
        return Err(fail("Binned MS does not have MSUVBIN keyword".into()));
    };
    let get_u =
        |k: &str| -> Result<usize, FlaggingError> {
            match kw.get(k) {
                Some(Value::Scalar(ScalarValue::Int32(v))) if *v > 0 => usize::try_from(*v)
                    .map_err(|_| fail(format!("MSUVBIN.{k}={v} overflows usize"))),
                Some(Value::Scalar(ScalarValue::Int64(v))) if *v > 0 => usize::try_from(*v)
                    .map_err(|_| fail(format!("MSUVBIN.{k}={v} overflows usize"))),
                _ => Err(fail(format!("Missing or invalid MSUVBIN.{k}"))),
            }
        };
    let nx = get_u("nx")?;
    let ny = get_u("ny")?;
    let npol = get_u("npol")?;
    let nchan = get_u("nchan")?;
    let _ = nx
        .checked_mul(ny)
        .ok_or_else(|| fail(format!("MSUVBIN grid {nx}x{ny} overflows usize")))?;
    let cell_elements = npol
        .checked_mul(nchan)
        .ok_or_else(|| fail(format!("MSUVBIN cell shape {npol}x{nchan} overflows usize")))?;
    Ok(MsuvbinMeta {
        nx,
        ny,
        npol,
        nchan,
        cell_elements,
    })
}

fn run_radial_mean_annular(
    options: &MsUvBinFlagOptions,
    meta: &MsuvbinMeta,
) -> Result<MsUvBinFlagReport, FlaggingError> {
    let path = &options.binned_vis;
    let mut ms = MeasurementSet::open(path).map_err(|e| err(path, e))?;
    let nrows = ms.row_count();
    let npoints = meta.nx.min(meta.ny);
    let expected_rows = npoints
        .checked_mul(npoints)
        .ok_or_else(|| err(path, format!("Grid {npoints}x{npoints} overflows usize")))?;
    if nrows != expected_rows {
        return Err(err(
            path,
            format!("Expected {npoints}x{npoints} ({expected_rows}) rows, found {nrows}"),
        ));
    }

    let main = ms.main_table();
    // Verify WEIGHT_SPECTRUM exists (matching CASA) without allocating the unused column.
    let _ = main
        .column_accessor("WEIGHT_SPECTRUM")
        .map_err(|e| err(path, e))?;
    let all_rows: Vec<usize> = (0..nrows).collect();
    let uvws = read_array_col(main, "UVW", &all_rows, path)?;
    let uvlen_m = extract_uv_lengths(&uvws, path)?;

    let data_cells = read_array_col(main, "DATA", &all_rows, path)?;
    let mut flag_cells = read_array_col(main, "FLAG", &all_rows, path)?;
    validate_cell_shapes(
        &data_cells,
        &flag_cells,
        None,
        (meta.npol, meta.nchan),
        path,
    )?;

    let mut prior_flagged = 0usize;
    let mut uvgrid_cont = vec![Complex64::ZERO; nrows];
    for r in 0..nrows {
        let (ArrayValue::Complex32(d), ArrayValue::Bool(f)) = (&data_cells[r], &flag_cells[r])
        else {
            unreachable!("validated above");
        };
        let dv = d.view().into_dimensionality::<Ix2>().expect("validated 2D");
        let fv = f.view().into_dimensionality::<Ix2>().expect("validated 2D");
        for p in 0..meta.npol {
            for c in 0..meta.nchan {
                if fv[[p, c]] {
                    prior_flagged += 1;
                } else {
                    let v = dv[[p, c]];
                    if v.re.is_finite() && v.im.is_finite() {
                        uvgrid_cont[r] += Complex64::new(f64::from(v.re), f64::from(v.im));
                    }
                }
            }
        }
    }

    let max_uv = uvlen_m
        .iter()
        .copied()
        .flatten()
        .fold(0.0_f64, f64::max)
        .max(1.0);
    let nbin = 30usize;
    let log_max = max_uv.log10();
    let annuli: Vec<f64> = (0..nbin)
        .map(|i| (10.0_f64.powf(i as f64 / (nbin - 1) as f64 * log_max)).round())
        .collect();

    let mut radial_mean = vec![0.0_f64; nbin];
    let mut radial_mad = vec![0.0_f64; nbin];
    let mut ann_min = 0.0_f64;
    for (idx, &ann) in annuli.iter().enumerate() {
        let mut amps = Vec::new();
        for (r, len_opt) in uvlen_m.iter().enumerate() {
            if let Some(len) = *len_opt
                && len >= ann_min
                && len < ann
            {
                let amp = uvgrid_cont[r].norm();
                if amp.is_finite() && amp != 0.0 {
                    amps.push(amp);
                }
            }
        }
        if !amps.is_empty() {
            radial_mean[idx] = amps.iter().sum::<f64>() / amps.len() as f64;
            radial_mad[idx] = mad(&mut amps);
        }
        ann_min = ann;
    }

    let mut newly_flagged = 0usize;
    for r in 0..nrows {
        let Some(len) = uvlen_m[r] else {
            continue;
        };
        let annidx = if len >= annuli[nbin - 1] {
            nbin - 1
        } else {
            annuli.partition_point(|&a| a < len).min(nbin - 1)
        };
        let threshold = radial_mean[annidx] + options.nsigma * radial_mad[annidx];
        if !threshold.is_finite() {
            continue;
        }
        let (ArrayValue::Complex32(d), ArrayValue::Bool(f)) = (&data_cells[r], &mut flag_cells[r])
        else {
            unreachable!("validated above");
        };
        let dv = d.view().into_dimensionality::<Ix2>().expect("validated 2D");
        let mut fv = f
            .view_mut()
            .into_dimensionality::<Ix2>()
            .expect("validated 2D");
        for p in 0..meta.npol {
            for c in 0..meta.nchan {
                if !fv[[p, c]] {
                    let v = dv[[p, c]];
                    let amp = f64::from(v.re).hypot(f64::from(v.im));
                    if amp.is_finite() && amp > threshold {
                        fv[[p, c]] = true;
                        newly_flagged += 1;
                    }
                }
            }
        }
    }

    if newly_flagged > 0 {
        write_flag_column(&mut ms, &all_rows, flag_cells, meta.cell_elements, path)?;
    }

    Ok(MsUvBinFlagReport {
        flagged_cells: newly_flagged,
        prior_flagged_cells: prior_flagged,
        annuli_m: if options.doplot { annuli } else { Vec::new() },
        radial_mean: if options.doplot {
            radial_mean
        } else {
            Vec::new()
        },
        radial_mad: if options.doplot {
            radial_mad
        } else {
            Vec::new()
        },
    })
}

fn run_radial_per_plane(
    options: &MsUvBinFlagOptions,
    meta: &MsuvbinMeta,
) -> Result<MsUvBinFlagReport, FlaggingError> {
    let path = &options.binned_vis;
    if meta.nx != meta.ny {
        return Err(err(
            path,
            "msuvbinflag radial_per_plane does not support non-square grids",
        ));
    }
    let nx = meta.nx;
    let expected_rows = nx
        .checked_mul(nx)
        .ok_or_else(|| err(path, format!("Grid {nx}x{nx} overflows usize")))?;
    let cx = nx / 2;
    let cy = nx / 2;
    let mut ms = MeasurementSet::open(path).map_err(|e| err(path, e))?;
    let nrows = ms.row_count();
    if nrows != expected_rows {
        return Err(err(
            path,
            format!("Expected {nx}x{nx} ({expected_rows}) rows, found {nrows}"),
        ));
    }
    let all_rows: Vec<usize> = (0..nrows).collect();
    let main = ms.main_table();
    let mut data_cells = read_array_col(main, "DATA", &all_rows, path)?;
    let mut flag_cells = read_array_col(main, "FLAG", &all_rows, path)?;
    let mut wgt_cells = read_array_col(main, "WEIGHT_SPECTRUM", &all_rows, path)?;
    validate_cell_shapes(
        &data_cells,
        &flag_cells,
        Some(&wgt_cells),
        (meta.npol, meta.nchan),
        path,
    )?;

    let prior_flagged = count_flagged_cells(&flag_cells, meta.npol, meta.nchan);
    let mut newly_flagged = 0usize;
    let max_r = (((cx.saturating_sub(1) as f64).powi(2) + (cy.saturating_sub(1) as f64).powi(2))
        .sqrt()) as usize;
    let npoints = max_r + 1;

    for c in 0..meta.nchan {
        for p in 0..meta.npol {
            newly_flagged += flag_single_plane(
                nx,
                cx,
                cy,
                npoints,
                p,
                c,
                options.nsigma,
                &mut data_cells,
                &mut flag_cells,
                &mut wgt_cells,
            );
        }
    }

    if newly_flagged > 0 {
        write_per_plane_columns(
            &mut ms,
            &all_rows,
            data_cells,
            flag_cells,
            wgt_cells,
            meta.cell_elements,
            path,
        )?;
    }

    Ok(MsUvBinFlagReport {
        flagged_cells: newly_flagged,
        prior_flagged_cells: prior_flagged,
        annuli_m: Vec::new(),
        radial_mean: Vec::new(),
        radial_mad: Vec::new(),
    })
}

#[allow(clippy::too_many_arguments)]
fn flag_single_plane(
    nx: usize,
    cx: usize,
    cy: usize,
    npoints: usize,
    p: usize,
    c: usize,
    nsigma: f64,
    data_cells: &mut [ArrayValue],
    flag_cells: &mut [ArrayValue],
    wgt_cells: &mut [ArrayValue],
) -> usize {
    let mut radamp = vec![0.0_f64; npoints];
    let mut radamp2 = vec![0.0_f64; npoints];
    let mut radwght = vec![0.0_f64; npoints];

    for j in 1..nx {
        let dy = j as isize - cy as isize;
        for k in 1..nx {
            let dx = k as isize - cx as isize;
            let r = ((dx * dx + dy * dy) as f64).sqrt() as usize;
            if r >= npoints {
                continue;
            }
            let row = j * nx + k;
            let (ArrayValue::Complex32(d), ArrayValue::Float32(w)) =
                (&data_cells[row], &wgt_cells[row])
            else {
                unreachable!("validated above");
            };
            let wv = w.view().into_dimensionality::<Ix2>().expect("validated 2D");
            let wval = f64::from(wv[[p, c]]);
            if wval.is_finite() && wval > 0.0 {
                let dv = d.view().into_dimensionality::<Ix2>().expect("validated 2D");
                let v = dv[[p, c]];
                let absval = f64::from(v.re).hypot(f64::from(v.im));
                if absval.is_finite() {
                    radamp[r] += absval * wval;
                    radamp2[r] += absval * absval * wval;
                    radwght[r] += wval;
                }
            }
        }
    }

    let Some(maxsenspos) = argmax_positive(&radwght) else {
        return 0;
    };

    let mut sig = vec![0.0_f64; npoints];
    for r in 0..npoints {
        if radwght[r] != 0.0 {
            radamp[r] /= radwght[r];
            radamp2[r] /= radwght[r];
        }
        sig[r] = (radamp2[r] - radamp[r] * radamp[r]).abs().sqrt();
    }
    let sigtouse = sig[maxsenspos];
    if !sigtouse.is_finite() {
        return 0;
    }

    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for r in 0..npoints {
        if sig[r] != 0.0 && radamp[r] != 0.0 && radamp[r].is_finite() {
            xs.push(r as f64);
            ys.push(radamp[r]);
        }
    }
    let Some(fit) = fit_degree_5(&xs, &ys) else {
        return 0;
    };

    let mut flagged = 0usize;
    for j in 0..nx {
        let dy = j as isize - cy as isize;
        for k in 0..nx {
            let dx = k as isize - cx as isize;
            let r = ((dx * dx + dy * dy) as f64).sqrt() as usize;
            if r >= npoints {
                continue;
            }
            let row = j * nx + k;
            let (ArrayValue::Complex32(d), ArrayValue::Bool(f), ArrayValue::Float32(w)) = (
                &mut data_cells[row],
                &mut flag_cells[row],
                &mut wgt_cells[row],
            ) else {
                unreachable!("validated above");
            };
            let mut fv = f
                .view_mut()
                .into_dimensionality::<Ix2>()
                .expect("validated 2D");
            if !fv[[p, c]] {
                let mut dv = d
                    .view_mut()
                    .into_dimensionality::<Ix2>()
                    .expect("validated 2D");
                let v = dv[[p, c]];
                let amp = f64::from(v.re).hypot(f64::from(v.im));
                let threshold = fit.eval(r as f64) + nsigma * sigtouse;
                if amp.is_finite() && threshold.is_finite() && amp > threshold {
                    fv[[p, c]] = true;
                    dv[[p, c]] = Complex32::ZERO;
                    let mut wv = w
                        .view_mut()
                        .into_dimensionality::<Ix2>()
                        .expect("validated 2D");
                    wv[[p, c]] = 0.0;
                    flagged += 1;
                }
            }
        }
    }
    flagged
}

/// First index of the maximum strictly-positive finite value (matches `np.argmax`).
fn argmax_positive(values: &[f64]) -> Option<usize> {
    let mut best: Option<(usize, f64)> = None;
    for (i, &v) in values.iter().enumerate() {
        if v.is_finite() && v > 0.0 && best.is_none_or(|(_, bv)| v > bv) {
            best = Some((i, v));
        }
    }
    best.map(|(i, _)| i)
}

fn extract_uv_lengths(uvws: &[ArrayValue], path: &Path) -> Result<Vec<Option<f64>>, FlaggingError> {
    let mut out = Vec::with_capacity(uvws.len());
    for (r, cell) in uvws.iter().enumerate() {
        let ArrayValue::Float64(arr) = cell else {
            return Err(err(path, format!("UVW at row {r} is not Float64")));
        };
        let mut iter = arr.iter();
        let (Some(&u), Some(&v)) = (iter.next(), iter.next()) else {
            return Err(err(
                path,
                format!("UVW at row {r} has fewer than 2 components"),
            ));
        };
        if u.is_finite() && v.is_finite() {
            let len = u.hypot(v);
            out.push(len.is_finite().then_some(len));
        } else {
            out.push(None);
        }
    }
    Ok(out)
}

fn validate_cell_shapes(
    data_cells: &[ArrayValue],
    flag_cells: &[ArrayValue],
    wgt_cells: Option<&[ArrayValue]>,
    expected: (usize, usize),
    path: &Path,
) -> Result<(), FlaggingError> {
    let check_2d = |shape: &[usize], col: &str, row: usize| -> Result<(), FlaggingError> {
        if shape != [expected.0, expected.1] {
            return Err(err(
                path,
                format!(
                    "{col} at row {row} has shape {shape:?}, expected [{}, {}]",
                    expected.0, expected.1
                ),
            ));
        }
        Ok(())
    };
    for (r, (d, f)) in data_cells.iter().zip(flag_cells.iter()).enumerate() {
        match d {
            ArrayValue::Complex32(arr) => check_2d(arr.shape(), "DATA", r)?,
            _ => return Err(err(path, format!("DATA at row {r} is not Complex32"))),
        }
        match f {
            ArrayValue::Bool(arr) => check_2d(arr.shape(), "FLAG", r)?,
            _ => return Err(err(path, format!("FLAG at row {r} is not Bool"))),
        }
    }
    if let Some(wgts) = wgt_cells {
        for (r, w) in wgts.iter().enumerate() {
            match w {
                ArrayValue::Float32(arr) => check_2d(arr.shape(), "WEIGHT_SPECTRUM", r)?,
                _ => {
                    return Err(err(
                        path,
                        format!("WEIGHT_SPECTRUM at row {r} is not Float32"),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn count_flagged_cells(flag_cells: &[ArrayValue], npol: usize, nchan: usize) -> usize {
    let mut count = 0usize;
    for cell in flag_cells {
        if let ArrayValue::Bool(f) = cell {
            let fv = f.view().into_dimensionality::<Ix2>().expect("validated 2D");
            for p in 0..npol {
                for c in 0..nchan {
                    if fv[[p, c]] {
                        count += 1;
                    }
                }
            }
        }
    }
    count
}

struct ScaledPoly5 {
    coeffs: [f64; 6],
    scale: f64,
}

impl ScaledPoly5 {
    fn eval(&self, x: f64) -> f64 {
        let u = x / self.scale;
        let c = &self.coeffs;
        c[0] + u * (c[1] + u * (c[2] + u * (c[3] + u * (c[4] + u * c[5]))))
    }
}

fn fit_degree_5(xs: &[f64], ys: &[f64]) -> Option<ScaledPoly5> {
    if xs.len() < 6 || xs.len() != ys.len() {
        return None;
    }
    // Scale radius into [0, 1] so the degree-5 Vandermonde normal matrix stays well-conditioned
    // even on large UV grids (e.g. nx = 2048, where unscaled x^10 reaches ~10^31).
    let scale = xs
        .iter()
        .copied()
        .map(f64::abs)
        .filter(|v| v.is_finite())
        .fold(0.0_f64, f64::max)
        .max(1.0);
    let rows: Vec<(Vec<f64>, f64, f64)> = xs
        .iter()
        .zip(ys.iter())
        .map(|(&x, &y)| {
            let u = x / scale;
            let mut basis = Vec::with_capacity(6);
            let mut p = 1.0_f64;
            for _ in 0..6 {
                basis.push(p);
                p *= u;
            }
            (basis, y, 1.0_f64)
        })
        .collect();
    let sol = solve_weighted_least_squares(&rows, 6)?;
    let coeffs = [sol[0], sol[1], sol[2], sol[3], sol[4], sol[5]];
    if !coeffs.iter().all(|c| c.is_finite()) {
        return None;
    }
    Some(ScaledPoly5 { coeffs, scale })
}

fn mad(values: &mut [f64]) -> f64 {
    let med = median_in_place(values);
    let mut dev: Vec<f64> = values.iter().map(|v| (*v - med).abs()).collect();
    1.4826 * median_in_place(&mut dev)
}

fn median_in_place(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        0.5 * (values[mid - 1] + values[mid])
    }
}

fn write_flag_column(
    ms: &mut MeasurementSet,
    rows: &[usize],
    flag_cells: Vec<ArrayValue>,
    min_elements: usize,
    path: &Path,
) -> Result<(), FlaggingError> {
    let elements = maximum_visibility_cell_elements(ms)
        .unwrap_or(0)
        .max(min_elements)
        .max(1);
    let dest =
        VisibilityWriteDestination::new(ms.main_table(), "FLAG").map_err(|e| err(path, e))?;
    let plans = dest.plans(elements, false);
    let resources =
        MeasurementSetWriteResources::from_system_memory(1).map_err(|e| err(path, e))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(rows.to_vec(), plans, resources)
        .map_err(|e| err(path, e))?;
    let mut offset = 0usize;
    let mut flag_opt: Vec<Option<ArrayValue>> = flag_cells.into_iter().map(Some).collect();
    MeasurementSetWriteSession::mutate_selected_rows(
        ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                let batch_rows = session.next_mutation_rows().map_err(as_ms)?.to_vec();
                if batch_rows.is_empty() {
                    break;
                }
                let batch_cells: Vec<ArrayValue> = (offset..offset + batch_rows.len())
                    .map(|i| flag_opt[i].take().expect("row once"))
                    .collect();
                offset += batch_rows.len();
                let columns = dest.batch(ms.main_table(), &batch_rows, batch_cells, None)?;
                session
                    .write_mutation_batch(
                        ms,
                        MeasurementSetMutationBatch {
                            row_indices: batch_rows,
                            columns,
                        },
                    )
                    .map_err(as_ms)?;
            }
            Ok(())
        },
    )
    .map(|_| ())
    .map_err(|e| err(path, e))
}

fn write_per_plane_columns(
    ms: &mut MeasurementSet,
    rows: &[usize],
    data_cells: Vec<ArrayValue>,
    flag_cells: Vec<ArrayValue>,
    wgt_cells: Vec<ArrayValue>,
    min_elements: usize,
    path: &Path,
) -> Result<(), FlaggingError> {
    let elements = maximum_visibility_cell_elements(ms)
        .unwrap_or(0)
        .max(min_elements)
        .max(1);
    let data_dest =
        VisibilityWriteDestination::new(ms.main_table(), "DATA").map_err(|e| err(path, e))?;
    let flag_dest =
        VisibilityWriteDestination::new(ms.main_table(), "FLAG").map_err(|e| err(path, e))?;
    let w_dest = VisibilityWriteDestination::new(ms.main_table(), "WEIGHT_SPECTRUM")
        .map_err(|e| err(path, e))?;
    let mut plans = data_dest.plans(elements, false);
    plans.extend(flag_dest.plans(elements, false));
    plans.extend(w_dest.plans(elements, false));
    let resources =
        MeasurementSetWriteResources::from_system_memory(1).map_err(|e| err(path, e))?;
    let plan = MeasurementSetWritePlan::selected_row_mutation(rows.to_vec(), plans, resources)
        .map_err(|e| err(path, e))?;

    let mut d_opt: Vec<Option<ArrayValue>> = data_cells.into_iter().map(Some).collect();
    let mut f_opt: Vec<Option<ArrayValue>> = flag_cells.into_iter().map(Some).collect();
    let mut w_opt: Vec<Option<ArrayValue>> = wgt_cells.into_iter().map(Some).collect();
    let mut offset = 0usize;
    MeasurementSetWriteSession::mutate_selected_rows(
        ms,
        plan,
        None,
        |reason| MsError::InvalidInput(reason.to_string()),
        |session, ms| {
            loop {
                let batch_rows = session.next_mutation_rows().map_err(as_ms)?.to_vec();
                if batch_rows.is_empty() {
                    break;
                }
                let end = offset + batch_rows.len();
                let d_batch: Vec<ArrayValue> =
                    (offset..end).map(|i| d_opt[i].take().unwrap()).collect();
                let f_batch: Vec<ArrayValue> =
                    (offset..end).map(|i| f_opt[i].take().unwrap()).collect();
                let w_batch: Vec<ArrayValue> =
                    (offset..end).map(|i| w_opt[i].take().unwrap()).collect();
                offset = end;
                let table = ms.main_table();
                let mut columns = data_dest.batch(table, &batch_rows, d_batch, None)?;
                columns.extend(flag_dest.batch(table, &batch_rows, f_batch, None)?);
                columns.extend(w_dest.batch(table, &batch_rows, w_batch, None)?);
                session
                    .write_mutation_batch(
                        ms,
                        MeasurementSetMutationBatch {
                            row_indices: batch_rows,
                            columns,
                        },
                    )
                    .map_err(as_ms)?;
            }
            Ok(())
        },
    )
    .map(|_| ())
    .map_err(|e| err(path, e))
}

fn read_array_col(
    table: &Table,
    name: &str,
    rows: &[usize],
    path: &Path,
) -> Result<Vec<ArrayValue>, FlaggingError> {
    table
        .column_accessor(name)
        .and_then(|c| c.array_cells_owned_uncached(rows))
        .map_err(|e| err(path, e))?
        .into_iter()
        .enumerate()
        .map(|(i, v)| v.ok_or_else(|| err(path, format!("missing {name} at row {}", rows[i]))))
        .collect()
}

fn err(path: &Path, reason: impl std::fmt::Display) -> FlaggingError {
    FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: reason.to_string(),
    }
}

fn as_ms(reason: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(reason.to_string())
}

#[cfg(test)]
mod tests {
    use ndarray::{ArrayD, IxDyn};

    use super::*;

    #[test]
    fn msuvbinflag_rejects_non_finite_nsigma() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let err = msuvbinflag(&MsUvBinFlagOptions {
                binned_vis: PathBuf::from("/nonexistent.ms"),
                method: MsUvBinFlagMethod::RadialMeanAnnular,
                nsigma: bad,
                doplot: false,
            })
            .unwrap_err();
            assert!(matches!(err, FlaggingError::MutateFlags { .. }), "{err:?}");
        }
    }

    #[test]
    fn argmax_positive_picks_first_tied_index_matching_numpy() {
        assert_eq!(argmax_positive(&[0.0, 5.0, 5.0, 3.0]), Some(1));
        assert_eq!(argmax_positive(&[0.0, -1.0, f64::NAN]), None);
    }

    #[test]
    fn scaled_fit_degree_5_stays_accurate_on_large_uv_radii() {
        let xs: Vec<f64> = (1..=1024).map(|r| r as f64).collect();
        let ys: Vec<f64> = xs
            .iter()
            .map(|&x| {
                let u = x / 1024.0;
                2.5 - 1.2 * u + 0.8 * u.powi(2) - 0.3 * u.powi(3) + 0.1 * u.powi(4)
                    - 0.05 * u.powi(5)
            })
            .collect();
        let fit = fit_degree_5(&xs, &ys).expect("well-conditioned fit on large radii");
        for (&x, &y) in xs.iter().zip(ys.iter()) {
            assert!(
                (fit.eval(x) - y).abs() < 1e-6,
                "x={x}: got {}, expected {y}",
                fit.eval(x)
            );
        }
    }

    #[test]
    fn extract_uv_lengths_handles_non_finite_and_valid_entries() {
        let uvws = vec![
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[3]), vec![3.0, 4.0, 0.0]).unwrap()),
            ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[3]), vec![f64::NAN, 1.0, 0.0]).unwrap(),
            ),
            ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[3]), vec![f64::INFINITY, 0.0, 0.0]).unwrap(),
            ),
        ];
        let lens = extract_uv_lengths(&uvws, Path::new("test.ms")).unwrap();
        assert_eq!(lens, vec![Some(5.0), None, None]);
    }
}
