// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed-strip and parallel execution helpers for single-dish baseline fitting.

use std::sync::Arc;

use casa_core::Complex32;
use casa_mstransform::{PackedBaselineData, PackedBaselineStrip, SpectrumRow};
use casa_numerics::baseline::MadLineFinder;
use rayon::prelude::*;

use super::linear_fit::FitScratch;
use super::polynomial::{PolynomialFit, PreparedPolynomial};
use super::sinusoid::PreparedSinusoid;
use super::spline::PreparedSpline;
use super::table::{AppliedBaseline, BaselineRow, BaselineTable};
use super::variable::StoredLineFinder;
use super::{
    BaselineFamily, BaselineWorker, FitOperation, FitRequest, FitSettings, Noise, Operation,
    SingleDishBaselineBasis, WindowMasks, row_ids,
};

/// Minimum number of rows before fanning fixed baseline fits across Rayon workers.
const PARALLEL_MIN_ROWS: usize = 4;
/// Minimum total spectral samples in the remaining strip before spawning parallel work.
const PARALLEL_MIN_ELEMENTS: usize = 16_384;
/// Target spectral samples per parallel row chunk for cache-friendly load balancing.
const PARALLEL_CHUNK_TARGET_ELEMENTS: usize = 65_536;

/// Per-worker reusable scratch buffers and factored-design caches.
#[derive(Default)]
pub(super) struct FitCaches {
    pub(super) polynomial: Option<Arc<PreparedPolynomial>>,
    pub(super) spline: Option<Arc<PreparedSpline>>,
    pub(super) sinusoid: Option<Arc<PreparedSinusoid>>,
    pub(super) scratch: FitScratch,
    pub(super) values: Vec<f32>,
    pub(super) mask: Vec<bool>,
}

impl FitCaches {
    fn seeded_from(source: &Self) -> Self {
        Self {
            polynomial: source.polynomial.clone(),
            spline: source.spline.clone(),
            sinusoid: source.sinusoid.clone(),
            scratch: FitScratch::default(),
            values: Vec::new(),
            mask: Vec::new(),
        }
    }
}

enum PackedRowData<'a> {
    Float(&'a mut [f32]),
    Complex(&'a mut [Complex32]),
}

impl PackedRowData<'_> {
    fn read_receptor(
        &self,
        receptor: usize,
        correlations: usize,
        channels: usize,
        dst: &mut Vec<f32>,
    ) {
        dst.resize(channels, 0.0);
        match self {
            Self::Float(row) => match correlations {
                1 => dst.copy_from_slice(&row[..channels]),
                2 => {
                    for (out, pair) in dst.iter_mut().zip(row.as_chunks::<2>().0) {
                        *out = pair[receptor];
                    }
                }
                _ => {
                    for (out, cell) in dst.iter_mut().zip(row.chunks_exact(correlations)) {
                        *out = cell[receptor];
                    }
                }
            },
            Self::Complex(row) => match correlations {
                1 => {
                    for (out, val) in dst.iter_mut().zip(&row[..channels]) {
                        *out = val.re;
                    }
                }
                2 => {
                    for (out, pair) in dst.iter_mut().zip(row.as_chunks::<2>().0) {
                        *out = pair[receptor].re;
                    }
                }
                _ => {
                    for (out, cell) in dst.iter_mut().zip(row.chunks_exact(correlations)) {
                        *out = cell[receptor].re;
                    }
                }
            },
        }
    }

    fn write_receptor(&mut self, receptor: usize, correlations: usize, values: &[f32]) {
        match self {
            Self::Float(row) => match correlations {
                1 => row[..values.len()].copy_from_slice(values),
                2 => {
                    for (pair, &val) in row.as_chunks_mut::<2>().0.iter_mut().zip(values) {
                        pair[receptor] = val;
                    }
                }
                _ => {
                    for (cell, &val) in row.chunks_exact_mut(correlations).zip(values) {
                        cell[receptor] = val;
                    }
                }
            },
            Self::Complex(row) => match correlations {
                1 => {
                    for (slot, &val) in row[..values.len()].iter_mut().zip(values) {
                        *slot = Complex32::new(val, 0.0);
                    }
                }
                2 => {
                    for (pair, &val) in row.as_chunks_mut::<2>().0.iter_mut().zip(values) {
                        pair[receptor] = Complex32::new(val, 0.0);
                    }
                }
                _ => {
                    for (cell, &val) in row.chunks_exact_mut(correlations).zip(values) {
                        cell[receptor] = Complex32::new(val, 0.0);
                    }
                }
            },
        }
    }
}

fn fill_packed_mask(
    flags: &[bool],
    receptor: usize,
    correlations: usize,
    channels: usize,
    fit_mask: Option<&[bool]>,
    mask_out: &mut Vec<bool>,
) -> bool {
    mask_out.resize(channels, false);
    let mut has_unflagged = false;
    match (correlations, fit_mask) {
        (1, None) => {
            for (out, &flag) in mask_out.iter_mut().zip(&flags[..channels]) {
                let unflagged = !flag;
                has_unflagged |= unflagged;
                *out = unflagged;
            }
        }
        (1, Some(fm)) => {
            let shared = channels.min(fm.len());
            for ((out, &flag), &fm_val) in mask_out[..shared]
                .iter_mut()
                .zip(&flags[..shared])
                .zip(&fm[..shared])
            {
                let unflagged = !flag;
                has_unflagged |= unflagged;
                *out = unflagged && fm_val;
            }
            for (out, &flag) in mask_out[shared..channels]
                .iter_mut()
                .zip(&flags[shared..channels])
            {
                has_unflagged |= !flag;
                *out = false;
            }
        }
        (2, None) => {
            for (out, pair) in mask_out.iter_mut().zip(flags.as_chunks::<2>().0) {
                let unflagged = !pair[receptor];
                has_unflagged |= unflagged;
                *out = unflagged;
            }
        }
        (2, Some(fm)) => {
            let shared = channels.min(fm.len());
            let flag_pairs = flags.as_chunks::<2>().0;
            for ((out, pair), &fm_val) in mask_out[..shared]
                .iter_mut()
                .zip(&flag_pairs[..shared])
                .zip(&fm[..shared])
            {
                let unflagged = !pair[receptor];
                has_unflagged |= unflagged;
                *out = unflagged && fm_val;
            }
            for (out, pair) in mask_out[shared..channels]
                .iter_mut()
                .zip(&flag_pairs[shared..channels])
            {
                has_unflagged |= !pair[receptor];
                *out = false;
            }
        }
        (_, None) => {
            for (out, cell) in mask_out.iter_mut().zip(flags.chunks_exact(correlations)) {
                let unflagged = !cell[receptor];
                has_unflagged |= unflagged;
                *out = unflagged;
            }
        }
        (_, Some(fm)) => {
            let shared = channels.min(fm.len());
            for (ch, (out, cell)) in mask_out
                .iter_mut()
                .zip(flags.chunks_exact(correlations))
                .enumerate()
            {
                let unflagged = !cell[receptor];
                has_unflagged |= unflagged;
                *out = ch < shared && unflagged && fm[ch];
            }
        }
    }
    has_unflagged
}

fn fill_receptor_flags_true(
    flags: &mut [bool],
    receptor: usize,
    correlations: usize,
    channels: usize,
) {
    if correlations == 1 {
        flags[..channels].fill(true);
    } else {
        for ch in 0..channels {
            flags[ch * correlations + receptor] = true;
        }
    }
}

pub(super) fn process_packed_strip(
    worker: &mut BaselineWorker<'_>,
    strip: PackedBaselineStrip<'_>,
) -> Result<bool, String> {
    let n = strip.rows.len();
    let corr = strip.correlations;
    let channels = strip.channels;
    let row_elems = corr
        .checked_mul(channels)
        .ok_or("Baseline strip dimensions overflow.")?;
    let total_elems = n
        .checked_mul(row_elems)
        .ok_or("Baseline strip dimensions overflow.")?;
    let data_len = match &strip.data {
        PackedBaselineData::Float32(buf) => buf.len(),
        PackedBaselineData::Complex32(buf) => buf.len(),
    };
    if data_len != total_elems || strip.flags.len() != total_elems {
        return Err("Single-dish data and FLAG shapes disagree.".into());
    }
    if let Some(weights) = strip.scalar_weights.as_deref()
        && weights.len() != n * corr
    {
        return Err("Baseline weight and correlation axes disagree.".into());
    }
    if n == 0 {
        return Ok(true);
    }
    let masks = &worker.masks;
    let noise = worker.noise;
    match &mut worker.operation {
        Operation::Fit(fitting) => {
            process_packed_fit(fitting, masks, noise, strip, row_elems)?;
        }
        Operation::Apply(table) => {
            process_packed_apply(
                table,
                masks,
                noise,
                &mut worker.apply_values,
                &mut worker.apply_mask,
                strip,
                row_elems,
            )?;
        }
    }
    Ok(true)
}

fn process_packed_fit(
    fitting: &mut FitOperation<'_>,
    masks: &WindowMasks,
    noise: Option<Noise>,
    mut strip: PackedBaselineStrip<'_>,
    row_elems: usize,
) -> Result<(), String> {
    let n = strip.rows.len();
    let corr = strip.correlations;
    let channels = strip.channels;
    let is_fixed = matches!(fitting.request, FitRequest::Fixed { .. });
    if !is_fixed {
        return process_packed_fit_sequential(fitting, masks, noise, strip, row_elems, 0);
    }

    // Warm up row 0 sequentially so basis tables and the common mask's factored
    // design are populated once and shared read-only across Rayon threads.
    process_packed_fit_row_mut(fitting, masks, noise, &mut strip, row_elems, 0)?;
    if n == 1 {
        return Ok(());
    }

    let remaining = n - 1;
    let remaining_elems = remaining.saturating_mul(row_elems);
    if remaining < PARALLEL_MIN_ROWS || remaining_elems < PARALLEL_MIN_ELEMENTS {
        return process_packed_fit_sequential(fitting, masks, noise, strip, row_elems, 1);
    }

    let FitRequest::Fixed {
        settings,
        line_finder,
    } = &fitting.request
    else {
        unreachable!("checked fixed request");
    };
    let poly_basis = match &settings.basis {
        SingleDishBaselineBasis::Polynomial { order, chebyshev } => {
            fitting.bases.get(&(channels, *chebyshev, *order))
        }
        _ => None,
    };
    if matches!(settings.basis, SingleDishBaselineBasis::Polynomial { .. }) && poly_basis.is_none()
    {
        // Row 0 did not create a basis (for example, 0 correlations); stay sequential.
        return process_packed_fit_sequential(fitting, masks, noise, strip, row_elems, 1);
    }

    let need_models = fitting.record_models || fitting.diagnostics.enabled();
    let seed_caches = &fitting.caches;
    let shared = FixedParallelContext {
        settings,
        line_finder: *line_finder,
        poly_basis,
        masks,
        noise,
        need_models,
        corr,
        channels,
        row_elems,
    };

    let rows_tail = &strip.rows[1..];
    let flags_tail = &mut strip.flags[row_elems..];
    let weights_tail = strip.scalar_weights.as_deref_mut().map(|w| &mut w[corr..]);
    let mut outcomes: Vec<Result<Option<BaselineRow>, String>> =
        (0..remaining).map(|_| Ok(None)).collect();
    let chunk_rows = (PARALLEL_CHUNK_TARGET_ELEMENTS / row_elems.max(1)).clamp(1, 64);

    match strip.data {
        PackedBaselineData::Float32(buf) => {
            let data_tail = &mut buf[row_elems..];
            run_parallel_chunks(
                &shared,
                |row| PackedRowData::Float(row),
                seed_caches,
                chunk_rows,
                rows_tail,
                data_tail,
                flags_tail,
                weights_tail,
                &mut outcomes,
            );
        }
        PackedBaselineData::Complex32(buf) => {
            let data_tail = &mut buf[row_elems..];
            run_parallel_chunks(
                &shared,
                |row| PackedRowData::Complex(row),
                seed_caches,
                chunk_rows,
                rows_tail,
                data_tail,
                flags_tail,
                weights_tail,
                &mut outcomes,
            );
        }
    }

    for outcome in outcomes {
        if let Some(row) = outcome? {
            fitting.report(row)?;
        }
    }
    Ok(())
}

struct FixedParallelContext<'a> {
    settings: &'a FitSettings,
    line_finder: Option<MadLineFinder>,
    poly_basis: Option<&'a PolynomialFit>,
    masks: &'a WindowMasks,
    noise: Option<Noise>,
    need_models: bool,
    corr: usize,
    channels: usize,
    row_elems: usize,
}

#[allow(clippy::too_many_arguments)]
fn run_parallel_chunks<T: Send>(
    shared: &FixedParallelContext<'_>,
    wrap: impl Fn(&mut [T]) -> PackedRowData<'_> + Sync,
    seed_caches: &FitCaches,
    chunk_rows: usize,
    rows: &[SpectrumRow],
    data: &mut [T],
    flags: &mut [bool],
    weights: Option<&mut [f32]>,
    outcomes: &mut [Result<Option<BaselineRow>, String>],
) {
    let row_elems = shared.row_elems;
    let corr = shared.corr;
    let chunk_elems = chunk_rows * row_elems;
    let weights = match weights {
        Some(slice) => rayon::iter::Either::Left(slice.par_chunks_mut(chunk_rows * corr).map(Some)),
        None => rayon::iter::Either::Right(
            (0..rows.len().div_ceil(chunk_rows))
                .into_par_iter()
                .map(|_| None),
        ),
    };
    (
        rows.par_chunks(chunk_rows),
        data.par_chunks_mut(chunk_elems),
        flags.par_chunks_mut(chunk_elems),
        weights,
        outcomes.par_chunks_mut(chunk_rows),
    )
        .into_par_iter()
        .for_each_init(
            || FitCaches::seeded_from(seed_caches),
            |caches, (rows, data, flags, mut weights, outcomes)| {
                for (i, row) in rows.iter().enumerate() {
                    let range = i * row_elems..(i + 1) * row_elems;
                    let weight = weights
                        .as_deref_mut()
                        .map(|w| &mut w[i * corr..(i + 1) * corr]);
                    outcomes[i] = process_fixed_row_parallel(
                        shared,
                        caches,
                        row,
                        wrap(&mut data[range.clone()]),
                        &mut flags[range],
                        weight,
                    );
                }
            },
        );
}

fn process_fixed_row_parallel(
    shared: &FixedParallelContext<'_>,
    caches: &mut FitCaches,
    row: &SpectrumRow,
    mut data: PackedRowData<'_>,
    flags: &mut [bool],
    mut weights: Option<&mut [f32]>,
) -> Result<Option<BaselineRow>, String> {
    let ids = row_ids(row)?;
    let (fit_mask, fallback) = shared.masks.for_window(row.window);
    if fallback && fit_mask.is_some_and(|mask| mask.len() != shared.channels) {
        return Err(shared.settings.basis.family().invalid_fit_argument().into());
    }
    let mut models = if shared.need_models {
        Vec::with_capacity(shared.corr)
    } else {
        Vec::new()
    };
    for receptor in 0..shared.corr {
        data.read_receptor(receptor, shared.corr, shared.channels, &mut caches.values);
        let has_unflagged = fill_packed_mask(
            flags,
            receptor,
            shared.corr,
            shared.channels,
            fit_mask,
            &mut caches.mask,
        );
        if let Some(finder) = shared.line_finder
            && has_unflagged
        {
            finder.exclude_lines(&caches.values, &mut caches.mask)?;
        }
        let outcome = caches.fit(
            shared.settings,
            shared.poly_basis,
            StoredLineFinder::default(),
            has_unflagged,
            shared.need_models,
        )?;
        if !caches.finish_fit(
            outcome,
            receptor,
            false,
            shared.need_models.then_some(&mut models),
            shared.noise.zip(weights.as_deref_mut()),
        )? {
            fill_receptor_flags_true(flags, receptor, shared.corr, shared.channels);
        }
        data.write_receptor(receptor, shared.corr, &caches.values);
    }
    if shared.need_models && models.iter().any(Option::is_some) {
        Ok(Some(BaselineRow {
            channels: shared.channels,
            models,
            ..ids
        }))
    } else {
        Ok(None)
    }
}

fn process_packed_fit_sequential(
    fitting: &mut FitOperation<'_>,
    masks: &WindowMasks,
    noise: Option<Noise>,
    mut strip: PackedBaselineStrip<'_>,
    row_elems: usize,
    start_row: usize,
) -> Result<(), String> {
    for row_idx in start_row..strip.rows.len() {
        process_packed_fit_row_mut(fitting, masks, noise, &mut strip, row_elems, row_idx)?;
    }
    Ok(())
}

fn process_packed_fit_row_mut(
    fitting: &mut FitOperation<'_>,
    masks: &WindowMasks,
    noise: Option<Noise>,
    strip: &mut PackedBaselineStrip<'_>,
    row_elems: usize,
    row_idx: usize,
) -> Result<(), String> {
    let row = &strip.rows[row_idx];
    let corr = strip.correlations;
    let channels = strip.channels;
    let ids = row_ids(row)?;
    let (fit_mask, fallback) = masks.for_window(row.window);
    if fallback && fit_mask.is_some_and(|mask| mask.len() != channels) {
        let error = fitting.request.fixed_family().map_or(
            "The input mask does not match the spectrum channel count.",
            BaselineFamily::invalid_fit_argument,
        );
        return Err(error.into());
    }
    let need_models = fitting.record_models || fitting.diagnostics.enabled();
    let mut models = if need_models {
        Vec::with_capacity(corr)
    } else {
        Vec::new()
    };
    let start = row_idx * row_elems;
    let end = start + row_elems;
    let flags = &mut strip.flags[start..end];
    let mut weights = strip
        .scalar_weights
        .as_deref_mut()
        .map(|w| &mut w[row_idx * corr..(row_idx + 1) * corr]);
    let mut data = match &mut strip.data {
        PackedBaselineData::Float32(buf) => PackedRowData::Float(&mut buf[start..end]),
        PackedBaselineData::Complex32(buf) => PackedRowData::Complex(&mut buf[start..end]),
    };

    for receptor in 0..corr {
        data.read_receptor(receptor, corr, channels, &mut fitting.caches.values);
        let has_unflagged = fill_packed_mask(
            flags,
            receptor,
            corr,
            channels,
            fit_mask,
            &mut fitting.caches.mask,
        );
        if !fitting.fit_receptor(
            row,
            receptor,
            has_unflagged,
            need_models.then_some(&mut models),
            noise.zip(weights.as_deref_mut()),
        )? {
            fill_receptor_flags_true(flags, receptor, corr, channels);
        }
        data.write_receptor(receptor, corr, &fitting.caches.values);
    }

    if need_models && models.iter().any(Option::is_some) {
        fitting.report(BaselineRow {
            channels,
            models,
            ..ids
        })?;
    }
    Ok(())
}

fn process_packed_apply(
    table: &BaselineTable,
    masks: &WindowMasks,
    noise: Option<Noise>,
    values: &mut Vec<f32>,
    mask: &mut Vec<bool>,
    mut strip: PackedBaselineStrip<'_>,
    row_elems: usize,
) -> Result<(), String> {
    let corr = strip.correlations;
    let channels = strip.channels;
    for row_idx in 0..strip.rows.len() {
        let row = &strip.rows[row_idx];
        let ids = row_ids(row)?;
        let (fit_mask, fallback) = masks.for_window(row.window);
        if fallback && fit_mask.is_some_and(|m| m.len() != channels) && noise.is_some() {
            return Err("The input mask does not match the spectrum channel count.".into());
        }
        let matching = table.matching_row(
            ids.window,
            ids.antenna,
            ids.beam,
            ids.scan,
            row.time,
            row.interval,
        );
        let start = row_idx * row_elems;
        let end = start + row_elems;
        let flags = &mut strip.flags[start..end];
        let mut weights = strip
            .scalar_weights
            .as_deref_mut()
            .map(|w| &mut w[row_idx * corr..(row_idx + 1) * corr]);
        let mut data = match &mut strip.data {
            PackedBaselineData::Float32(buf) => PackedRowData::Float(&mut buf[start..end]),
            PackedBaselineData::Complex32(buf) => PackedRowData::Complex(&mut buf[start..end]),
        };
        for receptor in 0..corr {
            data.read_receptor(receptor, corr, channels, values);
            let has_unflagged = fill_packed_mask(flags, receptor, corr, channels, fit_mask, mask);
            let model = matching
                .map(|index| table.model(index, receptor))
                .transpose()?
                .flatten();
            if let Some(AppliedBaseline {
                basis,
                coefficients,
                included,
            }) = model
            {
                if included.len() != channels {
                    return Err("Baseline table channel count differs from its spectrum.".into());
                }
                if has_unflagged {
                    basis.subtract(values, &coefficients)?;
                    if let (Some(noise), Some(weights)) = (noise, weights.as_deref_mut()) {
                        for (left, right) in mask.iter_mut().zip(included) {
                            *left &= right;
                        }
                        weights[receptor] = noise.weight(values, mask);
                    }
                }
            } else {
                fill_receptor_flags_true(flags, receptor, corr, channels);
            }
            data.write_receptor(receptor, corr, values);
        }
    }
    Ok(())
}
