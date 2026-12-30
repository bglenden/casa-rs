// SPDX-License-Identifier: LGPL-3.0-or-later
//! Position-switch sky spectra from autocorrelation OFF integrations.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{Complex32, PrimitiveType};
use casa_ms::MeasurementSet;
use casa_tables::{RequiredScalarColumnValues, RowChannelSliceMut, TableColumn, TileReadSession};
use num_complex::ComplexFloat;

use super::spectrum::{self, ReferenceTimestamp, SkySpectrum};
use crate::constants::*;
use crate::output::CalibrationOutputMode;

pub(super) const SUBTYPE: &str = "SDSKY_PS";
const SHAPE_CHUNK_ROWS: usize = 4_096;
const TARGET_BATCH_BYTES: usize = 32 * 1024 * 1024;

/// CASA groups position-switch reference rows by these columns even when
/// there is a gap between integrations belonging to the same group.
#[derive(Clone, Copy, Ord, PartialOrd, Eq, PartialEq)]
struct ReferenceGroup {
    observation: i32,
    processor: i32,
    field: i32,
    antenna: i32,
    feed: i32,
    data_description: i32,
    scan: i32,
    state: i32,
}

struct OffRow {
    row: usize,
    group: ReferenceGroup,
    spw: i32,
    // Keep masked rows in their group for the all-flagged timing fallback.
    flagged: bool,
    time: f64,
    exposure: f64,
}

struct ReadScratch {
    data_session: TileReadSession,
    flag_session: TileReadSession,
    row_indices: Vec<usize>,
    float_buf: Vec<f32>,
    complex_buf: Vec<Complex32>,
    packed_flag_buf: Vec<u8>,
    flag_buf: Vec<bool>,
}

impl ReadScratch {
    fn new() -> Self {
        Self {
            data_session: TileReadSession::new(),
            flag_session: TileReadSession::new(),
            row_indices: Vec::new(),
            float_buf: Vec::new(),
            complex_buf: Vec::new(),
            packed_flag_buf: Vec::new(),
            flag_buf: Vec::new(),
        }
    }
}

enum BatchFlags<'a> {
    Packed(&'a mut [u8]),
    Bool(&'a mut [bool]),
}

/// Solve and write position-switch sky spectra (`SDSKY_PS`) from OFF integrations.
pub fn generate(
    ms: &MeasurementSet,
    rows: &[usize],
    destination: &Path,
    mode: CalibrationOutputMode,
) -> Result<usize, String> {
    let solutions = solve(ms, rows)?;
    spectrum::write(
        ms,
        destination,
        mode,
        SUBTYPE,
        ReferenceTimestamp::UnflaggedCells,
        solutions
            .into_iter()
            .map(|(group, spectrum)| (group.antenna, spectrum)),
    )
}

fn solve(
    ms: &MeasurementSet,
    rows: &[usize],
) -> Result<BTreeMap<ReferenceGroup, SkySpectrum>, String> {
    let main = ms.main_table();
    let columns = main
        .required_scalar_columns_owned_for_rows(
            &[
                COL_OBSERVATION_ID,
                "PROCESSOR_ID",
                COL_FIELD_ID,
                COL_ANTENNA1,
                COL_ANTENNA2,
                "FEED1",
                "FEED2",
                "DATA_DESC_ID",
                COL_SCAN_NUMBER,
                "STATE_ID",
                COL_TIME,
                "EXPOSURE",
                "FLAG_ROW",
            ],
            rows,
        )
        .map_err(error_text)?;
    let ids = |column: &str| match &columns[column] {
        RequiredScalarColumnValues::Int32(values) => Ok(values.as_slice()),
        _ => Err(format!("MeasurementSet {column} is not Int32.")),
    };
    let [
        observation,
        processor,
        field,
        antenna,
        other_antenna,
        feed,
        other_feed,
        description,
        scan,
        state,
    ] = [
        ids(COL_OBSERVATION_ID)?,
        ids("PROCESSOR_ID")?,
        ids(COL_FIELD_ID)?,
        ids(COL_ANTENNA1)?,
        ids(COL_ANTENNA2)?,
        ids("FEED1")?,
        ids("FEED2")?,
        ids("DATA_DESC_ID")?,
        ids(COL_SCAN_NUMBER)?,
        ids("STATE_ID")?,
    ];
    let (
        RequiredScalarColumnValues::Float64(times),
        RequiredScalarColumnValues::Float64(exposures),
    ) = (&columns[COL_TIME], &columns["EXPOSURE"])
    else {
        return Err("MeasurementSet TIME or EXPOSURE is not Float64.".into());
    };
    let RequiredScalarColumnValues::Bool(row_flags) = &columns["FLAG_ROW"] else {
        return Err("MeasurementSet FLAG_ROW is not Boolean.".into());
    };
    let (state_table, observations, descriptions, spectral) = (
        ms.state().map_err(error_text)?,
        ms.observation().map_err(error_text)?,
        ms.data_description().map_err(error_text)?,
        ms.spectral_window().map_err(error_text)?,
    );
    let off_state = (0..state_table.row_count())
        .map(|row| {
            state_table.string(row, "OBS_MODE").map(|mode| {
                mode.to_ascii_uppercase()
                    .starts_with("OBSERVE_TARGET#OFF_SOURCE")
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(error_text)?;
    let alma = (0..observations.row_count())
        .map(|row| {
            observations
                .string(row, "TELESCOPE_NAME")
                .map(|name| name == "ALMA")
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(error_text)?;
    let windows = (0..descriptions.row_count())
        .map(|row| descriptions.spectral_window_id(row))
        .collect::<Result<Vec<_>, _>>()
        .map_err(error_text)?;
    let wvr = (0..spectral.row_count())
        .map(|row| spectral.num_chan(row).map(|channels| channels == 4))
        .collect::<Result<Vec<_>, _>>()
        .map_err(error_text)?;
    let data_column = crate::model_columns::observed_column(ms);
    let mut off_rows = Vec::new();
    for (index, &row) in rows.iter().enumerate() {
        if antenna[index] != other_antenna[index]
            || feed[index] != other_feed[index]
            || off_state.get(state[index] as usize) != Some(&true)
        {
            continue;
        }
        let spw = *windows
            .get(description[index] as usize)
            .ok_or("Invalid DATA_DESC_ID in reference data.")?;
        let water_vapour = *wvr
            .get(spw as usize)
            .ok_or("Invalid reference spectral window.")?;
        if water_vapour && alma.get(observation[index] as usize) == Some(&true) {
            continue;
        }
        let time = times[index];
        let exposure = exposures[index];
        if !time.is_finite() || !exposure.is_finite() {
            return Err("Invalid reference integration time or exposure.".into());
        }
        off_rows.push(OffRow {
            row,
            group: ReferenceGroup {
                observation: observation[index],
                processor: processor[index],
                field: field[index],
                antenna: antenna[index],
                feed: feed[index],
                data_description: description[index],
                scan: scan[index],
                state: state[index],
            },
            spw,
            flagged: row_flags[index],
            time,
            exposure,
        });
    }
    if off_rows.is_empty() {
        return Err("No reference integration found in user-selected data. Please double-check your data selection criteria.".into());
    }
    accumulate_off_rows(main, data_column, &off_rows)
}

fn accumulate_off_rows(
    main: &casa_tables::Table,
    data_column: &str,
    off_rows: &[OffRow],
) -> Result<BTreeMap<ReferenceGroup, SkySpectrum>, String> {
    let data_type = main
        .schema()
        .and_then(|schema| schema.column(data_column))
        .and_then(|column| column.data_type());
    let data_col = main.column_accessor(data_column).map_err(error_text)?;
    let flag_col = main.column_accessor("FLAG").map_err(error_text)?;
    let mut scratch = ReadScratch::new();
    let mut solutions = BTreeMap::new();
    let mut chunk_row_indices = Vec::new();
    for chunk in off_rows.chunks(SHAPE_CHUNK_ROWS) {
        chunk_row_indices.clear();
        chunk_row_indices.extend(chunk.iter().map(|item| item.row));
        let shapes = data_col
            .array_shapes_uncached(&chunk_row_indices)
            .map_err(error_text)?;
        let mut pos = 0usize;
        while pos < chunk.len() {
            let win_end = next_off_window_end(&shapes, pos);
            accumulate_off_window(
                &data_col,
                &flag_col,
                data_type,
                &chunk[pos..win_end],
                &shapes[pos..win_end],
                &mut scratch,
                &mut solutions,
            )?;
            pos = win_end;
        }
    }
    Ok(solutions)
}

fn next_off_window_end(shapes: &[Option<Vec<usize>>], start: usize) -> usize {
    let mut end = start;
    let mut bytes = 0usize;
    while end < shapes.len() {
        let row_bytes = shapes[end]
            .as_deref()
            .and_then(|shape| match shape {
                &[c, ch] => Some(
                    c.saturating_mul(ch)
                        .saturating_mul(std::mem::size_of::<f32>()),
                ),
                _ => None,
            })
            .unwrap_or(0);
        if end > start && bytes.saturating_add(row_bytes) > TARGET_BATCH_BYTES {
            break;
        }
        bytes = bytes.saturating_add(row_bytes);
        end += 1;
    }
    end
}

fn accumulate_off_window(
    data_col: &TableColumn<'_>,
    flag_col: &TableColumn<'_>,
    data_type: Option<PrimitiveType>,
    window: &[OffRow],
    shapes: &[Option<Vec<usize>>],
    scratch: &mut ReadScratch,
    solutions: &mut BTreeMap<ReferenceGroup, SkySpectrum>,
) -> Result<(), String> {
    let first_valid = shapes.first().and_then(|s| valid_sky_shape(s.as_deref()));
    if let Some(shape) = first_valid
        && shapes
            .iter()
            .all(|s| s.as_deref() == Some(shape.as_slice()))
    {
        let slots: Vec<usize> = (0..window.len()).collect();
        return accumulate_uniform_off_batch(
            data_col, flag_col, data_type, window, &slots, shape, scratch, solutions,
        );
    }
    let mut by_shape = BTreeMap::<[usize; 2], Vec<usize>>::new();
    let mut fallback_slots = Vec::new();
    for (slot, shape) in shapes.iter().enumerate() {
        if let Some(shape) = valid_sky_shape(shape.as_deref()) {
            by_shape.entry(shape).or_default().push(slot);
        } else {
            fallback_slots.push(slot);
        }
    }
    for (shape, slots) in by_shape {
        accumulate_uniform_off_batch(
            data_col, flag_col, data_type, window, &slots, shape, scratch, solutions,
        )?;
    }
    if !fallback_slots.is_empty() {
        accumulate_fallback_off_batch(data_col, flag_col, window, &fallback_slots, solutions)?;
    }
    Ok(())
}

fn valid_sky_shape(shape: Option<&[usize]>) -> Option<[usize; 2]> {
    let &[correlations, channels] = shape? else {
        return None;
    };
    ((1..=2).contains(&correlations) && channels > 0).then_some([correlations, channels])
}

#[allow(clippy::too_many_arguments)]
fn accumulate_uniform_off_batch(
    data_col: &TableColumn<'_>,
    flag_col: &TableColumn<'_>,
    data_type: Option<PrimitiveType>,
    window: &[OffRow],
    slots: &[usize],
    shape: [usize; 2],
    scratch: &mut ReadScratch,
    solutions: &mut BTreeMap<ReferenceGroup, SkySpectrum>,
) -> Result<(), String> {
    let [correlations, channels] = shape;
    let cell_elems = correlations * channels;
    let total_elems = slots.len() * cell_elems;
    scratch.row_indices.clear();
    scratch
        .row_indices
        .extend(slots.iter().map(|&slot| window[slot].row));
    let row_indices = scratch.row_indices.as_slice();
    let (data_ok, flags) = {
        let (data_session, float_buf, complex_buf) = (
            &mut scratch.data_session,
            &mut scratch.float_buf,
            &mut scratch.complex_buf,
        );
        let (flag_session, packed_flag_buf, flag_buf) = (
            &mut scratch.flag_session,
            &mut scratch.packed_flag_buf,
            &mut scratch.flag_buf,
        );
        rayon::join(
            || {
                fill_power_slice(
                    data_col,
                    data_type,
                    row_indices,
                    shape,
                    total_elems,
                    float_buf,
                    complex_buf,
                    data_session,
                )
            },
            || {
                let mut flags = fill_flag_slice(
                    flag_col,
                    row_indices,
                    shape,
                    total_elems,
                    packed_flag_buf,
                    flag_buf,
                    flag_session,
                )?;
                // Fold FLAG_ROW once while preparing the mask. Retain the integration
                // so a completely masked group still has its original time span.
                for (i, &slot) in slots.iter().enumerate() {
                    if window[slot].flagged {
                        let start = i * cell_elems;
                        let end = start + cell_elems;
                        match &mut flags {
                            BatchFlags::Packed(bits) => bits[start / 8..end / 8].fill(u8::MAX),
                            BatchFlags::Bool(mask) => mask[start..end].fill(true),
                        }
                    }
                }
                Some(flags)
            },
        )
    };
    let (true, Some(flags)) = (data_ok, flags) else {
        return accumulate_fallback_off_batch(data_col, flag_col, window, slots, solutions);
    };
    // Consume the original batch directly, without a second copy of every DATA real part.
    if data_type == Some(PrimitiveType::Complex32) {
        accumulate_slices(window, slots, shape, &scratch.complex_buf, flags, solutions)
    } else {
        accumulate_slices(window, slots, shape, &scratch.float_buf, flags, solutions)
    }
}

fn accumulate_slices(
    window: &[OffRow],
    slots: &[usize],
    shape: [usize; 2],
    powers: &[impl ComplexFloat<Real = f32>],
    flags: BatchFlags<'_>,
    solutions: &mut BTreeMap<ReferenceGroup, SkySpectrum>,
) -> Result<(), String> {
    let cell_elems = shape[0] * shape[1];
    let rows = slots
        .iter()
        .map(|&slot| &window[slot])
        .zip(powers.chunks_exact(cell_elems));
    match flags {
        BatchFlags::Packed(bits) => {
            for ((entry, data), mask) in rows.zip(bits.chunks_exact(cell_elems / 8)) {
                solutions
                    .entry(entry.group)
                    .or_insert_with(|| SkySpectrum::from_shape(entry.spw as usize, shape))
                    .add_packed_flags_slice(shape, data, mask, entry.time, entry.exposure)?;
            }
        }
        BatchFlags::Bool(flags) => {
            for ((entry, data), mask) in rows.zip(flags.chunks_exact(cell_elems)) {
                solutions
                    .entry(entry.group)
                    .or_insert_with(|| SkySpectrum::from_shape(entry.spw as usize, shape))
                    .add_slice(shape, data, mask, entry.time, entry.exposure)?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fill_power_slice(
    data_col: &TableColumn<'_>,
    data_type: Option<PrimitiveType>,
    row_indices: &[usize],
    shape: [usize; 2],
    total_elems: usize,
    float_buf: &mut Vec<f32>,
    complex_buf: &mut Vec<Complex32>,
    session: &mut TileReadSession,
) -> bool {
    let [correlations, channels] = shape;
    match data_type {
        Some(PrimitiveType::Float32) => {
            float_buf.resize(total_elems, 0.0);
            matches!(
                data_col.fill_array_cells_2d_channel_range_slice_uncached_with_session(
                    row_indices,
                    0,
                    channels,
                    RowChannelSliceMut::Float32(float_buf),
                    session,
                ),
                Ok(Some(got))
                    if got.row_count == row_indices.len()
                        && got.axis0_count == correlations
                        && got.channel_count == channels
            )
        }
        Some(PrimitiveType::Complex32) => {
            complex_buf.resize(total_elems, Complex32::default());
            matches!(
                data_col.fill_array_cells_2d_channel_range_slice_uncached_with_session(
                    row_indices,
                    0,
                    channels,
                    RowChannelSliceMut::Complex32(complex_buf),
                    session,
                ),
                Ok(Some(got))
                    if got.row_count == row_indices.len()
                        && got.axis0_count == correlations
                        && got.channel_count == channels
            )
        }
        _ => false,
    }
}

fn fill_flag_slice<'a>(
    flag_col: &TableColumn<'_>,
    row_indices: &[usize],
    shape: [usize; 2],
    total_elems: usize,
    packed_flag_buf: &'a mut Vec<u8>,
    flag_buf: &'a mut Vec<bool>,
    session: &mut TileReadSession,
) -> Option<BatchFlags<'a>> {
    let [correlations, channels] = shape;
    if (correlations * channels).is_multiple_of(8) {
        let total_bytes = total_elems / 8;
        packed_flag_buf.resize(total_bytes, 0);
        if matches!(
            flag_col.fill_packed_bool_bits_channel_range_uncached_with_session(
                row_indices,
                0,
                channels,
                packed_flag_buf,
                session,
            ),
            Ok(Some(got))
                if got.row_count == row_indices.len()
                    && got.axis0_count == correlations
                    && got.channel_count == channels
        ) {
            return Some(BatchFlags::Packed(packed_flag_buf));
        }
    }
    flag_buf.resize(total_elems, false);
    if matches!(
        flag_col.fill_array_cells_2d_channel_range_slice_uncached_with_session(
            row_indices,
            0,
            channels,
            RowChannelSliceMut::Bool(flag_buf),
            session,
        ),
        Ok(Some(got))
            if got.row_count == row_indices.len()
                && got.axis0_count == correlations
                && got.channel_count == channels
    ) {
        Some(BatchFlags::Bool(flag_buf))
    } else {
        None
    }
}

fn accumulate_fallback_off_batch(
    data_col: &TableColumn<'_>,
    flag_col: &TableColumn<'_>,
    window: &[OffRow],
    slots: &[usize],
    solutions: &mut BTreeMap<ReferenceGroup, SkySpectrum>,
) -> Result<(), String> {
    let row_indices: Vec<usize> = slots.iter().map(|&slot| window[slot].row).collect();
    let spectra = spectrum::read_spectra(data_col, flag_col, &row_indices)?;
    for (&slot, spectrum) in slots.iter().zip(spectra) {
        let entry = &window[slot];
        let (power, mut flags) = spectrum?;
        if entry.flagged {
            flags.fill(true);
        }
        solutions
            .entry(entry.group)
            .or_insert_with(|| SkySpectrum::new(entry.spw as usize, &power))
            .add(&power, &flags, entry.time, entry.exposure)?;
    }
    Ok(())
}

fn error_text(error: impl std::fmt::Display) -> String {
    error.to_string()
}
