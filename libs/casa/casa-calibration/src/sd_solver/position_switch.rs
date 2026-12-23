// SPDX-License-Identifier: LGPL-3.0-or-later
//! Position-switch sky spectra from autocorrelation OFF integrations.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, PrimitiveType};
use casa_ms::MeasurementSet;
use casa_tables::{RequiredScalarColumnValues, RowChannelSliceMut, TableColumn, TileReadSession};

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
    spw: usize,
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

enum FlagReadMode {
    Packed,
    Bool,
    Fallback,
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
    let data_column = if main
        .schema()
        .is_some_and(|schema| schema.contains_column("FLOAT_DATA"))
    {
        "FLOAT_DATA"
    } else {
        "DATA"
    };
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
            .ok_or("Invalid DATA_DESC_ID in reference data.")? as usize;
        let water_vapour = *wvr.get(spw).ok_or("Invalid reference spectral window.")?;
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
                data_column,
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

#[allow(clippy::too_many_arguments)]
fn accumulate_off_window(
    data_col: &TableColumn<'_>,
    flag_col: &TableColumn<'_>,
    data_column: &str,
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
            data_col,
            flag_col,
            data_column,
            data_type,
            window,
            &slots,
            shape,
            scratch,
            solutions,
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
            data_col,
            flag_col,
            data_column,
            data_type,
            window,
            &slots,
            shape,
            scratch,
            solutions,
        )?;
    }
    if !fallback_slots.is_empty() {
        accumulate_fallback_off_batch(
            data_col,
            flag_col,
            data_column,
            window,
            &fallback_slots,
            solutions,
        )?;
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
    data_column: &str,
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
    let (data_ok, flag_mode) = {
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
                fill_flag_slice(
                    flag_col,
                    row_indices,
                    shape,
                    total_elems,
                    packed_flag_buf,
                    flag_buf,
                    flag_session,
                )
            },
        )
    };
    if data_ok {
        match flag_mode {
            FlagReadMode::Packed => {
                let row_bytes = cell_elems / 8;
                for (i, &slot) in slots.iter().enumerate() {
                    let entry = &window[slot];
                    let data = &scratch.float_buf[i * cell_elems..(i + 1) * cell_elems];
                    let flags = &scratch.packed_flag_buf[i * row_bytes..(i + 1) * row_bytes];
                    solutions
                        .entry(entry.group)
                        .or_insert_with(|| SkySpectrum::from_shape(entry.spw, shape))
                        .add_packed_flags_slice(shape, data, flags, entry.time, entry.exposure)?;
                }
                return Ok(());
            }
            FlagReadMode::Bool => {
                for (i, &slot) in slots.iter().enumerate() {
                    let entry = &window[slot];
                    let data = &scratch.float_buf[i * cell_elems..(i + 1) * cell_elems];
                    let flags = &scratch.flag_buf[i * cell_elems..(i + 1) * cell_elems];
                    solutions
                        .entry(entry.group)
                        .or_insert_with(|| SkySpectrum::from_shape(entry.spw, shape))
                        .add_slice(shape, data, flags, entry.time, entry.exposure)?;
                }
                return Ok(());
            }
            FlagReadMode::Fallback => {}
        }
    }
    accumulate_fallback_off_batch(data_col, flag_col, data_column, window, slots, solutions)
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
            if matches!(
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
            ) {
                float_buf.clear();
                float_buf.reserve(total_elems);
                float_buf.extend(complex_buf.iter().map(|value| value.re));
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

fn fill_flag_slice(
    flag_col: &TableColumn<'_>,
    row_indices: &[usize],
    shape: [usize; 2],
    total_elems: usize,
    packed_flag_buf: &mut Vec<u8>,
    flag_buf: &mut Vec<bool>,
    session: &mut TileReadSession,
) -> FlagReadMode {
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
            return FlagReadMode::Packed;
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
        FlagReadMode::Bool
    } else {
        FlagReadMode::Fallback
    }
}

fn accumulate_fallback_off_batch(
    data_col: &TableColumn<'_>,
    flag_col: &TableColumn<'_>,
    data_column: &str,
    window: &[OffRow],
    slots: &[usize],
    solutions: &mut BTreeMap<ReferenceGroup, SkySpectrum>,
) -> Result<(), String> {
    let row_indices: Vec<usize> = slots.iter().map(|&slot| window[slot].row).collect();
    let data_cells = data_col
        .array_cells_owned_uncached(&row_indices)
        .map_err(error_text)?;
    let flag_cells = flag_col
        .array_cells_owned_uncached(&row_indices)
        .map_err(error_text)?;
    for ((&slot, data_cell), flag_cell) in slots.iter().zip(data_cells).zip(flag_cells) {
        let entry = &window[slot];
        let power = match data_cell {
            Some(ArrayValue::Float32(data)) => data,
            Some(ArrayValue::Complex32(data)) => data.mapv(|value| value.re),
            _ => {
                return Err(format!(
                    "MeasurementSet {data_column} is not single-precision visibility data."
                ));
            }
        };
        let Some(ArrayValue::Bool(flags)) = flag_cell else {
            return Err("MeasurementSet FLAG is not Boolean.".into());
        };
        solutions
            .entry(entry.group)
            .or_insert_with(|| SkySpectrum::new(entry.spw, &power))
            .add(&power, &flags, entry.time, entry.exposure)?;
    }
    Ok(())
}

fn error_text(error: impl std::fmt::Display) -> String {
    error.to_string()
}
