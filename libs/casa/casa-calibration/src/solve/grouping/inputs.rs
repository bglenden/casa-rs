// SPDX-License-Identifier: LGPL-3.0-or-later
//! Prior calibration and packed visibility inputs shared by calibration solvers.

use crate::solve::control::SolveControl;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use casa_core::{ArrayValue, Complex32};
use casa_ms::{ChannelSelection, MeasurementSet, MsSelection, ResolvedMsSelectionRow};
use casa_tables::{RequiredScalarColumnValues, SelectedArray1DCellsMut, TileReadSession};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::{GainSolveError, SelectedSolveRow, main_cell, ms_read_error};

use crate::apply::ApplyCalibrationTableSpec;
use crate::execute::{
    PreappliedRows, PriorSolveBoundary, evaluate_apply_rows, evaluate_solve_priors,
    has_linear_full_pol, has_polarization_matrix,
};
use crate::plan::{ApplyPlanRequest, plan_apply};

pub(crate) enum PriorCalibrationMode {
    Data,
    Baseline {
        share_input_flags: bool,
    },
    Accor {
        share_input_flags: bool,
    },
    Gain {
        scalar: bool,
        rotate_model: bool,
        share_input_flags: bool,
    },
    GainSpline,
    Bandpass {
        share_input_flags: bool,
        rotate_model: bool,
    },
    Delay {
        share_input_flags: bool,
        rotate_model: bool,
    },
    Leakage {
        share_input_flags: bool,
        parang_terms: usize,
    },
    CrossHand {
        share_input_flags: bool,
        parang_terms: usize,
    },
    PositionAngle {
        share_input_flags: bool,
        parang_terms: usize,
    },
}

pub(crate) fn load_preapplied_rows(
    ms: &MeasurementSet,
    selection: &MsSelection,
    prior_calibration_tables: &[ApplyCalibrationTableSpec],
    parang: bool,
    mode: PriorCalibrationMode,
    control: SolveControl<'_>,
) -> Result<Option<PreappliedRows>, GainSolveError> {
    control.check()?;
    let legacy_rotate = match mode {
        PriorCalibrationMode::Gain { rotate_model, .. }
        | PriorCalibrationMode::Bandpass { rotate_model, .. }
        | PriorCalibrationMode::Delay { rotate_model, .. } => rotate_model,
        _ => false,
    };
    let linear_parang = parang && has_linear_full_pol(ms);
    if prior_calibration_tables.is_empty() && (!parang || (legacy_rotate && !linear_parang)) {
        return Ok(None);
    }
    let cache_key =
        super::prior_cache::build_key(ms, selection, prior_calibration_tables, parang, &mode);
    if let Some(key) = cache_key.as_ref()
        && let Some(cached) = super::prior_cache::try_get(key)
    {
        return Ok(Some(cached));
    }
    let mut plan = plan_apply(
        ms,
        &ApplyPlanRequest {
            selection: selection.clone(),
            apply_mode: crate::apply::ApplyMode::CalFlag,
            parang,
            calibration_tables: prior_calibration_tables.to_vec(),
        },
    )
    .map_err(|source| GainSolveError::PriorCalibrationPlan {
        source: Box::new(source),
    })?;
    if legacy_rotate && !has_polarization_matrix(&plan) && !linear_parang {
        plan.parang = false;
    }
    let preapplied = match mode {
        PriorCalibrationMode::Data => {
            evaluate_apply_rows(ms, &plan, false, control).map(Into::into)
        }
        PriorCalibrationMode::Baseline { share_input_flags } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::Baseline,
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::Accor { share_input_flags } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::Accor,
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::Gain {
            scalar,
            share_input_flags,
            ..
        } => {
            let boundary = if scalar {
                PriorSolveBoundary::ScalarGain
            } else {
                PriorSolveBoundary::Gain
            };
            evaluate_solve_priors(ms, plan, boundary, share_input_flags, control)
        }
        PriorCalibrationMode::Bandpass {
            share_input_flags, ..
        } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::Bandpass,
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::GainSpline => {
            evaluate_solve_priors(ms, plan, PriorSolveBoundary::GainSpline, true, control)
        }
        PriorCalibrationMode::Delay {
            share_input_flags, ..
        } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::Delay,
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::Leakage {
            share_input_flags,
            parang_terms,
        } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::Leakage { parang_terms },
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::CrossHand {
            share_input_flags,
            parang_terms,
        } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::CrossHand { parang_terms },
            share_input_flags,
            control,
        ),
        PriorCalibrationMode::PositionAngle {
            share_input_flags,
            parang_terms,
        } => evaluate_solve_priors(
            ms,
            plan,
            PriorSolveBoundary::PositionAngle { parang_terms },
            share_input_flags,
            control,
        ),
    };
    let preapplied = preapplied.map_err(|source| match source {
        crate::apply::ApplyExecutionError::Interrupted => GainSolveError::Interrupted,
        source => GainSolveError::PriorCalibrationApply {
            source: Box::new(source),
        },
    })?;
    if let Some(key) = cache_key {
        return super::prior_cache::populate_or_passthrough(
            key, ms, selection, preapplied, control,
        )
        .map(Some);
    }
    Ok(Some(preapplied))
}

/// Storage for one batched solve input column. Homogeneous 2D columns remain
/// packed flat across the batch, avoiding per-row `ArrayD` heap allocations.
pub(super) enum SolveInputColumn {
    Owned(Vec<Option<ArrayValue>>),
    PackedComplex32 {
        shape: [usize; 2],
        values: Vec<Complex32>,
    },
    PackedBool {
        shape: [usize; 2],
        values: Vec<bool>,
    },
    PackedFloat32 {
        shape: [usize; 2],
        values: Vec<f32>,
    },
    Packed1DFloat32 {
        len: usize,
        values: Vec<f32>,
    },
}

impl SolveInputColumn {
    fn cell_shape(&self, index: usize) -> Option<[usize; 2]> {
        match self {
            Self::Owned(rows) => match rows.get(index)?.as_ref()? {
                ArrayValue::Complex32(arr) if arr.ndim() == 2 => {
                    Some([arr.shape()[0], arr.shape()[1]])
                }
                _ => None,
            },
            Self::PackedComplex32 { shape, .. }
            | Self::PackedBool { shape, .. }
            | Self::PackedFloat32 { shape, .. } => Some(*shape),
            Self::Packed1DFloat32 { .. } => None,
        }
    }
}

/// Array payloads live for one batch, without filling the table's row cache.
pub(crate) struct SolveInputBatch {
    pub(super) columns: Vec<(&'static str, SolveInputColumn)>,
    pub(super) spectral_weights: Vec<bool>,
}

impl SolveInputBatch {
    pub(super) fn polynomial_bin_weights(&self, index: usize) -> Option<Cow<'_, ArrayValue>> {
        self.cell_cow("WEIGHT_SPECTRUM", index)
    }

    pub(super) fn cell(&self, name: &str, index: usize) -> Option<Cow<'_, ArrayValue>> {
        self.cell_cow(name, index)
    }

    pub(super) fn cell_shape(&self, name: &str, index: usize) -> Option<[usize; 2]> {
        self.columns
            .iter()
            .find(|(column, _)| *column == name)
            .and_then(|(_, col)| col.cell_shape(index))
    }

    pub(super) fn packed_complex32(
        &self,
        name: &str,
        index: usize,
    ) -> Option<([usize; 2], &[Complex32])> {
        let (_, SolveInputColumn::PackedComplex32 { shape, values }) =
            self.columns.iter().find(|(column, _)| *column == name)?
        else {
            return None;
        };
        let len = shape[0].checked_mul(shape[1])?;
        let start = index.checked_mul(len)?;
        Some((*shape, values.get(start..start + len)?))
    }

    pub(super) fn packed_bool(&self, name: &str, index: usize) -> Option<([usize; 2], &[bool])> {
        let (_, SolveInputColumn::PackedBool { shape, values }) =
            self.columns.iter().find(|(column, _)| *column == name)?
        else {
            return None;
        };
        let len = shape[0].checked_mul(shape[1])?;
        let start = index.checked_mul(len)?;
        Some((*shape, values.get(start..start + len)?))
    }

    pub(super) fn packed_float32(&self, name: &str, index: usize) -> Option<([usize; 2], &[f32])> {
        let (_, SolveInputColumn::PackedFloat32 { shape, values }) =
            self.columns.iter().find(|(column, _)| *column == name)?
        else {
            return None;
        };
        let len = shape[0].checked_mul(shape[1])?;
        let start = index.checked_mul(len)?;
        Some((*shape, values.get(start..start + len)?))
    }

    pub(super) fn packed_1d_float32(&self, name: &str, index: usize) -> Option<&[f32]> {
        let (_, SolveInputColumn::Packed1DFloat32 { len, values }) =
            self.columns.iter().find(|(column, _)| *column == name)?
        else {
            return None;
        };
        let start = index.checked_mul(*len)?;
        values.get(start..start + *len)
    }

    fn cell_cow(&self, name: &str, index: usize) -> Option<Cow<'_, ArrayValue>> {
        let (_, col) = self.columns.iter().find(|(column, _)| *column == name)?;
        match col {
            SolveInputColumn::Owned(rows) => rows[index].as_ref().map(Cow::Borrowed),
            SolveInputColumn::PackedComplex32 { shape, values } => {
                let len = shape[0].checked_mul(shape[1])?;
                let slice = values.get(index * len..(index + 1) * len)?;
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), slice.to_vec()).ok()?;
                Some(Cow::Owned(ArrayValue::Complex32(arr)))
            }
            SolveInputColumn::PackedBool { shape, values } => {
                let len = shape[0].checked_mul(shape[1])?;
                let slice = values.get(index * len..(index + 1) * len)?;
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), slice.to_vec()).ok()?;
                Some(Cow::Owned(ArrayValue::Bool(arr)))
            }
            SolveInputColumn::PackedFloat32 { shape, values } => {
                let len = shape[0].checked_mul(shape[1])?;
                let slice = values.get(index * len..(index + 1) * len)?;
                let arr = ArrayD::from_shape_vec(IxDyn(shape).f(), slice.to_vec()).ok()?;
                Some(Cow::Owned(ArrayValue::Float32(arr)))
            }
            SolveInputColumn::Packed1DFloat32 { len, values } => {
                let slice = values.get(index * len..(index + 1) * len)?;
                let arr = ArrayD::from_shape_vec(IxDyn(&[*len]), slice.to_vec()).ok()?;
                Some(Cow::Owned(ArrayValue::Float32(arr)))
            }
        }
    }
}

/// Target roughly 64 MiB per pipelined input batch, shrinking automatically
/// for wide spectral windows while amortizing read/shape overhead on narrow SPWs.
pub(super) fn solve_batch_rows(ms: &MeasurementSet, ordered: &[super::BucketedRow<'_>]) -> usize {
    const TARGET_BATCH_BYTES: usize = 64 * 1024 * 1024;
    let Some((first, _, _)) = ordered.first() else {
        return 2048;
    };
    let nchan = ms
        .spectral_window()
        .ok()
        .and_then(|spw| spw.num_chan(first.data_spw_id as usize).ok())
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .unwrap_or(64);
    let est_row_bytes = nchan.saturating_mul(4).saturating_mul(20).max(1);
    (TARGET_BATCH_BYTES / est_row_bytes).clamp(512, 8192)
}

/// Persistent tiled-read handles and discovered column shapes reused across
/// consecutive batches of a solve.
#[derive(Default)]
pub(super) struct SolveInputReader {
    sessions: HashMap<&'static str, TileReadSession>,
    uniform_shapes: HashMap<&'static str, [usize; 2]>,
    mixed_columns: HashSet<&'static str>,
}

/// Read selected arrays together so headers and tiles are shared by a batch;
/// release the payloads after accumulation instead of retaining the whole MS.
#[allow(clippy::too_many_arguments)]
pub(super) fn read_input_batch(
    ms: &MeasurementSet,
    reader: &mut SolveInputReader,
    rows: &[usize],
    (read_visibilities, read_model_flags): (bool, bool),
    read_model_column: bool,
    read_uvw: bool,
    spectral_weights: Vec<bool>,
    read_polynomial_bin_weights: bool,
) -> Result<SolveInputBatch, GainSolveError> {
    let schema = ms.main_table().schema();
    let mut columns = Vec::new();
    if spectral_weights.contains(&true) {
        columns.push("SIGMA_SPECTRUM");
    }
    if spectral_weights.contains(&false) {
        columns.push("SIGMA");
    }
    if read_polynomial_bin_weights
        && schema.is_some_and(|schema| schema.contains_column("WEIGHT_SPECTRUM"))
    {
        columns.push("WEIGHT_SPECTRUM");
    }
    if read_visibilities {
        columns.push("DATA");
    }
    if read_visibilities || read_model_flags {
        columns.push("FLAG");
    }
    if read_model_column {
        columns.push("MODEL_DATA");
    }
    if read_uvw {
        columns.push("UVW");
    }
    let mut inputs = SolveInputBatch {
        columns: Vec::with_capacity(columns.len()),
        spectral_weights,
    };
    for column in columns {
        let values = ms
            .main_table()
            .column_accessor(column)
            .and_then(|accessor| {
                read_column_inputs(
                    &accessor,
                    reader,
                    column,
                    schema
                        .and_then(|s| s.column(column))
                        .and_then(|c| c.data_type()),
                    rows,
                )
            })
            .map_err(|source| ms_read_error(ms, source))?;
        inputs.columns.push((column, values));
    }
    Ok(inputs)
}

/// Homogeneous cells use the typed selected reader with a persistent
/// `TileReadSession`, avoiding repeated shape probes, open handles, and
/// per-row `ArrayD` heap allocations.
fn read_column_inputs(
    column: &casa_tables::TableColumn<'_>,
    reader: &mut SolveInputReader,
    name: &'static str,
    kind: Option<casa_core::PrimitiveType>,
    rows: &[usize],
) -> Result<SolveInputColumn, casa_tables::TableError> {
    use casa_core::PrimitiveType;

    if name == "SIGMA"
        && kind == Some(PrimitiveType::Float32)
        && !reader.mixed_columns.contains(name)
    {
        let session = reader.sessions.entry(name).or_default();
        let mut values = Vec::new();
        if let Ok(shape) = column.fill_array_cells_1d_typed_uncached_with_session(
            rows,
            SelectedArray1DCellsMut::Float32(&mut values),
            session,
        ) && shape.row_count == rows.len()
            && shape.axis0_count > 0
            && values.len() == rows.len().saturating_mul(shape.axis0_count)
        {
            return Ok(SolveInputColumn::Packed1DFloat32 {
                len: shape.axis0_count,
                values,
            });
        }
        reader.mixed_columns.insert(name);
    }

    if !matches!(name, "SIGMA" | "UVW") && !reader.mixed_columns.contains(name) {
        let session = reader.sessions.entry(name).or_default();
        if let Some(&cached_shape) = reader.uniform_shapes.get(name) {
            if let Some(col) = try_read_packed_2d(column, kind, rows, cached_shape[1], session)? {
                return Ok(col);
            }
            reader.uniform_shapes.remove(name);
        }
        if let Ok(shapes) = column.array_shapes_uncached(rows)
            && let Some(Some(shape)) = shapes.first()
            && shape.len() == 2
            && shape.iter().all(|n| *n > 0)
            && shapes.iter().all(|other| other.as_ref() == Some(shape))
        {
            let shape_2d = [shape[0], shape[1]];
            if let Some(col) = try_read_packed_2d(column, kind, rows, shape_2d[1], session)? {
                reader.uniform_shapes.insert(name, shape_2d);
                return Ok(col);
            }
        }
        reader.mixed_columns.insert(name);
    }
    column
        .array_cells_owned_uncached(rows)
        .map(SolveInputColumn::Owned)
}

fn try_read_packed_2d(
    column: &casa_tables::TableColumn<'_>,
    kind: Option<casa_core::PrimitiveType>,
    rows: &[usize],
    channels: usize,
    session: &mut TileReadSession,
) -> Result<Option<SolveInputColumn>, casa_tables::TableError> {
    use casa_core::PrimitiveType;
    use casa_tables::SelectedArray2DCellsMut;
    let packed = match kind {
        Some(PrimitiveType::Complex32) => {
            let mut values = Vec::new();
            read_row_packed_into(
                column,
                rows,
                channels,
                |buf| SelectedArray2DCellsMut::RowChannelComplex32(buf),
                &mut values,
                session,
            )?
            .map(|s| SolveInputColumn::PackedComplex32 { shape: s, values })
        }
        Some(PrimitiveType::Bool) => {
            let mut values = Vec::new();
            read_row_packed_into(
                column,
                rows,
                channels,
                |buf| SelectedArray2DCellsMut::RowChannelBool(buf),
                &mut values,
                session,
            )?
            .map(|s| SolveInputColumn::PackedBool { shape: s, values })
        }
        Some(PrimitiveType::Float32) => {
            let mut values = Vec::new();
            read_row_packed_into(
                column,
                rows,
                channels,
                |buf| SelectedArray2DCellsMut::RowChannelFloat32(buf),
                &mut values,
                session,
            )?
            .map(|s| SolveInputColumn::PackedFloat32 { shape: s, values })
        }
        _ => None,
    };
    Ok(packed)
}

/// Request contiguous row cells directly, avoiding a channel/row transpose and
/// per-row `ArrayD` heap allocations.
fn read_row_packed_into<T>(
    column: &casa_tables::TableColumn<'_>,
    rows: &[usize],
    channels: usize,
    destination: for<'a> fn(&'a mut Vec<T>) -> casa_tables::SelectedArray2DCellsMut<'a>,
    values: &mut Vec<T>,
    session: &mut TileReadSession,
) -> Result<Option<[usize; 2]>, casa_tables::TableError> {
    let packed = column.fill_array_cells_2d_channel_range_typed_uncached_with_session(
        rows,
        0,
        channels,
        destination(values),
        session,
    );
    // Old storage managers can provide an owned cell batch through their
    // whole-column reader. The typed channel reader deliberately declines it.
    if matches!(&packed, Err(casa_tables::TableError::Storage(reason))
        if reason.contains("its data manager can read this layout only as a whole column"))
    {
        return Ok(None);
    }
    let Some(shape) = packed? else {
        return Ok(None);
    };
    let shape = [shape.axis0_count, shape.channel_count];
    let capacity = shape[0].checked_mul(shape[1]).ok_or_else(|| {
        casa_tables::TableError::Storage("solve input cell size overflows".to_string())
    })?;
    if values.len() != capacity.saturating_mul(rows.len()) {
        return Ok(None);
    }
    Ok(Some(shape))
}

pub(super) fn input_cell<'a>(
    ms: &'a MeasurementSet,
    row: usize,
    inputs: (&'a SolveInputBatch, usize),
    column: &str,
) -> Result<Cow<'a, ArrayValue>, GainSolveError> {
    if inputs.0.columns.iter().any(|(name, _)| *name == column) {
        return inputs.0.cell_cow(column, inputs.1).ok_or_else(|| {
            ms_read_error(
                ms,
                casa_tables::TableError::ColumnNotFound {
                    row_index: row,
                    column: column.to_string(),
                },
            )
        });
    }
    main_cell(ms, row, column).map(Cow::Borrowed)
}

pub(super) fn collect_selected_rows_batched(
    ms: &MeasurementSet,
    rows: Vec<ResolvedMsSelectionRow>,
    channel_selection: impl Fn(&ResolvedMsSelectionRow) -> Option<ChannelSelection>,
) -> Result<Vec<SelectedSolveRow>, GainSolveError> {
    let row_indices: Vec<usize> = rows.iter().map(|r| r.row_index).collect();
    if let Ok(cols) = ms.main_table().required_scalar_columns_owned_for_rows(
        &[
            "ARRAY_ID",
            "OBSERVATION_ID",
            "TIME_CENTROID",
            "INTERVAL",
            "SCAN_NUMBER",
        ],
        &row_indices,
    ) && let (
        Some(RequiredScalarColumnValues::Int32(array_ids)),
        Some(RequiredScalarColumnValues::Int32(obs_ids)),
        Some(time_centroids),
        Some(intervals),
        Some(RequiredScalarColumnValues::Int32(scan_numbers)),
    ) = (
        cols.get("ARRAY_ID"),
        cols.get("OBSERVATION_ID"),
        cols.get("TIME_CENTROID"),
        cols.get("INTERVAL"),
        cols.get("SCAN_NUMBER"),
    ) && let (Some(tc_f64), Some(iv_f64)) =
        (as_f64_slice(time_centroids), as_f64_slice(intervals))
    {
        return Ok(rows
            .into_iter()
            .enumerate()
            .map(|(i, row)| {
                let chan_sel = channel_selection(&row);
                SelectedSolveRow {
                    row_index: row.row_index,
                    array_id: array_ids[i],
                    field_id: row.field_id,
                    observation_id: obs_ids[i],
                    data_desc_id: row.data_desc_id,
                    data_spw_id: row.spectral_window_id,
                    channel_selection: chan_sel,
                    antenna1: row.antenna1_id,
                    antenna2: row.antenna2_id,
                    time_seconds: row.time_mjd_seconds,
                    time_centroid_seconds: tc_f64[i],
                    interval_seconds: iv_f64[i],
                    scan_number: scan_numbers[i],
                    flag_row: row.flag_row,
                }
            })
            .collect());
    }
    rows.into_iter()
        .map(|row| {
            let chan_sel = channel_selection(&row);
            super::selected_solve_row(ms, &row, chan_sel)
        })
        .collect()
}

fn as_f64_slice(values: &RequiredScalarColumnValues) -> Option<Cow<'_, [f64]>> {
    match values {
        RequiredScalarColumnValues::Float64(v) => Some(Cow::Borrowed(v.as_slice())),
        RequiredScalarColumnValues::Float32(v) => {
            Some(Cow::Owned(v.iter().map(|&x| f64::from(x)).collect()))
        }
        _ => None,
    }
}
